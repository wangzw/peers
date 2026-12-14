package broker

import (
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// acceptFromLookup answers the questions that resolve a files.accept_from entry:
// which Broker a fingerprint prefix names, which agents a Broker publishes, and
// what list the configuration holds now. The Broker implements it over its own
// table, its committed peers, the topic registry and the configuration; tests
// supply it directly.
type acceptFromLookup struct {
	// self returns this Broker's fingerprint.
	self func() (pairing.Fingerprint, bool)
	// peers returns this Broker's committed peers.
	peers func() []pairing.Peer
	// agents returns the local agent table.
	agents func() []agentSnapshot
	// members returns a peer's member entries in the current intersection.
	members func(pairing.Fingerprint) []Member
	// alias returns the alias of a Broker, this one when self is set.
	alias func(self bool, fp pairing.Fingerprint) string
	// current returns the files.accept_from value the configuration holds now. It
	// is nil for a policy tests drive directly.
	current func() ([]string, error)
}

// acceptFromPolicy is the Broker's files.accept_from list, kept in its resolved
// form: every fingerprint is full and every agent entry names a full agent ID.
type acceptFromPolicy struct {
	lookup acceptFromLookup
	log    *slog.Logger

	mu      sync.Mutex
	raw     []string
	entries []acceptFromEntry
	// failed reports that the last read of the configuration failed, so a repeat
	// failure is not logged again.
	failed bool
}

// acceptFromLog is one resolution result to log after the policy lock is
// released: an Info for an entry that resolved, a Warn for one that did not.
type acceptFromLog struct {
	position int
	entry    string
	resolved string
	info     bool
}

// acceptFromEntry is one parsed files.accept_from entry.
type acceptFromEntry struct {
	all      bool // "*"
	ofBroker bool // "*@<fingerprint>"
	agent    bool // name [<id>]@<fingerprint>
	name     string
	// id is the entry's disambiguator or full ID, empty when the entry names no
	// disambiguator.
	id string
	// prefix is the fingerprint part as written: a prefix or the full fingerprint.
	prefix string
	// malformed marks an entry config refused the form of; it resolves to nothing.
	malformed bool

	brokerFP pairing.Fingerprint
	agentID  string
	resolved bool
}

// acceptFromStatus is the outcome of resolving one entry.
type acceptFromStatus int

const (
	acceptFromOK acceptFromStatus = iota
	acceptFromNoBroker
	acceptFromManyBrokers
	acceptFromNoAgent
	acceptFromManyAgents
)

// acceptFromLookup binds the policy to the Broker's own tables.
func (b *Broker) acceptFromLookup() acceptFromLookup {
	return acceptFromLookup{
		self: b.selfFingerprint,
		peers: func() []pairing.Peer {
			if b.deps.Pairing == nil {
				return nil
			}
			return b.deps.Pairing.Peers()
		},
		agents: b.allAgents,
		members: func(fp pairing.Fingerprint) []Member {
			if b.deps.Topics == nil {
				return nil
			}
			return b.deps.Topics.RemoteMembers([32]byte(fp))
		},
		alias: b.acceptFromAlias,
		current: func() ([]string, error) {
			if b.deps.Config == nil {
				return nil, nil
			}
			v, err := b.deps.Config.Get("files.accept_from")
			if err != nil {
				return nil, err
			}
			return v.Strings, nil
		},
	}
}

// acceptFromAlias names a Broker in a files.accept_from refusal: this Broker's
// configured alias, a peer's self-reported alias, or a rendered fingerprint
// prefix.
func (b *Broker) acceptFromAlias(self bool, fp pairing.Fingerprint) string {
	if self {
		if b.deps.Config != nil {
			if v, err := b.deps.Config.Get("broker.alias"); err == nil && v.String != "" {
				return v.String
			}
		}
	} else if b.deps.Pairing != nil {
		if alias, ok := b.deps.Pairing.Alias(fp); ok && alias != "" {
			return alias
		}
	}
	return FingerprintPrefix([32]byte(fp))
}

func newAcceptFromPolicy(lookup acceptFromLookup, log *slog.Logger) *acceptFromPolicy {
	if log == nil {
		log = slog.Default()
	}
	return &acceptFromPolicy{lookup: lookup, log: log}
}

// loadCurrent reads the configuration's current list. A read failure leaves the
// list empty, so no sender is admitted until a value loads.
func (p *acceptFromPolicy) loadCurrent() {
	if p.lookup.current == nil {
		return
	}
	raw, err := p.lookup.current()
	if err != nil {
		p.unreadable(err)
		return
	}
	p.load(raw)
}

// load replaces the whole list, resolving every entry and logging one Warn for an
// entry that does not resolve and one Info for each that does.
func (p *acceptFromPolicy) load(raw []string) {
	p.mu.Lock()
	logs := p.rebuildLocked(raw)
	p.failed = false
	p.mu.Unlock()
	p.emit(logs)
}

// refresh re-reads the configuration and replaces the list when it differs. It
// runs before each evaluation, so an offer arriving after a change but before the
// change's asynchronous notification still uses the current value.
func (p *acceptFromPolicy) refresh() {
	if p.lookup.current == nil {
		return
	}
	raw, err := p.lookup.current()
	if err != nil {
		p.unreadable(err)
		return
	}
	p.mu.Lock()
	if slices.Equal(raw, p.raw) {
		p.failed = false
		p.mu.Unlock()
		return
	}
	logs := p.rebuildLocked(raw)
	p.failed = false
	p.mu.Unlock()
	p.emit(logs)
}

// unreadable records that the configuration could not be read: the list becomes
// empty, so no sender is admitted, and a transition into the failure is logged
// once.
func (p *acceptFromPolicy) unreadable(err error) {
	p.mu.Lock()
	changed := !p.failed || len(p.entries) > 0
	p.raw = nil
	p.entries = nil
	p.failed = true
	p.mu.Unlock()
	if changed {
		p.log.Error(evConfigRead, "key", "files.accept_from", "error", err)
	}
}

// rebuildLocked replaces the list with raw resolved from scratch and returns the
// records to log. p.mu must be held.
func (p *acceptFromPolicy) rebuildLocked(raw []string) []acceptFromLog {
	p.raw = append([]string(nil), raw...)
	entries := make([]acceptFromEntry, len(raw))
	logs := make([]acceptFromLog, 0, len(raw))
	for i, value := range raw {
		e, ok := parseAcceptFromEntry(value)
		if ok {
			e.resolved = p.resolve(&e) == acceptFromOK
		}
		entries[i] = e
		if e.resolved {
			logs = append(logs, acceptFromLog{info: true, position: i + 1, resolved: e.form()})
		} else {
			logs = append(logs, acceptFromLog{position: i + 1, entry: value})
		}
	}
	p.entries = entries
	return logs
}

// emit writes the records gathered under the lock. It runs without p.mu held.
func (p *acceptFromPolicy) emit(logs []acceptFromLog) {
	for _, l := range logs {
		if l.info {
			p.log.Info(EvFilesAcceptFromResolved, "position", l.position, "resolved", l.resolved)
		} else {
			p.log.Warn(EvFilesAcceptFromUnresolved, "position", l.position, "entry", l.entry)
		}
	}
}

// resolveSet resolves every entry strictly and returns the list in its resolved
// form, or the refusal of the first entry that does not resolve. It changes no
// stored value.
func (p *acceptFromPolicy) resolveSet(raw []string) ([]string, *Error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(raw))
	for i, value := range raw {
		e, ok := parseAcceptFromEntry(value)
		if !ok {
			return nil, acceptFromRefusal(value, acceptFromNoBroker, "")
		}
		if e.agent {
			// An agent's name is stored normalized, so an entry that writes it in
			// another form could never match and is refused instead.
			if normalized := envelope.NormalizeName(e.name); normalized != e.name {
				return nil, acceptFromNormalizationRefusal(value, normalized)
			}
		}
		status := p.resolve(&e)
		if status != acceptFromOK {
			alias := ""
			if e.brokerFP != (pairing.Fingerprint{}) && p.lookup.alias != nil {
				alias = p.lookup.alias(p.isSelf(e.brokerFP), e.brokerFP)
			}
			return nil, acceptFromRefusal(value, status, alias)
		}
		out[i] = e.form()
	}
	return out, nil
}

// allows reports whether the resolved list admits an offer from the agent whose
// Broker has fingerprint senderFP and whose full ID is senderID. Both must match,
// because a peer reports the sending agent's ID itself. An entry that did not
// resolve at load is resolved again here, once a roster or a registration its
// lookup needs may have arrived; an entry already resolved keeps the stored value.
func (p *acceptFromPolicy) allows(senderFP [32]byte, senderID string) bool {
	p.refresh()
	p.mu.Lock()
	var logs []acceptFromLog
	for i := range p.entries {
		if p.entries[i].resolved {
			continue
		}
		e := p.entries[i]
		if p.resolve(&e) != acceptFromOK {
			continue
		}
		e.resolved = true
		p.entries[i] = e
		logs = append(logs, acceptFromLog{info: true, position: i + 1, resolved: e.form()})
	}
	allowed := false
	for _, e := range p.entries {
		if e.resolved {
			switch {
			case e.all:
				allowed = true
			case e.ofBroker:
				allowed = e.brokerFP == pairing.Fingerprint(senderFP)
			case e.agent:
				allowed = e.brokerFP == pairing.Fingerprint(senderFP) && senderID != "" && e.agentID == senderID
			}
		}
		if allowed {
			break
		}
	}
	p.mu.Unlock()
	p.emit(logs)
	return allowed
}

// resolve fills e's resolved form and returns the outcome. On failure the Broker
// or agent that did resolve is kept so a refusal can name it.
func (p *acceptFromPolicy) resolve(e *acceptFromEntry) acceptFromStatus {
	if e.all {
		return acceptFromOK
	}
	if e.malformed {
		return acceptFromNoBroker
	}
	full := len(e.prefix) == 64 && isLowerHexN(e.prefix, 64)
	var brokerFP pairing.Fingerprint
	if full {
		// A full fingerprint is kept as written, so an entry naming a Broker this
		// one does not know still resolves when it also carries a full agent ID or
		// names every agent of that Broker.
		brokerFP = fingerprintFromHex(e.prefix)
	} else {
		fp, status := p.matchBroker(e.prefix)
		if status != acceptFromOK {
			return status
		}
		brokerFP = fp
	}
	e.brokerFP = brokerFP
	if e.ofBroker {
		return acceptFromOK
	}
	// Agent names are stored normalized, so an entry matches the same agent
	// whichever form of the name it writes.
	e.name = envelope.NormalizeName(e.name)
	if len(e.id) == 64 && isLowerHexN(e.id, 64) {
		// A full agent ID is kept without a lookup.
		e.agentID = e.id
		return acceptFromOK
	}
	agentID, status := p.matchAgent(brokerFP, e.name, e.id)
	if status != acceptFromOK {
		return status
	}
	e.agentID = agentID
	return acceptFromOK
}

// matchBroker resolves a fingerprint prefix, of any length, to the one Broker
// among this Broker and its committed peers that it begins.
func (p *acceptFromPolicy) matchBroker(prefix string) (pairing.Fingerprint, acceptFromStatus) {
	if prefix == "" {
		return pairing.Fingerprint{}, acceptFromNoBroker
	}
	var matches []pairing.Fingerprint
	if p.lookup.self != nil {
		if fp, ok := p.lookup.self(); ok && strings.HasPrefix(fp.String(), prefix) {
			matches = append(matches, fp)
		}
	}
	if p.lookup.peers != nil {
		for _, peer := range p.lookup.peers() {
			if strings.HasPrefix(peer.Fingerprint.String(), prefix) {
				matches = append(matches, peer.Fingerprint)
			}
		}
	}
	switch len(matches) {
	case 0:
		return pairing.Fingerprint{}, acceptFromNoBroker
	case 1:
		return matches[0], acceptFromOK
	default:
		return pairing.Fingerprint{}, acceptFromManyBrokers
	}
}

// matchAgent resolves a name and an optional disambiguator to the one agent of
// brokerFP they name. An agent entry matches only an agent whose full ID is
// known, so a peer member without one is skipped.
func (p *acceptFromPolicy) matchAgent(brokerFP pairing.Fingerprint, name, id string) (string, acceptFromStatus) {
	if p.isSelf(brokerFP) {
		return p.matchLocalAgent(name, id)
	}
	if p.lookup.members == nil {
		return "", acceptFromNoBroker
	}
	return p.matchPeerAgent(brokerFP, name, id)
}

func (p *acceptFromPolicy) isSelf(fp pairing.Fingerprint) bool {
	if p.lookup.self == nil {
		return false
	}
	self, ok := p.lookup.self()
	return ok && self == fp
}

func (p *acceptFromPolicy) matchLocalAgent(name, id string) (string, acceptFromStatus) {
	var matches []string
	if p.lookup.agents != nil {
		for _, a := range p.lookup.agents() {
			if a.Name != name {
				continue
			}
			if id != "" && a.Ref != id {
				continue
			}
			matches = appendUnique(matches, string(a.ID))
		}
	}
	return acceptFromOne(matches, acceptFromNoAgent, acceptFromManyAgents)
}

func (p *acceptFromPolicy) matchPeerAgent(brokerFP pairing.Fingerprint, name, id string) (string, acceptFromStatus) {
	var matches []string
	for _, m := range p.lookup.members(brokerFP) {
		if m.ID == "" || m.Name != name {
			continue
		}
		if id != "" && m.Ref != id {
			continue
		}
		matches = appendUnique(matches, m.ID)
	}
	return acceptFromOne(matches, acceptFromNoAgent, acceptFromManyAgents)
}

// acceptFromOne turns the candidate IDs into the single match, or reports that
// there was none or several.
func acceptFromOne(matches []string, none, many acceptFromStatus) (string, acceptFromStatus) {
	switch len(matches) {
	case 0:
		return "", none
	case 1:
		return matches[0], acceptFromOK
	default:
		return "", many
	}
}

func appendUnique(list []string, value string) []string {
	for _, existing := range list {
		if existing == value {
			return list
		}
	}
	return append(list, value)
}

// form renders an entry in the form SetConfig stores: the normalized name, a full
// fingerprint and, for an agent entry, the full agent ID.
func (e acceptFromEntry) form() string {
	switch {
	case e.all:
		return "*"
	case e.ofBroker:
		return "*@" + e.brokerFP.String()
	default:
		return e.name + " [" + e.agentID + "]@" + e.brokerFP.String()
	}
}

// acceptFromRefusal builds the invalid_argument SetConfig returns for an entry
// that does not resolve. entry is quoted so it never runs into the text.
func acceptFromRefusal(entry string, status acceptFromStatus, alias string) *Error {
	q := strconv.Quote(entry)
	var text string
	switch status {
	case acceptFromNoBroker:
		text = "files.accept_from entry " + q + " names no Broker this Broker knows"
	case acceptFromManyBrokers:
		text = "files.accept_from entry " + q + " names more than one Broker; give a longer fingerprint prefix"
	case acceptFromNoAgent:
		text = "files.accept_from entry " + q + " names no agent of Broker " + alias
	case acceptFromManyAgents:
		text = "files.accept_from entry " + q + " names more than one agent of Broker " + alias + "; give the agent's full ID"
	default:
		text = "files.accept_from entry " + q + " does not resolve"
	}
	return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", text)
}

// acceptFromNormalizationRefusal builds the invalid_argument SetConfig returns for
// an agent entry whose name is not in normalized form.
func acceptFromNormalizationRefusal(entry, normalized string) *Error {
	return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		"files.accept_from entry %s must name the agent in normalized form %s",
		strconv.Quote(entry), strconv.Quote(normalized))
}

// parseAcceptFromEntry splits an entry into its fingerprint part and, for an
// agent entry, its name and optional disambiguator. It reports false for a text
// config's form check already refuses.
func parseAcceptFromEntry(value string) (acceptFromEntry, bool) {
	if value == "*" {
		return acceptFromEntry{all: true}, true
	}
	at := strings.LastIndexByte(value, '@')
	if at < 0 {
		return acceptFromEntry{malformed: true}, false
	}
	e := acceptFromEntry{prefix: value[at+1:]}
	who := value[:at]
	if who == "*" {
		e.ofBroker = true
		return e, true
	}
	e.agent = true
	e.name, e.id = splitAcceptFromName(who)
	return e, true
}

// splitAcceptFromName splits "name [<hex>]" at its last " [<hex>]", whose hex is
// 6 to 64 lowercase digits, as config's form check reads the disambiguator. A
// name may itself contain '[' and ']'.
func splitAcceptFromName(who string) (name, id string) {
	if strings.HasSuffix(who, "]") {
		if open := strings.LastIndex(who, " ["); open >= 0 {
			if candidate := who[open+2 : len(who)-1]; isLowerHexN(candidate, 6) && len(candidate) <= 64 {
				return who[:open], candidate
			}
		}
	}
	return who, ""
}

func isLowerHexN(s string, min int) bool {
	if len(s) < min {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// fingerprintFromHex decodes a full 64-digit fingerprint; a malformed one decodes
// to the zero fingerprint, which names no sender.
func fingerprintFromHex(s string) pairing.Fingerprint {
	var fp pairing.Fingerprint
	for i := 0; i < len(fp); i++ {
		fp[i] = hexByte(s[2*i])<<4 | hexByte(s[2*i+1])
	}
	return fp
}

func hexByte(c byte) byte {
	switch {
	case c >= '0' && c <= '9':
		return c - '0'
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10
	default:
		return 0
	}
}
