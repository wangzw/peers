package broker

import (
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"

	"github.com/wangzw/peers/internal/config"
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
	// current returns the files.accept_from value the configuration holds now, or
	// config.ErrNotLoaded before it is loaded. It is nil for a policy tests drive
	// directly.
	current func() ([]string, error)
}

// acceptFromPolicy is the Broker's files.accept_from list, kept in its resolved
// form: every fingerprint is full and every agent entry names a full agent ID.
type acceptFromPolicy struct {
	lookup acceptFromLookup
	log    *slog.Logger

	mu      sync.Mutex
	entries []acceptFromEntry
	// applied is the raw configuration list the entries were last resolved from,
	// and haveApplied reports that one has been applied. A decision compares the
	// current raw value with applied, so a set or reload whose notification has
	// not arrived yet is still followed, and a late notification never installs an
	// older value.
	applied     []string
	haveApplied bool
	// subscribed reports that the change subscription is registered, so a second
	// start does not register it again.
	subscribed bool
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
				// Before Load the policy must not subscribe and must admit nobody; it
				// tells the two apart by ErrNotLoaded, so the error is not folded away.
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

// load replaces the whole list with raw, resolving every entry and logging one
// Warn for an entry that does not resolve and one Info for each that does. Every
// reload resolves again, so a name released and registered again since the last
// one is not carried over. Tests drive the policy through it directly; the Broker
// resolves through loadCurrent.
func (p *acceptFromPolicy) load(raw []string) {
	p.mu.Lock()
	logs := p.applyLocked(raw)
	p.mu.Unlock()
	p.emit(logs)
}

// applyLocked resolves raw, replaces the list, and records the raw value it
// applied so a decision can tell a changed value apart. p.mu must be held.
func (p *acceptFromPolicy) applyLocked(raw []string) []acceptFromLog {
	logs := p.rebuildLocked(raw)
	p.applied = append([]string(nil), raw...)
	p.haveApplied = true
	p.failed = false
	return logs
}

// resetLocked empties the list for an unloaded or unreadable configuration, so a
// decision refuses. p.mu must be held.
func (p *acceptFromPolicy) resetLocked(failed bool) {
	p.entries = nil
	p.applied = nil
	p.haveApplied = false
	p.failed = failed
}

// loadCurrent applies the configuration's current value when it differs from the
// value last applied, and reports whether the configuration is loaded. Reading
// under the lock keeps every apply serial, and a change callback calls it rather
// than using the value it was handed: a notification whose value a decision
// already applied is a no-op, so it neither re-resolves a short entry nor logs the
// resolution twice, and a late notification never installs an older value. An
// unloaded configuration empties the list, so a decision refuses, and logs
// nothing; any other read failure empties it and is logged.
func (p *acceptFromPolicy) loadCurrent() (loaded bool) {
	if p.lookup.current == nil {
		return false
	}
	p.mu.Lock()
	logs, readErr, loaded := p.syncCurrentLocked()
	p.mu.Unlock()
	if readErr != nil {
		p.log.Error(evConfigRead, "key", "files.accept_from", "error", readErr)
	}
	p.emit(logs)
	return loaded
}

// syncCurrentLocked reads the configuration's current list and applies it only
// when it differs from the applied one, so the start, a change notification and a
// decision share one comparison. It returns the records to log and the failed
// read, and reports whether the configuration is loaded. p.mu must be held.
func (p *acceptFromPolicy) syncCurrentLocked() (logs []acceptFromLog, readErr error, loaded bool) {
	if p.lookup.current == nil {
		return nil, nil, false
	}
	raw, err := p.lookup.current()
	if err != nil {
		if errors.Is(err, config.ErrNotLoaded) {
			p.resetLocked(false)
			return nil, nil, false
		}
		if p.unreadableLocked() {
			readErr = err
		}
		return nil, readErr, true
	}
	if !p.haveApplied || !sameStringList(raw, p.applied) {
		logs = p.applyLocked(raw)
	}
	return logs, nil, true
}

// startAcceptFrom subscribes to files.accept_from and then resolves the current
// value, and replaces the list on each change. Subscribing first means a reload
// committed between the read and the subscription is not lost: the apply after
// the subscription reads the value again. It runs after Load from the
// configuration component, and it checks the loaded state before subscribing,
// because the real configuration refuses a subscription before Load.
func (b *Broker) startAcceptFrom() {
	p := b.acceptFrom
	if !p.configLoaded() {
		return
	}
	p.mu.Lock()
	if p.subscribed {
		p.mu.Unlock()
		return
	}
	p.subscribed = true
	p.mu.Unlock()
	b.deps.Config.Subscribe("files.accept_from", func(_, _ config.Value) {
		// The value the notification carries may be older than the stored one; the
		// apply reads the current value under the lock.
		p.loadCurrent()
	})
	p.loadCurrent()
}

// configLoaded reports whether the configuration has been loaded, so the policy
// may subscribe: the real configuration panics on Subscribe before Load and maps
// an unloaded read to ErrNotLoaded. A read that fails for another reason still
// lets the policy subscribe, so a later recovery is followed.
func (p *acceptFromPolicy) configLoaded() bool {
	if p.lookup.current == nil {
		return false
	}
	_, err := p.lookup.current()
	return !errors.Is(err, config.ErrNotLoaded)
}

// unreadableLocked empties the list after a failed read and reports whether the
// failure is a transition worth logging, so a repeat failure is logged once.
// p.mu must be held.
func (p *acceptFromPolicy) unreadableLocked() bool {
	changed := !p.failed || len(p.entries) > 0
	p.resetLocked(true)
	return changed
}

// rebuildLocked replaces the list with raw resolved from scratch and returns the
// records to log. p.mu must be held.
func (p *acceptFromPolicy) rebuildLocked(raw []string) []acceptFromLog {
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
// because a peer reports the sending agent's ID itself. Before matching it applies
// a change of the configuration whose notification has not arrived yet, so the
// decision follows the current value. An entry that did not resolve at load is
// resolved again here, once a roster or a registration its lookup needs may have
// arrived; an entry already resolved keeps the stored value.
func (p *acceptFromPolicy) allows(senderFP [32]byte, senderID string) bool {
	p.mu.Lock()
	// A set or reload whose notification has not arrived yet has already changed
	// the stored value; apply it here under the same lock, with the comparison a
	// change notification uses, so this decision follows it.
	logs, readErr, _ := p.syncCurrentLocked()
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
	if readErr != nil {
		p.log.Error(evConfigRead, "key", "files.accept_from", "error", readErr)
	}
	p.emit(logs)
	return allowed
}

// sameStringList reports whether two raw configuration lists are the same.
func sameStringList(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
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
