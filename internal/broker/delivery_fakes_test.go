package broker

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

type deliveryRemoteEntry struct {
	Member remoteMember
	Topics []string
}

type deliveryTopics struct {
	local  map[string][]string
	remote map[peerID][]deliveryRemoteEntry
}

func (t *deliveryTopics) VisibleLocal(a, b string) bool {
	shared := false
	for _, ta := range t.local[a] {
		for _, tb := range t.local[b] {
			if ta == tb {
				shared = true
				break
			}
		}
	}
	return shared
}

func (t *deliveryTopics) VisibleRemote(local string, peer peerID, name, ref string) bool {
	for _, e := range t.remote[peer] {
		if e.Member.Name != name || e.Member.Ref != ref {
			continue
		}
		for _, remoteTopic := range e.Topics {
			for _, localTopic := range t.local[local] {
				if remoteTopic == localTopic {
					return true
				}
			}
		}
	}
	return false
}

func (t *deliveryTopics) RemoteMembers(peer peerID) []remoteMember {
	entries := t.remote[peer]
	members := make([]remoteMember, 0, len(entries))
	for _, e := range entries {
		members = append(members, e.Member)
	}
	return members
}

type deliveryPeers struct {
	aliases   map[string]peerID
	roles     map[peerID]pairing.Role
	effective map[peerID]string
	self      peerID
	selfAlias string
}

func (t *deliveryPeers) Alias(p peerID) (string, bool) {
	alias, ok := t.effective[p]
	return alias, ok
}

func (t *deliveryPeers) Role(p peerID) pairing.Role {
	if role, ok := t.roles[p]; ok {
		return role
	}
	return pairing.RoleUnknown
}

// Match mirrors matchBrokers over the fake's peers and its self identity.
func (t *deliveryPeers) Match(ref BrokerRef) []brokerMatch {
	var out []brokerMatch
	prefixText := ref.Text
	if ref.CaseInsensitive {
		prefixText = strings.ToLower(prefixText)
	}
	prefixable := isFingerprintPrefix(prefixText)
	add := func(fp peerID, self bool, alias string) {
		if alias == "" {
			alias = FingerprintPrefix([32]byte(fp))
		}
		m := brokerMatch{Fingerprint: fp, Self: self, Alias: alias}
		if !ref.Fingerprint {
			m.ByAlias = alias == ref.Text
		}
		if prefixable {
			m.ByPrefix = strings.HasPrefix(fp.String(), prefixText)
		}
		if m.ByAlias || m.ByPrefix {
			out = append(out, m)
		}
	}
	seen := make(map[peerID]bool, len(t.effective))
	for p, alias := range t.effective {
		seen[p] = true
		add(p, false, alias)
	}
	for alias, p := range t.aliases {
		if !seen[p] {
			seen[p] = true
			add(p, false, alias)
		}
	}
	if !t.self.IsZero() {
		add(t.self, true, t.selfAlias)
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Fingerprint[:], out[j].Fingerprint[:]) < 0
	})
	return out
}

// Self returns the fake's own fingerprint.
func (t *deliveryPeers) Self() peerID { return t.self }

type fakeSettings struct {
	mu       sync.Mutex
	settings sendSettings
	alias    string
	offline  bool
}

func newFakeSettings(settings sendSettings, alias string) *fakeSettings {
	return &fakeSettings{settings: settings, alias: alias}
}

func (s *fakeSettings) Send() sendSettings {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settings
}

func (s *fakeSettings) LocalAlias() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.alias
}

func (s *fakeSettings) Offline() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.offline
}

// SetOffline changes the broker.offline value a test sees.
func (s *fakeSettings) SetOffline(offline bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.offline = offline
}

// SetSettings replaces the send settings.
func (s *fakeSettings) SetSettings(settings sendSettings) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.settings = settings
}

// SetLocalAlias replaces the local alias.
func (s *fakeSettings) SetLocalAlias(alias string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.alias = alias
}

type handoffCall struct {
	Sig      string
	Text     string
	MsgID    string
	Duration time.Duration
	At       time.Time // when the call started
	Deadline time.Time // the deadline carried by the call's context
}

// scriptedHandoff is a handoff fake that answers each call from a script; the
// last result repeats. With no result it reports handWritten.
type scriptedHandoff struct {
	mu      sync.Mutex
	results []handResult
	next    int
	calls   []handoffCall
}

func newScriptedHandoff(results ...handResult) *scriptedHandoff {
	return &scriptedHandoff{results: results}
}

func (h *scriptedHandoff) Hand(ctx context.Context, sig, text, msgID string, duration time.Duration) handResult {
	// The time and the deadline are read before taking the lock so At marks the
	// call's start and not its wait for an earlier call to finish.
	at := time.Now()
	deadline, _ := ctx.Deadline()

	h.mu.Lock()
	defer h.mu.Unlock()

	h.calls = append(h.calls, handoffCall{
		Sig:      sig,
		Text:     text,
		MsgID:    msgID,
		Duration: duration,
		At:       at,
		Deadline: deadline,
	})

	if len(h.results) == 0 {
		return handWritten
	}
	result := h.results[h.next]
	if h.next < len(h.results)-1 {
		h.next++
	}
	return result
}

func (h *scriptedHandoff) Calls() []handoffCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]handoffCall(nil), h.calls...)
}

func (h *scriptedHandoff) Count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.calls)
}

// fakeRoster is the roster seam: it records the peers whose retained roster was
// discarded and answers RosterReady from a channel per peer.
type fakeRoster struct {
	mu       sync.Mutex
	discards []peerID
	ready    map[peerID]chan struct{}
}

func newFakeRoster() *fakeRoster {
	return &fakeRoster{ready: make(map[peerID]chan struct{})}
}

func (f *fakeRoster) DiscardRetained(peer peerID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.discards = append(f.discards, peer)
}

func (f *fakeRoster) RosterReady(peer peerID) <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ready[peer]
}

// SetReady returns the channel RosterReady answers for peer.
func (f *fakeRoster) SetReady(peer peerID) chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan struct{})
	f.ready[peer] = ch
	return ch
}

// Discards returns the peers whose retained roster was discarded.
func (f *fakeRoster) Discards() []peerID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]peerID(nil), f.discards...)
}

// fakeReachability is the reachability source the delivery tests drive.
type fakeReachability struct {
	mu      sync.Mutex
	records map[peerID]Reachability
	events  map[peerID]chan struct{}
	kicks   []peerID
}

func newFakeReachability() *fakeReachability {
	return &fakeReachability{
		records: make(map[peerID]Reachability),
		events:  make(map[peerID]chan struct{}),
	}
}

func (f *fakeReachability) Reachability(peer peerID) (Reachability, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.records[peer]
	return r, ok
}

func (f *fakeReachability) Unreachable(peer peerID) <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.events[peer] == nil {
		f.events[peer] = make(chan struct{})
	}
	return f.events[peer]
}

func (f *fakeReachability) PromptRedial(peer peerID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.kicks = append(f.kicks, peer)
}

// Set records peer's reachability.
func (f *fakeReachability) Set(peer peerID, r Reachability) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records[peer] = r
}

// SignalUnreachable closes the channel Unreachable returned for peer.
func (f *fakeReachability) SignalUnreachable(peer peerID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := f.events[peer]
	if ch == nil {
		ch = make(chan struct{})
		f.events[peer] = ch
	}
	close(ch)
}

// Kicks returns the peers PromptRedial received.
func (f *fakeReachability) Kicks() []peerID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]peerID(nil), f.kicks...)
}

var (
	_ visibility         = (*deliveryTopics)(nil)
	_ peerTable          = (*deliveryPeers)(nil)
	_ settingsSource     = (*fakeSettings)(nil)
	_ handoff            = (*scriptedHandoff)(nil)
	_ rosterSource       = (*fakeRoster)(nil)
	_ retainedRoster     = (*fakeRoster)(nil)
	_ reachabilitySource = newFakeReachability()

	// The production peer table must keep satisfying the consumer interface.
	_ peerTable = (*pairing.Pairing)(nil)
)
