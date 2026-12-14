package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// acceptFromFixture supplies the tables an accept_from policy resolves against.
type acceptFromFixture struct {
	t       *testing.T
	self    pairing.Fingerprint
	peers   []pairing.Peer
	agents  []agentSnapshot
	members map[pairing.Fingerprint][]Member
	logs    *syncBuffer

	// useCurrent makes the policy read the list from currentList on each
	// evaluation, as the Broker does from the configuration.
	useCurrent  bool
	currentList []string
	currentErr  error
}

func newAcceptFromFixture(t *testing.T) *acceptFromFixture {
	t.Helper()
	return &acceptFromFixture{
		t:       t,
		self:    mustFP(t, "0123456789abcdef"+strings.Repeat("a", 48)),
		members: make(map[pairing.Fingerprint][]Member),
		logs:    &syncBuffer{},
	}
}

func (f *acceptFromFixture) lookup() acceptFromLookup {
	l := acceptFromLookup{
		self:  func() (pairing.Fingerprint, bool) { return f.self, true },
		peers: func() []pairing.Peer { return f.peers },
		agents: func() []agentSnapshot {
			return f.agents
		},
		members: func(fp pairing.Fingerprint) []Member { return f.members[fp] },
		alias: func(self bool, fp pairing.Fingerprint) string {
			if self {
				return "hostA"
			}
			for _, p := range f.peers {
				if p.Fingerprint == fp {
					return p.Alias
				}
			}
			return FingerprintPrefix([32]byte(fp))
		},
	}
	if f.useCurrent {
		l.current = func() ([]string, error) { return f.currentList, f.currentErr }
	}
	return l
}

func (f *acceptFromFixture) policy() *acceptFromPolicy {
	level := new(slog.LevelVar)
	level.Set(slog.LevelDebug)
	return newAcceptFromPolicy(f.lookup(), runlog.NewLogger(f.logs, level))
}

// resolveOne parses and resolves one entry, reporting whether it resolved and its
// form when it did.
func (f *acceptFromFixture) resolveOne(value string) (bool, string) {
	f.t.Helper()
	e, ok := parseAcceptFromEntry(value)
	if !ok {
		return false, ""
	}
	if f.policy().resolve(&e) != acceptFromOK {
		return false, ""
	}
	e.resolved = true
	return true, e.form()
}

func (f *acceptFromFixture) addLocalAgent(id, name, ref string) {
	f.agents = append(f.agents, agentSnapshot{ID: AgentID(id), Name: name, Ref: ref})
}

func (f *acceptFromFixture) addPeer(alias string, fp pairing.Fingerprint) {
	f.peers = append(f.peers, pairing.Peer{Fingerprint: fp, Alias: alias})
}

func (f *acceptFromFixture) addMember(fp pairing.Fingerprint, m Member) {
	f.members[fp] = append(f.members[fp], m)
}

// TestAcceptFromResolveForms covers each entry form: full, prefix, *@, *, agent
// by disambiguator and by full ID, local and remote.
func TestAcceptFromResolveForms(t *testing.T) {
	f := newAcceptFromFixture(t)
	selfFull := f.self.String()
	peer := mustFP(t, strings.Repeat("b", 64))
	f.addPeer("hostB", peer)
	peerFull := peer.String()

	localID := strings.Repeat("d", 64)
	f.addLocalAgent(localID, "alice", "dddddd")
	bracketID := strings.Repeat("e", 64)
	f.addLocalAgent(bracketID, "a[b]", "eeeeee")
	memberID := "123456" + strings.Repeat("c", 58)
	f.addMember(peer, Member{Name: "bob", Ref: "123456", ID: memberID})

	unknown := mustFP(t, strings.Repeat("f", 64))

	cases := []struct {
		name    string
		entry   string
		want    string
		resolve bool
	}{
		{"star", "*", "*", true},
		{"star of this Broker", "*@" + selfFull[:12], "*@" + selfFull, true},
		{"star of a peer", "*@" + peerFull[:12], "*@" + peerFull, true},
		{"star of an unknown Broker keeps the full fingerprint", "*@" + unknown.String(), "*@" + unknown.String(), true},
		{"local agent by disambiguator", "alice [dddddd]@" + selfFull[:12], "alice [" + localID + "]@" + selfFull, true},
		{"local agent by name only", "alice@" + selfFull[:12], "alice [" + localID + "]@" + selfFull, true},
		{"local agent by full ID", "alice [" + localID + "]@" + selfFull[:12], "alice [" + localID + "]@" + selfFull, true},
		{"name with brackets", "a[b] [eeeeee]@" + selfFull[:12], "a[b] [" + bracketID + "]@" + selfFull, true},
		{"peer agent by disambiguator", "bob [123456]@" + peerFull[:12], "bob [" + memberID + "]@" + peerFull, true},
		{"peer agent by name only", "bob@" + peerFull[:12], "bob [" + memberID + "]@" + peerFull, true},
		{"full ID is kept without a lookup", "nobody [" + strings.Repeat("1", 64) + "]@" + selfFull[:12], "nobody [" + strings.Repeat("1", 64) + "]@" + selfFull, true},
		{"full form of an unknown Broker is kept", "nobody [" + strings.Repeat("2", 64) + "]@" + unknown.String(), "nobody [" + strings.Repeat("2", 64) + "]@" + unknown.String(), true},
		{"unknown Broker short form does not resolve", "nobody [" + strings.Repeat("3", 63) + "]@" + unknown.String(), "", false},
		{"unknown agent does not resolve", "ghost@" + selfFull[:12], "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, form := f.resolveOne(tc.entry)
			if got != tc.resolve {
				t.Fatalf("resolve(%q) = %v, want %v", tc.entry, got, tc.resolve)
			}
			if form != tc.want {
				t.Errorf("form(%q) = %q, want %q", tc.entry, form, tc.want)
			}
		})
	}
}

// TestAcceptFromPrefixIsAPrefix checks that a fingerprint string the entry's
// prefix does not begin is not taken as a prefix.
func TestAcceptFromPrefixIsAPrefix(t *testing.T) {
	f := newAcceptFromFixture(t)
	self := f.self.String()
	substring := self[4:16]
	if resolved, _ := f.resolveOne("*@" + substring); resolved {
		t.Fatalf("a fingerprint substring %q was taken for a prefix", substring)
	}
	if resolved, _ := f.resolveOne("*@" + self[:12]); !resolved {
		t.Fatal("a real fingerprint prefix did not resolve")
	}
}

// TestAcceptFromDisambiguator checks that the disambiguator chooses among agents
// of one name, and that one naming no agent does not resolve.
func TestAcceptFromDisambiguator(t *testing.T) {
	f := newAcceptFromFixture(t)
	first := strings.Repeat("7", 64)
	second := strings.Repeat("8", 64)
	f.addLocalAgent(first, "twin", "777777")
	f.addLocalAgent(second, "twin", "888888")
	self := f.self.String()[:12]

	resolved, form := f.resolveOne("twin [777777]@" + self)
	if !resolved || !strings.Contains(form, first) {
		t.Fatalf("twin [777777] = %q/%v, want the 777777 agent's full ID", form, resolved)
	}
	if resolved, _ := f.resolveOne("twin [999999]@" + self); resolved {
		t.Error("an unknown disambiguator resolved to an agent")
	}
}

// TestAcceptFromPeerMemberWithoutID checks that an agent entry naming a peer's
// agent resolves only through the member's full ID, never the disambiguator
// alone.
func TestAcceptFromPeerMemberWithoutID(t *testing.T) {
	f := newAcceptFromFixture(t)
	peer := mustFP(t, strings.Repeat("b", 64))
	f.addPeer("hostB", peer)
	f.addMember(peer, Member{Name: "old", Ref: "aaaaaa"})

	resolved, _ := f.resolveOne("old [aaaaaa]@" + peer.String()[:12])
	if resolved {
		t.Fatal("an entry resolved through a member entry that carries no full ID")
	}
}

// TestAcceptFromAmbiguous checks that a shared fingerprint prefix and a name with
// two matching agents each resolve to nothing.
func TestAcceptFromAmbiguous(t *testing.T) {
	f := newAcceptFromFixture(t)
	sharedA := mustFP(t, "6e604bee"+strings.Repeat("1", 56))
	sharedB := mustFP(t, "6e604bee"+strings.Repeat("2", 56))
	f.addPeer("hostB", sharedA)
	f.addPeer("hostC", sharedB)

	if resolved, _ := f.resolveOne("*@6e604bee"); resolved {
		t.Fatal("a prefix shared by two peers resolved")
	}

	f.addLocalAgent(strings.Repeat("7", 64), "twice", "777777")
	f.addLocalAgent(strings.Repeat("8", 64), "twice", "888888")
	if resolved, _ := f.resolveOne("twice@" + f.self.String()[:12]); resolved {
		t.Fatal("a name with two matching agents resolved")
	}
}

// TestAcceptFromNormalizesNames checks that an entry written in another form of an
// agent's name still matches the normalized stored name, while SetConfig refuses
// such an entry instead of storing it.
func TestAcceptFromNormalizesNames(t *testing.T) {
	f := newAcceptFromFixture(t)
	localID := strings.Repeat("d", 64)
	f.addLocalAgent(localID, "alice", "dddddd")
	self := f.self.String()

	policy := f.policy()
	policy.load([]string{"Alice [dddddd]@" + self[:12]})
	if !policy.allows([32]byte(f.self), localID) {
		t.Fatal("a name differing only in case did not resolve to the normalized agent name")
	}

	_, refusal := f.policy().resolveSet([]string{"Alice [dddddd]@" + self})
	if refusal == nil || !strings.Contains(refusal.Message, "normalized form") {
		t.Fatalf("resolveSet accepted a non-normalized name: %v", refusal)
	}
}

// TestAcceptFromSetResolves lists what SetConfig stores: the resolved form of
// every entry.
func TestAcceptFromSetResolves(t *testing.T) {
	f := newAcceptFromFixture(t)
	peer := mustFP(t, strings.Repeat("b", 64))
	f.addPeer("hostB", peer)
	f.addLocalAgent(strings.Repeat("d", 64), "alice", "dddddd")
	f.addMember(peer, Member{Name: "bob", Ref: "123456", ID: "123456" + strings.Repeat("c", 58)})

	got, refusal := f.policy().resolveSet([]string{
		"alice [" + strings.Repeat("d", 64) + "]@" + f.self.String()[:12],
		"bob@" + peer.String()[:12],
	})
	if refusal != nil {
		t.Fatalf("resolveSet: %v", refusal)
	}
	want := []string{
		"alice [" + strings.Repeat("d", 64) + "]@" + f.self.String(),
		"bob [123456" + strings.Repeat("c", 58) + "]@" + peer.String(),
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("resolved list = %v, want %v", got, want)
	}
}

// TestAcceptFromSetRefusals checks the invalid_argument texts SetConfig returns.
func TestAcceptFromSetRefusals(t *testing.T) {
	f := newAcceptFromFixture(t)
	sharedA := mustFP(t, "6e604bee"+strings.Repeat("1", 56))
	sharedB := mustFP(t, "6e604bee"+strings.Repeat("2", 56))
	f.addPeer("hostB", sharedA)
	f.addPeer("hostC", sharedB)
	f.addLocalAgent(strings.Repeat("7", 64), "twice", "777777")
	f.addLocalAgent(strings.Repeat("8", 64), "twice", "888888")

	selfPrefix := f.self.String()[:12]
	cases := []struct {
		entry string
		want  string
	}{
		{"*@ffff", `files.accept_from entry "*@ffff" names no Broker this Broker knows`},
		{"*@6e604bee", `files.accept_from entry "*@6e604bee" names more than one Broker; give a longer fingerprint prefix`},
		{"ghost@" + selfPrefix, `files.accept_from entry "ghost@` + selfPrefix + `" names no agent of Broker hostA`},
		{"twice@" + selfPrefix, `files.accept_from entry "twice@` + selfPrefix + `" names more than one agent of Broker hostA; give the agent's full ID`},
		{"Alice [dddddd]@" + selfPrefix, `files.accept_from entry "Alice [dddddd]@` + selfPrefix + `" must name the agent in normalized form "alice"`},
	}
	for _, tc := range cases {
		t.Run(tc.entry, func(t *testing.T) {
			_, refusal := f.policy().resolveSet([]string{tc.entry})
			if refusal == nil {
				t.Fatalf("resolveSet(%q) was accepted", tc.entry)
			}
			if refusal.Message != tc.want {
				t.Errorf("refusal = %q, want %q", refusal.Message, tc.want)
			}
		})
	}
}

// TestAcceptFromRequiresSenderFingerprint checks that an agent entry admits only a
// sender whose Broker fingerprint and full ID both match, so a peer reusing
// another agent's full ID is refused.
func TestAcceptFromRequiresSenderFingerprint(t *testing.T) {
	f := newAcceptFromFixture(t)
	self := [32]byte(f.self)
	peerA := mustFP(t, strings.Repeat("b", 64))
	peerB := mustFP(t, strings.Repeat("c", 64))
	f.addPeer("hostB", peerA)
	f.addPeer("hostC", peerB)
	aliceID := strings.Repeat("d", 64)
	f.addLocalAgent(aliceID, "alice", "dddddd")
	memberID := "123456" + strings.Repeat("e", 58)
	f.addMember(peerA, Member{Name: "bob", Ref: "123456", ID: memberID})

	policy := f.policy()
	policy.load([]string{
		"alice [dddddd]@" + f.self.String()[:12],
		"bob [123456]@" + peerA.String()[:12],
	})

	if !policy.allows(self, aliceID) {
		t.Error("A's unique address refused A")
	}
	if policy.allows([32]byte(peerB), aliceID) {
		t.Error("another Broker reusing a local agent's full ID was admitted")
	}
	if !policy.allows([32]byte(peerA), memberID) {
		t.Error("a peer's unique address refused the peer's agent")
	}
	if policy.allows([32]byte(peerB), memberID) {
		t.Error("another Broker reusing a peer agent's full ID was admitted")
	}
	if policy.allows(self, memberID) {
		t.Error("a peer agent's ID was admitted on this Broker's fingerprint")
	}
}

// TestAcceptFromAllows checks the offer-time evaluation for each kind of entry.
func TestAcceptFromAllows(t *testing.T) {
	f := newAcceptFromFixture(t)
	self := [32]byte(f.self)
	peer := mustFP(t, strings.Repeat("b", 64))
	f.addPeer("hostB", peer)
	alice := strings.Repeat("d", 64)
	other := strings.Repeat("e", 64)
	f.addLocalAgent(alice, "alice", "dddddd")
	f.addLocalAgent(other, "other", "eeeeee")
	memberID := "123456" + strings.Repeat("c", 58)
	f.addMember(peer, Member{Name: "bob", Ref: "123456", ID: memberID})

	loaded := f.policy()
	loaded.load([]string{
		"alice [dddddd]@" + f.self.String()[:12],
		"bob [123456]@" + peer.String()[:12],
	})

	if !loaded.allows(self, alice) {
		t.Error("A's unique address refused A")
	}
	if loaded.allows(self, other) {
		t.Error("A's unique address admitted another agent of A's Broker")
	}
	if !loaded.allows([32]byte(peer), memberID) {
		t.Error("a peer's unique address refused the peer's agent")
	}
	// A peer copying A's alias and name reaches neither entry.
	if loaded.allows([32]byte(peer), strings.Repeat("c", 64)) {
		t.Error("a copied alias and name with a different full ID was admitted")
	}
	// An agent of another account whose ID begins with A's disambiguator is
	// refused, because only the stored full ID matches.
	if loaded.allows(self, "dddddd"+strings.Repeat("9", 58)) {
		t.Error("an ID sharing A's disambiguator was admitted under A's address")
	}

	star := f.policy()
	star.load([]string{"*"})
	if !star.allows(self, "") || !star.allows([32]byte(peer), "whatever") {
		t.Error("the default * did not admit every sender")
	}

	brokerStar := f.policy()
	brokerStar.load([]string{"*@" + f.self.String()[:12]})
	if !brokerStar.allows(self, alice) || !brokerStar.allows(self, other) {
		t.Error("*@ did not admit every agent of the Broker")
	}
	if brokerStar.allows([32]byte(peer), memberID) {
		t.Error("*@ admitted an agent of another Broker")
	}
}

// TestAcceptFromLateResolution checks that an unresolved entry resolves once the
// tables it needs arrive, while an entry already resolved keeps its stored value.
func TestAcceptFromLateResolution(t *testing.T) {
	f := newAcceptFromFixture(t)
	peer := mustFP(t, strings.Repeat("b", 64))
	f.addPeer("hostB", peer)
	entry := "bob@" + peer.String()[:12]

	policy := f.policy()
	policy.load([]string{entry})
	if policy.allows([32]byte(peer), "123456"+strings.Repeat("c", 58)) {
		t.Fatal("an unresolved entry matched a sender")
	}

	memberID := "123456" + strings.Repeat("c", 58)
	f.addMember(peer, Member{Name: "bob", Ref: "123456", ID: memberID})
	if !policy.allows([32]byte(peer), memberID) {
		t.Fatal("a short entry did not resolve once the peer's roster arrived")
	}

	// The stored ID stays even when a later registration would resolve the entry
	// differently.
	f.members[peer] = []Member{{Name: "bob", Ref: "123456", ID: strings.Repeat("4", 64)}}
	if !policy.allows([32]byte(peer), memberID) {
		t.Error("a resolved entry lost its stored ID")
	}
	if policy.allows([32]byte(peer), strings.Repeat("4", 64)) {
		t.Error("a resolved entry followed a later registration")
	}
}

// TestAcceptFromReloadReresolves checks that a reload resolves the entries from
// the current tables instead of keeping an earlier resolution.
func TestAcceptFromReloadReresolves(t *testing.T) {
	f := newAcceptFromFixture(t)
	peer := mustFP(t, strings.Repeat("b", 64))
	f.addPeer("hostB", peer)
	first := "123456" + strings.Repeat("1", 58)
	second := "123456" + strings.Repeat("2", 58)
	f.addMember(peer, Member{Name: "bob", Ref: "123456", ID: first})

	policy := f.policy()
	raw := []string{"bob@" + peer.String()[:12]}
	policy.load(raw)
	if !policy.allows([32]byte(peer), first) {
		t.Fatal("the first load did not resolve to the member's ID")
	}

	f.members[peer] = []Member{{Name: "bob", Ref: "123456", ID: second}}
	policy.load(raw)
	if policy.allows([32]byte(peer), first) {
		t.Error("a reload kept the stale resolution")
	}
	if !policy.allows([32]byte(peer), second) {
		t.Error("a reload did not resolve to the current member's ID")
	}
}

// TestAcceptFromReloadUpdatesThePolicy checks that a committed change replaces the
// resolved list through the change subscription.
func TestAcceptFromReloadUpdatesThePolicy(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	tb.b.startAcceptFrom()
	if !tb.b.acceptFrom.allows([32]byte{9}, "sender") {
		t.Fatal("the loaded * did not admit a sender")
	}
	tb.cfg.setValue("files.accept_from", config.Value{
		Kind:    config.KindStringList,
		Strings: []string{"*@" + strings.Repeat("f", 64)},
	})
	if tb.b.acceptFrom.allows([32]byte{9}, "sender") {
		t.Fatal("a reload did not update the resolved list")
	}
}

// TestAcceptFromReloadResolvesAtTheReload checks that a short entry in a reloaded
// list resolves then, so a name re-registered after the reload and before the
// next offer does not match.
func TestAcceptFromReloadResolvesAtTheReload(t *testing.T) {
	self := mustFP(t, strings.Repeat("a", 64))
	peer := mustFP(t, strings.Repeat("b", 64))
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: []pairing.Peer{peerRef("hostB", peer)}},
			fingerprint: self,
		}
	})
	oldID := "123456" + strings.Repeat("1", 58)
	newID := "123456" + strings.Repeat("2", 58)
	tb.topics.mu.Lock()
	tb.topics.remote[[32]byte(peer)] = []Member{{Name: "bob", Ref: "123456", ID: oldID}}
	tb.topics.mu.Unlock()
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	tb.b.startAcceptFrom()

	tb.cfg.setValue("files.accept_from", config.Value{
		Kind:    config.KindStringList,
		Strings: []string{"bob@" + peer.String()[:12]},
	})

	// The name is released and registered again after the reload, before the next
	// offer; the entry resolved at the reload and must not follow it.
	tb.topics.mu.Lock()
	tb.topics.remote[[32]byte(peer)] = []Member{{Name: "bob", Ref: "123456", ID: newID}}
	tb.topics.mu.Unlock()
	if !tb.b.acceptFrom.allows([32]byte(peer), oldID) {
		t.Error("the entry did not resolve to the agent it named at the reload")
	}
	if tb.b.acceptFrom.allows([32]byte(peer), newID) {
		t.Error("the entry followed a registration after the reload")
	}
}

// TestAcceptFromLoadCurrentStates checks the two configuration read outcomes: an
// unloaded configuration admits nobody and writes no error, and an unreadable one
// admits nobody and is logged.
func TestAcceptFromLoadCurrentStates(t *testing.T) {
	t.Run("unloaded", func(t *testing.T) {
		f := newAcceptFromFixture(t)
		f.useCurrent = true
		f.currentErr = config.ErrNotLoaded
		policy := f.policy()
		if policy.loadCurrent() {
			t.Fatal("an unloaded configuration was reported loaded")
		}
		if policy.allows([32]byte{1}, "sender") {
			t.Error("an unloaded configuration admitted a sender")
		}
		if strings.Contains(f.logs.String(), "config_read") {
			t.Errorf("an unloaded configuration was logged as an error: %s", f.logs.String())
		}
	})
	t.Run("unreadable", func(t *testing.T) {
		f := newAcceptFromFixture(t)
		f.useCurrent = true
		f.currentErr = errors.New("unreadable")
		policy := f.policy()
		if !policy.loadCurrent() {
			t.Fatal("a loaded but unreadable configuration was reported unloaded")
		}
		if policy.allows([32]byte{1}, "sender") {
			t.Error("an unreadable configuration admitted a sender")
		}
		if logs := f.logs.String(); !strings.Contains(logs, `"level":"ERROR"`) ||
			!strings.Contains(logs, `"event":"config_read"`) || !strings.Contains(logs, "files.accept_from") {
			t.Errorf("no error record for the unreadable list: %s", logs)
		}
	})
}

// TestAcceptFromRecoversAfterUnreadableRead checks that a configuration that
// becomes readable again with the value it held before re-applies that value and
// clears the failure state, so a decision admits senders again: the failed read
// cleared what was applied, so the unchanged raw value still differs from it.
func TestAcceptFromRecoversAfterUnreadableRead(t *testing.T) {
	f := newAcceptFromFixture(t)
	f.useCurrent = true
	f.currentList = []string{"*"}
	policy := f.policy()
	if !policy.loadCurrent() {
		t.Fatal("the loaded configuration was reported unloaded")
	}
	if !policy.allows([32]byte{1}, "sender") {
		t.Fatal("the loaded list did not admit a sender")
	}

	f.currentErr = errors.New("unreadable")
	policy.loadCurrent()
	if policy.allows([32]byte{1}, "sender") {
		t.Error("an unreadable configuration admitted a sender")
	}

	f.currentErr = nil
	if !policy.allows([32]byte{1}, "sender") {
		t.Error("a recovered configuration did not reapply the value it held before")
	}
	policy.mu.Lock()
	failed := policy.failed
	policy.mu.Unlock()
	if failed {
		t.Error("the failure state was not cleared")
	}
}

// TestAcceptFromRecoversToAnEmptyList checks that a configuration that becomes
// readable again holding no entries re-applies that empty list and clears the
// failure state. The failed read cleared applied, and sameStringList([], nil) is
// true, so only resetLocked's clearing of haveApplied makes the empty recovery
// differ from the cleared value and forces the apply; without it the policy keeps
// its failure state.
func TestAcceptFromRecoversToAnEmptyList(t *testing.T) {
	f := newAcceptFromFixture(t)
	f.useCurrent = true
	f.currentList = []string{"*"}
	policy := f.policy()
	if !policy.loadCurrent() {
		t.Fatal("the loaded configuration was reported unloaded")
	}
	if !policy.allows([32]byte{1}, "sender") {
		t.Fatal("the loaded list did not admit a sender")
	}

	f.currentErr = errors.New("unreadable")
	policy.loadCurrent()
	policy.mu.Lock()
	failed := policy.failed
	policy.mu.Unlock()
	if !failed {
		t.Fatal("an unreadable configuration did not enter the failure state")
	}

	// The configuration is readable again and holds an empty list. A decision
	// re-applies the empty list and clears the failure state.
	f.currentErr = nil
	f.currentList = nil
	if policy.allows([32]byte{1}, "sender") {
		t.Error("an empty list admitted a sender")
	}
	policy.mu.Lock()
	failed = policy.failed
	policy.mu.Unlock()
	if failed {
		t.Error("the failure state was not cleared after the recovery")
	}
}

// TestAcceptFromLoadLogs checks one Warn per unresolved entry and one Info per
// resolved entry, with the position in the list.
func TestAcceptFromLoadLogs(t *testing.T) {
	f := newAcceptFromFixture(t)
	peer := mustFP(t, strings.Repeat("b", 64))
	f.addPeer("hostB", peer)
	f.addLocalAgent(strings.Repeat("d", 64), "alice", "dddddd")

	f.policy().load([]string{"alice@" + f.self.String()[:12], "ghost@" + peer.String()[:12]})

	type record struct {
		Event    string `json:"event"`
		Position int    `json:"position"`
		Resolved string `json:"resolved"`
	}
	var records []record
	for _, line := range strings.Split(strings.TrimSpace(f.logs.String()), "\n") {
		if line == "" {
			continue
		}
		var r record
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		if r.Event == EvFilesAcceptFromResolved || r.Event == EvFilesAcceptFromUnresolved {
			records = append(records, r)
		}
	}
	if len(records) != 2 {
		t.Fatalf("accept_from records = %d, want 2: %s", len(records), f.logs.String())
	}
	if records[0].Event != EvFilesAcceptFromResolved || records[0].Position != 1 || records[0].Resolved == "" {
		t.Errorf("resolved record = %+v, want position 1 with a resolved form", records[0])
	}
	if records[1].Event != EvFilesAcceptFromUnresolved || records[1].Position != 2 {
		t.Errorf("unresolved record = %+v, want position 2", records[1])
	}
}

// TestAcceptFromSplitName checks the last " [<hex>]" decides the disambiguator,
// so a name may contain '[' and ']' of its own.
func TestAcceptFromSplitName(t *testing.T) {
	cases := []struct{ who, name, id string }{
		{"alice", "alice", ""},
		{"alice [dddddd]", "alice", "dddddd"},
		{"a[b] [dddddd]", "a[b]", "dddddd"},
		{"a[b]", "a[b]", ""},
		{"a[dddddd]", "a[dddddd]", ""},
	}
	for _, tc := range cases {
		name, id := splitAcceptFromName(tc.who)
		if name != tc.name || id != tc.id {
			t.Errorf("splitAcceptFromName(%q) = %q, %q, want %q, %q", tc.who, name, id, tc.name, tc.id)
		}
	}
}

// unloadedConfigSource is a configuration the Broker is built against before
// Load, as the update probe in cmd/peers is. Subscribe panics as the real
// configuration does before Load.
type unloadedConfigSource struct{ packageConfig }

func (unloadedConfigSource) Get(string) (config.Value, error) {
	return config.Value{}, config.ErrNotLoaded
}

func (unloadedConfigSource) Subscribe(string, func(old, new config.Value)) {
	panic("config: Subscribe called before Load")
}

// flipOnSubscribeConfig simulates a reload committed between the policy's first
// read and its subscription: it changes the stored value just before it registers
// the subscription, so no change notification carries that value.
type flipOnSubscribeConfig struct {
	*fakeConfig
	newValue config.Value
	flipped  bool
}

func (c *flipOnSubscribeConfig) Subscribe(key string, onChange func(old, new config.Value)) {
	c.mu.Lock()
	flip := !c.flipped && key == "files.accept_from"
	if flip {
		c.flipped = true
		c.values[key] = c.newValue
	}
	c.mu.Unlock()
	c.fakeConfig.Subscribe(key, onChange)
}

// TestAcceptFromValueChangedBeforeSubscribe checks that the policy applies the
// configuration's current value after it subscribes, so a reload committed
// between the first read and the subscription is not lost until the next one.
func TestAcceptFromValueChangedBeforeSubscribe(t *testing.T) {
	self := strings.Repeat("a", 64)
	other := strings.Repeat("b", 64)
	cfg := newFakeConfig(t.TempDir())
	cfg.setValueQuietly("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*@" + self}})
	flip := &flipOnSubscribeConfig{
		fakeConfig: cfg,
		newValue:   config.Value{Kind: config.KindStringList, Strings: []string{"*@" + other}},
	}
	b, err := New(Deps{Config: flip, Topics: newFakeTopics(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	b.startAcceptFrom()

	// The apply after Subscribe reads the committed value, not the first read's.
	if !b.acceptFrom.allows([32]byte(fingerprintFromHex(other)), "sender") {
		t.Error("the next decision did not follow the value committed before Subscribe")
	}
	if b.acceptFrom.allows([32]byte(fingerprintFromHex(self)), "sender") {
		t.Error("the decision followed the value read before Subscribe")
	}
}

// asyncSetConfig updates the stored value but holds its notifications until the
// test delivers them, as the real configuration's asynchronous notifier does.
type asyncSetConfig struct {
	*fakeConfig
	pendingMu sync.Mutex
	pending   []func()
}

func (c *asyncSetConfig) Set(actor config.Actor, key string, v config.Value) (config.Value, error) {
	c.mu.Lock()
	old, ok := c.values[key]
	if !ok {
		c.mu.Unlock()
		return config.Value{}, fmt.Errorf("%w: %s", config.ErrUnknownKey, key)
	}
	c.values[key] = v
	callbacks := append([]func(old, new config.Value){}, c.subscribers[key]...)
	c.mu.Unlock()

	c.pendingMu.Lock()
	for _, cb := range callbacks {
		cb := cb
		newValue := v
		c.pending = append(c.pending, func() { cb(old, newValue) })
	}
	c.pendingMu.Unlock()
	return old, nil
}

func (c *asyncSetConfig) deliverFirst() {
	c.pendingMu.Lock()
	if len(c.pending) == 0 {
		c.pendingMu.Unlock()
		return
	}
	fn := c.pending[0]
	c.pending = c.pending[1:]
	c.pendingMu.Unlock()
	fn()
}

// TestAcceptFromSetFollowedByDecision checks that a set_config whose change
// notification has not arrived yet is applied by the next decision, because the
// configuration dispatches notifications asynchronously.
func TestAcceptFromSetFollowedByDecision(t *testing.T) {
	self := strings.Repeat("a", 64)
	other := strings.Repeat("b", 64)
	cfg := newFakeConfig(t.TempDir())
	cfg.setValueQuietly("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*@" + self}})
	async := &asyncSetConfig{fakeConfig: cfg}
	b, err := New(Deps{Config: async, Topics: newFakeTopics(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	b.startAcceptFrom()
	selfFP := [32]byte(fingerprintFromHex(self))
	otherFP := [32]byte(fingerprintFromHex(other))
	if !b.acceptFrom.allows(selfFP, "sender") {
		t.Fatal("the loaded list did not admit the Broker it names")
	}

	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	if _, err := b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:   "files.accept_from",
		Value: "['*@" + other + "']",
	}); err != nil {
		t.Fatalf("SetConfig: %v", err)
	}

	// The notification is still pending.
	if b.acceptFrom.allows(selfFP, "sender") {
		t.Error("a decision right after set_config used the old list")
	}
	if !b.acceptFrom.allows(otherFP, "sender") {
		t.Error("a decision right after set_config did not use the new list")
	}

	// A second set changes the stored value before the first notification is
	// delivered, so the notification announces a value the configuration no longer
	// holds.
	third := strings.Repeat("c", 64)
	thirdFP := [32]byte(fingerprintFromHex(third))
	if _, err := b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:   "files.accept_from",
		Value: "['*@" + third + "']",
	}); err != nil {
		t.Fatalf("SetConfig: %v", err)
	}
	async.deliverFirst()
	if b.acceptFrom.allows(otherFP, "sender") {
		t.Error("a stale notification installed the older list")
	}
	if !b.acceptFrom.allows(thirdFP, "sender") {
		t.Error("a stale notification did not follow the current value")
	}
	if b.acceptFrom.allows(selfFP, "sender") {
		t.Error("a stale notification admitted the first list")
	}
}

// TestAcceptFromLateNotificationDoesNotReapply checks that a change notification
// whose value a decision already applied is a no-op: it does not re-resolve a
// short entry, so the entry keeps the agent that held the name at the apply even
// if the name is released and registered again before the notification, and the
// resolution is not logged twice.
func TestAcceptFromLateNotificationDoesNotReapply(t *testing.T) {
	self := mustFP(t, strings.Repeat("a", 64))
	peer := mustFP(t, strings.Repeat("b", 64))
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: []pairing.Peer{peerRef("hostB", peer)}},
			fingerprint: self,
		}
	})
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	tb.b.startAcceptFrom()
	baseline := strings.Count(tb.logs.String(), EvFilesAcceptFromResolved)

	firstID := "123456" + strings.Repeat("1", 58)
	secondID := "123456" + strings.Repeat("2", 58)
	tb.topics.mu.Lock()
	tb.topics.remote[[32]byte(peer)] = []Member{{Name: "bob", Ref: "123456", ID: firstID}}
	tb.topics.mu.Unlock()

	// A reload changes the stored value; its notification has not arrived yet.
	oldValue := config.Value{Kind: config.KindStringList, Strings: []string{"*"}}
	newValue := config.Value{Kind: config.KindStringList, Strings: []string{"bob@" + peer.String()[:12]}}
	tb.cfg.setValueQuietly("files.accept_from", newValue)

	// The next decision applies the reloaded list and resolves the entry to the
	// agent that holds the name now.
	if !tb.b.acceptFrom.allows([32]byte(peer), firstID) {
		t.Fatal("the decision did not resolve the reloaded entry to its holder")
	}
	if got := strings.Count(tb.logs.String(), EvFilesAcceptFromResolved); got != baseline+1 {
		t.Fatalf("resolution records after the decision = %d, want %d", got, baseline+1)
	}

	// The name is released and registered again before the notification arrives.
	tb.topics.mu.Lock()
	tb.topics.remote[[32]byte(peer)] = []Member{{Name: "bob", Ref: "123456", ID: secondID}}
	tb.topics.mu.Unlock()
	tb.cfg.fireKey("files.accept_from", oldValue, newValue)

	if !tb.b.acceptFrom.allows([32]byte(peer), firstID) {
		t.Error("a late notification rebound the entry to the new holder")
	}
	if tb.b.acceptFrom.allows([32]byte(peer), secondID) {
		t.Error("a late notification moved the entry to the agent registered after the apply")
	}
	if got := strings.Count(tb.logs.String(), EvFilesAcceptFromResolved); got != baseline+1 {
		t.Errorf("resolution records after the late notification = %d, want %d", got, baseline+1)
	}
}

// TestStartAcceptFromBeforeLoadDoesNotSubscribe checks that calling the start
// directly before the configuration is loaded subscribes to nothing, so the real
// configuration's refusal is never reached, and admits nobody.
func TestStartAcceptFromBeforeLoadDoesNotSubscribe(t *testing.T) {
	b, err := New(Deps{Config: unloadedConfigSource{}, Topics: newFakeTopics(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	b.startAcceptFrom()
	if b.acceptFrom.subscribed {
		t.Error("the policy subscribed before Load")
	}
	if b.acceptFrom.allows([32]byte{1}, "sender") {
		t.Error("a policy before Load admitted a sender")
	}
}

// TestNewWithUnloadedConfigDoesNotSubscribe checks that a Broker built before the
// configuration is loaded subscribes to nothing, and admits nobody until a value
// loads.
func TestNewWithUnloadedConfigDoesNotSubscribe(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("New subscribed before Load: %v", r)
		}
	}()
	b, err := New(Deps{
		Config: unloadedConfigSource{},
		Topics: newFakeTopics(),
		Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if b.acceptFrom.allows([32]byte{1}, "sender") {
		t.Error("a Broker built before Load admitted a sender")
	}
}
