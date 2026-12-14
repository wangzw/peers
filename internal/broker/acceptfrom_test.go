package broker

import (
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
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

// TestAcceptFromUsesCurrentValue checks that an evaluation reads the configuration's
// current value, so an offer arriving before the change's asynchronous
// notification still uses the new list.
func TestAcceptFromUsesCurrentValue(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	if !tb.b.acceptFrom.allows([32]byte{9}, "sender") {
		t.Fatal("the loaded * did not admit a sender")
	}
	// The configuration stores a new value; its asynchronous notification has not
	// arrived yet.
	tb.cfg.setValueQuietly("files.accept_from", config.Value{
		Kind:    config.KindStringList,
		Strings: []string{"*@" + strings.Repeat("f", 64)},
	})
	if tb.b.acceptFrom.allows([32]byte{9}, "sender") {
		t.Fatal("an offer after the change used the old list")
	}
}

// TestAcceptFromUnreadableConfigDenies checks that a configuration the Broker
// cannot read admits no sender.
func TestAcceptFromUnreadableConfigDenies(t *testing.T) {
	tb := newTestBroker(t) // the fake configuration holds no files.accept_from
	if tb.b.acceptFrom.allows([32]byte{1}, "sender") {
		t.Fatal("a Broker whose list could not be read admitted a sender")
	}
	if logs := tb.logs.String(); !strings.Contains(logs, `"level":"ERROR"`) ||
		!strings.Contains(logs, `"event":"config_read"`) || !strings.Contains(logs, "files.accept_from") {
		t.Errorf("no error record for the unreadable list: %s", logs)
	}
}

// TestAcceptFromRefreshIsQuietWhenUnchanged checks that an unchanged list is not
// resolved again on each decision.
func TestAcceptFromRefreshIsQuietWhenUnchanged(t *testing.T) {
	f := newAcceptFromFixture(t)
	f.useCurrent = true
	f.currentList = []string{"*"}
	policy := f.policy()
	policy.load(f.currentList)
	before := strings.Count(f.logs.String(), `"event":"`+EvFilesAcceptFromResolved+`"`)

	if !policy.allows([32]byte{1}, "sender") || !policy.allows([32]byte{2}, "other") {
		t.Fatal("the unchanged list stopped admitting senders")
	}
	if got := strings.Count(f.logs.String(), `"event":"`+EvFilesAcceptFromResolved+`"`); got != before {
		t.Fatalf("an unchanged list was resolved again: %d Info records, want %d", got, before)
	}
}

// TestAcceptFromStaleCallbackDoesNotOverride checks that a late notification
// carrying an old value does not change the next decision.
func TestAcceptFromStaleCallbackDoesNotOverride(t *testing.T) {
	tb := newTestBroker(t)
	oldValue := config.Value{Kind: config.KindStringList, Strings: []string{"*"}}
	tb.cfg.setValue("files.accept_from", oldValue)
	if !tb.b.acceptFrom.allows([32]byte{9}, "sender") {
		t.Fatal("the loaded * did not admit a sender")
	}
	// The configuration holds a new value, and the change's notification then
	// arrives late with the old one.
	tb.cfg.setValueQuietly("files.accept_from", config.Value{
		Kind:    config.KindStringList,
		Strings: []string{"*@" + strings.Repeat("f", 64)},
	})
	tb.cfg.fireKey("files.accept_from", oldValue, oldValue)
	if tb.b.acceptFrom.allows([32]byte{9}, "sender") {
		t.Fatal("a stale notification overrode the stored value")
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
