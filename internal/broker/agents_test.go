package broker

import (
	"context"
	"errors"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/grpc/peer"
	"os"
	"strings"
	"testing"
	"time"
)

func testAgentID(prefix string) AgentID {
	if len(prefix) > 64 {
		prefix = prefix[:64]
	}
	return AgentID(prefix + strings.Repeat("0", 64-len(prefix)))
}

func queueLen(q *agentDownQueue) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

func addTestAgent(b *Broker, id AgentID) *adapterReg {
	c := &adapterReg{id: id, out: newAgentDownQueue()}
	a := &agent{
		id:     id,
		name:   "worker",
		status: "idle",
		public: make(map[string]string),
	}
	a.regs = append(a.regs, c)
	c.agent = a
	b.agents[id] = a
	return c
}

// TestRecomputeRefsPushesChanges checks that recomputing refs introduces agents
// silently and then pushes the ref and address changes of a removal.
func TestRecomputeRefsPushesChanges(t *testing.T) {
	tb := newTestBroker(t)
	b := tb.b

	first := testAgentID("aaaaaa0")
	second := testAgentID("aaaaaa1")
	third := testAgentID("bbbbbb0")

	b.mu.Lock()
	firstConn := addTestAgent(b, first)
	secondConn := addTestAgent(b, second)
	thirdConn := addTestAgent(b, third)
	b.recomputeRefsLocked()
	lengths := []int{len(b.agents[first].ref), len(b.agents[second].ref), len(b.agents[third].ref)}
	b.mu.Unlock()

	if lengths[0] != 7 || lengths[1] != 7 || lengths[2] != 6 {
		t.Fatalf("ref lengths after first recompute = %v, want [7 7 6]", lengths)
	}

	// The first recompute introduced all three agents; it must not have pushed
	// agent_changed to the streams.
	if n := queueLen(firstConn.out); n != 0 {
		t.Fatalf("first recompute queued %d events for the first agent, want 0", n)
	}
	tb.topics.ResetCalls()

	b.mu.Lock()
	delete(b.agents, second)
	b.recomputeRefsLocked()
	firstLen := len(b.agents[first].ref)
	thirdLen := len(b.agents[third].ref)
	firstQueued := queueLen(firstConn.out)
	secondQueued := queueLen(secondConn.out)
	thirdQueued := queueLen(thirdConn.out)
	b.mu.Unlock()

	if firstLen != 6 || thirdLen != 6 {
		t.Fatalf("ref lengths after removing the second agent = %d, %d, want 6, 6", firstLen, thirdLen)
	}
	if firstQueued != 1 || secondQueued != 0 || thirdQueued != 0 {
		t.Fatalf("agent_changed queued to [first second third] = [%d %d %d], want [1 0 0]",
			firstQueued, secondQueued, thirdQueued)
	}
	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 1 || calls[0].Agent != first {
		t.Fatalf("AgentChanged calls = %v, want exactly one for %s", calls, first)
	}
}

// TestSameNameRegistrationPushesSiblingAddress checks that registering a second
// agent with the same name pushes the new disambiguated address to the first
// agent's stream even though its ref does not change.
func TestSameNameRegistrationPushesSiblingAddress(t *testing.T) {
	tb := newTestBroker(t)
	first := registerAgentAs(t, tb, nil, "w")
	registerAgentAs(t, tb, nil, "w")

	event := first.changed(eventTimeout)
	snap, ok := tb.b.lookupAgent(first.id)
	if !ok {
		t.Fatal("the first agent left the table")
	}
	if !strings.Contains(snap.Address, " [") {
		t.Fatalf("first address = %q, want a disambiguation ref", snap.Address)
	}
	if event.GetAgentAddress() != snap.Address {
		t.Fatalf("agent_changed address = %q, want %q", event.GetAgentAddress(), snap.Address)
	}
}

// TestSameNameUnregistrationPushesSiblingAddress checks that the first agent's
// stream hears when a same-named sibling leaves and its address drops the ref.
func TestSameNameUnregistrationPushesSiblingAddress(t *testing.T) {
	tb := newTestBroker(t)
	first := registerAgentAs(t, tb, nil, "w")
	second := registerAgentAs(t, tb, nil, "w")

	// Consume the change the second registration caused.
	first.changed(eventTimeout)

	second.close()
	event := first.changed(eventTimeout)
	if event.GetAgentAddress() != "w@hostA" {
		t.Fatalf("agent_changed address after the sibling left = %q, want w@hostA", event.GetAgentAddress())
	}
}

// TestLookupAndAllAgents checks that lookupAgent and allAgents return the
// registered agents and that unregistering one leaves the other.
func TestLookupAndAllAgents(t *testing.T) {
	tb := newTestBroker(t)
	one := registerAgentAs(t, tb, nil, "one")
	two := registerAgentAs(t, tb, nil, "two")

	snapshot, ok := tb.b.lookupAgent(one.id)
	if !ok {
		t.Fatalf("lookupAgent(%s) = not found", one.id)
	}
	if snapshot.Name != "one" || snapshot.Address != "one@hostA" {
		t.Fatalf("snapshot = %+v, want name one and address one@hostA", snapshot)
	}
	if snapshot.ID != one.id {
		t.Fatalf("snapshot ID = %q, want %q", snapshot.ID, one.id)
	}
	if snapshot.Hand == nil {
		t.Fatal("snapshot Hand is nil")
	}

	all := tb.b.allAgents()
	if len(all) != 2 {
		t.Fatalf("allAgents returned %d agents, want 2", len(all))
	}
	if all[0].ID > all[1].ID {
		t.Fatalf("allAgents is not sorted: %s then %s", all[0].ID, all[1].ID)
	}

	one.close()
	waitForReg(t, "first agent to leave the table", func() bool {
		_, ok := tb.b.lookupAgent(one.id)
		return !ok
	})
	if _, ok := tb.b.lookupAgent(two.id); !ok {
		t.Fatal("the second agent disappeared with the first")
	}
}

// TestOnUnregisterCalledOutsideLock checks that an unregistration hook runs
// outside Broker.mu.
func TestOnUnregisterCalledOutsideLock(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "leaver")

	called := make(chan AgentID, 1)
	tb.b.onUnregister(func(got AgentID) {
		// allAgents takes b.mu; the hook must run outside it.
		_ = tb.b.allAgents()
		called <- got
	})

	a.close()
	select {
	case got := <-called:
		if got != a.id {
			t.Fatalf("onUnregister got %s, want %s", got, a.id)
		}
	case <-time.After(eventTimeout):
		t.Fatal("onUnregister was not called in time")
	}
}

func regCallerContext(uid uint32) context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: uid}},
	})
}

// TestAgentForChecksAccount checks that agentFor refuses an agent of another
// account and an unknown id.
func TestAgentForChecksAccount(t *testing.T) {
	tb := newTestBroker(t)
	registered := registerAgentAs(t, tb, nil, "mine")
	id := registered.id

	self := regCallerContext(uint32(os.Geteuid()))
	a, err := tb.b.agentFor(self, string(id))
	if err != nil {
		t.Fatalf("agentFor for the owning account: %v", err)
	}
	if a.id != id {
		t.Fatalf("agentFor returned %s, want %s", a.id, id)
	}

	other := regCallerContext(uint32(os.Geteuid()) + 1)
	if _, err := tb.b.agentFor(other, string(id)); errorCode(err) != localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED {
		t.Fatalf("agentFor for another account = %v, want not_registered", err)
	}
	if _, err := tb.b.agentFor(self, string(testAgentID("dddddd0"))); errorCode(err) != localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED {
		t.Fatalf("agentFor for an unknown id = %v, want not_registered", err)
	}
}

// TestStatusValueMapping checks that session statuses map to the topic value
// and the local interface enum, with unknown values empty or unspecified.
func TestStatusValueMapping(t *testing.T) {
	cases := []struct {
		status string
		topic  string
		proto  localpb.AgentStatus
	}{
		{"idle", "idle", localpb.AgentStatus_AGENT_STATUS_IDLE},
		{"busy", "busy", localpb.AgentStatus_AGENT_STATUS_BUSY},
		{"waiting", "waiting", localpb.AgentStatus_AGENT_STATUS_WAITING},
		{"shell", "shell", localpb.AgentStatus_AGENT_STATUS_SHELL},
		{"weird", "", localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
		{"", "", localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
	}
	for _, tc := range cases {
		if got := topicStatus(tc.status); got != tc.topic {
			t.Errorf("topicStatus(%q) = %q, want %q", tc.status, got, tc.topic)
		}
		if got := statusToProto(tc.status); got != tc.proto {
			t.Errorf("statusToProto(%q) = %v, want %v", tc.status, got, tc.proto)
		}
	}
}

type failingConfig struct {
	ConfigSource
	fail bool
}

func (c *failingConfig) Get(key string) (config.Value, error) {
	if c.fail {
		return config.Value{}, errors.New("config is closed")
	}
	return c.ConfigSource.Get(key)
}

// TestLocalAliasKeepsLastValueAfterGetFailure checks that localAlias keeps
// returning the last valid alias once Config.Get fails during shutdown.
func TestLocalAliasKeepsLastValueAfterGetFailure(t *testing.T) {
	cfg := &failingConfig{ConfigSource: newFakeConfig(t.TempDir())}
	b, err := New(Deps{Config: cfg, Topics: newFakeTopics()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(b.Stop)

	b.mu.Lock()
	got := b.localAlias()
	b.mu.Unlock()
	if got != "hostA" {
		t.Fatalf("localAlias before the failure = %q, want hostA", got)
	}

	cfg.fail = true
	b.mu.Lock()
	got = b.localAlias()
	b.mu.Unlock()
	if got != "hostA" {
		t.Fatalf("localAlias after a failed Get = %q, want the last valid alias hostA", got)
	}
}

// TestCrossAccountOwnerAddressKeepsNoRef checks that the owner keeps its
// ref-free address when a second account registers the same name and only the
// second account carries a ref.
func TestCrossAccountOwnerAddressKeepsNoRef(t *testing.T) {
	f := newCollisionFixture(t)

	snap, ok := f.b.lookupAgent(f.victimID)
	if !ok {
		t.Fatal("the owner is not in the table")
	}
	if want := "worker@hostA"; snap.Address != want {
		t.Fatalf("the owner's address = %q, want the unchanged %q", snap.Address, want)
	}

	other, ok := f.b.lookupAgent(f.attackerID)
	if !ok {
		t.Fatal("the other account is not in the table")
	}
	_, ref, _, ok := splitAddress(other.Address)
	if !ok {
		t.Fatalf("the other account's address %q does not parse", other.Address)
	}
	if ref != f.attackerRef || len(ref) != 12 {
		t.Fatalf("the other account's address %q carries ref %q, want its full 12-character %q",
			other.Address, ref, f.attackerRef)
	}
}

// TestCrossAccountOwnerSignatureKeepsNoRef checks that the owner's outgoing
// signature stays ref-free when another account registers the same name.
func TestCrossAccountOwnerSignatureKeepsNoRef(t *testing.T) {
	f := newCollisionFixture(t)
	owner := f.agents.views[string(f.victimID)]

	if err := f.d.Send(context.Background(), owner, "observer@hostA", "hello"); err != nil {
		t.Fatalf("send from the owner: %v", err)
	}
	calls := f.inboxes[string(f.callerID)].Calls()
	if len(calls) != 1 {
		t.Fatalf("the observer received %d messages, want 1", len(calls))
	}
	if want := "worker@hostA#010000000000"; calls[0].Sig != want {
		t.Fatalf("the owner's signature = %q, want the unchanged %q", calls[0].Sig, want)
	}
}

// TestCrossAccountMemberCarriesAccountAndRefRequired checks the roster entry a
// peer receives: the owner is not ref-required while the other account is, and
// each entry names the account that registered it.
func TestCrossAccountMemberCarriesAccountAndRefRequired(t *testing.T) {
	f := newCollisionFixture(t)

	owner, ok := f.tb.topics.Roster(f.victimID)
	if !ok {
		t.Fatal("no roster entry for the owner")
	}
	if owner.RefRequired {
		t.Fatal("the owner's roster entry is ref_required, want false")
	}
	if want := "acct1001"; owner.Account != want {
		t.Fatalf("the owner's roster account = %q, want %q", owner.Account, want)
	}

	other, ok := f.tb.topics.Roster(f.attackerID)
	if !ok {
		t.Fatal("no roster entry for the other account")
	}
	if !other.RefRequired {
		t.Fatal("the other account's roster entry is not ref_required, want true")
	}
	if want := "acct1002"; other.Account != want {
		t.Fatalf("the other account's roster account = %q, want %q", other.Account, want)
	}
}

// TestCrossAccountMemberAccountSanitized checks that a publisher whose account
// name is not a legal member name sends an empty account instead of one the
// receiver would reject, so the member entry itself still crosses the link.
func TestCrossAccountMemberAccountSanitized(t *testing.T) {
	tb := newTestBroker(t)
	b := tb.b
	id := testAgentID("eeeeee1")

	b.mu.Lock()
	insertCrossAccountAgent(b, id, "worker", 1001, 1)
	b.agents[id].caller.Username = "a@b"
	b.recordNameOwnerLocked("worker", 1001, 1001, tb.clock.Now())
	b.recomputeRefsLocked()
	b.mu.Unlock()

	roster, ok := tb.topics.Roster(id)
	if !ok {
		t.Fatal("no roster entry for the agent")
	}
	if roster.Account != "" {
		t.Fatalf("roster account = %q, want it cleared: a@b is not a legal member name", roster.Account)
	}
}

// TestCrossAccountSameAccountDuplicatesCarryRef checks that two Agents of the
// same account named alike both carry a ref.
func TestCrossAccountSameAccountDuplicatesCarryRef(t *testing.T) {
	tb := newTestBroker(t)
	b := tb.b
	first := testAgentID("dddddd1")
	second := testAgentID("dddddd2")

	b.mu.Lock()
	insertCrossAccountAgent(b, first, "worker", 1001, 1)
	insertCrossAccountAgent(b, second, "worker", 1001, 2)
	b.recordNameOwnerLocked("worker", 1001, 1001, tb.clock.Now())
	b.recomputeRefsLocked()
	b.mu.Unlock()

	for _, id := range []AgentID{first, second} {
		snap, ok := b.lookupAgent(id)
		if !ok {
			t.Fatalf("agent %s is not in the table", id)
		}
		_, ref, _, ok := splitAddress(snap.Address)
		if !ok || ref == "" {
			t.Fatalf("same-account duplicate %s address = %q, want one carrying a ref", id, snap.Address)
		}
	}
}

// TestCrossAccountOwnershipTransferRemovesRef checks the 7-day release: once
// the departed owner's name is released, the account still holding it loses the
// ref, and its registration streams learn about the address change.
func TestCrossAccountOwnershipTransferRemovesRef(t *testing.T) {
	f := newCollisionFixture(t)
	removeNameOwnerAgent(f.b, f.victimID)
	f.agents.refresh(f.b, f.inboxes)

	snap, ok := f.b.lookupAgent(f.attackerID)
	if !ok {
		t.Fatal("the other account is not in the table")
	}
	if _, ref, _, ok := splitAddress(snap.Address); !ok || len(ref) != 12 {
		t.Fatalf("after the owner leaves, the other account's address = %q, want a 12-character ref", snap.Address)
	}

	before := len(f.tb.topics.AgentChangedCalls())
	f.tb.clock.Advance(nameOwnerRetention)
	f.b.nameOwnerScan()

	snap, ok = f.b.lookupAgent(f.attackerID)
	if !ok {
		t.Fatal("the other account left the table")
	}
	if want := "worker@hostA"; snap.Address != want {
		t.Fatalf("after the transfer the address = %q, want %q", snap.Address, want)
	}
	if roster, ok := f.tb.topics.Roster(f.attackerID); !ok || roster.RefRequired {
		t.Fatalf("after the transfer the roster entry = %+v, want ref_required false", roster)
	}

	found := false
	for _, c := range f.tb.topics.AgentChangedCalls()[before:] {
		if c.Agent == f.attackerID {
			found = true
		}
	}
	if !found {
		t.Fatalf("no agent_changed was pushed for the other account after the transfer: %v",
			f.tb.topics.AgentChangedCalls()[before:])
	}
}

// TestSenderFieldOfEmptyWhereFormatSenderNotOK checks that the sender field is
// empty where FormatSender reports not ok: a name that cleans to nothing, an
// invalid alias or an invalid ref.
func TestSenderFieldOfEmptyWhereFormatSenderNotOK(t *testing.T) {
	cases := []struct {
		name  string
		agent string
		ref   string
		alias string
	}{
		{name: "cleaned name empty", agent: "<>", ref: "abcdef"},
		{name: "invalid alias", agent: "worker", ref: "abcdef", alias: "bad alias"},
		{name: "invalid ref", agent: "worker", ref: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTestBroker(t, withSelfPairing())
			if tc.alias != "" {
				setLocalAlias(t, tb, tc.alias)
			}
			b := tb.b
			id := testAgentID("8877660")

			b.mu.Lock()
			a := addTestAgent(b, id).agent
			a.name = tc.agent
			a.ref = tc.ref
			alias := b.localAlias()
			needRef := b.nameNeedsRefLocked(a)
			got := b.senderFieldOf(a)
			_, ok := FormatSender(tc.agent, tc.ref, alias, needRef, [32]byte(fp(0x01)))
			b.mu.Unlock()

			if ok {
				t.Fatalf("FormatSender(%q, %q, %q, %v, ...) = ok, want not ok", tc.agent, tc.ref, alias, needRef)
			}
			if got != "" {
				t.Fatalf("senderFieldOf = %q, want the empty string", got)
			}
		})
	}
}

// TestSenderFieldOfUsesZeroFingerprintWithoutPairing checks that the sender
// field renders with the zero fingerprint when no pairing supplies one.
func TestSenderFieldOfUsesZeroFingerprintWithoutPairing(t *testing.T) {
	tb := newTestBroker(t)
	b := tb.b
	id := testAgentID("8877661")

	b.mu.Lock()
	a := addTestAgent(b, id).agent
	a.name = "worker"
	a.ref = "abcdef"
	got := b.senderFieldOf(a)
	b.mu.Unlock()

	if want := "worker@hostA#000000000000"; got != want {
		t.Fatalf("senderFieldOf = %q, want %q", got, want)
	}
}

// TestUnregisterEndsSessionEntry checks that removing a session-bound agent
// ends its live entry with the topics, public flags and descriptions it held
// at that moment, before its membership is cleared.
func TestUnregisterEndsSessionEntry(t *testing.T) {
	tb := newTestBroker(t)
	b := tb.b
	id := testAgentID("session-rm")
	uid := uint32(7)
	c := &adapterReg{id: id, out: newAgentDownQueue()}
	a := &agent{
		id:     id,
		name:   "worker",
		caller: Caller{UID: uid},
		public: map[string]string{"t1": "project"},
	}
	a.regs = append(a.regs, c)
	c.agent = a
	tb.topics.AgentChanged(id, Member{Name: "worker"})
	for _, name := range []string{"t1", "t2"} {
		if err := tb.topics.Join(id, name); err != nil {
			t.Fatalf("Join(%s): %v", name, err)
		}
	}
	now := tb.clock.Now()
	key := testSessionKey(10, 100, "S")

	b.accountTopicMu.Lock()
	b.mu.Lock()
	b.agents[id] = a
	e := b.sessions.newLiveLocked(uid, key, a, nil, now.Add(-time.Hour))
	stops := b.unregisterLockedWithHolder(a, agentHolder{UID: uid})
	b.unlockAndNotify(stops)
	b.accountTopicMu.Unlock()

	if a.session != nil {
		t.Fatal("the removed agent still points to a live session entry")
	}
	b.mu.Lock()
	ended := b.sessions.byKey[sessionTableKey{uid: uid, key: key}]
	b.mu.Unlock()
	if ended == nil || ended != e {
		t.Fatalf("held entry after removal = %v, want the ended live entry %v", ended, e)
	}
	if ended.agent != nil {
		t.Fatalf("ended entry agent = %v, want nil", ended.agent)
	}
	if ended.name != "worker" {
		t.Fatalf("ended entry name = %q, want worker", ended.name)
	}
	if !ended.endedAt.Equal(now) || ended.endSeq == 0 {
		t.Fatalf("ended entry endedAt = %s, endSeq = %d, want %s and a nonzero endSeq", ended.endedAt, ended.endSeq, now)
	}
	want := []sessionTopic{
		{name: "t1", public: true, description: "project"},
		{name: "t2"},
	}
	if len(ended.topics) != len(want) {
		t.Fatalf("ended topics = %+v, want %+v", ended.topics, want)
	}
	for i := range want {
		if ended.topics[i] != want[i] {
			t.Fatalf("ended topics[%d] = %+v, want %+v", i, ended.topics[i], want[i])
		}
	}
	if got := tb.topics.TopicsOf(id); len(got) != 0 {
		t.Fatalf("membership after removal = %v, want none", got)
	}
}
