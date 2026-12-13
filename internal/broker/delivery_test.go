package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

// TestNotSentMessagePrefix pins the fixed prefix of a certainly-not-delivered
// error.
func TestNotSentMessagePrefix(t *testing.T) {
	err := notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND, "x %d", 1)
	if err.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("Code = %v, want NOT_FOUND", err.Code)
	}
	if err.Message != "Not sent: x 1" {
		t.Fatalf("Message = %q, want %q", err.Message, "Not sent: x 1")
	}
	if len(err.Origin) != 0 {
		t.Fatalf("Origin = %x, want empty", err.Origin)
	}
}

// TestUnknownResultCode pins the code and prefix of an unknown result.
func TestUnknownResultCode(t *testing.T) {
	err := unknownResult("y")
	if err.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", err.Code)
	}
	const prefix = "Delivery unknown: "
	if len(err.Message) < len(prefix) || err.Message[:len(prefix)] != prefix {
		t.Fatalf("Message = %q, want prefix %q", err.Message, prefix)
	}
	if len(err.Origin) != 0 {
		t.Fatalf("Origin = %x, want empty", err.Origin)
	}
}

// TestNotSentToStatus checks that this unit's errors convert to one ErrorDetail
// with the same code and message and an empty fingerprint.
func TestNotSentToStatus(t *testing.T) {
	err := notSent(localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE, "z")
	st, ok := status.FromError(toStatus(err))
	if !ok {
		t.Fatalf("toStatus did not return a status error")
	}
	details := st.Details()
	if len(details) != 1 {
		t.Fatalf("details = %d, want exactly 1", len(details))
	}
	d, ok := details[0].(*localpb.ErrorDetail)
	if !ok {
		t.Fatalf("detail type = %T, want *localpb.ErrorDetail", details[0])
	}
	if d.Code != localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE {
		t.Fatalf("detail code = %v, want NOT_VISIBLE", d.Code)
	}
	if d.Message != "Not sent: z" {
		t.Fatalf("detail message = %q, want %q", d.Message, "Not sent: z")
	}
	if len(d.OriginatingBrokerFingerprint) != 0 {
		t.Fatalf("detail fingerprint = %x, want empty", d.OriginatingBrokerFingerprint)
	}
}

// The two inbox socket paths below derive IDs that share the same first six
// characters, which the fixture relies on; do not change them.
const (
	collisionVictimPath   = "/run/user/1001/claude/agents/sess-00000af3.sock"
	collisionAttackerPath = "/run/user/1001/claude/agents/sess-00000e42.sock"
)

func crossAccountID(t *testing.T, path string) AgentID {
	t.Helper()
	id, cleaned, err := AgentIDFor(path)
	if err != nil {
		t.Fatalf("AgentIDFor(%q): %v", path, err)
	}
	if cleaned != path {
		t.Fatalf("AgentIDFor cleaned %q to %q, want the path unchanged", path, cleaned)
	}
	return id
}

// insertCrossAccountAgent adds an agent to b's table. Callers must hold
// Broker.mu.
func insertCrossAccountAgent(b *Broker, id AgentID, name string, uid uint32, seq uint64) {
	b.agents[id] = &agent{
		id:         id,
		name:       name,
		caller:     Caller{UID: uid, Username: fmt.Sprintf("acct%d", uid)},
		accountKey: uid,
		seq:        seq,
		public:     make(map[string]string),
	}
}

type crossAccountAgents struct {
	mu    sync.Mutex
	views map[string]agentView
}

func newCrossAccountAgents() *crossAccountAgents {
	return &crossAccountAgents{views: make(map[string]agentView)}
}

func (a *crossAccountAgents) refresh(b *Broker, hands map[string]*scriptedHandoff) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.views = make(map[string]agentView)
	for _, s := range b.allAgents() {
		v := viewOf(s)
		if h, ok := hands[v.ID]; ok {
			v.Hand = h
		}
		a.views[v.ID] = v
	}
}

func (a *crossAccountAgents) Lookup(id string) (agentView, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	v, ok := a.views[id]
	return v, ok
}

func (a *crossAccountAgents) All() []agentView {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]agentView, 0, len(a.views))
	for _, v := range a.views {
		out = append(out, v)
	}
	return out
}

var _ localAgents = (*crossAccountAgents)(nil)

func newCollisionDelivery(agents *crossAccountAgents, topics *deliveryTopics, logs *syncBuffer) *delivery {
	var level slog.LevelVar
	level.Set(slog.LevelDebug)
	return newDelivery(deliveryDeps{
		Agents:   agents,
		Topics:   topics,
		Peers:    &deliveryPeers{aliases: make(map[string]peerID), self: fakenetPeer(1), selfAlias: "hostA"},
		Settings: newFakeSettings(defaultSendSettings(), "hostA"),
		Log:      runlog.NewLogger(logs, &level),
	})
}

type collisionFixture struct {
	tb           *testBroker
	b            *Broker
	victimID     AgentID
	attackerID   AgentID
	callerID     AgentID
	sharedPrefix string
	attackerRef  string
	inboxes      map[string]*scriptedHandoff
	agents       *crossAccountAgents
	logs         *syncBuffer
	d            *delivery
	caller       agentView
}

func newCollisionFixture(t *testing.T) *collisionFixture {
	t.Helper()
	tb := newTestBroker(t)
	b := tb.b

	f := &collisionFixture{
		tb:         tb,
		b:          b,
		victimID:   crossAccountID(t, collisionVictimPath),
		attackerID: crossAccountID(t, collisionAttackerPath),
		callerID:   crossAccountID(t, "/run/user/1003/claude/agents/observer.sock"),
		inboxes:    make(map[string]*scriptedHandoff),
		agents:     newCrossAccountAgents(),
		logs:       &syncBuffer{},
	}
	f.sharedPrefix = string(f.victimID[:6])
	if string(f.attackerID[:6]) != f.sharedPrefix {
		t.Fatalf("the fixture paths no longer share a six-character ID prefix: %q vs %q",
			f.victimID[:6], f.attackerID[:6])
	}
	if string(f.victimID[:7]) == string(f.attackerID[:7]) {
		t.Fatalf("the fixture paths share a seven-character prefix %q; the test needs them to differ after six",
			f.victimID[:7])
	}

	b.mu.Lock()
	insertCrossAccountAgent(b, f.victimID, "worker", 1001, 1)
	insertCrossAccountAgent(b, f.callerID, "observer", 1003, 2)
	b.recordNameOwnerLocked("worker", 1001, 1001, tb.clock.Now())
	b.recomputeRefsLocked()
	ownerRef := b.agents[f.victimID].ref
	b.mu.Unlock()
	if ownerRef != f.sharedPrefix {
		t.Fatalf("the owner's first ref = %q, want the six-character prefix %q", ownerRef, f.sharedPrefix)
	}

	b.mu.Lock()
	insertCrossAccountAgent(b, f.attackerID, "worker", 1002, 3)
	b.recomputeRefsLocked()
	f.attackerRef = b.agents[f.attackerID].ref
	ownerRefWithDuplicate := b.agents[f.victimID].ref
	b.mu.Unlock()

	wantOwnerRef := ComputeRefs([]AgentID{f.victimID, f.attackerID, f.callerID})[f.victimID]
	if ownerRefWithDuplicate != wantOwnerRef {
		t.Fatalf("the owner's ref with a duplicate name = %q, want the shortest unique prefix %q",
			ownerRefWithDuplicate, wantOwnerRef)
	}
	if len(ownerRefWithDuplicate) >= 12 {
		t.Fatalf("the owner's ref = %q, want it shorter than 12 characters", ownerRefWithDuplicate)
	}

	for _, id := range []AgentID{f.victimID, f.attackerID, f.callerID} {
		f.inboxes[string(id)] = newScriptedHandoff()
	}
	topics := &deliveryTopics{
		local: map[string][]string{
			string(f.victimID):   {"t1"},
			string(f.attackerID): {"t1"},
			string(f.callerID):   {"t1"},
		},
		remote: make(map[peerID][]deliveryRemoteEntry),
	}
	f.d = newCollisionDelivery(f.agents, topics, f.logs)
	f.agents.refresh(b, f.inboxes)
	f.caller = f.agents.views[string(f.callerID)]
	return f
}

func (f *collisionFixture) send(to, text string) error {
	return f.d.Send(context.Background(), f.caller, to, text)
}

func (f *collisionFixture) setLocalAlias(alias string) {
	f.d.deps.Settings.(*fakeSettings).SetLocalAlias(alias)
}

// TestCrossAccountCollidingRefDoesNotReachOtherAccount checks that a short ref
// held for the owner does not reach another account whose ID collides on those
// six characters.
func TestCrossAccountCollidingRefDoesNotReachOtherAccount(t *testing.T) {
	f := newCollisionFixture(t)

	removeNameOwnerAgent(f.b, f.victimID)
	f.agents.refresh(f.b, f.inboxes)

	err := f.send(fmt.Sprintf("worker [%s]@hostA", f.sharedPrefix), "stolen?")
	if err == nil {
		t.Fatal("a send to the departed owner's short ref succeeded, want not_found")
	}
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found (message %q)", got, err)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 0 {
		t.Fatalf("the other account received %d messages through the owner's short ref, want 0", got)
	}

	if len(f.attackerRef) != 12 {
		t.Fatalf("the other account's ref = %q (%d characters), want 12", f.attackerRef, len(f.attackerRef))
	}
	if err := f.send(fmt.Sprintf("worker [%s]@hostA", f.attackerRef), "real"); err != nil {
		t.Fatalf("send to the full 12-character ref: %v", err)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 1 {
		t.Fatalf("the other account received %d messages through its full ref, want 1", got)
	}
}

// TestCrossAccountPrefixNameShortRefDoesNotReach checks that an Agent named
// worker2 whose ID collides with the owner's short ref cannot answer an address
// that names worker.
func TestCrossAccountPrefixNameShortRefDoesNotReach(t *testing.T) {
	f := newCollisionFixture(t)

	f.b.mu.Lock()
	f.b.agents[f.attackerID].name = "worker2"
	f.b.recomputeRefsLocked()
	f.b.mu.Unlock()
	removeNameOwnerAgent(f.b, f.victimID)
	f.agents.refresh(f.b, f.inboxes)

	err := f.send(fmt.Sprintf("worker [%s]@hostA", f.sharedPrefix), "stolen?")
	if err == nil {
		t.Fatal("a prefix-named Agent answered a short ref meant for worker")
	}
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found (message %q)", got, err)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 0 {
		t.Fatalf("the prefix-named Agent received %d messages, want 0", got)
	}
}

// TestCrossAccountNonOwnerRefIsTwelve checks that the account not owning a name
// carries twelve characters while the owner keeps the shortest prefix.
func TestCrossAccountNonOwnerRefIsTwelve(t *testing.T) {
	f := newCollisionFixture(t)
	if len(f.attackerRef) != 12 {
		t.Fatalf("the other account's ref = %q (%d characters), want 12", f.attackerRef, len(f.attackerRef))
	}
	if f.sharedPrefix != f.attackerRef[:6] {
		t.Fatalf("the other account's ref %q does not start with the shared prefix %q", f.attackerRef, f.sharedPrefix)
	}

	snap, ok := f.b.lookupAgent(f.attackerID)
	if !ok {
		t.Fatal("the other account left the table")
	}
	_, ref, _, ok := splitAddress(snap.Address)
	if !ok {
		t.Fatalf("the other account's address %q does not parse", snap.Address)
	}
	if len(ref) != 12 {
		t.Fatalf("the other account's address %q carries a %d-character ref, want 12", snap.Address, len(ref))
	}
}

// TestCrossAccountShortRefSelectsOwnerWhilePresent checks that while the owner
// holds the name a shared short ref selects it and never the other account.
func TestCrossAccountShortRefSelectsOwnerWhilePresent(t *testing.T) {
	f := newCollisionFixture(t)

	if err := f.send(fmt.Sprintf("worker [%s]@hostA", f.sharedPrefix), "hello"); err != nil {
		t.Fatalf("send to the owner's short ref: %v", err)
	}
	if got := len(f.inboxes[string(f.victimID)].Calls()); got != 1 {
		t.Fatalf("the owner received %d messages, want 1", got)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 0 {
		t.Fatalf("the other account received %d messages while the owner was present, want 0", got)
	}
}

// TestCrossAccountSameAccountRefsUnchanged checks that two same-account Agents
// named alike keep their ComputeRefs refs and are not pinned.
func TestCrossAccountSameAccountRefsUnchanged(t *testing.T) {
	tb := newTestBroker(t)
	b := tb.b
	first := testAgentID("aaaaaa1")
	second := testAgentID("aaaaaa2")

	b.mu.Lock()
	insertCrossAccountAgent(b, first, "dup", 1001, 1)
	insertCrossAccountAgent(b, second, "dup", 1001, 2)
	b.recordNameOwnerLocked("dup", 1001, 1001, tb.clock.Now())
	b.recomputeRefsLocked()
	gotFirst := b.agents[first].ref
	gotSecond := b.agents[second].ref
	b.mu.Unlock()

	want := ComputeRefs([]AgentID{first, second})
	if gotFirst != want[first] || gotSecond != want[second] {
		t.Fatalf("refs = %q, %q, want the ComputeRefs values %q, %q",
			gotFirst, gotSecond, want[first], want[second])
	}
	if len(gotFirst) >= 12 || len(gotSecond) >= 12 {
		t.Fatalf("refs = %q, %q, want both shorter than 12: a same-account name must not be pinned",
			gotFirst, gotSecond)
	}
}

// TestCrossAccountTruncatedNameCannotAnswerShortRef checks that a truncated long
// name cannot answer the owner's short ref, locally or across a link.
func TestCrossAccountTruncatedNameCannotAnswerShortRef(t *testing.T) {
	f := newCollisionFixture(t)
	longName := "worker" + strings.Repeat("x", 60)

	f.b.mu.Lock()
	f.b.agents[f.attackerID].name = longName
	f.b.recomputeRefsLocked()
	f.b.mu.Unlock()
	removeNameOwnerAgent(f.b, f.victimID)
	f.agents.refresh(f.b, f.inboxes)

	if err := f.send(fmt.Sprintf("worker [%s]@hostA", f.sharedPrefix), "stolen?"); err == nil {
		t.Fatal("a truncated long name answered the owner's short ref")
	} else if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found (message %q)", got, err)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 0 {
		t.Fatalf("the truncated long name received %d messages, want 0", got)
	}

	for _, memberRef := range []string{f.sharedPrefix, f.attackerRef} {
		cands := remoteCandidates(
			[]remoteMember{{Name: longName, Ref: memberRef}},
			func(remoteMember) bool { return true }, resolveTestAddr)
		for _, query := range []parsedAddress{
			{Name: "worker", Ref: f.sharedPrefix, Alias: "h"},
			{Name: "worker", Ref: f.attackerRef, Alias: "h"},
		} {
			_, err := pickTarget(query, cands, remoteRefMatch, "on hostA")
			if err == nil {
				t.Fatalf("member ref %q, query %+v: the truncated long name was selected", memberRef, query)
			}
			if err.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
				t.Fatalf("member ref %q, query %+v: code = %v, want not_found", memberRef, query, err.Code)
			}
		}
	}
}

// TestCrossAccountTruncatedNameShortRefAtAnyAlias checks that a name shortened
// to the victim's at some alias length still cannot be reached by a short ref.
func TestCrossAccountTruncatedNameShortRefAtAnyAlias(t *testing.T) {
	f := newCollisionFixture(t)
	const alias = "aaaaaaaaaaaaaaaaaa"
	f.setLocalAlias(alias)

	victimName := strings.Repeat("v", 30)
	attackerName := victimName + strings.Repeat("x", 20)

	f.b.mu.Lock()
	f.b.agents[f.victimID].name = victimName
	f.b.agents[f.attackerID].name = attackerName
	f.b.recordNameOwnerLocked(victimName, 1001, 1001, f.tb.clock.Now())
	f.b.recomputeRefsLocked()
	f.b.mu.Unlock()

	removeNameOwnerAgent(f.b, f.victimID)
	f.agents.refresh(f.b, f.inboxes)

	f.b.mu.Lock()
	attackerRef := f.b.agents[f.attackerID].ref
	f.b.mu.Unlock()
	if len(attackerRef) != 12 {
		t.Fatalf("the attacker's ref = %q (%d characters), want the full 12 the truncation forces", attackerRef, len(attackerRef))
	}

	rendered := FormatDisplay(attackerName, attackerRef, alias, true)
	renderedName, renderedRef, _, ok := splitAddress(rendered)
	if !ok {
		t.Fatalf("the attacker's rendered address %q does not parse", rendered)
	}
	if renderedName != victimName || renderedRef != attackerRef {
		t.Fatalf("the attacker's rendered address %q has name %q ref %q, want name %q ref %q",
			rendered, renderedName, renderedRef, victimName, attackerRef)
	}
	if !strings.HasPrefix(attackerRef, f.sharedPrefix) {
		t.Fatalf("the attacker's ref %q does not start with the victim's six-character ref %q", attackerRef, f.sharedPrefix)
	}

	err := f.send(fmt.Sprintf("%s [%s]@%s", victimName, f.sharedPrefix, alias), "stolen?")
	if err == nil {
		t.Fatal("a short ref selected the other account through the truncated name")
	}
	if got := errorCode(err); got != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("code = %v, want not_found (message %q)", got, err)
	}
	if got := len(f.inboxes[string(f.attackerID)].Calls()); got != 0 {
		t.Fatalf("the other account received %d messages, want 0", got)
	}
}

// TestReceiveTruncatedNameFromOtherAliasLength checks that a reply carrying an
// address truncated under another Broker's alias length reaches the target.
func TestReceiveTruncatedNameFromOtherAliasLength(t *testing.T) {
	const (
		shortAlias = "abc"
		longAlias  = "abcdefghijklmnopqrstuvwx"
	)
	longName := strings.Repeat("n", 50)

	deliver := func(t *testing.T, senderAlias, receiverAlias string) {
		t.Helper()
		hand := newScriptedHandoff()
		target := handTestAgent(longName, "alias-length", 0, hand)
		target.Ref = target.ID[:12]

		f := newReceiveFixture(t, defaultReceiveSettings(), target)
		f.setHand(target.ID, hand)
		f.peers.effective[f.peer] = receiverAlias
		sender := remoteMember{Name: "sender", Ref: "1a2b3c"}
		f.member(sender, "t1")
		f.share(target.ID, "t1")
		f.d.register()
		f.net.setUp(f.peer, f.self, true)

		addr := FormatDisplay(longName, target.Ref, senderAlias, true)
		name, ref, _, ok := splitAddress(addr)
		if !ok {
			t.Fatalf("the address the caller saw, %q, does not parse", addr)
		}
		if ref != target.Ref {
			t.Fatalf("the address the caller saw carries ref %q, want %q", ref, target.Ref)
		}
		frame := f.requestFrame(sender, agentView{Name: name, Ref: ref}, "hello", time.Second)
		reply, sent, err := f.net.end(f.peer).Request(context.Background(), f.self, frame)
		if err != nil {
			t.Fatalf("Request: %v", err)
		}
		if !sent {
			t.Fatal("Request sent = false, want true")
		}
		wantDelivered(t, reply)
		if got := hand.Count(); got != 1 {
			t.Fatalf("the target received %d messages, want 1", got)
		}
	}

	t.Run("different alias lengths", func(t *testing.T) {
		deliver(t, shortAlias, longAlias)
	})
	t.Run("same alias length", func(t *testing.T) {
		deliver(t, longAlias, longAlias)
	})
}

// fakeAgents is a localAgents fake over an in-memory snapshot table.
type fakeAgents struct {
	mu   sync.Mutex
	byID map[string]agentView
}

func newFakeAgents(views ...agentView) *fakeAgents {
	f := &fakeAgents{byID: make(map[string]agentView, len(views))}
	for _, view := range views {
		f.byID[view.ID] = view
	}
	return f
}

func (f *fakeAgents) Lookup(id string) (agentView, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	view, ok := f.byID[id]
	return view, ok
}

// All returns the snapshots sorted by ID, like Broker.allAgents.
func (f *fakeAgents) All() []agentView {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]agentView, 0, len(f.byID))
	for _, view := range f.byID {
		out = append(out, view)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

var _ localAgents = (*fakeAgents)(nil)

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

// fileHandoffCall is one file hand-off attempt a test observed.
type fileHandoffCall struct {
	Msg      fileHandoffMessage
	Duration time.Duration
	At       time.Time
	Deadline time.Time
}

// scriptedHandoff is a handoff fake that answers each call from a script; the
// last result repeats. With no result it reports handWritten. It also answers
// file deliveries from the same script.
type scriptedHandoff struct {
	mu        sync.Mutex
	results   []handResult
	next      int
	calls     []handoffCall
	fileCalls []fileHandoffCall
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
	return h.nextResultLocked()
}

// HandFile answers a file delivery from the same script.
func (h *scriptedHandoff) HandFile(ctx context.Context, msg fileHandoffMessage, duration time.Duration) handResult {
	at := time.Now()
	deadline, _ := ctx.Deadline()

	h.mu.Lock()
	defer h.mu.Unlock()

	h.fileCalls = append(h.fileCalls, fileHandoffCall{
		Msg:      msg,
		Duration: duration,
		At:       at,
		Deadline: deadline,
	})
	return h.nextResultLocked()
}

func (h *scriptedHandoff) nextResultLocked() handResult {
	if len(h.results) == 0 {
		return handWritten
	}
	result := h.results[h.next]
	if h.next < len(h.results)-1 {
		h.next++
	}
	return result
}

// FileCalls returns the file hand-offs the fake saw.
func (h *scriptedHandoff) FileCalls() []fileHandoffCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]fileHandoffCall(nil), h.fileCalls...)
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
	_ fileHandoff        = (*scriptedHandoff)(nil)
	_ rosterSource       = (*fakeRoster)(nil)
	_ retainedRoster     = (*fakeRoster)(nil)
	_ reachabilitySource = newFakeReachability()

	// The production peer table must keep satisfying the consumer interface.
	_ peerTable = (*pairing.Pairing)(nil)
)

type loopbackFixture struct {
	t        *testing.T
	link     *loopbackLink
	sender   *delivery
	receiver *delivery
	caller   agentView
	target   agentView
	hand     *scriptedHandoff
}

func loopbackSettings(alias string) *fakeSettings {
	return newFakeSettings(sendSettings{
		RequestTimeout: 3 * time.Second,
		InboxBackoff:   5 * time.Millisecond,
		InboxTimeout:   2 * time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}, alias)
}

func quietLogger() *slog.Logger {
	var level slog.LevelVar
	return runlog.NewLogger(&bytes.Buffer{}, &level)
}

func newLoopbackFixture(t *testing.T) *loopbackFixture {
	t.Helper()

	senderID, receiverID := fakenetPeer(1), fakenetPeer(2)
	link := newLoopbackLink(t, senderID, receiverID)

	caller := handTestAgent("api-worker", "caller-1", uint32(os.Geteuid()), nil)
	hand := newScriptedHandoff(handWritten)
	target := handTestAgent("frontend", "target-1", uint32(os.Geteuid()), hand)

	senderTopics := &deliveryTopics{
		local: map[string][]string{caller.ID: {"t1"}},
		remote: map[peerID][]deliveryRemoteEntry{
			receiverID: {{Member: remoteMember{Name: target.Name, Ref: target.Ref}, Topics: []string{"t1"}}},
		},
	}
	senderPeers := &deliveryPeers{
		aliases:   map[string]peerID{"hostB": receiverID},
		roles:     map[peerID]pairing.Role{receiverID: pairing.RoleDialer},
		effective: map[peerID]string{receiverID: "hostB"},
	}
	sender := newDelivery(deliveryDeps{
		Agents:   newFakeAgents(caller),
		Topics:   senderTopics,
		Peers:    senderPeers,
		Link:     link,
		Settings: loopbackSettings("hostA"),
		Log:      quietLogger(),
	})

	receiverAgents := newFakeAgents(target)
	receiverTopics := &deliveryTopics{
		local: map[string][]string{target.ID: {"t1"}},
		remote: map[peerID][]deliveryRemoteEntry{
			senderID: {{Member: remoteMember{Name: caller.Name, Ref: caller.Ref}, Topics: []string{"t1"}}},
		},
	}
	receiverPeers := &deliveryPeers{
		aliases:   make(map[string]peerID),
		roles:     map[peerID]pairing.Role{senderID: pairing.RoleAcceptor},
		effective: map[peerID]string{senderID: "hostA"},
	}
	receiver := newDelivery(deliveryDeps{
		Agents:   receiverAgents,
		Topics:   receiverTopics,
		Peers:    receiverPeers,
		Link:     link,
		Settings: loopbackSettings("hostB"),
		Log:      quietLogger(),
	})
	receiver.register()

	return &loopbackFixture{
		t:        t,
		link:     link,
		sender:   sender,
		receiver: receiver,
		caller:   caller,
		target:   target,
		hand:     hand,
	}
}

func (f *loopbackFixture) send(text string) error {
	f.t.Helper()
	return f.sender.Send(context.Background(), f.caller, "frontend@hostB", text)
}

// setSendSettings replaces both ends' settings; a size-limit test calls it to
// take a budget larger than the fixture default.
func (f *loopbackFixture) setSendSettings(settings sendSettings) {
	f.sender.deps.Settings.(*fakeSettings).SetSettings(settings)
	f.receiver.deps.Settings.(*fakeSettings).SetSettings(settings)
}

// TestLoopbackDeliver checks that a message reaches the simulated adapter across
// a real gRPC stream with the sender's address as the signature.
func TestLoopbackDeliver(t *testing.T) {
	f := newLoopbackFixture(t)

	if err := f.send("hello over gRPC"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}

	// The hand-off must already be recorded when Send returns: the reply is sent
	// only after the hand-off returns.
	calls := f.hand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if calls[0].Sig != "api-worker@hostA#010000000000" {
		t.Fatalf("signature = %q, want %q: the sender's address on the receiver",
			calls[0].Sig, "api-worker@hostA#010000000000")
	}
	if !strings.Contains(calls[0].Text, "hello over gRPC") {
		t.Fatalf("text = %q, want it to contain the message", calls[0].Text)
	}
}

// TestLoopbackMaxSizeMessage checks that a message whose longest-signature frame
// is exactly the 1 000 000-byte limit survives the real gRPC path.
func TestLoopbackMaxSizeMessage(t *testing.T) {
	f := newLoopbackFixture(t)
	settings := f.sender.deps.Settings.(*fakeSettings).Send()
	settings.RequestTimeout = eventTimeout
	settings.InboxTimeout = eventTimeout
	f.setSendSettings(settings)

	text := sendTextAtLimit(t, f.caller.Name, f.caller.Ref)
	if err := f.send(text); err != nil {
		t.Fatalf("Send at the limit = %v, want nil", err)
	}

	calls := f.hand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if !strings.Contains(calls[0].Text, text) {
		t.Fatalf("text of %d bytes does not contain the full %d-byte message",
			len(calls[0].Text), len(text))
	}
}

// TestLoopbackResendAfterStreamClose checks that a request whose reply is lost is
// resent under the same message id and the receiver takes one hand-off.
func TestLoopbackResendAfterStreamClose(t *testing.T) {
	f := newLoopbackFixture(t)

	var mu sync.Mutex
	var ids []string
	var calls int
	f.link.HandleRequest(link.FrameKind(deliverpb.KindDeliver),
		func(ctx context.Context, p peerID, fr link.Frame) link.Frame {
			req, err := decodeDeliverRequest(fr)
			if err == nil {
				mu.Lock()
				ids = append(ids, req.MessageID)
				mu.Unlock()
			}
			reply := f.receiver.handleDeliver(ctx, p, fr)
			mu.Lock()
			calls++
			first := calls == 1
			mu.Unlock()
			if first {
				// The link redials on its own; the send only waits for it.
				f.link.closeStream()
				f.link.reopen()
			}
			return reply
		})

	if err := f.send("resend me"); err != nil {
		t.Fatalf("Send = %v, want nil after the resend", err)
	}

	mu.Lock()
	gotIDs, gotCalls := append([]string(nil), ids...), calls
	mu.Unlock()
	if gotCalls != 2 {
		t.Fatalf("receiver handled %d requests, want 2: the first must be resent", gotCalls)
	}
	if len(gotIDs) != 2 {
		t.Fatalf("decoded %d message ids, want 2", len(gotIDs))
	}
	if gotIDs[0] != gotIDs[1] {
		t.Fatalf("message ids after the resend = %q and %q, want the same id", gotIDs[0], gotIDs[1])
	}

	handCalls := f.hand.Calls()
	if len(handCalls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1: the resend must hit the dedupe table", len(handCalls))
	}
	if handCalls[0].MsgID != gotIDs[0] {
		t.Fatalf("hand-off msg_id = %q, want the request id %q", handCalls[0].MsgID, gotIDs[0])
	}
}

type scenarioMember struct {
	member remoteMember
	topics []string
}

type scenarioBroker struct {
	t        *testing.T
	network  *scenarioNetwork
	net      *fakeNet
	fp       peerID
	alias    string
	d        *delivery
	agents   *fakeAgents
	topics   *deliveryTopics
	peers    *deliveryPeers
	settings *fakeSettings
	log      *syncBuffer

	// published is what this Broker announces to others; the network lock
	// guards it.
	published []scenarioMember
}

// scenarioNetwork keeps several scenario Brokers on one fakeNet; the earlier
// Broker is the dialer towards the later one.
type scenarioNetwork struct {
	t       *testing.T
	net     *fakeNet
	mu      sync.Mutex
	brokers []*scenarioBroker
}

func newScenarioNetwork(t *testing.T) *scenarioNetwork {
	t.Helper()
	return &scenarioNetwork{t: t, net: newFakeNet(t)}
}

func defaultScenarioSettings() sendSettings {
	return sendSettings{
		RequestTimeout: 2 * time.Second,
		InboxBackoff:   2 * time.Millisecond,
		InboxTimeout:   time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}
}

func (n *scenarioNetwork) broker(fp peerID, alias string) *scenarioBroker {
	n.t.Helper()

	logs := &syncBuffer{}
	var level slog.LevelVar
	b := &scenarioBroker{
		t:        n.t,
		network:  n,
		net:      n.net,
		fp:       fp,
		alias:    alias,
		agents:   newFakeAgents(),
		topics:   &deliveryTopics{local: make(map[string][]string), remote: make(map[peerID][]deliveryRemoteEntry)},
		peers:    &deliveryPeers{aliases: make(map[string]peerID), roles: make(map[peerID]pairing.Role), effective: make(map[peerID]string), self: fp, selfAlias: alias},
		settings: newFakeSettings(defaultScenarioSettings(), alias),
		log:      logs,
	}
	b.d = newDelivery(deliveryDeps{
		Agents:   b.agents,
		Topics:   b.topics,
		Peers:    b.peers,
		Link:     n.net.end(fp),
		Settings: b.settings,
		Log:      runlog.NewLogger(logs, &level),
	})
	b.d.register()

	n.mu.Lock()
	for _, other := range n.brokers {
		b.connect(other)
	}
	n.brokers = append(n.brokers, b)
	n.mu.Unlock()
	return b
}

func (b *scenarioBroker) connect(other *scenarioBroker) {
	b.peers.aliases[other.alias] = other.fp
	b.peers.effective[other.fp] = other.alias
	b.peers.roles[other.fp] = pairing.RoleAcceptor
	b.topics.remote[other.fp] = copyScenarioEntries(other.published)

	other.peers.aliases[b.alias] = b.fp
	other.peers.effective[b.fp] = b.alias
	other.peers.roles[b.fp] = pairing.RoleDialer
	other.topics.remote[b.fp] = copyScenarioEntries(b.published)
}

func copyScenarioEntries(entries []scenarioMember) []deliveryRemoteEntry {
	out := make([]deliveryRemoteEntry, 0, len(entries))
	for _, e := range entries {
		out = append(out, deliveryRemoteEntry{
			Member: e.member,
			Topics: append([]string(nil), e.topics...),
		})
	}
	return out
}

func (b *scenarioBroker) addHandAgent(name string, topics ...string) (agentView, *scriptedHandoff) {
	return b.addHandAgentNamed(name, "", topics...)
}

func (b *scenarioBroker) addHandAgentNamed(name, prevName string, topics ...string) (agentView, *scriptedHandoff) {
	return b.addHandAgentWithNamed(name, prevName, newScriptedHandoff(handWritten), topics...)
}

// addHandAgentAnswering adds an adapter hand agent whose hand-off returns result
// for every delivery.
func (b *scenarioBroker) addHandAgentAnswering(name string, result handResult, topics ...string) (agentView, *scriptedHandoff) {
	return b.addHandAgentWithNamed(name, "", newScriptedHandoff(result), topics...)
}

func (b *scenarioBroker) addHandAgentWithNamed(name, prevName string, hand *scriptedHandoff, topics ...string) (agentView, *scriptedHandoff) {
	b.t.Helper()

	view := handTestAgent(name, fmt.Sprintf("scenario-%d", testAdapterSeq.Add(1)), uint32(os.Geteuid()), hand)
	view = b.addScenarioMember(view, prevName, topics...)
	return view, hand
}

func (b *scenarioBroker) addScenarioMember(view agentView, prevName string, topics ...string) agentView {
	view.PrevName = prevName
	// A name that may render truncated gets the full ref so a copied address is
	// accepted; the fixture stands in for that decision.
	if addressNameTruncates(view.Name, view.Ref, maxAddressAlias(), false) {
		view.Ref = view.ID[:12]
	}

	b.agents.mu.Lock()
	b.agents.byID[view.ID] = view
	b.agents.mu.Unlock()
	b.topics.local[view.ID] = append([]string(nil), topics...)

	entry := scenarioMember{
		member: remoteMember{Name: view.Name, Ref: view.Ref, PrevName: prevName},
		topics: append([]string(nil), topics...),
	}
	n := b.network
	n.mu.Lock()
	b.published = append(b.published, entry)
	for _, other := range n.brokers {
		if other == b {
			continue
		}
		other.topics.remote[b.fp] = append(other.topics.remote[b.fp], deliveryRemoteEntry{
			Member: entry.member,
			Topics: append([]string(nil), entry.topics...),
		})
	}
	n.mu.Unlock()
	return view
}

func (b *scenarioBroker) setAlias(p peerID, alias string) {
	b.peers.effective[p] = alias
}

func (b *scenarioBroker) send(caller agentView, to, text string) error {
	return b.d.Send(context.Background(), caller, to, text)
}

type delayedHandoff struct {
	delay time.Duration
	inner handoff
}

func (d delayedHandoff) Hand(ctx context.Context, sig, text, msgID string, duration time.Duration) handResult {
	time.Sleep(d.delay)
	return d.inner.Hand(ctx, sig, text, msgID, duration)
}

func (b *scenarioBroker) delayHand(id string, delay time.Duration) {
	b.t.Helper()
	b.agents.mu.Lock()
	defer b.agents.mu.Unlock()
	v, ok := b.agents.byID[id]
	if !ok {
		b.t.Fatalf("%s is not in the agent table", id)
	}
	v.Hand = delayedHandoff{delay: delay, inner: v.Hand}
	b.agents.byID[id] = v
}

func requireScenarioError(t *testing.T, err error) *Error {
	t.Helper()
	if err == nil {
		t.Fatal("send = nil, want an error")
	}
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("send = %T %v, want *broker.Error", err, err)
	}
	return e
}

func requireScenarioNotSent(t *testing.T, label string, err error, want localpb.ErrorCode) *Error {
	t.Helper()
	e := requireScenarioError(t, err)
	if e.Code != want {
		t.Fatalf("%s: Code = %v, want %v", label, e.Code, want)
	}
	if !strings.HasPrefix(e.Message, "Not sent: ") {
		t.Fatalf("%s: Message = %q, want it to start with %q", label, e.Message, "Not sent: ")
	}
	return e
}

// restoreWhenDown brings the link back up the next time it goes down, so a send
// that waits for the link can resend once the fake network drops it.
func restoreWhenDown(t *testing.T, n *fakeNet, a, b peerID) {
	t.Helper()
	up, down := n.linkState(a, b)
	if !up {
		n.setUp(a, b, true)
		return
	}
	go func() {
		<-down
		n.setUp(a, b, true)
	}()
}

func scenarioRequestsWithID(t *testing.T, frames []link.Frame, id string) int {
	t.Helper()
	n := 0
	for _, f := range frames {
		req, err := decodeDeliverRequest(f)
		if err != nil {
			t.Fatalf("decodeDeliverRequest: %v", err)
		}
		if req.MessageID == id {
			n++
		}
	}
	return n
}

// TestScenarioCrossHostSignature checks that a cross-host send arrives with the
// sender's address as the receiving Broker spells it.
func TestScenarioCrossHostSignature(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	if err := a.send(sender, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	calls := frontend.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if calls[0].Sig != "api-worker@hostA#0a0000000000" {
		t.Fatalf("signature = %q, want %q", calls[0].Sig, "api-worker@hostA#0a0000000000")
	}
	if !strings.Contains(calls[0].Text, "hello") {
		t.Fatalf("text = %q, want it to carry the body", calls[0].Text)
	}

	// The receiver's alias for the sender's Broker is what decides the address.
	b.setAlias(a.fp, "lab-a")
	if err := a.send(sender, "frontend@hostB", "again"); err != nil {
		t.Fatalf("second Send = %v, want nil", err)
	}
	calls = frontend.Calls()
	if len(calls) != 2 {
		t.Fatalf("target took %d hand-offs, want 2", len(calls))
	}
	if calls[1].Sig != "api-worker@lab-a#0a0000000000" {
		t.Fatalf("signature = %q, want %q after the receiver changed its alias", calls[1].Sig, "api-worker@lab-a#0a0000000000")
	}
}

// TestScenarioReplyBySignature checks that replying to the received FromName
// reaches the original sender.
func TestScenarioReplyBySignature(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, senderHand := a.addHandAgent("api-worker", "t1")
	replier, replierHand := b.addHandAgent("frontend", "t1")

	if err := a.send(sender, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	calls := replierHand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if calls[0].Sig != "api-worker@hostA#0a0000000000" {
		t.Fatalf("signature = %q, want %q", calls[0].Sig, "api-worker@hostA#0a0000000000")
	}

	if err := b.send(replier, calls[0].Sig, "reply"); err != nil {
		t.Fatalf("reply Send = %v, want nil", err)
	}
	back := senderHand.Calls()
	if len(back) != 1 {
		t.Fatalf("the sender took %d hand-offs, want 1", len(back))
	}
	if back[0].Sig != "frontend@hostB#140000000000" {
		t.Fatalf("reply signature = %q, want %q", back[0].Sig, "frontend@hostB#140000000000")
	}
	if !strings.Contains(back[0].Text, "reply") {
		t.Fatalf("reply text = %q, want it to carry the body", back[0].Text)
	}
}

// TestScenarioCleanedNameReply checks that a name the cleaner would change carries
// a ref and that a reply reaches the cleaned-name Agent rather than a lookalike.
func TestScenarioCleanedNameReply(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	cleaned, cleanedHand := a.addHandAgent("a<b", "t1")
	_, plainHand := a.addHandAgent("ab", "t1")
	replier, replierHand := b.addHandAgent("frontend", "t1")

	if err := a.send(cleaned, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	calls := replierHand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if !strings.HasPrefix(calls[0].Sig, "ab [") || !strings.HasSuffix(calls[0].Sig, "]@hostA#0a0000000000") {
		t.Fatalf("signature = %q, want a cleaned name with a ref and the receiver's alias", calls[0].Sig)
	}

	if err := b.send(replier, calls[0].Sig, "reply"); err != nil {
		t.Fatalf("reply Send = %v, want nil", err)
	}
	back := cleanedHand.Calls()
	if len(back) != 1 {
		t.Fatalf("the cleaned-name Agent took %d hand-offs, want 1", len(back))
	}
	if back[0].Sig != "frontend@hostB#140000000000" {
		t.Fatalf("reply signature = %q, want %q", back[0].Sig, "frontend@hostB#140000000000")
	}
	if calls := plainHand.Calls(); len(calls) != 0 {
		t.Fatalf("the lookalike took %d hand-offs, want 0", len(calls))
	}
}

// TestScenarioLongNameReply checks that a name too long for an address is
// truncated with its ref and a reply to it still reaches the Agent.
func TestScenarioLongNameReply(t *testing.T) {
	longName := strings.Repeat("x", 70)

	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, senderHand := a.addHandAgent(longName, "t1")
	replier, replierHand := b.addHandAgent("frontend", "t1")

	if err := a.send(sender, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	calls := replierHand.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if utf8.RuneCountInString(calls[0].Sig) > MaxAddressRunes {
		t.Fatalf("signature is %d runes, want at most %d", utf8.RuneCountInString(calls[0].Sig), MaxAddressRunes)
	}
	name, ref, alias, ok := splitAddress(calls[0].Sig)
	if !ok || ref == "" || alias != "hostA" {
		t.Fatalf("signature = %q, want a truncated name with a ref and @hostA", calls[0].Sig)
	}
	if !strings.HasPrefix(longName, name) {
		t.Fatalf("signature name %q is not a prefix of the original name", name)
	}

	if err := b.send(replier, calls[0].Sig, "reply"); err != nil {
		t.Fatalf("reply Send = %v, want nil", err)
	}
	back := senderHand.Calls()
	if len(back) != 1 {
		t.Fatalf("the long-named Agent took %d hand-offs, want 1", len(back))
	}
	if back[0].Sig != "frontend@hostB#140000000000" {
		t.Fatalf("reply signature = %q, want %q", back[0].Sig, "frontend@hostB#140000000000")
	}
}

// TestScenarioSameHostMatchesCrossHost checks that a local and a cross-host send
// report the same code and fixed prefix for the same fault.
func TestScenarioSameHostMatchesCrossHost(t *testing.T) {
	newPair := func(t *testing.T) (*scenarioNetwork, *scenarioBroker, *scenarioBroker) {
		t.Helper()
		n := newScenarioNetwork(t)
		a := n.broker(fakenetPeer(10), "hostA")
		b := n.broker(fakenetPeer(20), "hostB")
		n.net.setUp(a.fp, b.fp, true)
		return n, a, b
	}

	t.Run("not visible", func(t *testing.T) {
		n, a, b := newPair(t)
		caller, _ := a.addHandAgent("caller", "ta")
		a.addHandAgent("target", "tb")
		b.addHandAgent("target", "tb")

		local := requireScenarioNotSent(t, "local", a.send(caller, "target@hostA", "hello"),
			localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE)
		remote := requireScenarioNotSent(t, "remote", a.send(caller, "target@hostB", "hello"),
			localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE)
		if local.Code != remote.Code {
			t.Fatalf("local Code = %v, remote Code = %v, want the same code", local.Code, remote.Code)
		}
		if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
			t.Fatalf("requests = %d, want 0: an invisible target is rejected before sending", got)
		}
	})

	t.Run("ambiguous", func(t *testing.T) {
		n, a, b := newPair(t)
		caller, _ := a.addHandAgent("caller", "t1")
		a.addHandAgent("dup", "t1")
		a.addHandAgent("dup", "t1")
		b.addHandAgent("dup", "t1")
		b.addHandAgent("dup", "t1")

		local := requireScenarioNotSent(t, "local", a.send(caller, "dup@hostA", "hello"),
			localpb.ErrorCode_ERROR_CODE_AMBIGUOUS)
		remote := requireScenarioNotSent(t, "remote", a.send(caller, "dup@hostB", "hello"),
			localpb.ErrorCode_ERROR_CODE_AMBIGUOUS)
		if local.Code != remote.Code {
			t.Fatalf("local Code = %v, remote Code = %v, want the same code", local.Code, remote.Code)
		}
		if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
			t.Fatalf("requests = %d, want 0: ambiguity is decided before sending", got)
		}
	})

	t.Run("previous name", func(t *testing.T) {
		n, a, b := newPair(t)
		caller, _ := a.addHandAgent("caller", "t1")
		a.addHandAgentNamed("api-v2", "api-worker", "t1")
		b.addHandAgentNamed("api-v2", "api-worker", "t1")

		local := requireScenarioNotSent(t, "local", a.send(caller, "api-worker@hostA", "hello"),
			localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		if want := "@" + FingerprintPrefix([32]byte(a.fp)); !strings.Contains(local.Message, "api-v2 [") || !strings.Contains(local.Message, want) {
			t.Fatalf("local Message = %q, want it to name the unique address of api-v2 under %q", local.Message, want)
		}
		remote := requireScenarioNotSent(t, "remote", a.send(caller, "api-worker@hostB", "hello"),
			localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
		if want := "@" + FingerprintPrefix([32]byte(b.fp)); !strings.Contains(remote.Message, "api-v2 [") || !strings.Contains(remote.Message, want) {
			t.Fatalf("remote Message = %q, want it to name the unique address of api-v2 under %q", remote.Message, want)
		}
		if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
			t.Fatalf("requests = %d, want 0: the rename is decided before sending", got)
		}
	})

	t.Run("too large", func(t *testing.T) {
		n, a, b := newPair(t)
		caller, _ := a.addHandAgent("caller", "t1")
		a.addHandAgent("target", "t1")
		b.addHandAgent("target", "t1")
		text := sendTextAtLimit(t, caller.Name, caller.Ref) + "x"

		local := requireScenarioNotSent(t, "local", a.send(caller, "target@hostA", text),
			localpb.ErrorCode_ERROR_CODE_TOO_LARGE)
		remote := requireScenarioNotSent(t, "remote", a.send(caller, "target@hostB", text),
			localpb.ErrorCode_ERROR_CODE_TOO_LARGE)
		if local.Code != remote.Code {
			t.Fatalf("local Code = %v, remote Code = %v, want the same code", local.Code, remote.Code)
		}
		if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
			t.Fatalf("requests = %d, want 0: an oversized message is rejected before sending", got)
		}
	})
}

// TestScenarioUnknownNotUnreachable checks that a send whose replies never arrive
// reports an unknown result, not an unreachable peer, and the target got one
// copy.
func TestScenarioUnknownNotUnreachable(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	n.net.dropReplies(a.fp, b.fp, 100)
	restoreWhenDown(t, n.net, a.fp, b.fp)

	e := requireScenarioError(t, a.send(sender, "frontend@hostB", "hello"))
	if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", e.Code)
	}
	if !strings.HasPrefix(e.Message, "Delivery unknown: ") {
		t.Fatalf("Message = %q, want it to start with %q", e.Message, "Delivery unknown: ")
	}
	if calls := frontend.Calls(); len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
}

// TestScenarioUnreachableNeverDelivered checks that a down link reports
// peer_unreachable from either role and the abandoned message is never delivered
// after recovery.
func TestScenarioUnreachableNeverDelivered(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")

	sender, senderHand := a.addHandAgent("api-worker", "t1")
	replier, frontend := b.addHandAgent("frontend", "t1")
	a.settings.SetSettings(defaultScenarioSettings())
	settings := defaultScenarioSettings()
	settings.RequestTimeout = 200 * time.Millisecond
	b.settings.SetSettings(settings)

	_ = requireScenarioNotSent(t, "dialer", a.send(sender, "frontend@hostB", "lost-original"),
		localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)
	_ = requireScenarioNotSent(t, "acceptor", b.send(replier, "api-worker@hostA", "lost-original"),
		localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE)

	// A sentinel proves the link works afterwards; the abandoned message must
	// still be absent from both agents' hand-offs.
	n.net.setUp(a.fp, b.fp, true)
	if err := a.send(sender, "frontend@hostB", "sentinel"); err != nil {
		t.Fatalf("sentinel Send = %v, want nil", err)
	}
	calls := frontend.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if !strings.Contains(calls[0].Text, "sentinel") {
		t.Fatalf("first hand-off = %q, want the sentinel", calls[0].Text)
	}
	for _, c := range frontend.Calls() {
		if strings.Contains(c.Text, "lost-original") {
			t.Fatalf("target took the abandoned message after all: %q", c.Text)
		}
	}
	for _, c := range senderHand.Calls() {
		if strings.Contains(c.Text, "lost-original") {
			t.Fatalf("the sender took the abandoned message after all: %q", c.Text)
		}
	}
}

// TestScenarioTargetSessionGone checks that a target whose socket vanished reports
// inbox_unwritable attributed to the receiving Broker within the sender's budget.
func TestScenarioTargetSessionGone(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	b.addHandAgentAnswering("frontend", handNotWritten, "t1")
	settings := defaultScenarioSettings()
	settings.RequestTimeout = 500 * time.Millisecond
	settings.InboxTimeout = 100 * time.Millisecond
	a.settings.SetSettings(settings)
	b.settings.SetSettings(settings)

	// The record stays, so the Agent still exists; its hand-off does not accept
	// the message.
	start := time.Now()
	e := requireScenarioNotSent(t, "gone", a.send(sender, "frontend@hostB", "hello"),
		localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE)
	elapsed := time.Since(start)

	if !bytes.Equal(e.Origin, b.fp[:]) {
		t.Fatalf("Origin = %x, want the receiving Broker's fingerprint %x", e.Origin, b.fp)
	}
	// The margin absorbs the final wake-up and scheduling but stays below the
	// budget, so a send that ignored the budget still fails.
	if elapsed > settings.RequestTimeout+250*time.Millisecond {
		t.Fatalf("elapsed = %v, want it bounded by the %v request timeout", elapsed, settings.RequestTimeout)
	}
}

// TestScenarioNoForwarding checks that a Broker never relays a received message to
// another link.
func TestScenarioNoForwarding(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	c := n.broker(fakenetPeer(30), "hostC")
	n.net.setUp(a.fp, b.fp, true)
	n.net.setUp(b.fp, c.fp, true)

	caller, _ := a.addHandAgent("api-worker", "t1")
	b.addHandAgent("frontend", "t1")
	conly, _ := c.addHandAgent("conly", "t1")

	// A's roster for hostB wrongly says conly lives there; the message must reach
	// B, which must not forward it to C.
	a.topics.remote[b.fp] = append(a.topics.remote[b.fp], deliveryRemoteEntry{
		Member: remoteMember{Name: conly.Name, Ref: conly.Ref},
		Topics: []string{"t1"},
	})

	_ = requireScenarioNotSent(t, "forward", a.send(caller, "conly@hostB", "hello"),
		localpb.ErrorCode_ERROR_CODE_NOT_FOUND)
	if got := len(n.net.requests(a.fp, b.fp)); got != 1 {
		t.Fatalf("requests a -> b = %d, want 1: the message must reach the Broker the sender picked", got)
	}
	for _, pair := range [][2]peerID{{b.fp, c.fp}, {c.fp, b.fp}} {
		if got := len(n.net.requests(pair[0], pair[1])); got != 0 {
			t.Fatalf("requests %s -> %s = %d, want 0: a received message is never forwarded", pair[0], pair[1], got)
		}
	}
}

// TestScenarioNoCommonTopic checks that a peer member without a shared topic is
// rejected before any request and the target sees nothing.
func TestScenarioNoCommonTopic(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	caller, _ := a.addHandAgent("api-worker", "ta")
	_, frontend := b.addHandAgent("frontend", "tb")

	_ = requireScenarioNotSent(t, "no-topic", a.send(caller, "frontend@hostB", "hello"),
		localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE)
	if got := len(n.net.requests(a.fp, b.fp)); got != 0 {
		t.Fatalf("requests = %d, want 0: visibility is decided before sending", got)
	}
	if calls := frontend.Calls(); len(calls) != 0 {
		t.Fatalf("target took %d hand-offs, want 0", len(calls))
	}
}

// TestScenarioTooLargeNoRequest checks that a message at the frame limit arrives
// and one byte over is rejected without a request.
func TestScenarioTooLargeNoRequest(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	target, frontend := b.addHandAgent("frontend", "t1")
	// Slower than a short fixture budget, so a size-limit test that borrows a
	// timing budget runs out here.
	b.delayHand(target.ID, 3*time.Second)
	settings := defaultScenarioSettings()
	settings.RequestTimeout = eventTimeout
	settings.InboxTimeout = eventTimeout
	a.settings.SetSettings(settings)
	b.settings.SetSettings(settings)

	atLimit := sendTextAtLimit(t, sender.Name, sender.Ref)
	if err := a.send(sender, "frontend@hostB", atLimit); err != nil {
		t.Fatalf("Send at the limit = %v, want nil", err)
	}
	calls := frontend.Calls()
	if len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
	if !strings.Contains(calls[0].Text, atLimit) {
		t.Fatal("the delivered body differs from the one at the limit")
	}

	before := len(n.net.requests(a.fp, b.fp))
	_ = requireScenarioNotSent(t, "over-limit", a.send(sender, "frontend@hostB", atLimit+"x"),
		localpb.ErrorCode_ERROR_CODE_TOO_LARGE)
	if after := len(n.net.requests(a.fp, b.fp)); after != before {
		t.Fatalf("requests after an oversized message = %d, want %d", after, before)
	}
}

// TestScenarioConcurrentSendsSameSession checks that one Agent can send
// concurrently to two Agents on one peer without losing or doubling a message.
func TestScenarioConcurrentSendsSameSession(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, first := b.addHandAgent("first", "t1")
	_, second := b.addHandAgent("second", "t1")
	settings := defaultScenarioSettings()
	settings.RequestTimeout = 3 * time.Second
	a.settings.SetSettings(settings)

	const perTarget = 10
	var wg sync.WaitGroup
	errs := make(chan error, 2*perTarget)
	for i := 0; i < perTarget; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs <- a.send(sender, "first@hostB", "to-first")
		}()
		go func() {
			defer wg.Done()
			errs <- a.send(sender, "second@hostB", "to-second")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Send = %v, want nil", err)
		}
	}

	for name, hand := range map[string]*scriptedHandoff{"first": first, "second": second} {
		if got := hand.Count(); got != perTarget {
			t.Fatalf("%s took %d hand-offs, want %d", name, got, perTarget)
		}
	}
}

// TestSendPeerResendSameIDAfterDrop checks that after a lost reply the sender
// resends the same message id and the receiver writes once.
func TestSendPeerResendSameIDAfterDrop(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	n.net.dropReplies(a.fp, b.fp, 1)
	restoreWhenDown(t, n.net, a.fp, b.fp)

	if err := a.send(sender, "frontend@hostB", "hello"); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	if calls := frontend.Calls(); len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}

	reqs := n.net.requests(a.fp, b.fp)
	if len(reqs) != 2 {
		t.Fatalf("requests = %d, want 2", len(reqs))
	}
	first, err := decodeDeliverRequest(reqs[0])
	if err != nil {
		t.Fatalf("decode first request: %v", err)
	}
	second, err := decodeDeliverRequest(reqs[1])
	if err != nil {
		t.Fatalf("decode second request: %v", err)
	}
	if first.MessageID != second.MessageID {
		t.Fatalf("resend id = %q, want the original %q", second.MessageID, first.MessageID)
	}
}

// TestSendPeerUnknownWhenRepliesKeepFailing checks that a send whose replies keep
// failing is unknown, not unreachable, and the target wrote once.
func TestSendPeerUnknownWhenRepliesKeepFailing(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	n.net.dropReplies(a.fp, b.fp, 100)
	restoreWhenDown(t, n.net, a.fp, b.fp)

	e := requireScenarioError(t, a.send(sender, "frontend@hostB", "hello"))
	if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("Code = %v, want DELIVERY_UNKNOWN", e.Code)
	}
	if !strings.HasPrefix(e.Message, "Delivery unknown: ") {
		t.Fatalf("Message = %q, want it to start with %q", e.Message, "Delivery unknown: ")
	}
	if calls := frontend.Calls(); len(calls) != 1 {
		t.Fatalf("target took %d hand-offs, want 1", len(calls))
	}
}

// TestSendPeerNothingAfterReturn checks that a send that reported an unknown
// result does not keep retrying in the background.
func TestSendPeerNothingAfterReturn(t *testing.T) {
	n := newScenarioNetwork(t)
	a := n.broker(fakenetPeer(10), "hostA")
	b := n.broker(fakenetPeer(20), "hostB")
	n.net.setUp(a.fp, b.fp, true)

	sender, _ := a.addHandAgent("api-worker", "t1")
	_, frontend := b.addHandAgent("frontend", "t1")

	n.net.dropReplies(a.fp, b.fp, 100)
	restoreWhenDown(t, n.net, a.fp, b.fp)

	e := requireScenarioError(t, a.send(sender, "frontend@hostB", "first"))
	if e.Code != localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN {
		t.Fatalf("first Send Code = %v, want DELIVERY_UNKNOWN", e.Code)
	}

	reqs := n.net.requests(a.fp, b.fp)
	if len(reqs) == 0 {
		t.Fatal("the first send never sent a request")
	}
	firstReq, err := decodeDeliverRequest(reqs[0])
	if err != nil {
		t.Fatalf("decode first request: %v", err)
	}
	before := scenarioRequestsWithID(t, reqs, firstReq.MessageID)

	// Stop losing replies so the sentinel can succeed.
	n.net.dropReplies(a.fp, b.fp, 0)
	n.net.setUp(a.fp, b.fp, true)
	if err := a.send(sender, "frontend@hostB", "sentinel"); err != nil {
		t.Fatalf("sentinel Send = %v, want nil", err)
	}
	calls := frontend.Calls()
	if len(calls) != 2 {
		t.Fatalf("target took %d hand-offs, want 2", len(calls))
	}
	if !strings.Contains(calls[0].Text, "first") || !strings.Contains(calls[1].Text, "sentinel") {
		t.Fatalf("hand-offs = %q, %q, want the abandoned message and the sentinel", calls[0].Text, calls[1].Text)
	}

	afterReqs := n.net.requests(a.fp, b.fp)
	if got := scenarioRequestsWithID(t, afterReqs, firstReq.MessageID); got != before {
		t.Fatalf("requests for the abandoned message grew from %d to %d after the send returned", before, got)
	}
	writes := 0
	for _, c := range frontend.Calls() {
		if strings.Contains(c.Text, "first") {
			writes++
		}
	}
	if writes != 1 {
		t.Fatalf("the abandoned message was handed off %d times, want 1", writes)
	}
}

func fakenetPeer(tag byte) peerID {
	p := peerID{}
	p[0] = tag
	return p
}

// TestFakeNetRequestReply checks that a request reaches the peer's handler and
// returns its reply frame.
func TestFakeNetRequestReply(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)

	seen := make(chan peerID, 1)
	net.end(b).HandleRequest(400, func(_ context.Context, p peerID, f link.Frame) link.Frame {
		seen <- p
		return link.Frame{Kind: 401, Payload: append([]byte(nil), f.Payload...)}
	})
	net.setUp(a, b, true)

	reply, sent, err := endA.Request(context.Background(), b, link.Frame{Kind: 400, Payload: []byte("hello")})
	if err != nil {
		t.Fatalf("Request returned %v, want nil", err)
	}
	if !sent {
		t.Fatalf("Request sent = false, want true")
	}
	if reply.Kind != 401 || string(reply.Payload) != "hello" {
		t.Fatalf("reply = %+v, want kind 401 payload %q", reply, "hello")
	}
	if p := <-seen; p != a {
		t.Fatalf("handler peer = %v, want %v", p, a)
	}
	if frames := net.requests(a, b); len(frames) != 1 || frames[0].Kind != 400 || string(frames[0].Payload) != "hello" {
		t.Fatalf("requests(a, b) = %+v, want one kind-400 frame", frames)
	}
}

// TestFakeNetDownNotSent checks that a request on a down link reports sent=false
// and ErrNotEstablished.
func TestFakeNetDownNotSent(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)
	net.setUp(a, b, true)
	net.setUp(a, b, false)

	if endA.Established(b) {
		t.Fatalf("Established after setUp(false) = true, want false")
	}
	_, sent, err := endA.Request(context.Background(), b, link.Frame{Kind: 400})
	if sent {
		t.Fatalf("Request sent = true, want false on a down link")
	}
	if !errors.Is(err, link.ErrNotEstablished) {
		t.Fatalf("Request err = %v, want ErrNotEstablished", err)
	}
	if !strings.Contains(err.Error(), "fake link down") {
		t.Fatalf("Request err = %q, want it to name the fake link", err)
	}
	if frames := net.requests(a, b); len(frames) != 0 {
		t.Fatalf("requests(a, b) = %d frames, want none for an unsent request", len(frames))
	}
}

// TestFakeNetDropReplyRunsHandlerOnce checks that a dropped reply still runs the
// handler once and reports ErrLinkDown.
func TestFakeNetDropReplyRunsHandlerOnce(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)

	var handled atomic.Int32
	net.end(b).HandleRequest(400, func(_ context.Context, _ peerID, _ link.Frame) link.Frame {
		handled.Add(1)
		return link.Frame{Kind: 401}
	})
	var downs atomic.Int32
	endA.Subscribe(nil, func(peerID) { downs.Add(1) })

	net.setUp(a, b, true)
	net.dropReplies(a, b, 1)

	_, sent, err := endA.Request(context.Background(), b, link.Frame{Kind: 400})
	if !sent {
		t.Fatalf("Request sent = false, want true after the frame was sent")
	}
	if !errors.Is(err, link.ErrLinkDown) {
		t.Fatalf("Request err = %v, want ErrLinkDown", err)
	}
	if got := handled.Load(); got != 1 {
		t.Fatalf("handler ran %d times, want 1", got)
	}
	if got := downs.Load(); got != 1 {
		t.Fatalf("onDown ran %d times, want 1", got)
	}
	if endA.Established(b) || net.end(b).Established(a) {
		t.Fatalf("link still established after a dropped reply, want down")
	}
}

// TestFakeNetKickHook checks that Kick counts the call and runs the hooks for
// that direction.
func TestFakeNetKickHook(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)

	var calls atomic.Int32
	net.onKick(a, b, func() { calls.Add(1) })

	endA.Kick(b)
	endA.Kick(b)

	if got := net.kicks(a, b); got != 2 {
		t.Fatalf("kicks(a, b) = %d, want 2", got)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("kick hook ran %d times, want 2", got)
	}
	if got := net.kicks(b, a); got != 0 {
		t.Fatalf("kicks(b, a) = %d, want 0", got)
	}
}

// TestFakeNetCallbacksOnlyOnTransition checks that a repeated up or down state
// fires its callback only on the transition.
func TestFakeNetCallbacksOnlyOnTransition(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)

	var ups, downs atomic.Int32
	endA.Subscribe(func(peerID, []byte) { ups.Add(1) }, func(peerID) { downs.Add(1) })

	net.setUp(a, b, true)
	net.setUp(a, b, true)
	if got := ups.Load(); got != 1 {
		t.Fatalf("onUp ran %d times after two up events, want 1", got)
	}
	if got := downs.Load(); got != 0 {
		t.Fatalf("onDown ran %d times while the link stayed up, want 0", got)
	}

	net.setUp(a, b, false)
	net.setUp(a, b, false)
	if got := downs.Load(); got != 1 {
		t.Fatalf("onDown ran %d times after two down events, want 1", got)
	}
	if got := ups.Load(); got != 1 {
		t.Fatalf("onUp ran %d times in total, want 1", got)
	}
}

// TestFakeNetHandlerContextCancelledOnDown checks that a link going down cancels
// the request handler's context.
func TestFakeNetHandlerContextCancelledOnDown(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)

	entered := make(chan struct{})
	cancelled := make(chan error, 1)
	net.end(b).HandleRequest(400, func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		close(entered)
		<-ctx.Done()
		cancelled <- ctx.Err()
		return link.Frame{Kind: 401}
	})
	net.setUp(a, b, true)

	done := make(chan error, 1)
	go func() {
		_, _, err := endA.Request(context.Background(), b, link.Frame{Kind: 400})
		done <- err
	}()
	<-entered
	net.setUp(a, b, false)

	select {
	case err := <-cancelled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the handler context was not canceled when the link went down")
	}
	select {
	case err := <-done:
		if !errors.Is(err, link.ErrLinkDown) {
			t.Fatalf("Request err = %v, want ErrLinkDown", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("Request did not return after the link went down")
	}
}

// TestFakeNetDownWhileResolvingReply checks that a link going down while a reply
// is resolved reports ErrLinkDown.
func TestFakeNetDownWhileResolvingReply(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)

	net.end(b).HandleRequest(400, func(_ context.Context, _ peerID, _ link.Frame) link.Frame {
		return link.Frame{Kind: 401}
	})
	net.setUp(a, b, true)
	net.onReply(func() { net.setUp(a, b, false) })

	_, sent, err := endA.Request(context.Background(), b, link.Frame{Kind: 400})
	if !sent {
		t.Fatalf("Request sent = false, want true: the frame reached the peer")
	}
	if !errors.Is(err, link.ErrLinkDown) {
		t.Fatalf("Request err = %v, want ErrLinkDown", err)
	}
}

// TestFakeNetHandlerContextOutlivesRequest checks that the caller's context
// ending does not cancel the handler.
func TestFakeNetHandlerContextOutlivesRequest(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)

	entered := make(chan struct{})
	release := make(chan struct{})
	observed := make(chan error, 1)
	net.end(b).HandleRequest(400, func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
		close(entered)
		<-release
		observed <- ctx.Err()
		return link.Frame{Kind: 401}
	})
	net.setUp(a, b, true)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_, _, _ = endA.Request(ctx, b, link.Frame{Kind: 400})
		close(done)
	}()
	<-entered
	cancel()

	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("Request did not return after the caller's context ended")
	}
	close(release)
	select {
	case err := <-observed:
		if err != nil {
			t.Fatalf("handler context error = %v, want nil: only a link drop cancels it", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the handler did not finish")
	}
}

// TestFakeNetCleanupCancelsAbandonedHandler checks that test cleanup cancels a
// handler a test left blocked.
func TestFakeNetCleanupCancelsAbandonedHandler(t *testing.T) {
	released := make(chan struct{})
	t.Run("abandon", func(t *testing.T) {
		net := newFakeNet(t)
		a, b := fakenetPeer(1), fakenetPeer(2)
		endA := net.end(a)
		net.end(b)

		entered := make(chan struct{})
		var once sync.Once
		net.end(b).HandleRequest(400, func(ctx context.Context, _ peerID, _ link.Frame) link.Frame {
			close(entered)
			<-ctx.Done()
			once.Do(func() { close(released) })
			return link.Frame{Kind: 401}
		})
		net.setUp(a, b, true)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			_, _, _ = endA.Request(ctx, b, link.Frame{Kind: 400})
			close(done)
		}()
		<-entered
		cancel()
		select {
		case <-done:
		case <-time.After(eventTimeout):
			t.Fatal("Request did not return after the caller's context ended")
		}
	})

	select {
	case <-released:
	case <-time.After(eventTimeout):
		t.Fatal("the abandoned handler was not canceled when the test cleanup ran")
	}
}

// TestFakeNetUnsupported checks that an unhandled frame kind returns a
// *link.UnsupportedError with sent=true.
func TestFakeNetUnsupported(t *testing.T) {
	net := newFakeNet(t)
	a, b := fakenetPeer(1), fakenetPeer(2)
	endA := net.end(a)
	net.end(b)
	net.setUp(a, b, true)

	_, sent, err := endA.Request(context.Background(), b, link.Frame{Kind: 399})
	if !sent {
		t.Fatalf("Request sent = false, want true: the request reached the peer")
	}
	var ue *link.UnsupportedError
	if !errors.As(err, &ue) {
		t.Fatalf("Request err = %v, want *link.UnsupportedError", err)
	}
	if ue.Kind != 399 {
		t.Fatalf("UnsupportedError.Kind = %d, want 399", ue.Kind)
	}
	if frames := net.requests(a, b); len(frames) != 1 {
		t.Fatalf("requests(a, b) = %d frames, want 1", len(frames))
	}
}

type linkPair [2]peerID

func pairKey(a, b peerID) linkPair {
	if lessPeer(a, b) {
		return linkPair{a, b}
	}
	return linkPair{b, a}
}

func lessPeer(a, b peerID) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}

type fakeNet struct {
	mu sync.Mutex

	ends           map[peerID]*fakeEnd
	up             map[linkPair]bool
	down           map[linkPair]chan struct{}
	reqs           map[linkPair][]link.Frame
	kickCounts     map[linkPair]int
	kickHooks      map[linkPair][]func()
	drops          map[linkPair]int
	replyHook      func()
	handlerCancels map[int]context.CancelFunc
	nextHandler    int
	closed         bool
}

func newFakeNet(t *testing.T) *fakeNet {
	t.Helper()
	n := &fakeNet{
		ends:           make(map[peerID]*fakeEnd),
		up:             make(map[linkPair]bool),
		down:           make(map[linkPair]chan struct{}),
		reqs:           make(map[linkPair][]link.Frame),
		kickCounts:     make(map[linkPair]int),
		kickHooks:      make(map[linkPair][]func()),
		drops:          make(map[linkPair]int),
		handlerCancels: make(map[int]context.CancelFunc),
	}
	t.Cleanup(n.stop)
	return n
}

func (n *fakeNet) stop() {
	n.mu.Lock()
	n.closed = true
	cancels := make([]context.CancelFunc, 0, len(n.handlerCancels))
	for _, cancel := range n.handlerCancels {
		cancels = append(cancels, cancel)
	}
	n.handlerCancels = make(map[int]context.CancelFunc)
	n.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (n *fakeNet) watchHandler(cancel context.CancelFunc) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		cancel()
		return 0
	}
	n.nextHandler++
	n.handlerCancels[n.nextHandler] = cancel
	return n.nextHandler
}

func (n *fakeNet) unwatchHandler(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlerCancels, id)
}

func (n *fakeNet) end(self peerID) *fakeEnd {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.endLocked(self)
}

func (n *fakeNet) endLocked(self peerID) *fakeEnd {
	if e := n.ends[self]; e != nil {
		return e
	}
	e := &fakeEnd{
		net:      n,
		self:     self,
		handlers: make(map[link.FrameKind]func(context.Context, peerID, link.Frame) link.Frame),
	}
	n.ends[self] = e
	return e
}

// setUp marks the link between a and b up or down and fires the matching
// callbacks on both ends; callbacks fire only on a transition, in order and
// outside the network lock.
func (n *fakeNet) setUp(a, b peerID, up bool) {
	n.mu.Lock()

	key := pairKey(a, b)
	wasUp := n.up[key]
	changed := false
	var closing chan struct{}
	switch {
	case up && !wasUp:
		changed = true
		n.up[key] = true
		n.down[key] = make(chan struct{})
	case !up && wasUp:
		changed = true
		delete(n.up, key)
		closing = n.down[key]
		delete(n.down, key)
	}

	endA := n.endLocked(a)
	endB := n.endLocked(b)
	var upsA, upsB []func(peerID, []byte)
	var downsA, downsB []func(peerID)
	if changed {
		upsA, downsA = endA.callbacksLocked()
		upsB, downsB = endB.callbacksLocked()
	}
	n.mu.Unlock()

	if !changed {
		return
	}
	if closing != nil {
		close(closing)
	}
	if up {
		for _, f := range upsA {
			f(b, nil)
		}
		for _, f := range upsB {
			f(a, nil)
		}
		return
	}
	for _, f := range downsA {
		f(b)
	}
	for _, f := range downsB {
		f(a)
	}
}

// dropReplies loses the next count replies to requests sent from from to to;
// the handler still runs and the requester sees the link go down.
func (n *fakeNet) dropReplies(from, to peerID, count int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.drops[linkPair{from, to}] = count
}

// onReply runs f when a reply reaches the caller, before the request resolves
// it, making the reply-versus-down race deterministic.
func (n *fakeNet) onReply(f func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.replyHook = f
}

func (n *fakeNet) reachedReply() {
	n.mu.Lock()
	f := n.replyHook
	n.mu.Unlock()
	if f != nil {
		f()
	}
}

func (n *fakeNet) onKick(self, peer peerID, f func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := linkPair{self, peer}
	n.kickHooks[key] = append(n.kickHooks[key], f)
}

func (n *fakeNet) requests(from, to peerID) []link.Frame {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]link.Frame(nil), n.reqs[linkPair{from, to}]...)
}

func (n *fakeNet) kicks(self, peer peerID) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.kickCounts[linkPair{self, peer}]
}

func (n *fakeNet) linkState(self, peer peerID) (up bool, down <-chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := pairKey(self, peer)
	ch := n.down[key]
	if ch == nil {
		ch = make(chan struct{})
		n.down[key] = ch
	}
	return n.up[key], ch
}

func (n *fakeNet) recordRequest(from, to peerID, f link.Frame) {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := linkPair{from, to}
	n.reqs[key] = append(n.reqs[key], f)
}

func (n *fakeNet) takeDrop(from, to peerID) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := linkPair{from, to}
	if n.drops[key] <= 0 {
		return false
	}
	n.drops[key]--
	return true
}

// fakeEnd is one Broker's view of the fake network; it implements deliveryLink.
type fakeEnd struct {
	net  *fakeNet
	self peerID

	mu       sync.Mutex
	handlers map[link.FrameKind]func(context.Context, peerID, link.Frame) link.Frame
	ups      []func(peerID, []byte)
	downs    []func(peerID)
}

var _ deliveryLink = (*fakeEnd)(nil)

// Request follows the link contract: sent is false when the link is not
// established and true once the frame is out, even if the reply is lost.
func (e *fakeEnd) Request(ctx context.Context, p peerID, f link.Frame) (link.Frame, bool, error) {
	up, down := e.net.linkState(e.self, p)
	if !up {
		return link.Frame{}, false, fmt.Errorf("%w: fake link down", link.ErrNotEstablished)
	}
	e.net.recordRequest(e.self, p, f)

	handler := e.net.end(p).handler(f.Kind)
	if handler == nil {
		return link.Frame{}, true, &link.UnsupportedError{Kind: f.Kind}
	}

	// The handler runs on its own context, cancelled only when the connection
	// ends; its cancel is registered so test cleanup ends an abandoned handler.
	handlerCtx, cancelHandler := context.WithCancel(context.Background())
	handlerID := e.net.watchHandler(cancelHandler)
	go func() {
		select {
		case <-down:
			cancelHandler()
		case <-handlerCtx.Done():
		}
	}()

	replies := make(chan link.Frame, 1)
	go func() {
		defer e.net.unwatchHandler(handlerID)
		defer cancelHandler()
		replies <- handler(handlerCtx, e.self, f)
	}()

	select {
	case reply := <-replies:
		e.net.reachedReply()
		// A link that went down before the reply is resolved wins over the reply,
		// so an unordered select cannot report success for a dropped link.
		select {
		case <-down:
			return link.Frame{}, true, link.ErrLinkDown
		default:
		}
		if e.net.takeDrop(e.self, p) {
			e.net.setUp(e.self, p, false)
			return link.Frame{}, true, link.ErrLinkDown
		}
		return reply, true, nil
	case <-down:
		return link.Frame{}, true, link.ErrLinkDown
	case <-ctx.Done():
		return link.Frame{}, true, ctx.Err()
	}
}

func (e *fakeEnd) HandleRequest(kind link.FrameKind, h func(context.Context, peerID, link.Frame) link.Frame) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.handlers[kind] = h
}

func (e *fakeEnd) handler(kind link.FrameKind) func(context.Context, peerID, link.Frame) link.Frame {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.handlers[kind]
}

func (e *fakeEnd) Subscribe(onUp func(peerID, []byte), onDown func(peerID)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if onUp != nil {
		e.ups = append(e.ups, onUp)
	}
	if onDown != nil {
		e.downs = append(e.downs, onDown)
	}
}

func (e *fakeEnd) Established(p peerID) bool {
	up, _ := e.net.linkState(e.self, p)
	return up
}

func (e *fakeEnd) Kick(p peerID) {
	n := e.net
	key := linkPair{e.self, p}
	n.mu.Lock()
	n.kickCounts[key]++
	hooks := append([]func(){}, n.kickHooks[key]...)
	n.mu.Unlock()
	for _, f := range hooks {
		f()
	}
}

func (e *fakeEnd) callbacksLocked() (ups []func(peerID, []byte), downs []func(peerID)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]func(peerID, []byte){}, e.ups...), append([]func(peerID){}, e.downs...)
}

func newWriteInboxDelivery(t *testing.T, settings sendSettings) (*delivery, *bytes.Buffer) {
	t.Helper()
	var level slog.LevelVar
	buf := &bytes.Buffer{}
	d := newDelivery(deliveryDeps{
		Settings: newFakeSettings(settings, "hostA"),
		Log:      runlog.NewLogger(buf, &level),
	})
	return d, buf
}

func writeInboxHandoffTarget(name string, h handoff) agentView {
	return handTestAgent(name, name, uint32(os.Geteuid()), h)
}

// TestHandoffWritten checks that an accepted hand-off succeeds after one call
// and passes the signature, body and message id through.
func TestHandoffWritten(t *testing.T) {
	const msgID = "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6b"
	hand := newScriptedHandoff(handWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "api-worker@hostA", "hello", msgID)
	if got != written {
		t.Fatalf("outcome = %v, want written", got)
	}
	calls := hand.Calls()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	if calls[0].Sig != "api-worker@hostA" || calls[0].Text != "hello" || calls[0].MsgID != msgID {
		t.Fatalf("call = %+v, want the signature, body and message id passed through", calls[0])
	}
}

// TestHandoffRetriesNotWritten checks that a hand-off the adapter did not accept
// is retried InboxRetries more times with the backoff between calls.
func TestHandoffRetriesNotWritten(t *testing.T) {
	const (
		retries = 2
		backoff = 5 * time.Millisecond
	)
	hand := newScriptedHandoff(handNotWritten, handNotWritten, handNotWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: retries,
		InboxBackoff: backoff,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(2*time.Second), target, "sig", "text", "msg")
	if got != notWritten {
		t.Fatalf("outcome = %v, want notWritten", got)
	}
	calls := hand.Calls()
	if len(calls) != retries+1 {
		t.Fatalf("calls = %d, want %d", len(calls), retries+1)
	}
	for i := 1; i < len(calls); i++ {
		if gap := calls[i].At.Sub(calls[i-1].At); gap < backoff {
			t.Fatalf("gap between calls %d and %d = %v, want at least %v", i-1, i, gap, backoff)
		}
	}
}

// TestHandoffRecoversOnRetry checks that a later accepted hand-off succeeds
// after one the adapter did not accept.
func TestHandoffRecoversOnRetry(t *testing.T) {
	hand := newScriptedHandoff(handNotWritten, handWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 2,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != written {
		t.Fatalf("outcome = %v, want written", got)
	}
	if n := hand.Count(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
}

// TestHandoffUncertainNoRetry checks that an uncertain hand-off is never
// retried, so the adapter cannot receive two copies.
func TestHandoffUncertainNoRetry(t *testing.T) {
	hand := newScriptedHandoff(handUncertain)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 5,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != uncertain {
		t.Fatalf("outcome = %v, want uncertain", got)
	}
	if n := hand.Count(); n != 1 {
		t.Fatalf("calls = %d, want 1", n)
	}
}

// TestHandoffGoneNoRetry checks that an agent gone before or during the hand-off
// is not retried.
func TestHandoffGoneNoRetry(t *testing.T) {
	hand := newScriptedHandoff(handGone)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 5,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(time.Second), target, "sig", "text", "msg")
	if got != gone {
		t.Fatalf("outcome = %v, want gone", got)
	}
	if n := hand.Count(); n != 1 {
		t.Fatalf("calls = %d, want 1", n)
	}
}

// TestHandoffDurationCappedByRemaining checks that one hand-off never gets more
// time than send.inbox_timeout or than is left before the deadline.
func TestHandoffDurationCappedByRemaining(t *testing.T) {
	t.Run("inbox timeout is smaller", func(t *testing.T) {
		const timeout = time.Second
		hand := newScriptedHandoff(handWritten)
		d, _ := newWriteInboxDelivery(t, sendSettings{
			InboxRetries: 2,
			InboxBackoff: time.Millisecond,
			InboxTimeout: timeout,
		})
		target := writeInboxHandoffTarget("api-worker", hand)

		if got := d.writeInbox(context.Background(), time.Now().Add(time.Hour), target, "sig", "text", "msg"); got != written {
			t.Fatalf("outcome = %v, want written", got)
		}
		calls := hand.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls = %d, want 1", len(calls))
		}
		if calls[0].Duration != timeout {
			t.Fatalf("duration = %v, want %v", calls[0].Duration, timeout)
		}
	})

	t.Run("time left is smaller", func(t *testing.T) {
		hand := newScriptedHandoff(handWritten)
		d, _ := newWriteInboxDelivery(t, sendSettings{
			InboxRetries: 2,
			InboxBackoff: time.Millisecond,
			InboxTimeout: time.Hour,
		})
		target := writeInboxHandoffTarget("api-worker", hand)

		if got := d.writeInbox(context.Background(), time.Now().Add(eventTimeout), target, "sig", "text", "msg"); got != written {
			t.Fatalf("outcome = %v, want written", got)
		}
		calls := hand.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls = %d, want 1", len(calls))
		}
		if dur := calls[0].Duration; dur <= 0 || dur > eventTimeout {
			t.Fatalf("duration = %v, want in (0, %v]", dur, eventTimeout)
		}
	})
}

// TestHandoffStopsAtDeadline checks that no hand-off starts at or after the
// deadline.
func TestHandoffStopsAtDeadline(t *testing.T) {
	hand := newScriptedHandoff(handWritten)
	d, _ := newWriteInboxDelivery(t, sendSettings{
		InboxRetries: 10,
		InboxBackoff: time.Millisecond,
		InboxTimeout: time.Second,
	})
	target := writeInboxHandoffTarget("api-worker", hand)

	got := d.writeInbox(context.Background(), time.Now().Add(-time.Second), target, "sig", "text", "msg")
	if got != notWritten {
		t.Fatalf("outcome = %v, want notWritten", got)
	}
	if n := hand.Count(); n != 0 {
		t.Fatalf("calls = %d, want 0", n)
	}
}

// maxLoopbackMessageSize must match the link implementation's 4 MiB message
// limit, so a frame that passes too_large has room on the wire.
const maxLoopbackMessageSize = 4 << 20

// loopbackLink implements deliveryLink over a real linkpb.Link gRPC stream on
// 127.0.0.1; both ends share one object, so a test can use it as both sender and
// receiver link. It is test-only; production uses *link.Link.
type loopbackLink struct {
	linkpb.UnimplementedLinkServer

	t          *testing.T
	serverPeer peerID // identity attributed to requests arriving on the server
	clientPeer peerID // identity of the server as the client end names it

	mu       sync.Mutex
	handlers map[link.FrameKind]func(context.Context, peerID, link.Frame) link.Frame
	ups      []func(peerID, []byte)

	// stream is the current client stream, nil while the stream is down.
	stream       linkpb.Link_ConnectClient
	streamCancel context.CancelFunc
	streamDown   chan struct{}
	up           bool
	pending      map[uint64]chan *linkpb.Frame

	// sendMu serializes Send on both streams: gRPC allows one sender per stream,
	// and handler goroutines reply concurrently.
	sendMu sync.Mutex
	nextID atomic.Uint64

	lis  net.Listener
	srv  *grpc.Server
	conn *grpc.ClientConn
}

var _ deliveryLink = (*loopbackLink)(nil)

// newLoopbackLink creates the link between two ends: serverPeer is the identity
// the server attributes to the client, and clientPeer the identity the client
// end names the server.
func newLoopbackLink(t *testing.T, serverPeer, clientPeer peerID) *loopbackLink {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("loopback: listen: %v", err)
	}

	l := &loopbackLink{
		t:          t,
		serverPeer: serverPeer,
		clientPeer: clientPeer,
		handlers:   make(map[link.FrameKind]func(context.Context, peerID, link.Frame) link.Frame),
		pending:    make(map[uint64]chan *linkpb.Frame),
		lis:        lis,
	}
	l.srv = grpc.NewServer(
		grpc.MaxRecvMsgSize(maxLoopbackMessageSize),
		grpc.MaxSendMsgSize(maxLoopbackMessageSize),
	)
	linkpb.RegisterLinkServer(l.srv, l)
	go func() { _ = l.srv.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxLoopbackMessageSize),
			grpc.MaxCallSendMsgSize(maxLoopbackMessageSize),
		),
	)
	if err != nil {
		l.srv.Stop()
		t.Fatalf("loopback: dial: %v", err)
	}
	l.conn = conn

	t.Cleanup(func() {
		l.closeStream()
		_ = conn.Close()
		l.srv.Stop()
	})

	l.reopen()
	return l
}

// Connect runs the server side of the stream, handing each request frame to its
// handler and answering an unregistered kind as unsupported.
func (l *loopbackLink) Connect(stream linkpb.Link_ConnectServer) error {
	for {
		f, err := stream.Recv()
		if err != nil {
			return nil
		}
		if f.GetIsReply() {
			continue
		}
		l.dispatch(stream, f)
	}
}

func (l *loopbackLink) dispatch(stream linkpb.Link_ConnectServer, f *linkpb.Frame) {
	handler := l.handler(link.FrameKind(f.GetKind()))
	if handler == nil {
		l.reply(stream, unsupportedLoopbackFrame(f))
		return
	}
	ctx := stream.Context()
	go func() {
		reply := handler(ctx, l.serverPeer, link.Frame{
			Kind:    link.FrameKind(f.GetKind()),
			Payload: f.GetPayload(),
		})
		l.reply(stream, &linkpb.Frame{
			Kind:      reply.Kind,
			RequestId: f.GetRequestId(),
			IsReply:   true,
			Payload:   reply.Payload,
		})
	}()
}

func unsupportedLoopbackFrame(req *linkpb.Frame) *linkpb.Frame {
	payload, err := proto.Marshal(&linkpb.Unsupported{RequestKind: req.GetKind()})
	if err != nil {
		payload = nil
	}
	return &linkpb.Frame{
		Kind:      linkpb.KindUnsupported,
		RequestId: req.GetRequestId(),
		IsReply:   true,
		Payload:   payload,
	}
}

// reply sends f on the server stream; a stream the test closed makes Send fail,
// which the test relies on, so the error is ignored.
func (l *loopbackLink) reply(stream linkpb.Link_ConnectServer, f *linkpb.Frame) {
	l.sendMu.Lock()
	defer l.sendMu.Unlock()
	_ = stream.Send(f)
}

// Request sends a kind-400 frame and waits for its reply; the sent flag is false
// before the write and true after, and a stream ending after the write yields
// ErrLinkDown.
func (l *loopbackLink) Request(ctx context.Context, _ peerID, f link.Frame) (link.Frame, bool, error) {
	l.mu.Lock()
	stream := l.stream
	down := l.streamDown
	up := l.up
	if !up || stream == nil {
		l.mu.Unlock()
		return link.Frame{}, false, fmt.Errorf("%w: loopback stream is closed", link.ErrNotEstablished)
	}
	id := l.nextID.Add(1)
	ch := make(chan *linkpb.Frame, 1)
	l.pending[id] = ch
	l.mu.Unlock()

	defer l.forget(id)

	l.sendMu.Lock()
	err := stream.Send(&linkpb.Frame{Kind: f.Kind, RequestId: id, Payload: f.Payload})
	l.sendMu.Unlock()
	if err != nil {
		return link.Frame{}, false, fmt.Errorf("%w: %v", link.ErrNotEstablished, err)
	}

	select {
	case reply := <-ch:
		if reply == nil {
			return link.Frame{}, true, link.ErrLinkDown
		}
		return loopbackReply(f.Kind, reply)
	case <-down:
		// A reply may have arrived just before the stream ended; prefer it.
		select {
		case reply := <-ch:
			if reply != nil {
				return loopbackReply(f.Kind, reply)
			}
		default:
		}
		return link.Frame{}, true, link.ErrLinkDown
	case <-ctx.Done():
		return link.Frame{}, true, ctx.Err()
	}
}

func loopbackReply(kind link.FrameKind, reply *linkpb.Frame) (link.Frame, bool, error) {
	if reply.GetKind() == linkpb.KindUnsupported {
		refused := &linkpb.Unsupported{}
		if err := proto.Unmarshal(reply.GetPayload(), refused); err != nil {
			return link.Frame{}, true, &link.UnsupportedError{Kind: kind}
		}
		return link.Frame{}, true, &link.UnsupportedError{Kind: link.FrameKind(refused.GetRequestKind())}
	}
	return link.Frame{Kind: reply.GetKind(), Payload: reply.GetPayload()}, true, nil
}

// forget drops the pending entry of id; deleting a missing key is harmless.
func (l *loopbackLink) forget(id uint64) {
	l.mu.Lock()
	delete(l.pending, id)
	l.mu.Unlock()
}

func (l *loopbackLink) recv(stream linkpb.Link_ConnectClient, down chan struct{}) {
	for {
		f, err := stream.Recv()
		if err != nil {
			l.endStream(down)
			return
		}
		if !f.GetIsReply() {
			continue
		}
		l.mu.Lock()
		ch := l.pending[f.GetRequestId()]
		delete(l.pending, f.GetRequestId())
		l.mu.Unlock()
		if ch != nil {
			select {
			case ch <- f:
			default:
			}
		}
	}
}

func (l *loopbackLink) endStream(down chan struct{}) {
	l.mu.Lock()
	if l.streamDown != down {
		l.mu.Unlock()
		return
	}
	l.up = false
	l.stream = nil
	l.streamDown = nil
	cancel := l.streamCancel
	l.streamCancel = nil
	pending := l.pending
	l.pending = make(map[uint64]chan *linkpb.Frame)
	close(down)
	l.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	for _, ch := range pending {
		close(ch)
	}
}

func (l *loopbackLink) closeStream() {
	l.mu.Lock()
	down := l.streamDown
	l.mu.Unlock()
	if down != nil {
		l.endStream(down)
	}
}

// reopen builds a new client stream and fires the onUp callbacks; it is the
// dialer's redial, also used by Kick.
func (l *loopbackLink) reopen() {
	l.mu.Lock()
	if l.up {
		l.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := linkpb.NewLinkClient(l.conn).Connect(ctx)
	if err != nil {
		l.mu.Unlock()
		cancel()
		l.t.Errorf("loopback: reopening the stream: %v", err)
		return
	}
	down := make(chan struct{})
	l.stream = stream
	l.streamCancel = cancel
	l.streamDown = down
	l.up = true
	l.pending = make(map[uint64]chan *linkpb.Frame)
	ups := append([]func(peerID, []byte){}, l.ups...)
	l.mu.Unlock()

	go l.recv(stream, down)
	// One object stands for both ends, so each up callback sees the peer of the
	// end it serves: a send waits on the peer it dialed, the server side on the
	// client that connected.
	for _, f := range ups {
		f(l.serverPeer, nil)
		f(l.clientPeer, nil)
	}
}

// HandleRequest registers the handler for kind.
func (l *loopbackLink) HandleRequest(kind link.FrameKind, h func(context.Context, peerID, link.Frame) link.Frame) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.handlers[kind] = h
}

func (l *loopbackLink) handler(kind link.FrameKind) func(context.Context, peerID, link.Frame) link.Frame {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.handlers[kind]
}

// Subscribe records the up callbacks; down callbacks are ignored because tests
// wait for an explicit reopen.
func (l *loopbackLink) Subscribe(onUp func(peerID, []byte), onDown func(peerID)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if onUp != nil {
		l.ups = append(l.ups, onUp)
	}
	_ = onDown
}

// Established reports whether a client stream is open.
func (l *loopbackLink) Established(peerID) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.up
}

// Kick redials: it reopens the stream and fires onUp, like the link's dialer.
func (l *loopbackLink) Kick(peerID) {
	l.reopen()
}
