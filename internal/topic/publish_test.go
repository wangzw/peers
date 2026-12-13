package topic

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/topic/topicpb"
	"google.golang.org/protobuf/proto"
)

func pubNewRegistry(t *testing.T, fl *fakeLink) (*Registry, *bytes.Buffer) {
	t.Helper()
	buf := &bytes.Buffer{}
	return &Registry{
		t:     fl,
		log:   slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
		self:  fl.self,
		local: newLocalTable(),
		peers: map[link.Fingerprint]*peerState{},
	}, buf
}

func pubLinkPeer(t *testing.T, r *Registry, fl *fakeLink, p link.Fingerprint, salt []byte, remoteTopics ...string) {
	t.Helper()
	fl.up(p, salt)
	flushAll(t, fl)

	r.mu.Lock()
	defer r.mu.Unlock()
	ps := newPeerState(salt, r.self, p, r.local.topicNames())
	set := make(map[[32]byte]struct{}, len(remoteTopics))
	for _, name := range remoteTopics {
		set[digest(salt, p, name)] = struct{}{}
	}
	ps.setRemote(set)
	ps.recompute()
	r.peers[p] = ps
	fl.clearSent(p)
}

func pubDigestSet(self link.Fingerprint, salt []byte, names ...string) map[[32]byte]struct{} {
	set := make(map[[32]byte]struct{}, len(names))
	for _, name := range names {
		set[digest(salt, self, name)] = struct{}{}
	}
	return set
}

func pubCheckDigests(t *testing.T, f fakeFrame, want map[[32]byte]struct{}) {
	t.Helper()
	if f.Kind != topicpb.KindTopicDigests {
		t.Fatalf("frame kind = %d, want TopicDigests", f.Kind)
	}
	m := decodeDigests(t, f)
	if len(m.Digests) != len(want) {
		t.Fatalf("TopicDigests has %d digests, want %d", len(m.Digests), len(want))
	}
	for _, b := range m.Digests {
		d, err := parseDigest(b)
		if err != nil {
			t.Fatalf("TopicDigests contains a bad digest: %v", err)
		}
		if _, ok := want[d]; !ok {
			t.Errorf("TopicDigests contains an unexpected digest %x", d)
		}
	}
}

func pubCheckRoster(t *testing.T, f fakeFrame, d [32]byte, want []Member) {
	t.Helper()
	if f.Kind != topicpb.KindRoster {
		t.Fatalf("frame kind = %d, want Roster", f.Kind)
	}
	m := decodeRoster(t, f)
	if !bytes.Equal(m.Digest, d[:]) {
		t.Fatalf("Roster digest = %x, want %x", m.Digest, d)
	}
	if got := pubMembers(m.Members); !slices.Equal(got, want) {
		t.Errorf("Roster members = %+v, want %+v", got, want)
	}
}

func pubCheckDelta(t *testing.T, f fakeFrame, d [32]byte, added []Member, removed []memberKey, changed []Member) {
	t.Helper()
	if f.Kind != topicpb.KindRosterDelta {
		t.Fatalf("frame kind = %d, want RosterDelta", f.Kind)
	}
	m := decodeDelta(t, f)
	if !bytes.Equal(m.Digest, d[:]) {
		t.Fatalf("RosterDelta digest = %x, want %x", m.Digest, d)
	}
	if got := pubMembers(m.Added); !slices.Equal(got, added) {
		t.Errorf("RosterDelta added = %+v, want %+v", got, added)
	}
	if got := pubKeys(m.Removed); !slices.Equal(got, removed) {
		t.Errorf("RosterDelta removed = %+v, want %+v", got, removed)
	}
	if got := pubMembers(m.Changed); !slices.Equal(got, changed) {
		t.Errorf("RosterDelta changed = %+v, want %+v", got, changed)
	}
}

func pubMembers(ps []*topicpb.Member) []Member {
	out := make([]Member, 0, len(ps))
	for _, p := range ps {
		out = append(out, memberFromWire(p))
	}
	return out
}

func pubKeys(ks []*topicpb.MemberKey) []memberKey {
	out := make([]memberKey, 0, len(ks))
	for _, k := range ks {
		out = append(out, memberKey{Name: k.Name, Ref: k.Ref})
	}
	return out
}

// TestJoinAndTopicsOf checks that joining records the membership and that an
// agent can belong to several topics at once.
func TestJoinAndTopicsOf(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a AgentID = "a"

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	if err := r.Join(a, "release"); err != nil {
		t.Fatalf("Join(release): %v", err)
	}
	if err := r.Join(a, "t2"); err != nil {
		t.Fatalf("Join(t2): %v", err)
	}

	r.mu.RLock()
	got := r.local.topicsOf(a)
	r.mu.RUnlock()
	if want := []string{"release", "t2"}; !slices.Equal(got, want) {
		t.Errorf("topicsOf(a) = %v, want %v", got, want)
	}
}

// TestJoinFrameOrder checks the frames a join sends to peers that share the
// topic and to those that do not.
func TestJoinFrameOrder(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a, b AgentID = "a", "b"
	salt := []byte("salt-1")
	p, q := fakeLinkFingerprint(1), fakeLinkFingerprint(2)
	pubLinkPeer(t, r, fl, p, salt, "t9")
	pubLinkPeer(t, r, fl, q, salt)

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	if err := r.Join(a, "t9"); err != nil {
		t.Fatalf("Join(a, t9): %v", err)
	}

	pf := fl.sentFrames(p)
	if len(pf) != 2 {
		t.Fatalf("peer p received %d frames, want 2", len(pf))
	}
	pubCheckDigests(t, pf[0], pubDigestSet(r.self, salt, "t9"))
	pubCheckRoster(t, pf[1], digest(salt, r.self, "t9"), []Member{{Name: "api-worker", Ref: "aaaaaa", ID: "a"}})

	qf := fl.sentFrames(q)
	if len(qf) != 1 {
		t.Fatalf("peer q received %d frames, want only TopicDigests", len(qf))
	}
	pubCheckDigests(t, qf[0], pubDigestSet(r.self, salt, "t9"))

	fl.clearSent(p)
	fl.clearSent(q)
	r.AgentChanged(b, Member{Name: "frontend", Ref: "bbbbbb"})
	if err := r.Join(b, "t9"); err != nil {
		t.Fatalf("Join(b, t9): %v", err)
	}

	pf = fl.sentFrames(p)
	if len(pf) != 1 {
		t.Fatalf("peer p received %d frames for the second join, want 1", len(pf))
	}
	pubCheckDelta(t, pf[0], digest(salt, r.self, "t9"), []Member{{Name: "frontend", Ref: "bbbbbb", ID: "b"}}, nil, nil)
	if qf := fl.sentFrames(q); len(qf) != 0 {
		t.Errorf("peer q received %d frames for a topic it does not share, want 0", len(qf))
	}
}

// TestLeaveFrames checks that leaving a topic with members left sends a
// RosterDelta and that the last leave sends TopicDigests.
func TestLeaveFrames(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a, b AgentID = "a", "b"
	salt := []byte("salt-1")
	p := fakeLinkFingerprint(1)
	pubLinkPeer(t, r, fl, p, salt, "t1")

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	r.AgentChanged(b, Member{Name: "frontend", Ref: "bbbbbb"})
	if err := r.Join(a, "t1"); err != nil {
		t.Fatalf("Join(a, t1): %v", err)
	}
	if err := r.Join(b, "t1"); err != nil {
		t.Fatalf("Join(b, t1): %v", err)
	}
	fl.clearSent(p)

	if err := r.Leave(a, "t1"); err != nil {
		t.Fatalf("Leave(a, t1): %v", err)
	}
	pf := fl.sentFrames(p)
	if len(pf) != 1 {
		t.Fatalf("peer p received %d frames after Leave(a), want 1", len(pf))
	}
	pubCheckDelta(t, pf[0], digest(salt, r.self, "t1"), nil, []memberKey{{Name: "api-worker", Ref: "aaaaaa"}}, nil)

	fl.clearSent(p)
	if err := r.Leave(b, "t1"); err != nil {
		t.Fatalf("Leave(b, t1): %v", err)
	}
	pf = fl.sentFrames(p)
	if len(pf) != 1 {
		t.Fatalf("peer p received %d frames after the last leave, want only TopicDigests", len(pf))
	}
	pubCheckDigests(t, pf[0], pubDigestSet(r.self, salt))
}

// TestLeaveAllFrames checks the frames when an agent disappears: one TopicDigests
// for the emptied topics and a RosterDelta for each topic that still has members.
func TestLeaveAllFrames(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a, b AgentID = "a", "b"
	salt := []byte("salt-1")
	p := fakeLinkFingerprint(1)
	pubLinkPeer(t, r, fl, p, salt, "t1", "t2")

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	r.AgentChanged(b, Member{Name: "frontend", Ref: "bbbbbb"})
	for _, step := range []struct {
		agent AgentID
		topic string
	}{{a, "t1"}, {a, "t2"}, {b, "t2"}} {
		if err := r.Join(step.agent, step.topic); err != nil {
			t.Fatalf("Join(%s, %s): %v", step.agent, step.topic, err)
		}
	}
	fl.clearSent(p)

	r.LeaveAll(a)

	pf := fl.sentFrames(p)
	if len(pf) != 2 {
		t.Fatalf("peer p received %d frames after LeaveAll, want 2", len(pf))
	}
	pubCheckDigests(t, pf[0], pubDigestSet(r.self, salt, "t2"))
	pubCheckDelta(t, pf[1], digest(salt, r.self, "t2"), nil, []memberKey{{Name: "api-worker", Ref: "aaaaaa"}}, nil)

	r.mu.RLock()
	topics := r.local.topicsOf(a)
	r.mu.RUnlock()
	if topics != nil {
		t.Errorf("topicsOf after LeaveAll = %v, want nil", topics)
	}
	if err := r.Join(a, "t1"); !errors.Is(err, ErrUnknownAgent) {
		t.Errorf("Join after LeaveAll: err = %v, want ErrUnknownAgent", err)
	}
}

// TestIdempotentAndInvalid checks that repeated joins and leaving an unjoined
// topic succeed silently, and that invalid names and unknown agents are
// rejected without frames.
func TestIdempotentAndInvalid(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a AgentID = "a"
	salt := []byte("salt-1")
	p := fakeLinkFingerprint(1)
	pubLinkPeer(t, r, fl, p, salt, "t1")

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	if err := r.Join(a, "t1"); err != nil {
		t.Fatalf("Join(a, t1): %v", err)
	}
	fl.clearSent(p)

	if err := r.Join(a, "t1"); err != nil {
		t.Errorf("repeated Join = %v, want nil", err)
	}
	if err := r.Leave(a, "t2"); err != nil {
		t.Errorf("Leave of an unjoined topic = %v, want nil", err)
	}
	if err := r.Join(a, ""); !errors.Is(err, ErrInvalidTopic) {
		t.Errorf("Join with an empty name = %v, want ErrInvalidTopic", err)
	}
	if err := r.Leave(a, "a\x00b"); !errors.Is(err, ErrInvalidTopic) {
		t.Errorf("Leave with a control character = %v, want ErrInvalidTopic", err)
	}
	if err := r.Join("nobody", "t1"); !errors.Is(err, ErrUnknownAgent) {
		t.Errorf("Join for an unknown agent = %v, want ErrUnknownAgent", err)
	}
	if err := r.Leave("nobody", "t1"); err != nil {
		t.Errorf("Leave for an unknown agent = %v, want nil", err)
	}

	if pf := fl.sentFrames(p); len(pf) != 0 {
		t.Errorf("peer p received %d frames from idempotent or invalid operations, want 0", len(pf))
	}
}

// TestAgentChangedIgnoresCallerID checks that a local member's ID is always the
// AgentID it is keyed by, whatever ID the caller passes, in both frame kinds.
func TestAgentChangedIgnoresCallerID(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	a := testAgentID("a10007")
	salt := []byte("salt-1")
	p := fakeLinkFingerprint(1)
	pubLinkPeer(t, r, fl, p, salt, "t1")

	foreign := string(testAgentID("c10007"))
	r.AgentChanged(a, Member{Name: "api-worker", Ref: "a10007", ID: foreign})
	if err := r.Join(a, "t1"); err != nil {
		t.Fatalf("Join: %v", err)
	}
	pf := fl.sentFrames(p)
	if len(pf) != 2 {
		t.Fatalf("Join produced %d frames, want TopicDigests and Roster", len(pf))
	}
	pubCheckRoster(t, pf[1], digest(salt, r.self, "t1"), []Member{{Name: "api-worker", Ref: "a10007", ID: string(a)}})

	fl.clearSent(p)
	r.AgentChanged(a, Member{Name: "api-worker", Ref: "a10007", Status: "busy", ID: foreign})
	pf = fl.sentFrames(p)
	if len(pf) != 1 {
		t.Fatalf("a status change produced %d frames, want 1", len(pf))
	}
	pubCheckDelta(t, pf[0], digest(salt, r.self, "t1"), nil, nil,
		[]Member{{Name: "api-worker", Ref: "a10007", Status: "busy", ID: string(a)}})
}

// TestAgentChangedFrames checks how a change of name, previous name, Ref and
// status is encoded.
func TestAgentChangedFrames(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a AgentID = "a"
	salt := []byte("salt-1")
	p := fakeLinkFingerprint(1)
	pubLinkPeer(t, r, fl, p, salt, "t1")

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	if err := r.Join(a, "t1"); err != nil {
		t.Fatalf("Join(a, t1): %v", err)
	}
	d := digest(salt, r.self, "t1")

	fl.clearSent(p)
	r.AgentChanged(a, Member{Name: "api-v2", Ref: "aaaaaa", Status: "busy", PrevName: "api-worker"})
	pf := fl.sentFrames(p)
	if len(pf) != 1 {
		t.Fatalf("rename produced %d frames, want 1", len(pf))
	}
	pubCheckDelta(t, pf[0], d,
		[]Member{{Name: "api-v2", Ref: "aaaaaa", Status: "busy", PrevName: "api-worker", ID: "a"}},
		[]memberKey{{Name: "api-worker", Ref: "aaaaaa"}}, nil)

	fl.clearSent(p)
	r.AgentChanged(a, Member{Name: "api-v2", Ref: "aaaaaa", Status: "busy"})
	pf = fl.sentFrames(p)
	if len(pf) != 1 {
		t.Fatalf("clearing the previous name produced %d frames, want 1", len(pf))
	}
	pubCheckDelta(t, pf[0], d, nil, nil,
		[]Member{{Name: "api-v2", Ref: "aaaaaa", Status: "busy", ID: "a"}})

	fl.clearSent(p)
	r.AgentChanged(a, Member{Name: "api-v2", Ref: "aaaaaa", Status: "idle"})
	pf = fl.sentFrames(p)
	if len(pf) != 1 {
		t.Fatalf("a status change produced %d frames, want 1", len(pf))
	}
	pubCheckDelta(t, pf[0], d, nil, nil,
		[]Member{{Name: "api-v2", Ref: "aaaaaa", Status: "idle", ID: "a"}})

	fl.clearSent(p)
	r.AgentChanged(a, Member{Name: "api-v2", Ref: "aaaaaaa", Status: "waiting"})
	pf = fl.sentFrames(p)
	if len(pf) != 1 {
		t.Fatalf("a Ref change produced %d frames, want 1", len(pf))
	}
	pubCheckDelta(t, pf[0], d,
		[]Member{{Name: "api-v2", Ref: "aaaaaaa", Status: "waiting", ID: "a"}},
		[]memberKey{{Name: "api-v2", Ref: "aaaaaa"}}, nil)

	fl.clearSent(p)
	r.AgentChanged(a, Member{Name: "api-v2", Ref: "aaaaaaa", Status: "waiting"})
	if pf := fl.sentFrames(p); len(pf) != 0 {
		t.Errorf("an unchanged AgentChanged produced %d frames, want 0", len(pf))
	}
}

// TestAgentChangedWithoutTopics checks that an introduced agent with no topic
// produces no frames.
func TestAgentChangedWithoutTopics(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a AgentID = "a"
	salt := []byte("salt-1")
	p := fakeLinkFingerprint(1)
	pubLinkPeer(t, r, fl, p, salt, "t1")

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	r.AgentChanged(a, Member{Name: "api-v2", Ref: "aaaaaa", Status: "busy", PrevName: "api-worker"})
	r.AgentChanged(a, Member{Name: "api-v3", Ref: "bbbbbb", Status: "idle", PrevName: "api-v2"})
	r.AgentChanged(a, Member{})

	if pf := fl.sentFrames(p); len(pf) != 0 {
		t.Errorf("AgentChanged for an agent without topics sent %d frames, want 0", len(pf))
	}
}

// TestDeltaOnlyToSharingPeers checks that an incremental change reaches only the
// peers that share the topic.
func TestDeltaOnlyToSharingPeers(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a, b AgentID = "a", "b"
	salt := []byte("salt-1")
	p, q := fakeLinkFingerprint(1), fakeLinkFingerprint(2)
	pubLinkPeer(t, r, fl, p, salt, "t1")
	pubLinkPeer(t, r, fl, q, salt, "t2")

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	r.AgentChanged(b, Member{Name: "frontend", Ref: "bbbbbb"})
	if err := r.Join(a, "t1"); err != nil {
		t.Fatalf("Join(a, t1): %v", err)
	}
	if err := r.Join(b, "t1"); err != nil {
		t.Fatalf("Join(b, t1): %v", err)
	}
	fl.clearSent(p)
	fl.clearSent(q)

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa", Status: "busy"})

	if pf := fl.sentFrames(p); len(pf) != 1 {
		t.Errorf("sharing peer p received %d frames, want 1", len(pf))
	}
	if qf := fl.sentFrames(q); len(qf) != 0 {
		t.Errorf("non-sharing peer q received %d frames, want 0", len(qf))
	}
}

// TestPeersVisitedInFingerprintOrder checks that one event reaches the peers in
// ascending fingerprint order.
func TestPeersVisitedInFingerprintOrder(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, _ := pubNewRegistry(t, fl)
	const a AgentID = "a"
	salt := []byte("salt-1")
	p1, p2, p3 := fakeLinkFingerprint(1), fakeLinkFingerprint(2), fakeLinkFingerprint(3)

	for _, p := range []link.Fingerprint{p3, p1, p2} {
		pubLinkPeer(t, r, fl, p, salt, "t1")
	}

	var order []link.Fingerprint
	fl.setSendHook(func(peer link.Fingerprint, _ link.Frame) {
		order = append(order, peer)
	})

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	if err := r.Join(a, "t1"); err != nil {
		t.Fatalf("Join(a, t1): %v", err)
	}

	want := []link.Fingerprint{p1, p1, p2, p2, p3, p3}
	if !slices.Equal(order, want) {
		t.Errorf("Send order = %v, want %v", order, want)
	}
}

// TestSendErrorIsTolerated checks that a failing Send is logged and does not
// stop the event from reaching the other peers.
func TestSendErrorIsTolerated(t *testing.T) {
	fl := newFakeLink(t, fakeLinkFingerprint(100))
	r, buf := pubNewRegistry(t, fl)
	const a AgentID = "a"
	salt := []byte("salt-1")
	p, q := fakeLinkFingerprint(1), fakeLinkFingerprint(2)
	pubLinkPeer(t, r, fl, p, salt, "t1")
	pubLinkPeer(t, r, fl, q, salt, "t1")

	r.AgentChanged(a, Member{Name: "api-worker", Ref: "aaaaaa"})
	fl.clearSent(p)
	fl.clearSent(q)
	fl.setFailSend(p, true)

	if err := r.Join(a, "t1"); err != nil {
		t.Fatalf("Join(a, t1): %v", err)
	}
	if qf := fl.sentFrames(q); len(qf) != 2 {
		t.Errorf("peer q received %d frames, want TopicDigests and Roster", len(qf))
	}
	if got := buf.String(); !strings.Contains(got, "topic.send_failed") {
		t.Errorf("logs do not mention topic.send_failed:\n%s", got)
	}
}

func leakQueryText(t *testing.T, r *Registry, locals []AgentID, peers []link.Fingerprint) string {
	t.Helper()
	var b strings.Builder
	for _, id := range locals {
		fmt.Fprintf(&b, "TopicsOf(%s) = %+v\n", id, r.TopicsOf(id))
		fmt.Fprintf(&b, "VisibleAgents(%s) = %+v\n", id, r.VisibleAgents(id))
	}
	for _, p := range peers {
		fmt.Fprintf(&b, "RemoteMembers(%s) = %+v\n", p, r.RemoteMembers(p))
	}
	return b.String()
}

func leakMustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("marshal injected frame: %v", err)
	}
	return b
}

func leakAssertAbsent(t *testing.T, where, text string, names ...string) {
	t.Helper()
	for _, name := range names {
		if strings.Contains(text, name) {
			t.Errorf("%s contains %q, which must not leave its Broker", where, name)
		}
	}
}

// TestPrivateTopicNameNeverSent checks that a private topic name never appears in
// the frames sent to the other Broker or in its query results or logs, even
// across joins, leaves, renames, reconnects and a dropped frame.
func TestPrivateTopicNameNeverSent(t *testing.T) {
	const (
		secret = "secret-x"
		shared = "shared-t"
	)

	la := newFakeLink(t, fakeLinkFingerprint(0xA1))
	lb := newFakeLink(t, fakeLinkFingerprint(0xB2))
	ra, _ := newLinkRegistry(t, la)
	rb, bufB := newLinkRegistry(t, lb)

	aID := testAgentID("a10004")
	cID := testAgentID("c10004")
	if err := ra.Join(aID, secret); err != ErrUnknownAgent {
		t.Fatalf("Join before AgentChanged: err = %v, want %v", err, ErrUnknownAgent)
	}
	ra.AgentChanged(aID, Member{Name: "api-worker", Ref: "a10004", Status: "idle"})
	if err := ra.Join(aID, secret); err != nil {
		t.Fatalf("Join %q: %v", secret, err)
	}
	if err := ra.Join(aID, shared); err != nil {
		t.Fatalf("Join %q: %v", shared, err)
	}
	rb.AgentChanged(cID, Member{Name: "frontend", Ref: "c10004", Status: "busy"})
	if err := rb.Join(cID, shared); err != nil {
		t.Fatalf("Join %q: %v", shared, err)
	}

	salt1 := []byte("salt-1")
	connect(la, lb, salt1)
	flushAll(t, la, lb)

	if err := ra.Leave(aID, shared); err != nil {
		t.Fatalf("Leave %q: %v", shared, err)
	}
	if err := ra.Join(aID, shared); err != nil {
		t.Fatalf("rejoin %q: %v", shared, err)
	}
	ra.AgentChanged(aID, Member{Name: "api-v2", Ref: "a10004", Status: "busy", PrevName: "api-worker"})
	ra.AgentChanged(aID, Member{Name: "api-v2", Ref: "a10004", Status: "waiting"})
	flushAll(t, la, lb)

	disconnect(la, lb)
	flushAll(t, la, lb)
	salt2 := []byte("salt-2")
	connect(la, lb, salt2)
	flushAll(t, la, lb)

	unknown := digest(salt2, la.self, "unshared-topic")
	bad := &topicpb.Roster{
		Digest: unknown[:],
		Members: []*topicpb.Member{{
			Name:   secret,
			Ref:    "ref-x",
			Status: topicpb.AgentStatus_AGENT_STATUS_IDLE,
		}},
	}
	injectRaw(lb, la.self, topicpb.KindRoster, leakMustMarshal(t, bad))
	flushAll(t, la, lb)

	frames := la.sentFrames(lb.self)
	if len(frames) == 0 {
		t.Fatal("A sent no frames to B, the scenario did not exercise the wire")
	}
	for i, f := range frames {
		if bytes.Contains(f.Payload, []byte(secret)) {
			t.Errorf("frame %d (kind %d) sent to B contains %q", i, f.Kind, secret)
		}
	}

	// Without this check the test would pass vacuously when the scenario never
	// reached visibility.
	var names []string
	for _, m := range rb.RemoteMembers(la.self) {
		names = append(names, m.Name)
	}
	if len(names) == 0 {
		t.Fatal("B has no remote members from A, the scenario did not reach visibility")
	}

	leakAssertAbsent(t, "B queries", leakQueryText(t, rb, []AgentID{cID}, []link.Fingerprint{la.self}), secret)
	if log := bufB.String(); log == "" {
		t.Fatal("B logged nothing; the dropped frame did not exercise logging")
	} else {
		leakAssertAbsent(t, "B log", log, secret)
	}
}

// TestRosterOnlyToPeersWithMembers checks that the members of a topic reach a
// peer only after that peer has a member in the same topic.
func TestRosterOnlyToPeersWithMembers(t *testing.T) {
	const (
		shared = "t1"
		member = "api-worker"
	)

	la := newFakeLink(t, fakeLinkFingerprint(0xA3))
	lb := newFakeLink(t, fakeLinkFingerprint(0xB4))
	ra, _ := newLinkRegistry(t, la)
	rb, bufB := newLinkRegistry(t, lb)

	aID := testAgentID("a10004")
	cID := testAgentID("c10004")
	ra.AgentChanged(aID, Member{Name: member, Ref: "a10004", Status: "idle"})
	if err := ra.Join(aID, shared); err != nil {
		t.Fatalf("Join %q: %v", shared, err)
	}
	rb.AgentChanged(cID, Member{Name: "frontend", Ref: "c10004", Status: "idle"})

	connect(la, lb, []byte("salt"))
	flushAll(t, la, lb)

	before := la.sentFrames(lb.self)
	if len(before) == 0 {
		t.Fatal("A sent no frames to B on connect")
	}
	for i, f := range before {
		if bytes.Contains(f.Payload, []byte(member)) {
			t.Errorf("frame %d (kind %d) sent to B contains %q before B had a member in the topic", i, f.Kind, member)
		}
	}
	if got := rb.RemoteMembers(la.self); len(got) != 0 {
		t.Fatalf("B learned about A's members before joining a shared topic: %+v", got)
	}
	leakAssertAbsent(t, "B queries before joining", leakQueryText(t, rb, []AgentID{cID}, []link.Fingerprint{la.self}), member)
	leakAssertAbsent(t, "B log before joining", bufB.String(), member)

	if err := rb.Join(cID, shared); err != nil {
		t.Fatalf("Join %q on B: %v", shared, err)
	}
	flushAll(t, la, lb)

	if !leakHasRemote(t, rb.VisibleAgents(cID), member) {
		t.Errorf("B's VisibleAgents(%s) = %+v, want an agent named %q", cID, rb.VisibleAgents(cID), member)
	}
	if !leakHasRemote(t, ra.VisibleAgents(aID), "frontend") {
		t.Errorf("A's VisibleAgents(%s) = %+v, want an agent named %q", aID, ra.VisibleAgents(aID), "frontend")
	}
}

func leakHasRemote(t *testing.T, agents []VisibleAgent, name string) bool {
	t.Helper()
	for _, a := range agents {
		if a.Agent.Peer != (link.Fingerprint{}) && a.Member.Name == name {
			return true
		}
	}
	return false
}

// TestLogsCarryNoNames checks that neither Broker's logs carry a topic name, a
// member name, a previous name or a Ref used in the scenario.
func TestLogsCarryNoNames(t *testing.T) {
	names := []string{
		"secret-alpha", "shared-beta",
		"api-worker", "frontend-controller", "api-v2",
		"api-legacy",
		"a10005", "a1000500", "b10005",
	}

	la := newFakeLink(t, fakeLinkFingerprint(0xA5))
	lb := newFakeLink(t, fakeLinkFingerprint(0xB6))
	ra, bufA := newLinkRegistry(t, la)
	rb, bufB := newLinkRegistry(t, lb)

	aID := testAgentID("a10005")
	cID := testAgentID("b10005")
	ra.AgentChanged(aID, Member{Name: "api-worker", Ref: "a10005", Status: "idle"})
	if err := ra.Join(aID, "secret-alpha"); err != nil {
		t.Fatalf("Join secret-alpha: %v", err)
	}
	if err := ra.Join(aID, "shared-beta"); err != nil {
		t.Fatalf("Join shared-beta: %v", err)
	}
	rb.AgentChanged(cID, Member{Name: "frontend-controller", Ref: "b10005", Status: "idle"})
	if err := rb.Join(cID, "shared-beta"); err != nil {
		t.Fatalf("Join shared-beta on B: %v", err)
	}

	connect(la, lb, []byte("salt-1"))
	flushAll(t, la, lb)

	ra.AgentChanged(aID, Member{Name: "api-v2", Ref: "a1000500", Status: "busy", PrevName: "api-legacy"})
	ra.AgentChanged(aID, Member{Name: "api-v2", Ref: "a1000500", Status: "waiting", PrevName: "api-legacy"})
	if err := ra.Leave(aID, "shared-beta"); err != nil {
		t.Fatalf("Leave shared-beta: %v", err)
	}
	if err := ra.Join(aID, "shared-beta"); err != nil {
		t.Fatalf("rejoin shared-beta: %v", err)
	}
	flushAll(t, la, lb)

	disconnect(la, lb)
	flushAll(t, la, lb)
	connect(la, lb, []byte("salt-2"))
	flushAll(t, la, lb)

	unknown := digest([]byte("salt-2"), lb.self, "unshared-topic")
	bad := &topicpb.Roster{
		Digest: unknown[:],
		Members: []*topicpb.Member{{
			Name:         "frontend-controller",
			PreviousName: "api-legacy",
			Ref:          "b10005",
			Status:       topicpb.AgentStatus_AGENT_STATUS_BUSY,
		}},
	}
	injectRaw(lb, la.self, topicpb.KindRoster, leakMustMarshal(t, bad))
	flushAll(t, la, lb)

	// Without this check the test would pass vacuously when the exchange never
	// reached visibility in both directions.
	if len(rb.RemoteMembers(la.self)) == 0 || len(ra.RemoteMembers(lb.self)) == 0 {
		t.Fatalf("the scenario did not reach visibility: A sees %+v, B sees %+v",
			ra.RemoteMembers(lb.self), rb.RemoteMembers(la.self))
	}

	leakAssertAbsent(t, "A log", bufA.String(), names...)
	if log := bufB.String(); log == "" {
		t.Fatal("B logged nothing; the dropped frame did not exercise logging")
	} else {
		leakAssertAbsent(t, "B log", log, names...)
	}
}
