package topic

import (
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/topic/topicpb"
)

func newRetainRegistry(t *testing.T, fl *fakeLink) (*Registry, *syncBuffer) {
	t.Helper()
	buf := &syncBuffer{}
	r := New(fl, Options{
		Logger:       slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Self:         fl.self,
		RetainOnDown: true,
	})
	return r, buf
}

func retainRosterMsg(t *testing.T, d [32]byte, members ...Member) *topicpb.Roster {
	t.Helper()
	wire := make([]*topicpb.Member, 0, len(members))
	for _, m := range members {
		if m.ID == "" {
			m.ID = string(testAgentID(m.Ref))
		}
		wire = append(wire, memberToWire(m))
	}
	return &topicpb.Roster{Digest: d[:], Members: wire}
}

func retainRef(p link.Fingerprint, ref string) AgentRef {
	return AgentRef{Peer: p, Ref: ref}
}

// retainMemberListFrom returns n distinct valid member entries whose refs and
// names start at base, so one topic's entries never collide with another's.
func retainMemberListFrom(base, n int) []Member {
	out := make([]Member, n)
	for i := range out {
		ref := fmt.Sprintf("%06x", base+i)
		out[i] = Member{Name: fmt.Sprintf("m%d", base+i), Ref: ref, ID: string(testAgentID(ref))}
	}
	return out
}

func retainMustVisible(t *testing.T, r *Registry, local AgentID, ref AgentRef, wantTopic string) {
	t.Helper()
	shared, ok := r.Visible(local, ref)
	if !ok || !reflect.DeepEqual(shared, []string{wantTopic}) {
		t.Fatalf("Visible(%q, %+v) = (%v, %v), want ([%s], true)", local, ref, shared, ok, wantTopic)
	}
}

func retainMustNotVisible(t *testing.T, r *Registry, local AgentID, ref AgentRef) {
	t.Helper()
	if shared, ok := r.Visible(local, ref); ok || shared != nil {
		t.Fatalf("Visible(%q, %+v) = (%v, %v), want (nil, false)", local, ref, shared, ok)
	}
}

func retainMustRemoteMembers(t *testing.T, r *Registry, p link.Fingerprint, want ...Member) {
	t.Helper()
	for i := range want {
		if want[i].ID == "" {
			want[i].ID = string(testAgentID(want[i].Ref))
		}
	}
	got := r.RemoteMembers(p)
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("RemoteMembers(%x) = %+v, want %+v", p, got, want)
	}
}

// TestRetainKeepsRosterWhileDown checks that a dropped link keeps answering the
// three reads exactly as it did while connected.
func TestRetainKeepsRosterWhileDown(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt-1")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1,
		Member{Name: "frontend", Ref: "bbbbbb", Status: "busy"},
		Member{Name: "worker", Ref: "cccccc", Status: "idle"},
	))
	flushAll(t, fl)

	wantShared, ok := r.Visible("a", retainRef(p, "bbbbbb"))
	if !ok || !reflect.DeepEqual(wantShared, []string{"t1"}) {
		t.Fatalf("Visible before the link went down = (%v, %v), want ([t1], true)", wantShared, ok)
	}
	wantAgents := r.VisibleAgents("a")
	wantMembers := r.RemoteMembers(p)
	if len(wantAgents) != 2 || len(wantMembers) != 2 {
		t.Fatalf("setup did not reach visibility: agents %+v, members %+v", wantAgents, wantMembers)
	}

	fl.down(p)
	flushAll(t, fl)

	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")
	if got := r.VisibleAgents("a"); !reflect.DeepEqual(got, wantAgents) {
		t.Fatalf("VisibleAgents after down = %+v, want %+v", got, wantAgents)
	}
	if got := r.RemoteMembers(p); !reflect.DeepEqual(got, wantMembers) {
		t.Fatalf("RemoteMembers after down = %+v, want %+v", got, wantMembers)
	}
}

// TestRetainLocalLeaveAndJoinDuringOutage checks that local membership applies
// to the retained roster at once.
func TestRetainLocalLeaveAndJoinDuringOutage(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt-1")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "frontend", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")

	if err := r.Leave("a", "t1"); err != nil {
		t.Fatalf("Leave t1: %v", err)
	}
	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	if got := r.VisibleAgents("a"); got != nil {
		t.Fatalf("VisibleAgents after the local leave = %+v, want nil", got)
	}
	retainMustRemoteMembers(t, r, p)

	if err := r.Join("a", "t1"); err != nil {
		t.Fatalf("Join t1: %v", err)
	}
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")
	retainMustRemoteMembers(t, r, p, Member{Name: "frontend", Ref: "bbbbbb"})
}

// TestRetainReplacedByNewLinkExchange checks that a retained roster survives the
// new link until that topic's Roster arrives, and that reconciliation removes
// retained topics outside the new intersection.
func TestRetainReplacedByNewLinkExchange(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	d2 := digest(s1, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "old", Ref: "bbbbbb"}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "dddddd"}))
	flushAll(t, fl)
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")

	fl.down(p)
	flushAll(t, fl)
	fl.up(p, s2)
	flushAll(t, fl)

	// Before the peer's TopicDigests arrives on the new link the retained entries
	// are still the reads' source.
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")
	retainMustVisible(t, r, "a", retainRef(p, "dddddd"), "t2")

	d1b := digest(s2, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b}))
	flushAll(t, fl)

	// t2 is outside the new intersection: its retained entries are gone, while
	// t1 keeps its retained entries until its Roster arrives.
	retainMustNotVisible(t, r, "a", retainRef(p, "dddddd"))
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")

	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1b, Member{Name: "joined", Ref: "eeeeee"}))
	flushAll(t, fl)

	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	retainMustVisible(t, r, "a", retainRef(p, "eeeeee"), "t1")
	retainMustRemoteMembers(t, r, p, Member{Name: "joined", Ref: "eeeeee"})
}

// TestRetainDroppedRosterDeletes checks that a Roster dropped for too many
// members deletes that topic's retained entries.
func TestRetainDroppedRosterDeletes(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "kept", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	fl.up(p, s2)
	flushAll(t, fl)
	d1b := digest(s2, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b}))
	flushAll(t, fl)
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")

	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1b, testMemberList(maxInboundMembers+1)...))
	flushAll(t, fl)

	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers after the dropped Roster = %+v, want nil", got)
	}
	if logs := buf.String(); !strings.Contains(logs, `"reason":"too_many_members"`) {
		t.Fatalf("log has no reason=too_many_members: %s", logs)
	}
}

// The frame is rejected on its length before any entry is validated, so the
// entries only need to fill the list.
func testMemberList(n int) []Member {
	out := make([]Member, n)
	for i := range out {
		out[i] = Member{Name: "filler", Ref: "ffff00"}
	}
	return out
}

// TestRetainDownAgainBeforeDigestsKeeps checks that a link going down before the
// peer's TopicDigests arrived leaves the earlier retained roster as it was.
func TestRetainDownAgainBeforeDigestsKeeps(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "kept", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	fl.up(p, s2)
	flushAll(t, fl)
	fl.down(p)
	flushAll(t, fl)

	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")
	retainMustRemoteMembers(t, r, p, Member{Name: "kept", Ref: "bbbbbb"})
}

// TestRetainDownAfterPartialExchangeKeepsPerTopic checks that a link going down
// after a partial exchange keeps, per topic, the entries the reads were using.
func TestRetainDownAfterPartialExchangeKeepsPerTopic(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	d2 := digest(s1, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "old", Ref: "bbbbbb"}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "dddddd"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	fl.up(p, s2)
	flushAll(t, fl)
	d1b := digest(s2, p, "t1")
	d2b := digest(s2, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b, d2b}))
	// t1 receives a new Roster; t2 does not.
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1b, Member{Name: "new", Ref: "eeeeee"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)

	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	retainMustVisible(t, r, "a", retainRef(p, "eeeeee"), "t1")
	retainMustVisible(t, r, "a", retainRef(p, "dddddd"), "t2")
	retainMustRemoteMembers(t, r, p,
		Member{Name: "two", Ref: "dddddd"},
		Member{Name: "new", Ref: "eeeeee"},
	)
}

// TestRetainSecondOnUpWithoutDown checks that a second establishment
// notification without a teardown retains the first link's entries.
func TestRetainSecondOnUpWithoutDown(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "kept", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.up(p, s2)
	flushAll(t, fl)

	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")
	retainMustRemoteMembers(t, r, p, Member{Name: "kept", Ref: "bbbbbb"})
}

// TestDiscardRetained checks that DiscardRetained deletes only the retained part
// and does nothing for a peer without one.
func TestDiscardRetained(t *testing.T) {
	p := fakeLinkFingerprint(2)
	other := fakeLinkFingerprint(9)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

	r.DiscardRetained(other)
	if got := r.RemoteMembers(other); got != nil {
		t.Fatalf("RemoteMembers of a peer with no retained roster = %+v, want nil", got)
	}

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	d2 := digest(s1, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "aaaaaa"}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)

	// On the new link t1's own Roster is in place while t2 still reads from the
	// retained roster; DiscardRetained leaves the link's entries intact.
	fl.up(p, s2)
	flushAll(t, fl)
	d1b := digest(s2, p, "t1")
	d2b := digest(s2, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b, d2b}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1b, Member{Name: "one", Ref: "cccccc"}))
	flushAll(t, fl)

	retainMustVisible(t, r, "a", retainRef(p, "cccccc"), "t1")
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t2")

	// While the link is up, t1 reads from it and t2 still reads from the
	// retained roster; VisibleAgents includes both.
	wantAgents := []VisibleAgent{
		{Agent: AgentRef{Peer: p, Ref: "bbbbbb"}, Member: Member{Name: "two", Ref: "bbbbbb", ID: string(testAgentID("bbbbbb"))}, Shared: []string{"t2"}},
		{Agent: AgentRef{Peer: p, Ref: "cccccc"}, Member: Member{Name: "one", Ref: "cccccc", ID: string(testAgentID("cccccc"))}, Shared: []string{"t1"}},
	}
	if got := r.VisibleAgents("a"); !reflect.DeepEqual(got, wantAgents) {
		t.Fatalf("VisibleAgents with the link up = %+v, want %+v", got, wantAgents)
	}

	r.DiscardRetained(p)

	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	retainMustVisible(t, r, "a", retainRef(p, "cccccc"), "t1")
}

// TestRetentionOffLeavesNothing checks that the default options keep the
// behaviour of main: a link going down leaves nothing visible.
func TestRetentionOffLeavesNothing(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt-1")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "kept", Ref: "bbbbbb"}))
	flushAll(t, fl)
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")

	fl.down(p)
	flushAll(t, fl)

	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers after down with retention off = %+v, want nil", got)
	}
	r.DiscardRetained(p)
	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
}

// TestRetainOnlineLocalLeaveReconciles checks that a local leave while the link
// is up reconciles the retained roster away, so rejoining the topic does not
// bring back the peer's entries from before the leave.
func TestRetainOnlineLocalLeaveReconciles(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "frontend", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	fl.up(p, s2)
	flushAll(t, fl)
	d1b := digest(s2, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b}))
	flushAll(t, fl)
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")

	if err := r.Leave("a", "t1"); err != nil {
		t.Fatalf("Leave t1: %v", err)
	}
	if err := r.Join("a", "t1"); err != nil {
		t.Fatalf("Join t1: %v", err)
	}
	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers after the leave and rejoin = %+v, want nil", got)
	}
}

// TestRetainOnlineLeaveAllReconciles checks that LeaveAll while the link is up
// reconciles the retained roster away, so the agent rejoining does not see the
// peer's entries from before the leave.
func TestRetainOnlineLeaveAllReconciles(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "frontend", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	fl.up(p, s2)
	flushAll(t, fl)
	d1b := digest(s2, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b}))
	flushAll(t, fl)
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")

	r.LeaveAll("a")
	r.AgentChanged("a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"})
	if err := r.Join("a", "t1"); err != nil {
		t.Fatalf("Join t1: %v", err)
	}
	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers after LeaveAll and rejoin = %+v, want nil", got)
	}
}

// TestDiscardRetainedWithoutLink checks that DiscardRetained clears the retained
// roster of a peer whose link is already gone, which is when the Broker calls
// it.
func TestDiscardRetainedWithoutLink(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt-1")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "frontend", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t1")

	r.DiscardRetained(p)

	retainMustNotVisible(t, r, "a", retainRef(p, "bbbbbb"))
	if got := r.VisibleAgents("a"); got != nil {
		t.Fatalf("VisibleAgents after DiscardRetained without a link = %+v, want nil", got)
	}
	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers after DiscardRetained without a link = %+v, want nil", got)
	}
}

// assertRetainCap checks that the peer's retained entries and its current link
// entries together stay within maxPeerMembers.
func assertRetainCap(t *testing.T, r *Registry, p link.Fingerprint) {
	t.Helper()
	r.mu.RLock()
	defer r.mu.RUnlock()
	total := 0
	for _, entries := range r.retained[p] {
		total += len(entries)
	}
	if ps := r.peers[p]; ps != nil {
		for _, entries := range ps.rosters {
			total += len(entries)
		}
	}
	if total > maxPeerMembers {
		t.Fatalf("retained plus current entries = %d, want at most %d", total, maxPeerMembers)
	}
}

// assertRetainedTopics checks that the peer's retained roster holds exactly the
// topics in want, in ascending order.
func assertRetainedTopics(t *testing.T, r *Registry, p link.Fingerprint, want []string) {
	t.Helper()
	r.mu.RLock()
	got := make([]string, 0, len(r.retained[p]))
	for name := range r.retained[p] {
		got = append(got, name)
	}
	r.mu.RUnlock()
	sort.Strings(got)
	if !slices.Equal(got, want) {
		t.Fatalf("retained topics = %v, want %v", got, want)
	}
}

// TestRetainCapBoundsRetainedAndLink checks that a peer's retained entries and
// the entries of its current link together never exceed maxPeerMembers: as the
// new link's Rosters are accepted, retained topics are discarded whole, while a
// current link's entries are never refused for them.
func TestRetainCapBoundsRetainedAndLink(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	topics := []string{"t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8"}
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, topics...)

	fl.up(p, s1)
	flushAll(t, fl)
	digests1 := make([][32]byte, 4)
	for i := 0; i < 4; i++ {
		digests1[i] = digest(s1, p, topics[i])
	}
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg(digests1))
	for i := 0; i < 4; i++ {
		fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests1[i], retainMemberListFrom(i*maxInboundMembers, maxInboundMembers)...))
	}
	flushAll(t, fl)
	assertRetainCap(t, r, p)

	fl.down(p)
	flushAll(t, fl)
	assertRetainCap(t, r, p)

	fl.up(p, s2)
	flushAll(t, fl)
	digests2 := make([][32]byte, len(topics))
	for i := range topics {
		digests2[i] = digest(s2, p, topics[i])
	}
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg(digests2))
	flushAll(t, fl)
	assertRetainCap(t, r, p)

	// t5's Roster discards the retained t1, then each later Roster discards one
	// more in topic-name order, and t8's Roster discards the last one.
	wantRetained := [][]string{{"t2", "t3", "t4"}, {"t3", "t4"}, {"t4"}, nil}
	for i := 4; i < len(topics); i++ {
		fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests2[i], retainMemberListFrom(i*maxInboundMembers, maxInboundMembers)...))
		flushAll(t, fl)
		assertRetainCap(t, r, p)

		r.mu.RLock()
		_, accepted := r.peers[p].rosters[digests2[i]]
		r.mu.RUnlock()
		if !accepted {
			t.Fatalf("the Roster for %s was not accepted", topics[i])
		}
		assertRetainedTopics(t, r, p, wantRetained[i-4])
	}
}

// TestRetainCapBoundsDeltaBeforeRoster checks that a RosterDelta arriving
// before its Roster still keeps the peer's retained entries and the current
// link's entries together within maxPeerMembers.
func TestRetainCapBoundsDeltaBeforeRoster(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	topics := []string{"t1", "t2", "t3", "t4", "t5"}
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, topics...)

	fl.up(p, s1)
	flushAll(t, fl)
	digests1 := make([][32]byte, 4)
	for i := 0; i < 4; i++ {
		digests1[i] = digest(s1, p, topics[i])
	}
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg(digests1))
	for i := 0; i < 4; i++ {
		fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests1[i], retainMemberListFrom(i*maxInboundMembers, maxInboundMembers)...))
	}
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	retainMustVisible(t, r, "a", retainRef(p, "000000"), "t1")

	fl.up(p, s2)
	flushAll(t, fl)
	digests2 := make([][32]byte, len(topics))
	for i := range topics {
		digests2[i] = digest(s2, p, topics[i])
	}
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg(digests2))
	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(digests2[4], retainMemberListFrom(4*maxInboundMembers, maxInboundMembers), nil, nil))
	flushAll(t, fl)

	assertRetainCap(t, r, p)
	r.mu.RLock()
	added := len(r.peers[p].rosters[digests2[4]])
	r.mu.RUnlock()
	if added != maxInboundMembers {
		t.Fatalf("the RosterDelta's entries under t5 = %d, want %d", added, maxInboundMembers)
	}
}

// TestRetainSameAgentPrefersLinkEntry checks that when the same agent appears in
// a retained topic and in a topic read from the current link, VisibleAgents and
// RemoteMembers take the current link's entry whichever topic name sorts first.
func TestRetainSameAgentPrefersLinkEntry(t *testing.T) {
	cases := []struct {
		name     string
		retained string
		onLink   string
	}{
		{"retained-first", "t1", "t2"},
		{"link-first", "t2", "t1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			s1 := []byte("salt-1")
			s2 := []byte("salt-2")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r, _ := newRetainRegistry(t, fl)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, s1)
			flushAll(t, fl)
			dRetained := digest(s1, p, tc.retained)
			dOnLink := digest(s1, p, tc.onLink)
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{dRetained, dOnLink}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, dRetained, Member{Name: "before", Ref: "bbbbbb", Status: "idle"}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, dOnLink, Member{Name: "before", Ref: "bbbbbb", Status: "idle"}))
			flushAll(t, fl)

			fl.down(p)
			flushAll(t, fl)
			fl.up(p, s2)
			flushAll(t, fl)
			dRetained2 := digest(s2, p, tc.retained)
			dOnLink2 := digest(s2, p, tc.onLink)
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{dRetained2, dOnLink2}))
			// Only the on-link topic receives a Roster on the new link; the other
			// keeps reading the retained entry for the same agent, which is now
			// stale.
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, dOnLink2, Member{Name: "after", Ref: "bbbbbb", Status: "busy"}))
			flushAll(t, fl)

			wantAgent := VisibleAgent{
				Agent:  AgentRef{Peer: p, Ref: "bbbbbb"},
				Member: Member{Name: "after", Ref: "bbbbbb", Status: "busy", ID: string(testAgentID("bbbbbb"))},
				Shared: []string{"t1", "t2"},
			}
			agents := r.VisibleAgents("a")
			if len(agents) != 1 || !reflect.DeepEqual(agents[0], wantAgent) {
				t.Fatalf("VisibleAgents = %+v, want [%+v]", agents, wantAgent)
			}
			retainMustRemoteMembers(t, r, p, Member{Name: "after", Ref: "bbbbbb", Status: "busy"})
		})
	}
}

// TestRetainDeltaBeforeRosterUsesLinkEntries checks that a RosterDelta arriving
// before its Roster, with the peer's other entries retained, is read from the
// current link's roster.
func TestRetainDeltaBeforeRosterUsesLinkEntries(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newRetainRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

	fl.up(p, s1)
	flushAll(t, fl)
	d2 := digest(s1, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d2}))
	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "kept", Ref: "bbbbbb"}))
	flushAll(t, fl)

	fl.down(p)
	flushAll(t, fl)
	fl.up(p, s2)
	flushAll(t, fl)
	d1b := digest(s2, p, "t1")
	d2b := digest(s2, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b, d2b}))
	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1b, []Member{{Name: "early", Ref: "cccccc", ID: string(testAgentID("cccccc"))}}, nil, nil))
	flushAll(t, fl)

	retainMustVisible(t, r, "a", retainRef(p, "cccccc"), "t1")
	retainMustVisible(t, r, "a", retainRef(p, "bbbbbb"), "t2")

	fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1b, Member{Name: "final", Ref: "dddddd"}))
	flushAll(t, fl)

	retainMustNotVisible(t, r, "a", retainRef(p, "cccccc"))
	retainMustVisible(t, r, "a", retainRef(p, "dddddd"), "t1")
}
