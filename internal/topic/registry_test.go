package topic

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/topic/topicpb"
	"google.golang.org/protobuf/proto"
)

var _ Transport = (*fakeLink)(nil)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newLinkRegistry(t *testing.T, fl *fakeLink) (*Registry, *syncBuffer) {
	t.Helper()
	buf := &syncBuffer{}
	r := New(fl, Options{Logger: slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})), Self: fl.self})
	return r, buf
}

func seedLocal(t *testing.T, r *Registry, id AgentID, m Member, topics ...string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.local.setInfo(id, m)
	for _, name := range topics {
		if _, _, err := r.local.join(id, name); err != nil {
			t.Fatalf("join %q for %q: %v", name, id, err)
		}
	}
}

func injectRaw(fl *fakeLink, peer link.Fingerprint, kind uint32, payload []byte) {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	var gen uint64
	if st := fl.peers[peer]; st != nil {
		gen = st.gen
	}
	fl.queue = append(fl.queue, fakeEvent{
		kind:  fakeEventFrame,
		peer:  peer,
		gen:   gen,
		frame: link.Frame{Kind: link.FrameKind(kind), Payload: payload},
	})
	fl.cond.Broadcast()
}

func wireDigestsOf(t *testing.T, f fakeFrame) [][32]byte {
	t.Helper()
	m := decodeDigests(t, f)
	out := make([][32]byte, 0, len(m.Digests))
	for _, b := range m.Digests {
		if len(b) != 32 {
			t.Fatalf("digest of %d bytes in TopicDigests", len(b))
		}
		var d [32]byte
		copy(d[:], b)
		out = append(out, d)
	}
	return out
}

func sortDigests(ds [][32]byte) {
	slices.SortFunc(ds, func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) })
}

func wantKinds(t *testing.T, frames []fakeFrame, kinds ...uint32) {
	t.Helper()
	if len(frames) != len(kinds) {
		t.Fatalf("got %d frames, want %d", len(frames), len(kinds))
	}
	for i, want := range kinds {
		if frames[i].Kind != want {
			t.Fatalf("frame %d has kind %d, want %d", i, frames[i].Kind, want)
		}
	}
}

// TestOnUpSendsDigests checks that a new link gets exactly one TopicDigests
// frame with the local set under the link's salt, empty set included.
func TestOnUpSendsDigests(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")

	t.Run("with topics", func(t *testing.T) {
		fl := newFakeLink(t, fakeLinkFingerprint(1))
		r, _ := newLinkRegistry(t, fl)
		seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t2", "t1")

		fl.up(p, salt)
		flushAll(t, fl)

		frames := fl.sentFrames(p)
		wantKinds(t, frames, topicpb.KindTopicDigests)
		want := [][32]byte{digest(salt, fl.self, "t1"), digest(salt, fl.self, "t2")}
		sortDigests(want)
		if got := wireDigestsOf(t, frames[0]); !slices.Equal(got, want) {
			t.Fatalf("digests = %x, want %x", got, want)
		}
	})

	t.Run("without topics", func(t *testing.T) {
		fl := newFakeLink(t, fakeLinkFingerprint(1))
		_, _ = newLinkRegistry(t, fl)

		fl.up(p, salt)
		flushAll(t, fl)

		frames := fl.sentFrames(p)
		wantKinds(t, frames, topicpb.KindTopicDigests)
		if got := wireDigestsOf(t, frames[0]); len(got) != 0 {
			t.Fatalf("digests = %x, want none", got)
		}
	})
}

// TestDigestsTriggerRosterForSharedOnly checks that the peer's digests start a
// Roster for each topic that entered the intersection, only for those, and once.
func TestDigestsTriggerRosterForSharedOnly(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1", "t2")

	fl.up(p, salt)
	flushAll(t, fl)
	fl.clearSent(p)

	d1 := digest(salt, p, "t1")
	sent := digest(salt, fl.self, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, digest(salt, p, "unrelated")}))
	flushAll(t, fl)

	frames := fl.sentFrames(p)
	wantKinds(t, frames, topicpb.KindRoster)
	roster := decodeRoster(t, frames[0])
	if !bytes.Equal(roster.Digest, sent[:]) {
		t.Fatalf("roster digest = %x, want %x", roster.Digest, sent)
	}
	if len(roster.Members) != 1 || roster.Members[0].Name != "api" {
		t.Fatalf("roster members = %v, want only api", roster.Members)
	}

	fl.clearSent(p)
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, digest(salt, p, "unrelated")}))
	flushAll(t, fl)
	if frames := fl.sentFrames(p); len(frames) != 0 {
		t.Fatalf("same digest set produced %d frames, want none", len(frames))
	}
}

// TestRosterOutsideRemoteDigestsIgnored checks that a Roster for a digest the
// peer never announced is ignored at debug level without leaking a name.
func TestRosterOutsideRemoteDigestsIgnored(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)

	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "leaky-name", Ref: "aaaaaa"}},
	})
	flushAll(t, fl)

	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers = %v, want nil", got)
	}
	logs := buf.String()
	if !strings.Contains(logs, "topic.frame_ignored") {
		t.Fatalf("log has no topic.frame_ignored: %s", logs)
	}
	if strings.Contains(logs, "topic.frame_dropped") {
		t.Fatalf("log has a topic.frame_dropped for a legal arrival order: %s", logs)
	}
	if strings.Contains(logs, "leaky-name") {
		t.Fatalf("log leaks a member name: %s", logs)
	}
}

// TestRosterThenVisible checks that a roster entry under a shared digest makes a
// remote agent visible and that disconnecting clears it.
func TestRosterThenVisible(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)

	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "frontend", Ref: "bbbbbb", Id: wireID("bbbbbb"), Status: topicpb.AgentStatus_AGENT_STATUS_BUSY}},
	})
	flushAll(t, fl)

	shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"})
	if !ok || !slices.Equal(shared, []string{"t1"}) {
		t.Fatalf("Visible = (%v, %v), want ([t1], true)", shared, ok)
	}

	fl.down(p)
	flushAll(t, fl)

	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); ok || shared != nil {
		t.Fatalf("Visible after down = (%v, %v), want (nil, false)", shared, ok)
	}
	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers after down = %v, want nil", got)
	}
}

// TestReconnectStartsOver checks that a re-established link uses a new salt and
// discards frames built from the old one.
func TestReconnectStartsOver(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "frontend", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)
	if _, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); !ok {
		t.Fatal("remote agent not visible before the reconnect")
	}

	fl.down(p)
	flushAll(t, fl)
	fl.clearSent(p)

	fl.up(p, s2)
	flushAll(t, fl)

	d2 := digest(s2, p, "t1")
	sent2 := digest(s2, fl.self, "t1")
	if d1 == d2 {
		t.Fatal("the two salts produced the same digest")
	}
	frames := fl.sentFrames(p)
	wantKinds(t, frames, topicpb.KindTopicDigests)
	if got := wireDigestsOf(t, frames[0]); !slices.Equal(got, [][32]byte{sent2}) {
		t.Fatalf("digests after reconnect = %x, want [%x]", got, sent2)
	}

	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d2}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "frontend", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)

	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("old-salt roster was applied: %v", got)
	}
}

// TestFramesWithoutLinkIgnored checks that inbound frames without link state are
// dropped without side effects.
func TestFramesWithoutLinkIgnored(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "frontend", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1, []Member{{Name: "frontend", Ref: "bbbbbb"}}, nil, nil))
	flushAll(t, fl)

	if frames := fl.sentFrames(p); len(frames) != 0 {
		t.Fatalf("frames sent without a link: %d, want 0", len(frames))
	}
	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers = %v, want nil", got)
	}
	if got := r.TopicsOf("a"); !slices.Equal(got, []string{"t1"}) {
		t.Fatalf("TopicsOf = %v, want [t1]", got)
	}
}

// TestMalformedFramesDropped checks that undecodable frames and a TopicDigests
// with a bad digest length are dropped while the previous state survives.
func TestMalformedFramesDropped(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "frontend", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)
	if _, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); !ok {
		t.Fatal("remote agent not visible before the malformed frames")
	}

	injectRaw(fl, p, topicpb.KindRoster, []byte{0xff, 0xff, 0xff, 0xff, 0xff})
	fl.inject(p, topicpb.KindTopicDigests, &topicpb.TopicDigests{Digests: [][]byte{make([]byte, 31)}})
	flushAll(t, fl)

	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); !ok || !slices.Equal(shared, []string{"t1"}) {
		t.Fatalf("Visible = (%v, %v), want ([t1], true)", shared, ok)
	}
	logs := buf.String()
	if !strings.Contains(logs, `"reason":"decode"`) {
		t.Fatalf("log has no reason=decode: %s", logs)
	}
	if !strings.Contains(logs, `"reason":"digest_length"`) {
		t.Fatalf("log has no reason=digest_length: %s", logs)
	}
}

// TestQueriesReturnCopies checks that mutating a query result never changes the
// registry.
func TestQueriesReturnCopies(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")
	seedLocal(t, r, "b", Member{Name: "worker", Ref: "cccccc"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "frontend", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)

	topics := r.TopicsOf("a")
	topics[0] = "mutated"
	if got := r.TopicsOf("a"); !slices.Equal(got, []string{"t1"}) {
		t.Fatalf("TopicsOf after mutation = %v, want [t1]", got)
	}

	agents := r.VisibleAgents("a")
	agents[0].Member.Name = "mutated"
	agents[0].Shared[0] = "mutated"
	again := r.VisibleAgents("a")
	if again[0].Member.Name != "worker" || !slices.Equal(again[0].Shared, []string{"t1"}) {
		t.Fatalf("VisibleAgents after mutation = %+v, want worker in [t1]", again[0])
	}

	remote := r.RemoteMembers(p)
	remote[0].Name = "mutated"
	if got := r.RemoteMembers(p); len(got) != 1 || got[0].Name != "frontend" {
		t.Fatalf("RemoteMembers after mutation = %v, want frontend", got)
	}
}

// TestQueriesCarryID checks that RemoteMembers (current and retained roster) and
// VisibleAgents (local and remote agents) return the member's full ID.
func TestQueriesCarryID(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r := newReadyRegistry(t, fl, true)

	seeker := testAgentID("111111")
	localID := testAgentID("aaaaaa")
	r.AgentChanged(seeker, Member{Name: "seeker", Ref: "111111", Status: "idle"})
	r.AgentChanged(localID, Member{Name: "local", Ref: "aaaaaa", Status: "idle"})
	for _, id := range []AgentID{seeker, localID} {
		if err := r.Join(id, "t1"); err != nil {
			t.Fatalf("Join t1 for %q: %v", id, err)
		}
	}

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	remoteID := string(testAgentID("bbbbbb"))
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: []*topicpb.Member{
		{Name: "remote", Ref: "bbbbbb", Id: remoteID},
	}})
	flushAll(t, fl)

	checkVisibleIDs := func(what string) {
		t.Helper()
		var gotLocal, gotRemote bool
		for _, va := range r.VisibleAgents(seeker) {
			switch {
			case va.Agent.Peer.IsZero():
				if va.Agent.ID == localID {
					gotLocal = true
					if va.Member.ID != string(localID) {
						t.Fatalf("%s: local VisibleAgent ID = %q, want %q", what, va.Member.ID, localID)
					}
				}
			default:
				if va.Member.Ref == "bbbbbb" {
					gotRemote = true
					if va.Member.ID != remoteID {
						t.Fatalf("%s: remote VisibleAgent ID = %q, want %q", what, va.Member.ID, remoteID)
					}
				}
			}
		}
		if !gotLocal || !gotRemote {
			t.Fatalf("%s: VisibleAgents did not include both a local (got %v) and a remote (got %v) agent", what, gotLocal, gotRemote)
		}
	}

	checkVisibleIDs("current roster")
	checkRemote := func(what string) {
		t.Helper()
		got := r.RemoteMembers(p)
		if len(got) != 1 || got[0].Ref != "bbbbbb" || got[0].ID != remoteID {
			t.Fatalf("%s: RemoteMembers = %+v, want the remote agent with ID %q", what, got, remoteID)
		}
	}
	checkRemote("current roster")

	fl.down(p)
	flushAll(t, fl)
	checkRemote("retained roster")
	checkVisibleIDs("retained roster")
}

func testDigestList(n int) [][32]byte {
	out := make([][32]byte, n)
	for i := range out {
		binary.BigEndian.PutUint32(out[i][28:], uint32(i+1))
	}
	return out
}

func testMemberWire(n int) []*topicpb.Member {
	out := make([]*topicpb.Member, n)
	for i := range out {
		ref := fmt.Sprintf("%06x", i)
		out[i] = &topicpb.Member{Name: fmt.Sprintf("member%d", i), Ref: ref, Id: wireID(ref)}
	}
	return out
}

func memberNames(ms []Member) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = m.Name
	}
	return out
}

// TestReenteringIntersectionDropsOldRoster checks that a topic leaving and
// re-entering the intersection drops the old roster.
func TestReenteringIntersectionDropsOldRoster(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "gone", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)
	if _, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); !ok {
		t.Fatal("remote agent not visible before the local agent left the topic")
	}

	if err := r.Leave("a", "t1"); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	flushAll(t, fl)

	// The peer announces the digest but sends no Delta while the topic is outside
	// its intersection, so rejoining must wait for a new Roster.
	if err := r.Join("a", "t1"); err != nil {
		t.Fatalf("Join: %v", err)
	}
	flushAll(t, fl)

	for _, m := range r.RemoteMembers(p) {
		if m.Ref == "bbbbbb" {
			t.Fatalf("stale roster entry came back after re-entering the intersection: %+v", m)
		}
	}
	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); ok || shared != nil {
		t.Fatalf("Visible = (%v, %v), want (nil, false)", shared, ok)
	}
}

// TestDeltaForUnknownDigestIgnored checks that a RosterDelta for a digest the
// peer never announced is ignored at debug level, and that the member stays
// invisible even after the digest enters the intersection later.
func TestDeltaForUnknownDigestIgnored(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1", "t2")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	d2 := digest(salt, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	flushAll(t, fl)

	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d2, []Member{{Name: "early", Ref: "bbbbbb"}}, nil, nil))
	flushAll(t, fl)

	if got := r.RemoteMembers(p); len(got) != 0 {
		t.Fatalf("RemoteMembers = %+v, want none", got)
	}
	logs := buf.String()
	if !strings.Contains(logs, "topic.frame_ignored") {
		t.Fatalf("log has no topic.frame_ignored: %s", logs)
	}
	if strings.Contains(logs, "topic.frame_dropped") {
		t.Fatalf("log has a topic.frame_dropped for a legal arrival order: %s", logs)
	}

	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
	flushAll(t, fl)

	if got := r.RemoteMembers(p); len(got) != 0 {
		t.Fatalf("RemoteMembers after d2 became shared = %+v, want none", got)
	}
	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); ok || shared != nil {
		t.Fatalf("Visible = (%v, %v), want (nil, false)", shared, ok)
	}
}

// TestDeltaBadDigestLengthDropped checks that a RosterDelta whose digest is not
// 32 bytes is discarded with reason=unknown_digest.
func TestDeltaBadDigestLengthDropped(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	flushAll(t, fl)

	fl.inject(p, topicpb.KindRosterDelta, &topicpb.RosterDelta{
		Digest: make([]byte, 31),
		Added:  []*topicpb.Member{{Name: "short-digest", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)

	if got := r.RemoteMembers(p); len(got) != 0 {
		t.Fatalf("RemoteMembers = %+v, want none", got)
	}
	if logs := buf.String(); !strings.Contains(logs, `"reason":"unknown_digest"`) {
		t.Fatalf("log has no reason=unknown_digest: %s", logs)
	}
}

// TestDownDiscardsLinkState checks that a disconnect drops the whole link state:
// frames injected before a reconnect are ignored, the remote agents stay
// invisible, and a local change does not try to send on the dead link.
func TestDownDiscardsLinkState(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "gone", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)
	if _, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); !ok {
		t.Fatal("remote agent not visible before the disconnect")
	}

	fl.down(p)
	flushAll(t, fl)

	var sends atomic.Int32
	fl.setSendHook(func(peer link.Fingerprint, _ link.Frame) {
		if peer == p {
			sends.Add(1)
		}
	})

	// No onUp in between, so these frames belong to the old connection.
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "late", Ref: "cccccc", Id: wireID("cccccc")}},
	})
	flushAll(t, fl)

	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers = %+v, want nil", got)
	}
	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); ok || shared != nil {
		t.Fatalf("Visible = (%v, %v), want (nil, false)", shared, ok)
	}
	if got := sends.Load(); got != 0 {
		t.Fatalf("inbound frames after the disconnect produced %d sends, want 0", got)
	}

	if err := r.Join("a", "t2"); err != nil {
		t.Fatalf("Join t2: %v", err)
	}
	flushAll(t, fl)
	if got := sends.Load(); got != 0 {
		t.Fatalf("Join after the disconnect sent %d frames to the dead link, want 0", got)
	}
}

// TestSecondOnUpStartsWithNewSalt checks that a second onUp without an onDown
// replaces the link state: the new TopicDigests uses the new salt and the old
// roster is gone.
func TestSecondOnUpStartsWithNewSalt(t *testing.T) {
	p := fakeLinkFingerprint(2)
	s1 := []byte("salt-1")
	s2 := []byte("salt-2")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, s1)
	flushAll(t, fl)
	d1 := digest(s1, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "gone", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)
	if _, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); !ok {
		t.Fatal("remote agent not visible before the second onUp")
	}

	fl.clearSent(p)
	fl.up(p, s2)
	flushAll(t, fl)

	d2 := digest(s2, p, "t1")
	sent2 := digest(s2, fl.self, "t1")
	if d1 == d2 {
		t.Fatal("the two salts produced the same digest")
	}
	frames := fl.sentFrames(p)
	wantKinds(t, frames, topicpb.KindTopicDigests)
	if got := wireDigestsOf(t, frames[0]); !slices.Equal(got, [][32]byte{sent2}) {
		t.Fatalf("digests after the second onUp = %x, want [%x]", got, sent2)
	}
	if got := r.RemoteMembers(p); got != nil {
		t.Fatalf("RemoteMembers = %+v, want nil", got)
	}
	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); ok || shared != nil {
		t.Fatalf("Visible = (%v, %v), want (nil, false)", shared, ok)
	}
}

// TestInboundMemberEntriesValidated checks that entries with a bad Ref or a bad
// name are dropped with a log line that does not repeat the member name, while
// valid entries in the same frame are kept.
func TestInboundMemberEntriesValidated(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	flushAll(t, fl)

	badNames := []string{
		"uppercase-ref", "short-ref", "long-ref", "nonhex-ref", "empty-ref", "empty-name",
		"with space", "with@at", "with*star", "with\nnewline",
	}
	members := []*topicpb.Member{
		{Name: "valid", Ref: "abcdef", Id: wireID("abcdef")},
		{Name: "名字", Ref: "0123456789ab", Id: wireID("0123456789ab")},
		{Name: "uppercase-ref", Ref: "ABCDEF"},
		{Name: "short-ref", Ref: "abcde"},
		{Name: "long-ref", Ref: "abcdefabcdef0"},
		{Name: "nonhex-ref", Ref: "zzzzzz"},
		{Name: "empty-ref"},
		{Ref: "aaaaaa", Id: wireID("aaaaaa")},
		{Name: "with space", Ref: "bbbbbb", Id: wireID("bbbbbb")},
		{Name: "with@at", Ref: "cccccc", Id: wireID("cccccc")},
		{Name: "with*star", Ref: "dddddd", Id: wireID("dddddd")},
		{Name: "with\nnewline", Ref: "eeeeee", Id: wireID("eeeeee")},
	}
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: members})
	flushAll(t, fl)

	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1, []Member{{Name: "delta bad", Ref: "aaabbb"}}, nil, nil))
	flushAll(t, fl)

	got := memberNames(r.RemoteMembers(p))
	slices.Sort(got)
	want := []string{"valid", "名字"}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("RemoteMembers names = %v, want %v", got, want)
	}

	logs := buf.String()
	if !strings.Contains(logs, `"reason":"invalid_member"`) {
		t.Fatalf("log has no reason=invalid_member: %s", logs)
	}
	for _, name := range append(badNames, "delta bad") {
		if strings.Contains(logs, name) {
			t.Errorf("log leaks the rejected member name %q: %s", name, logs)
		}
	}
}

// TestMemberDropLogsOncePerFrame checks that all invalid entries of one frame
// produce a single topic.member_dropped line carrying the number dropped, that
// an entry without an ID is kept, and that the line names no member field.
func TestMemberDropLogsOncePerFrame(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	flushAll(t, fl)

	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: []*topicpb.Member{
		{Name: "kept", Ref: "bbbbbb", Id: wireID("bbbbbb")},
		{Name: "kept-missing", Ref: "abcdef"},
		{Name: "bad one", Ref: "cccccc", Id: "cccccc"},
		{Name: "bad two", Ref: "dddddd", Id: "dddddd" + strings.Repeat("A", 58)},
	}})
	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1,
		[]Member{
			{Name: "bad three", Ref: "eeeeee", ID: "eeeeee" + strings.Repeat("g", 58)},
			{Name: "bad four", Ref: "111111", ID: string(testAgentID("222222"))},
		},
		nil,
		nil,
	))
	flushAll(t, fl)

	if got := strings.Count(buf.String(), "topic.member_dropped"); got != 2 {
		t.Fatalf("got %d topic.member_dropped lines, want one per frame (2): %s", got, buf.String())
	}
	if got := strings.Count(buf.String(), `"count":2`); got != 2 {
		t.Fatalf("got %d drop-count attrs, want 2: %s", got, buf.String())
	}
	for _, name := range []string{"bad one", "bad two", "bad three", "bad four"} {
		if strings.Contains(buf.String(), name) {
			t.Errorf("log leaks the rejected member name %q: %s", name, buf.String())
		}
	}
	got := memberNames(r.RemoteMembers(p))
	slices.Sort(got)
	if !slices.Equal(got, []string{"kept", "kept-missing"}) {
		t.Fatalf("RemoteMembers names = %v, want [kept kept-missing]", got)
	}
}

// TestPrevNameValidated checks that a non-empty PreviousName must follow the
// same name rules as Name: an entry with a bad one is dropped whole, while an
// empty PreviousName is allowed.
func TestPrevNameValidated(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	flushAll(t, fl)

	badPrevNames := []string{"old name", "old@at", "old*star", "old\nname"}
	members := []*topicpb.Member{
		{Name: "good", Ref: "bbbbbb", Id: wireID("bbbbbb"), PreviousName: "old-good"},
		{Name: "empty-prev", Ref: "cccccc", Id: wireID("cccccc")},
		{Name: "bad-prev-space", Ref: "dddddd", Id: wireID("dddddd"), PreviousName: badPrevNames[0]},
		{Name: "bad-prev-at", Ref: "eeeeee", Id: wireID("eeeeee"), PreviousName: badPrevNames[1]},
		{Name: "bad-prev-star", Ref: "ffffff", Id: wireID("ffffff"), PreviousName: badPrevNames[2]},
		{Name: "bad-prev-control", Ref: "111111", Id: wireID("111111"), PreviousName: badPrevNames[3]},
	}
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: members})
	flushAll(t, fl)

	got := memberNames(r.RemoteMembers(p))
	slices.Sort(got)
	want := []string{"empty-prev", "good"}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("RemoteMembers names = %v, want %v", got, want)
	}

	logs := buf.String()
	if !strings.Contains(logs, `"reason":"invalid_member"`) {
		t.Fatalf("log has no reason=invalid_member: %s", logs)
	}
	for _, prev := range badPrevNames {
		if strings.Contains(logs, prev) {
			t.Errorf("log leaks the rejected previous name %q: %s", prev, logs)
		}
	}
}

// TestDeltaChangedEntryValidated checks that an invalid entry in the Changed
// list is dropped like one in Added: the member must not become visible, while
// a valid entry in the same frame is applied.
func TestDeltaChangedEntryValidated(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	flushAll(t, fl)

	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1, nil, nil, []Member{
		{Name: "renamed", Ref: "bbbbbb", ID: wireID("bbbbbb")},
		{Name: "bad-changed", Ref: "ABCDEF"},
	}))
	flushAll(t, fl)

	if got := memberNames(r.RemoteMembers(p)); !slices.Equal(got, []string{"renamed"}) {
		t.Fatalf("RemoteMembers names = %v, want [renamed]", got)
	}
	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "ABCDEF"}); ok || shared != nil {
		t.Fatalf("Visible for the invalid Changed entry = (%v, %v), want (nil, false)", shared, ok)
	}
	logs := buf.String()
	if !strings.Contains(logs, `"reason":"invalid_member"`) {
		t.Fatalf("log has no reason=invalid_member: %s", logs)
	}
	if strings.Contains(logs, "bad-changed") {
		t.Fatalf("log leaks the rejected member name: %s", logs)
	}
}

// TestDeltaOutsideIntersectionNotStored checks that a RosterDelta for a digest
// the peer announced but that is not in the intersection is not saved, and that
// it does not resurface when the topic later enters the intersection.
func TestDeltaOutsideIntersectionNotStored(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	d2 := digest(salt, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
	flushAll(t, fl)

	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d2, []Member{{Name: "outside", Ref: "bbbbbb"}}, nil, nil))
	flushAll(t, fl)

	r.mu.RLock()
	_, stored := r.peers[p].rosters[d2]
	r.mu.RUnlock()
	if stored {
		t.Fatal("a RosterDelta for a digest outside the intersection was stored")
	}
	if got := r.RemoteMembers(p); len(got) != 0 {
		t.Fatalf("RemoteMembers = %+v, want none", got)
	}

	if err := r.Join("a", "t2"); err != nil {
		t.Fatalf("Join t2: %v", err)
	}
	flushAll(t, fl)
	if got := r.RemoteMembers(p); len(got) != 0 {
		t.Fatalf("RemoteMembers after t2 became shared = %+v, want none", got)
	}
	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); ok || shared != nil {
		t.Fatalf("Visible = (%v, %v), want (nil, false)", shared, ok)
	}
}

// TestRosterOutsideIntersectionNotStored checks that a Roster for a digest the
// peer announced but that is not in the intersection is not saved, and that it
// does not resurface when the topic later enters the intersection.
func TestRosterOutsideIntersectionNotStored(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	d2 := digest(salt, p, "t2")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
	flushAll(t, fl)

	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d2[:],
		Members: []*topicpb.Member{{Name: "outside", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)

	r.mu.RLock()
	_, stored := r.peers[p].rosters[d2]
	r.mu.RUnlock()
	if stored {
		t.Fatal("a Roster for a digest outside the intersection was stored")
	}
	if got := r.RemoteMembers(p); len(got) != 0 {
		t.Fatalf("RemoteMembers = %+v, want none", got)
	}

	if err := r.Join("a", "t2"); err != nil {
		t.Fatalf("Join t2: %v", err)
	}
	flushAll(t, fl)
	if got := r.RemoteMembers(p); len(got) != 0 {
		t.Fatalf("RemoteMembers after t2 became shared = %+v, want none", got)
	}
	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); ok || shared != nil {
		t.Fatalf("Visible = (%v, %v), want (nil, false)", shared, ok)
	}
}

// TestInboundFrameLimits checks the 4096-item caps on a digest set and on a
// roster or delta list: an oversized frame is dropped whole and logged, while a
// frame exactly at the cap is accepted.
func TestInboundFrameLimits(t *testing.T) {
	const limit = 4096

	newLinked := func(t *testing.T) (*fakeLink, *Registry, *syncBuffer, link.Fingerprint, [32]byte) {
		t.Helper()
		p := fakeLinkFingerprint(2)
		salt := []byte("salt")
		fl := newFakeLink(t, fakeLinkFingerprint(1))
		r, buf := newLinkRegistry(t, fl)
		seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")
		fl.up(p, salt)
		flushAll(t, fl)
		d1 := digest(salt, p, "t1")
		fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
		fl.inject(p, topicpb.KindRoster, &topicpb.Roster{
			Digest:  d1[:],
			Members: []*topicpb.Member{{Name: "anchor", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
		})
		flushAll(t, fl)
		if got := memberNames(r.RemoteMembers(p)); !slices.Equal(got, []string{"anchor"}) {
			t.Fatalf("setup RemoteMembers = %v, want [anchor]", got)
		}
		return fl, r, buf, p, d1
	}

	t.Run("digest set over the limit", func(t *testing.T) {
		fl, r, buf, p, _ := newLinked(t)

		fl.inject(p, topicpb.KindTopicDigests, digestsMsg(testDigestList(limit+1)))
		flushAll(t, fl)

		if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "bbbbbb"}); !ok || !slices.Equal(shared, []string{"t1"}) {
			t.Fatalf("Visible = (%v, %v), want ([t1], true); the oversized frame must not replace the peer set", shared, ok)
		}
		if logs := buf.String(); !strings.Contains(logs, `"reason":"too_many_digests"`) {
			t.Fatalf("log has no reason=too_many_digests: %s", logs)
		}
	})

	t.Run("roster over the limit", func(t *testing.T) {
		fl, r, buf, p, d1 := newLinked(t)

		fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: testMemberWire(limit + 1)})
		flushAll(t, fl)

		if got := memberNames(r.RemoteMembers(p)); !slices.Equal(got, []string{"anchor"}) {
			t.Fatalf("RemoteMembers = %v, want [anchor]; the oversized Roster must be dropped whole", got)
		}
		if logs := buf.String(); !strings.Contains(logs, `"reason":"too_many_members"`) {
			t.Fatalf("log has no reason=too_many_members: %s", logs)
		}
	})

	t.Run("delta over the limit", func(t *testing.T) {
		fl, r, buf, p, d1 := newLinked(t)

		added := make([]Member, limit+1)
		for i := range added {
			added[i] = Member{Name: fmt.Sprintf("member%d", i), Ref: fmt.Sprintf("%06x", i)}
		}
		fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1, added, nil, nil))
		flushAll(t, fl)

		if got := memberNames(r.RemoteMembers(p)); !slices.Equal(got, []string{"anchor"}) {
			t.Fatalf("RemoteMembers = %v, want [anchor]; the oversized Delta must be dropped whole", got)
		}
		if logs := buf.String(); !strings.Contains(logs, `"reason":"too_many_members"`) {
			t.Fatalf("log has no reason=too_many_members: %s", logs)
		}
	})

	t.Run("delta changed over the limit", func(t *testing.T) {
		fl, r, buf, p, d1 := newLinked(t)

		changed := make([]Member, limit+1)
		for i := range changed {
			changed[i] = Member{Name: fmt.Sprintf("member%d", i), Ref: fmt.Sprintf("%06x", i)}
		}
		fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1, nil, nil, changed))
		flushAll(t, fl)

		if got := memberNames(r.RemoteMembers(p)); !slices.Equal(got, []string{"anchor"}) {
			t.Fatalf("RemoteMembers = %v, want [anchor]; the oversized Delta must be dropped whole", got)
		}
		if logs := buf.String(); !strings.Contains(logs, `"reason":"too_many_members"`) {
			t.Fatalf("log has no reason=too_many_members: %s", logs)
		}
	})

	t.Run("delta removed over the limit", func(t *testing.T) {
		fl, r, buf, p, d1 := newLinked(t)

		removed := make([]memberKey, limit+1)
		for i := range removed {
			removed[i] = memberKey{Name: fmt.Sprintf("member%d", i), Ref: fmt.Sprintf("%06x", i)}
		}
		fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1, nil, removed, nil))
		flushAll(t, fl)

		if got := memberNames(r.RemoteMembers(p)); !slices.Equal(got, []string{"anchor"}) {
			t.Fatalf("RemoteMembers = %v, want [anchor]; the oversized Delta must be dropped whole", got)
		}
		if logs := buf.String(); !strings.Contains(logs, `"reason":"too_many_members"`) {
			t.Fatalf("log has no reason=too_many_members: %s", logs)
		}
	})

	t.Run("roster at the limit", func(t *testing.T) {
		fl, r, _, p, d1 := newLinked(t)

		fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: testMemberWire(limit)})
		flushAll(t, fl)

		if got := len(r.RemoteMembers(p)); got != limit {
			t.Fatalf("RemoteMembers has %d entries, want %d", got, limit)
		}
	})

	t.Run("delta reaching the digest limit", func(t *testing.T) {
		fl, r, buf, p, d1 := newLinked(t)

		// The anchor entry from the setup counts toward the digest limit.
		changed := make([]Member, limit-1)
		for i := range changed {
			ref := fmt.Sprintf("%06x", i)
			changed[i] = Member{Name: fmt.Sprintf("member%d", i), Ref: ref, ID: wireID(ref)}
		}
		fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1, nil, nil, changed))
		flushAll(t, fl)

		if got := len(r.RemoteMembers(p)); got != limit {
			t.Fatalf("RemoteMembers has %d entries, want %d", got, limit)
		}
		if logs := buf.String(); strings.Contains(logs, `"reason":"too_many_members"`) || strings.Contains(logs, `"reason":"roster_full"`) {
			t.Fatalf("a Delta at the digest limit was rejected: %s", logs)
		}
	})

	t.Run("delta removed at the limit", func(t *testing.T) {
		fl, r, buf, p, d1 := newLinked(t)

		members := testMemberWire(limit)
		fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: members})
		flushAll(t, fl)
		removed := make([]memberKey, len(members))
		for i, m := range members {
			removed[i] = memberKey{Name: m.Name, Ref: m.Ref}
		}
		fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1, nil, removed, nil))
		flushAll(t, fl)

		if got := r.RemoteMembers(p); len(got) != 0 {
			t.Fatalf("RemoteMembers has %d entries, want none", len(got))
		}
		if logs := buf.String(); strings.Contains(logs, `"reason":"too_many_members"`) {
			t.Fatalf("a Delta at the limit was rejected: %s", logs)
		}
	})
}

// TestInboundMemberIDValidated checks that a Roster and a RosterDelta keep an
// entry whose full ID is missing (an entry from an earlier Broker) with an
// empty ID, drop exactly the entries whose present ID is of the wrong length,
// uppercase or non-hex, or does not begin with the entry's Ref, keep a
// conforming entry with its ID, and log one topic.member_dropped per frame with
// its count.
func TestInboundMemberIDValidated(t *testing.T) {
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "t1")

	fl.up(p, salt)
	flushAll(t, fl)
	d1 := digest(salt, p, "t1")
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
	flushAll(t, fl)

	good := string(testAgentID("bbbbbb"))
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d1[:], Members: []*topicpb.Member{
		{Name: "good", Ref: "bbbbbb", Id: good},
		{Name: "missing-id", Ref: "cccccc"},
		{Name: "short-id", Ref: "dddddd", Id: "dddddd"},
		{Name: "uppercase-id", Ref: "eeeeee", Id: "eeeeee" + strings.Repeat("A", 58)},
		{Name: "nonhex-id", Ref: "ffffff", Id: "ffffff" + strings.Repeat("g", 58)},
		{Name: "wrong-ref-id", Ref: "111111", Id: string(testAgentID("222222"))},
	}})
	flushAll(t, fl)

	got := r.RemoteMembers(p)
	names := memberNames(got)
	slices.Sort(names)
	if !slices.Equal(names, []string{"good", "missing-id"}) {
		t.Fatalf("RemoteMembers names = %v, want [good missing-id]", names)
	}
	for _, m := range got {
		switch m.Name {
		case "good":
			if m.ID != good {
				t.Fatalf("good.ID = %q, want %q", m.ID, good)
			}
		case "missing-id":
			if m.ID != "" {
				t.Fatalf("missing-id.ID = %q, want empty", m.ID)
			}
		}
	}
	var sawMissing bool
	for _, va := range r.VisibleAgents(AgentID("a")) {
		if va.Member.Name == "missing-id" {
			sawMissing = true
			if va.Member.ID != "" {
				t.Fatalf("the visible missing-id entry has ID %q, want empty", va.Member.ID)
			}
		}
	}
	if !sawMissing {
		t.Fatalf("the missing-ID entry is not visible: %+v", r.VisibleAgents(AgentID("a")))
	}
	logs := buf.String()
	if c := strings.Count(logs, "topic.member_dropped"); c != 1 {
		t.Fatalf("got %d topic.member_dropped lines for one Roster, want 1: %s", c, logs)
	}
	if !strings.Contains(logs, `"count":4`) {
		t.Fatalf("the Roster's drop count is not 4: %s", logs)
	}
	for _, name := range []string{"short-id", "uppercase-id", "nonhex-id", "wrong-ref-id"} {
		if strings.Contains(logs, name) {
			t.Errorf("log leaks the rejected member name %q: %s", name, logs)
		}
	}

	fl.clearSent(p)
	goodDelta := string(testAgentID("123456"))
	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d1,
		[]Member{
			{Name: "delta-good", Ref: "123456", ID: goodDelta},
			{Name: "delta-missing", Ref: "abcdef"},
		},
		nil,
		[]Member{{Name: "delta-bad", Ref: "654321", ID: "654321"}},
	))
	flushAll(t, fl)

	got = r.RemoteMembers(p)
	names = memberNames(got)
	slices.Sort(names)
	if !slices.Equal(names, []string{"delta-good", "delta-missing", "good", "missing-id"}) {
		t.Fatalf("RemoteMembers after the Delta = %v, want [delta-good delta-missing good missing-id]", names)
	}
	for _, m := range got {
		if m.Name == "delta-good" && m.ID != goodDelta {
			t.Fatalf("delta-good.ID = %q, want %q", m.ID, goodDelta)
		}
		if m.Name == "delta-missing" && m.ID != "" {
			t.Fatalf("delta-missing.ID = %q, want empty", m.ID)
		}
	}
	logs = buf.String()
	if c := strings.Count(logs, "topic.member_dropped"); c != 2 {
		t.Fatalf("got %d topic.member_dropped lines, want one per frame (2): %s", c, logs)
	}
	if !strings.Contains(logs, `"count":1`) {
		t.Fatalf("the Delta's drop count is not 1: %s", logs)
	}
	if strings.Contains(logs, "delta-bad") {
		t.Errorf("log leaks the rejected member name: %s", logs)
	}
}

// TestSendHappensUnderLock checks that every frame is handed to the transport
// while the registry lock is held.
func TestSendHappensUnderLock(t *testing.T) {
	la := newFakeLink(t, fakeLinkFingerprint(1))
	lb := newFakeLink(t, fakeLinkFingerprint(2))
	ra, _ := newLinkRegistry(t, la)
	rb, _ := newLinkRegistry(t, lb)

	a := testAgentID("a10003")
	ra.AgentChanged(a, Member{Name: "api", Ref: "a10003", Status: "idle"})
	if err := ra.Join(a, "t1"); err != nil {
		t.Fatalf("join t1 for a: %v", err)
	}
	b := testAgentID("b10003")
	rb.AgentChanged(b, Member{Name: "web", Ref: "b10003", Status: "idle"})
	if err := rb.Join(b, "t1"); err != nil {
		t.Fatalf("join t1 for b: %v", err)
	}

	var sends atomic.Int64
	la.setSendHook(func(link.Fingerprint, link.Frame) {
		sends.Add(1)
		if ra.mu.TryLock() {
			ra.mu.Unlock()
			t.Error("send called without holding the registry lock")
		}
	})

	// The initial exchange covers onUp and the inbound TopicDigests path.
	connect(la, lb, []byte("salt"))
	flushAll(t, la, lb)

	ra.AgentChanged(a, Member{Name: "api2", Ref: "a10003", Status: "busy", PrevName: "api"})
	if err := ra.Join(a, "t2"); err != nil {
		t.Fatalf("join t2 for a: %v", err)
	}
	if err := rb.Join(b, "t2"); err != nil {
		t.Fatalf("join t2 for b: %v", err)
	}
	if err := ra.Leave(a, "t1"); err != nil {
		t.Fatalf("leave t1 for a: %v", err)
	}
	if err := ra.Join(a, "t1"); err != nil {
		t.Fatalf("rejoin t1 for a: %v", err)
	}
	ra.LeaveAll(a)
	flushAll(t, la, lb)

	if sends.Load() == 0 {
		t.Fatal("no Send happened; the lock check never ran")
	}
}

// TestCallbacksConcurrentWithOperations checks that link callbacks run
// concurrently with local operations and queries without a data race.
func TestCallbacksConcurrentWithOperations(t *testing.T) {
	la := newFakeLink(t, fakeLinkFingerprint(1))
	lb := newFakeLink(t, fakeLinkFingerprint(2))
	ra, _ := newLinkRegistry(t, la)
	rb, _ := newLinkRegistry(t, lb)

	agentsA := concSeedSide(t, ra, "a")
	concSeedSide(t, rb, "b")
	connect(la, lb, []byte("salt-0"))
	flushAll(t, la, lb)

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w)+1, 7))
			owned := concOwned(agentsA, w)
			for i := 0; i < 200; i++ {
				concRandomOp(rng, ra, owned)
			}
		}(w)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			disconnect(la, lb)
			connect(la, lb, []byte(fmt.Sprintf("salt-%d", i+1)))
		}
	}()

	for q := 0; q < 2; q++ {
		wg.Add(1)
		go func(q int) {
			defer wg.Done()
			local := agentsA[q%len(agentsA)].id
			other := AgentRef{ID: agentsA[(q+1)%len(agentsA)].id}
			remote := AgentRef{Peer: lb.self, Ref: "b00000"}
			for i := 0; i < 3000; i++ {
				ra.TopicsOf(local)
				ra.Visible(local, other)
				ra.Visible(local, remote)
				ra.VisibleAgents(local)
				ra.RemoteMembers(lb.self)
			}
		}(q)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		t.Fatalf("concurrent operations did not finish within %s:\n%s", eventTimeout, buf[:n])
	}

	flushAll(t, la, lb)
}

// TestConvergence checks that random concurrent operations converge both sides'
// remote views, with and without reconnecting.
func TestConvergence(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			t.Logf("seed %d", seed)
			t.Run("steady", func(t *testing.T) {
				concRunConvergence(t, seed, false)
			})
			t.Run("reconnect", func(t *testing.T) {
				concRunConvergence(t, seed, true)
			})
		})
	}
}

// TestOldConnectionFramesDoNotPolluteNewLink checks that frames queued under an
// old connection do not survive a rebuild.
func TestOldConnectionFramesDoNotPolluteNewLink(t *testing.T) {
	la := newFakeLink(t, fakeLinkFingerprint(1))
	lb := newFakeLink(t, fakeLinkFingerprint(2))
	ra, _ := newLinkRegistry(t, la)
	rb, _ := newLinkRegistry(t, lb)

	agentsA := concSeedSide(t, ra, "a")
	concSeedSide(t, rb, "b")

	release := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once

	lb.mu.Lock()
	orig := lb.handlers[link.FrameKind(topicpb.KindTopicDigests)]
	lb.mu.Unlock()
	if orig == nil {
		t.Fatal("fake link has no TopicDigests handler after New")
	}
	blocking := func(peer link.Fingerprint, f link.Frame) {
		once.Do(func() {
			close(started)
			<-release
		})
		orig(peer, f)
	}
	lb.mu.Lock()
	lb.handlers[link.FrameKind(topicpb.KindTopicDigests)] = blocking
	lb.mu.Unlock()

	connect(la, lb, []byte("old-salt"))
	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the first frame never reached B's handler")
	}

	// Change A while B's scheduler is stuck on the old connection's first frame.
	// Every frame these produce is queued at B under the old generation.
	for i := 0; i < 5; i++ {
		ag := agentsA[i%len(agentsA)]
		ra.AgentChanged(ag.id, Member{Name: fmt.Sprintf("%s-new%d", ag.base, i), Ref: ag.ref, Status: "busy", PrevName: ag.base})
		_ = ra.Join(ag.id, fmt.Sprintf("t%d", (i+1)%5))
		_ = ra.Leave(ag.id, fmt.Sprintf("t%d", i%5))
	}

	disconnect(la, lb)
	connect(la, lb, []byte("new-salt"))
	close(release)
	flushAll(t, la, lb)

	concAssertConverged(t, ra, rb, lb.self)
	concAssertConverged(t, rb, ra, la.self)
}

// TestRetentionConcurrentWithOperations checks that the retained roster written
// by link establishment and teardown and by DiscardRetained is read and written
// concurrently without a data race.
func TestRetentionConcurrentWithOperations(t *testing.T) {
	la := newFakeLink(t, fakeLinkFingerprint(1))
	lb := newFakeLink(t, fakeLinkFingerprint(2))
	ra, _ := newRetainRegistry(t, la)
	rb, _ := newRetainRegistry(t, lb)

	agentsA := concSeedSide(t, ra, "a")
	concSeedSide(t, rb, "b")
	connect(la, lb, []byte("salt-0"))
	flushAll(t, la, lb)

	var wg sync.WaitGroup
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w)+1, 7))
			owned := concOwned(agentsA, w)
			for i := 0; i < 150; i++ {
				concRandomOp(rng, ra, owned)
			}
		}(w)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			disconnect(la, lb)
			connect(la, lb, []byte(fmt.Sprintf("salt-%d", i+1)))
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			ra.DiscardRetained(lb.self)
		}
	}()

	for q := 0; q < 2; q++ {
		wg.Add(1)
		go func(q int) {
			defer wg.Done()
			local := agentsA[q%len(agentsA)].id
			remote := AgentRef{Peer: lb.self, Ref: "b00000"}
			for i := 0; i < 2000; i++ {
				ra.TopicsOf(local)
				ra.Visible(local, remote)
				ra.VisibleAgents(local)
				ra.RemoteMembers(lb.self)
			}
		}(q)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		t.Fatalf("concurrent operations did not finish within %s:\n%s", eventTimeout, buf[:n])
	}

	flushAll(t, la, lb)

	concAssertConverged(t, ra, rb, lb.self)
	concAssertConverged(t, rb, ra, la.self)
}

// TestRosterReadyConcurrentWithOperations checks that RosterReady is safe to
// call while links come up and down and frames are handled, and that no channel
// is closed twice.
func TestRosterReadyConcurrentWithOperations(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			la := newFakeLink(t, fakeLinkFingerprint(1))
			lb := newFakeLink(t, fakeLinkFingerprint(2))
			ra := newReadyRegistry(t, la, retain)
			rb := newReadyRegistry(t, lb, retain)

			concSeedSide(t, ra, "a")
			concSeedSide(t, rb, "b")
			connect(la, lb, []byte("salt-0"))
			flushAll(t, la, lb)

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					disconnect(la, lb)
					connect(la, lb, []byte(fmt.Sprintf("salt-%d", i+1)))
				}
			}()

			for q := 0; q < 2; q++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 2000; i++ {
						if ch := ra.RosterReady(lb.self); ch != nil {
							select {
							case <-ch:
							default:
							}
						}
					}
				}()
			}

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(eventTimeout):
				buf := make([]byte, 1<<20)
				n := runtime.Stack(buf, true)
				t.Fatalf("concurrent operations did not finish within %s:\n%s", eventTimeout, buf[:n])
			}

			flushAll(t, la, lb)
			mustReadyClosed(t, ra.RosterReady(lb.self), "the last link's channel after its exchange")
		})
	}
}

type concAgent struct {
	id   AgentID
	ref  string
	base string
}

func concSeedSide(t *testing.T, r *Registry, prefix string) []concAgent {
	t.Helper()
	agents := make([]concAgent, 6)
	for i := range agents {
		ref := fmt.Sprintf("%s%05x", prefix, i)
		agents[i] = concAgent{
			id:   testAgentID(ref),
			ref:  ref,
			base: fmt.Sprintf("%s-name%d", prefix, i),
		}
		r.AgentChanged(agents[i].id, Member{Name: agents[i].base, Ref: agents[i].ref, Status: "idle"})
		if err := r.Join(agents[i].id, fmt.Sprintf("t%d", i%5)); err != nil {
			t.Fatalf("seed join t%d for %s: %v", i%5, agents[i].id, err)
		}
	}
	return agents
}

// It splits agents round-robin over four workers so no two workers drive one
// agent's lifecycle.
func concOwned(agents []concAgent, w int) []concAgent {
	out := make([]concAgent, 0, len(agents)/4+1)
	for i := w; i < len(agents); i += 4 {
		out = append(out, agents[i])
	}
	return out
}

var concStatuses = []string{"idle", "busy", "waiting", "shell"}

// Errors are ignored on purpose: each agent belongs to one worker and the names
// are valid.
func concRandomOp(rng *rand.Rand, r *Registry, agents []concAgent) {
	ag := agents[rng.IntN(len(agents))]
	switch rng.IntN(4) {
	case 0:
		_ = r.Join(ag.id, fmt.Sprintf("t%d", rng.IntN(5)))
	case 1:
		_ = r.Leave(ag.id, fmt.Sprintf("t%d", rng.IntN(5)))
	case 2:
		name := ag.base
		if rng.IntN(2) == 0 {
			name = fmt.Sprintf("%s-v%d", ag.base, rng.IntN(1000))
		}
		prev := ""
		if rng.IntN(2) == 0 {
			prev = fmt.Sprintf("%s-old%d", ag.base, rng.IntN(3))
		}
		r.AgentChanged(ag.id, Member{Name: name, Ref: ag.ref, Status: concStatuses[rng.IntN(len(concStatuses))], PrevName: prev})
	case 3:
		r.LeaveAll(ag.id)
		r.AgentChanged(ag.id, Member{Name: ag.base, Ref: ag.ref, Status: concStatuses[rng.IntN(len(concStatuses))]})
	}
}

func concRunConvergence(t *testing.T, seed int64, reconnecting bool) {
	t.Helper()
	la := newFakeLink(t, fakeLinkFingerprint(1))
	lb := newFakeLink(t, fakeLinkFingerprint(2))
	ra, _ := newLinkRegistry(t, la)
	rb, _ := newLinkRegistry(t, lb)

	agentsA := concSeedSide(t, ra, "a")
	agentsB := concSeedSide(t, rb, "b")
	connect(la, lb, []byte(fmt.Sprintf("seed-%d", seed)))
	flushAll(t, la, lb)

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(seed), uint64(w)+1))
			owned := concOwned(agentsA, w)
			for i := 0; i < 150; i++ {
				concRandomOp(rng, ra, owned)
			}
		}(w)

		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(seed), uint64(w)+100))
			owned := concOwned(agentsB, w)
			for i := 0; i < 150; i++ {
				concRandomOp(rng, rb, owned)
			}
		}(w)
	}

	if reconnecting {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				disconnect(la, lb)
				connect(la, lb, []byte(fmt.Sprintf("seed-%d-re%d", seed, i)))
			}
		}()
	}

	wg.Wait()

	// Leave a known shared membership behind so the convergence check cannot
	// pass on two empty views. Every agent still exists: the leave-all case
	// reintroduces its agent in the same operation.
	ra.AgentChanged(agentsA[0].id, Member{Name: agentsA[0].base, Ref: agentsA[0].ref, Status: "idle"})
	rb.AgentChanged(agentsB[0].id, Member{Name: agentsB[0].base, Ref: agentsB[0].ref, Status: "idle"})
	_ = ra.Join(agentsA[0].id, "t0")
	_ = rb.Join(agentsB[0].id, "t0")

	// The last reconnect iteration leaves the link up; drain the queues that
	// the final exchange produced.
	flushAll(t, la, lb)

	concAssertConverged(t, ra, rb, lb.self)
	concAssertConverged(t, rb, ra, la.self)
}

func concAssertConverged(t *testing.T, viewer, peer *Registry, peerFP link.Fingerprint) {
	t.Helper()

	if got, want := viewer.RemoteMembers(peerFP), concExpectedRemoteMembers(t, viewer, peer); !slices.Equal(got, want) {
		t.Fatalf("RemoteMembers(%x) = %+v, want %+v", peerFP, got, want)
	}

	viewer.mu.RLock()
	ids := make([]AgentID, 0, len(viewer.local.agents))
	for id := range viewer.local.agents {
		ids = append(ids, id)
	}
	viewer.mu.RUnlock()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	for _, id := range ids {
		all := viewer.VisibleAgents(id)
		got := make([]VisibleAgent, 0, len(all))
		for _, v := range all {
			if v.Agent.Peer != (link.Fingerprint{}) {
				got = append(got, v)
			}
		}
		want := concExpectedVisibleRemote(t, viewer, peer, id, peerFP)
		if !concEqualVisible(got, want) {
			t.Fatalf("VisibleAgents(%q) remote = %+v, want %+v", id, got, want)
		}
	}
}

func concExpectedRemoteMembers(t *testing.T, viewer, peer *Registry) []Member {
	t.Helper()

	viewer.mu.RLock()
	shared := viewer.local.topicNames()
	viewer.mu.RUnlock()

	peer.mu.RLock()
	defer peer.mu.RUnlock()

	first := map[string]Member{}
	for _, name := range shared {
		for id := range peer.local.topics[name] {
			a := peer.local.agents[id]
			if a == nil || a.info.Ref == "" {
				continue
			}
			if _, ok := first[a.info.Ref]; !ok {
				first[a.info.Ref] = a.info
			}
		}
	}

	out := make([]Member, 0, len(first))
	for _, m := range first {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ref < out[j].Ref })
	return out
}

func concExpectedVisibleRemote(t *testing.T, viewer, peer *Registry, local AgentID, peerFP link.Fingerprint) []VisibleAgent {
	t.Helper()

	viewer.mu.RLock()
	var localTopics []string
	if a := viewer.local.agents[local]; a != nil {
		localTopics = querySortedTopics(a.topics)
	}
	viewer.mu.RUnlock()

	peer.mu.RLock()
	defer peer.mu.RUnlock()

	ids := make([]AgentID, 0, len(peer.local.agents))
	for id := range peer.local.agents {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	out := make([]VisibleAgent, 0)
	for _, id := range ids {
		a := peer.local.agents[id]
		if a.info.Ref == "" {
			continue
		}
		shared := concIntersect(localTopics, querySortedTopics(a.topics))
		if len(shared) == 0 {
			continue
		}
		out = append(out, VisibleAgent{
			Agent:  AgentRef{Peer: peerFP, Ref: a.info.Ref},
			Member: a.info,
			Shared: shared,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Agent.Ref < out[j].Agent.Ref })
	return out
}

func concIntersect(a, b []string) []string {
	var out []string
	for i, j := 0, 0; i < len(a) && j < len(b); {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

func concEqualVisible(a, b []VisibleAgent) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Agent != b[i].Agent || a[i].Member != b[i].Member || !slices.Equal(a[i].Shared, b[i].Shared) {
			return false
		}
	}
	return true
}

// TestEchoedDigestsRevealNothing checks that a peer echoing this Broker's own
// TopicDigests back enters no intersection and cannot forge a roster under them.
func TestEchoedDigestsRevealNothing(t *testing.T) {
	self := fakeLinkFingerprint(1)
	peer := fakeLinkFingerprint(2)
	fl := newFakeLink(t, self)
	r, _ := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, "secret-x", "shared-t")

	salt := []byte(strings.Repeat("s", 64))
	fl.up(peer, salt)
	flushAll(t, fl)

	frames := fl.sentFrames(peer)
	if len(frames) != 1 || frames[0].Kind != topicpb.KindTopicDigests {
		t.Fatalf("on link up: got %d frames, want one TopicDigests", len(frames))
	}
	echo := decodeDigests(t, frames[0])
	fl.clearSent(peer)

	fl.inject(peer, topicpb.KindTopicDigests, echo)
	flushAll(t, fl)

	if got := fl.sentFrames(peer); len(got) != 0 {
		t.Fatalf("echoed digests produced %d frames, want none; a Roster reveals the topic", len(got))
	}

	fl.inject(peer, topicpb.KindRoster, &topicpb.Roster{
		Digest:  echo.Digests[0],
		Members: []*topicpb.Member{{Name: "intruder", Ref: "bbbbbb", Id: wireID("bbbbbb")}},
	})
	flushAll(t, fl)
	if got := r.RemoteMembers(peer); len(got) != 0 {
		t.Fatalf("RemoteMembers = %+v, want none after the forged Roster", got)
	}
	for _, va := range r.VisibleAgents("a") {
		if va.Agent.Peer == peer {
			t.Fatalf("VisibleAgents includes a forged remote member: %+v", va)
		}
	}
}

var errFakeNotEstablished = errors.New("fakelink: link to peer is not established")

// The link is marked down, matching link's bounded queue.
var errFakeQueueFull = fmt.Errorf("%w: send queue full", errFakeNotEstablished)

// It matches link's own sendQueueSize.
const fakeSendQueueLimit = 1024

type fakeEventKind uint8

const (
	fakeEventFrame fakeEventKind = iota
	fakeEventUp
	fakeEventDown
)

// A frame whose generation is older than the peer's current generation is
// dropped, modelling a frame lost with a connection that has since closed.
type fakeEvent struct {
	kind  fakeEventKind
	peer  link.Fingerprint
	gen   uint64
	frame link.Frame
	salt  []byte
}

type fakePeer struct {
	up   bool
	gen  uint64
	conn *fakeLink

	stalled     bool
	outstanding int
	pending     []*fakePending
	// pendingByKey indexes the latest pending frame of each key so a newer
	// latest frame replaces it.
	pendingByKey map[string]*fakePending
}

type fakePending struct {
	key   string
	frame link.Frame
}

type fakeFrame struct {
	Kind    uint32
	Payload []byte
	Latest  bool
	Key     string
}

// One scheduler goroutine per endpoint runs events in FIFO order, so callbacks
// for one peer are serial and no frame is delivered after its onDown. Callbacks
// run without the lock held, and Send only records and enqueues the frame.
type fakeLink struct {
	self link.Fingerprint

	mu      sync.Mutex
	cond    *sync.Cond
	closed  bool
	running bool
	queue   []fakeEvent

	peers    map[link.Fingerprint]*fakePeer
	handlers map[link.FrameKind]func(peer link.Fingerprint, f link.Frame)
	onUp     func(peer link.Fingerprint, salt []byte)
	onDown   func(peer link.Fingerprint)
	hook     func(peer link.Fingerprint, f link.Frame)
	failSend map[link.Fingerprint]bool
	sendErr  map[link.FrameKind]error
	sent     map[link.Fingerprint][]fakeFrame
}

func newFakeLink(t *testing.T, self link.Fingerprint) *fakeLink {
	t.Helper()
	l := &fakeLink{
		self:     self,
		peers:    map[link.Fingerprint]*fakePeer{},
		handlers: map[link.FrameKind]func(peer link.Fingerprint, f link.Frame){},
		failSend: map[link.Fingerprint]bool{},
		sendErr:  map[link.FrameKind]error{},
		sent:     map[link.Fingerprint][]fakeFrame{},
	}
	l.cond = sync.NewCond(&l.mu)
	go l.run()
	t.Cleanup(l.stop)
	return l
}

// It calls the test hook first without holding the lock, then returns
// errFakeNotEstablished unless the link is established and not failing.
func (l *fakeLink) Send(peer link.Fingerprint, f link.Frame) error {
	_, err := l.send(peer, f, "")
	return err
}

func (l *fakeLink) SendLatest(peer link.Fingerprint, f link.Frame) error {
	_, err := l.send(peer, f, fmt.Sprintf("k:%d", f.Kind))
	return err
}

// A stalled peer's queued frame with the same key is replaced in place.
func (l *fakeLink) SendLatestKey(peer link.Fingerprint, key string, f link.Frame) (replaced bool, err error) {
	return l.send(peer, f, key)
}

// A per-kind error installed by setSendError is returned instead of delivering;
// while the peer is stalled the frame is queued, a same-key frame is replaced,
// and a queue past its limit marks the link down.
func (l *fakeLink) send(peer link.Fingerprint, f link.Frame, key string) (replaced bool, err error) {
	l.mu.Lock()
	hook := l.hook
	l.mu.Unlock()
	if hook != nil {
		hook(peer, f)
	}

	payload := append([]byte(nil), f.Payload...)

	l.mu.Lock()
	st := l.peers[peer]
	if st == nil || !st.up || l.failSend[peer] {
		l.mu.Unlock()
		return false, errFakeNotEstablished
	}
	if err := l.sendErr[link.FrameKind(f.Kind)]; err != nil {
		l.mu.Unlock()
		return false, err
	}
	l.sent[peer] = append(l.sent[peer], fakeFrame{Kind: uint32(f.Kind), Payload: payload, Latest: key != "", Key: key})

	if st.stalled {
		if key != "" {
			if pf := st.pendingByKey[key]; pf != nil {
				pf.frame = link.Frame{Kind: f.Kind, Payload: payload}
				l.mu.Unlock()
				return true, nil
			}
		}
		limit := fakeSendQueueLimit
		if st.outstanding >= limit {
			l.downLocked(peer)
			l.mu.Unlock()
			return false, errFakeQueueFull
		}
		pf := &fakePending{key: key, frame: link.Frame{Kind: f.Kind, Payload: payload}}
		st.outstanding++
		st.pending = append(st.pending, pf)
		if key != "" {
			st.pendingByKey[key] = pf
		}
		l.mu.Unlock()
		return false, nil
	}
	conn := st.conn
	l.mu.Unlock()

	if conn != nil {
		conn.deliver(l.self, link.Frame{Kind: f.Kind, Payload: payload})
	}
	return false, nil
}

func (l *fakeLink) stall(peer link.Fingerprint) {
	l.mu.Lock()
	l.peerLocked(peer).stalled = true
	l.mu.Unlock()
}

func (l *fakeLink) resume(peer link.Fingerprint) bool {
	l.mu.Lock()
	st := l.peers[peer]
	if st == nil {
		l.mu.Unlock()
		return false
	}
	st.stalled = false
	pending := st.pending
	st.pending = nil
	st.pendingByKey = map[string]*fakePending{}
	st.outstanding = 0
	conn := st.conn
	up := st.up
	l.mu.Unlock()

	if conn != nil {
		for _, pf := range pending {
			conn.deliver(l.self, pf.frame)
		}
	}
	return up
}

func (l *fakeLink) isUp(peer link.Fingerprint) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.peers[peer]
	return st != nil && st.up
}

func (l *fakeLink) HandleState(kind link.FrameKind, h func(peer link.Fingerprint, f link.Frame)) {
	l.mu.Lock()
	l.handlers[kind] = h
	l.mu.Unlock()
}

func (l *fakeLink) Subscribe(onUp func(peer link.Fingerprint, salt []byte), onDown func(peer link.Fingerprint)) {
	l.mu.Lock()
	l.onUp, l.onDown = onUp, onDown
	l.mu.Unlock()
}

// The frame carries the endpoint's current generation, so a send on a connection
// that has since gone down is dropped.
func (l *fakeLink) deliver(from link.Fingerprint, f link.Frame) {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.peers[from]
	if st == nil || !st.up {
		return
	}
	l.queue = append(l.queue, fakeEvent{kind: fakeEventFrame, peer: from, gen: st.gen, frame: f})
	l.cond.Broadcast()
}

func (l *fakeLink) up(peer link.Fingerprint, salt []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.upLocked(peer, salt)
}

func (l *fakeLink) upLocked(peer link.Fingerprint, salt []byte) {
	st := l.peerLocked(peer)
	st.up = true
	st.gen++
	st.stalled = false
	st.outstanding = 0
	st.pending = nil
	st.pendingByKey = map[string]*fakePending{}
	l.queue = append(l.queue, fakeEvent{kind: fakeEventUp, peer: peer, gen: st.gen, salt: append([]byte(nil), salt...)})
	l.cond.Broadcast()
}

func (l *fakeLink) down(peer link.Fingerprint) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.downLocked(peer)
}

func (l *fakeLink) downLocked(peer link.Fingerprint) {
	st := l.peerLocked(peer)
	st.up = false
	st.gen++
	st.stalled = false
	st.outstanding = 0
	st.pending = nil
	st.pendingByKey = map[string]*fakePending{}
	l.queue = append(l.queue, fakeEvent{kind: fakeEventDown, peer: peer, gen: st.gen})
	l.cond.Broadcast()
}

func (l *fakeLink) inject(peer link.Fingerprint, kind uint32, msg proto.Message) {
	b, err := proto.Marshal(msg)
	if err != nil {
		panic("fakelink: marshal injected frame: " + err.Error())
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var gen uint64
	if st := l.peers[peer]; st != nil {
		gen = st.gen
	}
	l.queue = append(l.queue, fakeEvent{
		kind:  fakeEventFrame,
		peer:  peer,
		gen:   gen,
		frame: link.Frame{Kind: link.FrameKind(kind), Payload: b},
	})
	l.cond.Broadcast()
}

func (l *fakeLink) sentFrames(peer link.Fingerprint) []fakeFrame {
	l.mu.Lock()
	defer l.mu.Unlock()
	src := l.sent[peer]
	out := make([]fakeFrame, len(src))
	for i, f := range src {
		out[i] = fakeFrame{Kind: f.Kind, Payload: append([]byte(nil), f.Payload...), Latest: f.Latest, Key: f.Key}
	}
	return out
}

func (l *fakeLink) clearSent(peer link.Fingerprint) {
	l.mu.Lock()
	delete(l.sent, peer)
	l.mu.Unlock()
}

// The hook is called at the start of every send without the fakeLink's lock
// held.
func (l *fakeLink) setSendHook(hook func(peer link.Fingerprint, f link.Frame)) {
	l.mu.Lock()
	l.hook = hook
	l.mu.Unlock()
}

func (l *fakeLink) setSendError(kind link.FrameKind, err error) {
	l.mu.Lock()
	if err == nil {
		delete(l.sendErr, kind)
	} else {
		l.sendErr[kind] = err
	}
	l.mu.Unlock()
}

func (l *fakeLink) setFailSend(peer link.Fingerprint, fail bool) {
	l.mu.Lock()
	if fail {
		l.failSend[peer] = true
	} else {
		delete(l.failSend, peer)
	}
	l.mu.Unlock()
}

func (l *fakeLink) run() {
	for {
		l.mu.Lock()
		for !l.closed && len(l.queue) == 0 {
			l.cond.Wait()
		}
		if l.closed {
			l.mu.Unlock()
			return
		}
		ev := l.queue[0]
		l.queue[0] = fakeEvent{}
		l.queue = l.queue[1:]
		l.running = true

		var stateHandler func(peer link.Fingerprint, f link.Frame)
		var onUp func(peer link.Fingerprint, salt []byte)
		var onDown func(peer link.Fingerprint)
		var curGen uint64
		if st := l.peers[ev.peer]; st != nil {
			curGen = st.gen
		}
		switch ev.kind {
		case fakeEventFrame:
			stateHandler = l.handlers[ev.frame.Kind]
		case fakeEventUp:
			onUp = l.onUp
		case fakeEventDown:
			onDown = l.onDown
		}
		l.mu.Unlock()

		switch ev.kind {
		case fakeEventFrame:
			if ev.gen >= curGen && stateHandler != nil {
				stateHandler(ev.peer, ev.frame)
			}
		case fakeEventUp:
			if onUp != nil {
				onUp(ev.peer, ev.salt)
			}
		case fakeEventDown:
			if onDown != nil {
				onDown(ev.peer)
			}
		}

		l.mu.Lock()
		l.running = false
		l.cond.Broadcast()
		l.mu.Unlock()
	}
}

func (l *fakeLink) stop() {
	l.mu.Lock()
	l.closed = true
	l.cond.Broadcast()
	l.mu.Unlock()
}

func (l *fakeLink) peerLocked(peer link.Fingerprint) *fakePeer {
	st := l.peers[peer]
	if st == nil {
		st = &fakePeer{pendingByKey: map[string]*fakePending{}}
		l.peers[peer] = st
	}
	return st
}

// Both onUp events are queued before either endpoint can send, so no frame is
// forwarded before the receiver knows the link is up.
func connect(a, b *fakeLink, salt []byte) {
	a.mu.Lock()
	b.mu.Lock()
	a.peerLocked(b.self).conn = b
	b.peerLocked(a.self).conn = a
	a.upLocked(b.self, salt)
	b.upLocked(a.self, salt)
	b.mu.Unlock()
	a.mu.Unlock()
}

func disconnect(a, b *fakeLink) {
	a.mu.Lock()
	b.mu.Lock()
	if st := a.peers[b.self]; st != nil && st.conn == b {
		st.conn = nil
	}
	if st := b.peers[a.self]; st != nil && st.conn == a {
		st.conn = nil
	}
	a.downLocked(b.self)
	b.downLocked(a.self)
	b.mu.Unlock()
	a.mu.Unlock()
}

// flushAll waits until every fakeLink has an empty queue and an idle scheduler,
// confirming quiescence with all their locks held so no forwarded frame is
// missed. A timer after eventTimeout only wakes the waiters so a stuck drain
// fails rather than hangs.
func flushAll(t *testing.T, ls ...*fakeLink) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	timer := time.AfterFunc(eventTimeout, func() {
		for _, l := range ls {
			l.mu.Lock()
			l.cond.Broadcast()
			l.mu.Unlock()
		}
	})
	defer timer.Stop()

	for {
		for _, l := range ls {
			if !l.waitIdle(deadline) {
				t.Fatalf("fakelink: queues did not drain within %s", eventTimeout)
			}
		}
		if allIdle(ls) {
			return
		}
	}
}

// Holding all the links' locks before reading any of them keeps a frame
// forwarded by one link from being missed on one already checked.
func allIdle(ls []*fakeLink) bool {
	for _, l := range ls {
		l.mu.Lock()
	}
	defer func() {
		for i := len(ls) - 1; i >= 0; i-- {
			ls[i].mu.Unlock()
		}
	}()
	for _, l := range ls {
		if len(l.queue) > 0 || l.running {
			return false
		}
	}
	return true
}

func (l *fakeLink) waitIdle(deadline time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for len(l.queue) > 0 || l.running {
		if !time.Now().Before(deadline) {
			return false
		}
		l.cond.Wait()
	}
	return true
}

func fakeLinkFingerprint(b byte) link.Fingerprint {
	var fp link.Fingerprint
	fp[len(fp)-1] = b
	return fp
}

// testAgentID returns a conforming full agent ID: 64 lowercase hex digits
// beginning with ref.
func testAgentID(ref string) AgentID {
	return AgentID(ref + strings.Repeat("0", 64-len(ref)))
}

// wireID returns a conforming wire member ID beginning with ref.
func wireID(ref string) string {
	return string(testAgentID(ref))
}

func decodeDigests(t *testing.T, f fakeFrame) *topicpb.TopicDigests {
	t.Helper()
	m := &topicpb.TopicDigests{}
	if err := proto.Unmarshal(f.Payload, m); err != nil {
		t.Fatalf("fakelink: decoding TopicDigests frame: %v", err)
	}
	return m
}

func decodeRoster(t *testing.T, f fakeFrame) *topicpb.Roster {
	t.Helper()
	m := &topicpb.Roster{}
	if err := proto.Unmarshal(f.Payload, m); err != nil {
		t.Fatalf("fakelink: decoding Roster frame: %v", err)
	}
	return m
}

func decodeDelta(t *testing.T, f fakeFrame) *topicpb.RosterDelta {
	t.Helper()
	m := &topicpb.RosterDelta{}
	if err := proto.Unmarshal(f.Payload, m); err != nil {
		t.Fatalf("fakelink: decoding RosterDelta frame: %v", err)
	}
	return m
}

// TestFakeLinkDeliversInOrder checks that frames sent to a connected endpoint are
// delivered in order.
func TestFakeLinkDeliversInOrder(t *testing.T) {
	a := newFakeLink(t, fakeLinkFingerprint(1))
	b := newFakeLink(t, fakeLinkFingerprint(2))

	var mu sync.Mutex
	var got []byte
	kind := link.FrameKind(topicpb.KindTopicDigests)
	b.HandleState(kind, func(_ link.Fingerprint, f link.Frame) {
		mu.Lock()
		got = append(got, f.Payload[0])
		mu.Unlock()
	})

	connect(a, b, []byte("salt"))
	flushAll(t, a, b)

	const n = 100
	for i := 0; i < n; i++ {
		if err := a.Send(b.self, link.Frame{Kind: kind, Payload: []byte{byte(i)}}); err != nil {
			t.Fatalf("Send frame %d: %v", i, err)
		}
	}
	flushAll(t, a, b)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != n {
		t.Fatalf("received %d frames, want %d", len(got), n)
	}
	for i, payload := range got {
		if payload != byte(i) {
			t.Fatalf("frame %d has payload %d, want %d", i, payload, i)
		}
	}
}

// TestFakeLinkSendFailsWhenDown checks that a send before connecting and after
// disconnecting fails and records no frame.
func TestFakeLinkSendFailsWhenDown(t *testing.T) {
	a := newFakeLink(t, fakeLinkFingerprint(1))
	b := newFakeLink(t, fakeLinkFingerprint(2))
	frame := link.Frame{Kind: link.FrameKind(topicpb.KindRoster), Payload: []byte{1}}

	if err := a.Send(b.self, frame); !errors.Is(err, errFakeNotEstablished) {
		t.Fatalf("Send before connect: err = %v, want %v", err, errFakeNotEstablished)
	}
	if got := a.sentFrames(b.self); len(got) != 0 {
		t.Fatalf("Send before connect recorded %d frames, want 0", len(got))
	}

	connect(a, b, []byte("salt"))
	flushAll(t, a, b)
	disconnect(a, b)
	flushAll(t, a, b)

	if err := a.Send(b.self, frame); !errors.Is(err, errFakeNotEstablished) {
		t.Fatalf("Send after disconnect: err = %v, want %v", err, errFakeNotEstablished)
	}
	if got := a.sentFrames(b.self); len(got) != 0 {
		t.Fatalf("Send after disconnect recorded %d frames, want 0", len(got))
	}
}

// TestFakeLinkDropsFramesOfOldGeneration checks that frames queued under an old
// connection are dropped after the link is rebuilt.
func TestFakeLinkDropsFramesOfOldGeneration(t *testing.T) {
	a := newFakeLink(t, fakeLinkFingerprint(1))
	b := newFakeLink(t, fakeLinkFingerprint(2))
	kind := link.FrameKind(topicpb.KindRoster)

	started := make(chan struct{})
	release := make(chan struct{})
	var mu sync.Mutex
	var got []byte
	var events []string

	b.HandleState(kind, func(_ link.Fingerprint, f link.Frame) {
		mu.Lock()
		got = append(got, f.Payload[0])
		events = append(events, "frame")
		first := len(got) == 1
		mu.Unlock()
		if first {
			close(started)
			<-release
		}
	})
	b.Subscribe(
		func(link.Fingerprint, []byte) {
			mu.Lock()
			events = append(events, "up")
			mu.Unlock()
		},
		func(link.Fingerprint) {
			mu.Lock()
			events = append(events, "down")
			mu.Unlock()
		},
	)

	connect(a, b, []byte("salt-1"))
	flushAll(t, a, b)

	if err := a.Send(b.self, link.Frame{Kind: kind, Payload: []byte{1}}); err != nil {
		t.Fatalf("Send first frame: %v", err)
	}
	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatalf("first frame was not delivered within %s", eventTimeout)
	}

	if err := a.Send(b.self, link.Frame{Kind: kind, Payload: []byte{2}}); err != nil {
		t.Fatalf("Send second frame: %v", err)
	}
	if err := a.Send(b.self, link.Frame{Kind: kind, Payload: []byte{3}}); err != nil {
		t.Fatalf("Send third frame: %v", err)
	}

	disconnect(a, b)
	connect(a, b, []byte("salt-2"))
	close(release)
	flushAll(t, a, b)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0] != 1 {
		t.Fatalf("received frames %v, want only the first frame", got)
	}
	want := []string{"up", "frame", "down", "up"}
	if len(events) != len(want) {
		t.Fatalf("callback events %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("callback events %v, want %v", events, want)
		}
	}
}

// TestFakeLinkFlushWaits checks that flushAll waits for every handler to run.
func TestFakeLinkFlushWaits(t *testing.T) {
	a := newFakeLink(t, fakeLinkFingerprint(1))
	b := newFakeLink(t, fakeLinkFingerprint(2))
	kind := link.FrameKind(topicpb.KindRosterDelta)

	var count atomic.Int32
	b.HandleState(kind, func(link.Fingerprint, link.Frame) {
		count.Add(1)
	})

	connect(a, b, []byte("salt"))
	flushAll(t, a, b)

	const n = 25
	for i := 0; i < n; i++ {
		if err := a.Send(b.self, link.Frame{Kind: kind, Payload: []byte{byte(i)}}); err != nil {
			t.Fatalf("Send frame %d: %v", i, err)
		}
	}
	flushAll(t, a, b)

	if got := count.Load(); got != n {
		t.Fatalf("handler ran %d times, want %d", got, n)
	}
}

// TestFakeLinkFlushWaitsForForwardedFrame checks that flushAll does not return
// while a frame forwarded during the pass is still queued.
func TestFakeLinkFlushWaitsForForwardedFrame(t *testing.T) {
	kind := link.FrameKind(topicpb.KindTopicDigests)

	for iter := 0; iter < 20; iter++ {
		a := newFakeLink(t, fakeLinkFingerprint(1))
		b := newFakeLink(t, fakeLinkFingerprint(2))

		var count atomic.Int32
		a.HandleState(kind, func(link.Fingerprint, link.Frame) {
			count.Add(1)
		})
		b.HandleState(kind, func(link.Fingerprint, link.Frame) {
			if err := b.Send(a.self, link.Frame{Kind: kind, Payload: []byte{9}}); err != nil {
				t.Errorf("iteration %d: b.Send: %v", iter, err)
			}
		})

		connect(a, b, []byte("salt"))
		flushAll(t, a, b)

		if err := a.Send(b.self, link.Frame{Kind: kind, Payload: []byte{1}}); err != nil {
			t.Fatalf("iteration %d: a.Send: %v", iter, err)
		}
		flushAll(t, a, b)

		if got := count.Load(); got != 1 {
			t.Fatalf("iteration %d: flushAll returned before the forwarded frame was delivered, got %d", iter, got)
		}
	}
}

func linkedRosterTest(t *testing.T, topics ...string) (*fakeLink, *Registry, *syncBuffer, [32]byte) {
	t.Helper()
	p := fakeLinkFingerprint(2)
	salt := []byte("salt")
	fl := newFakeLink(t, fakeLinkFingerprint(1))
	r, buf := newLinkRegistry(t, fl)
	seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa"}, topics...)

	fl.up(p, salt)
	flushAll(t, fl)
	digests := make([][32]byte, len(topics))
	for i, name := range topics {
		digests[i] = digest(salt, p, name)
	}
	fl.inject(p, topicpb.KindTopicDigests, digestsMsg(digests))
	flushAll(t, fl)
	return fl, r, buf, p
}

func rosterMembersOf(n int) []*topicpb.Member {
	out := make([]*topicpb.Member, n)
	for i := range out {
		ref := fmt.Sprintf("%06x", i)
		out[i] = &topicpb.Member{Name: fmt.Sprintf("m%d", i), Ref: ref, Id: wireID(ref)}
	}
	return out
}

// TestRosterDeltaCumulativeLimit checks that a second frame adding another 4096
// entries under the same digest is dropped whole.
func TestRosterDeltaCumulativeLimit(t *testing.T) {
	const limit = 4096
	fl, r, buf, p := linkedRosterTest(t, "t1")
	d := digest([]byte("salt"), p, "t1")

	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d, memberList(rosterMembersOf(limit)), nil, nil))
	flushAll(t, fl)
	if got := rosterEntryCount(r, p); got != limit {
		t.Fatalf("after the first delta: %d entries, want %d", got, limit)
	}

	second := rosterMembersOf(limit)
	for i := range second {
		ref := fmt.Sprintf("%06x", limit+i)
		second[i].Ref = ref
		second[i].Id = wireID(ref)
	}
	fl.inject(p, topicpb.KindRosterDelta, deltaMsg(d, memberList(second), nil, nil))
	flushAll(t, fl)

	if got := rosterEntryCount(r, p); got != limit {
		t.Fatalf("after the oversized delta: %d entries, want %d; the second frame must be dropped", got, limit)
	}
	if logs := buf.String(); !strings.Contains(logs, `"reason":"roster_full"`) {
		t.Fatalf("log has no reason=roster_full: %s", logs)
	}
}

// TestRosterMemberNameLength checks that a 129-byte name is dropped as an
// invalid entry while a 128-byte name is kept.
func TestRosterMemberNameLength(t *testing.T) {
	fl, r, buf, p := linkedRosterTest(t, "t1")
	d := digest([]byte("salt"), p, "t1")

	at := strings.Repeat("a", MaxMemberNameBytes)
	over := strings.Repeat("b", MaxMemberNameBytes+1)
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d[:], Members: []*topicpb.Member{
		{Name: at, Ref: "aaaaaa", Id: wireID("aaaaaa")},
		{Name: over, Ref: "bbbbbb", Id: wireID("bbbbbb")},
	}})
	flushAll(t, fl)

	got := memberNames(r.RemoteMembers(p))
	if len(got) != 1 || got[0] != at {
		t.Fatalf("RemoteMembers names = %v, want only the 128-byte name", got)
	}
	if logs := buf.String(); !strings.Contains(logs, `"reason":"invalid_member"`) {
		t.Fatalf("log has no reason=invalid_member: %s", logs)
	}
}

// TestPeerRosterCumulativeLimit checks that entries are bounded across every
// shared digest of one peer: the frame that would push the total past 16384 is
// dropped whole.
func TestPeerRosterCumulativeLimit(t *testing.T) {
	const (
		perDigest = 4096
		digests   = 5
	)
	topics := make([]string, digests)
	for i := range topics {
		topics[i] = fmt.Sprintf("t%d", i+1)
	}
	fl, r, buf, p := linkedRosterTest(t, topics...)

	for i := 0; i < digests; i++ {
		d := digest([]byte("salt"), p, topics[i])
		fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d[:], Members: rosterMembersOf(perDigest)})
		flushAll(t, fl)
	}

	if got := rosterEntryCount(r, p); got != 4*perDigest {
		t.Fatalf("%d entries after five rosters, want %d; the fifth must be dropped", got, 4*perDigest)
	}
	if logs := buf.String(); !strings.Contains(logs, `"reason":"peer_roster_full"`) {
		t.Fatalf("log has no reason=peer_roster_full: %s", logs)
	}
	if shared, ok := r.Visible("a", AgentRef{Peer: p, Ref: "000001"}); !ok || !slices.Equal(shared, topics[:4]) {
		t.Fatalf("Visible = (%v, %v), want the first four topics", shared, ok)
	}
}

// TestRosterResendSameDigestCountsReplacement checks that re-sending a full
// Roster for a digest that already has entries counts the new list in place of
// the old one rather than in addition to it.
func TestRosterResendSameDigestCountsReplacement(t *testing.T) {
	const perDigest = 4096
	topics := []string{"t1", "t2", "t3", "t4"}
	fl, r, _, p := linkedRosterTest(t, topics...)
	salt := []byte("salt")

	for _, name := range topics {
		d := digest(salt, p, name)
		fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d[:], Members: rosterMembersOf(perDigest)})
		flushAll(t, fl)
	}
	if got := rosterEntryCount(r, p); got != len(topics)*perDigest {
		t.Fatalf("%d entries after four full rosters, want %d", got, len(topics)*perDigest)
	}

	// A disjoint replacement keeps the total at the limit, so counting the old
	// list too would wrongly drop it.
	replacement := rosterMembersOf(perDigest)
	for i := range replacement {
		ref := fmt.Sprintf("%06x", perDigest+i)
		replacement[i].Ref = ref
		replacement[i].Id = wireID(ref)
	}
	marker := fmt.Sprintf("%06x", 2*perDigest-1)
	d0 := digest(salt, p, topics[0])
	fl.inject(p, topicpb.KindRoster, &topicpb.Roster{Digest: d0[:], Members: replacement})
	flushAll(t, fl)

	found := false
	for _, m := range r.RemoteMembers(p) {
		if m.Ref == marker {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("re-sending a roster for a digest already at its limit was dropped; the replacement was not stored")
	}
}

func rosterEntryCount(r *Registry, peer link.Fingerprint) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ps := r.peers[peer]
	if ps == nil {
		return 0
	}
	n := 0
	for _, entries := range ps.rosters {
		n += len(entries)
	}
	return n
}

func memberList(ms []*topicpb.Member) []Member {
	out := make([]Member, len(ms))
	for i, m := range ms {
		out[i] = memberFromWire(m)
	}
	return out
}

func newReadyRegistry(t *testing.T, fl *fakeLink, retain bool) *Registry {
	t.Helper()
	r, _ := newReadyRegistryWithLog(t, fl, retain)
	return r
}

func newReadyRegistryWithLog(t *testing.T, fl *fakeLink, retain bool) (*Registry, *syncBuffer) {
	t.Helper()
	buf := &syncBuffer{}
	return New(fl, Options{
		Logger:       slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Self:         fl.self,
		RetainOnDown: retain,
	}), buf
}

func mustReadyOpen(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	if ch == nil {
		t.Fatalf("%s: RosterReady returned nil, want an open channel", what)
	}
	select {
	case <-ch:
		t.Fatalf("%s: channel is closed, want open", what)
	default:
	}
}

func mustReadyClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	if ch == nil {
		t.Fatalf("%s: RosterReady returned nil, want a closed channel", what)
	}
	select {
	case <-ch:
	default:
		t.Fatalf("%s: channel is open, want closed", what)
	}
}

// TestRosterReadyNilWithoutLink checks that RosterReady is nil before a link is
// established and again after it goes down, and that the channel taken while the
// link was up is not closed by the teardown.
func TestRosterReadyNilWithoutLink(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)

			if ch := r.RosterReady(p); ch != nil {
				t.Fatalf("RosterReady before the link came up = %v, want nil", ch)
			}

			fl.up(p, []byte("salt-1"))
			flushAll(t, fl)
			ch := r.RosterReady(p)
			mustReadyOpen(t, ch, "after the link came up")

			fl.down(p)
			flushAll(t, fl)
			if got := r.RosterReady(p); got != nil {
				t.Fatalf("RosterReady after the link went down = %v, want nil", got)
			}
			mustReadyOpen(t, ch, "the down link's channel after teardown")
		})
	}
}

// TestRosterReadyWaitsForDigestsAndRosters checks that the channel stays open
// until TopicDigests and a Roster for every topic in the intersection have
// arrived, then closes.
func TestRosterReadyWaitsForDigestsAndRosters(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			mustReadyOpen(t, ch, "before TopicDigests")

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after TopicDigests but before any Roster")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after one topic's Roster")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after every topic's Roster")
		})
	}
}

// TestRosterReadyDroppedRosterCounts checks that a Roster dropped for too many
// members, with its digest known, counts as arrived.
func TestRosterReadyDroppedRosterCounts(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after TopicDigests but before the dropped Roster")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, testMemberList(maxInboundMembers+1)...))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the Roster was dropped")
		})
	}
}

// TestRosterReadyEmptyIntersection checks that an empty intersection closes the
// channel on the first TopicDigests.
func TestRosterReadyEmptyIntersection(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, []byte("salt-1"))
			flushAll(t, fl)
			ch := r.RosterReady(p)
			mustReadyOpen(t, ch, "before TopicDigests")

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg(nil))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after an empty intersection")
		})
	}
}

// TestRosterReadyLaterDigestsDelays checks that a topic entering the
// intersection through a later peer TopicDigests is waited for until its Roster
// arrives.
func TestRosterReadyLaterDigestsDelays(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the first TopicDigests")

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after a later TopicDigests added a topic")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the first topic's Roster while the entered topic still lacks one")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the entered topic's Roster")
		})
	}
}

// TestRosterReadyLocalJoinDelays checks that a topic entering the intersection
// through a local join is waited for until its Roster arrives.
func TestRosterReadyLocalJoinDelays(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after TopicDigests")

			if err := r.Join("a", "t2"); err != nil {
				t.Fatalf("Join t2: %v", err)
			}
			mustReadyOpen(t, ch, "after the local join entered the intersection")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the first topic's Roster while the joined topic still lacks one")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the joined topic's Roster")
		})
	}
}

// TestRosterReadyLocalLeaveStopsWaiting checks that a topic leaving the
// intersection no longer delays the channel.
func TestRosterReadyLocalLeaveStopsWaiting(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after one of two topics' Roster")

			if err := r.Leave("a", "t2"); err != nil {
				t.Fatalf("Leave t2: %v", err)
			}
			mustReadyClosed(t, ch, "after the unrostered topic left the intersection")
		})
	}
}

// TestRosterReadyStaysClosed checks that later frames and membership changes
// leave a closed channel closed.
func TestRosterReadyStaysClosed(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the intersection was fully rostered")

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after a later TopicDigests added a topic")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after a later Roster")

			if err := r.Leave("a", "t1"); err != nil {
				t.Fatalf("Leave t1: %v", err)
			}
			mustReadyClosed(t, ch, "after a local leave")

			if err := r.Join("a", "t1"); err != nil {
				t.Fatalf("Join t1: %v", err)
			}
			mustReadyClosed(t, ch, "after a local join")
		})
	}
}

// TestRosterReadyNewLinkHasItsOwnChannel checks that a later link's channel is a
// different one and that the down link's channel stays open.
func TestRosterReadyNewLinkHasItsOwnChannel(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, []byte("salt-1"))
			flushAll(t, fl)
			ch1 := r.RosterReady(p)
			mustReadyOpen(t, ch1, "the first link's channel")

			fl.down(p)
			flushAll(t, fl)

			salt2 := []byte("salt-2")
			fl.up(p, salt2)
			flushAll(t, fl)
			ch2 := r.RosterReady(p)
			mustReadyOpen(t, ch2, "the second link's channel")
			if ch1 == ch2 {
				t.Fatal("the second link returned the first link's channel")
			}

			d1 := digest(salt2, p, "t1")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch2, "the second link's channel after its exchange")
			mustReadyOpen(t, ch1, "the first link's channel after the second link closed")
		})
	}
}

// TestRosterReadySecondOnUpWithoutDown checks that a second establishment
// notification without a teardown starts a new link whose channel is its own.
func TestRosterReadySecondOnUpWithoutDown(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt1 := []byte("salt-1")
			salt2 := []byte("salt-2")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, salt1)
			flushAll(t, fl)
			ch1 := r.RosterReady(p)
			d1 := digest(salt1, p, "t1")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch1, "the first link's channel")

			fl.up(p, salt2)
			flushAll(t, fl)
			ch2 := r.RosterReady(p)
			mustReadyOpen(t, ch2, "the second link's channel")
			if ch1 == ch2 {
				t.Fatal("the second establishment returned the first link's channel")
			}
			mustReadyClosed(t, ch1, "the first link's channel after the second establishment")

			d1b := digest(salt2, p, "t1")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1b}))
			flushAll(t, fl)
			mustReadyOpen(t, ch2, "the second link's channel before its Roster")
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1b, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch2, "the second link's channel after its exchange")
		})
	}
}

// TestRosterReadySecondOnUpBeforeExchange checks that an establishment
// notification that arrives while the first link's channel is still open leaves
// that channel open: it belongs to the link that is already gone.
func TestRosterReadySecondOnUpBeforeExchange(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

			fl.up(p, []byte("salt-1"))
			flushAll(t, fl)
			ch1 := r.RosterReady(p)
			mustReadyOpen(t, ch1, "the first link's channel before its exchange")

			fl.up(p, []byte("salt-2"))
			flushAll(t, fl)
			ch2 := r.RosterReady(p)
			if ch1 == ch2 {
				t.Fatal("the second establishment returned the first link's channel")
			}
			mustReadyOpen(t, ch1, "the first link's channel after the second establishment")
			mustReadyOpen(t, ch2, "the second link's channel")
		})
	}
}

// TestRosterReadyDroppedDigestsStaysOpen checks that a TopicDigests frame
// dropped before it is accepted leaves the link's channel open for a later one.
func TestRosterReadyDroppedDigestsStaysOpen(t *testing.T) {
	cases := []struct {
		name   string
		inject func(fl *fakeLink, p link.Fingerprint)
	}{
		{"decode", func(fl *fakeLink, p link.Fingerprint) {
			injectRaw(fl, p, uint32(topicpb.KindTopicDigests), []byte{0xff})
		}},
		{"too_many_digests", func(fl *fakeLink, p link.Fingerprint) {
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg(make([][32]byte, maxInboundDigests+1)))
		}},
		{"digest_length", func(fl *fakeLink, p link.Fingerprint) {
			fl.inject(p, topicpb.KindTopicDigests, &topicpb.TopicDigests{Digests: [][]byte{make([]byte, 31)}})
		}},
	}
	for _, tc := range cases {
		for _, retain := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/retain=%v", tc.name, retain), func(t *testing.T) {
				p := fakeLinkFingerprint(2)
				salt := []byte("salt-1")
				fl := newFakeLink(t, fakeLinkFingerprint(1))
				r := newReadyRegistry(t, fl, retain)
				seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1")

				fl.up(p, salt)
				flushAll(t, fl)
				ch := r.RosterReady(p)
				mustReadyOpen(t, ch, "before a dropped TopicDigests")

				tc.inject(fl, p)
				flushAll(t, fl)
				mustReadyOpen(t, ch, "after a dropped TopicDigests")

				d1 := digest(salt, p, "t1")
				fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
				fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
				flushAll(t, fl)
				mustReadyClosed(t, ch, "after a later valid TopicDigests and its Roster")
			})
		}
	}
}

// TestRosterReadyPeerRosterFullDropped checks that a Roster dropped for the
// peer-wide cap counts as arrived for the channel; while retention is on it
// also deletes that topic's retained entries.
func TestRosterReadyPeerRosterFullDropped(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			s1 := []byte("salt-1")
			s2 := []byte("salt-2")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r, buf := newReadyRegistryWithLog(t, fl, retain)
			topics := []string{"t1", "t2", "t3", "t4", "t5"}
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, topics...)

			fl.up(p, s1)
			flushAll(t, fl)
			d5 := digest(s1, p, "t5")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d5}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d5, Member{Name: "kept", Ref: "eeeeee"}))
			flushAll(t, fl)

			fl.down(p)
			flushAll(t, fl)
			fl.up(p, s2)
			flushAll(t, fl)
			ch := r.RosterReady(p)
			mustReadyOpen(t, ch, "before TopicDigests")

			digests2 := make([][32]byte, len(topics))
			for i := range topics {
				digests2[i] = digest(s2, p, topics[i])
			}
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg(digests2))
			flushAll(t, fl)
			if retain {
				retainMustVisible(t, r, "a", retainRef(p, "eeeeee"), "t5")
			}

			for i := 0; i < 3; i++ {
				fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests2[i], retainMemberListFrom(i*maxInboundMembers, maxInboundMembers)...))
				flushAll(t, fl)
			}
			// Two more entries leave room for the retained topic and still push
			// the next Roster over the peer-wide cap.
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests2[3], retainMemberListFrom(3*maxInboundMembers, 2)...))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "before the dropped Roster")
			if retain {
				retainMustVisible(t, r, "a", retainRef(p, "eeeeee"), "t5")
			}

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, digests2[4], retainMemberListFrom(4*maxInboundMembers, maxInboundMembers)...))
			flushAll(t, fl)

			mustReadyClosed(t, ch, "after the Roster dropped by the peer-wide cap")
			if retain {
				retainMustNotVisible(t, r, "a", retainRef(p, "eeeeee"))
				r.mu.RLock()
				_, kept := r.retained[p]["t5"]
				r.mu.RUnlock()
				if kept {
					t.Fatal("the retained entries of t5 were not deleted with the dropped Roster")
				}
			}
			if logs := buf.String(); !strings.Contains(logs, `"reason":"peer_roster_full"`) {
				t.Fatalf("log has no reason=peer_roster_full: %s", logs)
			}
		})
	}
}

// TestRosterReadyDigestLeaveDropsRostered checks that a digest leaving the
// intersection loses its arrived mark, so re-entering it waits for a new
// Roster.
func TestRosterReadyDigestLeaveDropsRostered(t *testing.T) {
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			p := fakeLinkFingerprint(2)
			salt := []byte("salt-1")
			fl := newFakeLink(t, fakeLinkFingerprint(1))
			r := newReadyRegistry(t, fl, retain)
			seedLocal(t, r, "a", Member{Name: "api", Ref: "aaaaaa", Status: "idle"}, "t1", "t2")

			fl.up(p, salt)
			flushAll(t, fl)
			ch := r.RosterReady(p)

			d1 := digest(salt, p, "t1")
			d2 := digest(salt, p, "t2")
			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "cccccc"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after one topic's Roster while the other lacks one")

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1}))
			flushAll(t, fl)

			fl.inject(p, topicpb.KindTopicDigests, digestsMsg([][32]byte{d1, d2}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the topic re-entered without a new Roster")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d1, Member{Name: "one", Ref: "bbbbbb"}))
			flushAll(t, fl)
			mustReadyOpen(t, ch, "after the other topic's Roster while the re-entered one lacks a new one")

			fl.inject(p, topicpb.KindRoster, retainRosterMsg(t, d2, Member{Name: "two", Ref: "dddddd"}))
			flushAll(t, fl)
			mustReadyClosed(t, ch, "after the re-entered topic's new Roster")
		})
	}
}

const eventTimeout = 30 * time.Second

type wlEndpoint struct {
	r *Registry
	l *fakeLink
}

func wlNewEndpoint(t *testing.T, self link.Fingerprint) *wlEndpoint {
	t.Helper()
	l := newFakeLink(t, self)
	return &wlEndpoint{r: New(l, Options{Self: self}), l: l}
}

func (e *wlEndpoint) introduce(t *testing.T, id AgentID, name, ref string) {
	t.Helper()
	e.r.AgentChanged(id, Member{Name: name, Ref: ref, Status: "idle"})
}

func (e *wlEndpoint) join(t *testing.T, id AgentID, name string) {
	t.Helper()
	if err := e.r.Join(id, name); err != nil {
		t.Fatalf("Join(%q, %q): %v", id, name, err)
	}
}

func wlMember(id, name, ref string) Member {
	return Member{Name: name, Ref: ref, Status: "idle", ID: id}
}

func wlCheckMembers(t *testing.T, what string, got, want []Member) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %+v, want %+v", what, got, want)
	}
}

func wlCheckVisibleAgents(t *testing.T, what string, got, want []VisibleAgent) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %+v, want %+v", what, got, want)
	}
}

func wlHasMember(ms []Member, name string) bool {
	for _, m := range ms {
		if m.Name == name {
			return true
		}
	}
	return false
}

func wlCheckNoSecretRoster(t *testing.T, frames []fakeFrame, d [32]byte) {
	t.Helper()
	for i, f := range frames {
		var got []byte
		switch f.Kind {
		case topicpb.KindRoster:
			got = decodeRoster(t, f).Digest
		case topicpb.KindRosterDelta:
			got = decodeDelta(t, f).Digest
		default:
			continue
		}
		if bytes.Equal(got, d[:]) {
			t.Fatalf("frame %d (kind %d) carries the private topic's roster", i, f.Kind)
		}
	}
}

// TestWalkthrough checks the digest exchange, a new membership and a disconnect
// between two linked Brokers.
func TestWalkthrough(t *testing.T) {
	const (
		repo   = "github.com/org/repo"
		secret = "secret-x"
	)
	salt := []byte("walkthrough-salt")

	a := wlNewEndpoint(t, fakeLinkFingerprint(1))
	b := wlNewEndpoint(t, fakeLinkFingerprint(2))

	apiWorker := testAgentID("aa0001")
	frontend := testAgentID("ff0001")
	dbWorker := testAgentID("dd0001")

	a.introduce(t, apiWorker, "api-worker", "aa0001")
	a.join(t, apiWorker, repo)
	a.join(t, apiWorker, secret)
	b.introduce(t, frontend, "frontend", "ff0001")
	b.join(t, frontend, repo)

	connect(a.l, b.l, salt)
	flushAll(t, a.l, b.l)

	node := AgentRef{Peer: b.l.self, Ref: "ff0001"}
	wlCheckVisibleAgents(t, "A.VisibleAgents(api-worker)", a.r.VisibleAgents(apiWorker), []VisibleAgent{{
		Agent:  node,
		Member: wlMember(string(frontend), "frontend", "ff0001"),
		Shared: []string{repo},
	}})
	wlCheckMembers(t, "B.RemoteMembers(A)", b.r.RemoteMembers(a.l.self), []Member{
		wlMember(string(apiWorker), "api-worker", "aa0001"),
	})

	wlCheckNoSecretRoster(t, a.l.sentFrames(b.l.self), digest(salt, a.l.self, secret))
	for i, f := range a.l.sentFrames(b.l.self) {
		if bytes.Contains(f.Payload, []byte(secret)) {
			t.Fatalf("frame %d sent to B contains the private topic name", i)
		}
	}

	b.introduce(t, dbWorker, "db-worker", "dd0001")
	b.join(t, dbWorker, secret)
	flushAll(t, a.l, b.l)

	wlCheckMembers(t, "A.RemoteMembers(B)", a.r.RemoteMembers(b.l.self), []Member{
		wlMember(string(dbWorker), "db-worker", "dd0001"),
		wlMember(string(frontend), "frontend", "ff0001"),
	})
	wlCheckVisibleAgents(t, "B.VisibleAgents(db-worker)", b.r.VisibleAgents(dbWorker), []VisibleAgent{{
		Agent:  AgentRef{Peer: a.l.self, Ref: "aa0001"},
		Member: wlMember(string(apiWorker), "api-worker", "aa0001"),
		Shared: []string{secret},
	}})

	disconnect(a.l, b.l)
	flushAll(t, a.l, b.l)

	wlCheckMembers(t, "A.RemoteMembers(B) after disconnect", a.r.RemoteMembers(b.l.self), nil)
	wlCheckMembers(t, "B.RemoteMembers(A) after disconnect", b.r.RemoteMembers(a.l.self), nil)
	wlCheckVisibleAgents(t, "A.VisibleAgents(api-worker) after disconnect", a.r.VisibleAgents(apiWorker), nil)
}

// TestJoinNewNameNoApproval checks that joining a topic nobody has used succeeds
// and that two agents in the same new name see each other on one Broker and
// across Brokers.
func TestJoinNewNameNoApproval(t *testing.T) {
	const name = "never-used-before"

	a := wlNewEndpoint(t, fakeLinkFingerprint(1))
	b := wlNewEndpoint(t, fakeLinkFingerprint(2))
	connect(a.l, b.l, []byte("salt"))
	flushAll(t, a.l, b.l)

	alpha := testAgentID("a10002")
	bravo := testAgentID("b10002")
	charlie := testAgentID("c10002")

	a.introduce(t, alpha, "alpha", "a10002")
	if err := a.r.Join(alpha, name); err != nil {
		t.Fatalf("Join(%q, %q) on an unused name: %v", alpha, name, err)
	}
	a.introduce(t, bravo, "bravo", "b10002")
	a.join(t, bravo, name)

	shared, ok := a.r.Visible(alpha, AgentRef{ID: bravo})
	if !ok || !reflect.DeepEqual(shared, []string{name}) {
		t.Fatalf("A.Visible(alpha, {ID: bravo}) = (%v, %v), want ([%s], true)", shared, ok, name)
	}

	b.introduce(t, charlie, "charlie", "c10002")
	b.join(t, charlie, name)
	flushAll(t, a.l, b.l)

	if _, ok := a.r.Visible(alpha, AgentRef{Peer: b.l.self, Ref: "c10002"}); !ok {
		t.Fatal("alpha does not see charlie across brokers after both joined the new name")
	}
	if _, ok := b.r.Visible(charlie, AgentRef{Peer: a.l.self, Ref: "a10002"}); !ok {
		t.Fatal("charlie does not see alpha across brokers after both joined the new name")
	}
}

// TestLeaveAcrossBrokers checks that an agent that leaves a topic stops being
// visible and that the peer's view follows the remaining members.
func TestLeaveAcrossBrokers(t *testing.T) {
	const name = "t1"

	a := wlNewEndpoint(t, fakeLinkFingerprint(1))
	b := wlNewEndpoint(t, fakeLinkFingerprint(2))

	alpha := testAgentID("a10002")
	bravo := testAgentID("b10002")
	charlie := testAgentID("c10002")

	a.introduce(t, alpha, "alpha", "a10002")
	a.join(t, alpha, name)
	a.introduce(t, bravo, "bravo", "b10002")
	a.join(t, bravo, name)
	b.introduce(t, charlie, "charlie", "c10002")
	b.join(t, charlie, name)

	connect(a.l, b.l, []byte("salt"))
	flushAll(t, a.l, b.l)

	if err := a.r.Leave(alpha, name); err != nil {
		t.Fatalf("Leave(%q, %q): %v", alpha, name, err)
	}
	flushAll(t, a.l, b.l)

	if _, ok := a.r.Visible(alpha, AgentRef{ID: bravo}); ok {
		t.Fatal("alpha still sees bravo after leaving the only shared topic")
	}
	wlCheckMembers(t, "B.RemoteMembers(A) after alpha left", b.r.RemoteMembers(a.l.self), []Member{
		wlMember(string(bravo), "bravo", "b10002"),
	})

	if err := a.r.Leave(bravo, name); err != nil {
		t.Fatalf("Leave(%q, %q): %v", bravo, name, err)
	}
	flushAll(t, a.l, b.l)

	wlCheckMembers(t, "B.RemoteMembers(A) after both left", b.r.RemoteMembers(a.l.self), nil)
}

// TestLeaveAllAcrossBrokers checks that leaving everything removes every
// membership and the agent's information while the peer still sees the other
// agents.
func TestLeaveAllAcrossBrokers(t *testing.T) {
	const (
		t1 = "t1"
		t2 = "t2"
	)

	a := wlNewEndpoint(t, fakeLinkFingerprint(1))
	b := wlNewEndpoint(t, fakeLinkFingerprint(2))

	alpha := testAgentID("a10002")
	bravo := testAgentID("b10002")
	charlie := testAgentID("c10002")

	a.introduce(t, alpha, "alpha", "a10002")
	a.join(t, alpha, t1)
	a.join(t, alpha, t2)
	a.introduce(t, bravo, "bravo", "b10002")
	a.join(t, bravo, t2)
	b.introduce(t, charlie, "charlie", "c10002")
	b.join(t, charlie, t1)
	b.join(t, charlie, t2)

	connect(a.l, b.l, []byte("salt"))
	flushAll(t, a.l, b.l)

	a.r.LeaveAll(alpha)
	flushAll(t, a.l, b.l)

	got := b.r.RemoteMembers(a.l.self)
	if wlHasMember(got, "alpha") {
		t.Fatalf("B still sees alpha after LeaveAll: %+v", got)
	}
	wlCheckMembers(t, "B.RemoteMembers(A) after LeaveAll(alpha)", got, []Member{
		wlMember(string(bravo), "bravo", "b10002"),
	})
	if topics := a.r.TopicsOf(alpha); topics != nil {
		t.Fatalf("A.TopicsOf(alpha) = %v after LeaveAll, want nil", topics)
	}
}

// TestAgentChangedAcrossBrokers checks that a rename and the eventual clearing of
// the previous name reach the peer's roster.
func TestAgentChangedAcrossBrokers(t *testing.T) {
	const name = "t1"

	a := wlNewEndpoint(t, fakeLinkFingerprint(1))
	b := wlNewEndpoint(t, fakeLinkFingerprint(2))

	alpha := testAgentID("aa0001")
	charlie := testAgentID("c10002")

	a.introduce(t, alpha, "api-worker", "aa0001")
	a.join(t, alpha, name)
	b.introduce(t, charlie, "charlie", "c10002")
	b.join(t, charlie, name)

	connect(a.l, b.l, []byte("salt"))
	flushAll(t, a.l, b.l)

	a.r.AgentChanged(alpha, Member{Name: "api-v2", Ref: "aa0001", Status: "busy", PrevName: "api-worker"})
	flushAll(t, a.l, b.l)

	wlCheckMembers(t, "B.RemoteMembers(A) after rename", b.r.RemoteMembers(a.l.self), []Member{{
		Name:     "api-v2",
		Ref:      "aa0001",
		Status:   "busy",
		PrevName: "api-worker",
		ID:       string(alpha),
	}})

	a.r.AgentChanged(alpha, Member{Name: "api-v2", Ref: "aa0001", Status: "busy"})
	flushAll(t, a.l, b.l)

	wlCheckMembers(t, "B.RemoteMembers(A) after clearing the previous name", b.r.RemoteMembers(a.l.self), []Member{{
		Name:   "api-v2",
		Ref:    "aa0001",
		Status: "busy",
		ID:     string(alpha),
	}})
}

// TestDeltaOnlyToSharingPeersAcrossBrokers checks that with three Brokers a
// change on A reaches only the peer that shares the affected topic.
func TestDeltaOnlyToSharingPeersAcrossBrokers(t *testing.T) {
	a := wlNewEndpoint(t, fakeLinkFingerprint(1))
	b := wlNewEndpoint(t, fakeLinkFingerprint(2))
	c := wlNewEndpoint(t, fakeLinkFingerprint(3))

	alpha := testAgentID("a10002")
	bravo := testAgentID("b10002")
	charlie := testAgentID("c10002")
	delta := testAgentID("d10002")

	a.introduce(t, alpha, "alpha", "a10002")
	a.join(t, alpha, "t1")
	a.introduce(t, bravo, "bravo", "b10002")
	a.join(t, bravo, "t1")
	b.introduce(t, charlie, "charlie", "c10002")
	b.join(t, charlie, "t1")
	c.introduce(t, delta, "delta", "d10002")
	c.join(t, delta, "t2")

	connect(a.l, b.l, []byte("salt-ab"))
	connect(a.l, c.l, []byte("salt-ac"))
	flushAll(t, a.l, b.l, c.l)

	wlCheckMembers(t, "C.RemoteMembers(A) before the change", c.r.RemoteMembers(a.l.self), nil)

	a.l.clearSent(b.l.self)
	a.l.clearSent(c.l.self)

	a.r.AgentChanged(alpha, Member{Name: "alpha", Ref: "a10002", Status: "busy"})
	flushAll(t, a.l, b.l, c.l)

	toB := a.l.sentFrames(b.l.self)
	if len(toB) != 1 || toB[0].Kind != topicpb.KindRosterDelta {
		t.Fatalf("A sent %d frames to B, want one RosterDelta", len(toB))
	}
	if got := a.l.sentFrames(c.l.self); len(got) != 0 {
		t.Fatalf("A sent %d frames to C, want none", len(got))
	}
	wlCheckMembers(t, "C.RemoteMembers(A) after the change", c.r.RemoteMembers(a.l.self), nil)
}
