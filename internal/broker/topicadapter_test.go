package broker

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/topic"
	"github.com/wangzw/peers/internal/topic/topicpb"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

type nopTopicTransport struct{}

var _ topic.Transport = nopTopicTransport{}

func (nopTopicTransport) SendLatest(link.Fingerprint, link.Frame) error { return nil }

func (nopTopicTransport) SendLatestKey(link.Fingerprint, string, link.Frame) (bool, error) {
	return false, nil
}

func (nopTopicTransport) HandleState(link.FrameKind, func(link.Fingerprint, link.Frame)) {}

func (nopTopicTransport) Subscribe(func(link.Fingerprint, []byte), func(link.Fingerprint)) {}

// TestTopicRegistryErrorMapsTopicLimit checks that the topic package's limit
// sentinel maps to the broker's quota sentinel.
func TestTopicRegistryErrorMapsTopicLimit(t *testing.T) {
	err := topicRegistryError(fmt.Errorf("registry: %w", topic.ErrTopicLimit))
	if !errors.Is(err, ErrTopicQuotaExceeded) {
		t.Fatalf("topicRegistryError(ErrTopicLimit) = %v, want ErrTopicQuotaExceeded", err)
	}
}

// TestMemberNameLimitsAgree checks that topic.MaxMemberNameBytes and
// envelope.MaxNameBytes stay equal.
func TestMemberNameLimitsAgree(t *testing.T) {
	if topic.MaxMemberNameBytes != envelope.MaxNameBytes {
		t.Fatalf("topic.MaxMemberNameBytes = %d, envelope.MaxNameBytes = %d",
			topic.MaxMemberNameBytes, envelope.MaxNameBytes)
	}
}

// TestTopicNameRulesMatch checks that the Broker rejects the same topic names
// as topic.ValidateName.
func TestTopicNameRulesMatch(t *testing.T) {
	tb := newTestBroker(t)
	id, _ := registerTopicAgent(t, tb, "namer")
	ctx := topicCallContext(t)
	direct := regCallerContext(uint32(os.Geteuid()))

	names := []struct {
		name string
		wire bool // false when proto3 refuses the name while the client marshals
	}{
		{"", true},
		{"a", true},
		{strings.Repeat("a", 256), true},
		{strings.Repeat("a", 257), true},
		{"a\x00", true},
		{"a\u0085", true},
		{"\xff", false},
		{"hello world 🚀", true},
	}
	for _, tc := range names {
		wantInvalid := topic.ValidateName(tc.name) != nil
		if !tc.wire {
			if !wantInvalid {
				t.Fatalf("%q must stay in the invalid set for the in-process path", tc.name)
			}
			_, err := tb.b.JoinTopic(direct, &localpb.JoinTopicRequest{AgentId: id, Name: tc.name})
			if got := status.Code(err); got != codes.InvalidArgument {
				t.Fatalf("JoinTopic(%q) in process = %v, want InvalidArgument", tc.name, err)
			}
			continue
		}

		_, err := tb.client.JoinTopic(ctx, &localpb.JoinTopicRequest{AgentId: id, Name: tc.name})
		if wantInvalid {
			code, wire, _ := topicErrorDetail(t, err)
			if code != codes.InvalidArgument || wire != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				t.Fatalf("JoinTopic(%q) = %v/%v, want InvalidArgument/INVALID_ARGUMENT", tc.name, code, wire)
			}
		} else if err != nil {
			t.Fatalf("JoinTopic(%q) = %v, want success", tc.name, err)
		}

		_, err = tb.client.LeaveTopic(ctx, &localpb.LeaveTopicRequest{AgentId: id, Name: tc.name})
		if wantInvalid {
			code, wire, _ := topicErrorDetail(t, err)
			if code != codes.InvalidArgument || wire != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				t.Fatalf("LeaveTopic(%q) = %v/%v, want InvalidArgument/INVALID_ARGUMENT", tc.name, code, wire)
			}
		} else if err != nil {
			t.Fatalf("LeaveTopic(%q) = %v, want success", tc.name, err)
		}
	}
}

// TestTopicAdapterJoinLeave checks that the adapter forwards memberships,
// roster entries and errors between the Broker's and the registry's types.
func TestTopicAdapterJoinLeave(t *testing.T) {
	r := topic.New(nopTopicTransport{}, topic.Options{Self: link.Fingerprint{1}})
	table := NewTopicTable(r)

	table.AgentChanged("ag1", Member{Name: "worker", Ref: "ref1", Status: "idle"})
	table.AgentChanged("ag2", Member{Name: "front", PrevName: "old", Ref: "ref2", Status: "busy", Account: "bob", RefRequired: true})
	for _, agent := range []AgentID{"ag1", "ag2"} {
		if err := table.Join(agent, "t1"); err != nil {
			t.Fatalf("Join(%s, t1): %v", agent, err)
		}
	}
	if got, want := table.TopicsOf("ag1"), r.TopicsOf(topic.AgentID("ag1")); !slices.Equal(got, want) {
		t.Fatalf("TopicsOf(ag1) = %v, want %v", got, want)
	}
	if got, want := table.TopicsOf("ag1"), []string{"t1"}; !slices.Equal(got, want) {
		t.Fatalf("TopicsOf(ag1) = %v, want %v", got, want)
	}

	if err := table.Join("ag1", ""); !errors.Is(err, ErrInvalidTopicName) {
		t.Fatalf("Join with an empty name = %v, want ErrInvalidTopicName", err)
	}
	if err := table.Join("ghost", "t1"); !errors.Is(err, ErrUnknownAgent) {
		t.Fatalf("Join for an unknown agent = %v, want ErrUnknownAgent", err)
	}

	shared, ok := table.Visible("ag1", VisibleAgent{Local: "ag2"})
	if !ok || !slices.Equal(shared, []string{"t1"}) {
		t.Fatalf("Visible(ag1, ag2) = %v/%v, want [t1]/true", shared, ok)
	}
	if _, ok := table.Visible("ag1", VisibleAgent{Peer: [32]byte{1}, Member: Member{Ref: "ref2"}}); ok {
		t.Fatal("Visible against a peer with no link state reported a match")
	}
	if got := table.RemoteMembers([32]byte{1}); len(got) != 0 {
		t.Fatalf("RemoteMembers of an unconnected peer = %v, want none", got)
	}

	visible := table.VisibleAgents("ag1")
	if len(visible) != 1 {
		t.Fatalf("VisibleAgents(ag1) = %v, want one entry", visible)
	}
	got := visible[0]
	if got.Local != "ag2" || got.Peer != ([32]byte{}) {
		t.Fatalf("VisibleAgents(ag1)[0] = Local %q Peer %x, want ag2 and no peer", got.Local, got.Peer)
	}
	want := Member{Name: "front", Ref: "ref2", Status: "busy", PrevName: "old", Account: "bob", RefRequired: true, ID: "ag2"}
	if got.Member != want {
		t.Fatalf("VisibleAgents(ag1)[0].Member = %+v, want %+v", got.Member, want)
	}
	if !slices.Equal(got.Shared, []string{"t1"}) {
		t.Fatalf("VisibleAgents(ag1)[0].Shared = %v, want [t1]", got.Shared)
	}

	if err := table.Leave("ag1", "t1"); err != nil {
		t.Fatalf("Leave(ag1, t1): %v", err)
	}
	if got := table.TopicsOf("ag1"); len(got) != 0 {
		t.Fatalf("TopicsOf(ag1) after Leave = %v, want none", got)
	}
	table.LeaveAll("ag2")
	if err := table.Join("ag2", "t1"); !errors.Is(err, ErrUnknownAgent) {
		t.Fatalf("Join after LeaveAll = %v, want ErrUnknownAgent", err)
	}
}

// tableTransport is a topic.Transport a test drives directly: it records the
// handlers and callbacks topic.New registers and lets the test deliver a link
// establishment, a teardown and state frames.
type tableTransport struct {
	mu       sync.Mutex
	handlers map[link.FrameKind]func(link.Fingerprint, link.Frame)
	onUp     func(link.Fingerprint, []byte)
	onDown   func(link.Fingerprint)
}

func newTableTransport() *tableTransport {
	return &tableTransport{handlers: make(map[link.FrameKind]func(link.Fingerprint, link.Frame))}
}

func (t *tableTransport) SendLatest(link.Fingerprint, link.Frame) error { return nil }

func (t *tableTransport) SendLatestKey(link.Fingerprint, string, link.Frame) (bool, error) {
	return false, nil
}

func (t *tableTransport) HandleState(kind link.FrameKind, h func(link.Fingerprint, link.Frame)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handlers[kind] = h
}

func (t *tableTransport) Subscribe(onUp func(link.Fingerprint, []byte), onDown func(link.Fingerprint)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.onUp, t.onDown = onUp, onDown
}

func (t *tableTransport) up(peer link.Fingerprint, salt []byte) {
	t.mu.Lock()
	fn := t.onUp
	t.mu.Unlock()
	fn(peer, salt)
}

func (t *tableTransport) down(peer link.Fingerprint) {
	t.mu.Lock()
	fn := t.onDown
	t.mu.Unlock()
	fn(peer)
}

func (t *tableTransport) inject(peer link.Fingerprint, kind link.FrameKind, m proto.Message) {
	b, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	t.mu.Lock()
	h := t.handlers[kind]
	t.mu.Unlock()
	h(peer, link.Frame{Kind: kind, Payload: b})
}

// tableDigest mirrors topic's digest of a link salt, a sender and a topic name.
func tableDigest(salt []byte, sender link.Fingerprint, name string) [32]byte {
	buf := make([]byte, 0, len(salt)+len(sender)+len(name))
	buf = append(buf, salt...)
	buf = append(buf, sender[:]...)
	buf = append(buf, name...)
	return sha256.Sum256(buf)
}

// TestTopicTableForwardsRosterReadyAndDiscard checks that the adapter forwards
// the retained-roster calls to the registry: RosterReady follows the link, and
// DiscardRetained deletes the retained roster the reads were serving from.
func TestTopicTableForwardsRosterReadyAndDiscard(t *testing.T) {
	tr := newTableTransport()
	reg := topic.New(tr, topic.Options{Self: link.Fingerprint{1}, RetainOnDown: true})
	table := topicTable{r: reg}
	peer := link.Fingerprint{2}

	if ready := table.RosterReady(peer); ready != nil {
		t.Fatal("RosterReady for a peer with no link returned a channel, want nil")
	}
	if table.HasRetainedRoster(peer) {
		t.Fatal("HasRetainedRoster for a peer with no link = true, want false")
	}

	reg.AgentChanged(topic.AgentID("a"), topic.Member{Name: "api", Ref: "aaaaaa", Status: "idle"})
	if err := reg.Join(topic.AgentID("a"), "t1"); err != nil {
		t.Fatalf("Join: %v", err)
	}
	salt := []byte("salt-1")
	tr.up(peer, salt)
	if ready := table.RosterReady(peer); ready == nil {
		t.Fatal("RosterReady for an established link returned nil, want a channel")
	}
	d1 := tableDigest(salt, peer, "t1")
	tr.inject(peer, topicpb.KindTopicDigests, &topicpb.TopicDigests{Digests: [][]byte{d1[:]}})
	tr.inject(peer, topicpb.KindRoster, &topicpb.Roster{
		Digest:  d1[:],
		Members: []*topicpb.Member{{Name: "frontend", Ref: "bbbbbb", Status: 1, Id: "bbbbbb" + strings.Repeat("0", 58)}},
	})
	tr.down(peer)

	if got := table.RemoteMembers(peer); len(got) != 1 || got[0].Ref != "bbbbbb" {
		t.Fatalf("RemoteMembers before DiscardRetained = %+v, want the retained entry", got)
	}
	if !table.HasRetainedRoster(peer) {
		t.Fatal("HasRetainedRoster before DiscardRetained = false, want true")
	}

	table.DiscardRetained(peer)
	if table.HasRetainedRoster(peer) {
		t.Fatal("HasRetainedRoster after DiscardRetained = true, want false")
	}

	if got := table.RemoteMembers(peer); got != nil {
		t.Fatalf("RemoteMembers after DiscardRetained = %+v, want nil", got)
	}
	if got := table.VisibleAgents("a"); got != nil {
		t.Fatalf("VisibleAgents after DiscardRetained = %+v, want nil", got)
	}
}
