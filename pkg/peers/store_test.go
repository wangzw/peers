package peers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// recordingStore is an in-memory Store that records every call in order and
// notices when two calls overlap.
type recordingStore struct {
	mu sync.Mutex

	load      func() ([]Topic, error)
	saveErr   error
	appendErr error
	onLoad    func()
	delay     time.Duration
	// notify, when set, receives the kind of each call as it starts, so a test
	// can interleave two Store calls and watch whether they overlap.
	notify chan string

	loads       int
	saves       [][]Topic
	records     []Record
	events      []string
	busy        bool
	overlap     bool
	canceledCtx bool
}

func (s *recordingStore) enter() {
	s.mu.Lock()
	if s.busy {
		s.overlap = true
	}
	s.busy = true
	s.mu.Unlock()
}

func (s *recordingStore) leave() {
	s.mu.Lock()
	s.busy = false
	s.mu.Unlock()
}

func (s *recordingStore) signal(kind string) {
	if s.notify == nil {
		return
	}
	select {
	case s.notify <- kind:
	default:
	}
}

// note appends an event from outside a Store call, so a test can order a
// callback against the Store's calls.
func (s *recordingStore) note(event string) {
	s.mu.Lock()
	s.events = append(s.events, event)
	s.mu.Unlock()
}

func (s *recordingStore) LoadTopics(ctx context.Context) ([]Topic, error) {
	s.enter()
	defer s.leave()
	s.signal("load")
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	s.mu.Lock()
	s.loads++
	s.events = append(s.events, "load")
	onLoad := s.onLoad
	s.mu.Unlock()
	if onLoad != nil {
		onLoad()
	}
	if s.load != nil {
		return s.load()
	}
	return nil, nil
}

func (s *recordingStore) SaveTopics(ctx context.Context, topics []Topic) error {
	s.enter()
	defer s.leave()
	s.signal("save")
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saves = append(s.saves, topicCopy(topics))
	s.events = append(s.events, "save:"+strings.Join(topicNames(topics), ","))
	if ctx.Err() != nil {
		s.canceledCtx = true
	}
	return s.saveErr
}

func (s *recordingStore) AppendRecord(ctx context.Context, r Record) error {
	s.enter()
	defer s.leave()
	s.signal("record")
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, r)
	s.events = append(s.events, "record:"+r.Peer)
	if ctx.Err() != nil {
		s.canceledCtx = true
	}
	return s.appendErr
}

func (s *recordingStore) snapshot() (loads int, saves [][]Topic, records []Record, events []string, overlap, canceled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loads, append([][]Topic(nil), s.saves...), append([]Record(nil), s.records...),
		append([]string(nil), s.events...), s.overlap, s.canceledCtx
}

// registeredAgentWithStore registers an agent configured by o on the fake
// Broker, completes its registration and returns the agent with its stream.
func registeredAgentWithStore(t *testing.T, s *peerstest.Server, o AgentOptions) (*Agent, *peerstest.AgentConn) {
	t.Helper()
	c := newFakeClient(t, s.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, o, h)
	t.Cleanup(r.Close)
	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	return r, conn
}

func joinTopicRequests(s *peerstest.Server) []*localpb.JoinTopicRequest {
	var out []*localpb.JoinTopicRequest
	for _, call := range s.Calls() {
		if call.Method == "JoinTopic" {
			out = append(out, call.Request.(*localpb.JoinTopicRequest))
		}
	}
	return out
}

func recvAgentUp(t *testing.T, conn *peerstest.AgentConn) *localpb.AgentUp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	up, err := conn.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	return up
}

// TestStoreLoadsAndMergesTopics checks that LoadTopics runs once before the
// first registration, that the stored topics take precedence and come first,
// and that the merge is saved once.
func TestStoreLoadsAndMergesTopics(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	store := &recordingStore{load: func() ([]Topic, error) {
		return []Topic{{Name: "stored", Public: true, Description: "the stored one"}}, nil
	}}
	registeredBeforeLoad := false
	store.onLoad = func() {
		for _, call := range srv.Calls() {
			if call.Method == "RegisterAgent" {
				registeredBeforeLoad = true
			}
		}
	}
	c := newFakeClient(t, srv.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Store:    store,
		Topics: []Topic{
			{Name: "option"},
			{Name: "stored", Public: false, Description: "from the options"},
		},
	}, h)
	t.Cleanup(r.Close)
	if err := nextAgent(t, srv).Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	waitUntil(t, "the restoring joins", func() bool { return len(joinTopicRequests(srv)) >= 2 })

	loads, saves, _, _, _, _ := store.snapshot()
	if loads != 1 {
		t.Fatalf("LoadTopics calls = %d, want 1", loads)
	}
	if registeredBeforeLoad {
		t.Fatal("LoadTopics ran after RegisterAgent")
	}
	want := []Topic{{Name: "stored", Public: true, Description: "the stored one"}, {Name: "option"}}
	if len(saves) != 1 || !reflect.DeepEqual(saves[0], want) {
		t.Fatalf("saved topics = %+v, want one save of %+v", saves, want)
	}
	joined := map[string]*localpb.JoinTopicRequest{}
	for _, req := range joinTopicRequests(srv) {
		joined[req.GetName()] = req
	}
	if req := joined["stored"]; req == nil || !req.GetIsPublic() || req.GetDescription() != "the stored one" {
		t.Fatalf("stored topic join = %+v, want the loaded public declaration and description", req)
	}
	if joined["option"] == nil {
		t.Fatal("the option topic was not restored")
	}
}

// TestStoreLoadErrorFailsRegister checks that a failed LoadTopics fails
// Register before any registration.
func TestStoreLoadErrorFailsRegister(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	loadErr := errors.New("the store is unavailable")
	store := &recordingStore{load: func() ([]Topic, error) { return nil, loadErr }}
	c := newFakeClient(t, srv.Path(), fastWait)

	a, err := c.Register(AgentOptions{Name: "bot", StableID: "room-7", Store: store}, &testHandler{})
	if a != nil {
		t.Fatal("Register returned an agent after a failed LoadTopics")
	}
	if !errors.Is(err, loadErr) {
		t.Fatalf("Register error = %v, want it to wrap the load failure", err)
	}
	if len(srv.Calls()) != 0 {
		t.Fatalf("a registration reached the Broker after a failed LoadTopics: %v", srv.Calls())
	}
}

// TestStoreSavesAfterMembershipChanges checks that SaveTopics receives the full
// list after a join and a leave, before OnMembership, and not after a refused
// join.
func TestStoreSavesAfterMembershipChanges(t *testing.T) {
	sock := peerstest.SocketPath(t)
	refuse := false
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			if refuse {
				return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
					Message: "too many topics",
				})
			}
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	store := &recordingStore{}
	var memberships [][]Topic
	c := newFakeClient(t, srv.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Store:    store,
		OnMembership: func(topics []Topic) {
			memberships = append(memberships, topicCopy(topics))
			store.note(membershipEvent)
		},
	}, h)
	t.Cleanup(r.Close)
	if err := nextAgent(t, srv).Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	if _, err := r.Join(context.Background(), Topic{Name: "t1"}); err != nil {
		t.Fatalf("Join: %v", err)
	}
	_, saves, _, events, _, _ := store.snapshot()
	if len(saves) != 1 || !reflect.DeepEqual(saves[0], []Topic{{Name: "t1"}}) {
		t.Fatalf("saves after join = %+v, want one with t1", saves)
	}
	if len(memberships) != 1 || len(memberships[0]) != 1 {
		t.Fatalf("memberships after join = %+v", memberships)
	}
	if got := lastTwo(events); !reflect.DeepEqual(got, []string{"save:t1", "membership"}) {
		t.Fatalf("events after join = %v, want the save before the membership", got)
	}

	if _, err := r.Leave(context.Background(), "t1"); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	_, saves, _, _, _, _ = store.snapshot()
	if len(saves) != 2 || len(saves[1]) != 0 {
		t.Fatalf("saves after leave = %+v, want a second empty save", saves)
	}

	refuse = true
	if _, err := r.Join(context.Background(), Topic{Name: "t2"}); err == nil {
		t.Fatal("Join succeeded against a refusing Broker")
	}
	_, saves, _, _, _, _ = store.snapshot()
	if len(saves) != 2 {
		t.Fatalf("saves after a refused join = %+v, want still two", saves)
	}
}

// membershipEvent is recorded by an OnMembership callback.
const membershipEvent = "membership"

// lastTwo returns the last two events.
func lastTwo(events []string) []string {
	if len(events) < 2 {
		return events
	}
	return events[len(events)-2:]
}

// TestStoreSavesDroppedTopicDuringRestore checks that a topic dropped on a
// definite restore refusal is saved as a removal after OnDropped.
func TestStoreSavesDroppedTopicDuringRestore(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				Message: "no such topic",
			})
		},
	})
	store := &recordingStore{}
	dropped := 0
	c := newFakeClient(t, srv.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Store:    store,
		Topics:   []Topic{{Name: "dropped"}},
		OnDropped: func(string, error) {
			dropped++
			store.note("dropped")
		},
	}, h)
	t.Cleanup(r.Close)
	if err := nextAgent(t, srv).Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	waitUntil(t, "the drop's save", func() bool {
		_, saves, _, _, _, _ := store.snapshot()
		return len(saves) >= 2
	})
	_, saves, _, events, _, _ := store.snapshot()
	if !reflect.DeepEqual(saves[0], []Topic{{Name: "dropped"}}) {
		t.Fatalf("first save = %+v, want the option topic at registration", saves[0])
	}
	if len(saves[1]) != 0 {
		t.Fatalf("second save = %+v, want the drop", saves[1])
	}
	if dropped == 0 {
		t.Fatal("OnDropped was not called")
	}
	seenDrop, seenSave := false, false
	for _, e := range events {
		switch e {
		case "dropped":
			seenDrop = true
		case "save:":
			if seenDrop {
				seenSave = true
			}
		}
	}
	if !seenSave {
		t.Fatalf("events = %v, want the drop before the empty save", events)
	}
}

// TestStoreSerializesConcurrentJoins checks under -race that concurrent joins
// leave the last saved list equal to the final membership and that no two
// Store calls overlap.
func TestStoreSerializesConcurrentJoins(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	store := &recordingStore{delay: time.Millisecond}
	r, _ := registeredAgentWithStore(t, srv, AgentOptions{Name: "bot", StableID: "room-7", Store: store})

	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := r.Join(context.Background(), Topic{Name: fmt.Sprintf("t%d", i)}); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Join: %v", err)
	}

	_, saves, _, _, overlap, _ := store.snapshot()
	if overlap {
		t.Fatal("two Store calls of one agent overlapped")
	}
	last := saves[len(saves)-1]
	var names []string
	for _, tp := range last {
		names = append(names, tp.Name)
	}
	sort.Strings(names)
	var want []string
	for i := 0; i < n; i++ {
		want = append(want, fmt.Sprintf("t%d", i))
	}
	sort.Strings(want)
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("last saved topics = %v, want %v", names, want)
	}
}

// TestStoreSerializesConcurrentSends checks that concurrent sends append their
// records one at a time; without the agent's serialization they overlap.
func TestStoreSerializesConcurrentSends(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	store := &recordingStore{delay: 5 * time.Millisecond}
	r, _ := registeredAgentWithStore(t, srv, AgentOptions{Name: "bot", StableID: "room-7", Store: store})

	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := r.Send(context.Background(), fmt.Sprintf("agent%d@hostB", i), "hello"); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Send: %v", err)
	}

	_, _, records, _, overlap, _ := store.snapshot()
	if overlap {
		t.Fatal("two Store calls of one agent overlapped")
	}
	if len(records) != n {
		t.Fatalf("records = %d, want %d", len(records), n)
	}
}

// TestStoreSerializesDeliveryRecordAgainstSave checks that a delivery's record
// and a join's save of one agent do not overlap; without the agent's
// serialization the save starts while the record is still running.
func TestStoreSerializesDeliveryRecordAgainstSave(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	store := &recordingStore{delay: 25 * time.Millisecond, notify: make(chan string, 8)}
	r, conn := registeredAgentWithStore(t, srv, AgentOptions{Name: "bot", StableID: "room-7", Store: store})
	for len(store.notify) > 0 {
		<-store.notify
	}

	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 1, MessageId: "m1", Sender: "a@b#c", Text: "hi", TimeLimitMs: 5000}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	select {
	case kind := <-store.notify:
		if kind != "record" {
			t.Fatalf("the first Store call is %q, want the delivery's record", kind)
		}
	case <-time.After(testTimeout):
		t.Fatal("the delivery's record did not start")
	}
	if _, err := r.Join(context.Background(), Topic{Name: "t1"}); err != nil {
		t.Fatalf("Join: %v", err)
	}
	if _, _, _, _, overlap, _ := store.snapshot(); overlap {
		t.Fatal("a delivery's record and a save of one agent overlapped")
	}
}

// TestStoreRecordsNoLateOrPanickedDelivery checks that a handler accepting
// after its time limit and a panicking handler append no record and are
// reported uncertain.
func TestStoreRecordsNoLateOrPanickedDelivery(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T) (deliver func(ctx context.Context, m Message) Outcome, release func())
	}{
		{"accepted after the time limit", func(t *testing.T) (func(ctx context.Context, m Message) Outcome, func()) {
			// The handler stays blocked until the test has seen the uncertain
			// report, so nothing here depends on when the dispatcher runs.
			blocked := make(chan struct{})
			finished := make(chan struct{})
			deliver := func(ctx context.Context, _ Message) Outcome {
				<-ctx.Done()
				<-blocked
				close(finished)
				return Accepted
			}
			return deliver, func() {
				close(blocked)
				<-finished
			}
		}},
		{"panicking", func(t *testing.T) (func(ctx context.Context, m Message) Outcome, func()) {
			return func(context.Context, Message) Outcome { panic("boom") }, func() {}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			srv := peerstest.Start(t, sock, peerstest.Handlers{})
			store := &recordingStore{}
			c := newFakeClient(t, srv.Path(), fastWait)
			h := &testHandler{}
			r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7", Store: store}, h)
			t.Cleanup(r.Close)
			conn := nextAgent(t, srv)
			if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

			deliver, release := tc.setup(t)
			h.mu.Lock()
			h.deliver = deliver
			h.mu.Unlock()
			if err := conn.Deliver(&localpb.Delivery{DeliveryId: 1, MessageId: "m1", Sender: "a@b#c", Text: "hi", TimeLimitMs: 1000}); err != nil {
				t.Fatalf("Deliver: %v", err)
			}
			if got := recvAgentUp(t, conn).GetDeliveryReport(); got.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
				t.Fatalf("report = %+v, want UNCERTAIN", got)
			}
			release()
			if _, _, records, _, _, _ := store.snapshot(); len(records) != 0 {
				t.Fatalf("records = %+v, want none", records)
			}
		})
	}
}

// TestStoreRecordsMessages checks the outgoing and incoming records and their
// results, a fail-fast send included.
func TestStoreRecordsMessages(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(_ context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
			if req.GetToAddress() == "missing@hostB" {
				return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
					Message: "no such agent",
				})
			}
			return &localpb.SendResponse{}, nil
		},
	})
	store := &recordingStore{}
	r, conn := registeredAgentWithStore(t, srv, AgentOptions{Name: "bot", StableID: "room-7", Store: store})

	if err := r.Send(context.Background(), "ok@hostB", "hello"); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := r.Send(context.Background(), "missing@hostB", "lost"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Send to a missing agent = %v, want ErrNotFound", err)
	}
	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  1,
		MessageId:   "uuid-1",
		Sender:      "alice@hostA#ab",
		Text:        "hi",
		TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	report := recvAgentUp(t, conn).GetDeliveryReport()
	if report == nil || report.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Fatalf("delivery report = %+v, want ACCEPTED", report)
	}

	_, _, records, _, _, _ := store.snapshot()
	if len(records) != 3 {
		t.Fatalf("records = %+v, want three", records)
	}
	if got := records[0]; got.Dir != Outgoing || got.Peer != "ok@hostB" || got.Text != "hello" ||
		got.Result != resultSent || got.Err != nil || got.ID != "" || got.At.IsZero() {
		t.Fatalf("sent record = %+v", got)
	}
	if got := records[1]; got.Dir != Outgoing || got.Peer != "missing@hostB" ||
		got.Result != resultNotSent || !errors.Is(got.Err, ErrNotFound) {
		t.Fatalf("failed send record = %+v", got)
	}
	if got := records[2]; got.Dir != Incoming || got.ID != "uuid-1" || got.Peer != "alice@hostA#ab" ||
		got.Text != "hi" || got.Result != "" || got.Err != nil {
		t.Fatalf("received record = %+v", got)
	}

	r.Close()
	if err := r.Send(context.Background(), "ok@hostB", "after close"); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("Send after Close = %v, want ErrNotRegistered", err)
	}
	_, _, records, _, _, _ = store.snapshot()
	if len(records) != 4 || !errors.Is(records[3].Err, ErrNotRegistered) || records[3].Result != resultNotSent {
		t.Fatalf("fail-fast record = %+v", records)
	}
}

// TestStoreRecordsNoUnacceptedMessage checks that not accepted, uncertain and
// late deliveries append no record.
func TestStoreRecordsNoUnacceptedMessage(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	store := &recordingStore{}
	c := newFakeClient(t, srv.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7", Store: store}, h)
	t.Cleanup(r.Close)
	conn := nextAgent(t, srv)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	h.mu.Lock()
	h.deliver = func(context.Context, Message) Outcome { return NotAccepted }
	h.mu.Unlock()
	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 1, MessageId: "m1", Sender: "a@b#c", Text: "x", TimeLimitMs: 5000}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if got := recvAgentUp(t, conn).GetDeliveryReport(); got.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
		t.Fatalf("refused report = %+v, want NOT_ACCEPTED", got)
	}

	h.mu.Lock()
	h.deliver = func(context.Context, Message) Outcome { return Uncertain }
	h.mu.Unlock()
	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 2, MessageId: "m2", Sender: "a@b#c", Text: "y", TimeLimitMs: 5000}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if got := recvAgentUp(t, conn).GetDeliveryReport(); got.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
		t.Fatalf("uncertain report = %+v, want UNCERTAIN", got)
	}

	h.mu.Lock()
	h.deliver = func(context.Context, Message) Outcome { return Accepted }
	h.mu.Unlock()
	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 3, MessageId: "m3", Sender: "a@b#c", Text: "z", TimeLimitMs: 0}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if got := recvAgentUp(t, conn).GetDeliveryReport(); got.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
		t.Fatalf("late report = %+v, want NOT_ACCEPTED", got)
	}

	_, _, records, _, _, _ := store.snapshot()
	if len(records) != 0 {
		t.Fatalf("records = %+v, want none", records)
	}
}

// TestStoreErrorsChangeNothing checks that a failing SaveTopics or
// AppendRecord is logged and changes no outcome or result.
func TestStoreErrorsChangeNothing(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	logs := &topicsLogHandler{}
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: srv.Path(), Kind: localclient.KindUser},
	})
	c := NewClient(ClientOptions{Connector: conn, Logger: slog.New(logs)})
	store := &recordingStore{saveErr: errors.New("save failed"), appendErr: errors.New("append failed")}
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7", Store: store}, h)
	t.Cleanup(r.Close)
	agent := nextAgent(t, srv)
	if err := agent.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	if err := r.Send(context.Background(), "worker@hostB", "hello"); err != nil {
		t.Fatalf("Send with a failing AppendRecord = %v, want success", err)
	}
	joined, err := r.Join(context.Background(), Topic{Name: "t1"})
	if err != nil {
		t.Fatalf("Join with a failing SaveTopics = %v, want success", err)
	}
	if !reflect.DeepEqual(joined, []string{"t1"}) {
		t.Fatalf("Join topics = %v, want [t1]", joined)
	}
	if err := agent.Deliver(&localpb.Delivery{DeliveryId: 1, MessageId: "m1", Sender: "a@b#c", Text: "x", TimeLimitMs: 5000}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if got := recvAgentUp(t, agent).GetDeliveryReport(); got.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Fatalf("report = %+v, want ACCEPTED despite the failing AppendRecord", got)
	}
	if warnings := logs.warnings(); len(warnings) < 2 {
		t.Fatalf("warnings = %+v, want the Store failures logged at Warn", warnings)
	}
}

func wantNoStoreCalls(t *testing.T, s *recordingStore) {
	t.Helper()
	loads, saves, records, events, _, _ := s.snapshot()
	if loads != 0 || len(saves) != 0 || len(records) != 0 || len(events) != 0 {
		t.Fatalf("store calls = loads %d, saves %v, records %v, events %v, want none", loads, saves, records, events)
	}
}

// TestStoreSessionBoundCallsNoTopicMethods checks that a session-bound agent
// calls neither LoadTopics nor SaveTopics across registrations, joins, leaves,
// sends and accepted messages, while AppendRecord still gets every message and
// the agent's own topic calls call no OnMembership.
func TestStoreSessionBoundCallsNoTopicMethods(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	store := &recordingStore{}
	var memberships int
	var mu sync.Mutex
	c := newFakeClient(t, srv.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Store:    store,
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
		OnMembership: func([]Topic) {
			mu.Lock()
			memberships++
			mu.Unlock()
		},
	}, h)
	t.Cleanup(r.Close)
	conn := nextAgent(t, srv)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	if _, err := r.Join(context.Background(), Topic{Name: "t1"}); err != nil {
		t.Fatalf("Join: %v", err)
	}
	if _, err := r.Leave(context.Background(), "t1"); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	if err := r.Send(context.Background(), "worker@hostB", "hello"); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId: 1, MessageId: "uuid-1", Sender: "alice@hostA", Text: "hi", TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if got := recvAgentUp(t, conn).GetDeliveryReport(); got.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Fatalf("delivery report = %+v, want ACCEPTED", got)
	}

	conn.End()
	wantLastState(t, h, func(s State) bool { return s.Phase == Connecting && hasUnavailable(s.Err) }, "the lost-stream state")
	second := nextAgent(t, srv)
	if err := second.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete on the second stream: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the second registered state")

	loads, saves, records, events, _, _ := store.snapshot()
	if loads != 0 || len(saves) != 0 {
		t.Fatalf("store loads = %d, saves = %v, want no topic calls", loads, saves)
	}
	if len(records) != 2 {
		t.Fatalf("records = %+v, want one send and one accepted message", records)
	}
	if records[0].Dir != Outgoing || records[0].Peer != "worker@hostB" || records[0].Result != resultSent {
		t.Fatalf("outgoing record = %+v", records[0])
	}
	if records[1].Dir != Incoming || records[1].Peer != "alice@hostA" || records[1].ID != "uuid-1" {
		t.Fatalf("incoming record = %+v", records[1])
	}
	for _, e := range events {
		if e == "load" || strings.HasPrefix(e, "save:") {
			t.Fatalf("store events = %v, want only records", events)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if memberships != 0 {
		t.Fatalf("OnMembership calls = %d, want 0 for a session-bound agent's own topic calls", memberships)
	}
}

// TestStoreTopicFailuresDoNotFailSessionBound checks that a store whose topic
// methods fail neither fails Register nor blocks Join of a session-bound agent.
func TestStoreTopicFailuresDoNotFailSessionBound(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	store := &recordingStore{
		load:    func() ([]Topic, error) { return nil, errors.New("load failed") },
		saveErr: errors.New("save failed"),
	}
	c := newFakeClient(t, srv.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Store:    store,
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
	}, h)
	t.Cleanup(r.Close)
	conn := nextAgent(t, srv)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	topics, err := r.Join(context.Background(), Topic{Name: "t1"})
	if err != nil {
		t.Fatalf("Join with failing topic store methods: %v", err)
	}
	if len(topics) != 1 || topics[0] != "t1" {
		t.Fatalf("Join topics = %v, want [t1]", topics)
	}
	loads, saves, _, events, _, _ := store.snapshot()
	if loads != 0 || len(saves) != 0 || len(events) != 0 {
		t.Fatalf("store calls = loads %d, saves %v, events %v, want none", loads, saves, events)
	}
}

// TestStoreCallsStripCancellation checks that a Store call from a send whose
// context had ended gets a context without cancellation.
func TestStoreCallsStripCancellation(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	store := &recordingStore{}
	r, _ := registeredAgentWithStore(t, srv, AgentOptions{Name: "bot", StableID: "room-7", Store: store})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.Send(ctx, "worker@hostB", "hello"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Send with an ended context = %v, want context.Canceled", err)
	}
	_, _, records, _, _, canceled := store.snapshot()
	if len(records) != 1 || records[0].Result != resultNotSent {
		t.Fatalf("records = %+v, want one send that was not made", records)
	}
	if canceled {
		t.Fatal("the Store received a canceled context")
	}
}
