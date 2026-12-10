package chat

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

const sessionTestTimeout = 5 * time.Second

type replayCall struct {
	records []Record
	torn    bool
}

type shownMessage struct {
	from, text string
	at         time.Time
}

// fakeFrontend records what the runner shows and reports the output failures a
// test configures.
type fakeFrontend struct {
	mu     sync.Mutex
	events []string

	startedName    string
	startedID      string
	startedCreated bool
	replays        []replayCall
	states         []runState
	messages       []shownMessage
	results        []opResult
	warnings       []string
	noTopics       [][]string

	messageFn  func(from, text string, at time.Time) (bool, error)
	resultFn   func(r opResult)
	resultErr  error
	stateErr   error
	noTopicErr error
	warnErr    error

	active atomic.Int32
	peak   atomic.Int32
}

func (f *fakeFrontend) enter() {
	n := f.active.Add(1)
	for {
		peak := f.peak.Load()
		if n <= peak || f.peak.CompareAndSwap(peak, n) {
			return
		}
	}
}

func (f *fakeFrontend) leave() { f.active.Add(-1) }

// recordLocked appends an event; the caller holds f.mu. A recorder records its
// event in the same critical section that updates its own state, so a snapshot
// taken under f.mu sees both or neither.
func (f *fakeFrontend) recordLocked(name string) {
	f.events = append(f.events, name)
}

func (f *fakeFrontend) started(name, id string, created bool) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.startedName, f.startedID, f.startedCreated = name, id, created
	f.recordLocked("started")
	f.mu.Unlock()
	return nil
}

func (f *fakeFrontend) replay(recs []Record, torn bool) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.replays = append(f.replays, replayCall{records: recs, torn: torn})
	f.recordLocked("replay")
	f.mu.Unlock()
	return nil
}

func (f *fakeFrontend) state(s runState) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.states = append(f.states, s)
	err := f.stateErr
	f.recordLocked("state")
	f.mu.Unlock()
	return err
}

func (f *fakeFrontend) message(from, text string, at time.Time) (bool, error) {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	fn := f.messageFn
	if fn == nil {
		f.messages = append(f.messages, shownMessage{from: from, text: text, at: at})
	}
	f.recordLocked("message")
	f.mu.Unlock()
	if fn != nil {
		return fn(from, text, at)
	}
	return true, nil
}

func (f *fakeFrontend) result(r opResult) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.results = append(f.results, r)
	err := f.resultErr
	fn := f.resultFn
	f.recordLocked("result")
	f.mu.Unlock()
	if fn != nil {
		fn(r)
	}
	return err
}

func (f *fakeFrontend) warning(text string) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.warnings = append(f.warnings, text)
	err := f.warnErr
	f.recordLocked("warning")
	f.mu.Unlock()
	return err
}

func (f *fakeFrontend) noTopic(defaults []string) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.noTopics = append(f.noTopics, append([]string(nil), defaults...))
	err := f.noTopicErr
	f.recordLocked("no_topic")
	f.mu.Unlock()
	return err
}

func (f *fakeFrontend) serve(ctx context.Context, s *session) error {
	<-ctx.Done()
	return s.err()
}

func (f *fakeFrontend) close() error { return nil }

func (f *fakeFrontend) snapshotStates() []runState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]runState(nil), f.states...)
}

func (f *fakeFrontend) lastState() runState {
	states := f.snapshotStates()
	if len(states) == 0 {
		return runState{}
	}
	return states[len(states)-1]
}

func (f *fakeFrontend) snapshotResults() []opResult {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]opResult(nil), f.results...)
}

func (f *fakeFrontend) lastResult() opResult {
	results := f.snapshotResults()
	if len(results) == 0 {
		return opResult{}
	}
	return results[len(results)-1]
}

func (f *fakeFrontend) snapshotEvents() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.events...)
}

func (f *fakeFrontend) snapshotMessages() []shownMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]shownMessage(nil), f.messages...)
}

func (f *fakeFrontend) snapshotWarnings() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.warnings...)
}

func (f *fakeFrontend) snapshotNoTopics() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]string, len(f.noTopics))
	for i, defaults := range f.noTopics {
		out[i] = append([]string(nil), defaults...)
	}
	return out
}

// scriptedBroker answers the Broker RPCs a session performs and records the
// topic calls and sends.
type scriptedBroker struct {
	mu     sync.Mutex
	joins  []string
	leaves []string
	sends  []*localpb.SendRequest
	joined []string

	sendFn   func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error)
	agentsFn func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error)
	topicsFn func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error)
	joinFn   func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error)
}

func (b *scriptedBroker) handlers() peerstest.Handlers {
	return peerstest.Handlers{
		Send:       b.send,
		JoinTopic:  b.joinTopic,
		LeaveTopic: b.leaveTopic,
		ListAgents: b.listAgents,
		ListTopics: b.listTopics,
	}
}

func (b *scriptedBroker) send(ctx context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
	b.mu.Lock()
	b.sends = append(b.sends, req)
	fn := b.sendFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return &localpb.SendResponse{}, nil
}

func (b *scriptedBroker) joinTopic(ctx context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
	b.mu.Lock()
	b.joins = append(b.joins, req.GetName())
	fn := b.joinFn
	if fn == nil && !containsString(b.joined, req.GetName()) {
		b.joined = append(b.joined, req.GetName())
	}
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	b.mu.Lock()
	topics := append([]string(nil), b.joined...)
	b.mu.Unlock()
	return &localpb.JoinTopicResponse{Topics: topics}, nil
}

func (b *scriptedBroker) leaveTopic(_ context.Context, req *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
	b.mu.Lock()
	b.leaves = append(b.leaves, req.GetName())
	b.joined = removeString(b.joined, req.GetName())
	topics := append([]string(nil), b.joined...)
	b.mu.Unlock()
	return &localpb.LeaveTopicResponse{Topics: topics}, nil
}

func (b *scriptedBroker) listAgents(ctx context.Context, req *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
	b.mu.Lock()
	fn := b.agentsFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return &localpb.ListAgentsResponse{}, nil
}

func (b *scriptedBroker) listTopics(ctx context.Context, req *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
	b.mu.Lock()
	fn := b.topicsFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return &localpb.ListTopicsResponse{}, nil
}

func (b *scriptedBroker) joinNames() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.joins...)
}

func (b *scriptedBroker) leaveNames() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.leaves...)
}

func (b *scriptedBroker) sendRequests() []*localpb.SendRequest {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]*localpb.SendRequest(nil), b.sends...)
}

func (b *scriptedBroker) joinCount(name string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, got := range b.joins {
		if got == name {
			n++
		}
	}
	return n
}

func containsString(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

func removeString(values []string, drop string) []string {
	out := values[:0]
	for _, v := range values {
		if v != drop {
			out = append(out, v)
		}
	}
	return out
}

type testSession struct {
	store   *Store
	running *Running
	server  *peerstest.Server
	broker  *scriptedBroker
	front   *fakeFrontend
	s       *session
}

func setupTestSession(t *testing.T, first bool, defaults []string, dt adapter.DefaultTopicsResult, broker *scriptedBroker) *testSession {
	t.Helper()
	store := openTestStore(t)
	var running *Running
	if first {
		running = mustCreate(t, store, "alice", defaults)
	} else {
		created := mustCreate(t, store, "alice", defaults)
		closeRunning(t, created)
		resumed, err := store.Resume("alice")
		if err != nil {
			t.Fatalf("Resume: %v", err)
		}
		running = resumed
	}
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.handlers())
	front := &fakeFrontend{}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := newSession(running, connector, front, first, dt)
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.start(ctx); err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(cancel)
	t.Cleanup(s.stop)
	return &testSession{store: store, running: running, server: server, broker: broker, front: front, s: s}
}

func nextAgentConn(t *testing.T, server *peerstest.Server) *peerstest.AgentConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sessionTestTimeout)
	defer cancel()
	conn, err := server.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}
	return conn
}

func waitForSession(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(sessionTestTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func completeSessionRegistration(t *testing.T, ts *testSession, agentID, address string, autoJoin bool) *peerstest.AgentConn {
	t.Helper()
	conn := nextAgentConn(t, ts.server)
	if err := conn.Complete(agentID, address, autoJoin); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitForSession(t, "the registered state", func() bool {
		st := ts.front.lastState()
		return st.Registered && st.Address == address
	})
	return conn
}

func expectNoAgent(t *testing.T, server *peerstest.Server, d time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	if conn, err := server.NextAgent(ctx); err == nil {
		t.Fatalf("unexpected registration stream: %+v", conn.First)
	}
}

func withSessionTimeout(t *testing.T, target *time.Duration, d time.Duration) {
	t.Helper()
	old := *target
	*target = d
	t.Cleanup(func() { *target = old })
}

// TestStartRegistrationStatement checks that the registration states the
// session's name and identifier with no inbox socket and no status.
func TestStartRegistrationStatement(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	conn := nextAgentConn(t, ts.server)
	reg := conn.First.GetRegistration()
	if reg == nil {
		t.Fatal("the first frame carries no registration")
	}
	want := ts.running.Session()
	if reg.GetName() != want.Name || reg.GetStableId() != want.ID {
		t.Fatalf("registration = name %q id %q, want name %q id %q",
			reg.GetName(), reg.GetStableId(), want.Name, want.ID)
	}
	if reg.GetInboxSocketPath() != "" {
		t.Fatalf("inbox socket path = %q, want empty", reg.GetInboxSocketPath())
	}
	if reg.Status != nil {
		t.Fatalf("status = %v, want none", reg.Status)
	}
	if ts.front.startedName != want.Name || ts.front.startedID != want.ID || !ts.front.startedCreated {
		t.Fatalf("started = %q %q created=%v", ts.front.startedName, ts.front.startedID, ts.front.startedCreated)
	}
}

// TestResumeStatesSameIdentifier checks that a resumed session states the
// identifier it was created with.
func TestResumeStatesSameIdentifier(t *testing.T) {
	store := openTestStore(t)
	created := mustCreate(t, store, "alice", nil)
	id := created.Session().ID
	closeRunning(t, created)

	resumed, err := store.Resume("alice")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedBroker{}).handlers())
	front := &fakeFrontend{}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := newSession(resumed, connector, front, false, adapter.DefaultTopicsResult{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(s.stop)

	conn := nextAgentConn(t, server)
	if got := conn.First.GetRegistration().GetStableId(); got != id {
		t.Fatalf("stable id = %q, want %q", got, id)
	}
}

// TestStartShowsStartedThenReplayThenState checks the order of the first calls
// on resumption and that a torn record line is reported.
func TestStartShowsStartedThenReplayThenState(t *testing.T) {
	store := openTestStore(t)
	created := mustCreate(t, store, "alice", nil)
	in := Record{At: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Dir: DirIn, Peer: "w@h", Text: "hi"}
	out := Record{At: time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC), Dir: DirOut, Peer: "w@h", Text: "yo", Result: ResultSent}
	if err := created.Append(in); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := created.Append(out); err != nil {
		t.Fatalf("Append: %v", err)
	}
	recordPath := filepath.Join(store.dir, created.Session().ID, "messages.jsonl")
	record, err := os.OpenFile(recordPath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("opening the message record: %v", err)
	}
	if _, err := record.WriteString("{\"at\":"); err != nil {
		_ = record.Close()
		t.Fatalf("writing the torn line: %v", err)
	}
	if err := record.Close(); err != nil {
		t.Fatalf("closing the message record: %v", err)
	}
	closeRunning(t, created)

	resumed, err := store.Resume("alice")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedBroker{}).handlers())
	front := &fakeFrontend{}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := newSession(resumed, connector, front, false, adapter.DefaultTopicsResult{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(s.stop)
	nextAgentConn(t, server)
	waitForSession(t, "the first state", func() bool { return len(front.snapshotEvents()) >= 3 })

	events := front.snapshotEvents()
	if events[0] != "started" || events[1] != "replay" || events[2] != "state" {
		t.Fatalf("events = %v, want started, replay, state first", events[:3])
	}
	front.mu.Lock()
	replayed := front.replays[0]
	front.mu.Unlock()
	if !replayed.torn {
		t.Fatal("the replay did not report the torn line")
	}
	want := []Record{in, out}
	for i := range want {
		want[i].At = want[i].At.Truncate(time.Millisecond)
	}
	if len(replayed.records) != len(want) {
		t.Fatalf("replayed %d records, want %d", len(replayed.records), len(want))
	}
	for i := range want {
		if replayed.records[i] != want[i] {
			t.Fatalf("record %d = %+v, want %+v", i, replayed.records[i], want[i])
		}
	}
}

// TestRunStateFor checks the texts of the state reasons.
func TestRunStateFor(t *testing.T) {
	unavail := &localclient.Unavailable{Detail: "no Broker", Remedy: "start one"}
	tests := []struct {
		name string
		in   peers.State
		want runState
	}{
		{"connecting without a reason", peers.State{Phase: peers.Connecting},
			runState{Reason: "connecting to the Broker"}},
		{"connecting unavailable", peers.State{Phase: peers.Connecting, Err: unavail},
			runState{Reason: unavail.Error()}},
		{"connecting refused", peers.State{Phase: peers.Connecting, Err: &peers.Error{Message: "older Broker"}},
			runState{Reason: "older Broker"}},
		{"waiting with detail", peers.State{Phase: peers.Waiting, Err: &peers.Error{Code: peers.CodeNotRegistered, Message: "diagnostics only"}},
			runState{Reason: "diagnostics only"}},
		{"waiting without detail", peers.State{Phase: peers.Waiting, Err: &peers.Error{Code: peers.CodeNotRegistered}},
			runState{Reason: "the Broker runs with diagnostics only"}},
		{"waiting without a problem", peers.State{Phase: peers.Waiting},
			runState{Reason: "the Broker runs with diagnostics only"}},
		{"refused", peers.State{Phase: peers.Refused, Err: &peers.Error{Message: "bad name"}},
			runState{Reason: "bad name", Refused: true}},
		{"registered", peers.State{Phase: peers.Registered, Address: "alice@hostA"},
			runState{Registered: true, Address: "alice@hostA"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := runStateFor(tc.in); got != tc.want {
				t.Fatalf("runStateFor(%+v) = %+v, want %+v", tc.in, got, tc.want)
			}
		})
	}
}

// TestStateDoesNotRepeat checks that an unchanged state text is not shown twice.
func TestStateDoesNotRepeat(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	t.Cleanup(func() { _ = running.Close() })
	front := &fakeFrontend{}
	s := newSession(running, nil, front, true, adapter.DefaultTopicsResult{})

	s.onState(peers.State{Phase: peers.Connecting})
	s.onState(peers.State{Phase: peers.Connecting})
	s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
	s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})

	states := front.snapshotStates()
	want := []runState{{Reason: "connecting to the Broker"}, {Registered: true, Address: "alice@hostA"}}
	if !reflect.DeepEqual(states, want) {
		t.Fatalf("states = %+v, want %+v", states, want)
	}
}

// TestDeliverShowsRecordsAndAccepts checks that a delivery is shown, recorded
// and reported accepted.
func TestDeliverShowsRecordsAndAccepts(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)

	outcome := ts.s.Deliver(context.Background(), peers.Message{From: "w@hostB", Text: "hi"})
	if outcome != peers.Accepted {
		t.Fatalf("outcome = %v, want Accepted", outcome)
	}
	messages := ts.front.snapshotMessages()
	if len(messages) != 1 || messages[0].from != "w@hostB" || messages[0].text != "hi" {
		t.Fatalf("messages = %+v", messages)
	}
	records, _, err := ts.running.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("recorded %d records, want 1", len(records))
	}
	rec := records[0]
	if rec.Dir != DirIn || rec.Peer != "w@hostB" || rec.Text != "hi" || rec.Result != "" {
		t.Fatalf("record = %+v", rec)
	}
}

// TestDeliverWriteFailure checks the outcome and the end of the run when the
// output write fails before or after part of the line.
func TestDeliverWriteFailure(t *testing.T) {
	tests := []struct {
		name  string
		wrote bool
		want  peers.Outcome
	}{
		{"before any byte", false, peers.NotAccepted},
		{"after part of the line", true, peers.Uncertain},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
			registerSession(t, ts)
			ts.front.mu.Lock()
			ts.front.messageFn = func(string, string, time.Time) (bool, error) {
				return tc.wrote, errors.New("standard output failed")
			}
			ts.front.mu.Unlock()

			if got := ts.s.Deliver(context.Background(), peers.Message{From: "w@h", Text: "hi"}); got != tc.want {
				t.Fatalf("outcome = %v, want %v", got, tc.want)
			}
			select {
			case <-ts.s.done():
			default:
				t.Fatal("the failed write did not end the run")
			}
		})
	}
}

// TestDeliverAppendFailureStillAccepts checks that a failed record append shows
// a warning and still reports accepted.
func TestDeliverAppendFailureStillAccepts(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}

	if got := ts.s.Deliver(context.Background(), peers.Message{From: "w@h", Text: "hi"}); got != peers.Accepted {
		t.Fatalf("outcome = %v, want Accepted", got)
	}
	warnings := ts.front.snapshotWarnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0], "cannot append to the message record of chat session") {
		t.Fatalf("warnings = %v", warnings)
	}
}

// TestDeliverAppendWarningFailureEndsRun checks that a delivery whose record
// append and warning write both fail is still accepted and ends the run with
// the warning's error.
func TestDeliverAppendWarningFailureEndsRun(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}
	warningFailure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.warnErr = warningFailure
	ts.front.mu.Unlock()

	if got := ts.s.Deliver(context.Background(), peers.Message{From: "w@h", Text: "hi"}); got != peers.Accepted {
		t.Fatalf("outcome = %v, want Accepted", got)
	}
	select {
	case <-ts.s.done():
	default:
		t.Fatal("the failed warning write did not end the run")
	}
	if err := ts.s.err(); !errors.Is(err, warningFailure) {
		t.Fatalf("run error = %v, want %v", err, warningFailure)
	}
}

// TestSendAppendWarningFailureEndsRun checks the same for a send's record.
func TestSendAppendWarningFailureEndsRun(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}
	warningFailure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.warnErr = warningFailure
	ts.front.mu.Unlock()

	ts.s.do(context.Background(), operation{Kind: opSend, To: "w@hostB", Text: "hi"})
	select {
	case <-ts.s.done():
	default:
		t.Fatal("the failed warning write did not end the run")
	}
	if err := ts.s.err(); !errors.Is(err, warningFailure) {
		t.Fatalf("run error = %v, want %v", err, warningFailure)
	}
}

// expectWarningFailureEndedRun checks that a failed warning write ended the run
// with want and that stop returns.
func expectWarningFailureEndedRun(t *testing.T, ts *testSession, want error) {
	t.Helper()
	select {
	case <-ts.s.done():
	default:
		t.Fatal("the failed warning write did not end the run")
	}
	if err := ts.s.err(); !errors.Is(err, want) {
		t.Fatalf("run error = %v, want %v", err, want)
	}
	stopped := make(chan struct{})
	go func() {
		ts.s.stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(sessionTestTimeout):
		t.Fatal("stop did not return after the failed warning write ended the run")
	}
}

// TestWarnFailureEndsRunWhenMembershipCannotBeStored checks the warning a failed
// session-file rewrite writes.
func TestWarnFailureEndsRunWhenMembershipCannotBeStored(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	path := filepath.Join(sessionDir, "session.json")
	if err := os.Remove(path); err != nil {
		t.Fatalf("removing the session file: %v", err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("blocking the session file: %v", err)
	}
	warningFailure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.warnErr = warningFailure
	ts.front.mu.Unlock()

	ts.s.onMembership([]peers.Topic{{Name: "t1"}})

	expectWarningFailureEndedRun(t, ts, warningFailure)
}

// TestWarnFailureEndsRunWhenDefaultTopicJoinFails checks the warning a refused
// default-topic join writes on the first registration of a first run.
func TestWarnFailureEndsRunWhenDefaultTopicJoinFails(t *testing.T) {
	broker := &scriptedBroker{}
	broker.joinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "unknown topic",
		})
	}
	ts := setupTestSession(t, true, []string{"d1"},
		adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
	warningFailure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.warnErr = warningFailure
	ts.front.mu.Unlock()

	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
	waitForSession(t, "the run to end", func() bool {
		select {
		case <-ts.s.done():
			return true
		default:
			return false
		}
	})
	expectWarningFailureEndedRun(t, ts, warningFailure)
}

// TestLineModeDefaultTopicJoinFailureWarns checks that a default-topic join the
// Broker refuses on the first registration writes a warning record with the
// failed join's text.
func TestLineModeDefaultTopicJoinFailureWarns(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", []string{"d1"})
	broker := &scriptedBroker{}
	broker.joinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "unknown topic",
		})
	}
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.handlers())
	out := &safeBuffer{}
	front := newLineMode(strings.NewReader(""), out)
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := newSession(running, connector, front, true,
		adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(s.stop)
	conn := nextAgentConn(t, server)
	if err := conn.Complete("agent-1", "alice@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	want := `{"type":"warning","message":"Join failed: unknown topic (code: invalid_argument)"}`
	waitForSession(t, "the warning record", func() bool { return strings.Contains(out.String(), want) })
}

// resumeWithTopics creates a session storing topics, closes it and resumes it.
func resumeWithTopics(t *testing.T, topics []Topic) (*Store, *Running) {
	t.Helper()
	store := openTestStore(t)
	created := mustCreate(t, store, "alice", nil)
	if err := created.SaveTopics(topics); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	closeRunning(t, created)
	resumed, err := store.Resume("alice")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	return store, resumed
}

// droppedTopicBroker answers a join by refusing the named topic definitely and
// accepting every other topic.
func droppedTopicBroker(t *testing.T, drop, message string) *scriptedBroker {
	t.Helper()
	broker := &scriptedBroker{}
	broker.joinFn = func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		if req.GetName() == drop {
			return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
				Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: message,
			})
		}
		return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
	}
	return broker
}

// TestDroppedTopicWarningShowsBrokerText checks that a stored topic the Broker
// definitely refuses to rejoin is shown once with the Broker's text, and that
// the stored membership keeps only the topics still held.
func TestDroppedTopicWarningShowsBrokerText(t *testing.T) {
	store, resumed := resumeWithTopics(t, []Topic{{Name: "t1"}, {Name: "t2"}})
	broker := droppedTopicBroker(t, "t1", "unknown topic")
	ts := startSessionOnRunning(t, resumed, false, adapter.DefaultTopicsResult{}, broker)
	ts.store, ts.running = store, resumed
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

	want := `chat session "alice" left topic "t1" because the Broker refused to rejoin it: unknown topic (code: invalid_argument)`
	waitForSession(t, "the membership without t1", func() bool {
		topics := resumed.Session().Topics
		return len(topics) == 1 && topics[0].Name == "t2"
	})
	if got := ts.front.snapshotWarnings(); len(got) != 1 || got[0] != want {
		t.Fatalf("warnings = %q, want exactly %q", got, want)
	}
}

// TestDroppedTopicWarningUsesSecondRefusal checks that a stored public topic
// refused with its declaration and then without it is shown with the second
// refusal's text.
func TestDroppedTopicWarningUsesSecondRefusal(t *testing.T) {
	store, resumed := resumeWithTopics(t, []Topic{{Name: "t1", Public: true, Description: "d"}})
	broker := &scriptedBroker{}
	broker.joinFn = func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		message := "unknown topic"
		if req.GetIsPublic() {
			message = "the topic is no longer public"
		}
		return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: message,
		})
	}
	ts := startSessionOnRunning(t, resumed, false, adapter.DefaultTopicsResult{}, broker)
	ts.store, ts.running = store, resumed
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

	want := `chat session "alice" left topic "t1" because the Broker refused to rejoin it: unknown topic (code: invalid_argument)`
	waitForSession(t, "the retry and the removal", func() bool {
		return broker.joinCount("t1") == 2 && len(resumed.Session().Topics) == 0
	})
	if got := ts.front.snapshotWarnings(); len(got) != 1 || got[0] != want {
		t.Fatalf("warnings = %q, want exactly %q", got, want)
	}
}

// TestOnDroppedAfterRunEndedWritesNothing checks that the dropped-topic hook
// writes no warning once the run has ended.
func TestOnDroppedAfterRunEndedWritesNothing(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)
	ts.s.fail(errors.New("the run ended"))
	ts.s.onDropped("t1", peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "unknown topic",
	}))
	if got := ts.front.snapshotWarnings(); len(got) != 0 {
		t.Fatalf("warnings = %q, want none after the run ended", got)
	}
}

// TestOnDroppedWarningFailureEndsRun checks that a dropped-topic warning whose
// write fails ends the run with the warning's error.
func TestOnDroppedWarningFailureEndsRun(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)
	warningFailure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.warnErr = warningFailure
	ts.front.mu.Unlock()

	ts.s.onDropped("t1", peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "unknown topic",
	}))

	expectWarningFailureEndedRun(t, ts, warningFailure)
}

// TestDroppedTopicNoWarningWhenTopicKept checks that a refusal that keeps the
// topic in the memory, a quota deferral or not_registered, shows no warning.
func TestDroppedTopicNoWarningWhenTopicKept(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		minJoins int
	}{
		{"quota", peerstest.ErrorStatus(codes.ResourceExhausted, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Message: "too many topics",
		}), 2},
		{"not_registered", peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED, Message: "registration gone",
		}), 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store, resumed := resumeWithTopics(t, []Topic{{Name: "t1"}})
			broker := &scriptedBroker{}
			broker.joinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return nil, tc.err
			}
			ts := startSessionOnRunning(t, resumed, false, adapter.DefaultTopicsResult{}, broker)
			ts.store, ts.running = store, resumed
			completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

			waitForSession(t, "the restoration to reach the Broker", func() bool {
				return broker.joinCount("t1") >= tc.minJoins
			})
			if got := ts.front.snapshotWarnings(); len(got) != 0 {
				t.Fatalf("warnings = %q, want none", got)
			}
			if topics := resumed.Session().Topics; len(topics) != 1 || topics[0].Name != "t1" {
				t.Fatalf("stored topics = %+v, want t1 kept", topics)
			}
		})
	}
}

// TestLineModeDroppedTopicWarning checks that a dropped topic becomes one
// warning record with the Broker's text.
func TestLineModeDroppedTopicWarning(t *testing.T) {
	_, resumed := resumeWithTopics(t, []Topic{{Name: "t1"}})
	broker := droppedTopicBroker(t, "t1", "unknown topic")
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.handlers())
	out := &safeBuffer{}
	front := newLineMode(strings.NewReader(""), out)
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := newSession(resumed, connector, front, false, adapter.DefaultTopicsResult{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(s.stop)
	conn := nextAgentConn(t, server)
	if err := conn.Complete("agent-1", "alice@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	want := `{"type":"warning","message":"chat session \"alice\" left topic \"t1\" because the Broker refused to rejoin it: unknown topic (code: invalid_argument)"}`
	waitForSession(t, "the warning record", func() bool { return strings.Contains(out.String(), want) })
}

// TestDeliveryTimeLimitReportsUncertain checks that a blocked message write
// makes the runtime report the delivery uncertain.
func TestDeliveryTimeLimitReportsUncertain(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	conn := completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

	block := make(chan struct{})
	ts.front.mu.Lock()
	ts.front.messageFn = func(string, string, time.Time) (bool, error) {
		<-block
		return false, nil
	}
	ts.front.mu.Unlock()

	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  1,
		MessageId:   "11111111-1111-4111-8111-111111111111",
		Sender:      "w@hostB",
		Text:        "hi",
		TimeLimitMs: 10,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionTestTimeout)
	defer cancel()
	for {
		up, err := conn.Recv(ctx)
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		report := up.GetDeliveryReport()
		if report == nil {
			continue
		}
		if report.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
			t.Fatalf("outcome = %v, want uncertain", report.GetOutcome())
		}
		break
	}
	close(block)
}

// TestMembershipIsRestoredAndStored checks that the stored topics are restored
// and that a membership change rewrites the session file.
func TestMembershipIsRestoredAndStored(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	if err := running.SaveTopics([]Topic{{Name: "t1", Public: true, Description: "one"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	broker := &scriptedBroker{}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	ts.store = store
	ts.running = running
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

	waitForSession(t, "the stored topic to be restored", func() bool { return broker.joinCount("t1") == 1 })

	ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t2"})
	waitForSession(t, "the stored membership", func() bool {
		for _, topic := range running.Session().Topics {
			if topic.Name == "t2" {
				return true
			}
		}
		return false
	})
	if got := ts.front.lastResult(); !got.OK {
		t.Fatalf("join result = %+v", got)
	}

	ts.s.do(context.Background(), operation{Kind: opLeave, Topic: "t2"})
	waitForSession(t, "the stored membership after the leave", func() bool {
		for _, topic := range running.Session().Topics {
			if topic.Name == "t2" {
				return false
			}
		}
		return true
	})
	if got := ts.front.lastResult(); !got.OK {
		t.Fatalf("leave result = %+v", got)
	}
}

// TestMembershipSaveFailureWarns checks the warning text when the session file
// cannot be rewritten.
func TestMembershipSaveFailureWarns(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	path := filepath.Join(sessionDir, "session.json")
	if err := os.Remove(path); err != nil {
		t.Fatalf("removing the session file: %v", err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("blocking the session file: %v", err)
	}

	ts.s.onMembership([]peers.Topic{{Name: "t1"}})
	warnings := ts.front.snapshotWarnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0], "cannot store the topics of chat session") {
		t.Fatalf("warnings = %v", warnings)
	}
}

// TestAutoJoin checks when the first completion joins the stored default
// topics.
func TestAutoJoin(t *testing.T) {
	t.Run("first run with both switches", func(t *testing.T) {
		broker := &scriptedBroker{}
		ts := setupTestSession(t, true, []string{"d1", "d2"},
			adapter.DefaultTopicsResult{Topics: []string{"d1", "d2"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		waitForSession(t, "the default topics to be joined", func() bool {
			return broker.joinCount("d1") == 1 && broker.joinCount("d2") == 1
		})
	})

	t.Run("broker auto-join off", func(t *testing.T) {
		broker := &scriptedBroker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		expectNoJoin(t, broker, "d1", 100*time.Millisecond)
	})

	t.Run("project configuration off", func(t *testing.T) {
		broker := &scriptedBroker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, AutoJoinOff: true, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		expectNoJoin(t, broker, "d1", 100*time.Millisecond)
	})

	t.Run("already joined topic", func(t *testing.T) {
		broker := &scriptedBroker{}
		store := openTestStore(t)
		running := mustCreate(t, store, "alice", []string{"d1"})
		if err := running.SaveTopics([]Topic{{Name: "d1"}}); err != nil {
			t.Fatalf("SaveTopics: %v", err)
		}
		ts := startSessionOnRunning(t, running, true,
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		waitForSession(t, "the stored topic to be restored", func() bool { return broker.joinCount("d1") == 1 })
		expectNoJoin(t, broker, "d1", 100*time.Millisecond)
	})

	t.Run("resumed session", func(t *testing.T) {
		broker := &scriptedBroker{}
		ts := setupTestSession(t, false, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		expectNoJoin(t, broker, "d1", 150*time.Millisecond)
	})

	t.Run("later completion", func(t *testing.T) {
		broker := &scriptedBroker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		waitForSession(t, "the default topic to be joined", func() bool { return broker.joinCount("d1") == 1 })

		reg, _, _, ok := ts.s.agent()
		if !ok {
			t.Fatal("the session holds no registration")
		}
		ts.s.onComplete(context.Background(), reg, true, true)
		expectNoJoin(t, broker, "d1", 100*time.Millisecond)
	})
}

// TestAutoJoinSkipsADefaultTopicLeftFirst checks that a leave without a name
// that runs before the automatic join reaches the adapter's topic-operation
// lock keeps the default topic out: the leave settles it, so the join that
// follows joins nothing, and a join by name afterwards still joins it.
func TestAutoJoinSkipsADefaultTopicLeftFirst(t *testing.T) {
	broker := &scriptedBroker{}
	ts := setupTestSession(t, true, []string{"d1"},
		adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)

	// Hold the first completion's callback at its first statement, so the
	// leave below finishes before the automatic join takes the lock.
	func() {
		ts.s.completeMu.Lock()
		defer ts.s.completeMu.Unlock()
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		ts.s.do(context.Background(), operation{Kind: opLeave})
	}()

	// The callback writes the no-topic notice when it joined nothing, so
	// either outcome shows that it has returned.
	waitForSession(t, "the automatic join to return", func() bool {
		return broker.joinCount("d1") > 0 || len(ts.front.snapshotNoTopics()) > 0
	})
	if got := broker.joinCount("d1"); got != 0 {
		t.Fatalf("the automatic join joined d1 %d times after the leave, want none", got)
	}
	result := ts.front.lastResult()
	if !result.OK || result.Kind != opLeave {
		t.Fatalf("leave result = %+v, want an OK leave", result)
	}
	if got := ts.running.Session().Topics; len(got) != 0 {
		t.Fatalf("stored topics after the leave = %+v, want none", got)
	}

	// A join by name still joins the topic the automatic join skipped.
	ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "d1"})
	if got := broker.joinCount("d1"); got != 1 {
		t.Fatalf("the explicit join joined d1 %d times, want once", got)
	}
	if got := ts.running.Session().Topics; len(got) != 1 || got[0].Name != "d1" {
		t.Fatalf("stored topics after the explicit join = %+v, want d1", got)
	}
}

// TestAutoJoinSkipsADefaultTopicSettledDuringTheLeave checks that the leave
// settles a default topic before it reaches the adapter, not after: the
// afterLeaveJoined hook opens the window between the adapter call and the
// leave's return, releases the completion callback and waits for the automatic
// join to run, and the automatic join still joins nothing because the leave
// already settled the topic.
func TestAutoJoinSkipsADefaultTopicSettledDuringTheLeave(t *testing.T) {
	broker := &scriptedBroker{}
	ts := setupTestSession(t, true, []string{"d1"},
		adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)

	// The hook runs after the adapter call and before the leave returns. It
	// releases the completion callback the test holds and waits for the
	// automatic join to run, so the automatic join takes the topic-operation
	// lock with the leave's adapter call already done.
	autoJoinDone := make(chan struct{})
	var releaseOnce sync.Once
	releaseComplete := func() { releaseOnce.Do(ts.s.completeMu.Unlock) }
	ts.s.afterLeaveJoined = func() {
		releaseComplete()
		<-autoJoinDone
	}

	// Hold the completion callback at its first statement, so the automatic
	// join cannot run until the hook releases it.
	ts.s.completeMu.Lock()
	t.Cleanup(releaseComplete)
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)

	// Call leave directly rather than through do, so no membership operation is
	// open: that lets the callback write the no-topic notice when it joined
	// nothing, which tells the test the automatic join has returned.
	var leaveResult opResult
	leaveDone := make(chan struct{})
	go func() {
		leaveResult, _ = ts.s.runOperation(context.Background(), operation{Kind: opLeave})
		close(leaveDone)
	}()

	waitForSession(t, "the automatic join to return", func() bool {
		return broker.joinCount("d1") > 0 || len(ts.front.snapshotNoTopics()) > 0
	})
	close(autoJoinDone)
	select {
	case <-leaveDone:
	case <-time.After(sessionTestTimeout):
		t.Fatal("the leave never returned")
	}

	if got := broker.joinCount("d1"); got != 0 {
		t.Fatalf("the automatic join joined d1 %d times after the leave's adapter call, want none", got)
	}
	if !leaveResult.OK || leaveResult.Kind != opLeave {
		t.Fatalf("leave result = %+v, want an OK leave", leaveResult)
	}
}

func expectNoJoin(t *testing.T, broker *scriptedBroker, topic string, d time.Duration) {
	t.Helper()
	before := broker.joinCount(topic)
	time.Sleep(d)
	if got := broker.joinCount(topic); got != before {
		t.Fatalf("topic %q was joined %d more times, want none", topic, got-before)
	}
}

// startSessionOnRunning opens a session over an existing Running value.
func startSessionOnRunning(t *testing.T, running *Running, first bool, dt adapter.DefaultTopicsResult, broker *scriptedBroker) *testSession {
	t.Helper()
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.handlers())
	front := &fakeFrontend{}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := newSession(running, connector, front, first, dt)
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.start(ctx); err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(cancel)
	t.Cleanup(s.stop)
	return &testSession{server: server, broker: broker, front: front, s: s}
}

// TestRefusedRegistrationReopens checks that invalid_argument and
// permission_denied refusals are reopened and quota and internal refusals are
// left to the runtime.
func TestRefusedRegistrationReopens(t *testing.T) {
	withSessionTimeout(t, &reopenDelay, 20*time.Millisecond)
	tests := []struct {
		name string
		code codes.Code
		dc   localpb.ErrorCode
	}{
		{"invalid argument", codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT},
		{"permission denied", codes.PermissionDenied, localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
			conn := nextAgentConn(t, ts.server)
			conn.Refuse(tc.code, &localpb.ErrorDetail{Code: tc.dc, Message: "refused"})
			waitForSession(t, "the refused state", func() bool { return len(ts.front.snapshotStates()) >= 2 })

			next := nextAgentConn(t, ts.server)
			reg := next.First.GetRegistration()
			want := ts.running.Session()
			if reg.GetName() != want.Name || reg.GetStableId() != want.ID {
				t.Fatalf("reopened registration = name %q id %q, want %q %q",
					reg.GetName(), reg.GetStableId(), want.Name, want.ID)
			}
			if err := next.Complete("agent-2", "alice@hostA", false); err != nil {
				t.Fatalf("Complete: %v", err)
			}
		})
	}

	t.Run("quota is left to the runtime", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
		conn := nextAgentConn(t, ts.server)
		conn.Refuse(codes.ResourceExhausted, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Message: "too many agents",
		})
		waitForSession(t, "the connecting state with the refusal", func() bool {
			for _, st := range ts.front.snapshotStates() {
				if !st.Registered && st.Reason == "too many agents" {
					return true
				}
			}
			return false
		})
		expectNoAgent(t, ts.server, 100*time.Millisecond)
	})

	t.Run("internal is left to the runtime", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
		conn := nextAgentConn(t, ts.server)
		conn.Refuse(codes.Internal, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INTERNAL, Message: "broken",
		})
		waitForSession(t, "the connecting state with the refusal", func() bool {
			for _, st := range ts.front.snapshotStates() {
				if !st.Registered && st.Reason == "broken" {
					return true
				}
			}
			return false
		})
		expectNoAgent(t, ts.server, 100*time.Millisecond)
	})
}

// TestLocalRefusalIsShownAsRefused checks that a stored statement the SDK
// refuses locally is shown as a refusal and enters the reopen loop, not as a
// warning.
func TestLocalRefusalIsShownAsRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stored Session
		reason string
	}{
		{"bad name", Session{Name: "Bad Name", ID: "id-1"}, "the name contains whitespace"},
		{"empty stable id", Session{Name: "bot"}, "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
				Target: &localclient.Target{Path: filepath.Join(t.TempDir(), "unused.sock"), Kind: localclient.KindUser},
			})
			front := &fakeFrontend{}
			s := &session{
				stored:       tc.stored,
				client:       peers.NewClient(peers.ClientOptions{Connector: connector}),
				frontend:     front,
				refusedCh:    make(chan struct{}, 1),
				doneCh:       make(chan struct{}),
				registeredCh: make(chan struct{}),
			}
			if reg := s.openRegistration(nil); reg != nil {
				t.Fatalf("openRegistration = %v, want nil for a locally refused statement", reg)
			}
			states := front.snapshotStates()
			if len(states) != 1 || !states[0].Refused {
				t.Fatalf("states = %+v, want one refused state", states)
			}
			if states[0].Reason != tc.reason {
				t.Fatalf("refusal reason = %q, want %q", states[0].Reason, tc.reason)
			}
			select {
			case <-s.refusedCh:
			default:
				t.Fatal("the local refusal did not enter the reopen loop")
			}
		})
	}
}

// TestStopClosesRegistrationAndReleasesLock checks the end of a run.
func TestStopClosesRegistrationAndReleasesLock(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	conn := completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

	ts.s.stop()
	select {
	case <-conn.Done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("the registration stream stayed open after stop")
	}
	resumed, err := ts.store.Resume("alice")
	if err != nil {
		t.Fatalf("Resume after stop: %v", err)
	}
	closeRunning(t, resumed)
}

// TestOutputCallsDoNotOverlap checks that concurrent deliveries and operations
// never enter the front end at the same time.
func TestOutputCallsDoNotOverlap(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			ts.s.Deliver(context.Background(), peers.Message{From: "w@h", Text: "hi"})
		}()
		go func() {
			defer wg.Done()
			ts.s.do(context.Background(), operation{Kind: opListTopics})
		}()
	}
	wg.Wait()
	if got := ts.front.peak.Load(); got != 1 {
		t.Fatalf("front end calls overlapped: peak concurrency %d", got)
	}
}

// TestTopicConversion checks the conversion between the store's topic type and
// the adapter runtime's.
func TestTopicConversion(t *testing.T) {
	stored := []Topic{{Name: "t1", Public: true, Description: "one"}, {Name: "t2"}}
	converted := adapterTopics(stored)
	if len(converted) != len(stored) {
		t.Fatalf("converted %d topics, want %d", len(converted), len(stored))
	}
	back := chatTopics(converted)
	if !reflect.DeepEqual(back, stored) {
		t.Fatalf("round trip = %+v, want %+v", back, stored)
	}
	if adapterTopics(nil) != nil || chatTopics(nil) != nil {
		t.Fatal("converting nil did not give nil")
	}
}

// startFrontSession starts a session over running with an arbitrary front end
// and returns it with the fake Broker's server.
func startFrontSession(t *testing.T, running *Running, first bool, dt adapter.DefaultTopicsResult, broker *scriptedBroker, front frontend) (*session, *peerstest.Server) {
	t.Helper()
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.handlers())
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := newSession(running, connector, front, first, dt)
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.start(ctx); err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(cancel)
	t.Cleanup(s.stop)
	return s, server
}

// noticeLines returns the line-mode output lines whose type is no_topic.
func noticeLines(out *safeBuffer) []string {
	var lines []string
	for _, line := range strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n") {
		if strings.Contains(line, `"type":"no_topic"`) {
			lines = append(lines, line)
		}
	}
	return lines
}

// TestNoTopicNoticeLineModeRecord checks the byte-exact line-mode record of a
// session in no topic and that the registered state precedes it.
func TestNoTopicNoticeLineModeRecord(t *testing.T) {
	tests := []struct {
		name     string
		defaults []string
		dt       adapter.DefaultTopicsResult
		want     string
	}{
		{
			name: "no default topic",
			dt:   adapter.DefaultTopicsResult{},
			want: `{"type":"no_topic","default_topics":[],"message":"In no topic: no other agent can see this session; join one with the join operation and a topic name"}`,
		},
		{
			name:     "default topics with auto-join off",
			defaults: []string{"d1", "d2"},
			dt:       adapter.DefaultTopicsResult{Topics: []string{"d1", "d2"}, AutoJoinOff: true, Settled: true},
			want:     `{"type":"no_topic","default_topics":["d1","d2"],"message":"In no topic: no other agent can see this session; join one with the join operation and a topic name, or the default topic with a join without a name"}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := openTestStore(t)
			running := mustCreate(t, store, "alice", tc.defaults)
			out := &safeBuffer{}
			front := newLineMode(strings.NewReader(""), out)
			s, server := startFrontSession(t, running, true, tc.dt, &scriptedBroker{}, front)
			conn := nextAgentConn(t, server)
			if err := conn.Complete("agent-1", "alice@hostA", false); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			waitForSession(t, "the no-topic record", func() bool { return len(noticeLines(out)) > 0 })
			// The completion that wrote the record must have returned before the
			// count is taken: this call runs the same check and serializes on the
			// output lock behind it.
			s.onComplete(context.Background(), nil, false, false)
			got := noticeLines(out)
			if len(got) != 1 {
				t.Fatalf("got %d no_topic records, want 1: %q", len(got), got)
			}
			if got[0] != tc.want {
				t.Fatalf("no_topic record = %q, want %q", got[0], tc.want)
			}
			registered := -1
			notice := -1
			for i, line := range strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n") {
				if strings.Contains(line, `"type":"state"`) && strings.Contains(line, `"registered":true`) {
					registered = i
				}
				if line == tc.want {
					notice = i
				}
			}
			if registered < 0 || notice < registered {
				t.Fatalf("the no_topic record at line %d does not follow the registered state at line %d", notice, registered)
			}
		})
	}
}

// TestNoTopicNoticeInteractiveLine checks the interactive line of a session in
// no topic, in both its endings.
func TestNoTopicNoticeInteractiveLine(t *testing.T) {
	tests := []struct {
		name     string
		defaults []string
		dt       adapter.DefaultTopicsResult
		want     string
	}{
		{
			name: "no default topic",
			dt:   adapter.DefaultTopicsResult{},
			want: "In no topic: no other agent can see this session; join one with /join <topic>",
		},
		{
			name:     "default topics with auto-join off",
			defaults: []string{"d1"},
			dt:       adapter.DefaultTopicsResult{Topics: []string{"d1"}, AutoJoinOff: true, Settled: true},
			want:     "In no topic: no other agent can see this session; join one with /join <topic>, or the default topic with /join",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := openTestStore(t)
			running := mustCreate(t, store, "alice", tc.defaults)
			out := &safeBuffer{}
			front := newInteractive(strings.NewReader(""), out)
			front.ed.render = false
			s, server := startFrontSession(t, running, true, tc.dt, &scriptedBroker{}, front)
			conn := nextAgentConn(t, server)
			if err := conn.Complete("agent-1", "alice@hostA", false); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			waitForSession(t, "the no-topic line", func() bool {
				return strings.Contains(out.String(), "In no topic:")
			})
			// The completion that wrote the line must have returned before the
			// count is taken: this call runs the same check and serializes on the
			// output lock behind it.
			s.onComplete(context.Background(), nil, false, false)
			var noticed []string
			for _, line := range outputLines(out) {
				if strings.HasPrefix(line, "In no topic:") {
					noticed = append(noticed, line)
				}
			}
			if len(noticed) != 1 || noticed[0] != tc.want {
				t.Fatalf("no-topic lines = %q, want one %q", noticed, tc.want)
			}
			lines := outputLines(out)
			registered := -1
			notice := -1
			for i, line := range lines {
				if line == "Registered as alice@hostA" {
					registered = i
				}
				if line == tc.want {
					notice = i
				}
			}
			if registered < 0 || notice < registered {
				t.Fatalf("the line at %d does not follow the registration line at %d: %q", notice, registered, lines)
			}
		})
	}
}

// TestNoTopicNotice checks the moments at which the runner states that the
// session is in no topic.
func TestNoTopicNotice(t *testing.T) {
	t.Run("new session in no topic", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the no-topic notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })
		if got := ts.front.snapshotNoTopics()[0]; len(got) != 0 {
			t.Fatalf("notice defaults = %v, want none", got)
		}
		events := ts.front.snapshotEvents()
		if events[len(events)-1] != "no_topic" {
			t.Fatalf("events = %v, want the notice last", events)
		}
		records, _, err := ts.running.Records()
		if err != nil {
			t.Fatalf("Records: %v", err)
		}
		if len(records) != 0 {
			t.Fatalf("the notice appended %d records, want none", len(records))
		}
	})

	t.Run("default topics with auto-join off", func(t *testing.T) {
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, &scriptedBroker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the no-topic notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })
		if got := ts.front.snapshotNoTopics()[0]; !reflect.DeepEqual(got, []string{"d1"}) {
			t.Fatalf("notice defaults = %v, want [d1]", got)
		}
	})

	t.Run("auto-join succeeds", func(t *testing.T) {
		broker := &scriptedBroker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		waitForSession(t, "the default topic to reach the stored membership", func() bool {
			return len(ts.running.Session().Topics) == 1
		})
		// Run the first completion again synchronously: the topic memory is
		// already non-empty, so this call joins nothing and its check runs after
		// the completion's own check. The assertion below therefore cannot run
		// before a notice that check would write.
		ts.s.onComplete(context.Background(), nil, true, true)
		if got := ts.front.snapshotNoTopics(); len(got) != 0 {
			t.Fatalf("notices = %v, want none after the default topic was joined", got)
		}
	})

	t.Run("default topic join fails", func(t *testing.T) {
		broker := &scriptedBroker{joinFn: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return nil, status.Error(codes.PermissionDenied, "the Broker refused the topic")
		}}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		waitForSession(t, "the warning and the notice", func() bool {
			return len(ts.front.snapshotWarnings()) == 1 && len(ts.front.snapshotNoTopics()) == 1
		})
		events := ts.front.snapshotEvents()
		warning, notice := -1, -1
		for i, event := range events {
			switch event {
			case "warning":
				warning = i
			case "no_topic":
				notice = i
			}
		}
		if warning < 0 || notice < warning {
			t.Fatalf("events = %v, want the warning before the notice", events)
		}
	})

	t.Run("resumed with no stored topic", func(t *testing.T) {
		ts := setupTestSession(t, false, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the no-topic notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })
	})

	t.Run("resumed with a stored topic", func(t *testing.T) {
		store := openTestStore(t)
		running := mustCreate(t, store, "alice", nil)
		if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
			t.Fatalf("SaveTopics: %v", err)
		}
		closeRunning(t, running)
		resumed, err := store.Resume("alice")
		if err != nil {
			t.Fatalf("Resume: %v", err)
		}
		broker := &scriptedBroker{}
		ts := startSessionOnRunning(t, resumed, false, adapter.DefaultTopicsResult{}, broker)
		ts.store, ts.running = store, resumed
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the stored topic to be restored", func() bool { return broker.joinCount("t1") == 1 })
		// Run the check again synchronously: it serializes on the output lock
		// behind the completion's own check, so the assertion below cannot run
		// before a notice that check would write.
		ts.s.onComplete(context.Background(), nil, false, false)
		if got := ts.front.snapshotNoTopics(); len(got) != 0 {
			t.Fatalf("notices = %v, want none while the session is in a topic", got)
		}
	})

	t.Run("leave of the last topic", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the no-topic notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })
		ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t1"})
		waitForSession(t, "the join", func() bool { return len(ts.front.snapshotResults()) == 1 })
		before := len(ts.front.snapshotEvents())
		ts.s.do(context.Background(), operation{Kind: opLeave, Topic: "t1"})
		waitForSession(t, "the notice after the leave", func() bool {
			return len(ts.front.snapshotNoTopics()) == 2
		})
		events := ts.front.snapshotEvents()[before:]
		if len(events) != 2 || events[0] != "result" || events[1] != "no_topic" {
			t.Fatalf("events after the leave = %v, want result then no_topic", events)
		}
	})

	t.Run("leave while another topic remains", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the first notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })
		ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t1"})
		ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t2"})
		waitForSession(t, "both joins", func() bool { return len(ts.front.snapshotResults()) == 2 })
		ts.s.do(context.Background(), operation{Kind: opLeave, Topic: "t1"})
		waitForSession(t, "the leave", func() bool { return len(ts.front.snapshotResults()) == 3 })
		if got := ts.front.snapshotNoTopics(); len(got) != 1 {
			t.Fatalf("notices = %v, want only the first-registration notice", got)
		}
	})

	t.Run("a second completion does not repeat", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })

		reg, _, _, ok := ts.s.agent()
		if !ok {
			t.Fatal("the session holds no registration")
		}
		// The second completion is run synchronously, so the assertion follows
		// its return rather than a delay.
		ts.s.onComplete(context.Background(), reg, false, false)
		if got := ts.front.snapshotNoTopics(); len(got) != 1 {
			t.Fatalf("notices after the second completion = %v, want one", got)
		}
	})

	t.Run("a refused registration reopens without a repeat", func(t *testing.T) {
		withSessionTimeout(t, &reopenDelay, 20*time.Millisecond)
		broker := &scriptedBroker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		conn := completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })

		conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "refused",
		})
		next := nextAgentConn(t, ts.server)
		// The reopened handle reports first=true, but this run already completed
		// once: neither the notice nor the default-topic join runs again, even
		// though the Broker now reports auto_join.
		if err := next.Complete("agent-2", "alice@hostA", true); err != nil {
			t.Fatalf("Complete after the reopen: %v", err)
		}
		waitForSession(t, "the reopened registration", func() bool {
			reg, _, _, ok := ts.s.agent()
			return ok && reg != nil
		})
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) && broker.joinCount("d1") == 0 {
			time.Sleep(2 * time.Millisecond)
		}
		if got := broker.joinCount("d1"); got != 0 {
			t.Fatalf("topic d1 was joined %d times after the reopen, want none", got)
		}
		if got := ts.front.snapshotNoTopics(); len(got) != 1 {
			t.Fatalf("notices after the reopen = %v, want one", got)
		}
	})

	t.Run("a first completion whose callback was dropped", func(t *testing.T) {
		store := openTestStore(t)
		running := mustCreate(t, store, "alice", nil)
		front := &fakeFrontend{}
		s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedBroker{}, front)
		s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
		// The first completion's OnComplete callback never ran, so the next
		// completion, which the adapter reports with first=false, is the first
		// callback of the run and must still write the notice.
		s.onComplete(context.Background(), nil, false, false)
		waitForSession(t, "the notice", func() bool { return len(front.snapshotNoTopics()) == 1 })
	})

	for _, order := range []string{"hook before the check", "hook after the check"} {
		t.Run("a dropped stored topic, "+order, func(t *testing.T) {
			store := openTestStore(t)
			running := mustCreate(t, store, "alice", nil)
			if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
				t.Fatalf("SaveTopics: %v", err)
			}
			front := &fakeFrontend{}
			s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedBroker{}, front)
			s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
			if order == "hook before the check" {
				s.onMembership(nil)
				waitForSession(t, "the notice", func() bool { return len(front.snapshotNoTopics()) == 1 })
				s.onComplete(context.Background(), nil, true, false)
			} else {
				s.onComplete(context.Background(), nil, true, false)
				s.onMembership(nil)
			}
			waitForSession(t, "the notice", func() bool { return len(front.snapshotNoTopics()) == 1 })
			if got := front.snapshotNoTopics(); len(got) != 1 {
				t.Fatalf("notices = %v, want one in either order", got)
			}
		})
	}

	t.Run("a failed session file rewrite still reports", func(t *testing.T) {
		store := openTestStore(t)
		running := mustCreate(t, store, "alice", nil)
		if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
			t.Fatalf("SaveTopics: %v", err)
		}
		front := &fakeFrontend{}
		s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedBroker{}, front)
		s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
		path := filepath.Join(store.dir, running.Session().ID, "session.json")
		if err := os.Remove(path); err != nil {
			t.Fatalf("removing the session file: %v", err)
		}
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatalf("blocking the session file: %v", err)
		}
		s.onMembership(nil)
		waitForSession(t, "the warning and the notice", func() bool {
			return len(front.snapshotWarnings()) == 1 && len(front.snapshotNoTopics()) == 1
		})
		if warnings := front.snapshotWarnings(); !strings.Contains(warnings[0], "cannot store the topics of chat session") {
			t.Fatalf("warnings = %v", warnings)
		}
	})
}

// TestNoTopicNoticeWaitsForMembershipOperation checks that a join or leave run
// through do counts as an operation in flight until its result is written, so a
// notice the change defers follows the result.
func TestNoTopicNoticeWaitsForMembershipOperation(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
	waitForSession(t, "the first notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })

	var inFlight []int
	ts.front.mu.Lock()
	ts.front.resultFn = func(r opResult) {
		if r.Kind != opJoin && r.Kind != opLeave {
			return
		}
		ts.s.memMu.Lock()
		inFlight = append(inFlight, ts.s.membershipOps)
		ts.s.memMu.Unlock()
	}
	ts.front.mu.Unlock()

	ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t1"})
	waitForSession(t, "the join", func() bool { return len(ts.front.snapshotResults()) == 1 })
	before := len(ts.front.snapshotEvents())
	ts.s.do(context.Background(), operation{Kind: opLeave, Topic: "t1"})
	waitForSession(t, "the notice after the leave", func() bool {
		return len(ts.front.snapshotNoTopics()) == 2
	})

	if want := []int{1, 1}; !reflect.DeepEqual(inFlight, want) {
		t.Fatalf("operations in flight at the join and leave results = %v, want %v", inFlight, want)
	}
	events := ts.front.snapshotEvents()[before:]
	if len(events) != 2 || events[0] != "result" || events[1] != "no_topic" {
		t.Fatalf("events after the leave = %v, want result then no_topic", events)
	}
}

// TestNoTopicNoticeWaitsForRegisteredLine checks that a notice a membership
// change writes follows the run's registered state line.
func TestNoTopicNoticeWaitsForRegisteredLine(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	front := &fakeFrontend{}
	s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedBroker{}, front)

	done := make(chan struct{})
	go func() {
		s.onMembership(nil)
		close(done)
	}()
	waitForSession(t, "the emptied memory", func() bool {
		s.memMu.Lock()
		defer s.memMu.Unlock()
		return len(s.mem) == 0
	})
	// If the hook does not wait for the registered line it reaches the output
	// lock now. Yield to it and fail on a notice written before the line.
	for i := 0; i < 10000; i++ {
		if got := front.snapshotNoTopics(); len(got) != 0 {
			t.Fatalf("the notice was written before the registered line: %v", got)
		}
		runtime.Gosched()
	}
	s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
	select {
	case <-done:
	case <-time.After(sessionTestTimeout):
		t.Fatal("the membership hook did not finish after the registered line")
	}
	events := front.snapshotEvents()
	state := registeredStateEvent(events, front.snapshotStates())
	notice := -1
	for i, event := range events {
		if event == "no_topic" {
			notice = i
			break
		}
	}
	if state < 0 || notice < state {
		t.Fatalf("events = %v, want the registered state before the notice", events)
	}
}

// registeredStateEvent returns the index in events of the state event that
// carried the Registered state, pairing the state events with the states the
// front end recorded in the same order.
func registeredStateEvent(events []string, states []runState) int {
	registered := -1
	for i, st := range states {
		if st.Registered {
			registered = i
			break
		}
	}
	if registered < 0 {
		return -1
	}
	seen := 0
	for i, event := range events {
		if event != "state" {
			continue
		}
		if seen == registered {
			return i
		}
		seen++
	}
	return -1
}

// TestNoTopicNoticeWriteFailureEndsTheRun checks that a failed notice write
// ends the run with the output error.
func TestNoTopicNoticeWriteFailureEndsTheRun(t *testing.T) {
	failure := errors.New("standard output failed")
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	ts.front.mu.Lock()
	ts.front.noTopicErr = failure
	ts.front.mu.Unlock()
	conn := nextAgentConn(t, ts.server)
	if err := conn.Complete("agent-1", "alice@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case <-ts.s.done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("the failed notice write did not end the run")
	}
	if err := ts.s.err(); !errors.Is(err, failure) {
		t.Fatalf("run error = %v, want %v", err, failure)
	}
}

// TestNoTopicNoticeNotWrittenAfterTheRunEnds checks that a completion that runs
// after the run has ended writes nothing.
func TestNoTopicNoticeNotWrittenAfterTheRunEnds(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	front := &fakeFrontend{}
	s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedBroker{}, front)
	s.fail(errors.New("the run ended"))
	s.onComplete(context.Background(), nil, true, false)
	if got := front.snapshotNoTopics(); len(got) != 0 {
		t.Fatalf("notices after the run ended = %v, want none", got)
	}
}

// TestNoTopicHookWriteFailureEndsTheRun checks that a failed notice write from
// a membership change ends the run with the output error.
func TestNoTopicHookWriteFailureEndsTheRun(t *testing.T) {
	failure := errors.New("standard output failed")
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	front := &fakeFrontend{}
	s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedBroker{}, front)
	s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
	front.mu.Lock()
	front.noTopicErr = failure
	front.mu.Unlock()

	s.onMembership(nil)
	select {
	case <-s.done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("the failed notice write did not end the run")
	}
	if err := s.err(); !errors.Is(err, failure) {
		t.Fatalf("run error = %v, want %v", err, failure)
	}
}

// TestNoTopicFlushFailureEndsTheRun checks that a failed write of a notice a
// leave deferred to its result ends the run with the output error.
func TestNoTopicFlushFailureEndsTheRun(t *testing.T) {
	failure := errors.New("standard output failed")
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	broker := &scriptedBroker{}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	ts.store, ts.running = store, running
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
	waitForSession(t, "the stored topic to be restored", func() bool { return broker.joinCount("t1") == 1 })
	ts.front.mu.Lock()
	ts.front.noTopicErr = failure
	ts.front.mu.Unlock()

	ts.s.do(context.Background(), operation{Kind: opLeave, Topic: "t1"})
	select {
	case <-ts.s.done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("the failed notice write did not end the run")
	}
	if err := ts.s.err(); !errors.Is(err, failure) {
		t.Fatalf("run error = %v, want %v", err, failure)
	}
}

// TestReopenStartsFromTheMemory checks that a reopened registration restores
// the topics the hook last delivered, not the session file's stale list.
func TestReopenStartsFromTheMemory(t *testing.T) {
	withSessionTimeout(t, &reopenDelay, 20*time.Millisecond)
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	if err := running.SaveTopics([]Topic{{Name: "t1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	broker := &scriptedBroker{}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	ts.store, ts.running = store, running
	conn := completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
	waitForSession(t, "the stored topic to be restored", func() bool { return broker.joinCount("t1") == 1 })

	path := filepath.Join(store.dir, running.Session().ID, "session.json")
	if err := os.Remove(path); err != nil {
		t.Fatalf("removing the session file: %v", err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("blocking the session file: %v", err)
	}
	ts.s.do(context.Background(), operation{Kind: opLeave, Topic: "t1"})
	waitForSession(t, "the leave result and the notice", func() bool {
		return len(ts.front.snapshotResults()) == 1 && len(ts.front.snapshotNoTopics()) == 1
	})
	if got := running.Session().Topics; len(got) != 1 || got[0].Name != "t1" {
		t.Fatalf("the stored list = %v, want the stale t1", got)
	}

	conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "refused",
	})
	next := nextAgentConn(t, ts.server)
	if err := next.Complete("agent-2", "alice@hostA", false); err != nil {
		t.Fatalf("Complete after the reopen: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && broker.joinCount("t1") == 1 {
		time.Sleep(2 * time.Millisecond)
	}
	if got := broker.joinCount("t1"); got != 1 {
		t.Fatalf("topic t1 was joined %d times, want once", got)
	}
	if got := ts.front.snapshotNoTopics(); len(got) != 1 {
		t.Fatalf("notices = %v, want one", got)
	}
}

// TestServeReturnsOnOutputFailure checks that a failed result ends serve with
// the output error.
func TestServeReturnsOnOutputFailure(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	registerSession(t, ts)
	failure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.resultErr = failure
	ts.front.mu.Unlock()

	done := make(chan error, 1)
	go func() { done <- ts.s.serve() }()
	ts.s.do(context.Background(), operation{Kind: opListTopics})

	select {
	case err := <-done:
		if !errors.Is(err, failure) {
			t.Fatalf("serve returned %v, want %v", err, failure)
		}
	case <-time.After(sessionTestTimeout):
		t.Fatal("serve did not return after the output failure")
	}
}
