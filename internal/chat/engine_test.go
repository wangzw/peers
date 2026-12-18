package chat

import (
	"context"
	"encoding/json"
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
	"github.com/wangzw/peers/internal/testkit/scriptedbroker"
	"github.com/wangzw/peers/internal/testkit/systemtmp"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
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

// fakeEvents records what the engine shows and reports the output failures a
// test configures.
type fakeEvents struct {
	mu     sync.Mutex
	events []string

	startedName    string
	startedID      string
	startedCreated bool
	replays        []replayCall
	states         []RunState
	messages       []shownMessage
	results        []Result
	warnings       []string
	noTopics       [][]string

	messageFn  func(from, text string, at time.Time) (bool, error)
	resultFn   func(r Result)
	resultErr  error
	stateErr   error
	noTopicErr error
	warnErr    error

	active atomic.Int32
	peak   atomic.Int32
}

func (f *fakeEvents) enter() {
	n := f.active.Add(1)
	for {
		peak := f.peak.Load()
		if n <= peak || f.peak.CompareAndSwap(peak, n) {
			return
		}
	}
}

func (f *fakeEvents) leave() { f.active.Add(-1) }

// recordLocked appends an event; the caller holds f.mu. A recorder records its
// event in the same critical section that updates its own state, so a snapshot
// taken under f.mu sees both or neither.
func (f *fakeEvents) recordLocked(name string) {
	f.events = append(f.events, name)
}

func (f *fakeEvents) Started(name, id string, created bool) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.startedName, f.startedID, f.startedCreated = name, id, created
	f.recordLocked("started")
	f.mu.Unlock()
	return nil
}

func (f *fakeEvents) Replay(recs []Record, torn bool) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.replays = append(f.replays, replayCall{records: recs, torn: torn})
	f.recordLocked("replay")
	f.mu.Unlock()
	return nil
}

func (f *fakeEvents) State(s RunState) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.states = append(f.states, s)
	err := f.stateErr
	f.recordLocked("state")
	f.mu.Unlock()
	return err
}

func (f *fakeEvents) Message(from, text string, at time.Time) (bool, error) {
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

func (f *fakeEvents) Result(r Result) error {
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

func (f *fakeEvents) Warning(text string) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.warnings = append(f.warnings, text)
	err := f.warnErr
	f.recordLocked("warning")
	f.mu.Unlock()
	return err
}

func (f *fakeEvents) NoTopic(defaults []string) error {
	f.enter()
	defer f.leave()
	f.mu.Lock()
	f.noTopics = append(f.noTopics, append([]string(nil), defaults...))
	err := f.noTopicErr
	f.recordLocked("no_topic")
	f.mu.Unlock()
	return err
}

func (f *fakeEvents) snapshotStates() []RunState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]RunState(nil), f.states...)
}

func (f *fakeEvents) lastState() RunState {
	states := f.snapshotStates()
	if len(states) == 0 {
		return RunState{}
	}
	return states[len(states)-1]
}

func (f *fakeEvents) snapshotResults() []Result {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Result(nil), f.results...)
}

func (f *fakeEvents) lastResult() Result {
	results := f.snapshotResults()
	if len(results) == 0 {
		return Result{}
	}
	return results[len(results)-1]
}

func (f *fakeEvents) snapshotEvents() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.events...)
}

func (f *fakeEvents) snapshotMessages() []shownMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]shownMessage(nil), f.messages...)
}

func (f *fakeEvents) snapshotWarnings() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.warnings...)
}

func (f *fakeEvents) snapshotNoTopics() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]string, len(f.noTopics))
	for i, defaults := range f.noTopics {
		out[i] = append([]string(nil), defaults...)
	}
	return out
}

type testSession struct {
	store   *Store
	running *Running
	server  *peerstest.Server
	broker  *scriptedbroker.Broker
	front   *fakeEvents
	s       *Engine
}

func setupTestSession(t *testing.T, first bool, defaults []string, dt adapter.DefaultTopicsResult, broker *scriptedbroker.Broker) *testSession {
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
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.Handlers())
	front := &fakeEvents{}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := NewEngine(running, peers.NewClient(peers.ClientOptions{Connector: connector}), front, first, dt)
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Start(ctx); err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(cancel)
	t.Cleanup(s.Stop)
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())
	front := &fakeEvents{}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := NewEngine(resumed, peers.NewClient(peers.ClientOptions{Connector: connector}), front, false, adapter.DefaultTopicsResult{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(s.Stop)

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
	server := peerstest.Start(t, peerstest.SocketPath(t), (&scriptedbroker.Broker{}).Handlers())
	front := &fakeEvents{}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := NewEngine(resumed, peers.NewClient(peers.ClientOptions{Connector: connector}), front, false, adapter.DefaultTopicsResult{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(s.Stop)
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
		want RunState
	}{
		{"connecting without a reason", peers.State{Phase: peers.Connecting},
			RunState{Reason: "connecting to the Broker"}},
		{"connecting unavailable", peers.State{Phase: peers.Connecting, Err: unavail},
			RunState{Reason: unavail.Error()}},
		{"connecting refused", peers.State{Phase: peers.Connecting, Err: &peers.Error{Message: "older Broker"}},
			RunState{Reason: "older Broker"}},
		{"waiting with detail", peers.State{Phase: peers.Waiting, Err: &peers.Error{Code: peers.CodeNotRegistered, Message: "diagnostics only"}},
			RunState{Reason: "diagnostics only"}},
		{"waiting without detail", peers.State{Phase: peers.Waiting, Err: &peers.Error{Code: peers.CodeNotRegistered}},
			RunState{Reason: "the Broker runs with diagnostics only"}},
		{"waiting without a problem", peers.State{Phase: peers.Waiting},
			RunState{Reason: "the Broker runs with diagnostics only"}},
		{"refused", peers.State{Phase: peers.Refused, Err: &peers.Error{Message: "bad name"}},
			RunState{Reason: "bad name", Refused: true}},
		{"registered", peers.State{Phase: peers.Registered, Address: "alice@hostA"},
			RunState{Registered: true, Address: "alice@hostA"}},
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
	front := &fakeEvents{}
	s := NewEngine(running, nil, front, true, adapter.DefaultTopicsResult{})

	s.onState(peers.State{Phase: peers.Connecting})
	s.onState(peers.State{Phase: peers.Connecting})
	s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
	s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})

	states := front.snapshotStates()
	want := []RunState{{Reason: "connecting to the Broker"}, {Registered: true, Address: "alice@hostA"}}
	if !reflect.DeepEqual(states, want) {
		t.Fatalf("states = %+v, want %+v", states, want)
	}
}

// deliverAccepted drives one delivery through the engine and appends its record
// through the store, as the runtime does after an accepted message.
func deliverAccepted(t *testing.T, ts *testSession, m peers.Message) peers.Outcome {
	t.Helper()
	outcome := ts.s.Deliver(context.Background(), m)
	if outcome == peers.Accepted {
		_ = ts.s.store.AppendRecord(context.Background(), peers.Record{
			Dir: peers.Incoming, At: time.Now().UTC(), ID: m.ID, Peer: m.From, Text: m.Text,
		})
	}
	return outcome
}

// saveAndReportMembership saves topics through the store and reports them to the
// engine, as the runtime does after a membership change.
func saveAndReportMembership(t *testing.T, s *Engine, topics []peers.Topic) {
	t.Helper()
	_ = s.store.SaveTopics(context.Background(), topics)
	s.onMembership(topics)
}

// TestDeliverShowsRecordsAndAccepts checks that a delivery is shown, recorded
// and reported accepted.
func TestDeliverShowsRecordsAndAccepts(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)

	outcome := deliverAccepted(t, ts, peers.Message{From: "w@hostB", Text: "hi"})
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
			ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
			case <-ts.s.Done():
			default:
				t.Fatal("the failed write did not end the run")
			}
		})
	}
}

// TestDeliverAppendFailureStillAccepts checks that a failed record append shows
// a warning and still reports accepted.
func TestDeliverAppendFailureStillAccepts(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}

	if got := deliverAccepted(t, ts, peers.Message{From: "w@h", Text: "hi"}); got != peers.Accepted {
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}
	warningFailure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.warnErr = warningFailure
	ts.front.mu.Unlock()

	if got := deliverAccepted(t, ts, peers.Message{From: "w@h", Text: "hi"}); got != peers.Accepted {
		t.Fatalf("outcome = %v, want Accepted", got)
	}
	select {
	case <-ts.s.Done():
	default:
		t.Fatal("the failed warning write did not end the run")
	}
	if err := ts.s.Err(); !errors.Is(err, warningFailure) {
		t.Fatalf("run error = %v, want %v", err, warningFailure)
	}
}

// TestSendAppendWarningFailureEndsRun checks the same for a send's record.
func TestSendAppendWarningFailureEndsRun(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}
	warningFailure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.warnErr = warningFailure
	ts.front.mu.Unlock()

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hi"})
	select {
	case <-ts.s.Done():
	default:
		t.Fatal("the failed warning write did not end the run")
	}
	if err := ts.s.Err(); !errors.Is(err, warningFailure) {
		t.Fatalf("run error = %v, want %v", err, warningFailure)
	}
}

// expectWarningFailureEndedRun checks that a failed warning write ended the run
// with want and that stop returns.
func expectWarningFailureEndedRun(t *testing.T, ts *testSession, want error) {
	t.Helper()
	select {
	case <-ts.s.Done():
	default:
		t.Fatal("the failed warning write did not end the run")
	}
	if err := ts.s.Err(); !errors.Is(err, want) {
		t.Fatalf("run error = %v, want %v", err, want)
	}
	stopped := make(chan struct{})
	go func() {
		ts.s.Stop()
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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

	saveAndReportMembership(t, ts.s, []peers.Topic{{Name: "t1"}})

	expectWarningFailureEndedRun(t, ts, warningFailure)
}

// TestWarnFailureEndsRunWhenDefaultTopicJoinFails checks the warning a refused
// default-topic join writes on the first registration of a first run.
func TestWarnFailureEndsRunWhenDefaultTopicJoinFails(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	broker.JoinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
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
		case <-ts.s.Done():
			return true
		default:
			return false
		}
	})
	expectWarningFailureEndedRun(t, ts, warningFailure)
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
func droppedTopicBroker(t *testing.T, drop, message string) *scriptedbroker.Broker {
	t.Helper()
	broker := &scriptedbroker.Broker{}
	broker.JoinFn = func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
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
	broker := &scriptedbroker.Broker{}
	broker.JoinFn = func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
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
		return broker.JoinCount("t1") == 2 && len(resumed.Session().Topics) == 0
	})
	if got := ts.front.snapshotWarnings(); len(got) != 1 || got[0] != want {
		t.Fatalf("warnings = %q, want exactly %q", got, want)
	}
}

// TestOnDroppedAfterRunEndedWritesNothing checks that the dropped-topic hook
// writes no warning once the run has ended.
func TestOnDroppedAfterRunEndedWritesNothing(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
			broker := &scriptedbroker.Broker{}
			broker.JoinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return nil, tc.err
			}
			ts := startSessionOnRunning(t, resumed, false, adapter.DefaultTopicsResult{}, broker)
			ts.store, ts.running = store, resumed
			completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

			waitForSession(t, "the restoration to reach the Broker", func() bool {
				return broker.JoinCount("t1") >= tc.minJoins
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

// TestDeliveryTimeLimitReportsUncertain checks that a blocked message write
// makes the runtime report the delivery uncertain.
func TestDeliveryTimeLimitReportsUncertain(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	conn := completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

	entered := make(chan struct{})
	block := make(chan struct{})
	ts.front.mu.Lock()
	ts.front.messageFn = func(string, string, time.Time) (bool, error) {
		close(entered)
		<-block
		return false, nil
	}
	ts.front.mu.Unlock()

	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  1,
		MessageId:   "11111111-1111-4111-8111-111111111111",
		Sender:      "w@hostB",
		Text:        "hi",
		TimeLimitMs: 1000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(sessionTestTimeout):
		t.Fatal("the message never reached the front end")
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
	broker := &scriptedbroker.Broker{}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	ts.store = store
	ts.running = running
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

	waitForSession(t, "the stored topic to be restored", func() bool { return broker.JoinCount("t1") == 1 })

	ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t2"})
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

	ts.s.Do(context.Background(), Op{Kind: OpLeave, Topic: "t2"})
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	path := filepath.Join(sessionDir, "session.json")
	if err := os.Remove(path); err != nil {
		t.Fatalf("removing the session file: %v", err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("blocking the session file: %v", err)
	}

	saveAndReportMembership(t, ts.s, []peers.Topic{{Name: "t1"}})
	warnings := ts.front.snapshotWarnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0], "cannot store the topics of chat session") {
		t.Fatalf("warnings = %v", warnings)
	}
}

// TestAutoJoin checks when the first completion joins the stored default
// topics.
func TestAutoJoin(t *testing.T) {
	t.Run("first run with both switches", func(t *testing.T) {
		broker := &scriptedbroker.Broker{}
		ts := setupTestSession(t, true, []string{"d1", "d2"},
			adapter.DefaultTopicsResult{Topics: []string{"d1", "d2"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		waitForSession(t, "the default topics to be joined", func() bool {
			return broker.JoinCount("d1") == 1 && broker.JoinCount("d2") == 1
		})
	})

	t.Run("broker auto-join off", func(t *testing.T) {
		broker := &scriptedbroker.Broker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		expectNoJoin(t, broker, "d1", 100*time.Millisecond)
	})

	t.Run("project configuration off", func(t *testing.T) {
		broker := &scriptedbroker.Broker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, AutoJoinOff: true, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		expectNoJoin(t, broker, "d1", 100*time.Millisecond)
	})

	t.Run("already joined topic", func(t *testing.T) {
		broker := &scriptedbroker.Broker{}
		store := openTestStore(t)
		running := mustCreate(t, store, "alice", []string{"d1"})
		if err := running.SaveTopics([]Topic{{Name: "d1"}}); err != nil {
			t.Fatalf("SaveTopics: %v", err)
		}
		ts := startSessionOnRunning(t, running, true,
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		waitForSession(t, "the stored topic to be restored", func() bool { return broker.JoinCount("d1") == 1 })
		expectNoJoin(t, broker, "d1", 100*time.Millisecond)
	})

	t.Run("resumed session", func(t *testing.T) {
		broker := &scriptedbroker.Broker{}
		ts := setupTestSession(t, false, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		expectNoJoin(t, broker, "d1", 150*time.Millisecond)
	})

	t.Run("later completion", func(t *testing.T) {
		broker := &scriptedbroker.Broker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		waitForSession(t, "the default topic to be joined", func() bool { return broker.JoinCount("d1") == 1 })

		reg := ts.s.registration()
		if reg == nil {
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
	broker := &scriptedbroker.Broker{}
	ts := setupTestSession(t, true, []string{"d1"},
		adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)

	// Hold the first completion's callback at its first statement, so the
	// leave below finishes before the automatic join takes the lock.
	func() {
		ts.s.completeMu.Lock()
		defer ts.s.completeMu.Unlock()
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		ts.s.Do(context.Background(), Op{Kind: OpLeave})
	}()

	// The callback writes the no-topic notice when it joined nothing, so
	// either outcome shows that it has returned.
	waitForSession(t, "the automatic join to return", func() bool {
		return broker.JoinCount("d1") > 0 || len(ts.front.snapshotNoTopics()) > 0
	})
	if got := broker.JoinCount("d1"); got != 0 {
		t.Fatalf("the automatic join joined d1 %d times after the leave, want none", got)
	}
	result := ts.front.lastResult()
	if !result.OK || result.Kind != OpLeave {
		t.Fatalf("leave result = %+v, want an OK leave", result)
	}
	if got := ts.running.Session().Topics; len(got) != 0 {
		t.Fatalf("stored topics after the leave = %+v, want none", got)
	}

	// A join by name still joins the topic the automatic join skipped.
	ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "d1"})
	if got := broker.JoinCount("d1"); got != 1 {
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
	broker := &scriptedbroker.Broker{}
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
	var leaveResult Result
	leaveDone := make(chan struct{})
	go func() {
		leaveResult, _ = ts.s.runOperation(context.Background(), Op{Kind: OpLeave})
		close(leaveDone)
	}()

	waitForSession(t, "the automatic join to return", func() bool {
		return broker.JoinCount("d1") > 0 || len(ts.front.snapshotNoTopics()) > 0
	})
	close(autoJoinDone)
	select {
	case <-leaveDone:
	case <-time.After(sessionTestTimeout):
		t.Fatal("the leave never returned")
	}

	if got := broker.JoinCount("d1"); got != 0 {
		t.Fatalf("the automatic join joined d1 %d times after the leave's adapter call, want none", got)
	}
	if !leaveResult.OK || leaveResult.Kind != OpLeave {
		t.Fatalf("leave result = %+v, want an OK leave", leaveResult)
	}
}

func expectNoJoin(t *testing.T, broker *scriptedbroker.Broker, topic string, d time.Duration) {
	t.Helper()
	before := broker.JoinCount(topic)
	time.Sleep(d)
	if got := broker.JoinCount(topic); got != before {
		t.Fatalf("topic %q was joined %d more times, want none", topic, got-before)
	}
}

// startSessionOnRunning opens a session over an existing Running value.
func startSessionOnRunning(t *testing.T, running *Running, first bool, dt adapter.DefaultTopicsResult, broker *scriptedbroker.Broker) *testSession {
	t.Helper()
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.Handlers())
	front := &fakeEvents{}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := NewEngine(running, peers.NewClient(peers.ClientOptions{Connector: connector}), front, first, dt)
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Start(ctx); err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(cancel)
	t.Cleanup(s.Stop)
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
			ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
			front := &fakeEvents{}
			s := &Engine{
				stored:       tc.stored,
				client:       peers.NewClient(peers.ClientOptions{Connector: connector}),
				events:       front,
				refusedCh:    make(chan struct{}, 1),
				doneCh:       make(chan struct{}),
				registeredCh: make(chan struct{}),
			}
			if reg := s.openRegistration(); reg != nil {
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	conn := completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)

	ts.s.Stop()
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
			ts.s.Do(context.Background(), Op{Kind: OpListTopics})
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
func startFrontSession(t *testing.T, running *Running, first bool, dt adapter.DefaultTopicsResult, broker *scriptedbroker.Broker, front Events) (*Engine, *peerstest.Server) {
	t.Helper()
	server := peerstest.Start(t, peerstest.SocketPath(t), broker.Handlers())
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
	})
	s := NewEngine(running, peers.NewClient(peers.ClientOptions{Connector: connector}), front, first, dt)
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Start(ctx); err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(cancel)
	t.Cleanup(s.Stop)
	return s, server
}

// TestNoTopicNotice checks the moments at which the engine states that the
// session is in no topic.
func TestNoTopicNotice(t *testing.T) {
	t.Run("new session in no topic", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, &scriptedbroker.Broker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the no-topic notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })
		if got := ts.front.snapshotNoTopics()[0]; !reflect.DeepEqual(got, []string{"d1"}) {
			t.Fatalf("notice defaults = %v, want [d1]", got)
		}
	})

	t.Run("auto-join succeeds", func(t *testing.T) {
		broker := &scriptedbroker.Broker{}
		ts := setupTestSession(t, true, []string{"d1"},
			adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
		// The adapter saves the stored membership before its membership hook
		// updates the engine's topic memory, so wait for both: a completion run
		// in between would read the memory as empty and write the notice this
		// test forbids.
		waitForSession(t, "the default topic to reach the stored membership and the engine's topic memory", func() bool {
			return len(ts.running.Session().Topics) == 1 && len(ts.s.memoryTopics()) == 1
		})
		// Run the first completion again synchronously. The topic memory holds
		// d1, so this call joins nothing and its check writes no notice.
		ts.s.onComplete(context.Background(), nil, true, true)
		if got := ts.front.snapshotNoTopics(); len(got) != 0 {
			t.Fatalf("notices = %v, want none after the default topic was joined", got)
		}
	})

	t.Run("default topic join fails", func(t *testing.T) {
		broker := &scriptedbroker.Broker{JoinFn: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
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
		ts := setupTestSession(t, false, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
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
		broker := &scriptedbroker.Broker{}
		ts := startSessionOnRunning(t, resumed, false, adapter.DefaultTopicsResult{}, broker)
		ts.store, ts.running = store, resumed
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the stored topic to be restored", func() bool { return broker.JoinCount("t1") == 1 })
		// Run the check again synchronously: it serializes on the output lock
		// behind the completion's own check, so the assertion below cannot run
		// before a notice that check would write.
		ts.s.onComplete(context.Background(), nil, false, false)
		if got := ts.front.snapshotNoTopics(); len(got) != 0 {
			t.Fatalf("notices = %v, want none while the session is in a topic", got)
		}
	})

	t.Run("leave of the last topic", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the no-topic notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })
		ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t1"})
		waitForSession(t, "the join", func() bool { return len(ts.front.snapshotResults()) == 1 })
		before := len(ts.front.snapshotEvents())
		ts.s.Do(context.Background(), Op{Kind: OpLeave, Topic: "t1"})
		waitForSession(t, "the notice after the leave", func() bool {
			return len(ts.front.snapshotNoTopics()) == 2
		})
		events := ts.front.snapshotEvents()[before:]
		if len(events) != 2 || events[0] != "result" || events[1] != "no_topic" {
			t.Fatalf("events after the leave = %v, want result then no_topic", events)
		}
	})

	t.Run("leave while another topic remains", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the first notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })
		ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t1"})
		ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t2"})
		waitForSession(t, "both joins", func() bool { return len(ts.front.snapshotResults()) == 2 })
		ts.s.Do(context.Background(), Op{Kind: OpLeave, Topic: "t1"})
		waitForSession(t, "the leave", func() bool { return len(ts.front.snapshotResults()) == 3 })
		if got := ts.front.snapshotNoTopics(); len(got) != 1 {
			t.Fatalf("notices = %v, want only the first-registration notice", got)
		}
	})

	t.Run("a second completion does not repeat", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
		completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
		waitForSession(t, "the notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })

		reg := ts.s.registration()
		if reg == nil {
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
		broker := &scriptedbroker.Broker{}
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
			return ts.s.registeredNow()
		})
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) && broker.JoinCount("d1") == 0 {
			time.Sleep(2 * time.Millisecond)
		}
		if got := broker.JoinCount("d1"); got != 0 {
			t.Fatalf("topic d1 was joined %d times after the reopen, want none", got)
		}
		if got := ts.front.snapshotNoTopics(); len(got) != 1 {
			t.Fatalf("notices after the reopen = %v, want one", got)
		}
	})

	t.Run("a first completion whose callback was dropped", func(t *testing.T) {
		store := openTestStore(t)
		running := mustCreate(t, store, "alice", nil)
		front := &fakeEvents{}
		s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{}, front)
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
			front := &fakeEvents{}
			s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{}, front)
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
		front := &fakeEvents{}
		s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{}, front)
		s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
		path := filepath.Join(store.dir, running.Session().ID, "session.json")
		if err := os.Remove(path); err != nil {
			t.Fatalf("removing the session file: %v", err)
		}
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatalf("blocking the session file: %v", err)
		}
		saveAndReportMembership(t, s, nil)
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
	waitForSession(t, "the first notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })

	var inFlight []int
	ts.front.mu.Lock()
	ts.front.resultFn = func(r Result) {
		if r.Kind != OpJoin && r.Kind != OpLeave {
			return
		}
		ts.s.memMu.Lock()
		inFlight = append(inFlight, ts.s.membershipOps)
		ts.s.memMu.Unlock()
	}
	ts.front.mu.Unlock()

	ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t1"})
	waitForSession(t, "the join", func() bool { return len(ts.front.snapshotResults()) == 1 })
	before := len(ts.front.snapshotEvents())
	ts.s.Do(context.Background(), Op{Kind: OpLeave, Topic: "t1"})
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
	front := &fakeEvents{}
	s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{}, front)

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
func registeredStateEvent(events []string, states []RunState) int {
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	ts.front.mu.Lock()
	ts.front.noTopicErr = failure
	ts.front.mu.Unlock()
	conn := nextAgentConn(t, ts.server)
	if err := conn.Complete("agent-1", "alice@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case <-ts.s.Done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("the failed notice write did not end the run")
	}
	if err := ts.s.Err(); !errors.Is(err, failure) {
		t.Fatalf("run error = %v, want %v", err, failure)
	}
}

// TestNoTopicNoticeNotWrittenAfterTheRunEnds checks that a completion that runs
// after the run has ended writes nothing.
func TestNoTopicNoticeNotWrittenAfterTheRunEnds(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	front := &fakeEvents{}
	s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{}, front)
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
	front := &fakeEvents{}
	s, _ := startFrontSession(t, running, true, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{}, front)
	s.onState(peers.State{Phase: peers.Registered, Address: "alice@hostA"})
	front.mu.Lock()
	front.noTopicErr = failure
	front.mu.Unlock()

	s.onMembership(nil)
	select {
	case <-s.Done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("the failed notice write did not end the run")
	}
	if err := s.Err(); !errors.Is(err, failure) {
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
	broker := &scriptedbroker.Broker{}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	ts.store, ts.running = store, running
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
	waitForSession(t, "the stored topic to be restored", func() bool { return broker.JoinCount("t1") == 1 })
	ts.front.mu.Lock()
	ts.front.noTopicErr = failure
	ts.front.mu.Unlock()

	ts.s.Do(context.Background(), Op{Kind: OpLeave, Topic: "t1"})
	select {
	case <-ts.s.Done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("the failed notice write did not end the run")
	}
	if err := ts.s.Err(); !errors.Is(err, failure) {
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
	broker := &scriptedbroker.Broker{}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	ts.store, ts.running = store, running
	conn := completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
	waitForSession(t, "the stored topic to be restored", func() bool { return broker.JoinCount("t1") == 1 })

	path := filepath.Join(store.dir, running.Session().ID, "session.json")
	if err := os.Remove(path); err != nil {
		t.Fatalf("removing the session file: %v", err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("blocking the session file: %v", err)
	}
	ts.s.Do(context.Background(), Op{Kind: OpLeave, Topic: "t1"})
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
	for time.Now().Before(deadline) && broker.JoinCount("t1") == 1 {
		time.Sleep(2 * time.Millisecond)
	}
	if got := broker.JoinCount("t1"); got != 1 {
		t.Fatalf("topic t1 was joined %d times, want once", got)
	}
	if got := ts.front.snapshotNoTopics(); len(got) != 1 {
		t.Fatalf("notices = %v, want one", got)
	}
}

// TestServeReturnsOnOutputFailure checks that a failed result ends the run with
// the output error.
func TestServeReturnsOnOutputFailure(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)
	failure := errors.New("standard output failed")
	ts.front.mu.Lock()
	ts.front.resultErr = failure
	ts.front.mu.Unlock()

	ts.s.Do(context.Background(), Op{Kind: OpListTopics})

	select {
	case <-ts.s.Done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("the run did not end after the output failure")
	}
	if err := ts.s.Err(); !errors.Is(err, failure) {
		t.Fatalf("run error = %v, want %v", err, failure)
	}
}

// TestRecordInAtComesFromTheMessageTime checks that an incoming record keeps the
// time the engine showed the message, to the millisecond.
func TestRecordInAtComesFromTheMessageTime(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	conn := registerSession(t, ts)
	shown := make(chan time.Time, 1)
	ts.front.mu.Lock()
	ts.front.messageFn = func(_ string, _ string, at time.Time) (bool, error) {
		shown <- at
		time.Sleep(2 * time.Millisecond)
		return true, nil
	}
	ts.front.mu.Unlock()

	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  1,
		MessageId:   "11111111-1111-4111-8111-111111111111",
		Sender:      "w@hostB",
		Text:        "hi",
		TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	waitForSession(t, "the incoming record", func() bool {
		return len(storedRecordLines(t, ts.store, ts.running)) == 1
	})
	messageAt := <-shown
	recordAt, err := time.Parse(recordTimeLayout, recordAtOf(t, storedRecordLines(t, ts.store, ts.running)[0]))
	if err != nil {
		t.Fatalf("parsing the incoming record time: %v", err)
	}
	if !recordAt.Equal(messageAt) {
		t.Fatalf("incoming record time %v does not equal the message time %v", recordAt, messageAt)
	}
}

// TestLateDeliveryStillRecordsIncoming checks that a message shown after its
// delivery time limit still gets an incoming record.
func TestLateDeliveryStillRecordsIncoming(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	conn := registerSession(t, ts)
	entered := make(chan struct{})
	release := make(chan struct{})
	ts.front.mu.Lock()
	ts.front.messageFn = func(string, string, time.Time) (bool, error) {
		close(entered)
		<-release
		return true, nil
	}
	ts.front.mu.Unlock()

	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  1,
		MessageId:   "11111111-1111-4111-8111-111111111111",
		Sender:      "w@hostB",
		Text:        "hi",
		TimeLimitMs: 1000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(sessionTestTimeout):
		t.Fatal("the message never reached the front end")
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
	close(release)
	waitForSession(t, "the incoming record", func() bool {
		return len(storedRecordLines(t, ts.store, ts.running)) == 1
	})
	rec := recordAtOf(t, storedRecordLines(t, ts.store, ts.running)[0])
	if rec == "" {
		t.Fatal("the incoming record carries no time")
	}
}

// TestDefaultTopicJoinFailureWarns checks that a default-topic join the Broker
// refuses on the first registration gives one warning with the failed join's
// text.
func TestDefaultTopicJoinFailureWarns(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	broker.JoinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "unknown topic",
		})
	}
	ts := setupTestSession(t, true, []string{"d1"},
		adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
	waitForSession(t, "the warning", func() bool { return len(ts.front.snapshotWarnings()) == 1 })
	if got := ts.front.snapshotWarnings()[0]; got != "Join failed: unknown topic (code: invalid_argument)" {
		t.Fatalf("warning = %q", got)
	}
}

// TestDroppedTopicWarningKeepsControlCharacters checks that a control character
// in the Broker's text reaches the warning unchanged.
func TestDroppedTopicWarningKeepsControlCharacters(t *testing.T) {
	_, running := resumeWithTopics(t, []Topic{{Name: "t1"}})
	broker := &scriptedbroker.Broker{}
	broker.JoinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "unknown\x1btopic",
		})
	}
	ts := startSessionOnRunning(t, running, false, adapter.DefaultTopicsResult{}, broker)
	conn := nextAgentConn(t, ts.server)
	if err := conn.Complete("agent-1", "alice@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitForSession(t, "the warning", func() bool { return len(ts.front.snapshotWarnings()) >= 1 })
	if got := ts.front.snapshotWarnings()[0]; !strings.Contains(got, "unknown\x1btopic") {
		t.Fatalf("warning = %q, want the control character unchanged", got)
	}
}

// TestEngineEventsSequence drives the engine through registration, a send, a
// delivery, a join, a leave to no topic and a stop with only the events
// interface and the fake Broker, and checks the order of the events.
func TestEngineEventsSequence(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	conn := completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
	waitForSession(t, "the first no-topic notice", func() bool { return len(ts.front.snapshotNoTopics()) == 1 })

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
	waitForSession(t, "the send result", func() bool { return len(ts.front.snapshotResults()) >= 1 })

	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  2,
		MessageId:   "22222222-2222-4222-8222-222222222222",
		Sender:      "w@hostB",
		Text:        "hi",
		TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	waitForSession(t, "the message", func() bool { return len(ts.front.snapshotMessages()) >= 1 })

	ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t1"})
	waitForSession(t, "the join result", func() bool { return len(ts.front.snapshotResults()) >= 2 })
	ts.s.Do(context.Background(), Op{Kind: OpLeave, Topic: "t1"})
	waitForSession(t, "the leave result and the no-topic notice", func() bool {
		return len(ts.front.snapshotResults()) >= 3 && len(ts.front.snapshotNoTopics()) >= 2
	})

	ts.s.Stop()
	select {
	case <-ts.s.Done():
	case <-time.After(sessionTestTimeout):
		t.Fatal("Stop did not end the engine")
	}

	assertEvents(t, ts.front.snapshotEvents(),
		[]string{"started", "state", "state", "no_topic", "result", "message", "result", "result", "no_topic"})
}

// assertEvents checks the exact sequence of events.
func assertEvents(t *testing.T, got, want []string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

// recordTimePlaceholder stands in for a message record line's time field.
const recordTimePlaceholder = "<time>"

// storedRecordLines returns the raw lines of the session's message record.
func storedRecordLines(t *testing.T, store *Store, running *Running) []string {
	t.Helper()
	path := filepath.Join(store.dir, running.Session().ID, "messages.jsonl")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("reading the message record: %v", err)
	}
	text := strings.TrimSuffix(string(data), "\n")
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

// recordAtOf returns the at field of one message record line.
func recordAtOf(t *testing.T, line string) string {
	t.Helper()
	var wire struct {
		At string `json:"at"`
	}
	if err := json.Unmarshal([]byte(line), &wire); err != nil {
		t.Fatalf("decoding the record line %q: %v", line, err)
	}
	return wire.At
}

// assertRecordLines compares message record lines with want, whose time field is
// recordTimePlaceholder; every other byte must match.
func assertRecordLines(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d record lines, want %d: %q", len(got), len(want), got)
	}
	for i := range want {
		at := recordAtOf(t, got[i])
		if _, err := time.Parse(recordTimeLayout, at); err != nil {
			t.Fatalf("record line %d has at %q: %v", i, at, err)
		}
		line := strings.Replace(got[i], `"at":"`+at+`"`, `"at":"`+recordTimePlaceholder+`"`, 1)
		if line != want[i] {
			t.Fatalf("record line %d = %q, want %q", i, line, want[i])
		}
	}
}

// TestRecordLines pins the message record line of every send and delivery
// outcome.
func TestRecordLines(t *testing.T) {
	t.Run("out sent", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
		registerSession(t, ts)
		ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
		assertRecordLines(t, storedRecordLines(t, ts.store, ts.running), []string{
			`{"at":"<time>","dir":"out","peer":"w@hostB","text":"hello","result":"sent"}`,
		})
	})

	t.Run("out not sent by the Broker", func(t *testing.T) {
		broker := &scriptedbroker.Broker{}
		broker.SendFn = func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return nil, peerstest.ErrorStatus(codes.NotFound, &localpb.ErrorDetail{
				Code: localpb.ErrorCode_ERROR_CODE_NOT_FOUND, Message: "no such agent",
			})
		}
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
		registerSession(t, ts)
		ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
		assertRecordLines(t, storedRecordLines(t, ts.store, ts.running), []string{
			`{"at":"<time>","dir":"out","peer":"w@hostB","text":"hello","result":"not_sent","error":"Not sent: no such agent (code: not_found)"}`,
		})
	})

	t.Run("out not registered", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
		nextAgentConn(t, ts.server)
		waitForSession(t, "the connecting state", func() bool { return len(ts.front.snapshotStates()) >= 1 })
		ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
		assertRecordLines(t, storedRecordLines(t, ts.store, ts.running), []string{
			`{"at":"<time>","dir":"out","peer":"w@hostB","text":"hello","result":"not_sent","error":"Not sent: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)"}`,
		})
	})

	t.Run("out unknown", func(t *testing.T) {
		withSessionTimeout(t, &sendTimeout, 20*time.Millisecond)
		broker := &scriptedbroker.Broker{}
		broker.SendFn = func(ctx context.Context, _ *localpb.SendRequest) (*localpb.SendResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
		registerSession(t, ts)
		ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
		// Whichever transport event ends the send first decides the Broker's
		// explanation, so the line pins the result, the leading phrase and the
		// code, not that explanation.
		lines := storedRecordLines(t, ts.store, ts.running)
		if len(lines) != 1 {
			t.Fatalf("got %d record lines, want 1: %q", len(lines), lines)
		}
		var rec Record
		if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
			t.Fatalf("decoding the record line %q: %v", lines[0], err)
		}
		if rec.Dir != DirOut || rec.Peer != "w@hostB" || rec.Text != "hello" || rec.Result != ResultUnknown {
			t.Fatalf("record = %+v", rec)
		}
		if !strings.HasPrefix(rec.Error, "Delivery unknown: ") {
			t.Fatalf("error = %q, want a Delivery unknown line", rec.Error)
		}
		if !strings.HasSuffix(rec.Error, " (code: "+codeDeliveryUnknown+")") {
			t.Fatalf("error = %q, want code %s", rec.Error, codeDeliveryUnknown)
		}
	})

	t.Run("in delivered", func(t *testing.T) {
		ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
		conn := registerSession(t, ts)
		if err := conn.Deliver(&localpb.Delivery{
			DeliveryId:  1,
			MessageId:   "11111111-1111-4111-8111-111111111111",
			Sender:      "worker@hostB#9f8e7d6c5b4a",
			Text:        "hi",
			TimeLimitMs: 5000,
		}); err != nil {
			t.Fatalf("Deliver: %v", err)
		}
		waitForSession(t, "the incoming record", func() bool {
			return len(storedRecordLines(t, ts.store, ts.running)) == 1
		})
		assertRecordLines(t, storedRecordLines(t, ts.store, ts.running), []string{
			`{"at":"<time>","dir":"in","peer":"worker@hostB#9f8e7d6c5b4a","text":"hi"}`,
		})
	})
}

// TestRecordSendAppendWarningOrder pins the order of a send's result line and
// the warning of a failed record append.
func TestRecordSendAppendWarningOrder(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
	events := ts.front.snapshotEvents()
	if len(events) < 2 || events[len(events)-2] != "result" || events[len(events)-1] != "warning" {
		t.Fatalf("events = %v, want the warning right after the result", events)
	}
	warnings := ts.front.snapshotWarnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0], "cannot append to the message record of chat session") {
		t.Fatalf("warnings = %v", warnings)
	}
}

// TestRecordDeliveryAppendWarningOrder pins the order of a delivered message
// line, the warning of a failed record append, and the ACCEPTED report.
func TestRecordDeliveryAppendWarningOrder(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	conn := registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}

	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  1,
		MessageId:   "11111111-1111-4111-8111-111111111111",
		Sender:      "w@hostB",
		Text:        "hi",
		TimeLimitMs: 5000,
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
		if report.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
			t.Fatalf("outcome = %v, want accepted", report.GetOutcome())
		}
		break
	}

	events := ts.front.snapshotEvents()
	for i, name := range events {
		if name != "message" {
			continue
		}
		if i+1 >= len(events) || events[i+1] != "warning" {
			t.Fatalf("events = %v, want the warning right after the message", events)
		}
	}
	warnings := ts.front.snapshotWarnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0], "cannot append to the message record of chat session") {
		t.Fatalf("warnings = %v", warnings)
	}
}

// fileTestFingerprint is the full fingerprint the file-transfer test agents put
// after "@", so the offer check accepts their unique addresses.
const fileTestFingerprint = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// fileSession is a running chat session and a second agent on the same test
// server, with a FileRoute carrying file messages between them.
type fileSession struct {
	*testSession
	sender     *peers.Agent
	workDir    string
	chatAddr   string
	senderAddr string
}

// setupFileSession starts a chat session and a sender agent that share one test
// server, in a directory of its own so the receiving directory is isolated.
func setupFileSession(t *testing.T) *fileSession {
	t.Helper()
	workDir := systemtmp.Dir(t)
	t.Chdir(workDir)

	store := openTestStore(t)
	running := mustCreate(t, store, "alice", nil)
	route := peerstest.NewFileRoute()
	policy := peerstest.DefaultFilePolicy()
	policy.MinFreeMib = 0
	server := peerstest.Start(t, peerstest.SocketPath(t), peerstest.Handlers{
		Send: func(ctx context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
			resp, err := route.Send(ctx, req)
			if err != nil {
				t.Logf("file route: agent=%q to=%q: %v", req.GetAgentId(), req.GetToAddress(), err)
			}
			return resp, err
		},
		GetFilePolicy:   peerstest.FilePolicyAnswer(policy),
		ReportFileEvent: peerstest.FileEventAnswer(),
	})
	newClient := func() *peers.Client {
		return peers.NewClient(peers.ClientOptions{Connector: localclient.NewConnectorWith(localclient.ConnectorOptions{
			Target: &localclient.Target{Path: server.Path(), Kind: localclient.KindUser},
		})})
	}

	front := &fakeEvents{}
	chatAddr := "alice@" + fileTestFingerprint
	chatClient := newClient()
	t.Cleanup(func() { _ = chatClient.Close() })
	s := NewEngine(running, chatClient, front, true, adapter.DefaultTopicsResult{})
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Start(ctx); err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(cancel)
	t.Cleanup(s.Stop)
	chatConn := nextAgentConn(t, server)
	if err := chatConn.Complete("chat-1", chatAddr, false); err != nil {
		t.Fatalf("complete the chat registration: %v", err)
	}
	route.Attach(chatConn, "chat-1", chatAddr)
	waitForSession(t, "the chat registration", func() bool { return front.lastState().Registered })

	senderClient := newClient()
	senderAddr := "bob@" + fileTestFingerprint
	sender, err := senderClient.Register(peers.AgentOptions{Name: "bob", StableID: "sender-1"},
		peers.HandlerFunc(func(context.Context, peers.Message) peers.Outcome { return peers.Accepted }))
	if err != nil {
		t.Fatalf("register the sender: %v", err)
	}
	t.Cleanup(func() {
		sender.Close()
		_ = senderClient.Close()
	})
	senderConn := nextAgentConn(t, server)
	if err := senderConn.Complete("sender-1", senderAddr, false); err != nil {
		t.Fatalf("complete the sender registration: %v", err)
	}
	route.Attach(senderConn, "sender-1", senderAddr)
	waitForSession(t, "the sender registration", func() bool { return sender.State().Phase == peers.Registered })

	return &fileSession{
		testSession: &testSession{store: store, running: running, server: server, front: front, s: s},
		sender:      sender,
		workDir:     workDir,
		chatAddr:    chatAddr,
		senderAddr:  senderAddr,
	}
}

// writeSourceFile writes content to a new file named name under dir and returns
// its path.
func writeSourceFile(t *testing.T, dir, name string, content []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write source file: %v", err)
	}
	return path
}

// waitForNotice waits until a notice whose text holds want has been shown, and
// returns it. File work runs on the SDK's goroutines, so the wait allows twice
// the session timeout.
func waitForNotice(t *testing.T, front *fakeEvents, want string) shownMessage {
	t.Helper()
	deadline := time.Now().Add(2 * sessionTestTimeout)
	for time.Now().Before(deadline) {
		for _, m := range front.snapshotMessages() {
			if m.from == envelope.FileNoticeSender && strings.Contains(m.text, want) {
				return m
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	var seen []string
	for _, m := range front.snapshotMessages() {
		if m.from == envelope.FileNoticeSender {
			parts := strings.SplitN(m.text, "\n", 2)
			seen = append(seen, parts[len(parts)-1])
		}
	}
	t.Fatalf("timed out waiting for a notice holding %s; saw %d notices: %v", want, len(seen), seen)
	return shownMessage{}
}

// TestHandleFileShowsAndRecordsNotice checks that a file event's notice is
// shown as an arriving message from the fixed sender and appended as an
// incoming record with that sender.
func TestHandleFileShowsAndRecordsNotice(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)

	const notice = "file transfer: the transfer completed; the JSON object below gives its size and SHA-256.\n" +
		`{"event":"completed","peer":"bob@hostB","name":"report.txt"}`
	ts.s.HandleFile(context.Background(), peers.FileEvent{Kind: peers.FileCompleted, Notice: notice})

	messages := ts.front.snapshotMessages()
	if len(messages) != 1 || messages[0].from != envelope.FileNoticeSender || messages[0].text != notice {
		t.Fatalf("messages = %+v, want one notice from %q", messages, envelope.FileNoticeSender)
	}
	records, _, err := ts.running.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %+v, want one", records)
	}
	got := records[0]
	if got.Dir != DirIn || got.Peer != envelope.FileNoticeSender || got.Text != notice || got.Result != "" {
		t.Fatalf("record = %+v, want an incoming notice from %q", got, envelope.FileNoticeSender)
	}
}

// TestHandleFileAppendFailureWarns checks that a notice whose record append
// fails is still shown and writes the warning line.
func TestHandleFileAppendFailureWarns(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	registerSession(t, ts)
	sessionDir := filepath.Join(ts.store.dir, ts.running.Session().ID)
	if err := os.Mkdir(filepath.Join(sessionDir, "messages.jsonl"), 0o700); err != nil {
		t.Fatalf("blocking the message record: %v", err)
	}

	ts.s.HandleFile(context.Background(), peers.FileEvent{Kind: peers.FileCompleted, Notice: "notice"})
	if messages := ts.front.snapshotMessages(); len(messages) != 1 {
		t.Fatalf("messages = %+v, want one", messages)
	}
	warnings := ts.front.snapshotWarnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0], "cannot append to the message record of chat session") {
		t.Fatalf("warnings = %v", warnings)
	}
}

// TestFileOfferNoticeArrives checks that an offer delivered to the chat agent
// brings a notice from the fixed sender, with the sender's note quoted.
func TestFileOfferNoticeArrives(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hello"))
	note := "first line\nsecond line" + string(rune(0x202E))
	if _, err := fs.sender.SendFile(context.Background(), fs.chatAddr, path,
		peers.FileOptions{Note: note}); err != nil {
		t.Fatalf("SendFile: %v", err)
	}

	notice := waitForNotice(t, fs.front, "offers a file")
	if !strings.Contains(notice.text, "/accept and /decline") {
		t.Fatalf("notice %q does not carry this program's answering commands", notice.text)
	}
	if !strings.Contains(notice.text, "u000a") || !strings.Contains(notice.text, "u202e") {
		t.Fatalf("notice %q does not quote the note's newline and U+202E", notice.text)
	}
	if strings.ContainsRune(notice.text, 0x202E) {
		t.Fatalf("notice %q carries a raw U+202E", notice.text)
	}
	rec := waitForNoticeRecord(t, fs.running, notice.text)
	if rec.Dir != DirIn || rec.Peer != envelope.FileNoticeSender || rec.Result != "" {
		t.Fatalf("record = %+v, want the offer notice recorded as incoming", rec)
	}
}

// waitForNoticeRecord waits until the session's record holds an incoming notice
// with text, and returns it.
func waitForNoticeRecord(t *testing.T, running *Running, text string) Record {
	t.Helper()
	deadline := time.Now().Add(2 * sessionTestTimeout)
	for time.Now().Before(deadline) {
		records, _, err := running.Records()
		if err != nil {
			t.Fatalf("Records: %v", err)
		}
		for _, rec := range records {
			if rec.Dir == DirIn && rec.Peer == envelope.FileNoticeSender && rec.Text == text {
				return rec
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("the notice was not appended to the message record")
	return Record{}
}

// TestFileReceivedNoticeCarriesLocalPath checks that accepting an offer writes
// the file in the receiving directory and that the received notice names its
// local path.
func TestFileReceivedNoticeCarriesLocalPath(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hello"))
	offer, err := fs.sender.SendFile(context.Background(), fs.chatAddr, path, peers.FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitForNotice(t, fs.front, "offers a file")

	dir, err := fs.s.registration().AcceptFile(context.Background(), offer.OfferID)
	if err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	waitForNotice(t, fs.front, "file arrived")

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	if len(entries) != 1 {
		t.Fatalf("receiving directory holds %d entries, want 1", len(entries))
	}
	name := entries[0].Name()
	localPath := filepath.Join(dir, name)
	content, err := os.ReadFile(localPath)
	if err != nil {
		t.Fatalf("read the received file: %v", err)
	}
	if string(content) != "hello" {
		t.Fatalf("received content = %q, want %q", content, "hello")
	}
	notice := waitForNotice(t, fs.front, localPath)
	if !strings.Contains(notice.text, "file arrived") {
		t.Fatalf("notice %q is not the received notice", notice.text)
	}
}
