package chat

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

func registerSession(t *testing.T, ts *testSession) *fakelocal.AgentConn {
	t.Helper()
	return completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
}

// TestSendRecordsSent checks a successful send.
func TestSendRecordsSent(t *testing.T) {
	broker := &scriptedBroker{}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{ID: "1", Kind: opSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if !result.OK || result.To != "w@hostB" || result.ID != "1" {
		t.Fatalf("result = %+v", result)
	}
	sends := broker.sendRequests()
	if len(sends) != 1 {
		t.Fatalf("sent %d requests, want 1", len(sends))
	}
	if sends[0].GetAgentId() != "agent-1" || sends[0].GetToAddress() != "w@hostB" || sends[0].GetMessage() != "hello" {
		t.Fatalf("send request = %+v", sends[0])
	}
	assertLastRecord(t, ts, Record{Dir: DirOut, Peer: "w@hostB", Text: "hello", Result: ResultSent})
}

// TestSendNotSent checks a send the Broker refuses with an explanation that
// already starts with the leading phrase.
func TestSendNotSent(t *testing.T) {
	broker := &scriptedBroker{}
	broker.sendFn = func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
		return nil, fakelocal.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_NOT_FOUND, Message: "Not sent: no such agent",
		})
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "not_found" {
		t.Fatalf("result = %+v", result)
	}
	if want := "Not sent: no such agent (code: not_found)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	assertLastRecordText(t, ts, ResultNotSent, result.Message)
}

// TestSendUnknown checks a send the Broker reports as delivery_unknown.
func TestSendUnknown(t *testing.T) {
	broker := &scriptedBroker{}
	broker.sendFn = func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
		return nil, fakelocal.ErrorStatus(codes.Unknown, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, Message: "lost after sending",
		})
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "delivery_unknown" {
		t.Fatalf("result = %+v", result)
	}
	if want := "Delivery unknown: lost after sending (code: delivery_unknown)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	assertLastRecordText(t, ts, ResultUnknown, result.Message)
}

// TestSendTimeoutAndCancellation checks that a timed-out and a cancelled send
// are both unknown.
func TestSendTimeoutAndCancellation(t *testing.T) {
	withSessionTimeout(t, &sendTimeout, 20*time.Millisecond)
	broker := &scriptedBroker{}
	broker.sendFn = func(ctx context.Context, _ *localpb.SendRequest) (*localpb.SendResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "delivery_unknown" || !strings.HasPrefix(result.Message, "Delivery unknown") {
		t.Fatalf("timed-out send result = %+v", result)
	}
	assertLastRecordText(t, ts, ResultUnknown, result.Message)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ts.s.do(ctx, operation{Kind: opSend, To: "w@hostB", Text: "again"})
	result = ts.front.lastResult()
	if result.OK || result.Code != "delivery_unknown" {
		t.Fatalf("cancelled send result = %+v", result)
	}
}

// TestSendNotRegisteredWithoutBrokerCall checks that a send before registration
// fails without a Broker call and is recorded not sent.
func TestSendNotRegisteredWithoutBrokerCall(t *testing.T) {
	broker := &scriptedBroker{}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	nextAgentConn(t, ts.server)
	waitForSession(t, "the connecting state", func() bool { return len(ts.front.snapshotStates()) >= 1 })

	ts.s.do(context.Background(), operation{Kind: opSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "not_registered" {
		t.Fatalf("result = %+v", result)
	}
	want := "Not sent: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)"
	if result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	if len(broker.sendRequests()) != 0 {
		t.Fatal("the unregistered send called the Broker")
	}
	assertLastRecordText(t, ts, ResultNotSent, result.Message)
}

// TestOperationsWhileBrokerDegraded checks broker_degraded for operations while
// the Broker runs with diagnostics only.
func TestOperationsWhileBrokerDegraded(t *testing.T) {
	broker := &scriptedBroker{}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	conn := nextAgentConn(t, ts.server)
	if err := conn.NotRegistered(localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED, "diagnostics only"); err != nil {
		t.Fatalf("NotRegistered: %v", err)
	}
	waitForSession(t, "the waiting state", func() bool {
		for _, st := range ts.front.snapshotStates() {
			if !st.Registered && st.Reason == "diagnostics only" {
				return true
			}
		}
		return false
	})

	ts.s.do(context.Background(), operation{Kind: opSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "broker_degraded" {
		t.Fatalf("send result = %+v", result)
	}
	if want := "Not sent: diagnostics only (code: broker_degraded)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}

	ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t1"})
	result = ts.front.lastResult()
	if result.OK || result.Code != "broker_degraded" {
		t.Fatalf("join result = %+v", result)
	}
	if want := "Join failed: diagnostics only (code: broker_degraded)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	if len(broker.sendRequests()) != 0 || len(broker.joinNames()) != 0 {
		t.Fatal("a degraded operation called the Broker")
	}
}

// TestJoinWithoutName checks that a join without a topic expands over the
// stored default topics whatever the working directory.
func TestJoinWithoutName(t *testing.T) {
	broker := &scriptedBroker{}
	ts := setupTestSession(t, true, []string{"d1", "d2"}, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)
	t.Chdir(t.TempDir())

	ts.s.do(context.Background(), operation{Kind: opJoin})
	result := ts.front.lastResult()
	if !result.OK {
		t.Fatalf("result = %+v", result)
	}
	if len(result.Topics) != 2 || result.Topics[0] != "d1" || result.Topics[1] != "d2" {
		t.Fatalf("topics = %v, want [d1 d2]", result.Topics)
	}
	if got := broker.joinNames(); len(got) != 2 || got[0] != "d1" || got[1] != "d2" {
		t.Fatalf("joins = %v", got)
	}
}

// TestDefaultTopicsKeptWithoutAFirstCompletion checks that a run that never
// registered keeps the default topics for a later join without a name.
func TestDefaultTopicsKeptWithoutAFirstCompletion(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", []string{"d1"})
	broker := &scriptedBroker{}
	first := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	nextAgentConn(t, first.server)
	first.s.stop()

	resumed, err := store.Resume("alice")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	broker = &scriptedBroker{}
	second := startSessionOnRunning(t, resumed, false, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, second)

	second.s.do(context.Background(), operation{Kind: opJoin})
	if got := broker.joinNames(); len(got) != 1 || got[0] != "d1" {
		t.Fatalf("joins = %v, want [d1]", got)
	}
}

// TestJoinWithTopicCarriesDeclaration checks that a named join forwards the
// public flag and description.
func TestJoinWithTopicCarriesDeclaration(t *testing.T) {
	broker := &scriptedBroker{}
	var got *localpb.JoinTopicRequest
	broker.joinFn = func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		got = req
		return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t1", Public: true, Description: "first"})
	if got == nil {
		t.Fatal("the join did not reach the Broker")
	}
	if got.GetName() != "t1" || !got.GetIsPublic() || got.GetDescription() != "first" {
		t.Fatalf("join request = %+v", got)
	}
}

// TestLeaveWithoutNameSkipsUnjoined checks that a leave without a topic leaves
// only the default topics the session is in.
func TestLeaveWithoutNameSkipsUnjoined(t *testing.T) {
	broker := &scriptedBroker{}
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", []string{"d1", "d2"})
	if err := running.SaveTopics([]Topic{{Name: "d1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opLeave})
	if got := broker.leaveNames(); len(got) != 1 || got[0] != "d1" {
		t.Fatalf("leaves = %v, want [d1]", got)
	}
	result := ts.front.lastResult()
	if !result.OK || len(result.Topics) != 0 {
		t.Fatalf("result = %+v", result)
	}
}

// TestLeaveWithoutNameSeesAJoinNotYetSaved checks that a leave without a name
// covers a default topic the adapter already joined even when the session file
// has not recorded the join yet, as while a join's save is still in flight.
func TestLeaveWithoutNameSeesAJoinNotYetSaved(t *testing.T) {
	broker := &scriptedBroker{}
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", []string{"d1"})
	if err := running.SaveTopics([]Topic{{Name: "d1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)
	// The adapter is in d1, but the file does not yet record it, as during an
	// in-flight join whose save has not run.
	if err := running.SaveTopics([]Topic{}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}

	ts.s.do(context.Background(), operation{Kind: opLeave})
	if got := broker.leaveNames(); len(got) != 1 || got[0] != "d1" {
		t.Fatalf("leaves = %v, want [d1]", got)
	}
	result := ts.front.lastResult()
	if !result.OK || len(result.Topics) != 0 {
		t.Fatalf("result = %+v", result)
	}
}

// TestLeaveWithoutNameWaitsForAnInFlightJoin checks that a leave without a
// name started while a default topic's join is still in flight leaves that
// topic once the join settles, so the join cannot restore a membership the
// user left.
func TestLeaveWithoutNameWaitsForAnInFlightJoin(t *testing.T) {
	broker := &scriptedBroker{}
	joinEntered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseJoin := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseJoin)
	broker.joinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		close(joinEntered)
		<-release
		return &localpb.JoinTopicResponse{Topics: []string{"d1"}}, nil
	}
	ts := setupTestSession(t, true, []string{"d1"},
		adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)

	select {
	case <-joinEntered:
	case <-time.After(sessionTestTimeout):
		t.Fatal("the automatic join never reached the Broker")
	}

	leaveDone := make(chan struct{})
	go func() {
		ts.s.do(context.Background(), operation{Kind: opLeave})
		close(leaveDone)
	}()
	select {
	case <-leaveDone:
	case <-time.After(100 * time.Millisecond):
	}

	releaseJoin()
	select {
	case <-leaveDone:
	case <-time.After(sessionTestTimeout):
		t.Fatal("the leave never returned after the join settled")
	}

	if got := broker.leaveNames(); !reflect.DeepEqual(got, []string{"d1"}) {
		t.Fatalf("leaves = %v, want [d1]", got)
	}
	if topics := ts.running.Session().Topics; len(topics) != 0 {
		t.Fatalf("stored topics after the join and leave = %+v, want none", topics)
	}
}

// TestJoinAndLeaveWithoutDefaultTopic checks the no-default-topic failure.
func TestJoinAndLeaveWithoutDefaultTopic(t *testing.T) {
	broker := &scriptedBroker{}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opJoin})
	result := ts.front.lastResult()
	if result.OK || result.Code != "invalid_argument" {
		t.Fatalf("join result = %+v", result)
	}
	if want := "Join failed: this agent has no default topic; pass a topic name (code: invalid_argument)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}

	ts.s.do(context.Background(), operation{Kind: opLeave})
	result = ts.front.lastResult()
	if result.OK || result.Code != "invalid_argument" {
		t.Fatalf("leave result = %+v", result)
	}
	if want := "Leave failed: this agent has no default topic; pass a topic name (code: invalid_argument)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	if len(broker.joinNames()) != 0 || len(broker.leaveNames()) != 0 {
		t.Fatal("an operation without a default topic called the Broker")
	}
}

// TestListAgents checks the fields of a listing.
func TestListAgents(t *testing.T) {
	broker := &scriptedBroker{}
	broker.agentsFn = func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
		return &localpb.ListAgentsResponse{
			SelfAddress:       "alice@hostA",
			SelfUniqueAddress: "alice [a1b2c3d4e5f6]@hostA",
			Agents: []*localpb.AgentEntry{{
				Address:       "w1@hostB",
				UniqueAddress: "w1 [0f1e2d3c4b5a]@hostB",
				SharedTopics:  []string{"t1"},
				Status:        localpb.AgentStatus_AGENT_STATUS_BUSY,
				PreviousName:  "old",
				Account:       "u",
			}},
		}, nil
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opListAgents, FilterTopic: "t1", FilterBroker: "hostB", FilterName: "w1"})
	result := ts.front.lastResult()
	if !result.OK || result.Self != "alice@hostA" || result.SelfUnique != "alice [a1b2c3d4e5f6]@hostA" {
		t.Fatalf("result = %+v", result)
	}
	want := agentInfo{Address: "w1@hostB", UniqueAddress: "w1 [0f1e2d3c4b5a]@hostB", SharedTopics: []string{"t1"}, Status: "busy", Account: "u", PreviousName: "old"}
	if len(result.Agents) != 1 || !reflect.DeepEqual(result.Agents[0], want) {
		t.Fatalf("agents = %+v, want %+v", result.Agents, want)
	}
}

// TestListTopics checks the joined and public topics of a listing.
func TestListTopics(t *testing.T) {
	broker := &scriptedBroker{}
	broker.topicsFn = func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
		return &localpb.ListTopicsResponse{
			JoinedTopics: []string{"t1"},
			PublicTopics: []*localpb.PublicTopic{{Name: "t2", Description: "second"}},
		}, nil
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opListTopics})
	result := ts.front.lastResult()
	if !result.OK || len(result.Joined) != 1 || result.Joined[0] != "t1" {
		t.Fatalf("result = %+v", result)
	}
	if len(result.Public) != 1 || result.Public[0] != (publicTopic{Name: "t2", Description: "second"}) {
		t.Fatalf("public = %+v", result.Public)
	}
}

// TestListAgentsError checks the leading phrase and the code of a refused
// listing.
func TestListAgentsError(t *testing.T) {
	broker := &scriptedBroker{}
	broker.agentsFn = func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
		return nil, fakelocal.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE, Message: "not visible",
		})
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opListAgents})
	result := ts.front.lastResult()
	if result.OK || result.Code != "not_visible" {
		t.Fatalf("result = %+v", result)
	}
	if want := "List agents failed: not visible (code: not_visible)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
}

// TestJoinError checks a refused join's text.
func TestJoinError(t *testing.T) {
	broker := &scriptedBroker{}
	broker.joinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		return nil, fakelocal.ErrorStatus(codes.ResourceExhausted, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Message: "too many topics",
		})
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t1"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "quota_exceeded" {
		t.Fatalf("result = %+v", result)
	}
	if want := "Join failed: too many topics (code: quota_exceeded)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
}

// TestOperationTimeout checks that a non-send operation is bounded.
func TestOperationTimeout(t *testing.T) {
	withSessionTimeout(t, &operationTimeout, 20*time.Millisecond)
	broker := &scriptedBroker{}
	broker.joinFn = func(ctx context.Context, _ *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.do(context.Background(), operation{Kind: opJoin, Topic: "t1"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "deadline_exceeded" {
		t.Fatalf("result = %+v", result)
	}
	if !strings.HasPrefix(result.Message, "Join failed: ") {
		t.Fatalf("message = %q", result.Message)
	}
}

// TestReject checks the failed result of a malformed input line.
func TestReject(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedBroker{})
	ts.s.reject("7", "send", codeInvalidArgument, "the line is not an operation")
	result := ts.front.lastResult()
	if result.ID != "7" || result.OK || result.Kind != opSend || result.Code != codeInvalidArgument {
		t.Fatalf("result = %+v", result)
	}
	if result.Message != "the line is not an operation" {
		t.Fatalf("message = %q", result.Message)
	}
}

// TestRenderError checks that the leading phrase is not repeated and that an
// empty code adds no suffix.
func TestRenderError(t *testing.T) {
	if got, want := renderError("Not sent", "Not sent: gone", "not_found"), "Not sent: gone (code: not_found)"; got != want {
		t.Fatalf("renderError = %q, want %q", got, want)
	}
	if got, want := renderError("Join failed", "nope", ""), "Join failed: nope"; got != want {
		t.Fatalf("renderError = %q, want %q", got, want)
	}
}

func assertLastRecord(t *testing.T, ts *testSession, want Record) {
	t.Helper()
	records, _, err := ts.running.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("no record was appended")
	}
	got := records[len(records)-1]
	if got.Dir != want.Dir || got.Peer != want.Peer || got.Text != want.Text ||
		got.Result != want.Result || got.Error != want.Error {
		t.Fatalf("record = %+v, want %+v", got, want)
	}
}

func assertLastRecordText(t *testing.T, ts *testSession, result, text string) {
	t.Helper()
	records, _, err := ts.running.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("no record was appended")
	}
	got := records[len(records)-1]
	if got.Result != result || got.Error != text || got.Dir != DirOut {
		t.Fatalf("record = %+v, want result %q error %q", got, result, text)
	}
}
