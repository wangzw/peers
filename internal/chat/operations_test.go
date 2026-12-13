package chat

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/testkit/scriptedbroker"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

func registerSession(t *testing.T, ts *testSession) *peerstest.AgentConn {
	t.Helper()
	return completeSessionRegistration(t, ts, "agent-1", "alice@hostA", false)
}

// TestSendRecordsSent checks a successful send.
func TestSendRecordsSent(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{ID: "1", Kind: OpSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if !result.OK || result.To != "w@hostB" || result.ID != "1" {
		t.Fatalf("result = %+v", result)
	}
	sends := broker.SendRequests()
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
	broker := &scriptedbroker.Broker{}
	broker.SendFn = func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
		return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_NOT_FOUND, Message: "Not sent: no such agent",
		})
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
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
	broker := &scriptedbroker.Broker{}
	broker.SendFn = func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
		return nil, peerstest.ErrorStatus(codes.Unknown, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, Message: "lost after sending",
		})
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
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
	broker := &scriptedbroker.Broker{}
	broker.SendFn = func(ctx context.Context, _ *localpb.SendRequest) (*localpb.SendResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "delivery_unknown" || !strings.HasPrefix(result.Message, "Delivery unknown") {
		t.Fatalf("timed-out send result = %+v", result)
	}
	assertLastRecordText(t, ts, ResultUnknown, result.Message)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ts.s.Do(ctx, Op{Kind: OpSend, To: "w@hostB", Text: "again"})
	result = ts.front.lastResult()
	if result.OK || result.Code != "" || !strings.HasPrefix(result.Message, "Not sent: ") {
		t.Fatalf("cancelled send result = %+v", result)
	}
	assertLastRecordText(t, ts, ResultNotSent, result.Message)
}

// TestSendBrokerErrorCodes checks the code and message a send shows for every
// error code the fake Broker can return.
func TestSendBrokerErrorCodes(t *testing.T) {
	errorCodes := []localpb.ErrorCode{
		localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		localpb.ErrorCode_ERROR_CODE_TOO_LARGE,
		localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
		localpb.ErrorCode_ERROR_CODE_AMBIGUOUS,
		localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE,
		localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
		localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE,
		localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN,
		localpb.ErrorCode_ERROR_CODE_PAIRING_REJECTED,
		localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
		localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
		localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
		localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
		localpb.ErrorCode_ERROR_CODE_INTERNAL,
		localpb.ErrorCode_ERROR_CODE_BROKER_OFFLINE,
		localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED,
		localpb.ErrorCode_ERROR_CODE_RELAY_FAILED,
	}
	for _, dc := range errorCodes {
		t.Run(dc.String(), func(t *testing.T) {
			broker := &scriptedbroker.Broker{}
			broker.SendFn = func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
				return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
					Code: dc, Message: "refused",
				})
			}
			ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
			registerSession(t, ts)

			ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
			result := ts.front.lastResult()
			wantCode := peers.Code(dc).String()
			if result.OK || result.Code != wantCode {
				t.Fatalf("result = %+v, want code %q", result, wantCode)
			}
			leading := "Not sent"
			if wantCode == "delivery_unknown" {
				leading = "Delivery unknown"
			}
			if want := leading + ": refused (code: " + wantCode + ")"; result.Message != want {
				t.Fatalf("message = %q, want %q", result.Message, want)
			}
			wantResult := ResultNotSent
			if wantCode == "delivery_unknown" {
				wantResult = ResultUnknown
			}
			assertLastRecordText(t, ts, wantResult, result.Message)
		})
	}
}

// TestSendNotRegisteredWithoutBrokerCall checks that a send before registration
// fails without a Broker call and is recorded not sent.
func TestSendNotRegisteredWithoutBrokerCall(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	nextAgentConn(t, ts.server)
	waitForSession(t, "the connecting state", func() bool { return len(ts.front.snapshotStates()) >= 1 })

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "not_registered" {
		t.Fatalf("result = %+v", result)
	}
	want := "Not sent: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)"
	if result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	if len(broker.SendRequests()) != 0 {
		t.Fatal("the unregistered send called the Broker")
	}
	assertLastRecordText(t, ts, ResultNotSent, result.Message)
}

// TestOperationsWhileBrokerDegraded checks broker_degraded for operations while
// the Broker runs with diagnostics only.
func TestOperationsWhileBrokerDegraded(t *testing.T) {
	broker := &scriptedbroker.Broker{}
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

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "broker_degraded" {
		t.Fatalf("send result = %+v", result)
	}
	if want := "Not sent: diagnostics only (code: broker_degraded)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}

	ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t1"})
	result = ts.front.lastResult()
	if result.OK || result.Code != "broker_degraded" {
		t.Fatalf("join result = %+v", result)
	}
	if want := "Join failed: diagnostics only (code: broker_degraded)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	if len(broker.SendRequests()) != 0 || len(broker.JoinNames()) != 0 {
		t.Fatal("a degraded operation called the Broker")
	}
}

// TestJoinWithoutName checks that a join without a topic expands over the
// stored default topics whatever the working directory.
func TestJoinWithoutName(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	ts := setupTestSession(t, true, []string{"d1", "d2"}, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)
	t.Chdir(t.TempDir())

	ts.s.Do(context.Background(), Op{Kind: OpJoin})
	result := ts.front.lastResult()
	if !result.OK {
		t.Fatalf("result = %+v", result)
	}
	if len(result.Topics) != 2 || result.Topics[0] != "d1" || result.Topics[1] != "d2" {
		t.Fatalf("topics = %v, want [d1 d2]", result.Topics)
	}
	if got := broker.JoinNames(); len(got) != 2 || got[0] != "d1" || got[1] != "d2" {
		t.Fatalf("joins = %v", got)
	}
}

// TestDefaultTopicsKeptWithoutAFirstCompletion checks that a run that never
// registered keeps the default topics for a later join without a name.
func TestDefaultTopicsKeptWithoutAFirstCompletion(t *testing.T) {
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", []string{"d1"})
	broker := &scriptedbroker.Broker{}
	first := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	nextAgentConn(t, first.server)
	first.s.Stop()

	resumed, err := store.Resume("alice")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	broker = &scriptedbroker.Broker{}
	second := startSessionOnRunning(t, resumed, false, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, second)

	second.s.Do(context.Background(), Op{Kind: OpJoin})
	if got := broker.JoinNames(); len(got) != 1 || got[0] != "d1" {
		t.Fatalf("joins = %v, want [d1]", got)
	}
}

// TestJoinWithTopicCarriesDeclaration checks that a named join forwards the
// public flag and description.
func TestJoinWithTopicCarriesDeclaration(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	var got *localpb.JoinTopicRequest
	broker.JoinFn = func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		got = req
		return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t1", Public: true, Description: "first"})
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
	broker := &scriptedbroker.Broker{}
	store := openTestStore(t)
	running := mustCreate(t, store, "alice", []string{"d1", "d2"})
	if err := running.SaveTopics([]Topic{{Name: "d1"}}); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}
	ts := startSessionOnRunning(t, running, true, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpLeave})
	if got := broker.LeaveNames(); len(got) != 1 || got[0] != "d1" {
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
	broker := &scriptedbroker.Broker{}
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

	ts.s.Do(context.Background(), Op{Kind: OpLeave})
	if got := broker.LeaveNames(); len(got) != 1 || got[0] != "d1" {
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
	broker := &scriptedbroker.Broker{}
	joinEntered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseJoin := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseJoin)
	broker.JoinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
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
		ts.s.Do(context.Background(), Op{Kind: OpLeave})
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

	if got := broker.LeaveNames(); !reflect.DeepEqual(got, []string{"d1"}) {
		t.Fatalf("leaves = %v, want [d1]", got)
	}
	if topics := ts.running.Session().Topics; len(topics) != 0 {
		t.Fatalf("stored topics after the join and leave = %+v, want none", topics)
	}
}

// TestJoinAndLeaveWithoutDefaultTopic checks the no-default-topic failure.
func TestJoinAndLeaveWithoutDefaultTopic(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpJoin})
	result := ts.front.lastResult()
	if result.OK || result.Code != "invalid_argument" {
		t.Fatalf("join result = %+v", result)
	}
	if want := "Join failed: this agent has no default topic; pass a topic name (code: invalid_argument)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}

	ts.s.Do(context.Background(), Op{Kind: OpLeave})
	result = ts.front.lastResult()
	if result.OK || result.Code != "invalid_argument" {
		t.Fatalf("leave result = %+v", result)
	}
	if want := "Leave failed: this agent has no default topic; pass a topic name (code: invalid_argument)"; result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	if len(broker.JoinNames()) != 0 || len(broker.LeaveNames()) != 0 {
		t.Fatal("an operation without a default topic called the Broker")
	}
}

// TestListAgents checks the fields of a listing.
func TestListAgents(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	broker.AgentsFn = func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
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

	ts.s.Do(context.Background(), Op{Kind: OpListAgents, FilterTopic: "t1", FilterBroker: "hostB", FilterName: "w1"})
	result := ts.front.lastResult()
	if !result.OK || result.Self != "alice@hostA" || result.SelfUnique != "alice [a1b2c3d4e5f6]@hostA" {
		t.Fatalf("result = %+v", result)
	}
	want := AgentInfo{Address: "w1@hostB", UniqueAddress: "w1 [0f1e2d3c4b5a]@hostB", SharedTopics: []string{"t1"}, Status: "busy", Account: "u", PreviousName: "old"}
	if len(result.Agents) != 1 || !reflect.DeepEqual(result.Agents[0], want) {
		t.Fatalf("agents = %+v, want %+v", result.Agents, want)
	}
}

// TestListTopics checks the joined and public topics of a listing.
func TestListTopics(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	broker.TopicsFn = func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
		return &localpb.ListTopicsResponse{
			JoinedTopics: []string{"t1"},
			PublicTopics: []*localpb.PublicTopic{{Name: "t2", Description: "second"}},
		}, nil
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpListTopics})
	result := ts.front.lastResult()
	if !result.OK || len(result.Joined) != 1 || result.Joined[0] != "t1" {
		t.Fatalf("result = %+v", result)
	}
	if len(result.Public) != 1 || result.Public[0] != (PublicTopic{Name: "t2", Description: "second"}) {
		t.Fatalf("public = %+v", result.Public)
	}
}

// TestListAgentsError checks the leading phrase and the code of a refused
// listing.
func TestListAgentsError(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	broker.AgentsFn = func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
		return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE, Message: "not visible",
		})
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpListAgents})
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
	broker := &scriptedbroker.Broker{}
	broker.JoinFn = func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		return nil, peerstest.ErrorStatus(codes.ResourceExhausted, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Message: "too many topics",
		})
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t1"})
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
	broker := &scriptedbroker.Broker{}
	broker.JoinFn = func(ctx context.Context, _ *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpJoin, Topic: "t1"})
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
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	ts.s.Reject("7", "send", codeInvalidArgument, "the line is not an operation")
	result := ts.front.lastResult()
	if result.ID != "7" || result.OK || result.Kind != OpSend || result.Code != codeInvalidArgument {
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

// TestJoinWhileConnectingKeepsDefaultTopicPending checks that a join before
// registration fails as not registered and leaves the default topic for the
// first completion's auto-join.
func TestJoinWhileConnectingKeepsDefaultTopicPending(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	ts := setupTestSession(t, true, []string{"d1"},
		adapter.DefaultTopicsResult{Topics: []string{"d1"}, Settled: true}, broker)
	ts.s.Do(context.Background(), Op{Kind: OpJoin})
	if result := ts.front.lastResult(); result.Code != "not_registered" {
		t.Fatalf("join before registration = %+v, want not_registered", result)
	}
	completeSessionRegistration(t, ts, "agent-1", "alice@hostA", true)
	waitForSession(t, "the default topic to be joined", func() bool {
		return broker.JoinCount("d1") == 1
	})
}

// TestJoinWithoutDefaultTopicWhileConnectingUsesNotRegistered checks that a
// join without a default topic before registration keeps the not-registered
// text.
func TestJoinWithoutDefaultTopicWhileConnectingUsesNotRegistered(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	ts.s.Do(context.Background(), Op{Kind: OpJoin})
	result := ts.front.lastResult()
	want := "Join failed: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)"
	if result.Code != "not_registered" || result.Message != want {
		t.Fatalf("join before registration = %+v, want %q", result, want)
	}
}

// TestSendRawGRPCStatus checks that a send refused with a gRPC status that
// carries no ErrorDetail renders the status code name and message.
func TestSendRawGRPCStatus(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	broker.SendFn = func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
		return nil, status.Error(codes.ResourceExhausted, "message too long")
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	if result.OK || result.Code != "resource_exhausted" {
		t.Fatalf("result = %+v", result)
	}
	want := "Not sent: message too long (code: resource_exhausted)"
	if result.Message != want {
		t.Fatalf("message = %q, want %q", result.Message, want)
	}
	assertLastRecordText(t, ts, ResultNotSent, want)
}

// TestSendUnspecifiedDetailFallsBackToStatus checks that a detail naming no
// code and carrying no message falls back to the gRPC status.
func TestSendUnspecifiedDetailFallsBackToStatus(t *testing.T) {
	broker := &scriptedbroker.Broker{}
	broker.SendFn = func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
		st, err := status.New(codes.InvalidArgument, "boom").WithDetails(&localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_UNSPECIFIED,
		})
		if err != nil {
			t.Fatalf("WithDetails: %v", err)
		}
		return nil, st.Err()
	}
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, broker)
	registerSession(t, ts)

	ts.s.Do(context.Background(), Op{Kind: OpSend, To: "w@hostB", Text: "hello"})
	result := ts.front.lastResult()
	want := "Not sent: boom (code: invalid_argument)"
	if result.Code != "invalid_argument" || result.Message != want {
		t.Fatalf("result = %+v, want %q", result, want)
	}
	assertLastRecordText(t, ts, ResultNotSent, want)
}

// TestOperationFailedKeepsSpecificError checks that losing the registration does
// not replace a more specific error.
func TestOperationFailedKeepsSpecificError(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	if ts.s.registeredNow() {
		t.Fatal("the session registered before the check")
	}
	result := ts.s.operationFailed(Op{Kind: OpJoin}, &peers.Error{Code: peers.CodeQuotaExceeded, Message: "too many topics"})
	if result.Code != "quota_exceeded" || result.Message != "Join failed: too many topics (code: quota_exceeded)" {
		t.Fatalf("result = %+v", result)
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

// TestSendFileOperation checks that send_file offers the file and reports the
// offer in hashing state.
func TestSendFileOperation(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hello"))
	fs.s.Do(context.Background(), Op{ID: "1", Kind: OpSendFile, To: fs.senderAddr, Path: path})

	result := fs.front.lastResult()
	if !result.OK || result.Kind != OpSendFile || result.OfferID == "" {
		t.Fatalf("result = %+v", result)
	}
	if result.Delivery != "inline" || result.Size != 5 || result.State != "hashing" {
		t.Fatalf("result = %+v, want an inline 5-byte offer in hashing", result)
	}
	if !strings.Contains(result.Message, "Offered the file to "+fs.senderAddr) {
		t.Fatalf("message = %q", result.Message)
	}
}

// TestSendFileRefusedPath checks that a path the engine cannot open gives an
// invalid_argument error with the engine's text.
func TestSendFileRefusedPath(t *testing.T) {
	fs := setupFileSession(t)
	missing := filepath.Join(fs.workDir, "missing.txt")
	fs.s.Do(context.Background(), Op{Kind: OpSendFile, To: fs.senderAddr, Path: missing})

	result := fs.front.lastResult()
	want := "Send file failed: cannot open " + envelope.QuoteUntrusted(missing) + ": no such file or directory (code: invalid_argument)"
	if result.OK || result.Code != "invalid_argument" || result.Message != want {
		t.Fatalf("result = %+v, want %q", result, want)
	}
}

// TestAcceptFileOperation checks that accept_file writes the accepted file in
// the receiving directory under the working directory.
func TestAcceptFileOperation(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hello"))
	offer, err := fs.sender.SendFile(context.Background(), fs.chatAddr, path, peers.FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitForNotice(t, fs.front, "offers a file")

	fs.s.Do(context.Background(), Op{ID: "2", Kind: OpAcceptFile, OfferID: offer.OfferID})
	result := fs.front.lastResult()
	if !result.OK || result.OfferID != offer.OfferID || result.Directory == "" {
		t.Fatalf("result = %+v", result)
	}
	if want := filepath.Join(".peers-received"); filepath.Base(result.Directory) != filepath.Base(want) {
		t.Fatalf("directory = %q, want it under .peers-received", result.Directory)
	}
	waitForNotice(t, fs.front, "file arrived")

	entries, err := os.ReadDir(result.Directory)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("receiving directory holds %d entries, want 1", len(entries))
	}
	content, err := os.ReadFile(filepath.Join(result.Directory, entries[0].Name()))
	if err != nil {
		t.Fatalf("read the received file: %v", err)
	}
	if string(content) != "hello" {
		t.Fatalf("received content = %q, want %q", content, "hello")
	}
}

// TestAcceptUnknownOffer checks that accepting an offer id the agent holds no
// transfer for fails with the engine's text.
func TestAcceptUnknownOffer(t *testing.T) {
	fs := setupFileSession(t)
	fs.s.Do(context.Background(), Op{Kind: OpAcceptFile, OfferID: "nope"})
	result := fs.front.lastResult()
	if result.OK {
		t.Fatalf("result = %+v, want a failure", result)
	}
	if !strings.Contains(result.Message, "no transfer nope") {
		t.Fatalf("message = %q", result.Message)
	}
}

// TestDeclineFileOperation checks that decline_file declines an incoming offer.
func TestDeclineFileOperation(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hi"))
	offer, err := fs.sender.SendFile(context.Background(), fs.chatAddr, path, peers.FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitForNotice(t, fs.front, "offers a file")

	fs.s.Do(context.Background(), Op{ID: "3", Kind: OpDeclineFile, OfferID: offer.OfferID})
	result := fs.front.lastResult()
	if !result.OK || result.OfferID != offer.OfferID {
		t.Fatalf("result = %+v", result)
	}

	fs.s.Do(context.Background(), Op{Kind: OpListTransfers})
	list := fs.front.lastResult()
	if len(list.Incoming) != 1 || list.Incoming[0].State != "declined" {
		t.Fatalf("incoming = %+v, want one declined transfer", list.Incoming)
	}
}

// TestCancelTransferOperation checks that cancel_transfer ends an incoming
// offer.
func TestCancelTransferOperation(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hi"))
	offer, err := fs.sender.SendFile(context.Background(), fs.chatAddr, path, peers.FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitForNotice(t, fs.front, "offers a file")

	fs.s.Do(context.Background(), Op{Kind: OpCancelTransfer, OfferID: offer.OfferID})
	result := fs.front.lastResult()
	if !result.OK || result.OfferID != offer.OfferID {
		t.Fatalf("result = %+v", result)
	}

	fs.s.Do(context.Background(), Op{Kind: OpListTransfers})
	list := fs.front.lastResult()
	if len(list.Incoming) != 1 || list.Incoming[0].State != "cancelled" {
		t.Fatalf("incoming = %+v, want one cancelled transfer", list.Incoming)
	}
}

// TestListTransfersOperation checks that list_transfers reports an incoming
// offer's members and, after it completes, its state and local path.
func TestListTransfersOperation(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hello"))
	offer, err := fs.sender.SendFile(context.Background(), fs.chatAddr, path, peers.FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitForNotice(t, fs.front, "offers a file")

	fs.s.Do(context.Background(), Op{Kind: OpListTransfers})
	result := fs.front.lastResult()
	if !result.OK || result.Kind != OpListTransfers {
		t.Fatalf("result = %+v", result)
	}
	if len(result.Incoming) != 1 || len(result.Outgoing) != 0 {
		t.Fatalf("incoming = %+v, outgoing = %+v", result.Incoming, result.Outgoing)
	}
	got := result.Incoming[0]
	if got.OfferID != offer.OfferID || got.Peer != fs.senderAddr ||
		got.Size != 5 || got.Delivery != "inline" || got.State != "offered" || got.SHA256 == "" {
		t.Fatalf("entry = %+v", got)
	}
	if result.Truncated {
		t.Fatal("truncated = true, want false")
	}

	if _, err := fs.s.registration().AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	waitForNotice(t, fs.front, "file arrived")
	fs.s.Do(context.Background(), Op{Kind: OpListTransfers})
	list := fs.front.lastResult()
	if len(list.Incoming) != 1 || list.Incoming[0].State != "completed" || list.Incoming[0].LocalPath == "" {
		t.Fatalf("incoming = %+v, want one completed transfer with a local path", list.Incoming)
	}
}

// TestFileOperationErrors checks the error text and code each file operation
// gives for an offer id the agent has no transfer for.
func TestFileOperationErrors(t *testing.T) {
	fs := setupFileSession(t)
	cases := []struct {
		kind OpKind
		want string
	}{
		{OpAcceptFile, "Accept file failed: no transfer nope (code: not_found)"},
		{OpDeclineFile, "Decline file failed: no transfer nope (code: not_found)"},
		{OpCancelTransfer, "Cancel transfer failed: no transfer nope (code: not_found)"},
	}
	for _, tc := range cases {
		fs.s.Do(context.Background(), Op{Kind: tc.kind, OfferID: "nope"})
		result := fs.front.lastResult()
		if result.OK || result.Code != "not_found" || result.Message != tc.want {
			t.Fatalf("%s result = %+v, want code not_found and %q", tc.kind, result, tc.want)
		}
	}
}

// TestAcceptFinishedTransfer checks that accepting a transfer that already
// ended fails with the engine's invalid_argument text.
func TestAcceptFinishedTransfer(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hello"))
	offer, err := fs.sender.SendFile(context.Background(), fs.chatAddr, path, peers.FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitForNotice(t, fs.front, "offers a file")
	fs.s.Do(context.Background(), Op{Kind: OpDeclineFile, OfferID: offer.OfferID})
	if result := fs.front.lastResult(); !result.OK {
		t.Fatalf("decline result = %+v", result)
	}

	fs.s.Do(context.Background(), Op{Kind: OpAcceptFile, OfferID: offer.OfferID})
	result := fs.front.lastResult()
	want := "Accept file failed: transfer " + offer.OfferID + " is declined, not waiting for a decision (code: invalid_argument)"
	if result.OK || result.Code != "invalid_argument" || result.Message != want {
		t.Fatalf("result = %+v, want %q", result, want)
	}
}

// TestListTransfersNotRegistered checks the not-registered result of
// list_transfers.
func TestListTransfersNotRegistered(t *testing.T) {
	ts := setupTestSession(t, true, nil, adapter.DefaultTopicsResult{}, &scriptedbroker.Broker{})
	ts.s.Do(context.Background(), Op{Kind: OpListTransfers})
	result := ts.front.lastResult()
	want := "List transfers failed: the agent is not registered with the Broker: connecting to the Broker (code: not_registered)"
	if result.OK || result.Code != "not_registered" || result.Message != want {
		t.Fatalf("result = %+v, want %q", result, want)
	}
}

// TestCancelFinishedTransfer checks that cancelling a completed transfer does
// not claim a cancellation.
func TestCancelFinishedTransfer(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hello"))
	offer, err := fs.sender.SendFile(context.Background(), fs.chatAddr, path, peers.FileOptions{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	waitForNotice(t, fs.front, "offers a file")
	if _, err := fs.s.registration().AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	waitForNotice(t, fs.front, "file arrived")

	fs.s.Do(context.Background(), Op{Kind: OpCancelTransfer, OfferID: offer.OfferID})
	result := fs.front.lastResult()
	if !result.OK {
		t.Fatalf("result = %+v", result)
	}
	if strings.Contains(result.Message, "Cancelled transfer") {
		t.Fatalf("message = %q, want no cancellation claimed", result.Message)
	}
	if !strings.Contains(result.Message, "nothing was cancelled") {
		t.Fatalf("message = %q, want a nothing-was-cancelled sentence", result.Message)
	}
}

// TestListTransfersOutgoing checks that list_transfers reports an outgoing
// transfer this session offered.
func TestListTransfersOutgoing(t *testing.T) {
	fs := setupFileSession(t)
	path := writeSourceFile(t, fs.workDir, "report.txt", []byte("hello"))
	fs.s.Do(context.Background(), Op{Kind: OpSendFile, To: fs.senderAddr, Path: path})
	sent := fs.front.lastResult()
	if !sent.OK {
		t.Fatalf("send result = %+v", sent)
	}

	fs.s.Do(context.Background(), Op{Kind: OpListTransfers})
	list := fs.front.lastResult()
	if len(list.Outgoing) != 1 {
		t.Fatalf("outgoing = %+v, want one", list.Outgoing)
	}
	got := list.Outgoing[0]
	if got.OfferID != sent.OfferID || got.Peer != fs.senderAddr || got.Delivery != "inline" || got.State == "" {
		t.Fatalf("entry = %+v", got)
	}
}
