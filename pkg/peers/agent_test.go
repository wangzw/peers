package peers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

func detailStatus(code codes.Code, detailCode localpb.ErrorCode, message string) error {
	return peerstest.ErrorStatus(code, &localpb.ErrorDetail{Code: detailCode, Message: message})
}

func quotaRefusal() error {
	return detailStatus(codes.ResourceExhausted, localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, "too many agents")
}

// hasUnavailable reports whether err is the Connector's *localclient.Unavailable
// reason, as a state carrying a lost connection is.
func hasUnavailable(err error) bool {
	var u *localclient.Unavailable
	return errors.As(err, &u)
}

func wantDetailCode(t *testing.T, err error, want localpb.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("err = nil, want an error with detail %v", want)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("err = %v, want a gRPC status", err)
	}
	for _, d := range st.Details() {
		if detail, ok := d.(*localpb.ErrorDetail); ok {
			if detail.GetCode() != want {
				t.Fatalf("detail code = %v, want %v", detail.GetCode(), want)
			}
			return
		}
	}
	t.Fatalf("err = %v carries no ErrorDetail", err)
}

// TestStateConnectingWithoutBroker checks that a missing Broker is reported as
// Connecting with the Connector's Unavailable, and that the wait before the
// first retry is the initial backoff.
func TestStateConnectingWithoutBroker(t *testing.T) {
	path := peerstest.SocketPath(t)
	rec := &waitRecorder{}
	c := newFakeClient(t, path, rec.record)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	st := wantLastState(t, h, func(s State) bool {
		var u *localclient.Unavailable
		return s.Phase == Connecting && errors.As(s.Err, &u)
	}, "the no-Broker state")
	u := unavailableOf(t, st)
	if u.Phase != localclient.PhaseNoBroker {
		t.Fatalf("unavailable phase = %v, want PhaseNoBroker (%+v)", u.Phase, u)
	}
	if _, ok := st.Err.(*localclient.Unavailable); !ok {
		t.Errorf("state carries another reason: %+v", st)
	}
	waitUntil(t, "the first backoff", func() bool { return len(rec.snapshot()) >= 1 })
	if got := rec.snapshot()[0]; got != registrationBackoffInitial {
		t.Errorf("first backoff = %v, want %v", got, registrationBackoffInitial)
	}
}

// TestStateVersionMismatchFromHello checks that a Broker speaking another
// protocol version is reported as Connecting with PhaseVersionMismatch.
func TestStateVersionMismatchFromHello(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion + 1}, nil
		},
	})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	st := wantLastState(t, h, func(s State) bool {
		return s.Phase == Connecting && errors.Is(s.Err, ErrVersionMismatch)
	}, "the version-mismatch state")
	if u := unavailableOf(t, st); u.Phase != localclient.PhaseVersionMismatch {
		t.Fatalf("unavailable phase = %v, want PhaseVersionMismatch", u.Phase)
	}
}

// TestStateUnimplementedRefusal checks that a Broker answering Unimplemented
// with no ErrorDetail is reported as Connecting with the fixed
// version_mismatch refusal.
func TestStateUnimplementedRefusal(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	nextAgent(t, s).Refuse(codes.Unimplemented, nil)
	st := wantLastState(t, h, func(s State) bool {
		return s.Phase == Connecting && errors.Is(s.Err, ErrVersionMismatch)
	}, "the version-mismatch refusal")
	e := peerErrorOf(t, st)
	if e.Code != CodeVersionMismatch {
		t.Fatalf("refusal code = %v, want version_mismatch", e.Code)
	}
	if e.Message != "the running Broker is an older peers than this adapter; restart it with the installed peers" {
		t.Fatalf("refusal message = %q", e.Message)
	}
}

// TestStateWaitingThenRegistered checks the broker_degraded path: Waiting with
// the Broker's problem, then Registered with the completion's fields.
func TestStateWaitingThenRegistered(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.NotRegistered(localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED, "repairing"); err != nil {
		t.Fatalf("NotRegistered: %v", err)
	}
	st := wantLastState(t, h, func(s State) bool { return s.Phase == Waiting }, "the waiting state")
	if e := peerErrorOf(t, st); e.Code != CodeBrokerDegraded || e.Reason != "broker_degraded" || e.Message != "repairing" {
		t.Fatalf("waiting error = %+v", e)
	}

	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	st = wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	if st.AgentID != "agent-1" || st.Address != "bot@hostB" || !st.AutoJoin {
		t.Fatalf("registered state = %+v", st)
	}
	if st := r.State(); st.Phase != Registered || st.AgentID != "agent-1" {
		t.Errorf("State = %+v, want Registered with agent-1", st)
	}
	if r.Local() == nil {
		t.Error("Local = nil while registered")
	}
}

// TestStateQuotaAndInternalRetried checks that quota_exceeded and internal
// refusals are reported as Connecting and retried.
func TestStateQuotaAndInternalRetried(t *testing.T) {
	cases := []struct {
		name string
		code localpb.ErrorCode
	}{
		{"quota exceeded", localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED},
		{"internal", localpb.ErrorCode_ERROR_CODE_INTERNAL},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			s := peerstest.Start(t, path, peerstest.Handlers{})
			c := newFakeClient(t, path, fastWait)
			h := &testHandler{}
			r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
			t.Cleanup(r.Close)

			nextAgent(t, s).Refuse(codes.FailedPrecondition, &localpb.ErrorDetail{Code: tc.code, Message: "refused"})
			st := wantLastState(t, h, func(s State) bool {
				return s.Phase == Connecting && s.Err != nil
			}, "the refusal state")
			if e := peerErrorOf(t, st); e.Code != Code(tc.code) {
				t.Fatalf("refusal code = %v, want %v", e.Code, tc.code)
			}
			// The retry opens a second stream.
			nextAgent(t, s)
		})
	}
}

// TestStateRefusedUntilAnotherName checks that an invalid_argument or
// permission_denied refusal stays Refused until ReportName gives another name,
// which opens a new stream at once.
func TestStateRefusedUntilAnotherName(t *testing.T) {
	cases := []struct {
		name string
		code localpb.ErrorCode
		grpc codes.Code
	}{
		{"invalid argument", localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, codes.InvalidArgument},
		{"permission denied", localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, codes.PermissionDenied},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			s := peerstest.Start(t, path, peerstest.Handlers{})
			c := newFakeClient(t, path, fastWait)
			h := &testHandler{}
			r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
			t.Cleanup(r.Close)

			nextAgent(t, s).Refuse(tc.grpc, &localpb.ErrorDetail{Code: tc.code, Message: "refused"})
			st := wantLastState(t, h, func(s State) bool { return s.Phase == Refused }, "the refused state")
			if e := peerErrorOf(t, st); e.Code != Code(tc.code) {
				t.Fatalf("refusal code = %v, want %v", e.Code, tc.code)
			}

			expectNoAgent(t, s)
			if err := r.Rename("bot"); err != nil {
				t.Fatalf("ReportName with the same name: %v", err)
			}
			expectNoAgent(t, s)

			if err := r.Rename("bot2"); err != nil {
				t.Fatalf("ReportName: %v", err)
			}
			conn := nextAgent(t, s)
			if got := conn.First.GetRegistration().GetName(); got != "bot2" {
				t.Fatalf("new stream states %q, want bot2", got)
			}
		})
	}
}

// TestBackoffSequence checks the waits between attempts: 250 ms, 500 ms, 1 s,
// 2 s, 4 s and then 5 s.
func TestBackoffSequence(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	rec := &waitRecorder{}
	c := newFakeClient(t, path, rec.record)
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	t.Cleanup(r.Close)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		for {
			conn, err := s.NextAgent(ctx)
			if err != nil {
				return
			}
			conn.Refuse(codes.ResourceExhausted, &localpb.ErrorDetail{
				Code: localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Message: "refused",
			})
		}
	}()

	want := []time.Duration{
		250 * time.Millisecond, 500 * time.Millisecond, time.Second,
		2 * time.Second, 4 * time.Second, 5 * time.Second, 5 * time.Second,
	}
	waitUntil(t, "the backoff sequence", func() bool { return len(rec.snapshot()) >= len(want) })
	got := rec.snapshot()[:len(want)]
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("backoff[%d] = %v, want %v (all: %v)", i, got[i], want[i], got)
		}
	}
}

// TestBackoffResetsOnCompletion checks that a registration_complete resets the
// backoff, so the wait after the next loss is the initial one again.
func TestBackoffResetsOnCompletion(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	rec := &waitRecorder{}
	c := newFakeClient(t, path, rec.record)
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	t.Cleanup(r.Close)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		for i := 0; i < 2; i++ {
			conn, err := s.NextAgent(ctx)
			if err != nil {
				return
			}
			conn.Refuse(codes.ResourceExhausted, &localpb.ErrorDetail{
				Code: localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Message: "refused",
			})
		}
		conn, err := s.NextAgent(ctx)
		if err != nil {
			return
		}
		if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
			return
		}
		conn.End()
		if _, err := s.NextAgent(ctx); err != nil {
			return
		}
	}()

	want := []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, 250 * time.Millisecond}
	waitUntil(t, "the reset backoff", func() bool { return len(rec.snapshot()) >= len(want) })
	got := rec.snapshot()[:len(want)]
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("backoff[%d] = %v, want %v (all: %v)", i, got[i], want[i], got)
		}
	}
}

type completeCall struct {
	first    bool
	autoJoin bool
}

// TestWorkedExampleBrokerRestart checks that a Broker restart is met with the
// same statement, the remembered topics are rejoined and OnComplete runs a
// second time with first false.
func TestWorkedExampleBrokerRestart(t *testing.T) {
	path := peerstest.SocketPath(t)
	var joinMu sync.Mutex
	var joins []*localpb.JoinTopicRequest
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			joinMu.Lock()
			joins = append(joins, req)
			joinMu.Unlock()
			return &localpb.JoinTopicResponse{Topics: []string{"t1"}}, nil
		},
	})

	completions := make(chan completeCall, 4)
	c := newFakeClient(t, path, fastWait)
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Topics:   []Topic{{Name: "t1"}},
		OnRegistered: func(_ context.Context, _ *Agent, first bool, autoJoin bool) {
			completions <- completeCall{first: first, autoJoin: autoJoin}
		},
	}, &testHandler{})
	t.Cleanup(r.Close)

	first := nextAgent(t, s)
	if err := first.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case got := <-completions:
		if !got.first || !got.autoJoin {
			t.Fatalf("first OnComplete = %+v, want first true, autoJoin true", got)
		}
	case <-time.After(testTimeout):
		t.Fatal("no OnComplete for the first completion")
	}
	waitUntil(t, "the first restoration", func() bool {
		joinMu.Lock()
		defer joinMu.Unlock()
		return len(joins) >= 1
	})

	s.Restart()

	second := nextAgent(t, s)
	reg := second.First.GetRegistration()
	if reg.GetName() != "bot" || reg.GetStableId() != "room-7" {
		t.Fatalf("second statement = %+v, want the same name and stable identifier", reg)
	}
	if err := second.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete after restart: %v", err)
	}
	select {
	case got := <-completions:
		if got.first {
			t.Fatalf("OnComplete after the restart = %+v, want first false", got)
		}
	case <-time.After(testTimeout):
		t.Fatal("no OnComplete after the restart")
	}
	waitUntil(t, "the second restoration", func() bool {
		joinMu.Lock()
		defer joinMu.Unlock()
		return len(joins) >= 2
	})
	joinMu.Lock()
	defer joinMu.Unlock()
	if joins[0].GetAgentId() != "agent-1" || joins[0].GetName() != "t1" {
		t.Fatalf("first JoinTopic = %+v, want agent-1 in t1", joins[0])
	}
}

// TestOnCompleteSerialized checks that two completions never overlap an
// OnComplete call, and that a new completion ends the previous call's context.
func TestOnCompleteSerialized(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	var active int32
	var calls int32
	firstStarted := make(chan struct{})
	release := make(chan struct{})
	firstCtxErr := make(chan error, 1)
	secondStarted := make(chan struct{})
	allDone := make(chan struct{}, 4)

	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		OnRegistered: func(ctx context.Context, _ *Agent, first bool, _ bool) {
			atomic.AddInt32(&calls, 1)
			if atomic.AddInt32(&active, 1) > 1 {
				t.Error("two OnRegistered calls overlapped")
			}
			if first {
				close(firstStarted)
				<-release
				firstCtxErr <- ctx.Err()
			} else {
				close(secondStarted)
			}
			atomic.AddInt32(&active, -1)
			allDone <- struct{}{}
		},
	}, &testHandler{})
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case <-firstStarted:
	case <-time.After(testTimeout):
		t.Fatal("the first OnComplete did not start")
	}

	// A second completion cancels the first call's context and queues another
	// call behind it.
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("second Complete: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := atomic.LoadInt32(&active); got != 1 {
		t.Fatalf("active OnComplete calls = %d, want 1 while the first is blocked", got)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("OnComplete calls = %d, want 1 before the first returns", got)
	}

	close(release)
	select {
	case err := <-firstCtxErr:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the first call's ctx error = %v, want context.Canceled", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("the first OnComplete did not return")
	}
	select {
	case <-secondStarted:
	case <-time.After(testTimeout):
		t.Fatal("the second OnComplete did not start after the first returned")
	}
	select {
	case <-allDone:
	case <-time.After(testTimeout):
		t.Fatal("the second OnComplete did not return")
	}
}

// joinRecordingClient implements only JoinTopic and answers at once, so the
// caller's goroutine never yields between the call and the memory write.
type joinRecordingClient struct {
	localpb.LocalClient
	mu    sync.Mutex
	joins []string
}

func (c *joinRecordingClient) JoinTopic(_ context.Context, req *localpb.JoinTopicRequest, _ ...grpc.CallOption) (*localpb.JoinTopicResponse, error) {
	c.mu.Lock()
	c.joins = append(c.joins, req.GetName())
	c.mu.Unlock()
	return &localpb.JoinTopicResponse{}, nil
}

func (c *joinRecordingClient) joined() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.joins...)
}

// TestRestoreKeepsTheMemoryOfTheCompletion checks that a topic joined by
// OnComplete during one completion is not rejoined by that completion's
// restoring round. The round works from the topic memory as it was when the
// completion arrived, before OnComplete can add to it.
func TestRestoreKeepsTheMemoryOfTheCompletion(t *testing.T) {
	// One P runs OnComplete before the restoring round in every round without
	// the race detector and in about half of the rounds with it. The test passes
	// in either order: the completion handler takes the round's topics before
	// OnComplete starts.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

	client := &joinRecordingClient{}
	stop, stopCancel := context.WithCancel(context.Background())
	defer stopCancel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	r := &Agent{
		opts: AgentOptions{
			OnRegistered: func(ctx context.Context, reg *Agent, first, autoJoin bool) {
				if !first || !autoJoin {
					return
				}
				if _, err := reg.Join(ctx, Topic{Name: "t1"}); err != nil {
					t.Errorf("Join: %v", err)
				}
			},
		},
		log:         slog.New(slog.DiscardHandler),
		stop:        stop,
		stateCh:     make(chan State, 8),
		stateChange: make(chan struct{}),
		name:        "bot",
		local:       client,
	}
	r.memory = newTopicMemory(nil, nil, nil, r.log)

	s := &streamState{ctx: ctx, client: client, name: "bot"}
	var completed bool
	var completion *completionState
	r.handleComplete(s, &localpb.RegistrationComplete{AgentId: "agent-1", AgentAddress: "bot@hostB", AutoJoin: true}, &completed, &completion)
	r.work.Wait()

	if got := client.joined(); len(got) != 1 || got[0] != "t1" {
		t.Fatalf("JoinTopic calls = %v, want exactly one join of t1", got)
	}
}

// TestReportNameAndStatusInEachPhase checks the report rules of ReportName and
// ReportStatus in Connecting, Waiting and Registered.
func TestReportNameAndStatusInEachPhase(t *testing.T) {
	t.Run("connecting states the name in the next attempt", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		t.Cleanup(r.Close)

		wantLastState(t, h, func(s State) bool { return s.Phase == Connecting && hasUnavailable(s.Err) }, "the connecting state")
		if err := r.Rename("bot2"); err != nil {
			t.Fatalf("ReportName: %v", err)
		}
		if err := r.SetStatus(StatusBusy); err != nil {
			t.Fatalf("ReportStatus: %v", err)
		}
		s := peerstest.Start(t, path, peerstest.Handlers{})
		reg := nextAgent(t, s).First.GetRegistration()
		if reg.GetName() != "bot2" {
			t.Errorf("name = %q, want bot2", reg.GetName())
		}
		if reg.GetStatus() != localpb.AgentStatus_AGENT_STATUS_BUSY {
			t.Errorf("status = %v, want busy", reg.GetStatus())
		}
	})

	t.Run("waiting sends after completion when the value differs", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		t.Cleanup(r.Close)

		conn := nextAgent(t, s)
		if err := conn.NotRegistered(localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED, ""); err != nil {
			t.Fatalf("NotRegistered: %v", err)
		}
		wantLastState(t, h, func(s State) bool { return s.Phase == Waiting }, "the waiting state")
		if err := r.Rename("bot2"); err != nil {
			t.Fatalf("ReportName: %v", err)
		}
		if err := r.SetStatus(StatusWaiting); err != nil {
			t.Fatalf("ReportStatus: %v", err)
		}
		if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

		var name, stat bool
		for range 2 {
			up := recvUp(t, conn)
			switch evt := up.Event.(type) {
			case *localpb.AgentUp_NameReport:
				name = evt.NameReport.GetName() == "bot2"
			case *localpb.AgentUp_StatusReport:
				stat = evt.StatusReport.GetStatus() == localpb.AgentStatus_AGENT_STATUS_WAITING
			}
		}
		if !name || !stat {
			t.Fatalf("name report = %v, status report = %v, want both", name, stat)
		}
	})

	t.Run("registered sends at once and refuses a non-compliant name", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		t.Cleanup(r.Close)

		conn := nextAgent(t, s)
		if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

		var nameErr *envelope.NameError
		if err := r.Rename("Bad Name"); !errors.As(err, &nameErr) {
			t.Fatalf("ReportName(non-compliant) = %v, want *envelope.NameError", err)
		}
		if err := r.SetStatus(StatusBusy); err != nil {
			t.Fatalf("ReportStatus: %v", err)
		}
		if err := r.Rename("bot2"); err != nil {
			t.Fatalf("ReportName: %v", err)
		}
		if got := recvUp(t, conn).GetStatusReport().GetStatus(); got != localpb.AgentStatus_AGENT_STATUS_BUSY {
			t.Errorf("first frame after ReportStatus = status %v, want busy", got)
		}
		if got := recvUp(t, conn).GetNameReport().GetName(); got != "bot2" {
			t.Errorf("second frame = name %q, want bot2 (the non-compliant name sent nothing)", got)
		}
	})

	t.Run("refused never leaves and sends nothing", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		t.Cleanup(r.Close)

		nextAgent(t, s).Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "refused",
		})
		wantLastState(t, h, func(s State) bool { return s.Phase == Refused }, "the refused state")
		if err := r.SetStatus(StatusBusy); err != nil {
			t.Fatalf("ReportStatus: %v", err)
		}
		if err := r.Rename("bot"); err != nil {
			t.Fatalf("ReportName with the same name: %v", err)
		}
		expectNoAgent(t, s)
		st, _ := h.last()
		if st.Phase != Refused {
			t.Fatalf("phase = %v, want Refused", st.Phase)
		}
	})
}

// TestJoinLeaveOutsideRegistered checks that Join and Leave fail with
// not_registered without reaching the Broker while not registered.
func TestJoinLeaveOutsideRegistered(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)

	_, err := r.Join(context.Background(), Topic{Name: "t1"})
	wantDetailCode(t, err, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	if st, ok := status.FromError(err); !ok || st.Code() != codes.FailedPrecondition {
		t.Fatalf("Join error code = %v, want FailedPrecondition", err)
	}
	_, err = r.Leave(context.Background(), "t1")
	wantDetailCode(t, err, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	for _, call := range s.Calls() {
		if call.Method == "JoinTopic" || call.Method == "LeaveTopic" {
			t.Fatalf("a topic call reached the Broker while not registered: %s", call.Method)
		}
	}

	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	if _, err := r.Join(context.Background(), Topic{Name: "t1"}); err != nil {
		t.Fatalf("Join while registered: %v", err)
	}
}

// TestJoinIfOutsideRegistered checks that a conditional join fails with
// not_registered without evaluating its condition or reaching the Broker.
func TestJoinIfOutsideRegistered(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
	})
	c := newFakeClient(t, path, fastWait)
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	t.Cleanup(r.Close)
	_ = nextAgent(t, s)

	conditionRan := false
	joined, err := r.JoinIf(context.Background(), Topic{Name: "t1"}, func() bool {
		conditionRan = true
		return true
	})
	if joined {
		t.Fatal("JoinIf reported a join while not registered")
	}
	wantDetailCode(t, err, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	if conditionRan {
		t.Fatal("JoinIf evaluated its condition without a registered handle")
	}
	for _, call := range s.Calls() {
		if call.Method == "JoinTopic" {
			t.Fatal("a JoinTopic call reached the Broker while not registered")
		}
	}
}

// TestJoinLeaveUpdateMemory checks that Join and Leave reach the Broker with
// the agent ID and change the memory and OnMembership only on success.
func TestJoinLeaveUpdateMemory(t *testing.T) {
	path := peerstest.SocketPath(t)
	joinErr := error(nil)
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			if joinErr != nil {
				return nil, joinErr
			}
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(_ context.Context, req *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})

	memberships := make(chan []Topic, 8)
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:         "bot",
		StableID:     "room-7",
		OnMembership: func(topics []Topic) { memberships <- topics },
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	topics, err := r.Join(context.Background(), Topic{Name: "t1", Public: true, Description: "team backend"})
	if err != nil {
		t.Fatalf("Join: %v", err)
	}
	if len(topics) != 1 || topics[0] != "t1" {
		t.Fatalf("Join topics = %v, want [t1]", topics)
	}
	select {
	case m := <-memberships:
		if len(m) != 1 || m[0] != (Topic{Name: "t1", Public: true, Description: "team backend"}) {
			t.Fatalf("membership = %+v, want t1 public with its description", m)
		}
	case <-time.After(testTimeout):
		t.Fatal("OnMembership was not called after a successful join")
	}
	var joinReq *localpb.JoinTopicRequest
	for _, call := range s.Calls() {
		if call.Method == "JoinTopic" {
			joinReq = call.Request.(*localpb.JoinTopicRequest)
		}
	}
	if joinReq.GetAgentId() != "agent-1" {
		t.Errorf("JoinTopic agent id = %q, want agent-1", joinReq.GetAgentId())
	}

	if _, err := r.Leave(context.Background(), "t1"); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	select {
	case m := <-memberships:
		if len(m) != 0 {
			t.Fatalf("membership after leave = %+v, want empty", m)
		}
	case <-time.After(testTimeout):
		t.Fatal("OnMembership was not called after a successful leave")
	}

	joinErr = quotaRefusal()
	if _, err := r.Join(context.Background(), Topic{Name: "t2"}); err == nil {
		t.Fatal("Join succeeded against a refusing Broker")
	}
	select {
	case m := <-memberships:
		t.Fatalf("OnMembership called after a failed join: %+v", m)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestJoinLeaveMapBrokerErrors checks that a Broker refusal carrying an
// ErrorDetail comes back from Join, JoinIf and Leave as *Error.
func TestJoinLeaveMapBrokerErrors(t *testing.T) {
	path := peerstest.SocketPath(t)
	refusal := peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
		Code:                         localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE,
		Message:                      "not visible",
		OriginatingBrokerFingerprint: []byte{0xab, 0xcd},
	})
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return nil, refusal
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return nil, refusal
		},
	})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)
	if err := nextAgent(t, s).Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	calls := []struct {
		name string
		call func() error
	}{
		{"Join", func() error {
			_, err := r.Join(context.Background(), Topic{Name: "t1"})
			return err
		}},
		{"JoinIf", func() error {
			_, err := r.JoinIf(context.Background(), Topic{Name: "t1"}, func() bool { return true })
			return err
		}},
		{"Leave", func() error {
			_, err := r.Leave(context.Background(), "t1")
			return err
		}},
	}
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("%s error = %v, want *Error", tc.name, err)
			}
			if e.Code != CodeNotVisible || e.Message != "not visible" || e.Broker != "abcd" {
				t.Fatalf("%s error = %+v, want not_visible from Broker abcd", tc.name, e)
			}
			if !errors.Is(err, ErrNotVisible) {
				t.Fatalf("%s error does not match ErrNotVisible", tc.name)
			}
			if st, ok := status.FromError(err); !ok || st.Code() != codes.FailedPrecondition {
				t.Fatalf("%s gRPC status = %v, want FailedPrecondition", tc.name, err)
			}
		})
	}
}

// TestTopicCallsRefuseEmptyName checks that Join, JoinIf and Leave refuse an
// empty topic name locally, before anything reaches the Broker (REQ-sdk-008).
func TestTopicCallsRefuseEmptyName(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)
	if err := nextAgent(t, s).Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	const wantText = "this agent has no default topic; pass a topic name"
	calls := []struct {
		name string
		call func() error
	}{
		{"Join", func() error {
			_, err := r.Join(context.Background(), Topic{})
			return err
		}},
		{"JoinIf", func() error {
			_, err := r.JoinIf(context.Background(), Topic{}, func() bool { return true })
			return err
		}},
		{"Leave", func() error {
			_, err := r.Leave(context.Background(), "")
			return err
		}},
	}
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("%s error = %v, want *Error", tc.name, err)
			}
			if e.Code != CodeInvalidArgument || e.Message != wantText {
				t.Fatalf("%s error = %+v, want invalid_argument %q", tc.name, e, wantText)
			}
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("%s error does not match ErrInvalidArgument", tc.name)
			}
		})
	}
	for _, call := range s.Calls() {
		if call.Method == "JoinTopic" || call.Method == "LeaveTopic" {
			t.Fatalf("an empty topic name reached the Broker: %s", call.Method)
		}
	}
}

// TestLeaveJoinedMapsErrors checks that LeaveJoined refuses before the
// registration completes and maps a Broker refusal to *Error.
func TestLeaveJoinedMapsErrors(t *testing.T) {
	path := peerstest.SocketPath(t)
	refusal := peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
		Message: "too many topics",
	})
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return nil, refusal
		},
	})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7", Topics: []Topic{{Name: "t1"}}}, h)
	t.Cleanup(r.Close)
	conn := nextAgent(t, s)

	_, err := r.LeaveJoined(context.Background(), []string{"t1"})
	if !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("LeaveJoined before registration = %v, want ErrNotRegistered", err)
	}
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeNotRegistered {
		t.Fatalf("LeaveJoined before registration = %v, want *Error of not_registered", err)
	}

	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	_, err = r.LeaveJoined(context.Background(), []string{"t1"})
	if !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("LeaveJoined against a refusing Broker = %v, want ErrQuotaExceeded", err)
	}
	if !errors.As(err, &e) || e.Code != CodeQuotaExceeded || e.Message != "too many topics" {
		t.Fatalf("LeaveJoined error = %v, want *Error of quota_exceeded", err)
	}
}

// TestDeliveriesReportedOnArrivedStream checks that a delivery is dispatched
// and reported on the stream it arrived on.
func TestDeliveriesReportedOnArrivedStream(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId: 3, MessageId: "m-1", Sender: "alice@hostA", Text: "hi", TimeLimitMs: 1000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	up := recvUp(t, conn)
	rep := up.GetDeliveryReport()
	if rep == nil {
		t.Fatalf("frame = %v, want a delivery report", up)
	}
	if rep.GetDeliveryId() != 3 || rep.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Fatalf("report = %+v, want delivery 3 accepted", rep)
	}
}

// TestAgentChangedUpdatesAddress checks that agent_changed replaces the
// handle's address and is reported.
func TestAgentChangedUpdatesAddress(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	if err := conn.Changed(&localpb.AgentChangedEvent{AgentId: "agent-1", AgentAddress: "bot2@hostB"}); err != nil {
		t.Fatalf("Changed: %v", err)
	}
	st := wantLastState(t, h, func(s State) bool {
		return s.Phase == Registered && s.Address == "bot2@hostB"
	}, "the changed address")
	if st.AgentID != "agent-1" {
		t.Errorf("agent id = %q, want agent-1", st.AgentID)
	}
}

// TestStreamLostWithoutDetailClassifiedByLost checks that a stream that ends
// without an ErrorDetail is classified through Connector.Lost.
func TestStreamLostWithoutDetailClassifiedByLost(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	nextAgent(t, s).End()
	st := wantLastState(t, h, func(s State) bool {
		return s.Phase == Connecting && s.Err != nil
	}, "the lost-connection state")
	if u := unavailableOf(t, st); u.Phase != localclient.PhaseUnavailable {
		t.Fatalf("phase = %v, want PhaseUnavailable", u.Phase)
	}
}

// TestConnectionClosedWhenLastStreamEnds checks that a connection whose stream
// ended without an ErrorDetail takes no new stream while another stream keeps
// it open, and that a new handle opens a second connection.
func TestConnectionDeadAfterLost(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	ha := &testHandler{}
	a := register(t, c, AgentOptions{Name: "alpha", StableID: "s-alpha"}, ha)
	b := register(t, c, AgentOptions{Name: "beta", StableID: "s-beta"}, &testHandler{})
	t.Cleanup(a.Close)
	t.Cleanup(b.Close)

	var connA, connB *peerstest.AgentConn
	for range 2 {
		conn := nextAgent(t, s)
		if conn.First.GetRegistration().GetName() == "alpha" {
			connA = conn
		} else {
			connB = conn
		}
	}
	if connA == nil || connB == nil {
		t.Fatal("both streams did not arrive")
	}
	if connA.ConnID() != connB.ConnID() {
		t.Fatalf("the two streams are on different connections (%d, %d)", connA.ConnID(), connB.ConnID())
	}
	connA.End()
	wantLastState(t, ha, func(st State) bool { return st.Phase == Connecting && hasUnavailable(st.Err) }, "the lost-connection state")

	cc := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	t.Cleanup(cc.Close)
	if got := nextAgent(t, s).ConnID(); got == connA.ConnID() {
		t.Fatalf("the new stream is on the dead connection %d", got)
	}
}

// TestCloseDuringDelivery checks that Close waits for the in-flight delivery's
// report, reports later deliveries not accepted, ends the stream and makes no
// further State call.
func TestCloseDuringDelivery(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	started := make(chan struct{})
	h := &testHandler{}
	h.deliver = func(_ context.Context, d Message) Outcome {
		if d.ID == "m-1" {
			close(started)
			time.Sleep(700 * time.Millisecond)
			return Accepted
		}
		return Accepted
	}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 1, MessageId: "m-1", Text: "hi", TimeLimitMs: 400}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	select {
	case <-started:
	case <-time.After(testTimeout):
		t.Fatal("the handler did not start")
	}

	var reportsMu sync.Mutex
	reports := map[uint64]localpb.DeliveryOutcome{}
	collected := make(chan struct{})
	go func() {
		defer close(collected)
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		for {
			up, err := conn.Recv(ctx)
			if err != nil {
				return
			}
			if rep := up.GetDeliveryReport(); rep != nil {
				reportsMu.Lock()
				reports[rep.GetDeliveryId()] = rep.GetOutcome()
				reportsMu.Unlock()
			}
		}
	}()

	closed := make(chan struct{})
	startedAt := time.Now()
	go func() {
		r.Close()
		close(closed)
	}()
	time.Sleep(30 * time.Millisecond)
	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 2, MessageId: "m-2", Text: "later", TimeLimitMs: 1000}); err != nil {
		t.Fatalf("second Deliver: %v", err)
	}

	select {
	case <-closed:
	case <-time.After(testTimeout):
		t.Fatal("Close did not return")
	}
	if elapsed := time.Since(startedAt); elapsed < 350*time.Millisecond {
		t.Fatalf("Close returned after %v, before the delivery's 400 ms time limit", elapsed)
	}
	select {
	case <-conn.Done():
	case <-time.After(testTimeout):
		t.Fatal("the stream did not end")
	}
	countAfter := h.count()
	time.Sleep(20 * time.Millisecond)
	if got := h.count(); got != countAfter {
		t.Fatalf("State calls after Close = %d, want %d", got-countAfter, countAfter)
	}

	select {
	case <-collected:
	case <-time.After(testTimeout):
		t.Fatal("the report collector did not finish")
	}
	reportsMu.Lock()
	defer reportsMu.Unlock()
	if got, ok := reports[1]; !ok || got != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
		t.Errorf("report for delivery 1 = %v (present %v), want uncertain (%v)", got, ok, reports)
	}
	if reports[2] != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
		t.Errorf("report for delivery 2 = %v, want not accepted (%v)", reports[2], reports)
	}
}

// TestCloseIdempotentAndClearsState checks that Close is idempotent, returns
// after the handle's goroutines end, and clears the agent ID and local client.
func TestCloseIdempotentAndClearsState(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); r.Close() }()
	go func() { defer wg.Done(); r.Close() }()
	wg.Wait()

	if st := r.State(); st.Phase != Closed || st.AgentID != "" {
		t.Errorf("State after Close = %+v, want Closed with no agent ID", st)
	}
	if r.Local() != nil {
		t.Errorf("Local = %v, want nil after Close", r.Local())
	}
	if err := r.Rename("bot2"); err != nil {
		t.Errorf("ReportName after Close: %v", err)
	}
	if err := r.SetStatus(StatusBusy); err != nil {
		t.Errorf("ReportStatus after Close: %v", err)
	}
}

// TestCloseBeforeStreamOpens checks that Close returns promptly while the
// handle is still connecting.
func TestCloseBeforeStreamOpens(t *testing.T) {
	path := peerstest.SocketPath(t)
	// A target that never answers keeps the handle connecting.
	c := newFakeClient(t, path, func(ctx context.Context, _ time.Duration) error {
		<-ctx.Done()
		return ctx.Err()
	})
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	done := make(chan struct{})
	go func() {
		r.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("Close did not return")
	}
}

// TestReportNameTrimsNothing checks that a non-compliant name is returned as
// *envelope.NameError and the handle keeps its name.
func TestReportNameRejectsNonCompliant(t *testing.T) {
	path := peerstest.SocketPath(t)
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	var nameErr *envelope.NameError
	if err := r.Rename(strings.Repeat("a", envelope.MaxNameBytes+1)); !errors.As(err, &nameErr) {
		t.Fatalf("ReportName = %v, want *envelope.NameError", err)
	}
}

// TestRefusedRetriesNameChangedWhileConnecting checks that a name reported
// before the refusal arrives replaces the refused name, so the handle starts a
// new attempt with it instead of waiting in Refused.
func TestRefusedRetriesNameChangedWhileConnecting(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	first := nextAgent(t, s)
	if got := first.First.GetRegistration().GetName(); got != "bot" {
		t.Fatalf("the first stream states %q, want bot", got)
	}
	if err := r.Rename("bot2"); err != nil {
		t.Fatalf("ReportName: %v", err)
	}
	first.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		Message: "refused",
	})

	second := nextAgent(t, s)
	if got := second.First.GetRegistration().GetName(); got != "bot2" {
		t.Fatalf("the retried stream states %q, want bot2", got)
	}
}

// TestRefusedSeesNameReportedAtStateStore checks the race the merged critical
// section in setRefusedOrRenamed closes: a ReportName landing after the refused
// decision but before the refused state is stored must still start a new attempt
// with the new name, rather than leave the handle waiting in Refused forever.
func TestRefusedSeesNameReportedAtStateStore(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	first := nextAgent(t, s)
	if got := first.First.GetRegistration().GetName(); got != "bot" {
		t.Fatalf("the first stream states %q, want bot", got)
	}

	// Report another name exactly between the refused decision and the state
	// store, where a concurrent ReportName would land in the race.
	r.beforeRefuseState = func() {
		if err := r.Rename("bot2"); err != nil {
			t.Errorf("ReportName: %v", err)
		}
	}
	first.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		Message: "refused",
	})

	second := nextAgent(t, s)
	if got := second.First.GetRegistration().GetName(); got != "bot2" {
		t.Fatalf("the retried stream states %q, want bot2", got)
	}
}

// TestLeavingRefusedReportsConnecting checks that after ReportName gives another
// name the handle reports Connecting with no reason before the next attempt.
func TestLeavingRefusedReportsConnecting(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	nextAgent(t, s).Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		Message: "refused",
	})
	wantLastState(t, h, func(st State) bool { return st.Phase == Refused }, "the refused state")

	if err := r.Rename("bot2"); err != nil {
		t.Fatalf("ReportName: %v", err)
	}
	nextAgent(t, s)
	st := wantLastState(t, h, func(st State) bool { return st.Phase == Connecting }, "the connecting state after leaving Refused")
	if st.Err != nil {
		t.Fatalf("state after leaving Refused = %+v, want no reason", st)
	}
}

// blockingStateHandler blocks every State call until its gate closes, so the
// main loop cannot advance past a state report.
type blockingStateHandler struct {
	entered chan struct{}
	gate    chan struct{}
	hit     chan Message
}

func (h *blockingStateHandler) state(State) {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.gate
}

func (h *blockingStateHandler) Deliver(_ context.Context, d Message) Outcome {
	h.hit <- d
	return Accepted
}

// TestCloseDoesNotDispatchQueuedDeliveries checks that a delivery queued while
// the main loop is blocked is not handed to the handler once Close begins.
func TestCloseDoesNotDispatchQueuedDeliveries(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &blockingStateHandler{
		entered: make(chan struct{}, 1),
		gate:    make(chan struct{}),
		hit:     make(chan Message, 8),
	}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7", OnState: h.state}, h)

	select {
	case <-h.entered:
	case <-time.After(testTimeout):
		t.Fatal("the first state callback did not start")
	}

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	// The main loop blocks sending the registered state while the state loop is
	// still in the first State call, so the deliveries below stay queued.
	waitUntil(t, "the registered state to be set", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.state.Phase == Registered
	})
	for i := range 4 {
		if err := conn.Deliver(&localpb.Delivery{DeliveryId: uint64(i + 1), TimeLimitMs: 1000}); err != nil {
			t.Fatalf("Deliver %d: %v", i+1, err)
		}
	}

	closed := make(chan struct{})
	go func() {
		r.Close()
		close(closed)
	}()
	waitUntil(t, "Close to begin", func() bool { return r.stop.Err() != nil })
	close(h.gate)

	select {
	case <-closed:
	case <-time.After(testTimeout):
		t.Fatal("Close did not return")
	}
	select {
	case d := <-h.hit:
		t.Fatalf("handler called for message %s after Close began", d.ID)
	default:
	}
}

// drainableStream builds a stream state whose queued events can be drained
// without a writer.
func drainableStream(t *testing.T, deliveries ...*localpb.Delivery) *streamState {
	t.Helper()
	s := &streamState{
		events:        make(chan streamEvent, len(deliveries)),
		writerErr:     make(chan error, 1),
		flushReq:      make(chan struct{}),
		flushed:       make(chan struct{}),
		writerStopped: make(chan struct{}),
	}
	close(s.writerStopped)
	for _, d := range deliveries {
		s.events <- streamEvent{ev: &localpb.AgentDown{Event: &localpb.AgentDown_Delivery{Delivery: d}}}
	}
	return s
}

// TestShutdownStreamMarksClosingBeforeDraining checks that a delivery drained
// while the stream is being closed is reported not accepted, never handed to
// the handler.
func TestShutdownStreamMarksClosingBeforeDraining(t *testing.T) {
	hit := make(chan Message, 4)
	reports := make(chan *localpb.DeliveryReport, 4)
	d := newDispatcher(
		func(_ context.Context, dl Message) Outcome {
			hit <- dl
			return Accepted
		},
		func(rep *localpb.DeliveryReport) { reports <- rep },
		slog.New(slog.DiscardHandler),
	)
	deliveries := []*localpb.Delivery{
		{DeliveryId: 1, TimeLimitMs: 1000},
		{DeliveryId: 2, TimeLimitMs: 1000},
		{DeliveryId: 3, TimeLimitMs: 1000},
		{DeliveryId: 4, TimeLimitMs: 1000},
	}
	r := &Agent{log: slog.New(slog.DiscardHandler)}
	r.shutdownStream(drainableStream(t, deliveries...), d)

	select {
	case dl := <-hit:
		t.Fatalf("handler called for message %q after Close began", dl.ID)
	default:
	}
	got := drainReports(reports)
	if len(got) != len(deliveries) {
		t.Fatalf("reports = %d, want %d", len(got), len(deliveries))
	}
	for _, rep := range got {
		if rep.Outcome != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
			t.Errorf("delivery %d: outcome = %v, want not accepted", rep.DeliveryId, rep.Outcome)
		}
	}
}

// TestCloseWaitsForDeliveriesOnLostStreams checks that Close returns only after
// the delivery goroutines of a stream lost earlier have ended.
func TestCloseWaitsForDeliveriesOnLostStreams(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	base := runtime.NumGoroutine()

	started := make(chan struct{})
	h := &testHandler{}
	h.deliver = func(ctx context.Context, _ Message) Outcome {
		close(started)
		<-ctx.Done()
		return Uncertain
	}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 1, TimeLimitMs: 2000}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	select {
	case <-started:
	case <-time.After(testTimeout):
		t.Fatal("the handler did not start")
	}

	conn.End()
	wantLastState(t, h, func(st State) bool {
		return st.Phase == Connecting && hasUnavailable(st.Err)
	}, "the lost-stream state")

	r.Close()

	deadline := time.Now().Add(500 * time.Millisecond)
	for runtime.NumGoroutine() > base && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > base {
		t.Fatalf("goroutines after Close = %d, want at most the pre-Open %d", got, base)
	}
}

// TestLostStreamReconnectsWhileDeliveriesRun checks that a lost stream enters
// Connecting and opens the next stream without waiting for the deliveries it
// already dispatched, and that Close waits for them to report.
func TestLostStreamReconnectsWhileDeliveriesRun(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)

	started := make(chan struct{})
	h := &testHandler{}
	h.deliver = func(ctx context.Context, _ Message) Outcome {
		close(started)
		<-ctx.Done()
		return Uncertain
	}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	// The lost stream is gone when its report settles, so observe the
	// dispatcher directly.
	r.mu.Lock()
	d := r.dispatchers[0]
	r.mu.Unlock()
	reports := make(chan *localpb.DeliveryReport, 1)
	d.reportMu.Lock()
	d.report = func(rep *localpb.DeliveryReport) { reports <- rep }
	d.reportMu.Unlock()

	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 1, TimeLimitMs: 3000}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	select {
	case <-started:
	case <-time.After(testTimeout):
		t.Fatal("the handler did not start")
	}

	conn.End()

	reconnectDeadline := time.Now().Add(500 * time.Millisecond)
	for {
		if st, ok := h.last(); ok && st.Phase == Connecting && hasUnavailable(st.Err) {
			break
		}
		if time.Now().After(reconnectDeadline) {
			t.Fatal("no Connecting state within 500ms of the lost stream")
		}
		time.Sleep(2 * time.Millisecond)
	}
	nextCtx, nextCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer nextCancel()
	if _, err := s.NextAgent(nextCtx); err != nil {
		t.Fatalf("no new stream within 500ms of the lost stream: %v", err)
	}

	closed := make(chan struct{})
	go func() {
		r.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned before the lost stream's delivery reported")
	case <-time.After(250 * time.Millisecond):
	}
	select {
	case rep := <-reports:
		if rep.GetDeliveryId() != 1 {
			t.Errorf("delivery id = %d, want 1", rep.GetDeliveryId())
		}
	case <-time.After(testTimeout):
		t.Fatal("the lost stream's delivery did not report")
	}
	select {
	case <-closed:
	case <-time.After(testTimeout):
		t.Fatal("Close did not return after the delivery reported")
	}
}

// TestEndedStreamDispatchersAreRetired checks that a handle drops a stream's
// dispatcher once the stream has ended and its deliveries have reported,
// instead of keeping one per stream it has ever served.
func TestEndedStreamDispatchersAreRetired(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	for range 100 {
		nextAgent(t, s).End()
	}

	waitUntil(t, "ended streams' dispatchers to retire", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.dispatchers) <= 1
	})
}

// TestCloseMarksDispatchersBeforeCancel checks that Close marks every
// dispatcher closing within the critical section that records the close, before
// it cancels the handle's context.
func TestCloseMarksDispatchersBeforeCancel(t *testing.T) {
	report := func(*localpb.DeliveryReport) {}
	deliver := func(context.Context, Message) Outcome { return Accepted }
	d1 := newDispatcher(deliver, report, slog.New(slog.DiscardHandler))
	d2 := newDispatcher(deliver, report, slog.New(slog.DiscardHandler))

	r := &Agent{dispatchers: []*dispatcher{d1, d2}, stateCh: make(chan State, 8), stateChange: make(chan struct{})}
	stop, cancel := context.WithCancel(context.Background())
	r.stop = stop
	r.stopCancel = func() {
		r.mu.Lock()
		dispatchers := append([]*dispatcher(nil), r.dispatchers...)
		r.mu.Unlock()
		for _, d := range dispatchers {
			d.mu.Lock()
			closing := d.closing
			d.mu.Unlock()
			if !closing {
				t.Errorf("dispatcher not marked closing before the context cancel")
			}
		}
		cancel()
	}
	r.Close()

	// A dispatcher added once the handle is closed is marked at once.
	r2 := &Agent{closed: true}
	d3 := newDispatcher(deliver, report, slog.New(slog.DiscardHandler))
	r2.addDispatcher(d3)
	d3.mu.Lock()
	closing := d3.closing
	d3.mu.Unlock()
	if !closing {
		t.Fatalf("dispatcher added to a closed handle was not marked closing")
	}
}

// TestCloseReturnsWhileAnotherHandleWaitsForVersionMismatch checks that a
// handle blocked behind another handle's version-mismatch wait still closes
// within a bounded time.
func TestCloseReturnsWhileAnotherHandleWaitsForVersionMismatch(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion + 1}, nil
		},
	})
	c := newFakeClient(t, path, fastWait)
	h1 := &testHandler{}
	r1 := register(t, c, AgentOptions{Name: "one", StableID: "s-1"}, h1)
	t.Cleanup(r1.Close)

	wantLastState(t, h1, func(st State) bool {
		return st.Phase == Connecting && errors.Is(st.Err, ErrVersionMismatch)
	}, "the first handle's version mismatch")
	// Wait until the first handle holds the gate in its mismatch wait, so the
	// second handle is certain to wait for it rather than take it first.
	waitUntil(t, "the first handle to hold the gate", func() bool { return len(c.gate) == 1 })

	gateWait := make(chan struct{}, 1)
	c.onGateWait = func() {
		select {
		case gateWait <- struct{}{}:
		default:
		}
	}
	r2 := register(t, c, AgentOptions{Name: "two", StableID: "s-2"}, &testHandler{})
	select {
	case <-gateWait:
	case <-time.After(testTimeout):
		t.Fatal("the second handle did not reach the gate wait")
	}
	closed := make(chan struct{})
	go func() {
		r2.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close of the handle not waiting for the mismatch blocked")
	}
}

// TestRegistrationOnDroppedBeforeOnMembership checks that the runtime calls
// Options.OnDropped with the Broker's error before OnMembership reports the
// removal.
func TestRegistrationOnDroppedBeforeOnMembership(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return nil, detailStatus(codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "unknown topic")
		},
	})

	var mu sync.Mutex
	var events []string
	var droppedErr error
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Topics:   []Topic{{Name: "t1"}},
		OnDropped: func(name string, err error) {
			mu.Lock()
			events = append(events, "dropped:"+name)
			droppedErr = err
			mu.Unlock()
		},
		OnMembership: func(topics []Topic) {
			mu.Lock()
			events = append(events, fmt.Sprintf("membership:%d", len(topics)))
			mu.Unlock()
		},
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
	waitUntil(t, "OnDropped and OnMembership", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) == 2
	})

	mu.Lock()
	got := append([]string(nil), events...)
	err := droppedErr
	mu.Unlock()
	if want := []string{"dropped:t1", "membership:0"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if d := topicErrorDetail(err); d == nil || d.GetMessage() != "unknown topic" {
		t.Fatalf("OnDropped error = %v, want the Broker's detail", err)
	}
}

// TestWaitRegistered checks every outcome WaitRegistered reports.
func TestWaitRegistered(t *testing.T) {
	t.Run("registered", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		t.Cleanup(a.Close)

		_ = nextAgent(t, s).Complete("agent-1", "bot@hostB", true)
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		if err := a.WaitRegistered(ctx); err != nil {
			t.Fatalf("WaitRegistered = %v, want nil", err)
		}
	})

	t.Run("refused", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		t.Cleanup(a.Close)

		nextAgent(t, s).Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "refused",
		})
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		err := a.WaitRegistered(ctx)
		var e *Error
		if !errors.As(err, &e) || e.Code != CodeInvalidArgument {
			t.Fatalf("WaitRegistered = %v, want the invalid_argument refusal", err)
		}
	})

	t.Run("version mismatch", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{
			Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
				return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion + 1}, nil
			},
		})
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		t.Cleanup(a.Close)

		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		if err := a.WaitRegistered(ctx); !errors.Is(err, ErrVersionMismatch) {
			t.Fatalf("WaitRegistered = %v, want ErrVersionMismatch", err)
		}
	})

	t.Run("context ends", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		srv := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, func(ctx context.Context, _ time.Duration) error {
			<-ctx.Done()
			return ctx.Err()
		})
		h := &testHandler{}
		a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		t.Cleanup(a.Close)
		nextAgent(t, srv)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if err := a.WaitRegistered(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitRegistered = %v, want the context error", err)
		}
	})

	t.Run("after close", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
		a.Close()
		if err := a.WaitRegistered(context.Background()); !errors.Is(err, ErrNotRegistered) {
			t.Fatalf("WaitRegistered after Close = %v, want ErrNotRegistered", err)
		}
		if st := a.State(); st.Phase != Closed {
			t.Fatalf("State after Close = %+v, want Closed", st)
		}
	})
}

// TestUniqueAddressFollowsCompletionAndChanges checks that the agent's unique
// address comes from registration_complete and is replaced by each
// agent_changed that carries one.
func TestUniqueAddressFollowsCompletionAndChanges(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(a.Close)

	conn := nextAgent(t, s)
	if err := conn.Send(&localpb.AgentDown{Event: &localpb.AgentDown_RegistrationComplete{
		RegistrationComplete: &localpb.RegistrationComplete{
			AgentId:            "agent-1",
			AgentAddress:       "bot@hostB",
			AgentUniqueAddress: "bot[1]@fp",
			AutoJoin:           true,
		},
	}}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	if got := a.State().UniqueAddress; got != "bot[1]@fp" {
		t.Fatalf("UniqueAddress = %q, want bot[1]@fp", got)
	}

	if err := conn.Changed(&localpb.AgentChangedEvent{AgentAddress: "renamed@hostB", AgentUniqueAddress: "renamed[2]@fp"}); err != nil {
		t.Fatalf("Changed: %v", err)
	}
	waitUntil(t, "the changed unique address", func() bool {
		return a.State().UniqueAddress == "renamed[2]@fp"
	})

	if err := conn.Changed(&localpb.AgentChangedEvent{AgentAddress: "renamed@hostB"}); err != nil {
		t.Fatalf("Changed without a unique address: %v", err)
	}
	waitUntil(t, "the address update without a unique address", func() bool {
		st := a.State()
		return st.Address == "renamed@hostB" && st.UniqueAddress == "renamed[2]@fp"
	})
}

// TestSenderFieldFollowsCompletionAndChanges checks that the sender field is
// set at completion, replaced or kept by changes, and reaches OnState on a
// sender-only change.
func TestSenderFieldFollowsCompletionAndChanges(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(a.Close)

	conn := nextAgent(t, s)
	if err := conn.Send(&localpb.AgentDown{Event: &localpb.AgentDown_RegistrationComplete{
		RegistrationComplete: &localpb.RegistrationComplete{
			AgentId:            "agent-1",
			AgentAddress:       "bot@hostB",
			AgentUniqueAddress: "bot[1]@fp",
			AgentSenderField:   "bot@hostB#111111111111",
			AutoJoin:           true,
		},
	}}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	if got := a.State().SenderField; got != "bot@hostB#111111111111" {
		t.Fatalf("SenderField = %q, want bot@hostB#111111111111", got)
	}

	if err := conn.Changed(&localpb.AgentChangedEvent{
		AgentAddress:     "bot@hostB",
		AgentSenderField: "bot@hostB#222222222222",
	}); err != nil {
		t.Fatalf("Changed with only a sender field: %v", err)
	}
	st := wantLastState(t, h, func(s State) bool {
		return s.SenderField == "bot@hostB#222222222222"
	}, "OnState for the sender-field-only change")
	if st.Address != "bot@hostB" || st.UniqueAddress != "bot[1]@fp" || !st.AutoJoin {
		t.Fatalf("state after the sender-field-only change = %+v, want the other fields unchanged", st)
	}

	if err := conn.Changed(&localpb.AgentChangedEvent{
		AgentAddress:     "renamed@hostB",
		AgentSenderField: "renamed@hostB#333333333333",
	}); err != nil {
		t.Fatalf("Changed with a sender field: %v", err)
	}
	waitUntil(t, "the changed sender field", func() bool {
		return a.State().SenderField == "renamed@hostB#333333333333"
	})

	if err := conn.Changed(&localpb.AgentChangedEvent{AgentAddress: "renamed2@hostB"}); err != nil {
		t.Fatalf("Changed without a sender field: %v", err)
	}
	waitUntil(t, "the address change without a sender field", func() bool {
		st := a.State()
		return st.Address == "renamed2@hostB" && st.SenderField == "renamed@hostB#333333333333"
	})
}

// TestSenderFieldEmptyWhenCompletionOmitsIt checks that a registration_complete
// without a sender field leaves the state's sender field empty.
func TestSenderFieldEmptyWhenCompletionOmitsIt(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(a.Close)

	conn := nextAgent(t, s)
	if err := conn.Send(&localpb.AgentDown{Event: &localpb.AgentDown_RegistrationComplete{
		RegistrationComplete: &localpb.RegistrationComplete{
			AgentId:      "agent-1",
			AgentAddress: "bot@hostB",
			AutoJoin:     true,
		},
	}}); err != nil {
		t.Fatalf("registration_complete: %v", err)
	}
	waitUntil(t, "the registered state", func() bool { return a.State().Phase == Registered })
	if got := a.State().SenderField; got != "" {
		t.Fatalf("SenderField = %q, want empty from a Broker that does not report it", got)
	}
}

// TestHandlerFunc checks that HandlerFunc satisfies Handler.
func TestHandlerFunc(t *testing.T) {
	var got Message
	h := HandlerFunc(func(_ context.Context, m Message) Outcome {
		got = m
		return Accepted
	})
	out := h.Deliver(context.Background(), Message{ID: "id-1", From: "a@b", Text: "hi"})
	if out != Accepted || got.ID != "id-1" || got.From != "a@b" || got.Text != "hi" {
		t.Fatalf("Deliver = %v with message %+v", out, got)
	}
}

// TestCloseBeforeRefusalKeepsClosed checks that a refusal that finishes after
// Close does not overwrite Closed, so WaitRegistered still reports
// ErrNotRegistered.
func TestCloseBeforeRefusalKeepsClosed(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}

	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	atSeam := make(chan struct{})
	release := make(chan struct{})
	r.mu.Lock()
	r.beforeRefuseState = func() {
		close(atSeam)
		<-release
	}
	r.mu.Unlock()

	nextAgent(t, s).Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "refused",
	})
	select {
	case <-atSeam:
	case <-time.After(testTimeout):
		t.Fatal("the refusal did not reach the seam")
	}

	closed := make(chan struct{})
	go func() {
		r.Close()
		close(closed)
	}()
	waitUntil(t, "the closed state", func() bool { return r.State().Phase == Closed })
	close(release)
	select {
	case <-closed:
	case <-time.After(testTimeout):
		t.Fatal("Close did not return")
	}

	if st := r.State(); st.Phase != Closed {
		t.Fatalf("state after the refusal = %+v, want Closed", st)
	}
	if err := r.WaitRegistered(context.Background()); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("WaitRegistered = %v, want ErrNotRegistered", err)
	}
}

// TestSetRefusedAfterCloseKeepsClosed checks that a refusal recorded after Close
// does not overwrite Closed.
func TestSetRefusedAfterCloseKeepsClosed(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	a.Close()

	// Make the refusal name the statement the last attempt sent, so the rename
	// check does not return before the state is stored.
	a.mu.Lock()
	a.refusedName = a.name
	a.mu.Unlock()

	if renamed := a.setRefusedOrRenamed(nil, &Error{Code: CodeInvalidArgument, Message: "refused"}); renamed {
		t.Fatal("setRefusedOrRenamed reported a rename after Close")
	}
	if st := a.State(); st.Phase != Closed {
		t.Fatalf("state = %+v, want Closed", st)
	}
	if err := a.WaitRegistered(context.Background()); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("WaitRegistered = %v, want ErrNotRegistered", err)
	}
}

// blockingHandler blocks in Deliver until released.
type blockingHandler struct {
	entered chan struct{}
	release chan struct{}
}

func (h *blockingHandler) Deliver(context.Context, Message) Outcome {
	close(h.entered)
	<-h.release
	return Accepted
}

// TestSecondCloseWaitsForFirst checks that a Close called while another is in
// progress waits until the first has ended the agent's goroutines.
func TestSecondCloseWaitsForFirst(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, nil)
	h := &blockingHandler{entered: make(chan struct{}), release: make(chan struct{})}
	a := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := a.WaitRegistered(ctx); err != nil {
		t.Fatalf("WaitRegistered: %v", err)
	}

	if err := conn.Deliver(&localpb.Delivery{DeliveryId: 1, MessageId: "11111111-1111-4111-8111-111111111111", Sender: "alice@hostA", Text: "hi", TimeLimitMs: 60000}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	<-h.entered

	firstDone := make(chan struct{})
	go func() {
		a.Close()
		close(firstDone)
	}()
	time.Sleep(50 * time.Millisecond)
	secondDone := make(chan struct{})
	go func() {
		a.Close()
		close(secondDone)
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case <-secondDone:
		t.Fatal("the second Close returned before the first completed")
	default:
	}

	close(h.release)
	select {
	case <-firstDone:
	case <-time.After(testTimeout):
		t.Fatal("the first Close did not return")
	}
	select {
	case <-secondDone:
	case <-time.After(testTimeout):
		t.Fatal("the second Close did not return")
	}
}

// TestSecondCloseWaitsForOnRegistered checks that a Close called while another
// is blocked in work.Wait does not return before the first completes.
func TestSecondCloseWaitsForOnRegistered(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	a := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		OnRegistered: func(context.Context, *Agent, bool, bool) {
			once.Do(func() {
				close(entered)
				<-release
			})
		},
	}, &testHandler{})
	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	<-entered

	firstDone := make(chan struct{})
	go func() {
		a.Close()
		close(firstDone)
	}()
	time.Sleep(100 * time.Millisecond)
	secondDone := make(chan struct{})
	go func() {
		a.Close()
		close(secondDone)
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case <-secondDone:
		t.Fatal("a second Close returned while the first was still waiting")
	default:
	}

	close(release)
	select {
	case <-firstDone:
	case <-time.After(testTimeout):
		t.Fatal("the first Close did not return")
	}
	select {
	case <-secondDone:
	case <-time.After(testTimeout):
		t.Fatal("the second Close did not return")
	}
}

// stepWait records each registration wait and blocks until the test permits it.
type stepWait struct {
	mu      sync.Mutex
	waits   []time.Duration
	permits chan struct{}
}

func newStepWait() *stepWait { return &stepWait{permits: make(chan struct{})} }

func (w *stepWait) record(ctx context.Context, d time.Duration) error {
	w.mu.Lock()
	w.waits = append(w.waits, d)
	w.mu.Unlock()
	select {
	case <-w.permits:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *stepWait) permit(t *testing.T) {
	t.Helper()
	select {
	case w.permits <- struct{}{}:
	case <-time.After(testTimeout):
		t.Fatal("timed out permitting a registration wait")
	}
}

func (w *stepWait) snapshot() []time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]time.Duration(nil), w.waits...)
}

func assertRegistrationSession(t *testing.T, up *localpb.AgentUp, report SessionReport, memory *SessionValue) {
	t.Helper()
	reg := up.GetRegistration()
	if reg == nil {
		t.Fatalf("frame = %v, want a registration", up)
	}
	session := reg.GetSession()
	if session == nil {
		t.Fatal("the registration carries no session report")
	}
	wantID, wantContinued := report.SessionID, report.ContinuedFrom
	if wantContinued == wantID {
		wantContinued = ""
	}
	if session.GetPid() != uint32(report.PID) ||
		session.GetStartedAtMs() != report.StartedAt.UnixMilli() ||
		session.GetSessionId() != wantID ||
		session.GetContinuedFrom() != wantContinued {
		t.Fatalf("session report = %+v, want pid %d started_at_ms %d session %q continued_from %q",
			session, report.PID, report.StartedAt.UnixMilli(), wantID, wantContinued)
	}
	if len(session.GetDefaultTopics()) != len(report.DefaultTopics) {
		t.Fatalf("default topics = %v, want %v", session.GetDefaultTopics(), report.DefaultTopics)
	}
	for i, topic := range report.DefaultTopics {
		if session.GetDefaultTopics()[i] != topic {
			t.Fatalf("default topics = %v, want %v", session.GetDefaultTopics(), report.DefaultTopics)
		}
	}
	if memory == nil {
		if session.GetMemory() != nil {
			t.Fatalf("session report carries memory %v, want none", session.GetMemory())
		}
		return
	}
	got := session.GetMemory()
	if got == nil {
		t.Fatal("the session report carries no memory")
	}
	wantUpdated := int64(0)
	if !memory.UpdatedAt.IsZero() {
		wantUpdated = memory.UpdatedAt.UnixMilli()
	}
	if got.GetSessionId() != memory.SessionID || got.GetName() != memory.Name || got.GetUpdatedAtMs() != wantUpdated {
		t.Fatalf("memory = %+v, want session %q name %q updated_at_ms %d",
			got, memory.SessionID, memory.Name, wantUpdated)
	}
	if len(got.GetTopics()) != len(memory.Topics) {
		t.Fatalf("memory topics = %v, want %+v", got.GetTopics(), memory.Topics)
	}
	for i, topic := range memory.Topics {
		want := &localpb.SessionTopic{Name: topic.Name, IsPublic: topic.Public, Description: topic.Description}
		if !reflect.DeepEqual(got.GetTopics()[i], want) {
			t.Fatalf("memory topic %d = %+v, want %+v", i, got.GetTopics()[i], want)
		}
	}
}

// TestSessionCalledBeforeEachRegistration checks that Session runs once before
// every Registration frame, never concurrently, not after Close, and that each
// frame carries the report and the memory from SessionMemory, normalized.
func TestSessionCalledBeforeEachRegistration(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	report := sessionTestWith(func(r *SessionReport) {
		r.ContinuedFrom = r.SessionID
		r.DefaultTopics = []string{"default-topic"}
	})
	memory := sessionTestMemory()
	var calls, active atomic.Int32
	var overlapped atomic.Bool
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:          "bot",
		StableID:      "room-7",
		SessionMemory: memory,
		Session: func(context.Context) SessionReport {
			if active.Add(1) > 1 {
				overlapped.Store(true)
			}
			defer active.Add(-1)
			time.Sleep(2 * time.Millisecond)
			calls.Add(1)
			return report
		},
	}, h)
	t.Cleanup(r.Close)

	first := nextAgent(t, s)
	if got := calls.Load(); got != 1 {
		t.Fatalf("Session calls = %d, want 1", got)
	}
	assertRegistrationSession(t, first.First, report, memory)
	if err := first.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	first.End()
	second := nextAgent(t, s)
	if got := calls.Load(); got != 2 {
		t.Fatalf("Session calls after a lost stream = %d, want 2", got)
	}
	assertRegistrationSession(t, second.First, report, memory)

	second.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "refused",
	})
	third := nextAgent(t, s)
	if got := calls.Load(); got != 3 {
		t.Fatalf("Session calls after a refusal = %d, want 3", got)
	}
	assertRegistrationSession(t, third.First, report, memory)
	if overlapped.Load() {
		t.Fatal("two Session calls ran at the same time")
	}

	r.Close()
	after := calls.Load()
	time.Sleep(30 * time.Millisecond)
	if got := calls.Load(); got != after {
		t.Fatalf("Session calls after Close = %d, want %d", got, after)
	}
}

// TestSessionReportFailuresRetry checks that a report failing each check, and a
// panicking Session, sends no frame, shows Connecting with the text while
// WaitRegistered waits, and retries after the backoff.
func TestSessionReportFailuresRetry(t *testing.T) {
	cases := []struct {
		name     string
		first    func() SessionReport
		wantText string
	}{
		{"session id", func() SessionReport {
			return sessionTestWith(func(r *SessionReport) { r.SessionID = "" })
		}, sessionIDText},
		{"continued from", func() SessionReport {
			return sessionTestWith(func(r *SessionReport) { r.ContinuedFrom = "bad\x01" })
		}, earlierSessionIDText},
		{"process id", func() SessionReport {
			return sessionTestWith(func(r *SessionReport) { r.PID = 0 })
		}, sessionProcessText},
		{"start time", func() SessionReport {
			return sessionTestWith(func(r *SessionReport) { r.StartedAt = time.Unix(0, 0).UTC() })
		}, sessionProcessText},
		{"panic", func() SessionReport { panic("boom") }, sessionFailedPrefix + "boom"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			s := peerstest.Start(t, path, peerstest.Handlers{})
			wp := newStepWait()
			c := newFakeClient(t, path, wp.record)
			h := &testHandler{}
			var calls atomic.Int32
			r := register(t, c, AgentOptions{
				Name:     "bot",
				StableID: "room-7",
				Session: func(context.Context) SessionReport {
					if calls.Add(1) == 1 {
						return tc.first()
					}
					return sessionTestValidReport()
				},
			}, h)
			t.Cleanup(r.Close)

			st := wantLastState(t, h, func(st State) bool {
				return st.Phase == Connecting && st.Err != nil
			}, "the failed-report state")
			assertSessionLocalError(t, st.Err, tc.wantText)
			expectNoAgent(t, s)

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			if err := r.WaitRegistered(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("WaitRegistered with a failing report = %v, want DeadlineExceeded", err)
			}
			waitUntil(t, "the registration backoff", func() bool { return len(wp.snapshot()) >= 1 })
			if got := wp.snapshot()[0]; got != registrationBackoffInitial {
				t.Fatalf("backoff = %v, want %v", got, registrationBackoffInitial)
			}
			wp.permit(t)

			conn := nextAgent(t, s)
			if got := calls.Load(); got != 2 {
				t.Fatalf("Session calls = %d, want 2", got)
			}
			assertRegistrationSession(t, conn.First, sessionTestValidReport(), nil)
			if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			waitCtx, waitCancel := context.WithTimeout(context.Background(), testTimeout)
			defer waitCancel()
			if err := r.WaitRegistered(waitCtx); err != nil {
				t.Fatalf("WaitRegistered after the retry = %v", err)
			}
		})
	}
}

// TestSessionMemoryCheckFailureConnecting checks that a memory failing check 5
// leaves the agent Connecting with the text and sends no frame.
func TestSessionMemoryCheckFailureConnecting(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	wp := newStepWait()
	c := newFakeClient(t, path, wp.record)
	h := &testHandler{}
	a := newAgent(c, AgentOptions{
		Name:          "bot",
		StableID:      "room-7",
		Session:       func(context.Context) SessionReport { return sessionTestValidReport() },
		SessionMemory: sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "" }),
		OnState:       h.recordState,
	}, h)
	a.start()
	t.Cleanup(a.Close)

	st := wantLastState(t, h, func(st State) bool {
		return st.Phase == Connecting && st.Err != nil
	}, "the remembered-session-id state")
	assertSessionLocalError(t, st.Err, rememberedSessionIDText)
	expectNoAgent(t, s)
	waitUntil(t, "the registration backoff", func() bool { return len(wp.snapshot()) >= 1 })
	if got := wp.snapshot()[0]; got != registrationBackoffInitial {
		t.Fatalf("backoff = %v, want %v", got, registrationBackoffInitial)
	}
}

// TestSessionProcessFixedAfterFirstFrame checks that the process of the first
// Registration frame stays fixed across registrations, compared in Unix
// milliseconds.
func TestSessionProcessFixedAfterFirstFrame(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	wp := newStepWait()
	c := newFakeClient(t, path, wp.record)
	h := &testHandler{}
	base := sessionTestBaseTime()
	var calls atomic.Int32
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session: func(context.Context) SessionReport {
			switch calls.Add(1) {
			case 1:
				return sessionTestValidReport()
			case 2:
				return sessionTestWith(func(r *SessionReport) { r.StartedAt = base.Add(500 * time.Microsecond) })
			case 3:
				return sessionTestWith(func(r *SessionReport) { r.StartedAt = base.Add(2 * time.Millisecond) })
			default:
				return sessionTestValidReport()
			}
		},
	}, h)
	t.Cleanup(r.Close)

	first := nextAgent(t, s)
	assertRegistrationSession(t, first.First, sessionTestValidReport(), nil)
	if err := first.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the first registered state")

	first.End()
	wantLastState(t, h, func(st State) bool { return st.Phase == Connecting && hasUnavailable(st.Err) }, "the lost-stream state")
	wp.permit(t)
	second := nextAgent(t, s)
	if got := calls.Load(); got != 2 {
		t.Fatalf("Session calls = %d, want 2", got)
	}
	assertRegistrationSession(t, second.First, sessionTestWith(func(r *SessionReport) {
		r.StartedAt = base.Add(500 * time.Microsecond)
	}), nil)
	if err := second.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete on the second stream: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the second registered state")

	second.End()
	wantLastState(t, h, func(st State) bool { return st.Phase == Connecting && hasUnavailable(st.Err) }, "the second lost-stream state")
	wp.permit(t)
	st := wantLastState(t, h, func(st State) bool {
		return st.Phase == Connecting && st.Err != nil && !hasUnavailable(st.Err)
	}, "the same-process error state")
	assertSessionLocalError(t, st.Err, sessionSameProcessText)
	expectNoAgent(t, s)
	if got := calls.Load(); got != 3 {
		t.Fatalf("Session calls = %d, want 3", got)
	}

	wp.permit(t)
	third := nextAgent(t, s)
	if got := calls.Load(); got != 4 {
		t.Fatalf("Session calls = %d, want 4", got)
	}
	assertRegistrationSession(t, third.First, sessionTestValidReport(), nil)
	if err := third.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete on the third stream: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the third registered state")
}

// TestSessionCloseWhileBlocking checks that Close cancels a blocking Session
// call's context, waits for it to return, discards a late report or panic, and
// sends no frame.
func TestSessionCloseWhileBlocking(t *testing.T) {
	cases := []struct {
		name string
		late func()
	}{
		{"report", func() {}},
		{"panic", func() { panic("late") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			s := peerstest.Start(t, path, peerstest.Handlers{})
			c := newFakeClient(t, path, fastWait)
			started := make(chan struct{})
			ctxEnded := make(chan error, 1)
			release := make(chan struct{})
			h := &testHandler{}
			r := register(t, c, AgentOptions{
				Name:     "bot",
				StableID: "room-7",
				Session: func(ctx context.Context) SessionReport {
					close(started)
					<-ctx.Done()
					ctxEnded <- ctx.Err()
					<-release
					tc.late()
					return sessionTestValidReport()
				},
			}, h)
			select {
			case <-started:
			case <-time.After(testTimeout):
				t.Fatal("Session did not start")
			}

			closed := make(chan struct{})
			go func() {
				r.Close()
				close(closed)
			}()
			select {
			case err := <-ctxEnded:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Session ctx error = %v, want context.Canceled", err)
				}
			case <-time.After(testTimeout):
				t.Fatal("Close did not end the Session context")
			}
			select {
			case <-closed:
				t.Fatal("Close returned before Session returned")
			case <-time.After(50 * time.Millisecond):
			}
			close(release)
			select {
			case <-closed:
			case <-time.After(testTimeout):
				t.Fatal("Close did not return after Session returned")
			}

			expectNoAgent(t, s)
			for _, call := range s.Calls() {
				if call.Method == "RegisterAgent" {
					t.Fatal("a RegisterAgent stream opened after Close began")
				}
			}
			if st := r.State(); st.Phase != Closed || st.Err != nil {
				t.Fatalf("State = %+v, want Closed with no error", st)
			}
		})
	}
}

// TestSessionInvalidArgumentRefusalRetries checks that an invalid_argument
// refusal of a session-bound agent shows Refused with the Broker's error,
// returns it from WaitRegistered, and retries after the backoff through
// Connecting without a rename.
func TestSessionInvalidArgumentRefusalRetries(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	wp := newStepWait()
	c := newFakeClient(t, path, wp.record)
	h := &testHandler{}
	var calls atomic.Int32
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session: func(context.Context) SessionReport {
			calls.Add(1)
			return sessionTestValidReport()
		},
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "bad report",
	})
	st := wantLastState(t, h, func(st State) bool { return st.Phase == Refused }, "the refused state")
	e := peerErrorOf(t, st)
	if e.Code != CodeInvalidArgument || e.Message != "bad report" {
		t.Fatalf("refused error = %+v, want invalid_argument bad report", e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := r.WaitRegistered(ctx); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("WaitRegistered = %v, want ErrInvalidArgument", err)
	}

	waitUntil(t, "the refusal backoff", func() bool { return len(wp.snapshot()) >= 1 })
	if got := wp.snapshot()[0]; got != registrationBackoffInitial {
		t.Fatalf("backoff = %v, want %v", got, registrationBackoffInitial)
	}
	expectNoAgent(t, s)

	h.mu.Lock()
	refusedIndex := len(h.states) - 1
	h.mu.Unlock()
	wp.permit(t)
	second := nextAgent(t, s)
	if got := calls.Load(); got != 2 {
		t.Fatalf("Session calls = %d, want 2", got)
	}
	assertRegistrationSession(t, second.First, sessionTestValidReport(), nil)
	waitUntil(t, "the connecting state after the refusal", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		for i := refusedIndex + 1; i < len(h.states); i++ {
			if h.states[i].Phase == Connecting && h.states[i].Err == nil {
				return true
			}
		}
		return false
	})
	if err := second.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	h.mu.Lock()
	defer h.mu.Unlock()
	connecting, registered := -1, -1
	for i := refusedIndex + 1; i < len(h.states); i++ {
		if h.states[i].Phase == Connecting && h.states[i].Err == nil && connecting == -1 {
			connecting = i
		}
		if h.states[i].Phase == Registered && registered == -1 {
			registered = i
		}
	}
	if connecting == -1 || registered == -1 || connecting > registered {
		t.Fatalf("states after the refusal = %+v, want Connecting then Registered", h.states[refusedIndex+1:])
	}
}

// TestSessionPermissionDeniedWaitsForRename checks that a permission_denied
// refusal of a session-bound agent stays Refused until a rename.
func TestSessionPermissionDeniedWaitsForRename(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	var calls atomic.Int32
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session: func(context.Context) SessionReport {
			calls.Add(1)
			return sessionTestValidReport()
		},
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	conn.Refuse(codes.PermissionDenied, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, Message: "denied",
	})
	st := wantLastState(t, h, func(st State) bool { return st.Phase == Refused }, "the refused state")
	if e := peerErrorOf(t, st); e.Code != CodePermissionDenied || e.Message != "denied" {
		t.Fatalf("refused error = %+v, want permission_denied denied", e)
	}
	expectNoAgent(t, s)
	if err := r.Rename("bot"); err != nil {
		t.Fatalf("Rename with the same name: %v", err)
	}
	expectNoAgent(t, s)
	if err := r.Rename("bot2"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	second := nextAgent(t, s)
	if got := second.First.GetRegistration().GetName(); got != "bot2" {
		t.Fatalf("registration name = %q, want bot2", got)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("Session calls = %d, want 2", got)
	}
	assertRegistrationSession(t, second.First, sessionTestValidReport(), nil)
}

// TestSessionNoRestoringRound checks that a session-bound agent makes no
// JoinTopic call after completion while OnRegistered runs.
func TestSessionNoRestoringRound(t *testing.T) {
	path := peerstest.SocketPath(t)
	var joins atomic.Int32
	s := peerstest.Start(t, path, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			joins.Add(1)
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	completions := make(chan int32, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	var registered atomic.Int32
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
		OnRegistered: func(_ context.Context, _ *Agent, first, _ bool) {
			n := registered.Add(1)
			completions <- n
			if !first {
				<-release
			}
		},
	}, h)
	t.Cleanup(r.Close)

	first := nextAgent(t, s)
	if err := first.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case n := <-completions:
		if n != 1 {
			t.Fatalf("OnRegistered call = %d, want 1", n)
		}
	case <-time.After(testTimeout):
		t.Fatal("the first OnRegistered did not run")
	}
	if _, err := r.Join(context.Background(), Topic{Name: "t1"}); err != nil {
		t.Fatalf("Join: %v", err)
	}
	if got := joins.Load(); got != 1 {
		t.Fatalf("JoinTopic calls = %d, want 1", got)
	}

	first.End()
	wantLastState(t, h, func(st State) bool { return st.Phase == Connecting && hasUnavailable(st.Err) }, "the lost-stream state")
	second := nextAgent(t, s)
	if err := second.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete on the second stream: %v", err)
	}
	select {
	case n := <-completions:
		if n != 2 {
			t.Fatalf("OnRegistered call = %d, want 2", n)
		}
	case <-time.After(testTimeout):
		t.Fatal("the second OnRegistered did not run")
	}
	time.Sleep(50 * time.Millisecond)
	if got := joins.Load(); got != 1 {
		t.Fatalf("JoinTopic calls while OnRegistered runs = %d, want 1 (no restoring round)", got)
	}
	releaseFn()
}

// TestSessionBeforeStreamOpen checks that a blocking Session callback opens no
// RegisterAgent stream until it returns.
func TestSessionBeforeStreamOpen(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	c := newFakeClient(t, path, fastWait)
	h := &testHandler{}
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session: func(ctx context.Context) SessionReport {
			close(started)
			select {
			case <-release:
				return sessionTestValidReport()
			case <-ctx.Done():
				return SessionReport{}
			}
		},
	}, h)
	t.Cleanup(r.Close)

	select {
	case <-started:
	case <-time.After(testTimeout):
		t.Fatal("Session did not start")
	}
	deadline := time.Now().Add(50 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := s.AgentStreams(); got != 0 {
			t.Fatalf("open RegisterAgent streams while Session was blocked = %d, want 0", got)
		}
		time.Sleep(time.Millisecond)
	}
	if got := s.AgentStreams(); got != 0 {
		t.Fatalf("open RegisterAgent streams while Session was blocked = %d, want 0", got)
	}
	releaseFn()
	waitUntil(t, "the registration stream after Session returned", func() bool { return s.AgentStreams() > 0 })
}

// TestSessionReportRefusedAfterCompletion checks that an invalid_argument
// refusal after a session-bound completion and a ReportSession call shows
// Refused with the Broker's error and retries after the initial backoff without
// a rename.
func TestSessionReportRefusedAfterCompletion(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	wp := newStepWait()
	c := newFakeClient(t, path, wp.record)
	h := &testHandler{}
	var calls atomic.Int32
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session: func(context.Context) SessionReport {
			calls.Add(1)
			return sessionTestValidReport()
		},
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
	if err := r.ReportSession(sessionTestWith(func(r *SessionReport) { r.SessionID = "S2" })); err != nil {
		t.Fatalf("ReportSession: %v", err)
	}
	waitUntil(t, "the session_report before the refusal", func() bool { return len(conn.SessionReports()) >= 2 })
	if got := conn.SessionReports()[1].GetSessionId(); got != "S2" {
		t.Fatalf("session_report session id = %q, want S2", got)
	}

	conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "bad session report",
	})
	st := wantLastState(t, h, func(st State) bool { return st.Phase == Refused }, "the refused state")
	e := peerErrorOf(t, st)
	if e.Code != CodeInvalidArgument || e.Message != "bad session report" {
		t.Fatalf("refused error = %+v, want invalid_argument bad session report", e)
	}
	waitUntil(t, "the refusal backoff", func() bool { return len(wp.snapshot()) >= 1 })
	if got := wp.snapshot()[0]; got != registrationBackoffInitial {
		t.Fatalf("backoff = %v, want %v", got, registrationBackoffInitial)
	}
	expectNoAgent(t, s)
	wp.permit(t)
	second := nextAgent(t, s)
	if got := second.First.GetRegistration().GetName(); got != "bot" {
		t.Fatalf("registration name = %q, want bot (no rename)", got)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("Session calls = %d, want 2", got)
	}
	assertRegistrationSession(t, second.First, sessionTestValidReport(), nil)
}

// TestSessionInvalidArgumentRefusalAfterCompletionResetsScanInterval checks
// that an invalid_argument refusal after CompleteWithScanInterval clears the
// scan interval in Refused and retries after the initial backoff.
func TestSessionInvalidArgumentRefusalAfterCompletionResetsScanInterval(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	wp := newStepWait()
	c := newFakeClient(t, path, wp.record)
	h := &testHandler{}
	var calls atomic.Int32
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session: func(context.Context) SessionReport {
			calls.Add(1)
			return sessionTestValidReport()
		},
	}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := conn.CompleteWithScanInterval("agent-1", "bot@hostB", false, 30*time.Second); err != nil {
		t.Fatalf("CompleteWithScanInterval: %v", err)
	}
	st := wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
	if st.SessionScanInterval != 30*time.Second {
		t.Fatalf("registered SessionScanInterval = %v, want 30s", st.SessionScanInterval)
	}
	conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
		Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "bad after completion",
	})
	st = wantLastState(t, h, func(st State) bool { return st.Phase == Refused }, "the refused state")
	if st.SessionScanInterval != 0 {
		t.Fatalf("Refused SessionScanInterval = %v, want 0", st.SessionScanInterval)
	}
	e := peerErrorOf(t, st)
	if e.Code != CodeInvalidArgument || e.Message != "bad after completion" {
		t.Fatalf("refused error = %+v, want invalid_argument bad after completion", e)
	}
	waitUntil(t, "the refusal backoff", func() bool { return len(wp.snapshot()) >= 1 })
	if got := wp.snapshot()[0]; got != registrationBackoffInitial {
		t.Fatalf("backoff = %v, want %v", got, registrationBackoffInitial)
	}
	expectNoAgent(t, s)
	wp.permit(t)
	second := nextAgent(t, s)
	if got := calls.Load(); got != 2 {
		t.Fatalf("Session calls = %d, want 2", got)
	}
	assertRegistrationSession(t, second.First, sessionTestValidReport(), nil)
}

// TestSessionInvalidArgumentRefusalBackoffDoublingAndReset checks that two
// refusals without a completion double the backoff, and a completion resets it.
func TestSessionInvalidArgumentRefusalBackoffDoublingAndReset(t *testing.T) {
	path := peerstest.SocketPath(t)
	s := peerstest.Start(t, path, peerstest.Handlers{})
	wp := newStepWait()
	c := newFakeClient(t, path, wp.record)
	h := &testHandler{}
	var calls atomic.Int32
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session: func(context.Context) SessionReport {
			calls.Add(1)
			return sessionTestValidReport()
		},
	}, h)
	t.Cleanup(r.Close)

	refused := func(message string) func(State) bool {
		return func(st State) bool {
			var e *Error
			return st.Phase == Refused && errors.As(st.Err, &e) && e.Message == message
		}
	}
	refuse := func(conn *peerstest.AgentConn, message string) {
		t.Helper()
		conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: message,
		})
	}

	first := nextAgent(t, s)
	refuse(first, "first refusal")
	wantLastState(t, h, refused("first refusal"), "the first refused state")
	waitUntil(t, "the first refusal backoff", func() bool { return len(wp.snapshot()) >= 1 })
	if got := wp.snapshot()[0]; got != registrationBackoffInitial {
		t.Fatalf("first backoff = %v, want %v", got, registrationBackoffInitial)
	}
	wp.permit(t)

	second := nextAgent(t, s)
	refuse(second, "second refusal")
	wantLastState(t, h, refused("second refusal"), "the second refused state")
	waitUntil(t, "the second refusal backoff", func() bool { return len(wp.snapshot()) >= 2 })
	got := wp.snapshot()
	if len(got) < 2 || got[0] != registrationBackoffInitial || got[1] != 2*registrationBackoffInitial {
		t.Fatalf("first two backoffs = %v, want [%v %v]", got, registrationBackoffInitial, 2*registrationBackoffInitial)
	}
	wp.permit(t)

	third := nextAgent(t, s)
	if err := third.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete on the third stream: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
	refuse(third, "third refusal")
	wantLastState(t, h, refused("third refusal"), "the third refused state")
	waitUntil(t, "the third refusal backoff", func() bool { return len(wp.snapshot()) >= 3 })
	got = wp.snapshot()
	if len(got) < 3 || got[2] != registrationBackoffInitial {
		t.Fatalf("backoff after completion = %v, want third entry %v", got, registrationBackoffInitial)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("Session calls = %d, want 3", got)
	}
}

// TestSessionScanIntervalState checks that State.SessionScanInterval is set
// inside OnRegistered and in Registered states only.
func TestSessionScanIntervalState(t *testing.T) {
	type intervalCase struct {
		name     string
		complete func(*peerstest.AgentConn) error
	}
	cases := []intervalCase{
		{"absent", func(conn *peerstest.AgentConn) error {
			return conn.Complete("agent-1", "bot@hostB", false)
		}},
		{"zero", func(conn *peerstest.AgentConn) error {
			return conn.Send(&localpb.AgentDown{Event: &localpb.AgentDown_RegistrationComplete{
				RegistrationComplete: &localpb.RegistrationComplete{
					AgentId:             "agent-1",
					AgentAddress:        "bot@hostB",
					SessionScanInterval: durationpb.New(0),
				},
			}})
		}},
		{"negative", func(conn *peerstest.AgentConn) error {
			return conn.CompleteWithScanInterval("agent-1", "bot@hostB", false, -5*time.Second)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			s := peerstest.Start(t, path, peerstest.Handlers{})
			c := newFakeClient(t, path, fastWait)
			h := &testHandler{}
			intervals := make(chan time.Duration, 1)
			r := register(t, c, AgentOptions{
				Name:     "bot",
				StableID: "room-7",
				Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
				OnRegistered: func(_ context.Context, a *Agent, _, _ bool) {
					intervals <- a.State().SessionScanInterval
				},
			}, h)
			t.Cleanup(r.Close)

			conn := nextAgent(t, s)
			if err := tc.complete(conn); err != nil {
				t.Fatalf("completion: %v", err)
			}
			select {
			case got := <-intervals:
				if got != 0 {
					t.Fatalf("SessionScanInterval in OnRegistered = %v, want 0", got)
				}
			case <-time.After(testTimeout):
				t.Fatal("OnRegistered did not run")
			}
			st := wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
			if st.Err != nil || st.SessionScanInterval != 0 {
				t.Fatalf("registered state = %+v, want no error and zero interval", st)
			}
			for _, call := range s.Calls() {
				if call.Method == "JoinTopic" {
					t.Fatalf("JoinTopic called after completion: %+v", call.Request)
				}
			}
		})
	}

	t.Run("plain agent", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		c := newFakeClient(t, path, fastWait)
		h := &testHandler{}
		intervals := make(chan time.Duration, 1)
		r := register(t, c, AgentOptions{
			Name:     "bot",
			StableID: "room-7",
			OnRegistered: func(_ context.Context, a *Agent, _, _ bool) {
				intervals <- a.State().SessionScanInterval
			},
		}, h)
		t.Cleanup(r.Close)

		conn := nextAgent(t, s)
		if err := conn.CompleteWithScanInterval("agent-1", "bot@hostB", false, 30*time.Second); err != nil {
			t.Fatalf("CompleteWithScanInterval: %v", err)
		}
		select {
		case got := <-intervals:
			if got != 30*time.Second {
				t.Fatalf("SessionScanInterval in OnRegistered = %v, want 30s", got)
			}
		case <-time.After(testTimeout):
			t.Fatal("OnRegistered did not run")
		}
		st := wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
		if st.SessionScanInterval != 30*time.Second {
			t.Fatalf("SessionScanInterval = %v, want 30s", st.SessionScanInterval)
		}
	})

	t.Run("positive lifecycle", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		s := peerstest.Start(t, path, peerstest.Handlers{})
		wp := newStepWait()
		c := newFakeClient(t, path, wp.record)
		h := &testHandler{}
		intervals := make(chan time.Duration, 1)
		r := register(t, c, AgentOptions{
			Name:     "bot",
			StableID: "room-7",
			Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
			OnRegistered: func(_ context.Context, a *Agent, _, _ bool) {
				intervals <- a.State().SessionScanInterval
			},
		}, h)
		t.Cleanup(r.Close)

		conn := nextAgent(t, s)
		if err := conn.CompleteWithScanInterval("agent-1", "bot@hostB", false, 30*time.Second); err != nil {
			t.Fatalf("CompleteWithScanInterval: %v", err)
		}
		select {
		case got := <-intervals:
			if got != 30*time.Second {
				t.Fatalf("SessionScanInterval in OnRegistered = %v, want 30s", got)
			}
		case <-time.After(testTimeout):
			t.Fatal("OnRegistered did not run")
		}
		st := wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")
		if st.SessionScanInterval != 30*time.Second {
			t.Fatalf("SessionScanInterval = %v, want 30s", st.SessionScanInterval)
		}

		if err := conn.Changed(&localpb.AgentChangedEvent{AgentAddress: "bot2@hostB"}); err != nil {
			t.Fatalf("Changed: %v", err)
		}
		st = wantLastState(t, h, func(st State) bool {
			return st.Phase == Registered && st.Address == "bot2@hostB"
		}, "the changed address")
		if st.SessionScanInterval != 30*time.Second {
			t.Fatalf("SessionScanInterval after agent_changed = %v, want 30s", st.SessionScanInterval)
		}

		conn.End()
		st = wantLastState(t, h, func(st State) bool {
			return st.Phase == Connecting && hasUnavailable(st.Err)
		}, "the lost-stream state")
		if st.SessionScanInterval != 0 {
			t.Fatalf("SessionScanInterval after a lost stream = %v, want 0", st.SessionScanInterval)
		}

		wp.permit(t)
		second := nextAgent(t, s)
		second.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
			Code: localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, Message: "refused",
		})
		st = wantLastState(t, h, func(st State) bool { return st.Phase == Refused }, "the refused state")
		if st.SessionScanInterval != 0 {
			t.Fatalf("SessionScanInterval in Refused = %v, want 0", st.SessionScanInterval)
		}
		if e := peerErrorOf(t, st); e.Code != CodeInvalidArgument || e.Message != "refused" {
			t.Fatalf("refused error = %+v, want invalid_argument refused", e)
		}
	})
}
