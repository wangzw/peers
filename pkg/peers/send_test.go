package peers

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// registeredAgent starts an agent on a fake Broker and completes its
// registration, returning the agent and its handler.
func registeredAgent(t *testing.T, s *peerstest.Server) (*Agent, *testHandler) {
	t.Helper()
	c := newFakeClient(t, s.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)
	if err := nextAgent(t, s).Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")
	return r, h
}

func sendRequests(s *peerstest.Server) []*localpb.SendRequest {
	var out []*localpb.SendRequest
	for _, call := range s.Calls() {
		if call.Method == "Send" {
			out = append(out, call.Request.(*localpb.SendRequest))
		}
	}
	return out
}

// TestSendRecordsRequest checks the request Send makes and that the call adds
// no deadline of its own.
func TestSendRecordsRequest(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var mu sync.Mutex
	serverDeadline := false
	s := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(ctx context.Context, _ *localpb.SendRequest) (*localpb.SendResponse, error) {
			_, has := ctx.Deadline()
			mu.Lock()
			serverDeadline = has
			mu.Unlock()
			return &localpb.SendResponse{}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	if err := r.Send(context.Background(), "worker@hostB", "hello"); err != nil {
		t.Fatalf("Send: %v", err)
	}
	reqs := sendRequests(s)
	if len(reqs) != 1 {
		t.Fatalf("Send calls = %d, want 1", len(reqs))
	}
	if got := reqs[0]; got.GetAgentId() != "agent-1" || got.GetToAddress() != "worker@hostB" || got.GetMessage() != "hello" {
		t.Fatalf("Send request = %+v, want agent-1 worker@hostB hello", got)
	}
	mu.Lock()
	hasDeadline := serverDeadline
	mu.Unlock()
	if hasDeadline {
		t.Fatal("the server-side context has a deadline although the caller's has none")
	}
}

// TestSendTellsBrokerResultsApart checks that each Broker result is told apart
// by errors.Is and mapped to its code.
func TestSendTellsBrokerResultsApart(t *testing.T) {
	cases := []struct {
		code     localpb.ErrorCode
		sentinel error
	}{
		{localpb.ErrorCode_ERROR_CODE_NOT_FOUND, ErrNotFound},
		{localpb.ErrorCode_ERROR_CODE_AMBIGUOUS, ErrAmbiguous},
		{localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE, ErrNotVisible},
		{localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, ErrPeerUnreachable},
		{localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, ErrInboxUnwritable},
		{localpb.ErrorCode_ERROR_CODE_TOO_LARGE, ErrTooLarge},
		{localpb.ErrorCode_ERROR_CODE_BROKER_OFFLINE, ErrBrokerOffline},
		{localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, ErrQuotaExceeded},
		{localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, ErrDeliveryUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.code.String(), func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			s := peerstest.Start(t, sock, peerstest.Handlers{
				Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
					return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
						Code:    tc.code,
						Message: "refused",
					})
				},
			})
			r, _ := registeredAgent(t, s)

			err := r.Send(context.Background(), "worker@hostB", "hello")
			if !errors.Is(err, tc.sentinel) {
				t.Fatalf("errors.Is(%v, %v) = false", err, tc.sentinel)
			}
			var e *Error
			if !errors.As(err, &e) || e.Code != Code(tc.code) || e.Message != "refused" {
				t.Fatalf("Send error = %v, want *Error of %v", err, tc.code)
			}
			for _, other := range sentinelOfCode() {
				if other.sentinel == tc.sentinel {
					continue
				}
				if errors.Is(err, other.sentinel) {
					t.Fatalf("%v matches %v as well", err, other.sentinel)
				}
			}
		})
	}
}

// TestSendWithoutAnswerIsDeliveryUnknown checks the three ways a send can end
// without the Broker's answer.
func TestSendWithoutAnswerIsDeliveryUnknown(t *testing.T) {
	t.Run("the caller's context ends", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		entered := make(chan struct{})
		release := make(chan struct{})
		s := peerstest.Start(t, sock, peerstest.Handlers{
			Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
				// Hold the request until the test has canceled the call, so the
				// call can end only because the caller's context ends. Registered
				// after Start, the cleanup runs before the server stops.
				close(entered)
				<-release
				return &localpb.SendResponse{}, nil
			},
		})
		t.Cleanup(func() { close(release) })
		r, _ := registeredAgent(t, s)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errc := make(chan error, 1)
		go func() { errc <- r.Send(ctx, "worker@hostB", "hello") }()
		<-entered
		cancel()
		err := <-errc
		if !errors.Is(err, ErrDeliveryUnknown) {
			t.Fatalf("Send error = %v, want ErrDeliveryUnknown", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Send error = %v, want it to match context.Canceled", err)
		}
	})

	t.Run("the connection is lost", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		started := make(chan struct{})
		release := make(chan struct{})
		s := peerstest.Start(t, sock, peerstest.Handlers{
			Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
				close(started)
				<-release
				return &localpb.SendResponse{}, nil
			},
		})
		r, _ := registeredAgent(t, s)

		errc := make(chan error, 1)
		go func() { errc <- r.Send(context.Background(), "worker@hostB", "hello") }()
		<-started
		s.Stop()
		close(release)

		if err := <-errc; !errors.Is(err, ErrDeliveryUnknown) {
			t.Fatalf("Send error = %v, want ErrDeliveryUnknown", err)
		}
	})

	t.Run("the Broker answers Unknown without a detail", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		s := peerstest.Start(t, sock, peerstest.Handlers{
			Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
				return nil, status.Error(codes.Unknown, "the Broker lost the request")
			},
		})
		r, _ := registeredAgent(t, s)

		if err := r.Send(context.Background(), "worker@hostB", "hello"); !errors.Is(err, ErrDeliveryUnknown) {
			t.Fatalf("Send error = %v, want ErrDeliveryUnknown", err)
		}
	})
}

// TestSendFailFast checks that Send refuses before the registration completes
// and after Close, without reaching the Broker.
func TestSendFailFast(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	c := newFakeClient(t, s.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, h)
	t.Cleanup(r.Close)

	conn := nextAgent(t, s)
	if err := r.Send(context.Background(), "worker@hostB", "hello"); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("Send before registration = %v, want ErrNotRegistered", err)
	}
	if len(sendRequests(s)) != 0 {
		t.Fatal("Send reached the Broker before registration completed")
	}

	if err := conn.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(s State) bool { return s.Phase == Registered }, "the registered state")

	r.Close()
	if err := r.Send(context.Background(), "worker@hostB", "hello"); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("Send after Close = %v, want ErrNotRegistered", err)
	}
	if len(sendRequests(s)) != 0 {
		t.Fatal("Send reached the Broker after Close")
	}
}

// TestSendTopicRefusesEmptyTopic checks that an empty topic name fails locally
// with invalid_argument, before any Broker call.
func TestSendTopicRefusesEmptyTopic(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	results, err := r.SendTopic(context.Background(), "", "hello")
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("SendTopic with an empty topic = %v, want ErrInvalidArgument", err)
	}
	if len(results) != 0 {
		t.Fatalf("results = %+v, want none", results)
	}
	for _, call := range s.Calls() {
		if call.Method == "ListAgents" || call.Method == "Send" {
			t.Fatalf("an empty topic reached the Broker: %s", call.Method)
		}
	}
}

// TestSendTopicFailFast checks that SendTopic refuses before the registration
// completes, without listing or sending.
func TestSendTopicFailFast(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	c := newFakeClient(t, s.Path(), fastWait)
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	t.Cleanup(r.Close)
	_ = nextAgent(t, s)

	if _, err := r.SendTopic(context.Background(), "t1", "hello"); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("SendTopic before registration = %v, want ErrNotRegistered", err)
	}
	for _, call := range s.Calls() {
		if call.Method == "ListAgents" || call.Method == "Send" {
			t.Fatalf("SendTopic reached the Broker while not registered: %s", call.Method)
		}
	}
}

// TestSendRefusesAnEndedContext checks that an ended context is returned as
// itself and nothing is sent, rather than as delivery unknown.
func TestSendRefusesAnEndedContext(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := r.Send(ctx, "worker@hostB", "hello")
	if errors.Is(err, ErrDeliveryUnknown) {
		t.Fatalf("Send with an ended context = %v, want no delivery unknown", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Send with an ended context = %v, want context.Canceled", err)
	}
	if len(sendRequests(s)) != 0 {
		t.Fatal("Send wrote a request with an already ended context")
	}
}

// TestSendTopicStopsAfterTheContextEnds checks that once the context has ended
// the later recipients are not sent to and get the context's error rather than
// delivery unknown.
func TestSendTopicStopsAfterTheContextEnds(t *testing.T) {
	sock := peerstest.SocketPath(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{Agents: []*localpb.AgentEntry{
				{Address: "a@hostB", UniqueAddress: "a[1]@aa"},
				{Address: "b@hostB", UniqueAddress: "b[2]@bb"},
			}}, nil
		},
		Send: func(_ context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
			if req.GetToAddress() == "a[1]@aa" {
				// Hold the first request until the test has canceled the call,
				// so it can end only because the caller's context ends.
				close(entered)
				<-release
			}
			return &localpb.SendResponse{}, nil
		},
	})
	t.Cleanup(func() { close(release) })
	r, _ := registeredAgent(t, s)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type outcome struct {
		results []SendResult
		err     error
	}
	sent := make(chan outcome, 1)
	go func() {
		results, err := r.SendTopic(ctx, "t1", "hello")
		sent <- outcome{results: results, err: err}
	}()
	<-entered
	cancel()
	out := <-sent
	if out.err != nil {
		t.Fatalf("SendTopic: %v", out.err)
	}
	results := out.results
	if len(results) != 2 {
		t.Fatalf("results = %+v, want two", results)
	}
	if !errors.Is(results[0].Err, ErrDeliveryUnknown) {
		t.Fatalf("the first recipient = %v, want delivery unknown", results[0].Err)
	}
	if errors.Is(results[1].Err, ErrDeliveryUnknown) {
		t.Fatalf("the second recipient = %v, want the context's error, not delivery unknown", results[1].Err)
	}
	if !errors.Is(results[1].Err, context.Canceled) {
		t.Fatalf("the second recipient = %v, want context.Canceled", results[1].Err)
	}
	if got := len(sendRequests(s)); got != 1 {
		t.Fatalf("Send calls = %d, want only the first recipient", got)
	}
}

// TestSendErrorKeepsTheContextCause checks that a send that ended after the
// caller's deadline wraps the context's own deadline error.
func TestSendErrorKeepsTheContextCause(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	<-ctx.Done()
	err := sendError(ctx, status.Error(codes.DeadlineExceeded, "stream terminated"))
	if !errors.Is(err, ErrDeliveryUnknown) {
		t.Fatalf("sendError = %v, want ErrDeliveryUnknown", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("sendError = %v, want it to match context.DeadlineExceeded", err)
	}
}

// TestSendKeepsAnUnlistedCode checks that a gRPC code outside the delivery
// unknown list, without a detail, is not reported as delivery unknown.
func TestSendKeepsAnUnlistedCode(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return nil, status.Error(codes.Internal, "the Broker broke")
		},
	})
	r, _ := registeredAgent(t, s)

	err := r.Send(context.Background(), "worker@hostB", "hello")
	if errors.Is(err, ErrDeliveryUnknown) {
		t.Fatalf("Send error = %v, want no delivery unknown for an unlisted code", err)
	}
	if !strings.Contains(err.Error(), "the Broker broke") {
		t.Fatalf("Send error = %v, want the Broker's text", err)
	}
}

// TestSendTopicRefusesAnEndedContext checks that SendTopic returns the
// context's error and reaches no Broker when the context has already ended.
func TestSendTopicRefusesAnEndedContext(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.SendTopic(ctx, "t1", "hello"); !errors.Is(err, context.Canceled) {
		t.Fatalf("SendTopic with an ended context = %v, want context.Canceled", err)
	}
	for _, call := range s.Calls() {
		if call.Method == "ListAgents" || call.Method == "Send" {
			t.Fatalf("SendTopic reached the Broker with an ended context: %s", call.Method)
		}
	}
}

// TestSendTopicFansOut checks that SendTopic sends to each listed member's
// unique address in order and returns one result per recipient.
func TestSendTopicFansOut(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{Agents: []*localpb.AgentEntry{
				{Address: "a@hostB", UniqueAddress: "a[1]@ff"},
				{Address: "b@hostB", UniqueAddress: "b[2]@ee"},
			}}, nil
		},
		Send: func(_ context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
			if req.GetToAddress() == "b[2]@ee" {
				return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE,
					Message: "not visible",
				})
			}
			return &localpb.SendResponse{}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	results, err := r.SendTopic(context.Background(), "t1", "hello")
	if err != nil {
		t.Fatalf("SendTopic: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %+v, want two", results)
	}
	if results[0].To != "a[1]@ff" || results[0].Err != nil {
		t.Fatalf("first result = %+v, want success to a[1]@ff", results[0])
	}
	if results[1].To != "b[2]@ee" || !errors.Is(results[1].Err, ErrNotVisible) {
		t.Fatalf("second result = %+v, want not_visible to b[2]@ee", results[1])
	}

	var listReq *localpb.ListAgentsRequest
	for _, call := range s.Calls() {
		if call.Method == "ListAgents" {
			listReq = call.Request.(*localpb.ListAgentsRequest)
		}
	}
	if listReq == nil || listReq.GetTopic() != "t1" || listReq.GetAgentId() != "agent-1" {
		t.Fatalf("ListAgents request = %+v, want topic t1 from agent-1", listReq)
	}
	sends := sendRequests(s)
	if len(sends) != 2 || sends[0].GetToAddress() != "a[1]@ff" || sends[1].GetToAddress() != "b[2]@ee" {
		t.Fatalf("Send calls = %+v, want a[1]@ff then b[2]@ee", sends)
	}
}

// TestSendTopicListingError checks that a failed listing returns its error and
// sends nothing.
func TestSendTopicListingError(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE,
				Message: "not visible",
			})
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	results, err := r.SendTopic(context.Background(), "t1", "hello")
	if !errors.Is(err, ErrNotVisible) {
		t.Fatalf("SendTopic error = %v, want ErrNotVisible", err)
	}
	if len(results) != 0 {
		t.Fatalf("results = %+v, want none", results)
	}
	if len(sendRequests(s)) != 0 {
		t.Fatal("SendTopic sent after a failed listing")
	}
}

// TestSendTopicEmptyListing checks that an empty listing gives an empty result
// and no error.
func TestSendTopicEmptyListing(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	results, err := r.SendTopic(context.Background(), "t1", "hello")
	if err != nil {
		t.Fatalf("SendTopic: %v", err)
	}
	if len(results) != 0 {
		t.Fatalf("results = %+v, want none", results)
	}
	if len(sendRequests(s)) != 0 {
		t.Fatal("SendTopic sent to an empty listing")
	}
}
