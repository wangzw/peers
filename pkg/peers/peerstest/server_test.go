package peerstest

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const eventTimeout = 30 * time.Second

func dial(t *testing.T, path string) *grpc.ClientConn {
	t.Helper()
	cc, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing %s: %v", path, err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func waitContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), eventTimeout)
}

func waitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestHelloAnswersProtocolVersion checks that Hello answers with the protocol
// version whatever the request asks for.
func TestHelloAnswersProtocolVersion(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	Start(t, path, Handlers{})
	client := localpb.NewLocalClient(dial(t, path))

	ctx, cancel := waitContext(t)
	defer cancel()
	resp, err := client.Hello(ctx, &localpb.HelloRequest{ProtocolVersion: 99})
	if err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if resp.GetProtocolVersion() != localpb.ProtocolVersion {
		t.Fatalf("Hello protocol version = %d, want %d", resp.GetProtocolVersion(), localpb.ProtocolVersion)
	}
}

// TestStopRemovesSocketAndRestartWorks checks that Stop removes the socket and
// ends the stream, and that a new server can listen on the same path.
func TestStopRemovesSocketAndRestartWorks(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	cc := dial(t, path)

	stream := agentStream(t, cc)
	sendRegistration(t, stream, &localpb.Registration{Name: "a", StableId: "a"})
	waitCtx, waitCancel := waitContext(t)
	defer waitCancel()
	if _, err := s.NextAgent(waitCtx); err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	s.Stop()
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("socket file after Stop: stat error = %v, want a not-exist error", err)
	}
	_ = recvAgentError(t, stream)

	Start(t, path, Handlers{})
	reconnected := localpb.NewLocalClient(dial(t, path))
	helloCtx, helloCancel := waitContext(t)
	defer helloCancel()
	if _, err := reconnected.Hello(helloCtx, &localpb.HelloRequest{}); err != nil {
		t.Fatalf("Hello after restarting on the same path: %v", err)
	}
}

// TestErrorStatus checks that ErrorStatus carries the code, message and exactly
// one ErrorDetail.
func TestErrorStatus(t *testing.T) {
	t.Parallel()
	detail := &localpb.ErrorDetail{
		Code:                         localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE,
		Message:                      "not visible",
		OriginatingBrokerFingerprint: []byte{0xde, 0xad, 0xbe, 0xef},
	}
	err := ErrorStatus(codes.PermissionDenied, detail)

	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("status.FromError(%v) did not recognize a status error", err)
	}
	if st.Code() != codes.PermissionDenied {
		t.Fatalf("code = %v, want %v", st.Code(), codes.PermissionDenied)
	}
	if st.Message() != "not visible" {
		t.Fatalf("message = %q, want %q", st.Message(), "not visible")
	}
	details := st.Details()
	if len(details) != 1 {
		t.Fatalf("details = %v, want exactly one ErrorDetail", details)
	}
	got, ok := details[0].(*localpb.ErrorDetail)
	if !ok {
		t.Fatalf("detail type = %T, want *localpb.ErrorDetail", details[0])
	}
	if !proto.Equal(got, detail) {
		t.Fatalf("detail = %v, want %v", got, detail)
	}
}

// TestRestart checks that Restart ends open streams and serves again without
// clearing the recorded calls.
func TestRestart(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
	})
	cc := dial(t, path)
	client := localpb.NewLocalClient(cc)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if _, err := client.ListAgents(ctx, &localpb.ListAgentsRequest{Topic: "pre"}); err != nil {
		t.Fatalf("ListAgents: %v", err)
	}

	stream := agentStream(t, cc)
	sendRegistration(t, stream, &localpb.Registration{Name: "a", StableId: "a"})
	waitCtx, waitCancel := waitContext(t)
	defer waitCancel()
	if _, err := s.NextAgent(waitCtx); err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	s.Restart()
	_ = recvAgentError(t, stream)

	helloCtx, helloCancel := waitContext(t)
	defer helloCancel()
	fresh := localpb.NewLocalClient(dial(t, path))
	if _, err := fresh.Hello(helloCtx, &localpb.HelloRequest{}); err != nil {
		t.Fatalf("Hello after Restart: %v", err)
	}

	var found bool
	for _, call := range s.Calls() {
		if call.Method != "ListAgents" {
			continue
		}
		req, ok := call.Request.(*localpb.ListAgentsRequest)
		if ok && req.GetTopic() == "pre" {
			found = true
		}
	}
	if !found {
		t.Fatalf("Calls after Restart = %v, want the pre-restart ListAgents request", s.Calls())
	}
}

// TestCallsRecordUnaryRequestsInOrder checks that Calls returns unary requests
// in arrival order.
func TestCallsRecordUnaryRequestsInOrder(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	client := localpb.NewLocalClient(dial(t, path))

	ctx, cancel := waitContext(t)
	defer cancel()
	listReq := &localpb.ListAgentsRequest{Topic: "t"}
	if _, err := client.ListAgents(ctx, listReq); err != nil {
		t.Fatalf("ListAgents: %v", err)
	}
	sendReq := &localpb.SendRequest{ToAddress: "x@hostB", Message: "hi"}
	if _, err := client.Send(ctx, sendReq); err != nil {
		t.Fatalf("Send: %v", err)
	}

	calls := s.Calls()
	if len(calls) != 2 {
		t.Fatalf("Calls = %v, want two entries", calls)
	}
	if calls[0].Method != "ListAgents" || !proto.Equal(calls[0].Request, listReq) {
		t.Fatalf("Calls[0] = %v, want the ListAgents request", calls[0])
	}
	if calls[1].Method != "Send" || !proto.Equal(calls[1].Request, sendReq) {
		t.Fatalf("Calls[1] = %v, want the Send request", calls[1])
	}
}

// TestListenServesWithoutTesting checks that a server built by Listen answers
// calls and stops without a testing.TB.
func TestListenServesWithoutTesting(t *testing.T) {
	path := SocketPath(t)
	s, err := Listen(path, Handlers{
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{JoinedTopics: []string{"t1"}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(s.Stop)

	client := localpb.NewLocalClient(dial(t, path))
	ctx, cancel := waitContext(t)
	defer cancel()
	resp, err := client.ListTopics(ctx, &localpb.ListTopicsRequest{})
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if len(resp.GetJoinedTopics()) != 1 || resp.GetJoinedTopics()[0] != "t1" {
		t.Fatalf("joined topics = %v, want [t1]", resp.GetJoinedTopics())
	}
}
