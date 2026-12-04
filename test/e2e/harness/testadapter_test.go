package harness

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

// startTestAdapterNode starts a local host with a fake Broker on its Broker
// socket and returns the node and the fake.
func startTestAdapterNode(t *testing.T, handlers fakelocal.Handlers) (*Node, *localNode, *fakelocal.Server) {
	t.Helper()
	host := NewLocalHost(t, LocalOptions{Name: "adapter"})
	l := host.impl.(*localNode)
	if err := os.MkdirAll(filepath.Dir(l.brokerSocket()), 0o700); err != nil {
		t.Fatalf("creating the Broker socket directory: %v", err)
	}
	server := fakelocal.Start(t, l.brokerSocket(), handlers)
	return host, l, server
}

func nextTestAdapterStream(t *testing.T, server *fakelocal.Server) *fakelocal.AgentConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), EventTimeout)
	defer cancel()
	conn, err := server.NextAgent(ctx)
	if err != nil {
		t.Fatalf("waiting for the test adapter's stream: %v", err)
	}
	return conn
}

func sampleAdapterHandlers() fakelocal.Handlers {
	return fakelocal.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{"t2"}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{Topics: []string{"t1"}}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{JoinedTopics: []string{"t1"}}, nil
		},
	}
}

// TestTestAdapterLocalRoundTrip checks that a harness test adapter registers
// through the local node's Broker socket and its agent operations reach the
// Broker.
func TestTestAdapterLocalRoundTrip(t *testing.T) {
	host, _, server := startTestAdapterNode(t, sampleAdapterHandlers())

	adapter := host.StartTestAdapter(t)
	agent := adapter.Open(t, AdapterAgentSpec{Name: "worker", StableID: "stable-1", Status: "idle"})
	conn := nextTestAdapterStream(t, server)
	registration := conn.First.GetRegistration()
	if registration == nil {
		t.Fatalf("the first frame is not a registration: %v", conn.First)
	}
	if registration.GetName() != "worker" || registration.GetStableId() != "stable-1" {
		t.Fatalf("registration = %+v, want worker/stable-1", registration)
	}
	if registration.GetInboxSocketPath() != "" {
		t.Fatalf("inbox socket path = %q, want empty", registration.GetInboxSocketPath())
	}
	if registration.GetStatus() != localpb.AgentStatus_AGENT_STATUS_IDLE {
		t.Fatalf("status = %v, want idle", registration.GetStatus())
	}

	if err := conn.Complete("agent-1", "worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	state := agent.WaitState(t, AdapterStateMatch{Phase: "registered"}, EventTimeout)
	if state.AgentID != "agent-1" || state.Address != "worker@hostA" || !state.AutoJoin {
		t.Fatalf("registered state = %+v, want agent-1 at worker@hostA with auto-join", state)
	}

	if result := agent.Send(t, "other@hostB", "hello"); result.Code != "" {
		t.Fatalf("Send reported %q: %s", result.Code, result.Message)
	}
	send := findCall(server.Calls(), "Send")
	if send == nil {
		t.Fatal("the Broker received no Send")
	}
	request := send.Request.(*localpb.SendRequest)
	if request.GetAgentId() != "agent-1" || request.GetToAddress() != "other@hostB" || request.GetMessage() != "hello" {
		t.Fatalf("Send request = %+v", request)
	}

	if result := agent.ListTopics(t); len(result.Topics) != 1 || result.Topics[0] != "t1" {
		t.Fatalf("ListTopics = %+v, want t1", result)
	}
	if result := agent.Join(t, "t2"); len(result.Topics) != 1 || result.Topics[0] != "t2" {
		t.Fatalf("Join = %+v, want t2", result)
	}
	if result := agent.Leave(t, "t1"); len(result.Topics) != 1 || result.Topics[0] != "t1" {
		t.Fatalf("Leave = %+v, want t1", result)
	}

	adapter.Stop(t)
	select {
	case <-conn.Done():
	case <-time.After(EventTimeout):
		t.Fatal("the stream is still open after Stop")
	}
}

// TestTestAdapterWaitStateFailsAtBound checks that WaitState fails the test at
// its bound and names the latest state.
func TestTestAdapterWaitStateFailsAtBound(t *testing.T) {
	host, _, server := startTestAdapterNode(t, fakelocal.Handlers{})

	adapter := host.StartTestAdapter(t)
	agent := adapter.Open(t, AdapterAgentSpec{Name: "waiting", StableID: "stable-2"})
	nextTestAdapterStream(t, server)

	failed := &recordingTB{}
	agent.WaitState(failed, AdapterStateMatch{Phase: "registered"}, 100*time.Millisecond)
	messages := failed.messages()
	if len(messages) != 1 {
		t.Fatalf("WaitState reported %d failures, want 1: %v", len(messages), messages)
	}
	if !strings.Contains(messages[0], "latest state") || !strings.Contains(messages[0], "connecting") {
		t.Fatalf("WaitState failure %q does not name the latest state", messages[0])
	}
}

// TestTestAdapterNodeCleanupStopsAdapter checks that the node's cleanup ends
// the adapter's registrations.
func TestTestAdapterNodeCleanupStopsAdapter(t *testing.T) {
	host, node, server := startTestAdapterNode(t, fakelocal.Handlers{})

	adapter := host.StartTestAdapter(t)
	adapter.Open(t, AdapterAgentSpec{Name: "cleanup", StableID: "stable-3"})
	conn := nextTestAdapterStream(t, server)
	if err := conn.Complete("agent-3", "cleanup@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	node.cleanup()
	select {
	case <-conn.Done():
	case <-time.After(EventTimeout):
		t.Fatal("the stream is still open after the node's cleanup")
	}
}

// TestTestAdapterSubtestCleanupEndsRegistration checks that StartTestAdapter
// ties the adapter to the testing.TB it was given, so a subtest's end closes
// the registration stream.
func TestTestAdapterSubtestCleanupEndsRegistration(t *testing.T) {
	host, _, server := startTestAdapterNode(t, fakelocal.Handlers{})

	var conn *fakelocal.AgentConn
	if ok := t.Run("inner", func(t *testing.T) {
		adapter := host.StartTestAdapter(t)
		adapter.Open(t, AdapterAgentSpec{Name: "sub", StableID: "stable-sub"})
		conn = nextTestAdapterStream(t, server)
		if err := conn.Complete("agent-sub", "sub@hostA", false); err != nil {
			t.Fatalf("Complete: %v", err)
		}
	}); !ok {
		t.Fatal("the inner subtest failed before its cleanup could be checked")
	}
	if conn == nil {
		t.Fatal("the inner subtest left no registration stream")
	}
	select {
	case <-conn.Done():
	case <-time.After(EventTimeout):
		t.Fatal("the stream is still open after the subtest returned")
	}
}

func findCall(calls []fakelocal.Call, method string) *fakelocal.Call {
	for i := range calls {
		if calls[i].Method == method {
			return &calls[i]
		}
	}
	return nil
}

// recordingTB records the failures a harness method reports without ending the
// test that drives it.
type recordingTB struct {
	testing.TB

	mu   sync.Mutex
	msgs []string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, fmt.Sprintf(format, args...))
}

func (r *recordingTB) messages() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.msgs...)
}
