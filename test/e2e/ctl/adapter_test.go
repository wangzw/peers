package ctl_test

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

func newAdapterControl(t *testing.T, set *node.TestAdapters) *ctl.Client {
	t.Helper()
	return serveControl(t, ctl.NewAdapterHandler(set))
}

func serveControl(t *testing.T, handler http.Handler) *ctl.Client {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "apad-ctl-")
	if err != nil {
		t.Fatalf("creating the control directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	client := ctl.Dial(socket)
	t.Cleanup(client.Close)
	return client
}

func adapterTestHandlers() fakelocal.Handlers {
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

func nextAdapterStream(t *testing.T, server *fakelocal.Server) *fakelocal.AgentConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := server.NextAgent(ctx)
	if err != nil {
		t.Fatalf("waiting for the test adapter's stream: %v", err)
	}
	return conn
}

func recvAdapterFrame(t *testing.T, conn *fakelocal.AgentConn) *localpb.AgentUp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	frame, err := conn.Recv(ctx)
	if err != nil {
		t.Fatalf("reading a frame: %v", err)
	}
	return frame
}

// TestAdapterHandlerRoundTrip checks that every test adapter endpoint carries
// its request to the adapter and its answer back.
func TestAdapterHandlerRoundTrip(t *testing.T) {
	path := fakelocal.SocketPath(t)
	server := fakelocal.Start(t, path, adapterTestHandlers())
	set := node.NewTestAdapters(node.TestAdapterSpec{BrokerSocket: path}, nil)
	t.Cleanup(set.Close)
	client := newAdapterControl(t, set)
	ctx := context.Background()

	start, err := client.StartAdapter(ctx, node.TestAdapterSpec{})
	if err != nil {
		t.Fatalf("StartAdapter: %v", err)
	}
	if start.ID == "" {
		t.Fatal("StartAdapter returned an empty ID")
	}
	got, err := client.GetAdapter(ctx, ctl.AdapterIDRequest(start))
	if err != nil {
		t.Fatalf("GetAdapter: %v", err)
	}
	if got.ID != start.ID {
		t.Fatalf("GetAdapter ID = %q, want %q", got.ID, start.ID)
	}

	opened, err := client.OpenAdapterHandle(ctx, ctl.AdapterOpenRequest{
		Adapter: start.ID,
		Spec:    node.AdapterAgentSpec{Name: "worker", StableID: "stable-1"},
	})
	if err != nil {
		t.Fatalf("OpenAdapterHandle: %v", err)
	}
	conn := nextAdapterStream(t, server)
	if err := conn.Complete("agent-1", "worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wait, err := client.WaitAdapterState(ctx, ctl.AdapterWaitStateRequest{
		Adapter:   start.ID,
		Handle:    opened.Handle,
		Want:      node.AdapterStateMatch{Phase: "registered"},
		TimeoutMS: 5000,
	})
	if err != nil {
		t.Fatalf("WaitAdapterState: %v", err)
	}
	if !wait.OK || wait.State.Phase != "registered" || wait.State.AgentID != "agent-1" {
		t.Fatalf("WaitAdapterState = %+v, want registered agent-1", wait)
	}
	state, err := client.AdapterState(ctx, ctl.AdapterHandleRequest{Adapter: start.ID, Handle: opened.Handle})
	if err != nil {
		t.Fatalf("AdapterState: %v", err)
	}
	if state.Phase != "registered" || state.Address != "worker@hostA" {
		t.Fatalf("AdapterState = %+v", state)
	}

	if err := client.SetAdapterMode(ctx, ctl.AdapterSetModeRequest{
		Adapter: start.ID,
		Handle:  opened.Handle,
		Mode:    node.DeliveryMode{Outcome: "not_accepted"},
	}); err != nil {
		t.Fatalf("SetAdapterMode: %v", err)
	}
	deliveries, err := client.AdapterDeliveries(ctx, ctl.AdapterDeliveriesRequest{Adapter: start.ID, Handle: opened.Handle})
	if err != nil {
		t.Fatalf("AdapterDeliveries: %v", err)
	}
	if len(deliveries.Deliveries) != 0 || !deliveries.OK {
		t.Fatalf("AdapterDeliveries = %+v, want none and OK", deliveries)
	}

	if err := client.ReportAdapterName(ctx, ctl.AdapterReportNameRequest{
		Adapter: start.ID,
		Handle:  opened.Handle,
		Name:    "renamed",
	}); err != nil {
		t.Fatalf("ReportAdapterName: %v", err)
	}
	if frame := recvAdapterFrame(t, conn).GetNameReport(); frame == nil || frame.GetName() != "renamed" {
		t.Fatalf("the next frame is not the name report: %+v", frame)
	}
	if err := client.ReportAdapterStatus(ctx, ctl.AdapterReportStatusRequest{
		Adapter: start.ID,
		Handle:  opened.Handle,
		Status:  "busy",
	}); err != nil {
		t.Fatalf("ReportAdapterStatus: %v", err)
	}
	if frame := recvAdapterFrame(t, conn).GetStatusReport(); frame == nil || frame.GetStatus() != localpb.AgentStatus_AGENT_STATUS_BUSY {
		t.Fatalf("the next frame is not the status report: %+v", frame)
	}

	if joined, err := client.JoinAdapterTopic(ctx, ctl.AdapterTopicRequest{Adapter: start.ID, Handle: opened.Handle, Topic: "t2"}); err != nil {
		t.Fatalf("JoinAdapterTopic: %v", err)
	} else if len(joined.Topics) != 1 || joined.Topics[0] != "t2" {
		t.Fatalf("JoinAdapterTopic = %+v", joined)
	}
	if left, err := client.LeaveAdapterTopic(ctx, ctl.AdapterTopicRequest{Adapter: start.ID, Handle: opened.Handle, Topic: "t1"}); err != nil {
		t.Fatalf("LeaveAdapterTopic: %v", err)
	} else if len(left.Topics) != 1 || left.Topics[0] != "t1" {
		t.Fatalf("LeaveAdapterTopic = %+v", left)
	}
	if topics, err := client.AdapterListTopics(ctx, ctl.AdapterHandleRequest{Adapter: start.ID, Handle: opened.Handle}); err != nil {
		t.Fatalf("AdapterListTopics: %v", err)
	} else if len(topics.Topics) != 1 || topics.Topics[0] != "t1" {
		t.Fatalf("AdapterListTopics = %+v", topics)
	}
	if sent, err := client.SendAdapterMessage(ctx, ctl.AdapterSendRequest{
		Adapter: start.ID,
		Handle:  opened.Handle,
		To:      "other@hostB",
		Text:    "hello",
	}); err != nil {
		t.Fatalf("SendAdapterMessage: %v", err)
	} else if sent.Code != "" {
		t.Fatalf("SendAdapterMessage reported %q: %s", sent.Code, sent.Message)
	}

	released, err := client.ReleaseAdapter(ctx, ctl.AdapterHandleRequest{Adapter: start.ID, Handle: opened.Handle})
	if err != nil {
		t.Fatalf("ReleaseAdapter: %v", err)
	}
	if released.Held {
		t.Fatal("ReleaseAdapter reported a hold, want none")
	}

	if err := client.CloseAdapterHandle(ctx, ctl.AdapterHandleRequest{Adapter: start.ID, Handle: opened.Handle}); err != nil {
		t.Fatalf("CloseAdapterHandle: %v", err)
	}
	select {
	case <-conn.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the stream is still open after CloseAdapterHandle")
	}

	second, err := client.StartAdapter(ctx, node.TestAdapterSpec{})
	if err != nil {
		t.Fatalf("StartAdapter: %v", err)
	}
	if err := client.StopAdapter(ctx, ctl.AdapterIDRequest(second)); err != nil {
		t.Fatalf("StopAdapter: %v", err)
	}
	third, err := client.StartAdapter(ctx, node.TestAdapterSpec{})
	if err != nil {
		t.Fatalf("StartAdapter: %v", err)
	}
	if _, err := client.AdapterState(ctx, ctl.AdapterHandleRequest{Adapter: "missing", Handle: "missing"}); err == nil {
		t.Fatal("AdapterState accepted an unknown adapter")
	}
	if _, err := client.AdapterState(ctx, ctl.AdapterHandleRequest{Adapter: third.ID, Handle: "missing"}); err == nil {
		t.Fatal("AdapterState accepted an unknown handle")
	}
	if err := client.CloseAdapters(ctx); err != nil {
		t.Fatalf("CloseAdapters: %v", err)
	}
}

// TestAdapterHandlerThroughNodeAgent checks that the node agent's handler
// serves the adapter endpoints and that Agent.Close stops its adapters.
func TestAdapterHandlerThroughNodeAgent(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	root, err := os.MkdirTemp("/tmp", "apad-agent-")
	if err != nil {
		t.Fatalf("creating the runtime root: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	brokerSocket := filepath.Join(root, strconv.Itoa(os.Geteuid()), "broker.sock")
	if err := os.MkdirAll(filepath.Dir(brokerSocket), 0o700); err != nil {
		t.Fatalf("creating the Broker socket directory: %v", err)
	}
	server := fakelocal.Start(t, brokerSocket, fakelocal.Handlers{})

	env := node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: map[string]string{"PEERS_TEST_RUNTIME_ROOT": root}}
	tb := node.NewTB("ctl-adapter", t.TempDir())
	agent := node.NewAgent(tb, env, executable, t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	client := serveControl(t, ctl.NewHandler(agent))
	ctx := context.Background()

	start, err := client.StartAdapter(ctx, node.TestAdapterSpec{})
	if err != nil {
		t.Fatalf("StartAdapter: %v", err)
	}
	opened, err := client.OpenAdapterHandle(ctx, ctl.AdapterOpenRequest{
		Adapter: start.ID,
		Spec:    node.AdapterAgentSpec{Name: "agent-adapter", StableID: "stable-4"},
	})
	if err != nil {
		t.Fatalf("OpenAdapterHandle: %v", err)
	}
	conn := nextAdapterStream(t, server)
	if err := conn.Complete("agent-4", "agent-adapter@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if _, err := client.WaitAdapterState(ctx, ctl.AdapterWaitStateRequest{
		Adapter:   start.ID,
		Handle:    opened.Handle,
		Want:      node.AdapterStateMatch{Phase: "registered"},
		TimeoutMS: 5000,
	}); err != nil {
		t.Fatalf("WaitAdapterState: %v", err)
	}

	if err := agent.Close(); err != nil {
		t.Fatalf("Agent.Close: %v", err)
	}
	select {
	case <-conn.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the stream is still open after Agent.Close")
	}
}
