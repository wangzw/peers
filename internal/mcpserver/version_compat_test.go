package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

const versionRejectText = "local protocol version 1 is not supported by this Broker (version 2); restart the Broker"

func versionOptions(t *testing.T, userSocket string) Options {
	t.Helper()
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: userSocket, Kind: localclient.KindUser}
	return opts
}

func versionMismatchRejecter(hellos *atomic.Int64) fakelocal.Handlers {
	return fakelocal.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			hellos.Add(1)
			return nil, fakelocal.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: versionRejectText,
			})
		},
	}
}

func versionWaitMismatch(t *testing.T, cs *mcp.ClientSession) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		res := callTool(t, cs, "list_agents", nil)
		text := textContent(t, res)
		if res.IsError && strings.Contains(text, "(code: version_mismatch)") {
			return text
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("list_agents never reported a version mismatch")
	return ""
}

func versionAssertNoRegister(t *testing.T, srv *fakelocal.Server, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if conn, err := srv.NextAgent(ctx); err == nil {
		_ = conn
		t.Fatalf("%s received a RegisterAgent stream after a version mismatch", what)
	}
}

// TestMismatchDoesNotRegister checks that a version mismatch does not register.
func TestMismatchDoesNotRegister(t *testing.T) {
	userSock := fakelocal.SocketPath(t)

	var userHellos atomic.Int64
	userSrv := fakelocal.Start(t, userSock, versionMismatchRejecter(&userHellos))

	opts := versionOptions(t, userSock)
	h := startRunClient(t, opts)
	versionWaitMismatch(t, h.cs)

	for i := 0; i < 3; i++ {
		res := callTool(t, h.cs, "list_agents", nil)
		if !res.IsError {
			t.Fatalf("list_agents %d succeeded against a mismatched Broker", i+1)
		}
		text := textContent(t, res)
		if !strings.Contains(text, "restart the Broker") {
			t.Errorf("list_agents %d error = %q, want a \"restart the Broker\" hint", i+1, text)
		}
		if !strings.HasSuffix(text, " (code: version_mismatch)") {
			t.Errorf("list_agents %d error = %q, want the version_mismatch code suffix", i+1, text)
		}
	}

	versionAssertNoRegister(t, userSrv, "the user Broker")
	if h.finished() {
		t.Fatalf("Run returned after a version mismatch: %v", h.errValue())
	}
}

// TestMismatchBrokerOlder checks that the mismatch text names the Broker's
// protocol version.
func TestMismatchBrokerOlder(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{})

	opts := versionOptions(t, sock)
	opts.LocalProtocolVersion = 2
	h := startRunClient(t, opts)

	text := versionWaitMismatch(t, h.cs)
	if !strings.Contains(text, "speaks local protocol version 1") {
		t.Errorf("list_agents error = %q, want the Broker's reported version 1", text)
	}
	if !strings.Contains(text, "restart the Broker") {
		t.Errorf("list_agents error = %q, want a \"restart the Broker\" hint", text)
	}
	if !strings.HasSuffix(text, " (code: version_mismatch)") {
		t.Errorf("list_agents error = %q, want the version_mismatch code suffix", text)
	}
	versionAssertNoRegister(t, srv, "the user Broker")
}

// TestMismatchNoHelloPolling checks that the adapter sends no further Hello and
// does not reconnect while the mismatched connection is up.
func TestMismatchNoHelloPolling(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	var hellos atomic.Int64
	fakelocal.Start(t, sock, versionMismatchRejecter(&hellos))

	opts := versionOptions(t, sock)
	h := startRunClient(t, opts)
	versionWaitMismatch(t, h.cs)

	time.Sleep(300 * time.Millisecond)
	if got := hellos.Load(); got != 1 {
		t.Errorf("the Broker received %d Hello calls after the mismatch; the adapter must not poll", got)
	}
}

func startMismatchBroker(t *testing.T, path string) {
	t.Helper()
	fakelocal.Start(t, path, versionMismatchRejecter(new(atomic.Int64)))
}

// TestMismatchRejectionNamesNoBrokerVersion checks that a rejection without a
// Broker version names no version 0.
func TestMismatchRejectionNamesNoBrokerVersion(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	startMismatchBroker(t, sock)

	opts := versionOptions(t, sock)
	h := startRunClient(t, opts)

	text := versionWaitMismatch(t, h.cs)
	if strings.Contains(text, "version 0") {
		t.Errorf("list_agents error = %q, must not report a broker version the Broker never sent", text)
	}
	want := fmt.Sprintf("the running Broker speaks a different local protocol version; this MCP server speaks version %d",
		localpb.ProtocolVersion)
	if !strings.Contains(text, want) {
		t.Errorf("list_agents error = %q, want %q", text, want)
	}
	if !strings.Contains(text, "restart the Broker") {
		t.Errorf("list_agents error = %q, want a \"restart the Broker\" hint", text)
	}
	if !strings.HasSuffix(text, " (code: version_mismatch)") {
		t.Errorf("list_agents error = %q, want the version_mismatch code suffix", text)
	}
}

// TestMismatchOnDemandDoesNotBlock checks that a second on-demand connection
// opening while a mismatched connection is held returns the version-mismatch
// error at once instead of waiting for the mismatch to end.
func TestMismatchOnDemandDoesNotBlock(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	var hellos atomic.Int64
	srv := fakelocal.Start(t, sock, versionMismatchRejecter(&hellos))
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	o := &onDemandConn{connector: connector}
	t.Cleanup(func() {
		srv.Stop()
		_ = connector.WaitMismatchEnd(context.Background())
	})

	if _, err := o.client(context.Background()); err == nil {
		t.Fatal("the on-demand connection succeeded against a mismatched Broker")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	_, err := o.client(ctx)
	elapsed := time.Since(start)

	var u *localclient.Unavailable
	if !errors.As(err, &u) || u.Phase != localclient.PhaseVersionMismatch {
		t.Fatalf("second on-demand call error = %v, want the version mismatch", err)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("second on-demand call waited %s for the mismatch to end, want it at once", elapsed)
	}
	if got := hellos.Load(); got != 1 {
		t.Fatalf("Hello calls while the mismatch is held = %d, want 1", got)
	}
}

// blockingAccess fails every connection request with its context's error and
// records the deadline it was given.
type blockingAccess struct {
	deadlineSet atomic.Bool
	remaining   atomic.Int64
}

func (a *blockingAccess) Refresh() {}

func (a *blockingAccess) Client(ctx context.Context) (localpb.LocalClient, error) {
	if d, ok := ctx.Deadline(); ok {
		a.deadlineSet.Store(true)
		a.remaining.Store(int64(time.Until(d)))
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (a *blockingAccess) Join(context.Context, string, bool, string) ([]string, error) {
	return nil, errors.New("unexpected Join")
}

func (a *blockingAccess) Leave(context.Context, string) ([]string, error) {
	return nil, errors.New("unexpected Leave")
}

// TestToolCallBoundsOnDemandConnect checks that every tool that opens the
// on-demand connection applies its RPC time limit before connecting.
func TestToolCallBoundsOnDemandConnect(t *testing.T) {
	cases := []struct {
		name string
		call func(*handlers) error
	}{
		{"list_brokers", func(h *handlers) error {
			_, err := h.ListBrokers(context.Background(), NoArgs{})
			return err
		}},
		{"connect_broker", func(h *handlers) error {
			_, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{})
			return err
		}},
		{"disconnect_broker", func(h *handlers) error {
			_, err := h.DisconnectBroker(context.Background(), DisconnectBrokerIn{})
			return err
		}},
		{"create_pairing_key", func(h *handlers) error {
			_, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
			return err
		}},
		{"get_config", func(h *handlers) error {
			_, err := h.GetConfig(context.Background(), GetConfigIn{})
			return err
		}},
		{"set_config", func(h *handlers) error {
			_, err := h.SetConfig(context.Background(), SetConfigIn{})
			return err
		}},
		{"set_broker_online", func(h *handlers) error {
			_, err := h.SetBrokerOnline(context.Background(), SetBrokerOnlineIn{})
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			access := &blockingAccess{}
			h := &handlers{
				st:             &statusStore{},
				access:         access,
				log:            runTestLogger(),
				rpcTimeout:     handlerTimeoutSeam,
				connectTimeout: handlerTimeoutSeam,
			}
			elapsed, err := waitBoundedCall(t, tc.name, func() error { return tc.call(h) })
			checkBoundedError(t, tc.name, err, elapsed)
			if !access.deadlineSet.Load() {
				t.Fatal("the on-demand connection request had no deadline")
			}
			if remaining := time.Duration(access.remaining.Load()); remaining > handlerTimeoutSeam {
				t.Fatalf("the connection deadline was %s away, want at most %s", remaining, handlerTimeoutSeam)
			}
		})
	}
}

// TestMismatchRecoversAfterBrokerRestart checks that the session registers once
// the Broker runs a compatible version.
func TestMismatchRecoversAfterBrokerRestart(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	var version atomic.Uint32
	version.Store(2)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			v := version.Load()
			if v == localpb.ProtocolVersion {
				return &localpb.HelloResponse{ProtocolVersion: v}, nil
			}
			return nil, fakelocal.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: versionRejectText,
			})
		},
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
	})

	opts := versionOptions(t, sock)
	h := startRunClient(t, opts)
	versionWaitMismatch(t, h.cs)

	version.Store(localpb.ProtocolVersion)
	srv.Restart()

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	conn, err := srv.NextAgent(ctx)
	if err != nil {
		t.Fatalf("the MCP server did not register after the Broker restarted: %v", err)
	}
	if err := conn.Complete("agent-1", "me@b", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)
}
