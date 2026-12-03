package mcpserver

import (
	"context"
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
