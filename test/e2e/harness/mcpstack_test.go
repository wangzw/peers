package harness

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestMain turns the test binary into the stand-in MCP server the remote stack
// test starts, and otherwise runs the tests and removes the build directory
// they built into.
func TestMain(m *testing.M) {
	if os.Getenv("E2E_HARNESS_STUB") == "mcp" {
		os.Exit(runHarnessMCPStub())
	}
	code := m.Run()
	if err := RemoveBuildDirectory(); err != nil {
		log.Printf("cleanup: removing the build directory: %v", err)
	}
	os.Exit(code)
}

type harnessStubEcho struct {
	Args []string `json:"args"`
}

func runHarnessMCPStub() int {
	// STUB_BUSY_LOOPS starts goroutines that Linux crash mode must show and
	// GOTRACEBACK=system reports only as "stack unavailable"; the watchdog test
	// sets it to see one in the dump.
	if os.Getenv("STUB_BUSY_LOOPS") == "1" {
		go stubBusyLoop()
		go stubBusyLoop()
	}

	server := mcp.NewServer(&mcp.Implementation{Name: "harness-mcp-stub", Version: "0"}, nil)
	mcp.AddTool[any, any](
		server,
		&mcp.Tool{Name: "block", Description: "Writes a marker file and blocks until the call is cancelled."},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			if path := os.Getenv("STUB_BLOCK_MARKER"); path != "" {
				_ = os.WriteFile(path, []byte("blocked"), 0o644)
			}
			<-ctx.Done()
			return nil, nil, ctx.Err()
		},
	)
	mcp.AddTool[any, harnessStubEcho](
		server,
		&mcp.Tool{Name: "echo_args", Description: "Returns the server process arguments."},
		func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, harnessStubEcho, error) {
			return nil, harnessStubEcho{Args: append([]string(nil), os.Args[1:]...)}, nil
		},
	)
	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		fmt.Fprintf(os.Stderr, "harness stub: serving MCP: %v\n", err)
		return 1
	}
	return 0
}

// stubBusyLoop spins on its own thread without blocking, so a crash dump has a
// running goroutine to show. Its function name is what the watchdog test looks
// for in the dump.
func stubBusyLoop() {
	runtime.LockOSThread()
	var n uint64
	for {
		atomic.AddUint64(&n, 1)
	}
}

// TestRemoteMCPStackIsAGoroutineDump checks that the remote session's stack
// wrapper carries the goroutine dump the node agent collects from a blocked MCP
// server process.
func TestRemoteMCPStackIsAGoroutineDump(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("mcp-stack", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, executable, dir)
	t.Cleanup(func() { _ = agent.Close() })

	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)

	ctx := context.Background()
	marker := filepath.Join(t.TempDir(), "blocked")
	info, err := client.StartSession(ctx, ctl.SessionStartRequest{
		Name:     "stub",
		Mode:     "close-after-read",
		StartMCP: true,
		Env: map[string]string{
			"E2E_HARNESS_STUB":  "mcp",
			"GORACE":            "atexit_sleep_ms=0",
			"STUB_BLOCK_MARKER": marker,
		},
	})
	if err != nil {
		t.Fatalf("starting a session: %v", err)
	}
	defer func() { _ = client.End(context.Background(), ctl.SessionIDRequest{ID: info.ID}) }()

	callDone := make(chan error, 1)
	go func() {
		_, err := client.Call(ctx, ctl.SessionCallRequest{ID: info.ID, Tool: "block", TimeoutMS: 60000})
		callDone <- err
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the block tool did not start within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}

	remote := &remoteSession{name: "stub", id: info.ID, client: client, tb: t}
	dump := remote.mcpStack(t)
	if !strings.Contains(dump, "SIGQUIT: quit") || !strings.Contains(dump, "goroutine ") {
		t.Fatalf("mcpStack returned no goroutine dump:\n%s", dump)
	}

	select {
	case err := <-callDone:
		if err == nil {
			t.Error("the blocked call returned no error after the MCP server exited")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked call did not return after SIGQUIT")
	}
}
