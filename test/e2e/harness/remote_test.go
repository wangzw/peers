package harness

import (
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestRemoteSessionExtraMCPArgs checks that a remote-backend session carries
// extra MCP arguments to its MCP server through both startSession and
// tryStartSession, after the base arguments.
func TestRemoteSessionExtraMCPArgs(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("remote-args", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, executable, dir)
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

	remote := &Node{impl: &remoteNode{t: t, name: "remote", client: client, homeDir: t.TempDir()}}

	extras := []string{"--embedded-broker", "--relay", "r1=relay1:443"}
	want := append(append([]string(nil), node.MCPArgs("")...), extras...)
	env := map[string]string{"E2E_HARNESS_STUB": "mcp", "GORACE": "atexit_sleep_ms=0"}

	started := remote.StartSession(t, SessionSpec{
		Name:         "start-session",
		StartMCP:     true,
		Env:          env,
		ExtraMCPArgs: extras,
	})
	if got := callEchoArgs(t, started); !slices.Equal(got, want) {
		t.Errorf("startSession stub arguments = %v, want %v", got, want)
	}

	tried, err := remote.TryStartSession(SessionSpec{
		Name:         "try-start-session",
		StartMCP:     true,
		Env:          env,
		ExtraMCPArgs: extras,
	})
	if err != nil {
		t.Fatalf("TryStartSession: %v", err)
	}
	if got := callEchoArgs(t, tried); !slices.Equal(got, want) {
		t.Errorf("tryStartSession stub arguments = %v, want %v", got, want)
	}
}

// TestRemoteCallKeepsTheNodeErrorAtTheToolBound checks that a tool call whose
// handler runs to its bound returns the node's own error naming the tool, not
// the control client's bare timeout, so the failure names where it stopped.
func TestRemoteCallKeepsTheNodeErrorAtTheToolBound(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("remote-bound", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, executable, dir)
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

	remote := &Node{impl: &remoteNode{t: t, name: "remote", client: client, homeDir: t.TempDir()}}
	s := remote.StartSession(t, SessionSpec{
		Name:     "bound",
		StartMCP: true,
		Env:      map[string]string{"E2E_HARNESS_STUB": "mcp", "GORACE": "atexit_sleep_ms=0"},
	})

	_, err = s.CallErrWithin(300*time.Millisecond, "block", nil)
	if err == nil {
		t.Fatal("CallErrWithin returned no error for a tool that outran its bound")
	}
	if !strings.Contains(err.Error(), `node: calling tool "block"`) {
		t.Fatalf("error %q does not carry the node's own error", err)
	}
}

// callEchoArgs asks the harness stub for its process arguments.
func callEchoArgs(t *testing.T, s *Session) []string {
	t.Helper()
	result := s.Call(t, "echo_args", nil)
	var out harnessStubEcho
	if err := json.Unmarshal(result.Structured, &out); err != nil {
		t.Fatalf("decoding echo_args result %q: %v", result.Structured, err)
	}
	return out.Args
}
