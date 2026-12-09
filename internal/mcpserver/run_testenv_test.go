//go:build peers_testenv

package mcpserver

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/internal/testkit/socktest"
)

func init() {
	testRoles["mcp"] = mcpRole
}

func mcpRole() int {
	if err := Run(context.Background(), Options{emptyAgentType: true}); err != nil {
		return 1
	}
	return 0
}

func runProcessEnv(t *testing.T, extra ...string) []string {
	t.Helper()
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + t.TempDir(),
		"PEERS_TEST_ROLE=mcp",
	}
	return append(env, extra...)
}

func startRunProcess(t *testing.T, env []string) (*mcp.ClientSession, *exec.Cmd) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = env
	transport := &mcp.CommandTransport{Command: cmd}

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	cs, err := client.Connect(ctx, transport, nil)
	if err != nil {
		t.Fatalf("connecting to the MCP server process: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs, cmd
}

// TestRunProcessServesMCP checks that the process registers at startup from the
// environment and its session record alone, and declares every tool.
func TestRunProcessServesMCP(t *testing.T) {
	sock := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, sock, fakelocal.Handlers{})
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	env := runProcessEnv(t,
		"PEERS_TEST_SOCKET="+sock,
		"CLAUDE_CODE_MESSAGING_SOCKET="+f.SocketPath(),
		"CLAUDE_CONFIG_DIR="+f.ConfigDir(),
	)
	cs, _ := startRunProcess(t, env)

	if got := len(listTools(t, cs)); got != 12 {
		t.Fatalf("ListTools returned %d tools, want 12", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	conn, err := srv.NextAgent(ctx)
	if err != nil {
		t.Fatalf("the child did not register: %v", err)
	}
	first := conn.First.GetRegistration()
	if got := first.GetInboxSocketPath(); got != f.SocketPath() {
		t.Fatalf("registration inbox_socket_path = %q, want %q", got, f.SocketPath())
	}
	if got := first.GetName(); got != "api-worker" {
		t.Fatalf("registration name = %q, want api-worker", got)
	}
}

// TestRunProcessSurvivesMissingBroker checks that a missing Broker makes tool
// calls fail without ending the process.
func TestRunProcessSurvivesMissingBroker(t *testing.T) {
	missing := socktest.Path(t, "missing.sock")
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	env := runProcessEnv(t,
		"PEERS_TEST_SOCKET="+missing,
		"CLAUDE_CODE_MESSAGING_SOCKET="+f.SocketPath(),
		"CLAUDE_CONFIG_DIR="+f.ConfigDir(),
	)
	cs, cmd := startRunProcess(t, env)

	if got := len(listTools(t, cs)); got != 12 {
		t.Fatalf("ListTools returned %d tools, want 12", got)
	}

	var res *mcp.CallToolResult
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		res = callTool(t, cs, "list_agents", nil)
		if res.IsError && strings.HasPrefix(textContent(t, res), "list_agents failed:") {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !res.IsError {
		t.Fatal("list_agents succeeded without a Broker")
	}
	if text := textContent(t, res); !strings.Contains(text, "PEERS_TEST_SOCKET") {
		t.Errorf("list_agents error = %q, want the PEERS_TEST_SOCKET path", text)
	}

	if err := cmd.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("the MCP server process exited after a Broker failure: %v", err)
	}
}
