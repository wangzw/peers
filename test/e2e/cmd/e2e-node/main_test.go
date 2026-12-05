package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestMain turns the test binary into the MCP stand-in when E2E_NODE_STUB is set.
func TestMain(m *testing.M) {
	if os.Getenv("E2E_NODE_STUB") == "mcp" {
		os.Exit(runMCPStub())
	}
	os.Exit(m.Run())
}

type stubListAgent struct {
	Address string `json:"address"`
	Status  string `json:"status"`
}

type stubListOut struct {
	Self   string          `json:"self_address"`
	Agents []stubListAgent `json:"agents"`
}

func runMCPStub() int {
	server := mcp.NewServer(&mcp.Implementation{Name: "e2e-node-stub", Version: "0"}, nil)
	mcp.AddTool[any, stubListOut](
		server,
		&mcp.Tool{Name: "list_agents", Description: "Returns a fixed agent listing."},
		func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, stubListOut, error) {
			return nil, stubListOut{
				Self:   "stub@hostA",
				Agents: []stubListAgent{{Address: "stub@hostA", Status: "idle"}},
			}, nil
		},
	)
	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		fmt.Fprintf(os.Stderr, "e2e-node stub: serving MCP: %v\n", err)
		return 1
	}
	return 0
}

// TestOneshotSessionPrintsResult checks that oneshot-session prints a parseable ToolResult with no tool error.
func TestOneshotSessionPrintsResult(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "e2e-node")

	build := exec.Command("go", "build", "-o", binary, ".")
	var buildStderr bytes.Buffer
	build.Stderr = &buildStderr
	if err := build.Run(); err != nil {
		t.Fatalf("building e2e-node: %v\n%s", err, buildStderr.String())
	}

	stub, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}

	var stdout, stderr bytes.Buffer
	cmd := exec.Command(binary, "oneshot-session",
		"--name", "stub-session",
		"--bin", stub,
		"--env", "E2E_NODE_STUB=mcp")
	// The session writes its record and MCP log under $HOME.
	cmd.Env = append(os.Environ(), "HOME="+t.TempDir())
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("oneshot-session exited with %v\nstdout: %s\nstderr: %s", err, stdout.String(), stderr.String())
	}

	var result node.ToolResult
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatalf("decoding the ToolResult %q: %v", stdout.String(), err)
	}
	if result.IsError {
		t.Fatalf("list_agents returned a tool error: %s", result.Text)
	}
	var out stubListOut
	if err := json.Unmarshal(result.Structured, &out); err != nil {
		t.Fatalf("decoding the structured content %q: %v", result.Structured, err)
	}
	if out.Self != "stub@hostA" {
		t.Fatalf("self_address = %q, want stub@hostA", out.Self)
	}
	if len(out.Agents) != 1 || out.Agents[0].Address != "stub@hostA" {
		t.Fatalf("agents = %+v, want the stub's single entry", out.Agents)
	}
}

// TestWithCoverageAddsGoCoverDir checks that withCoverage adds GOCOVERDIR only when coverage is on.
func TestWithCoverageAddsGoCoverDir(t *testing.T) {
	base := node.BaseEnv{
		Home:  "/home/peer",
		Path:  "/usr/bin",
		Extra: map[string]string{"PEERS_TEST_RUNTIME_ROOT": "/tmp/root"},
	}
	if _, ok := base.Extra["GOCOVERDIR"]; ok {
		t.Fatal("the fixture already names GOCOVERDIR")
	}

	t.Setenv(coverageDirEnv, "")
	off := withCoverage(base)
	if _, ok := envValues(off.Build(nil))["GOCOVERDIR"]; ok {
		t.Fatalf("withCoverage without coverage added GOCOVERDIR: %v", off.Build(nil))
	}
	if got := off.Extra["PEERS_TEST_RUNTIME_ROOT"]; got != "/tmp/root" {
		t.Fatalf("withCoverage without coverage changed the extra map: %v", off.Extra)
	}

	t.Setenv(coverageDirEnv, "/e2e-cover")
	on := withCoverage(node.BaseEnv{Home: "/home/peer", Path: "/usr/bin", Extra: base.Extra})
	values := envValues(on.Build(nil))
	if got := values["GOCOVERDIR"]; got != "/e2e-cover" {
		t.Fatalf("GOCOVERDIR = %q, want /e2e-cover", got)
	}
	if got := values["PEERS_TEST_RUNTIME_ROOT"]; got != "/tmp/root" {
		t.Fatalf("PEERS_TEST_RUNTIME_ROOT = %q, want /tmp/root", got)
	}
	if _, ok := base.Extra["GOCOVERDIR"]; ok {
		t.Fatal("withCoverage mutated the caller's extra map")
	}

	bare := withCoverage(node.BaseEnv{Home: "/home/peer", Path: "/usr/bin"})
	if got := envValues(bare.Build(nil))["GOCOVERDIR"]; got != "/e2e-cover" {
		t.Fatalf("GOCOVERDIR for a bare environment = %q, want /e2e-cover", got)
	}
}

// TestServeNetDirReachesChildren checks that --net-dir reaches the child
// environment, that it defaults to PEERS_TEST_NET_DIR, and that an empty value
// adds nothing.
func TestServeNetDirReachesChildren(t *testing.T) {
	required := []string{"--ctl", "/ctl/ctl.sock", "--home", "/home/peer", "--bin", "/usr/local/bin/peers"}

	dir := t.TempDir()
	t.Setenv(node.NetDirEnv, dir)
	cfg, err := parseServeFlags(required)
	if err != nil {
		t.Fatalf("parseServeFlags: %v", err)
	}
	if cfg.netDir != dir {
		t.Fatalf("net-dir = %q, want the environment default %q", cfg.netDir, dir)
	}
	if got := serveExtras("", cfg.netDir, "")[node.NetDirEnv]; got != dir {
		t.Fatalf("%s in the child environment = %q, want %q", node.NetDirEnv, got, dir)
	}

	cfg, err = parseServeFlags(append(required, "--net-dir", "/other/net"))
	if err != nil {
		t.Fatalf("parseServeFlags with --net-dir: %v", err)
	}
	if got := serveExtras("", cfg.netDir, "")[node.NetDirEnv]; got != "/other/net" {
		t.Fatalf("--net-dir = %q, want /other/net", got)
	}

	t.Setenv(node.NetDirEnv, "")
	cfg, err = parseServeFlags(required)
	if err != nil {
		t.Fatalf("parseServeFlags without a net dir: %v", err)
	}
	if cfg.netDir != "" {
		t.Fatalf("net-dir = %q, want empty", cfg.netDir)
	}
	if _, ok := serveExtras("", cfg.netDir, "")[node.NetDirEnv]; ok {
		t.Fatalf("an empty net-dir added %s to the child environment", node.NetDirEnv)
	}
}

// TestServeExtras checks that serve passes the runtime root and drops empty
// values.
func TestServeExtras(t *testing.T) {
	extra := serveExtras("/tmp/root", "/ctl/net", "")
	if got := extra["PEERS_TEST_RUNTIME_ROOT"]; got != "/tmp/root" {
		t.Fatalf("PEERS_TEST_RUNTIME_ROOT = %q, want /tmp/root", got)
	}
	if got := extra[node.NetDirEnv]; got != "/ctl/net" {
		t.Fatalf("%s = %q, want /ctl/net", node.NetDirEnv, got)
	}
	if got := serveExtras("", "", ""); len(got) != 0 {
		t.Fatalf("serveExtras with empty values = %v, want none", got)
	}
}

func envValues(env []string) map[string]string {
	values := make(map[string]string, len(env))
	for _, entry := range env {
		if name, value, ok := strings.Cut(entry, "="); ok {
			values[name] = value
		}
	}
	return values
}

// TestServeShutdown checks that serve stops on a shutdown request and removes
// its control socket and its dial proxy socket.
func TestServeShutdown(t *testing.T) {
	dir := t.TempDir()
	binary := buildE2ENode(t, dir)
	home := mkHome(t, dir)
	socket := socktest.Path(t, "ctl.sock")
	dialSocket := socktest.Path(t, "dial.sock")

	s := startServe(t, binary, home, socket, os.Environ(), "--dial-proxy", dialSocket)
	s.stop(t)

	if _, err := os.Stat(socket); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("control socket %s still present after shutdown: %v", socket, err)
	}
	if _, err := os.Stat(dialSocket); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dial proxy socket %s still present after shutdown: %v", dialSocket, err)
	}
}

// buildE2ENode builds the e2e-node binary into dir.
func buildE2ENode(t *testing.T, dir string) string {
	t.Helper()
	binary := filepath.Join(dir, "e2e-node")
	build := exec.Command("go", "build", "-o", binary, ".")
	var buildStderr bytes.Buffer
	build.Stderr = &buildStderr
	if err := build.Run(); err != nil {
		t.Fatalf("building e2e-node: %v\n%s", err, buildStderr.String())
	}
	return binary
}

// runningServe is one serve process under test, with a client to its control
// socket.
type runningServe struct {
	cmd    *exec.Cmd
	stderr *bytes.Buffer
	done   chan error
	client *ctl.Client
}

// startServe starts serve with args and returns it once the process is running;
// the control socket may not answer yet, so callers poll through the client.
func startServe(t *testing.T, binary, home, socket string, env []string, args ...string) *runningServe {
	t.Helper()
	argv := append([]string{"serve", "--ctl", socket, "--home", home, "--bin", binary}, args...)
	cmd := exec.Command(binary, argv...)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting e2e-node: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)
	return &runningServe{cmd: cmd, stderr: &stderr, done: done, client: client}
}

// shutdown asks the process to shut down once its control socket answers. On
// failure it kills the process and waits before reading stderr.
func (s *runningServe) shutdown(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := s.client.Shutdown(ctx)
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			_ = s.cmd.Process.Kill()
			if waitErr := <-s.done; waitErr != nil {
				t.Logf("e2e-node exited with %v after the kill", waitErr)
			}
			t.Fatalf("the control socket did not answer within 10s: %v\n%s", err, s.stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// stop shuts the process down and waits for it to exit.
func (s *runningServe) stop(t *testing.T) {
	t.Helper()
	s.shutdown(t)
	select {
	case err := <-s.done:
		if err != nil {
			t.Fatalf("e2e-node exited with %v\n%s", err, s.stderr.String())
		}
	case <-time.After(10 * time.Second):
		_ = s.cmd.Process.Kill()
		if err := <-s.done; err != nil {
			t.Logf("e2e-node exited with %v after the kill", err)
		}
		t.Fatalf("e2e-node did not exit after shutdown\n%s", s.stderr.String())
	}
}

// assertDialProxyHanded polls the dial proxy route until it answers, which
// proves serve installed the proxy on the agent.
func assertDialProxyHanded(t *testing.T, client *ctl.Client) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var last error
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, last = client.DialProxyConns(ctx, ctl.DialProxyConnsRequest{})
		cancel()
		if last == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the agent did not answer the dial proxy route within 10s: %v", last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// childDialProxyEnv runs env through the node's Exec and returns the
// PEERS_TEST_DIAL_PROXY the child received.
func childDialProxyEnv(t *testing.T, client *ctl.Client) (string, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := client.Exec(ctx, ctl.ExecRequest{Argv: []string{"env"}})
	if err != nil {
		t.Fatalf("running env through the node: %v", err)
	}
	if res.ExitCode != 0 {
		t.Fatalf("env exited %d: %s", res.ExitCode, res.Stderr)
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if name, value, ok := strings.Cut(line, "="); ok && name == node.DialProxyEnv {
			return value, true
		}
	}
	return "", false
}

// mkHome creates the account home under dir.
func mkHome(t *testing.T, dir string) string {
	t.Helper()
	home := filepath.Join(dir, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatalf("creating the account home: %v", err)
	}
	return home
}

// TestServeExtra checks that serve adds PEERS_TEST_DIAL_PROXY to the children's
// environment only when a proxy socket is named.
func TestServeExtra(t *testing.T) {
	cases := []struct {
		name        string
		runtimeRoot string
		dialProxy   string
	}{
		{"both", "/tmp/root", "/ctl/dial.sock"},
		{"runtime root only", "/tmp/root", ""},
		{"dial proxy only", "", "/ctl/dial.sock"},
		{"neither", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			values := envValues(node.BaseEnv{Home: "/home/peer", Path: "/usr/bin", Extra: serveExtras(tc.runtimeRoot, "", tc.dialProxy)}.Build(nil))
			if got := values[node.DialProxyEnv]; got != tc.dialProxy {
				t.Fatalf("PEERS_TEST_DIAL_PROXY = %q, want %q", got, tc.dialProxy)
			}
			if _, ok := values["PEERS_TEST_DIAL_PROXY"]; ok != (tc.dialProxy != "") {
				t.Fatalf("PEERS_TEST_DIAL_PROXY presence = %t, want %t", ok, tc.dialProxy != "")
			}
			if got := values["PEERS_TEST_RUNTIME_ROOT"]; got != tc.runtimeRoot {
				t.Fatalf("PEERS_TEST_RUNTIME_ROOT = %q, want %q", got, tc.runtimeRoot)
			}
		})
	}
}

// TestServeStartsDialProxyFromEnv checks that E2E_DIAL_PROXY alone starts the
// proxy, hands it to the agent and reaches the children's environment, and that
// the socket is removed on shutdown.
func TestServeStartsDialProxyFromEnv(t *testing.T) {
	dir := t.TempDir()
	binary := buildE2ENode(t, dir)
	home := mkHome(t, dir)
	socket := socktest.Path(t, "ctl.sock")
	dialSocket := socktest.Path(t, "dial.sock")

	s := startServe(t, binary, home, socket, append(os.Environ(), dialProxyEnv+"="+dialSocket))
	assertDialProxyHanded(t, s.client)
	if got, ok := childDialProxyEnv(t, s.client); !ok || got != dialSocket {
		t.Fatalf("the child environment carries PEERS_TEST_DIAL_PROXY=%q (set=%t), want %q", got, ok, dialSocket)
	}
	s.stop(t)

	for _, path := range []string{socket, dialSocket} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s still present after shutdown: %v", path, err)
		}
	}
}

// TestServeDialProxyFlagOverridesEnv checks that --dial-proxy wins over
// E2E_DIAL_PROXY, both for the started proxy and for the children.
func TestServeDialProxyFlagOverridesEnv(t *testing.T) {
	dir := t.TempDir()
	binary := buildE2ENode(t, dir)
	home := mkHome(t, dir)
	socket := socktest.Path(t, "ctl.sock")
	envSocket := socktest.Path(t, "env.sock")
	flagSocket := socktest.Path(t, "flag.sock")

	env := append(os.Environ(), dialProxyEnv+"="+envSocket)
	s := startServe(t, binary, home, socket, env, "--dial-proxy", flagSocket)
	assertDialProxyHanded(t, s.client)
	if got, ok := childDialProxyEnv(t, s.client); !ok || got != flagSocket {
		t.Fatalf("the child environment carries PEERS_TEST_DIAL_PROXY=%q (set=%t), want the flag's %q", got, ok, flagSocket)
	}
	if _, err := os.Stat(envSocket); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the environment's dial proxy socket %s was used instead of the flag: %v", envSocket, err)
	}
	s.stop(t)

	for _, path := range []string{flagSocket, envSocket} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s still present after shutdown: %v", path, err)
		}
	}
}

// TestServeFailsWhenDialProxyCannotStart checks that serve exits non-zero when
// the proxy cannot listen.
func TestServeFailsWhenDialProxyCannotStart(t *testing.T) {
	dir := t.TempDir()
	binary := buildE2ENode(t, dir)
	home := mkHome(t, dir)
	socket := socktest.Path(t, "ctl.sock")
	dialSocket := filepath.Join(dir, "no-such-dir", "dial.sock")

	cmd := exec.Command(binary, "serve", "--ctl", socket, "--home", home, "--bin", binary, "--dial-proxy", dialSocket)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting e2e-node: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("serve exited 0 with an unusable dial proxy socket\n%s", stderr.String())
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		if err := <-done; err != nil {
			t.Logf("serve exited with %v after the kill", err)
		}
		t.Fatalf("serve did not exit after the proxy failed to start\n%s", stderr.String())
	}
	if _, statErr := os.Stat(socket); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("serve answered on the control socket %s after the proxy failed to start: %v", socket, statErr)
	}
}

// TestServeLeavesLiveDialProxySocket checks that a live listener already
// answering on the dial proxy path is not replaced: serve fails and the socket
// stays.
func TestServeLeavesLiveDialProxySocket(t *testing.T) {
	dir := t.TempDir()
	binary := buildE2ENode(t, dir)
	home := filepath.Join(dir, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatalf("creating the account home: %v", err)
	}
	socket := socktest.Path(t, "ctl.sock")
	dialSocket := socktest.Path(t, "dial.sock")

	listener, err := net.Listen("unix", dialSocket)
	if err != nil {
		t.Fatalf("listening on %s: %v", dialSocket, err)
	}
	defer func() { _ = listener.Close() }()

	var stderr bytes.Buffer
	cmd := exec.Command(binary, "serve", "--ctl", socket, "--home", home, "--bin", binary, "--dial-proxy", dialSocket)
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting e2e-node: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("serve replaced a live dial proxy listener\n%s", stderr.String())
		}
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		if err := <-done; err != nil {
			t.Logf("serve exited with %v after the kill", err)
		}
		t.Fatalf("serve kept running on a live dial proxy listener\n%s", stderr.String())
	}
	if _, statErr := os.Stat(dialSocket); statErr != nil {
		t.Fatalf("serve removed the live dial proxy socket %s: %v", dialSocket, statErr)
	}
}
