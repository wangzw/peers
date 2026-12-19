package ctl_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/internal/pathcmp"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestMain turns the test binary into the stand-in programs the control tests
// start, and otherwise runs the tests.
func TestMain(m *testing.M) {
	switch mode := os.Getenv("E2E_NODE_STUB"); mode {
	case "":
		os.Exit(m.Run())
	case "mcp":
		os.Exit(runMCPStub())
	case "broker-fail":
		os.Exit(runBrokerFailStub())
	default:
		fmt.Fprintf(os.Stderr, "ctl stub: unknown mode %q\n", mode)
		os.Exit(2)
	}
}

type stubEchoOut struct {
	Env  map[string]string `json:"env"`
	Cwd  string            `json:"cwd"`
	Args []string          `json:"args"`
}

func runMCPStub() int {
	server := mcp.NewServer(&mcp.Implementation{Name: "ctl-stub", Version: "0"}, nil)
	mcp.AddTool[any, stubEchoOut](
		server,
		&mcp.Tool{Name: "echo_env", Description: "Returns the process arguments, environment and working directory."},
		func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, stubEchoOut, error) {
			env := make(map[string]string)
			for _, entry := range os.Environ() {
				name, value, _ := strings.Cut(entry, "=")
				env[name] = value
			}
			cwd, err := os.Getwd()
			if err != nil {
				return nil, stubEchoOut{}, err
			}
			return nil, stubEchoOut{Env: env, Cwd: cwd, Args: append([]string(nil), os.Args[1:]...)}, nil
		},
	)
	mcp.AddTool[any, any](
		server,
		&mcp.Tool{Name: "fail", Description: "Always returns an error result."},
		func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{
				IsError: true,
				Content: []mcp.Content{&mcp.TextContent{Text: "stub failure"}},
			}, nil, nil
		},
	)
	mcp.AddTool[any, any](
		server,
		&mcp.Tool{Name: "block", Description: "Writes a marker file and blocks until the call is cancelled."},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ any) (*mcp.CallToolResult, any, error) {
			if name := os.Getenv("STUB_SESSION_NAME"); name != "" {
				_, _ = fmt.Fprintf(os.Stderr, "stub block entered for %s\n", name)
			}
			if path := os.Getenv("STUB_BLOCK_MARKER"); path != "" {
				_ = os.WriteFile(path, []byte("blocked"), 0o644)
			}
			<-ctx.Done()
			return nil, nil, ctx.Err()
		},
	)
	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		fmt.Fprintf(os.Stderr, "ctl stub: serving MCP: %v\n", err)
		return 1
	}
	return 0
}

func runBrokerFailStub() int {
	fmt.Fprintln(os.Stderr, `{"time":"2026-01-01T00:00:00Z","level":"INFO","event":"starting"}`)
	fmt.Fprintln(os.Stderr, "peers-broker run: listen address :1 is not available")
	return 4
}

func newTestAgent(t *testing.T) (node.BaseEnv, *ctl.Client) {
	t.Helper()
	env, _, client := newTestAgentWithNode(t)
	return env, client
}

// newTestAgentWithNode is newTestAgent, also returning the agent so a test can
// install state on it.
func newTestAgentWithNode(t *testing.T) (node.BaseEnv, *node.Agent, *ctl.Client) {
	t.Helper()
	return newTestAgentWithExtra(t, nil)
}

// newTestAgentWithExtra is newTestAgentWithNode with extra environment values,
// such as an SSL_CERT_DIR holding the authority of a relay the agent dials.
func newTestAgentWithExtra(t *testing.T, extra map[string]string) (node.BaseEnv, *node.Agent, *ctl.Client) {
	t.Helper()

	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	dir := socktest.Dir(t)

	env := node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: extra}
	tb := node.NewTB("ctl-test", t.TempDir())
	agent := node.NewAgent(tb, env, executable, dir)
	t.Cleanup(func() { closeWithin(t, "the agent", agent.Close) })

	socket := filepath.Join(dir, "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	client := ctl.Dial(socket)
	t.Cleanup(client.Close)
	return env, agent, client
}

// TestCtlSessionRoundTrip starts, calls, renames, reads frames from, lists tools of and ends a session through the control protocol, and checks its tools match a session started directly through the node library.
func TestCtlSessionRoundTrip(t *testing.T) {
	env, client := newTestAgent(t)
	ctx := context.Background()

	stubEnv := map[string]string{"E2E_NODE_STUB": "mcp", "GORACE": "atexit_sleep_ms=0"}
	info, err := client.StartSession(ctx, ctl.SessionStartRequest{
		Name:     "round",
		Mode:     "close-after-read",
		StartMCP: true,
		Env:      stubEnv,
	})
	if err != nil {
		t.Fatalf("starting a session: %v", err)
	}
	if info.ID == "" || info.FakePID <= 0 || info.MCPPID <= 0 {
		t.Fatalf("session info = %+v", info)
	}
	if _, err := os.Stat(info.RecordPath); err != nil {
		t.Errorf("record %s does not exist: %v", info.RecordPath, err)
	}
	if _, err := os.Stat(info.SocketPath); err != nil {
		t.Errorf("inbox socket %s does not exist: %v", info.SocketPath, err)
	}

	result, err := client.Call(ctx, ctl.SessionCallRequest{ID: info.ID, Tool: "echo_env"})
	if err != nil {
		t.Fatalf("calling echo_env: %v", err)
	}
	if result.IsError {
		t.Fatalf("echo_env returned a tool error: %s", result.Text)
	}
	var echo stubEchoOut
	if err := json.Unmarshal(result.Structured, &echo); err != nil {
		t.Fatalf("decoding echo_env: %v", err)
	}
	if echo.Env["HOME"] != env.Home {
		t.Errorf("HOME = %q, want %q", echo.Env["HOME"], env.Home)
	}
	cwdMatches, err := pathcmp.SamePath(echo.Cwd, env.Home)
	if err != nil {
		t.Fatalf("comparing the working directory: %v", err)
	}
	if !cwdMatches {
		t.Errorf("working directory = %q, want %q", echo.Cwd, env.Home)
	}

	if err := client.Fake(ctx, ctl.SessionFakeRequest{ID: info.ID, Op: "rename", Arg: "renamed"}); err != nil {
		t.Fatalf("renaming the session: %v", err)
	}

	frames, err := client.Frames(ctx, ctl.SessionFramesRequest{ID: info.ID})
	if err != nil {
		t.Fatalf("reading frames: %v", err)
	}
	if !frames.OK {
		t.Error("Frames reported OK=false")
	}
	if len(frames.Frames) != 0 {
		t.Errorf("frames = %d, want 0", len(frames.Frames))
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	direct, err := node.StartSession(ctx, t, env, node.MCPCommand{Path: executable, Args: []string{"mcp", "--agent-type", "claude-code"}}, node.SessionSpec{
		Name:      "direct",
		ConfigDir: t.TempDir(),
		StartMCP:  true,
		Env:       stubEnv,
	})
	if err != nil {
		t.Fatalf("starting the direct session: %v", err)
	}
	defer func() { _ = direct.End() }()
	directTools, err := direct.Tools(ctx)
	if err != nil {
		t.Fatalf("listing direct tools: %v", err)
	}
	ctlTools, err := client.Tools(ctx, ctl.SessionIDRequest{ID: info.ID})
	if err != nil {
		t.Fatalf("listing tools through the control protocol: %v", err)
	}
	if !reflect.DeepEqual(directTools, ctlTools.Tools) {
		t.Errorf("tools through ctl = %v, direct = %v", ctlTools.Tools, directTools)
	}

	if err := client.End(ctx, ctl.SessionIDRequest{ID: info.ID}); err != nil {
		t.Fatalf("ending the session: %v", err)
	}
	if _, err := os.Stat(info.RecordPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("record %s still present after End: %v", info.RecordPath, err)
	}
}

// TestCtlMCPStackRoundTrip checks that the control route returns the goroutine
// dump of the blocked session's MCP server process, leaves another session
// answering, and returns a note for a process that already exited or a session
// that does not exist.
func TestCtlMCPStackRoundTrip(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	stubEnv := func(name string) map[string]string {
		return map[string]string{
			"E2E_NODE_STUB":     "mcp",
			"GORACE":            "atexit_sleep_ms=0",
			"STUB_SESSION_NAME": name,
		}
	}
	marker := filepath.Join(t.TempDir(), "blocked")
	blockedEnv := stubEnv("blocked")
	blockedEnv["STUB_BLOCK_MARKER"] = marker
	blocked, err := client.StartSession(ctx, ctl.SessionStartRequest{
		Name:     "blocked",
		Mode:     "close-after-read",
		StartMCP: true,
		Env:      blockedEnv,
	})
	if err != nil {
		t.Fatalf("starting the blocked session: %v", err)
	}
	defer func() { _ = client.End(context.Background(), ctl.SessionIDRequest{ID: blocked.ID}) }()

	idle, err := client.StartSession(ctx, ctl.SessionStartRequest{
		Name:     "idle",
		Mode:     "close-after-read",
		StartMCP: true,
		Env:      stubEnv("idle"),
	})
	if err != nil {
		t.Fatalf("starting the idle session: %v", err)
	}
	defer func() { _ = client.End(context.Background(), ctl.SessionIDRequest{ID: idle.ID}) }()

	callDone := make(chan error, 1)
	go func() {
		_, err := client.Call(ctx, ctl.SessionCallRequest{ID: blocked.ID, Tool: "block", TimeoutMS: 60000})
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

	res, err := client.MCPStack(ctx, ctl.SessionIDRequest{ID: blocked.ID})
	if err != nil {
		t.Fatalf("reading the MCP server stack: %v", err)
	}
	dump := string(res.Data)
	if !strings.Contains(dump, "SIGQUIT: quit") || !strings.Contains(dump, "goroutine ") {
		t.Fatalf("MCPStack returned no goroutine dump:\n%s", dump)
	}
	if !strings.Contains(dump, "stub block entered for blocked") {
		t.Fatalf("the dump does not carry the blocked session's marker:\n%s", dump)
	}
	if strings.Contains(dump, "stub block entered for idle") {
		t.Fatalf("the dump carries the idle session's marker:\n%s", dump)
	}

	result, err := client.Call(ctx, ctl.SessionCallRequest{ID: idle.ID, Tool: "echo_env"})
	if err != nil {
		t.Fatalf("the idle session stopped answering: %v", err)
	}
	if result.IsError {
		t.Fatalf("the idle session returned a tool error: %s", result.Text)
	}

	select {
	case err := <-callDone:
		if err == nil {
			t.Error("the blocked call returned no error after the MCP server exited")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked call did not return after SIGQUIT")
	}

	again, err := client.MCPStack(ctx, ctl.SessionIDRequest{ID: blocked.ID})
	if err != nil {
		t.Fatalf("reading the stack of an exited process: %v", err)
	}
	if !strings.Contains(string(again.Data), "had already exited") {
		t.Fatalf("a second MCPStack on an exited process returned:\n%s", again.Data)
	}

	missing, err := client.MCPStack(ctx, ctl.SessionIDRequest{ID: "no-such-session"})
	if err != nil {
		t.Fatalf("reading the stack of an unknown session: %v", err)
	}
	if note := string(missing.Data); note == "" || !strings.Contains(note, "unknown session") {
		t.Fatalf("MCPStack for an unknown session returned %q, want a note", note)
	}
}

// TestCtlFatalBecomesErrorResponse checks that a fakesession Fatalf becomes a
// failed answer and that the agent keeps serving requests.
func TestCtlFatalBecomesErrorResponse(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	// A regular file cannot become a directory, so binding fails even for root.
	parent := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(parent, []byte("x"), 0o600); err != nil {
		t.Fatalf("creating the blocking file: %v", err)
	}
	_, err := client.StartSession(ctx, ctl.SessionStartRequest{
		Name:       "bad-bind",
		ConfigDir:  t.TempDir(),
		SocketPath: filepath.Join(parent, "inbox.sock"),
	})
	if err == nil {
		t.Fatal("StartSession succeeded with an unbindable socket path")
	}
	if !strings.Contains(err.Error(), "fakesession: binding") {
		t.Fatalf("error = %q, want it to contain %q", err, "fakesession: binding")
	}

	if _, err := client.Tools(ctx, ctl.SessionIDRequest{ID: "s1"}); err == nil {
		t.Fatal("the agent stopped answering after a FatalError")
	}
}

// TestCtlBrokerStartFailureIsResult checks that a Broker that exits before
// becoming ready is a product result, not a failed request.
func TestCtlBrokerStartFailureIsResult(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	result, err := client.StartBroker(ctx, ctl.BrokerStartRequest{
		Env:     map[string]string{"E2E_NODE_STUB": "broker-fail"},
		BoundMS: 5000,
	})
	if err != nil {
		t.Fatalf("StartBroker returned an error: %v", err)
	}
	if result.Running {
		t.Error("Running = true, want false")
	}
	if result.ExitCode != 4 {
		t.Errorf("exit code = %d, want 4", result.ExitCode)
	}
	if want := "listen address :1 is not available"; result.StderrLast != want {
		t.Errorf("stderr last line = %q, want %q", result.StderrLast, want)
	}
}

// TestCtlConnWriteRoundTrip checks that the conn_write route delivers the bytes
// on a connection conn_open opened.
func TestCtlConnWriteRoundTrip(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on a loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()

	received := make(chan []byte, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			received <- nil
			return
		}
		defer func() { _ = conn.Close() }()
		buf := make([]byte, 5)
		if _, err := io.ReadFull(conn, buf); err != nil {
			received <- nil
			return
		}
		received <- buf
	}()

	opened, err := client.OpenConn(ctx, ctl.ConnOpenRequest{Addr: listener.Addr().String()})
	if err != nil {
		t.Fatalf("opening a connection: %v", err)
	}
	if _, err := client.WriteConn(ctx, ctl.ConnWriteRequest{ID: opened.ID, Data: []byte("hello")}); err != nil {
		t.Fatalf("writing on connection %s: %v", opened.ID, err)
	}
	select {
	case got := <-received:
		if string(got) != "hello" {
			t.Fatalf("the peer received %q, want %q", got, "hello")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the peer did not receive the written bytes")
	}
}

// TestCtlConnClosed checks that conn_closed reports false while the peer keeps
// the connection open and true once the peer closes it.
func TestCtlConnClosed(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on a loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			accepted <- nil
			return
		}
		accepted <- conn
	}()

	opened, err := client.OpenConn(ctx, ctl.ConnOpenRequest{Addr: listener.Addr().String()})
	if err != nil {
		t.Fatalf("opening a connection: %v", err)
	}
	peer := <-accepted
	if peer == nil {
		t.Fatal("the listener accepted no connection")
	}
	defer func() { _ = peer.Close() }()

	closed, err := client.ConnClosed(ctx, ctl.ConnAliveRequest(opened))
	if err != nil {
		t.Fatalf("checking whether connection %s closed: %v", opened.ID, err)
	}
	if closed.Closed {
		t.Fatal("ConnClosed reported an open connection as closed")
	}
	if err := peer.Close(); err != nil {
		t.Fatalf("closing the peer: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		closed, err = client.ConnClosed(ctx, ctl.ConnAliveRequest(opened))
		if err != nil {
			t.Fatalf("checking whether connection %s closed: %v", opened.ID, err)
		}
		if closed.Closed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("ConnClosed stayed false after the peer closed the connection")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestCtlFilePathConfined checks that the file endpoints refuse paths outside
// the account home and /tmp, and work inside it.
func TestCtlFilePathConfined(t *testing.T) {
	env, client := newTestAgent(t)
	ctx := context.Background()

	if _, err := client.ReadFile(ctx, ctl.FileReadRequest{Path: "/etc/passwd"}); err == nil {
		t.Fatal("ReadFile accepted /etc/passwd")
	}

	path := filepath.Join(env.Home, "sub", "value.txt")
	if err := client.WriteFile(ctx, ctl.FileWriteRequest{Path: path, Data: []byte("hello"), Mode: 0o600}); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	read, err := client.ReadFile(ctx, ctl.FileReadRequest{Path: path})
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if string(read.Data) != "hello" {
		t.Errorf("data = %q, want %q", read.Data, "hello")
	}
	listed, err := client.ListFiles(ctx, ctl.FileListRequest{Path: filepath.Dir(path)})
	if err != nil {
		t.Fatalf("listing %s: %v", filepath.Dir(path), err)
	}
	if !slices.Contains(listed.Names, "value.txt") {
		t.Errorf("names = %v, want value.txt", listed.Names)
	}
}

// TestCtlSessionExtraMCPArgs checks that the control protocol carries extra MCP
// arguments to the session's MCP server, after its base arguments, including
// when Path overrides the binary.
func TestCtlSessionExtraMCPArgs(t *testing.T) {
	_, agent, client := newTestAgentWithNode(t)
	agent.SetRelease("v0.6.3")
	ctx := context.Background()

	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	extras := []string{"--embedded-broker", "--relay", "r1=relay1:443"}
	stubEnv := map[string]string{"E2E_NODE_STUB": "mcp", "GORACE": "atexit_sleep_ms=0"}

	for _, tc := range []struct {
		name string
		path string
		want []string
	}{
		{name: "node binary", want: append([]string{"mcp"}, extras...)},
		{name: "path override", path: executable, want: append([]string{"mcp", "--agent-type", "claude-code"}, extras...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info, err := client.StartSession(ctx, ctl.SessionStartRequest{
				Name:         tc.name,
				Mode:         "close-after-read",
				Path:         tc.path,
				StartMCP:     true,
				Env:          stubEnv,
				ExtraMCPArgs: extras,
			})
			if err != nil {
				t.Fatalf("starting a session: %v", err)
			}
			defer func() { _ = client.End(context.Background(), ctl.SessionIDRequest{ID: info.ID}) }()

			result, err := client.Call(ctx, ctl.SessionCallRequest{ID: info.ID, Tool: "echo_env"})
			if err != nil {
				t.Fatalf("calling echo_env: %v", err)
			}
			if result.IsError {
				t.Fatalf("echo_env returned a tool error: %s", result.Text)
			}
			var echo stubEchoOut
			if err := json.Unmarshal(result.Structured, &echo); err != nil {
				t.Fatalf("decoding echo_env: %v", err)
			}
			if !slices.Equal(echo.Args, tc.want) {
				t.Errorf("stub arguments = %v, want %v", echo.Args, tc.want)
			}
		})
	}
}

// TestCtlDeadlineNamesTheStage checks that a control request that reaches its
// deadline reports whether the client had connected, written the request, or was
// waiting for the answer, so a lost call names where it stopped.
func TestCtlDeadlineNamesTheStage(t *testing.T) {
	socket := filepath.Join(socktest.Dir(t), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	release := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-release // read the request, never answer until the test ends
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		close(release)
		_ = server.Close()
	})
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err = client.Call(ctx, ctl.SessionCallRequest{ID: "s", Tool: "block"})
	if err == nil {
		t.Fatal("Call returned no error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %q does not wrap the deadline", err)
	}
	if !strings.Contains(err.Error(), "written the request and received no answer") {
		t.Fatalf("error %q does not name the stage the client stopped at", err)
	}
}

// TestCtlCallTimeoutNamesTheMCPStage checks that a tool call whose handler runs
// to its bound returns the node's error naming whether the request reached the
// MCP server's standard input, rather than a bare timeout.
func TestCtlCallTimeoutNamesTheMCPStage(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	info, err := client.StartSession(ctx, ctl.SessionStartRequest{
		Name:     "stage",
		Mode:     "close-after-read",
		StartMCP: true,
		Env:      map[string]string{"E2E_NODE_STUB": "mcp", "GORACE": "atexit_sleep_ms=0"},
	})
	if err != nil {
		t.Fatalf("starting a session: %v", err)
	}
	defer func() { _ = client.End(context.Background(), ctl.SessionIDRequest{ID: info.ID}) }()

	// The stub's block tool waits for its call to be cancelled, so the request is
	// written and no answer arrives before the 300 ms bound.
	if _, err := client.Call(ctx, ctl.SessionCallRequest{ID: info.ID, Tool: "block", TimeoutMS: 300}); err == nil {
		t.Fatal("Call returned no error for a tool that outran its bound")
	} else if !strings.Contains(err.Error(), "reached the MCP server's standard input and no answer arrived before the deadline") {
		t.Fatalf("error %q does not name the MCP stage", err)
	}
}

// TestSessionStartRecordFields checks that the session record fields of a
// start request reach the simulated session's registry record.
func TestSessionStartRecordFields(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	started := time.UnixMilli(1766200000456)
	info, err := client.StartSession(ctx, ctl.SessionStartRequest{
		Name:      "fields",
		PID:       4321,
		SessionID: "sess-ctl",
		StartedAt: started.UnixMilli(),
		JobID:     "job-ctl",
	})
	if err != nil {
		t.Fatalf("starting a session: %v", err)
	}
	defer func() { _ = client.End(ctx, ctl.SessionIDRequest{ID: info.ID}) }()

	record := readControlRecord(t, info.RecordPath)
	if got, want := record["pid"], float64(4321); got != want {
		t.Errorf("record pid = %v, want %v", got, want)
	}
	if got, want := record["sessionId"], "sess-ctl"; got != want {
		t.Errorf("record sessionId = %v, want %v", got, want)
	}
	if got, want := record["startedAt"], float64(started.UnixMilli()); got != want {
		t.Errorf("record startedAt = %v, want %v", got, want)
	}
	if got, want := record["jobId"], "job-ctl"; got != want {
		t.Errorf("record jobId = %v, want %v", got, want)
	}

	plain, err := client.StartSession(ctx, ctl.SessionStartRequest{
		Name:        "plain",
		PID:         4322,
		SessionID:   "sess-plain",
		NoStartedAt: true,
	})
	if err != nil {
		t.Fatalf("starting a plain session: %v", err)
	}
	defer func() { _ = client.End(ctx, ctl.SessionIDRequest{ID: plain.ID}) }()
	plainRecord := readControlRecord(t, plain.RecordPath)
	if _, ok := plainRecord["startedAt"]; ok {
		t.Errorf("record startedAt = %v, want it absent with no_started_at", plainRecord["startedAt"])
	}
}

func readControlRecord(t *testing.T, path string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading record %s: %v", path, err)
	}
	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decoding record %s: %v", path, err)
	}
	return record
}

// TestSessionStartRequestSessionFieldsJSON checks that a request encodes the
// session record fields only when it carries them.
func TestSessionStartRequestSessionFieldsJSON(t *testing.T) {
	empty, err := json.Marshal(ctl.SessionStartRequest{Name: "empty"})
	if err != nil {
		t.Fatalf("encoding a request without session fields: %v", err)
	}
	for _, field := range []string{`"pid"`, `"session_id"`, `"started_at"`, `"no_started_at"`, `"job_id"`} {
		if strings.Contains(string(empty), field) {
			t.Errorf("a request without session fields encodes %s in %s", field, empty)
		}
	}

	with, err := json.Marshal(ctl.SessionStartRequest{
		Name:        "session",
		PID:         4321,
		SessionID:   "sess-ctl",
		StartedAt:   1766200000456,
		NoStartedAt: true,
		JobID:       "job-ctl",
	})
	if err != nil {
		t.Fatalf("encoding a request with session fields: %v", err)
	}
	for _, want := range []string{
		`"pid":4321`,
		`"session_id":"sess-ctl"`,
		`"started_at":1766200000456`,
		`"no_started_at":true`,
		`"job_id":"job-ctl"`,
	} {
		if !strings.Contains(string(with), want) {
			t.Errorf("a request with session fields encodes %s, want %s", with, want)
		}
	}
}

// TestSessionStartRequestExtraMCPArgsJSON checks that a request encodes
// extra_mcp_args only when it carries extra MCP arguments.
func TestSessionStartRequestExtraMCPArgsJSON(t *testing.T) {
	empty, err := json.Marshal(ctl.SessionStartRequest{Name: "no-extras"})
	if err != nil {
		t.Fatalf("encoding a request without extra MCP arguments: %v", err)
	}
	if strings.Contains(string(empty), "extra_mcp_args") {
		t.Errorf("a request without extra MCP arguments encodes %s", empty)
	}

	with, err := json.Marshal(ctl.SessionStartRequest{Name: "extras", ExtraMCPArgs: []string{"--embedded-broker"}})
	if err != nil {
		t.Fatalf("encoding a request with extra MCP arguments: %v", err)
	}
	if !strings.Contains(string(with), `"extra_mcp_args":["--embedded-broker"]`) {
		t.Errorf("a request with extra MCP arguments encodes %s", with)
	}
}
