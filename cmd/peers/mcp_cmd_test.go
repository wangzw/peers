package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"github.com/wangzw/peers/internal/testkit/fakesession"
)

type lineResult struct {
	line string
	err  error
}

type mcpProc struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  *os.File
	lines  chan lineResult
	stderr *lockedBuffer

	exited chan struct{}
}

func startMCP(t *testing.T, sb *sandbox) *mcpProc {
	t.Helper()

	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatalf("create stdin pipe: %v", err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		_ = inR.Close()
		_ = inW.Close()
		t.Fatalf("create stdout pipe: %v", err)
	}

	stderr := &lockedBuffer{}
	cmd := exec.Command(testBinary, "mcp", "--agent-type", "claude-code")
	cmd.Env = sb.env()
	cmd.Dir = sb.home
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = stderr
	cmd.WaitDelay = waitDelay

	if err := cmd.Start(); err != nil {
		_ = inR.Close()
		_ = inW.Close()
		_ = outR.Close()
		_ = outW.Close()
		t.Fatalf("start peers mcp: %v", err)
	}
	// The child holds the other ends; close the parent's copies so the reader
	// sees EOF and the writer a broken pipe.
	_ = inR.Close()
	_ = outW.Close()

	p := &mcpProc{
		t:      t,
		cmd:    cmd,
		stdin:  inW,
		lines:  make(chan lineResult, 16),
		stderr: stderr,
		exited: make(chan struct{}),
	}
	go func() {
		reader := bufio.NewReader(outR)
		for {
			line, err := reader.ReadString('\n')
			if line != "" {
				p.lines <- lineResult{line: strings.TrimRight(line, "\r\n")}
			}
			if err != nil {
				p.lines <- lineResult{err: err}
				close(p.lines)
				return
			}
		}
	}()
	go func() {
		_ = cmd.Wait()
		close(p.exited)
	}()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = outR.Close()
		p.killIfRunning()
	})
	return p
}

func (p *mcpProc) writeLine(line string) {
	p.t.Helper()

	if _, err := io.WriteString(p.stdin, line+"\n"); err != nil {
		p.t.Fatalf("write to mcp stdin: %v (stderr: %s)", err, p.stderr.String())
	}
}

func (p *mcpProc) nextLine(timeout time.Duration) string {
	p.t.Helper()

	select {
	case r, ok := <-p.lines:
		if !ok {
			p.t.Fatalf("mcp stdout closed (stderr: %s)", p.stderr.String())
		}
		if r.err != nil {
			p.t.Fatalf("read mcp stdout: %v (stderr: %s)", r.err, p.stderr.String())
		}
		return r.line
	case <-time.After(timeout):
		p.t.Fatalf("no output from mcp within %s (stderr: %s)", timeout, p.stderr.String())
		return ""
	}
}

func (p *mcpProc) initialize() {
	p.t.Helper()

	p.writeLine(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"cmdtest","version":"0"}}}`)
	raw := p.nextLine(processTimeout)
	var msg map[string]any
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		p.t.Fatalf("initialize response is not JSON: %v (line %q)", err, raw)
	}
	if id, ok := msg["id"].(float64); !ok || id != 1 {
		p.t.Fatalf("initialize response id = %v, want 1 (line %q)", msg["id"], raw)
	}
	if _, ok := msg["result"]; !ok {
		p.t.Fatalf("initialize response has no result (line %q)", raw)
	}
}

func (p *mcpProc) signal(sig os.Signal) {
	p.t.Helper()

	if err := p.cmd.Process.Signal(sig); err != nil {
		p.t.Fatalf("signal mcp: %v", err)
	}
}

func (p *mcpProc) wait(timeout time.Duration) int {
	p.t.Helper()

	select {
	case <-p.exited:
	case <-time.After(timeout):
		p.t.Fatalf("mcp did not exit within %s (stderr: %s)", timeout, p.stderr.String())
	}
	return p.cmd.ProcessState.ExitCode()
}

func (p *mcpProc) killIfRunning() {
	select {
	case <-p.exited:
		return
	default:
	}
	_ = p.cmd.Process.Kill()
	<-p.exited
}

// TestMCPUnsupportedAgentType checks that an unsupported --agent-type makes the
// process exit 2 with an error naming the value and the supported values.
func TestMCPUnsupportedAgentType(t *testing.T) {
	t.Parallel()

	res := runCLI(t, newSandbox(t), processTimeout, "mcp", "--agent-type", "opencode")
	if res.code != exitUsage {
		t.Fatalf("exit code = %d, want %d (stderr %q)", res.code, exitUsage, res.stderr)
	}
	for _, want := range []string{"opencode", "claude-code"} {
		if !strings.Contains(res.stderr, want) {
			t.Fatalf("stderr = %q, want it to name %q", res.stderr, want)
		}
	}
	if res.stdout != "" {
		t.Fatalf("stdout = %q, want empty", res.stdout)
	}
}

// TestMCPHandshakeAndSignal checks that the MCP server answers the handshake
// and exits 0 on SIGTERM.
func TestMCPHandshakeAndSignal(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)
	sb.extraEnv = append(sb.extraEnv, "PEERS_TEST_SOCKET="+filepath.Join(sb.root, "none.sock"))

	p := startMCP(t, sb)
	p.initialize()

	p.signal(syscall.SIGTERM)
	if code := p.wait(processTimeout); code != 0 {
		t.Fatalf("exit code after SIGTERM = %d, want 0 (stderr %s)", code, p.stderr.String())
	}
	assertNoBrokerFiles(t, sb.root)
}

// TestMCPSignalClosesRegistration checks that SIGTERM and SIGINT close the
// registration stream and exit 0.
func TestMCPSignalClosesRegistration(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		sig  os.Signal
	}{
		{"SIGTERM", syscall.SIGTERM},
		{"SIGINT", os.Interrupt},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sb := newSandbox(t)
			sock := filepath.Join(sb.root, "x.sock")
			fake := fakelocal.Start(t, sock, fakelocal.Handlers{})
			// The registration opens on the first usable session record, so
			// write the record whose socket the environment names.
			session := fakesession.New(t, fakesession.Options{
				NoBind:     true,
				SocketPath: "/s",
				Name:       "API Worker",
				Status:     "idle",
			})
			sb.extraEnv = append(sb.extraEnv,
				"PEERS_TEST_SOCKET="+sock,
				"CLAUDE_CONFIG_DIR="+session.ConfigDir(),
				"CLAUDE_CODE_MESSAGING_SOCKET=/s",
			)

			p := startMCP(t, sb)
			p.initialize()

			ctx, cancel := context.WithTimeout(context.Background(), processTimeout)
			defer cancel()
			conn, err := fake.NextAgent(ctx)
			if err != nil {
				t.Fatalf("NextAgent: %v (stderr: %s)", err, p.stderr.String())
			}
			if got := conn.First.GetRegistration().GetInboxSocketPath(); got != "/s" {
				t.Fatalf("first RegisterAgent frame inbox socket = %q, want %q", got, "/s")
			}
			if err := conn.Complete("id1", "me@h", false); err != nil {
				t.Fatalf("complete registration: %v", err)
			}

			p.signal(tt.sig)
			if code := p.wait(processTimeout); code != 0 {
				t.Fatalf("exit code after %s = %d, want 0 (stderr %s)", tt.name, code, p.stderr.String())
			}

			select {
			case <-conn.Done():
			case <-time.After(processTimeout):
				t.Fatalf("the Register stream was still open after %s", tt.name)
			}
		})
	}
}

func newMCPApp(s *stubDeps) (*app, *bytes.Buffer, *bytes.Buffer) {
	stdout := new(bytes.Buffer)
	stderr := new(bytes.Buffer)
	return &app{stdout: stdout, stderr: stderr, version: "test", deps: s.deps()}, stdout, stderr
}

// TestMCPWritesNothingToStdout checks that the mcp command runs the server and
// writes nothing to either stream.
func TestMCPWritesNothingToStdout(t *testing.T) {
	stub := &stubDeps{}
	a, stdout, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code"}); got != exitOK {
		t.Fatalf("mcpCmd returned %d, want %d", got, exitOK)
	}
	if stub.mcpCalls != 1 {
		t.Fatalf("runMCP called %d times, want 1", stub.mcpCalls)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestMCPContextCancelledBySignalContext checks that a SIGTERM cancels the mcp
// command's context and the command returns.
func TestMCPContextCancelledBySignalContext(t *testing.T) {
	ctx, stop := newSignalContext(context.Background())
	defer stop()

	cancelled := make(chan struct{})
	stub := &stubDeps{
		runMCP: func(ctx context.Context) error {
			<-ctx.Done()
			close(cancelled)
			return nil
		},
	}
	a, _, _ := newMCPApp(stub)

	done := make(chan int, 1)
	go func() {
		done <- a.run(ctx, []string{"mcp", "--agent-type", "claude-code"})
	}()

	//procsig:allow sends SIGTERM to this test's own process
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM to self: %v", err)
	}

	select {
	case <-cancelled:
	case <-time.After(processTimeout):
		t.Fatalf("runMCP did not observe the context cancellation within %s", processTimeout)
	}
	select {
	case code := <-done:
		if code != exitOK {
			t.Fatalf("run returned %d, want %d", code, exitOK)
		}
	case <-time.After(processTimeout):
		t.Fatalf("run did not return within %s after the context was cancelled", processTimeout)
	}
}

// TestMCPRejectsArguments checks that an argument or unknown flag is a usage
// error with the usage line first.
func TestMCPRejectsArguments(t *testing.T) {
	cases := []struct {
		args     []string
		wantLast string
	}{
		{[]string{"x"}, `peers mcp: unexpected argument "x"`},
		{[]string{"--foo"}, "peers mcp: flag provided but not defined: -foo"},
	}
	for _, tc := range cases {
		stub := &stubDeps{}
		a, _, stderr := newMCPApp(stub)

		if got := a.mcpCmd(context.Background(), tc.args); got != exitUsage {
			t.Fatalf("mcpCmd(%q) returned %d, want %d", tc.args, got, exitUsage)
		}
		if stub.mcpCalls != 0 {
			t.Fatalf("mcpCmd(%q) called runMCP %d times, want 0", tc.args, stub.mcpCalls)
		}
		if !strings.HasPrefix(stderr.String(), mcpUsage) {
			t.Fatalf("stderr = %q, want the usage before the reason", stderr.String())
		}
		if got := brokerLastLine(stderr.String()); got != tc.wantLast {
			t.Fatalf("last stderr line = %q, want %q", got, tc.wantLast)
		}
	}
}

// TestMCPErrorExitsOne checks that a server error writes one line and exits 1.
func TestMCPErrorExitsOne(t *testing.T) {
	stub := &stubDeps{mcpErr: errors.New("boom")}
	a, stdout, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code"}); got != exitFailure {
		t.Fatalf("mcpCmd returned %d, want %d", got, exitFailure)
	}
	if want := "peers mcp: boom\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

// TestMCPHelp checks that -h and --help print the usage and exit 0.
func TestMCPHelp(t *testing.T) {
	for _, flagName := range []string{"-h", "--help"} {
		stub := &stubDeps{}
		a, stdout, stderr := newMCPApp(stub)

		if got := a.mcpCmd(context.Background(), []string{flagName}); got != exitOK {
			t.Fatalf("mcpCmd(%q) returned %d, want %d", flagName, got, exitOK)
		}
		if stub.mcpCalls != 0 {
			t.Fatalf("mcpCmd(%q) called runMCP %d times, want 0", flagName, stub.mcpCalls)
		}
		if want := "usage: peers mcp --agent-type claude-code\n"; stdout.String() != want {
			t.Fatalf("stdout = %q, want %q", stdout.String(), want)
		}
		if stderr.Len() != 0 {
			t.Fatalf("stderr = %q, want empty", stderr.String())
		}
	}
}

// TestMCPAcceptsAgentType checks that the space and equals forms of
// --agent-type claude-code both start the server.
func TestMCPAcceptsAgentType(t *testing.T) {
	for _, args := range [][]string{
		{"--agent-type", "claude-code"},
		{"--agent-type=claude-code"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			stub := &stubDeps{}
			a, stdout, stderr := newMCPApp(stub)

			if got := a.mcpCmd(context.Background(), args); got != exitOK {
				t.Fatalf("mcpCmd(%q) returned %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
			}
			if stub.mcpCalls != 1 {
				t.Fatalf("mcpCmd(%q) called runMCP %d times, want 1", args, stub.mcpCalls)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestMCPRequiresAgentType checks the refusal when --agent-type is missing.
func TestMCPRequiresAgentType(t *testing.T) {
	stub := &stubDeps{}
	a, stdout, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), nil); got != exitUsage {
		t.Fatalf("mcpCmd(nil) returned %d, want %d", got, exitUsage)
	}
	if want := "peers mcp: --agent-type is required; supported values: claude-code\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if stub.mcpCalls != 0 {
		t.Fatalf("runMCP called %d times, want 0", stub.mcpCalls)
	}
}

// TestMCPRejectsUnsupportedAgentType checks the refusal for an unknown or
// differently cased value.
func TestMCPRejectsUnsupportedAgentType(t *testing.T) {
	for _, value := range []string{"opencode", "Claude-Code"} {
		t.Run(value, func(t *testing.T) {
			stub := &stubDeps{}
			a, stdout, stderr := newMCPApp(stub)

			if got := a.mcpCmd(context.Background(), []string{"--agent-type", value}); got != exitUsage {
				t.Fatalf("mcpCmd(%q) returned %d, want %d", value, got, exitUsage)
			}
			if want := fmt.Sprintf("peers mcp: unsupported --agent-type %q; supported values: claude-code\n", value); stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if stub.mcpCalls != 0 {
				t.Fatalf("runMCP called %d times, want 0", stub.mcpCalls)
			}
		})
	}
}
