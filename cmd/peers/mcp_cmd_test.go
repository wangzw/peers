package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// mcpUsageLine is the usage line the command prints for peers mcp. The tests
// spell it
// out instead of reading mcpUsage so that a wrong usage line fails them.
const mcpUsageLine = "usage: peers mcp --agent-type <claude-code|codex|opencode> [--embedded-broker [--persist-dir <absolute path>] [--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]]...]"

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
// process exit 2 with an error naming the value and every supported value.
func TestMCPUnsupportedAgentType(t *testing.T) {
	t.Parallel()

	res := runCLI(t, newSandbox(t), processTimeout, "mcp", "--agent-type", "gemini")
	if res.code != exitUsage {
		t.Fatalf("exit code = %d, want %d (stderr %q)", res.code, exitUsage, res.stderr)
	}
	for _, want := range []string{"gemini", "claude-code", "codex", "opencode"} {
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
			fake := peerstest.Start(t, sock, peerstest.Handlers{})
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
	if len(stub.mcpRunOptions) != 1 || stub.mcpRunOptions[0].AgentType != "claude-code" {
		t.Fatalf("runMCP options = %+v, want agent type claude-code", stub.mcpRunOptions)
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
		runMCP: func(ctx context.Context, _ mcpRunOptions) error {
			<-ctx.Done()
			close(cancelled)
			return nil
		},
	}
	a, _, _ := newMCPApp(stub)

	done := make(chan int, 1)
	go func() {
		done <- a.runClient(ctx, []string{"mcp", "--agent-type", "claude-code"})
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
// error with the usage line first, reported without the value.
func TestMCPRejectsArguments(t *testing.T) {
	cases := []struct {
		args     []string
		wantLast string
		notWant  string
	}{
		{[]string{"prk_UNEXPECTED"}, "peers mcp: unexpected argument at position 1", "prk_UNEXPECTED"},
		{[]string{"--foo=prk_UNKNOWN"}, "peers mcp: unknown option at argument position 1", "prk_UNKNOWN"},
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
		if !strings.HasPrefix(stderr.String(), mcpUsageLine) {
			t.Fatalf("stderr = %q, want the usage before the reason", stderr.String())
		}
		if got := brokerLastLine(stderr.String()); got != tc.wantLast {
			t.Fatalf("last stderr line = %q, want %q", got, tc.wantLast)
		}
		if strings.Contains(stderr.String(), tc.notWant) {
			t.Fatalf("stderr = %q, want it to omit %q", stderr.String(), tc.notWant)
		}
	}
}

// TestMCPFlagSyntaxErrorHidesTheArgument checks that an argument the flag
// package rejects as no option at all is reported by its position, never
// quoted back into the MCP log.
func TestMCPFlagSyntaxErrorHidesTheArgument(t *testing.T) {
	for _, arg := range []string{"--=prk_SECRETVALUE", "-=prk_SECRETVALUE", "---prk_SECRETVALUE"} {
		t.Run(arg, func(t *testing.T) {
			stub := &stubDeps{}
			a, stdout, stderr := newMCPApp(stub)
			args := []string{"--agent-type", "claude-code", arg}

			if got := a.mcpCmd(context.Background(), args); got != exitUsage {
				t.Fatalf("mcpCmd(%q) returned %d, want %d", args, got, exitUsage)
			}
			if stub.mcpCalls != 0 {
				t.Fatalf("mcpCmd(%q) called runMCP %d times, want 0", args, stub.mcpCalls)
			}
			if want := mcpUsageLine + "\npeers mcp: invalid option syntax at argument position 3\n"; stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

// TestMCPUndeclaredOptionHidesTheName checks that an option the command does
// not declare is reported by its argument position, never by the name typed,
// which could be a secret mistyped as an option.
func TestMCPUndeclaredOptionHidesTheName(t *testing.T) {
	for _, arg := range []string{"--prk_SECRET", "-prk_SECRET", "--prk_SECRET=v"} {
		t.Run(arg, func(t *testing.T) {
			stub := &stubDeps{}
			a, stdout, stderr := newMCPApp(stub)
			args := []string{"--agent-type", "claude-code", arg}

			if got := a.mcpCmd(context.Background(), args); got != exitUsage {
				t.Fatalf("mcpCmd(%q) returned %d, want %d", args, got, exitUsage)
			}
			if stub.mcpCalls != 0 {
				t.Fatalf("mcpCmd(%q) called runMCP %d times, want 0", args, stub.mcpCalls)
			}
			if want := mcpUsageLine + "\npeers mcp: unknown option at argument position 3\n"; stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
			if strings.Contains(stderr.String(), "prk_SECRET") {
				t.Fatalf("stderr = %q, want it to omit the option name", stderr.String())
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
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
		if want := mcpUsageLine + "\n"; stdout.String() != want {
			t.Fatalf("stdout = %q, want %q", stdout.String(), want)
		}
		if stderr.Len() != 0 {
			t.Fatalf("stderr = %q, want empty", stderr.String())
		}
	}
}

// TestMCPShortNamesAgentTypes checks that the command's short help names the
// agent types --agent-type accepts.
func TestMCPShortNamesAgentTypes(t *testing.T) {
	a, _, _, _ := newDispatchApp("dev")
	cmd, _, err := a.newRootCommandFor(progname.Client).Find([]string{"mcp"})
	if err != nil {
		t.Fatalf("finding the mcp command: %v", err)
	}
	for _, want := range []string{"--agent-type", "Claude Code", "Codex", "opencode"} {
		if !strings.Contains(cmd.Short, want) {
			t.Errorf("short help %q does not name %q", cmd.Short, want)
		}
	}
}

// TestMCPAcceptsAgentType checks that the space and equals forms of every
// supported --agent-type value start the server.
func TestMCPAcceptsAgentType(t *testing.T) {
	for _, args := range [][]string{
		{"--agent-type", "claude-code"},
		{"--agent-type=claude-code"},
		{"--agent-type", "codex"},
		{"--agent-type=codex"},
		{"--agent-type", "opencode"},
		{"--agent-type=opencode"},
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
	if want := "peers mcp: --agent-type is required; supported values: claude-code, codex, opencode\n"; stderr.String() != want {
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
	for _, value := range []string{"gemini", "Claude-Code"} {
		t.Run(value, func(t *testing.T) {
			stub := &stubDeps{}
			a, stdout, stderr := newMCPApp(stub)

			if got := a.mcpCmd(context.Background(), []string{"--agent-type", value}); got != exitUsage {
				t.Fatalf("mcpCmd(%q) returned %d, want %d", value, got, exitUsage)
			}
			if want := fmt.Sprintf("peers mcp: unsupported --agent-type %q; supported values: claude-code, codex, opencode\n", value); stderr.String() != want {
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

// TestMCPEmbeddedUsageErrors checks that each embedded Broker misuse exits 2
// with the usage line and one error line naming the option, runs no server, and
// quotes no value.
func TestMCPEmbeddedUsageErrors(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		want        []string
		notWant     []string
		exactStderr string
	}{
		{
			name: "persist-dir without embedded-broker",
			args: []string{"--agent-type", "claude-code", "--persist-dir", "/p"},
			want: []string{"--persist-dir requires --embedded-broker"},
		},
		{
			name: "relay without embedded-broker",
			args: []string{"--agent-type", "claude-code", "--relay", "a=h"},
			want: []string{"--relay requires --embedded-broker"},
		},
		{
			name: "relay with embedded-broker false",
			args: []string{"--agent-type", "claude-code", "--embedded-broker=false", "--relay", "a=h"},
			want: []string{"--relay requires --embedded-broker"},
		},
		{
			name: "relative persist-dir",
			args: []string{"--agent-type", "claude-code", "--embedded-broker", "--persist-dir", "rel"},
			want: []string{"--persist-dir", "absolute"},
		},
		{
			name: "persist-dir twice",
			args: []string{"--agent-type", "claude-code", "--embedded-broker", "--persist-dir", "/a", "--persist-dir", "/b"},
			want: []string{"--persist-dir", "more than once"},
		},
		{
			name: "relay without equals",
			args: []string{"--agent-type", "claude-code", "--embedded-broker", "--relay", "noequals"},
			want: []string{"--relay option 1", "missing"},
		},
		{
			name:    "relay invalid entry name hides the name",
			args:    []string{"--agent-type", "claude-code", "--embedded-broker", "--relay", "Bad=h"},
			want:    []string{"--relay option 1", "invalid entry name"},
			notWant: []string{"Bad"},
		},
		{
			name:    "relay register value hides the value",
			args:    []string{"--agent-type", "claude-code", "--embedded-broker", "--relay", "a=h,register=maybe"},
			want:    []string{"--relay option 1", "register must be true or false"},
			notWant: []string{"maybe"},
		},
		{
			name:        "relay trust_self_signed value hides the value",
			args:        []string{"--agent-type", "claude-code", "--embedded-broker", "--relay", "a=h,trust_self_signed=1"},
			exactStderr: mcpUsageLine + "\npeers mcp: --relay option 1: trust_self_signed must be true or false\n",
		},
		{
			name:    "relay unknown field hides the value",
			args:    []string{"--agent-type", "claude-code", "--embedded-broker", "--relay", "a=h,apikey=prk_SECRETVALUE"},
			want:    []string{"--relay option 1", "unknown field"},
			notWant: []string{"apikey", "prk_SECRETVALUE"},
		},
		{
			name:    "embedded-broker unparsable value hides the value",
			args:    []string{"--embedded-broker=prk_X"},
			want:    []string{"--embedded-broker must be true or false"},
			notWant: []string{"prk_X"},
		},
		{
			name:    "unexpected argument hides the value",
			args:    []string{"--agent-type", "claude-code", "--embedded-broker", "--relay", "ci=h", "prk_X"},
			want:    []string{"unexpected argument at position"},
			notWant: []string{"prk_X"},
		},
		{
			name:    "undeclared option hides its name",
			args:    []string{"--agent-type", "claude-code", "--bogus=prk_X"},
			want:    []string{"unknown option at argument position"},
			notWant: []string{"bogus", "prk_X"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubDeps{}
			a, _, stderr := newMCPApp(stub)

			if got := a.mcpCmd(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("mcpCmd(%q) returned %d, want %d (stderr %q)", tc.args, got, exitUsage, stderr.String())
			}
			if stub.mcpCalls != 0 {
				t.Fatalf("mcpCmd(%q) called runMCP %d times, want 0", tc.args, stub.mcpCalls)
			}
			if !strings.HasPrefix(stderr.String(), mcpUsageLine+"\n") {
				t.Fatalf("stderr = %q, want the usage line first", stderr.String())
			}
			for _, want := range tc.want {
				if !strings.Contains(stderr.String(), want) {
					t.Errorf("stderr = %q, want it to contain %q", stderr.String(), want)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(stderr.String(), notWant) {
					t.Errorf("stderr = %q, want it to omit %q", stderr.String(), notWant)
				}
			}
			if tc.exactStderr != "" && stderr.String() != tc.exactStderr {
				t.Errorf("stderr = %q, want exactly %q", stderr.String(), tc.exactStderr)
			}
		})
	}
}

// recordingEmbeddedBroker records its dial and stop into a shared event list.
type recordingEmbeddedBroker struct {
	events *[]string
}

func (b recordingEmbeddedBroker) DialLocal(context.Context) (net.Conn, error) {
	*b.events = append(*b.events, "dial")
	return nil, nil
}

func (b recordingEmbeddedBroker) PairNotice() (string, bool) { return "", false }

func (b recordingEmbeddedBroker) PairPending() (string, bool) { return "", false }

func (b recordingEmbeddedBroker) WaitPairOutcome(context.Context) {}

func (b recordingEmbeddedBroker) Stop() { *b.events = append(*b.events, "stop") }

// TestMCPPersistDirIsNeverSend checks that --persist-dir P reaches the MCP
// server as NeverSend holding P, and that no persistence directory yields none.
func TestMCPPersistDirIsNeverSend(t *testing.T) {
	t.Run("with a persistence directory", func(t *testing.T) {
		stub := &stubDeps{}
		a, _, stderr := newMCPApp(stub)
		if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code", "--embedded-broker", "--persist-dir", "/p"}); got != exitOK {
			t.Fatalf("mcpCmd returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
		}
		if len(stub.mcpRunOptions) != 1 {
			t.Fatalf("runMCP called %d times, want 1", len(stub.mcpRunOptions))
		}
		got := stub.mcpRunOptions[0].NeverSend
		if len(got) != 1 || got[0] != "/p" {
			t.Errorf("NeverSend = %v, want [/p]", got)
		}
	})

	t.Run("without one", func(t *testing.T) {
		stub := &stubDeps{}
		a, _, stderr := newMCPApp(stub)
		if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code", "--embedded-broker"}); got != exitOK {
			t.Fatalf("mcpCmd returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
		}
		if len(stub.mcpRunOptions) != 1 {
			t.Fatalf("runMCP called %d times, want 1", len(stub.mcpRunOptions))
		}
		if got := stub.mcpRunOptions[0].NeverSend; len(got) != 0 {
			t.Errorf("NeverSend = %v, want none", got)
		}
	})
}

// TestMCPWithoutEmbeddedBrokerStartsNoBroker checks that the plain server
// selects a Broker: nothing is started and the dialer handed to the server is
// nil.
func TestMCPWithoutEmbeddedBrokerStartsNoBroker(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
	)
	t.Setenv("PEERS_PAIR_ADDRESS", address)
	t.Setenv("PEERS_PAIR_KEY", key)
	stub := &stubDeps{}
	a, _, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code"}); got != exitOK {
		t.Fatalf("mcpCmd returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.startCalls) != 0 {
		t.Fatalf("startEmbedded called %d times, want 0", len(stub.startCalls))
	}
	if len(stub.mcpRunOptions) != 1 {
		t.Fatalf("runMCP called %d times, want 1", len(stub.mcpRunOptions))
	}
	if stub.mcpRunOptions[0].EmbeddedDial != nil {
		t.Fatal("EmbeddedDial is non-nil without --embedded-broker")
	}
	if stub.mcpRunOptions[0].StartupNotice != nil {
		t.Fatal("StartupNotice is non-nil without --embedded-broker")
	}
	if stub.mcpRunOptions[0].StartupPending != nil {
		t.Fatal("StartupPending is non-nil without --embedded-broker")
	}
	if stub.mcpRunOptions[0].StartupWait != nil {
		t.Fatal("StartupWait is non-nil without --embedded-broker")
	}
	for name, want := range map[string]string{"PEERS_PAIR_ADDRESS": address, "PEERS_PAIR_KEY": key} {
		if got, ok := os.LookupEnv(name); !ok || got != want {
			t.Errorf("%s = (%q, %v), want it left set as %q", name, got, ok, want)
		}
	}
}

// TestMCPEmbeddedPairWiring checks that the pairing variables reach the
// embedded Broker as Pair, are removed from the process environment, and that
// the started Broker's PairNotice, PairPending and WaitPairOutcome become the
// server's StartupNotice, StartupPending and StartupWait.
func TestMCPEmbeddedPairWiring(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
	)
	t.Setenv("PEERS_PAIR_ADDRESS", address)
	t.Setenv("PEERS_PAIR_KEY", key)
	const wantNotice = "peers: paired with hostB at 192.0.2.10:17443 from PEERS_PAIR_ADDRESS; Link established, direct."
	const wantPending = "peers: pairing with the Broker at 192.0.2.10:17443 from PEERS_PAIR_ADDRESS is still in progress; its outcome comes with a later tool result"
	type ctxKey struct{}
	var waitedCtx context.Context
	embedded := &stubEmbeddedBroker{
		notice:  func() (string, bool) { return wantNotice, true },
		pending: func() (string, bool) { return wantPending, true },
		wait:    func(ctx context.Context) { waitedCtx = ctx },
	}
	stub := &stubDeps{}
	stub.startEmbedded = func(context.Context, broker.EmbeddedOptions) mcpEmbeddedBroker {
		return embedded
	}
	a, _, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code", "--embedded-broker"}); got != exitOK {
		t.Fatalf("mcpCmd returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	for _, name := range []string{"PEERS_PAIR_ADDRESS", "PEERS_PAIR_KEY"} {
		if _, ok := os.LookupEnv(name); ok {
			t.Errorf("%s was not removed from the process environment", name)
		}
	}
	if len(stub.startCalls) != 1 {
		t.Fatalf("startEmbedded called %d times, want 1", len(stub.startCalls))
	}
	want := broker.EmbeddedPair{Address: address, Key: key}
	if got := stub.startCalls[0].Pair; got == nil || *got != want {
		t.Errorf("EmbeddedOptions.Pair = %+v, want %+v", got, want)
	}
	if len(stub.mcpRunOptions) != 1 {
		t.Fatalf("runMCP called %d times, want 1", len(stub.mcpRunOptions))
	}
	notice := stub.mcpRunOptions[0].StartupNotice
	if notice == nil {
		t.Fatal("StartupNotice = nil, want the embedded Broker's PairNotice")
	}
	if text, ok := notice(); !ok || text != wantNotice {
		t.Errorf("StartupNotice() = (%q, %v), want (%q, true)", text, ok, wantNotice)
	}
	pending := stub.mcpRunOptions[0].StartupPending
	if pending == nil {
		t.Fatal("StartupPending = nil, want the embedded Broker's PairPending")
	}
	if text, pendingNow := pending(); !pendingNow || text != wantPending {
		t.Errorf("StartupPending() = (%q, %v), want (%q, true)", text, pendingNow, wantPending)
	}
	wait := stub.mcpRunOptions[0].StartupWait
	if wait == nil {
		t.Fatal("StartupWait = nil, want the embedded Broker's WaitPairOutcome")
	}
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
	wait(ctx)
	if waitedCtx != ctx {
		t.Error("StartupWait did not reach the embedded Broker's WaitPairOutcome with its context")
	}
}

// TestMCPEmbeddedPairProblemReachesStart checks that an incomplete pairing
// variable pair becomes a Problem rather than a usage error, and that neither
// standard error nor the pairing value carries the key.
func TestMCPEmbeddedPairProblemReachesStart(t *testing.T) {
	const key = "K7QF-2M9X-HT4C-PWZ3"
	t.Setenv("PEERS_PAIR_KEY", key)
	stub := &stubDeps{}
	a, stdout, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code", "--embedded-broker"}); got != exitOK {
		t.Fatalf("mcpCmd returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.startCalls) != 1 {
		t.Fatalf("startEmbedded called %d times, want 1", len(stub.startCalls))
	}
	want := broker.EmbeddedPair{Problem: "PEERS_PAIR_ADDRESS is not set"}
	if got := stub.startCalls[0].Pair; got == nil || *got != want {
		t.Errorf("EmbeddedOptions.Pair = %+v, want %+v", got, want)
	}
	if strings.Contains(stderr.String(), key) || strings.Contains(stdout.String(), key) {
		t.Errorf("output carries the pairing key: stdout %q, stderr %q", stdout.String(), stderr.String())
	}
}

// TestMCPPairKeyNotInUsageError checks that a usage error after reading the
// pairing variables does not print the key to standard error or standard
// output.
func TestMCPPairKeyNotInUsageError(t *testing.T) {
	const key = "K7QF-2M9X-HT4C-PWZ3"
	t.Setenv("PEERS_PAIR_ADDRESS", "192.0.2.10:17443")
	t.Setenv("PEERS_PAIR_KEY", key)
	stub := &stubDeps{}
	a, stdout, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "gemini", "--embedded-broker"}); got != exitUsage {
		t.Fatalf("mcpCmd returned %d, want %d", got, exitUsage)
	}
	if stderr.Len() == 0 {
		t.Fatal("stderr is empty, want the usage error")
	}
	if strings.Contains(stderr.String(), key) || strings.Contains(stdout.String(), key) {
		t.Errorf("output carries the pairing key: stdout %q, stderr %q", stdout.String(), stderr.String())
	}
}

// TestMCPEmbeddedBrokerLifecycle checks that the Broker starts before the
// server runs, the server gets the Broker's dialer, and the Broker stops after
// the server returns.
func TestMCPEmbeddedBrokerLifecycle(t *testing.T) {
	var events []string
	stub := &stubDeps{}
	stub.startEmbedded = func(context.Context, broker.EmbeddedOptions) mcpEmbeddedBroker {
		events = append(events, "start")
		return recordingEmbeddedBroker{events: &events}
	}
	stub.runMCP = func(ctx context.Context, o mcpRunOptions) error {
		events = append(events, "run")
		if o.EmbeddedDial == nil {
			t.Fatal("EmbeddedDial is nil with --embedded-broker")
		}
		if _, err := o.EmbeddedDial(ctx); err != nil {
			t.Fatalf("EmbeddedDial: %v", err)
		}
		return nil
	}
	a, _, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code", "--embedded-broker"}); got != exitOK {
		t.Fatalf("mcpCmd returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	want := []string{"start", "run", "dial", "stop"}
	if len(events) != len(want) {
		t.Fatalf("events = %q, want %q", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("events = %q, want %q", events, want)
		}
	}
}

// TestMCPEmbeddedBrokerStopsAfterRunError checks that the Broker is stopped
// after a failing server run and the failure still exits 1.
func TestMCPEmbeddedBrokerStopsAfterRunError(t *testing.T) {
	embedded := &stubEmbeddedBroker{}
	stub := &stubDeps{mcpErr: errors.New("boom")}
	stub.startEmbedded = func(context.Context, broker.EmbeddedOptions) mcpEmbeddedBroker {
		return embedded
	}
	a, _, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code", "--embedded-broker"}); got != exitFailure {
		t.Fatalf("mcpCmd returned %d, want %d", got, exitFailure)
	}
	if !embedded.stopped {
		t.Fatal("the embedded Broker was not stopped after a failing run")
	}
	if want := "peers mcp: boom\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestMCPEmbeddedBrokerProtocolVersions checks that the same local protocol
// version goes to the embedded Broker and the MCP server, with the command's
// version.
func TestMCPEmbeddedBrokerProtocolVersions(t *testing.T) {
	stub := &stubDeps{protocolVersions: func() (uint32, uint32) { return 7, 9 }}
	a, _, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code", "--embedded-broker"}); got != exitOK {
		t.Fatalf("mcpCmd returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.startCalls) != 1 {
		t.Fatalf("startEmbedded called %d times, want 1", len(stub.startCalls))
	}
	start := stub.startCalls[0]
	if start.LocalProtocolVersion != 7 || start.LinkProtocolVersion != 9 {
		t.Errorf("startEmbedded protocol versions = (%d, %d), want (7, 9)", start.LocalProtocolVersion, start.LinkProtocolVersion)
	}
	if start.Version != "test" {
		t.Errorf("startEmbedded Version = %q, want %q", start.Version, "test")
	}
	if len(stub.mcpRunOptions) != 1 || stub.mcpRunOptions[0].LocalProtocolVersion != 7 {
		t.Errorf("runMCP local protocol version = %+v, want 7", stub.mcpRunOptions)
	}
}

// TestMCPEmbeddedBrokerPassesLookupEnv checks that an empty relay API key
// variable reaches the embedded Broker through LookupEnv rather than failing
// as a usage error, and that the entry names its variable with no key value.
func TestMCPEmbeddedBrokerPassesLookupEnv(t *testing.T) {
	variable := config.RelayKeyVariable("ci")
	t.Setenv(variable, "")
	stub := &stubDeps{}
	a, _, stderr := newMCPApp(stub)

	if got := a.mcpCmd(context.Background(), []string{"--agent-type", "claude-code", "--embedded-broker", "--relay", "ci=relay.example"}); got != exitOK {
		t.Fatalf("mcpCmd returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.startCalls) != 1 {
		t.Fatalf("startEmbedded called %d times, want 1", len(stub.startCalls))
	}
	start := stub.startCalls[0]
	if start.LookupEnv == nil {
		t.Fatal("EmbeddedOptions.LookupEnv = nil, want the lookup over the read variables")
	}
	if got, ok := start.LookupEnv(variable); got != "" || !ok {
		t.Errorf("LookupEnv(%s) = %q, %v; want an empty value, true", variable, got, ok)
	}
	if len(start.Relays) != 1 || start.Relays[0].APIKeyEnv != variable || start.Relays[0].APIKey != "" {
		t.Errorf("Relays = %+v, want one entry with APIKeyEnv %s and no key", start.Relays, variable)
	}
	if stub.mcpCalls != 1 {
		t.Errorf("runMCP called %d times, want 1", stub.mcpCalls)
	}
}

// TestMCPDeclaredOptionReportedByName checks that a declared option the flag
// package refuses is reported by its own name, so the reader learns which option
// is at fault, while an undeclared option later in the same command line is
// still reported by its argument position.
func TestMCPDeclaredOptionReportedByName(t *testing.T) {
	t.Run("missing-value", func(t *testing.T) {
		stub := &stubDeps{}
		a, stdout, stderr := newMCPApp(stub)
		args := []string{"--agent-type", "claude-code", "--relay"}

		if got := a.mcpCmd(context.Background(), args); got != exitUsage {
			t.Fatalf("mcpCmd(%q) returned %d, want %d", args, got, exitUsage)
		}
		if stub.mcpCalls != 0 {
			t.Fatalf("mcpCmd(%q) called runMCP %d times, want 0", args, stub.mcpCalls)
		}
		if want := mcpUsageLine + "\npeers mcp: flag needs an argument: -relay\n"; stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
		if stdout.Len() != 0 {
			t.Fatalf("stdout = %q, want empty", stdout.String())
		}
	})

	t.Run("declared-then-undeclared", func(t *testing.T) {
		stub := &stubDeps{}
		a, stdout, stderr := newMCPApp(stub)
		args := []string{"--agent-type", "claude-code", "--relay", "x=y", "--prk_S"}

		if got := a.mcpCmd(context.Background(), args); got != exitUsage {
			t.Fatalf("mcpCmd(%q) returned %d, want %d", args, got, exitUsage)
		}
		if stub.mcpCalls != 0 {
			t.Fatalf("mcpCmd(%q) called runMCP %d times, want 0", args, stub.mcpCalls)
		}
		if want := mcpUsageLine + "\npeers mcp: unknown option at argument position 5\n"; stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
		if strings.Contains(stderr.String(), "prk_S") {
			t.Fatalf("stderr = %q, want it to omit the option name", stderr.String())
		}
		if stdout.Len() != 0 {
			t.Fatalf("stdout = %q, want empty", stdout.String())
		}
	})
}
