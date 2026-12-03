package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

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
