package harness

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

const chatCallBound = 10 * time.Second

const chatPollInterval = 10 * time.Millisecond

// ChatSpec describes one peers chat process.
type ChatSpec struct {
	// Args follow "peers chat" on the command line, for example
	// {"new", "alice"} or {"resume", "alice", "--json"}.
	Args []string
	// Workdir is the working directory, for example one from Node.Workspace.
	// Empty uses the node's home.
	Workdir string
	// Terminal puts standard input and output on a pseudo-terminal. It is
	// supported on Linux nodes only.
	Terminal bool
	// Env adds to or overrides the node's base environment.
	Env map[string]string
}

// Chat is one long-lived peers chat process whose standard input and output the
// test controls.
type Chat struct {
	name string
	impl chatConn
	pid  int

	mu     sync.Mutex
	cursor int
	waited bool
	exit   int
	stderr string
}

// chatConn is the backend side of a chat process.
type chatConn interface {
	writeLine(line string) error
	writeEnter(line string) error
	lines() []string
	closeInput() error
	signal(sig syscall.Signal) error
	wait(bound time.Duration) (int, string, error)
	kill()
}

// StartChat starts a peers chat process on the node and arranges to end it at
// test cleanup when the test does not wait for it.
func (n *Node) StartChat(t testing.TB, spec ChatSpec) *Chat {
	t.Helper()
	c := n.impl.startChat(t, spec)
	t.Cleanup(c.cleanup)
	return c
}

// WriteLine writes one line to the process's standard input.
func (c *Chat) WriteLine(t testing.TB, line string) {
	t.Helper()
	if err := c.impl.writeLine(line); err != nil {
		t.Fatalf("harness: chat %s: writing a line: %v", c.name, err)
	}
}

// WaitLine waits up to bound for the next standard-output line the match
// accepts and returns it. Earlier lines stay available from Lines.
func (c *Chat) WaitLine(t testing.TB, bound time.Duration, match func(string) bool) string {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		c.mu.Lock()
		lines := c.impl.lines()
		index := c.cursor
		for index < len(lines) {
			if match(lines[index]) {
				line := lines[index]
				c.cursor = index + 1
				c.mu.Unlock()
				return line
			}
			index++
		}
		c.mu.Unlock()

		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("harness: chat %s: no output line matched within %s; lines so far: %q", c.name, bound, c.impl.lines())
			return ""
		}
		pause := chatPollInterval
		if remaining < pause {
			pause = remaining
		}
		time.Sleep(pause)
	}
}

// WriteEnter writes line followed by a carriage return, the key a terminal's
// Enter sends, for a program reading raw terminal input such as the
// interactive text mode.
func (c *Chat) WriteEnter(t testing.TB, line string) {
	t.Helper()
	if err := c.impl.writeEnter(line); err != nil {
		t.Fatalf("harness: chat %s: writing a terminal line: %v", c.name, err)
	}
}

// Lines returns every standard-output line so far.
func (c *Chat) Lines() []string { return c.impl.lines() }

// CloseInput closes the process's standard input.
func (c *Chat) CloseInput(t testing.TB) {
	t.Helper()
	if err := c.impl.closeInput(); err != nil {
		t.Fatalf("harness: chat %s: closing standard input: %v", c.name, err)
	}
}

// Signal sends sig to the process.
func (c *Chat) Signal(t testing.TB, sig syscall.Signal) {
	t.Helper()
	if err := c.impl.signal(sig); err != nil {
		t.Fatalf("harness: chat %s: signalling: %v", c.name, err)
	}
}

// Wait waits up to bound for the process to exit and returns its exit code and
// standard error. A signal that ended the process reports -1.
func (c *Chat) Wait(t testing.TB, bound time.Duration) (exitCode int, stderr string) {
	t.Helper()
	c.mu.Lock()
	if c.waited {
		exit, text := c.exit, c.stderr
		c.mu.Unlock()
		return exit, text
	}
	c.mu.Unlock()

	if bound <= 0 {
		bound = EventTimeout
	}
	exit, text, err := c.impl.wait(bound)
	if err != nil {
		t.Fatalf("harness: chat %s: waiting for exit: %v", c.name, err)
		return 0, ""
	}
	c.mu.Lock()
	c.waited = true
	c.exit = exit
	c.stderr = text
	c.mu.Unlock()
	return exit, text
}

// PID returns the process identifier.
func (c *Chat) PID() int { return c.pid }

func (c *Chat) cleanup() {
	c.mu.Lock()
	waited := c.waited
	c.mu.Unlock()
	if waited {
		return
	}
	c.impl.kill()
}

// localChat drives a chat process started in this test process.
type localChat struct {
	proc *node.ChatProc
}

func (c *localChat) writeLine(line string) error     { return c.proc.WriteLine(line) }
func (c *localChat) writeEnter(line string) error    { return c.proc.WriteEnter(line) }
func (c *localChat) lines() []string                 { return c.proc.Lines() }
func (c *localChat) closeInput() error               { return c.proc.CloseInput() }
func (c *localChat) signal(sig syscall.Signal) error { return c.proc.Signal(sig) }
func (c *localChat) kill()                           { c.proc.Kill() }
func (c *localChat) wait(bound time.Duration) (int, string, error) {
	return c.proc.Wait(bound)
}

// remoteChat drives a chat process running inside a container node through the
// control protocol.
type remoteChat struct {
	id     string
	client *ctl.Client
}

func (c *remoteChat) writeEnter(line string) error {
	return errors.New("harness: writing a carriage-return line is not supported for a chat in a container")
}

func (c *remoteChat) writeLine(line string) error {
	ctx, cancel := context.WithTimeout(context.Background(), chatCallBound)
	defer cancel()
	return c.client.ChatWriteLine(ctx, ctl.ChatWriteRequest{ID: c.id, Line: line})
}

func (c *remoteChat) lines() []string {
	ctx, cancel := context.WithTimeout(context.Background(), chatCallBound)
	defer cancel()
	res, err := c.client.ChatLines(ctx, ctl.ChatIDRequest{ID: c.id})
	if err != nil {
		return nil
	}
	return res.Lines
}

func (c *remoteChat) closeInput() error {
	ctx, cancel := context.WithTimeout(context.Background(), chatCallBound)
	defer cancel()
	return c.client.ChatCloseInput(ctx, ctl.ChatIDRequest{ID: c.id})
}

func (c *remoteChat) signal(sig syscall.Signal) error {
	ctx, cancel := context.WithTimeout(context.Background(), chatCallBound)
	defer cancel()
	return c.client.ChatSignal(ctx, ctl.ChatSignalRequest{ID: c.id, Signal: sigName(sig)})
}

func (c *remoteChat) wait(bound time.Duration) (int, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), bound+chatCallBound)
	defer cancel()
	res, err := c.client.ChatWait(ctx, ctl.ChatWaitRequest{ID: c.id, BoundMS: bound.Milliseconds()})
	if err != nil {
		return -1, "", err
	}
	return res.ExitCode, res.Stderr, nil
}

func (c *remoteChat) kill() {
	ctx, cancel := context.WithTimeout(context.Background(), chatCallBound)
	defer cancel()
	_ = c.client.ChatSignal(ctx, ctl.ChatSignalRequest{ID: c.id, Signal: sigName(syscall.SIGKILL)})
}

// sigName renders a signal the way the control protocol names it.
func sigName(sig syscall.Signal) string { return strconv.Itoa(int(sig)) }
