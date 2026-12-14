package node

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/testkit/ptytest"
)

// chatReaderBound bounds the wait for the terminal reader to drain after the
// process exits, so a terminal that never reports end of file cannot hang Wait.
const chatReaderBound = 2 * time.Second

// ChatCommand names the program a chat process runs and the arguments that come
// before the chat arguments.
type ChatCommand struct {
	// Path is the program to run.
	Path string
	// Args are the arguments placed before the chat arguments, normally
	// "chat".
	Args []string
}

// ChatSpec describes the chat arguments and the process around them.
type ChatSpec struct {
	// Args follow the command's prefix on the command line, for example
	// {"new", "alice"}.
	Args []string
	// Workdir is the working directory; empty uses the environment's home.
	Workdir string
	// Terminal puts standard input and output on a pseudo-terminal.
	Terminal bool
	// Env adds to or overrides the environment.
	Env map[string]string
}

// ChatProc is one running chat program. Its methods are safe for concurrent
// use.
type ChatProc struct {
	cmd *exec.Cmd
	pid int

	stdin  io.WriteCloser
	master *os.File
	sink   *chatLines
	stderr *chatStderr

	done       chan struct{}
	readerDone chan struct{}
	waitErr    error
	exit       int

	// readerDelay delays the terminal reader before it records each line. Tests
	// set it so a command can exit while the reader still lags behind its output.
	readerDelay time.Duration

	mu       sync.Mutex
	reaped   bool
	cursor   int
	finished bool
	closed   bool

	writeMu       sync.Mutex
	closeInputOne sync.Once
	closeInputErr error
	killOne       sync.Once

	// termMu guards the terminal descriptor and its close, so an echo query
	// never runs on a descriptor another goroutine has closed.
	termMu     sync.Mutex
	masterFD   int
	termClosed bool
}

// StartChat starts a chat program described by command and spec.
func StartChat(env BaseEnv, command ChatCommand, spec ChatSpec) (*ChatProc, error) {
	argv := append(append([]string{}, command.Args...), spec.Args...)
	cmd := exec.Command(command.Path, argv...)
	processEnv, err := env.ProcessEnv(spec.Env)
	if err != nil {
		return nil, err
	}
	cmd.Env = processEnv
	if spec.Workdir != "" {
		cmd.Dir = spec.Workdir
	} else {
		cmd.Dir = env.Home
	}
	return StartChatCmd(cmd, spec.Terminal)
}

// StartChatCmd starts an already built command as a chat process. It keeps the
// caller's SysProcAttr, so a command built with an account credential keeps it.
// The caller closes the returned process with Kill when the test ends.
func StartChatCmd(cmd *exec.Cmd, terminal bool) (*ChatProc, error) {
	return startChatCmd(cmd, terminal, 0)
}

// startChatCmd is StartChatCmd with a delay for the terminal reader, which only
// tests set.
func startChatCmd(cmd *exec.Cmd, terminal bool, readerDelay time.Duration) (*ChatProc, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	setDeathSignal(cmd.SysProcAttr)

	c := &ChatProc{
		sink:        newChatLines(),
		stderr:      &chatStderr{},
		done:        make(chan struct{}),
		readerDone:  make(chan struct{}),
		readerDelay: readerDelay,
	}
	cmd.Stderr = c.stderr

	if terminal {
		master, slave, err := ptytest.Open()
		if err != nil {
			return nil, fmt.Errorf("chat: opening a pseudo-terminal: %w", err)
		}
		cmd.Stdin = slave
		cmd.Stdout = slave
		if err := cmd.Start(); err != nil {
			_ = master.Close()
			_ = slave.Close()
			return nil, fmt.Errorf("chat: starting %s: %w", cmd.Path, err)
		}
		_ = slave.Close()
		c.master = master
		c.masterFD = int(master.Fd())
		c.stdin = master
		go c.readTerminal(master)
	} else {
		stdinR, stdinW, err := os.Pipe()
		if err != nil {
			return nil, fmt.Errorf("chat: creating the standard input pipe: %w", err)
		}
		cmd.Stdin = stdinR
		cmd.Stdout = c.sink
		if err := cmd.Start(); err != nil {
			_ = stdinR.Close()
			_ = stdinW.Close()
			return nil, fmt.Errorf("chat: starting %s: %w", cmd.Path, err)
		}
		_ = stdinR.Close()
		c.stdin = stdinW
		// The exec package copies standard output into the sink itself and Wait
		// returns after that copy completes, so there is nothing else to drain.
		close(c.readerDone)
	}

	c.cmd = cmd
	c.pid = cmd.Process.Pid
	go c.reap()
	return c, nil
}

// PID returns the process identifier.
func (c *ChatProc) PID() int { return c.pid }

// WriteLine writes one line to the process's standard input.
func (c *ChatProc) WriteLine(line string) error {
	return c.writeTerminated(line + "\n")
}

// WriteEnter writes line followed by a carriage return, the byte a terminal's
// Enter key sends, for a program reading raw terminal input.
func (c *ChatProc) WriteEnter(line string) error {
	return c.writeTerminated(line + "\r")
}

// writeTerminated writes one input line with its terminator.
func (c *ChatProc) writeTerminated(text string) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closedInput() {
		return errors.New("chat: standard input is closed")
	}
	if _, err := io.WriteString(c.stdin, text); err != nil {
		return fmt.Errorf("chat: writing to standard input: %w", err)
	}
	return nil
}

// CloseInput closes the process's standard input. On a terminal it sends the
// end-of-file character instead. It is idempotent.
func (c *ChatProc) CloseInput() error {
	c.closeInputOne.Do(func() {
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		if c.master != nil {
			// The process may have exited and closed the terminal before the
			// end of file is written; that needs no input and is not a failure.
			if _, err := c.master.Write([]byte{0x04}); err != nil && !errors.Is(err, os.ErrClosed) {
				c.closeInputErr = fmt.Errorf("chat: sending end of file: %w", err)
			}
		} else if err := c.stdin.Close(); err != nil {
			c.closeInputErr = fmt.Errorf("chat: closing standard input: %w", err)
		}
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
	})
	return c.closeInputErr
}

func (c *ChatProc) closedInput() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// WaitEchoOff waits up to bound for a terminal process to turn echo off, which
// a program that reads a secret at a prompt does after writing the prompt. A
// process without a terminal has no echo, so it returns true at once. It
// returns false when the flag is still on at the end of bound, so a caller that
// must not type the secret into an echoing terminal fails instead.
func (c *ChatProc) WaitEchoOff(bound time.Duration) bool {
	if c.master == nil {
		return true
	}
	deadline := time.Now().Add(bound)
	for {
		c.termMu.Lock()
		closed := c.termClosed
		echo, err := false, error(nil)
		if !closed {
			echo, err = ptytest.EchoEnabled(c.masterFD)
		}
		c.termMu.Unlock()
		if closed {
			return false
		}
		if err == nil && !echo {
			return true
		}
		if !time.Now().Before(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Lines returns every standard-output line the process has written so far.
func (c *ChatProc) Lines() []string { return c.sink.snapshot() }

// WaitLine waits up to bound for the next line the match accepts and returns it.
// Lines before the match stay available from Lines but are not offered to a
// later wait.
func (c *ChatProc) WaitLine(bound time.Duration, match func(string) bool) (string, error) {
	deadline := time.Now().Add(bound)
	for {
		lines := c.sink.snapshot()
		c.mu.Lock()
		index := c.cursor
		for index < len(lines) {
			if match(lines[index]) {
				line := lines[index]
				c.cursor = index + 1
				c.mu.Unlock()
				return line, nil
			}
			index++
		}
		c.mu.Unlock()

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return "", fmt.Errorf("chat: no output line matched within %s", bound)
		}
		select {
		case <-c.sink.changed():
		case <-time.After(remaining):
		}
	}
}

// Signal sends sig to the process unless it has already been reaped.
func (c *ChatProc) Signal(sig syscall.Signal) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reaped {
		return fmt.Errorf("chat: process %d has already exited", c.pid)
	}
	if err := procsig.SendSignal(c.pid, sig); err != nil {
		return fmt.Errorf("chat: signalling process %d: %w", c.pid, err)
	}
	return nil
}

// Wait waits up to bound for the process to exit and returns its exit code and
// standard error. A signal that ended the process reports -1. A second call
// returns the same result.
func (c *ChatProc) Wait(bound time.Duration) (int, string, error) {
	c.mu.Lock()
	if c.finished {
		exit := c.exit
		c.mu.Unlock()
		return exit, c.stderr.String(), nil
	}
	c.mu.Unlock()

	select {
	case <-c.done:
	case <-time.After(bound):
		return -1, c.stderr.String(), fmt.Errorf("chat: process %d did not exit within %s", c.pid, bound)
	}

	c.mu.Lock()
	c.finished = true
	exit := c.exit
	c.mu.Unlock()
	return exit, c.stderr.String(), nil
}

// Kill ends the process if it is still running. It is idempotent and used at
// cleanup for a process the test did not wait for.
func (c *ChatProc) Kill() {
	c.killOne.Do(func() {
		c.mu.Lock()
		reaped := c.reaped
		c.mu.Unlock()
		if reaped {
			return
		}
		_ = procsig.SendSignal(c.pid, syscall.SIGKILL)
		select {
		case <-c.done:
		case <-time.After(chatReaderBound):
		}
	})
}

func (c *ChatProc) reap() {
	c.waitErr = c.cmd.Wait()
	if c.master != nil {
		// Let the reader consume every byte the command wrote before it exited.
		// Closing the master first would discard whatever the reader had not
		// yet taken.
		select {
		case <-c.readerDone:
		case <-time.After(chatReaderBound):
		}
		c.termMu.Lock()
		c.termClosed = true
		_ = c.master.Close()
		c.termMu.Unlock()
	}
	c.mu.Lock()
	c.reaped = true
	c.exit = chatExitCode(c.waitErr)
	c.mu.Unlock()
	close(c.done)
}

func (c *ChatProc) readTerminal(reader io.Reader) {
	defer close(c.readerDone)
	input := bufio.NewReader(reader)
	for {
		line, err := input.ReadString('\n')
		if len(line) > 0 {
			if c.readerDelay > 0 {
				time.Sleep(c.readerDelay)
			}
			_, _ = c.sink.Write([]byte(line))
		}
		if err != nil {
			return
		}
	}
}

func chatExitCode(err error) int {
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exitErr):
		return exitErr.ExitCode()
	default:
		return -1
	}
}

// chatLines collects standard-output lines as they arrive and wakes a waiter
// when a new line is complete.
type chatLines struct {
	mu      sync.Mutex
	lines   []string
	partial string
	ch      chan struct{}
}

func newChatLines() *chatLines {
	return &chatLines{ch: make(chan struct{})}
}

// Write appends complete lines from p. A trailing carriage return is dropped so
// a terminal's output processing does not leak into the line.
func (s *chatLines) Write(p []byte) (int, error) {
	s.mu.Lock()
	s.partial += string(p)
	for {
		index := strings.IndexByte(s.partial, '\n')
		if index < 0 {
			break
		}
		s.lines = append(s.lines, strings.TrimSuffix(s.partial[:index], "\r"))
		s.partial = s.partial[index+1:]
	}
	changed := s.ch
	s.ch = make(chan struct{})
	s.mu.Unlock()
	close(changed)
	return len(p), nil
}

func (s *chatLines) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.lines...)
}

func (s *chatLines) changed() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ch
}

type chatStderr struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *chatStderr) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *chatStderr) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

// StderrText returns what the process has written to standard error so far.
func (c *ChatProc) StderrText() string { return c.stderr.String() }

// AgentChatSpec describes a chat process the node agent starts.
type AgentChatSpec struct {
	// Args follow "chat" on the command line.
	Args []string
	// Workdir is the working directory; empty uses the account home.
	Workdir string
	// Terminal puts standard input and output on a pseudo-terminal.
	Terminal bool
	// Env adds to or overrides the agent's environment.
	Env map[string]string
}

// AgentProgramSpec describes a program the node agent starts, such as a test
// adapter, whose standard input and output the control protocol drives.
type AgentProgramSpec struct {
	// Path is the program to run.
	Path string
	// Args are the program's arguments.
	Args []string
	// Workdir is the working directory; empty uses the account home.
	Workdir string
	// Env adds to or overrides the agent's environment.
	Env map[string]string
}

// AgentChatInfo names a started chat process.
type AgentChatInfo struct {
	// ID is the identifier later chat requests name.
	ID string
	// PID is the process identifier.
	PID int
}

// chatSeq names chat processes across the agents of one process.
var chatSeq atomic.Uint64

// agentChats maps a chat identifier to its process. The identifier is unique
// across the process, so requests from any node agent resolve the process they
// started.
var agentChats sync.Map // map[string]*ChatProc

// StartChat starts a chat process as the node agent's account.
func (a *Agent) StartChat(spec AgentChatSpec) (AgentChatInfo, error) {
	var info AgentChatInfo
	err := Guard(func() { info = a.startChat(spec) })
	if err != nil {
		return AgentChatInfo{}, err
	}
	return info, nil
}

func (a *Agent) startChat(spec AgentChatSpec) AgentChatInfo {
	return a.startProcess(ChatCommand{Path: a.binary, Args: []string{"chat"}}, ChatSpec(spec))
}

// StartProgram starts a program as the node agent's account. Its standard
// input and output are driven through the same methods as a chat process.
func (a *Agent) StartProgram(spec AgentProgramSpec) (AgentChatInfo, error) {
	var info AgentChatInfo
	err := Guard(func() {
		info = a.startProcess(ChatCommand{Path: spec.Path, Args: spec.Args}, ChatSpec{
			Workdir: spec.Workdir,
			Env:     spec.Env,
		})
	})
	if err != nil {
		return AgentChatInfo{}, err
	}
	return info, nil
}

func (a *Agent) startProcess(command ChatCommand, spec ChatSpec) AgentChatInfo {
	proc, err := StartChat(a.env, command, spec)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	id := "c" + strconv.FormatUint(chatSeq.Add(1), 10)
	agentChats.Store(id, proc)
	a.tb.Cleanup(func() {
		agentChats.Delete(id)
		proc.Kill()
	})
	return AgentChatInfo{ID: id, PID: proc.PID()}
}

// AgentTerminalSpec describes one peers command run on a pseudo-terminal.
type AgentTerminalSpec struct {
	// Args follow the peers binary on the command line.
	Args []string
	// Prompt, when non-empty, is waited for in the command's standard error
	// before Lines are written.
	Prompt string
	// Lines are written to the terminal's input, one per line, before the input
	// is closed.
	Lines []string
	// Workdir is the working directory; empty uses the account home.
	Workdir string
	// Env adds to or overrides the agent's environment.
	Env map[string]string
	// Timeout bounds the run; zero uses 30 seconds.
	Timeout time.Duration
}

// AgentTerminalResult is the terminal's full output and the command's exit code.
type AgentTerminalResult struct {
	// ExitCode is the command's exit code; a signal reports -1.
	ExitCode int
	// Output is every line the terminal showed.
	Output string
	// Stderr is the command's standard error, separate from the terminal.
	Stderr string
}

// RunTerminal runs the peers command spec.Args on a pseudo-terminal as this
// account, writes spec.Lines to its input, closes the input, and waits for it
// to exit. It returns the terminal's full output and the exit code.
func (a *Agent) RunTerminal(spec AgentTerminalSpec) (AgentTerminalResult, error) {
	var result AgentTerminalResult
	err := Guard(func() {
		proc, err := StartChat(a.env, ChatCommand{Path: a.binary, Args: spec.Args}, ChatSpec{
			Workdir:  spec.Workdir,
			Terminal: true,
			Env:      spec.Env,
		})
		if err != nil {
			a.tb.Fatalf("node: starting %v on a terminal: %v", spec.Args, err)
		}
		defer proc.Kill()
		bound := spec.Timeout
		if bound <= 0 {
			bound = 30 * time.Second
		}
		if spec.Prompt != "" {
			deadline := time.Now().Add(bound)
			for !strings.Contains(proc.StderrText(), spec.Prompt) {
				if time.Now().After(deadline) {
					a.tb.Fatalf("node: the command did not write the prompt %q: %q", spec.Prompt, proc.StderrText())
				}
				time.Sleep(10 * time.Millisecond)
			}
			// The prompt is written before the command turns echo off, so input
			// written as soon as the prompt appears can still be echoed. Wait for
			// the echo flag to clear before typing anything.
			if !proc.WaitEchoOff(bound) {
				a.tb.Fatalf("node: the command did not turn echo off after its prompt %q", spec.Prompt)
			}
		}
		for _, line := range spec.Lines {
			if err := proc.WriteLine(line); err != nil {
				a.tb.Fatalf("node: writing to the terminal: %v", err)
			}
		}
		if err := proc.CloseInput(); err != nil {
			a.tb.Fatalf("node: closing the terminal input: %v", err)
		}
		exit, stderr, err := proc.Wait(bound)
		if err != nil {
			a.tb.Fatalf("node: waiting for the terminal command: %v", err)
		}
		result = AgentTerminalResult{ExitCode: exit, Output: strings.Join(proc.Lines(), "\n"), Stderr: stderr}
	})
	return result, err
}

// ChatWriteLine writes one line to a chat process's standard input.
func (a *Agent) ChatWriteLine(id, line string) error {
	return Guard(func() {
		proc := a.chatProc(id)
		if err := proc.WriteLine(line); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// ChatLines returns every standard-output line a chat process has written.
func (a *Agent) ChatLines(id string) ([]string, error) {
	var lines []string
	err := Guard(func() { lines = a.chatProc(id).Lines() })
	if err != nil {
		return nil, err
	}
	return lines, nil
}

// ChatCloseInput closes a chat process's standard input.
func (a *Agent) ChatCloseInput(id string) error {
	return Guard(func() {
		if err := a.chatProc(id).CloseInput(); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// ChatSignal sends sig to a chat process.
func (a *Agent) ChatSignal(id string, sig syscall.Signal) error {
	return Guard(func() {
		if err := a.chatProc(id).Signal(sig); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// ChatWait waits up to bound for a chat process to exit and returns its exit
// code and standard error.
func (a *Agent) ChatWait(id string, bound time.Duration) (int, string, error) {
	var (
		exit   int
		stderr string
	)
	err := Guard(func() {
		if bound <= 0 {
			bound = eventTimeout
		}
		code, errText, waitErr := a.chatProc(id).Wait(bound)
		if waitErr != nil {
			a.tb.Fatalf("%v", waitErr)
		}
		exit, stderr = code, errText
	})
	if err != nil {
		return -1, "", err
	}
	return exit, stderr, nil
}

func (a *Agent) chatProc(id string) *ChatProc {
	value, ok := agentChats.Load(id)
	if !ok {
		a.tb.Fatalf("node: unknown chat %q", id)
	}
	return value.(*ChatProc)
}
