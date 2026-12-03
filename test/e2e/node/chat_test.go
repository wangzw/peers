package node

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
)

func writeChatScript(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "stand-in")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o700); err != nil {
		t.Fatalf("writing the stand-in program: %v", err)
	}
	return path
}

func chatTestEnv(t *testing.T) BaseEnv {
	t.Helper()
	return BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}
}

// TestChatEchoesLines starts a stand-in through cat and checks its pid, that a
// written line comes back as one ordered line, and that closing the input lets
// it exit.
func TestChatEchoesLines(t *testing.T) {
	proc, err := StartChat(chatTestEnv(t), ChatCommand{Path: "/bin/cat"}, ChatSpec{})
	if err != nil {
		t.Fatalf("starting cat: %v", err)
	}
	defer proc.Kill()
	if proc.PID() <= 1 {
		t.Fatalf("PID() = %d, want a live process", proc.PID())
	}

	if err := proc.WriteLine("hello"); err != nil {
		t.Fatalf("writing a line: %v", err)
	}
	line, err := proc.WaitLine(5*time.Second, func(line string) bool { return line == "hello" })
	if err != nil {
		t.Fatalf("waiting for the echoed line: %v", err)
	}
	if line != "hello" {
		t.Fatalf("line = %q, want %q", line, "hello")
	}
	if err := proc.CloseInput(); err != nil {
		t.Fatalf("closing standard input: %v", err)
	}
	code, stderr, err := proc.Wait(5 * time.Second)
	if err != nil {
		t.Fatalf("waiting for the exit: %v", err)
	}
	if code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	if stderr != "" {
		t.Errorf("stderr = %q, want empty", stderr)
	}
}

// TestChatWaitLineCursor checks that a wait for an earlier line does not match
// a line a previous wait already consumed, and that lines stay in Lines.
func TestChatWaitLineCursor(t *testing.T) {
	proc, err := StartChat(chatTestEnv(t), ChatCommand{Path: "/bin/cat"}, ChatSpec{})
	if err != nil {
		t.Fatalf("starting cat: %v", err)
	}
	defer proc.Kill()

	for _, line := range []string{"one", "two"} {
		if err := proc.WriteLine(line); err != nil {
			t.Fatalf("writing %q: %v", line, err)
		}
		matched, err := proc.WaitLine(5*time.Second, func(got string) bool { return got == line })
		if err != nil || matched != line {
			t.Fatalf("waiting for %q: matched %q, err %v", line, matched, err)
		}
	}
	if _, err := proc.WaitLine(100*time.Millisecond, func(got string) bool { return got == "one" }); err == nil {
		t.Fatal("a later wait matched a line an earlier wait had consumed")
	}
	lines := proc.Lines()
	if len(lines) != 2 || lines[0] != "one" || lines[1] != "two" {
		t.Fatalf("Lines() = %q, want one and two", lines)
	}
}

// TestChatSignal checks that a signal reaches the process and that its exit
// code reports the signal.
func TestChatSignal(t *testing.T) {
	proc, err := StartChat(chatTestEnv(t), ChatCommand{Path: "/bin/sleep"}, ChatSpec{Args: []string{"60"}})
	if err != nil {
		t.Fatalf("starting sleep: %v", err)
	}
	defer proc.Kill()

	if err := proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signalling: %v", err)
	}
	code, _, err := proc.Wait(5 * time.Second)
	if err != nil {
		t.Fatalf("waiting for the exit: %v", err)
	}
	if code != -1 {
		t.Fatalf("exit code = %d, want -1 for a signalled process", code)
	}
}

// TestChatKillReaps checks that Kill ends a running process at cleanup.
func TestChatKillReaps(t *testing.T) {
	proc, err := StartChat(chatTestEnv(t), ChatCommand{Path: "/bin/sleep"}, ChatSpec{Args: []string{"60"}})
	if err != nil {
		t.Fatalf("starting sleep: %v", err)
	}
	pid := proc.PID()
	proc.Kill()
	if procsig.Alive(pid) {
		t.Fatalf("process %d is still alive after Kill", pid)
	}
}

// TestChatTerminal runs a stand-in whose standard input is a pseudo-terminal
// and checks that the terminal is visible to the child, that a line goes
// through it and that closing the input ends it. Pseudo-terminals exist on
// Linux only.
func TestChatTerminal(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	script := writeChatScript(t, "if [ -t 0 ]; then echo TTY; else echo NOTTY; fi\nwhile IFS= read -r line; do echo \"out:$line\"; done\n")

	proc, err := StartChat(chatTestEnv(t), ChatCommand{Path: script}, ChatSpec{Terminal: true})
	if err != nil {
		t.Fatalf("starting the stand-in on a terminal: %v", err)
	}
	defer proc.Kill()

	if _, err := proc.WaitLine(5*time.Second, func(line string) bool { return line == "TTY" }); err != nil {
		t.Fatalf("the child did not see a terminal: %v", err)
	}
	if err := proc.WriteLine("hi"); err != nil {
		t.Fatalf("writing a line: %v", err)
	}
	if _, err := proc.WaitLine(5*time.Second, func(line string) bool { return line == "out:hi" }); err != nil {
		t.Fatalf("waiting for the answer: %v", err)
	}
	if err := proc.CloseInput(); err != nil {
		t.Fatalf("closing standard input: %v", err)
	}
	code, _, err := proc.Wait(5 * time.Second)
	if err != nil {
		t.Fatalf("waiting for the exit: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
}

// TestChatPipesAreNotATerminal checks that the default mode gives the child
// pipes, not a terminal.
func TestChatPipesAreNotATerminal(t *testing.T) {
	script := writeChatScript(t, "if [ -t 0 ]; then echo TTY; else echo NOTTY; fi\nwhile IFS= read -r line; do echo \"out:$line\"; done\n")

	proc, err := StartChat(chatTestEnv(t), ChatCommand{Path: script}, ChatSpec{})
	if err != nil {
		t.Fatalf("starting the stand-in: %v", err)
	}
	defer proc.Kill()

	if _, err := proc.WaitLine(5*time.Second, func(line string) bool { return line == "NOTTY" }); err != nil {
		t.Fatalf("the child saw a terminal on pipes: %v", err)
	}
}

// TestAgentChat drives a chat process through the node agent's methods, the
// path the control protocol uses.
func TestAgentChat(t *testing.T) {
	script := writeChatScript(t, "while IFS= read -r line; do echo \"out:$line\"; done\n")
	tb := NewTB("chat-agent", t.TempDir())
	agent := NewAgent(tb, chatTestEnv(t), script, t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	info, err := agent.StartChat(AgentChatSpec{})
	if err != nil {
		t.Fatalf("starting the chat through the agent: %v", err)
	}
	if info.ID == "" || info.PID <= 1 {
		t.Fatalf("info = %+v, want an identifier and a pid", info)
	}
	if err := agent.ChatWriteLine(info.ID, "hi"); err != nil {
		t.Fatalf("writing a line through the agent: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		lines, err := agent.ChatLines(info.ID)
		if err != nil {
			t.Fatalf("reading lines through the agent: %v", err)
		}
		if strings.Contains(strings.Join(lines, "\n"), "out:hi") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lines through the agent = %q, want out:hi", lines)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := agent.ChatCloseInput(info.ID); err != nil {
		t.Fatalf("closing input through the agent: %v", err)
	}
	code, stderr, err := agent.ChatWait(info.ID, 5*time.Second)
	if err != nil {
		t.Fatalf("waiting through the agent: %v", err)
	}
	if code != 0 || stderr != "" {
		t.Fatalf("exit = %d, stderr = %q, want 0 and empty", code, stderr)
	}
	if _, err := agent.ChatLines("missing"); err == nil {
		t.Fatal("an unknown chat identifier was accepted")
	}
}
