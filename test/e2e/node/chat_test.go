package node

import (
	"os"
	"os/exec"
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

// TestChatTerminalEnter checks that WriteEnter sends a carriage return, the
// byte a terminal's Enter key sends.
func TestChatTerminalEnter(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	script := writeChatScript(t, "stty raw -echo\nprintf 'READY\r\n'\nhead -c 3 | od -An -tx1\n")

	proc, err := StartChat(chatTestEnv(t), ChatCommand{Path: script}, ChatSpec{Terminal: true})
	if err != nil {
		t.Fatalf("starting the stand-in on a terminal: %v", err)
	}
	defer proc.Kill()

	if _, err := proc.WaitLine(5*time.Second, func(line string) bool { return strings.Contains(line, "READY") }); err != nil {
		t.Fatalf("the stand-in did not enter raw mode: %v", err)
	}
	if err := proc.WriteEnter("hi"); err != nil {
		t.Fatalf("writing a terminal line: %v", err)
	}
	line, err := proc.WaitLine(5*time.Second, func(line string) bool { return strings.Contains(line, "68 69 0d") })
	if err != nil {
		t.Fatalf("the stand-in did not receive the carriage return: %v", err)
	}
	if strings.TrimSpace(line) != "68 69 0d" {
		t.Fatalf("bytes = %q, want 68 69 0d", line)
	}
	if err := proc.CloseInput(); err != nil {
		t.Fatalf("closing standard input: %v", err)
	}
	if _, _, err := proc.Wait(5 * time.Second); err != nil {
		t.Fatalf("waiting for the exit: %v", err)
	}
}

// TestChatCloseInputAfterExit checks that an end of file sent to a terminal
// whose command has exited and closed it is not a failure.
func TestChatCloseInputAfterExit(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	proc, err := StartChat(chatTestEnv(t), ChatCommand{Path: writeChatScript(t, "exit 0\n")}, ChatSpec{Terminal: true})
	if err != nil {
		t.Fatalf("starting the stand-in on a terminal: %v", err)
	}
	defer proc.Kill()
	if _, _, err := proc.Wait(5 * time.Second); err != nil {
		t.Fatalf("waiting for the exit: %v", err)
	}
	if err := proc.CloseInput(); err != nil {
		t.Fatalf("closing the input after the command exited: %v", err)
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

// TestAgentStartProgram checks that the node agent starts an arbitrary program
// and drives its standard input and output like a chat process.
func TestAgentStartProgram(t *testing.T) {
	script := writeChatScript(t, "while IFS= read -r line; do echo \"prog:$line\"; done\n")
	tb := NewTB("program-agent", t.TempDir())
	agent := NewAgent(tb, chatTestEnv(t), writeChatScript(t, "exit 1\n"), t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	info, err := agent.StartProgram(AgentProgramSpec{Path: script, Args: []string{"arg"}})
	if err != nil {
		t.Fatalf("starting the program through the agent: %v", err)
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
		if strings.Contains(strings.Join(lines, "\n"), "prog:hi") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lines through the agent = %q, want prog:hi", lines)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := agent.ChatCloseInput(info.ID); err != nil {
		t.Fatalf("closing input through the agent: %v", err)
	}
	code, stderr, err := agent.ChatWait(info.ID, 5*time.Second)
	if err != nil || code != 0 || stderr != "" {
		t.Fatalf("wait = %d, stderr %q, err %v, want 0 and empty", code, stderr, err)
	}
}

// TestChatWaitDrainsTerminalOutput runs a command whose last line arrives while
// the terminal reader is still copying the line before it, and checks that Wait
// returns the whole output. The reader delay stands in for a loaded machine
// that deschedules the reader while the command exits.
func TestChatWaitDrainsTerminalOutput(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	script := writeChatScript(t, "printf 'ready\\n'; sleep 0.1; printf 'got:secret\\n'; exit 3\n")
	env := chatTestEnv(t)
	cmd := exec.Command(script)
	cmd.Env = env.Build(nil)
	cmd.Dir = env.Home
	cmd.SysProcAttr = &syscall.SysProcAttr{}
	proc, err := startChatCmd(cmd, true, 300*time.Millisecond)
	if err != nil {
		t.Fatalf("starting the stand-in on a terminal: %v", err)
	}
	defer proc.Kill()

	code, _, err := proc.Wait(10 * time.Second)
	if err != nil {
		t.Fatalf("waiting for the exit: %v", err)
	}
	if code != 3 {
		t.Fatalf("exit code = %d, want 3", code)
	}
	output := strings.Join(proc.Lines(), "\n")
	for _, want := range []string{"ready", "got:secret"} {
		if !strings.Contains(output, want) {
			t.Fatalf("Lines() = %q, want it to contain %q", output, want)
		}
	}
}

// TestAgentRunTerminalEchoWait runs a command that writes its prompt before it
// turns echo off, and checks that the agent types the input only after the
// terminal stopped echoing it. The stand-in writes the prompt, waits, turns echo
// off, reads one line and reports its length without printing it.
func TestAgentRunTerminalEchoWait(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	script := writeChatScript(t, "printf 'Relay API key: ' >&2; sleep 0.3; stty -echo; IFS= read -r line; printf 'len:%s\\n' \"${#line}\"\n")
	tb := NewTB("terminal-echo", t.TempDir())
	agent := NewAgent(tb, chatTestEnv(t), script, t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	const key = "prk_secret"
	result, err := agent.RunTerminal(AgentTerminalSpec{
		Prompt:  "Relay API key: ",
		Lines:   []string{key},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("running on the terminal: %v", err)
	}
	if strings.Contains(result.Output, key) {
		t.Fatalf("the terminal echoed the typed input: %q", result.Output)
	}
	if !strings.Contains(result.Output, "len:10") {
		t.Fatalf("terminal output = %q, want the input to arrive as one line", result.Output)
	}
}

// TestAgentRunTerminalEchoWaitFails checks that the run fails when the command
// keeps echo on, so the input would be echoed.
func TestAgentRunTerminalEchoWaitFails(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	script := writeChatScript(t, "printf 'Relay API key: ' >&2; IFS= read -r line; printf 'len:%s\\n' \"${#line}\"\n")
	tb := NewTB("terminal-echo", t.TempDir())
	agent := NewAgent(tb, chatTestEnv(t), script, t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	_, err := agent.RunTerminal(AgentTerminalSpec{
		Prompt:  "Relay API key: ",
		Lines:   []string{"prk_secret"},
		Timeout: 500 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("the run succeeded although the command never turned echo off")
	}
	if !strings.Contains(err.Error(), "did not turn echo off") {
		t.Fatalf("the run failed with %q, want the echo wait's error", err)
	}
}

// TestAgentRunTerminal runs a command through the agent on a pseudo-terminal,
// feeding it a line, and checks the full terminal output and the exit code.
func TestAgentRunTerminal(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	script := writeChatScript(t, "printf 'ready\\n'; IFS= read -r line; printf 'got:%s\\n' \"$line\"; exit 3\n")
	tb := NewTB("terminal-agent", t.TempDir())
	agent := NewAgent(tb, chatTestEnv(t), script, t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	result, err := agent.RunTerminal(AgentTerminalSpec{Lines: []string{"secret"}, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("running on the terminal: %v", err)
	}
	if result.ExitCode != 3 {
		t.Fatalf("exit = %d, want 3: %s", result.ExitCode, result.Output)
	}
	for _, want := range []string{"ready", "got:secret"} {
		if !strings.Contains(result.Output, want) {
			t.Fatalf("terminal output = %q, want it to contain %q", result.Output, want)
		}
	}
}
