package harness

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

func writeStandIn(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "peers")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o700); err != nil {
		t.Fatalf("writing the stand-in program: %v", err)
	}
	return path
}

func chatHost(t *testing.T, standIn string) *Node {
	t.Helper()
	host := NewLocalHost(t, LocalOptions{Name: "chat"})
	host.impl.(*localNode).bin = standIn
	return host
}

// TestChatLocalLines starts a stand-in through the local backend and checks its
// pid, an ordered line exchange, input close, exit code and standard error.
func TestChatLocalLines(t *testing.T) {
	host := chatHost(t, writeStandIn(t, "echo boot >&2\nwhile IFS= read -r line; do echo \"out:$line\"; done\n"))

	chat := host.StartChat(t, ChatSpec{Args: []string{"new", "alice"}})
	if chat.PID() <= 1 {
		t.Fatalf("PID() = %d, want a live process", chat.PID())
	}
	chat.WriteLine(t, "hello")
	if line := chat.WaitLine(t, 10*time.Second, func(line string) bool { return line == "out:hello" }); line != "out:hello" {
		t.Fatalf("line = %q, want out:hello", line)
	}
	if lines := chat.Lines(); len(lines) == 0 || lines[len(lines)-1] != "out:hello" {
		t.Fatalf("Lines() = %q, want the answer last", lines)
	}
	chat.CloseInput(t)
	code, stderr := chat.Wait(t, 10*time.Second)
	if code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	if !strings.Contains(stderr, "boot") {
		t.Errorf("stderr = %q, want it to contain boot", stderr)
	}
}

// TestChatLocalSignal checks that Signal reaches the process and that Wait
// reports a signalled exit.
func TestChatLocalSignal(t *testing.T) {
	host := chatHost(t, writeStandIn(t, "while :; do read -r _ || :; done\n"))

	chat := host.StartChat(t, ChatSpec{})
	chat.Signal(t, syscall.SIGTERM)
	code, _ := chat.Wait(t, 10*time.Second)
	if code != -1 {
		t.Fatalf("exit code = %d, want -1 for a signalled process", code)
	}
}

// TestChatLocalTerminal checks that a Terminal spec puts the child on a
// pseudo-terminal. Pseudo-terminals exist on Linux only.
func TestChatLocalTerminal(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	host := chatHost(t, writeStandIn(t, "if [ -t 0 ]; then echo TTY; else echo NOTTY; fi\nwhile IFS= read -r line; do echo \"out:$line\"; done\n"))

	chat := host.StartChat(t, ChatSpec{Terminal: true})
	chat.WaitLine(t, 10*time.Second, func(line string) bool { return line == "TTY" })
	chat.WriteLine(t, "hi")
	chat.WaitLine(t, 10*time.Second, func(line string) bool { return line == "out:hi" })
	chat.CloseInput(t)
	if code, _ := chat.Wait(t, 10*time.Second); code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
}

// TestChatLocalWriteEnter checks that Chat.WriteEnter sends a carriage return
// through the local chat path.
func TestChatLocalWriteEnter(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("pseudo-terminals are only available on Linux")
	}
	host := chatHost(t, writeStandIn(t, "stty raw -echo\nprintf 'READY\\r\\n'\nhead -c 3 | od -An -tx1\n"))
	chat := host.StartChat(t, ChatSpec{Terminal: true})
	chat.WaitLine(t, 10*time.Second, func(line string) bool { return strings.Contains(line, "READY") })
	chat.WriteEnter(t, "hi")
	line := chat.WaitLine(t, 10*time.Second, func(line string) bool { return strings.Contains(line, "68 69 0d") })
	if strings.TrimSpace(line) != "68 69 0d" {
		t.Fatalf("bytes = %q, want 68 69 0d", line)
	}
	chat.CloseInput(t)
	if code, stderr := chat.Wait(t, 10*time.Second); code != 0 {
		t.Fatalf("exit code = %d, stderr %q, want 0", code, stderr)
	}
}

// TestChatLocalCleanupKills checks that a chat the test does not wait for is
// killed when its subtest ends.
func TestChatLocalCleanupKills(t *testing.T) {
	host := chatHost(t, writeStandIn(t, "while :; do read -r _ || :; done\n"))

	var pid int
	t.Run("leak", func(t *testing.T) {
		chat := host.StartChat(t, ChatSpec{})
		pid = chat.PID()
	})
	if pid <= 1 {
		t.Fatalf("the subtest did not record a pid")
	}
	if procsig.Alive(pid) {
		t.Fatalf("process %d still runs after the chat's cleanup", pid)
	}
}

// TestChatControlRoundTrip drives a chat process through the control protocol,
// covering the request and response types the remote backend uses.
func TestChatControlRoundTrip(t *testing.T) {
	standIn := writeStandIn(t, "while IFS= read -r line; do echo \"out:$line\"; done\n")
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("chat-ctl", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, standIn, dir)
	t.Cleanup(func() { _ = agent.Close() })

	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)

	ctx := context.Background()
	started, err := client.StartChat(ctx, ctl.ChatStartRequest{Args: []string{"new", "alice"}})
	if err != nil {
		t.Fatalf("starting the chat: %v", err)
	}
	if started.ID == "" || started.PID <= 1 {
		t.Fatalf("start = %+v, want an identifier and a pid", started)
	}
	if err := client.ChatWriteLine(ctx, ctl.ChatWriteRequest{ID: started.ID, Line: "hi"}); err != nil {
		t.Fatalf("writing a line: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		lines, err := client.ChatLines(ctx, ctl.ChatIDRequest{ID: started.ID})
		if err != nil {
			t.Fatalf("reading lines: %v", err)
		}
		if strings.Contains(strings.Join(lines.Lines, "\n"), "out:hi") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lines = %q, want out:hi", lines.Lines)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := client.ChatCloseInput(ctx, ctl.ChatIDRequest{ID: started.ID}); err != nil {
		t.Fatalf("closing input: %v", err)
	}
	waited, err := client.ChatWait(ctx, ctl.ChatWaitRequest{ID: started.ID, BoundMS: 10000})
	if err != nil {
		t.Fatalf("waiting for the exit: %v", err)
	}
	if waited.ExitCode != 0 || waited.Stderr != "" {
		t.Fatalf("wait = %+v, want exit 0 and empty stderr", waited)
	}

	// A second process exercises the signal request and the signalled exit.
	second, err := client.StartChat(ctx, ctl.ChatStartRequest{})
	if err != nil {
		t.Fatalf("starting the second chat: %v", err)
	}
	if err := client.ChatSignal(ctx, ctl.ChatSignalRequest{ID: second.ID, Signal: "SIGTERM"}); err != nil {
		t.Fatalf("signalling the second chat: %v", err)
	}
	killed, err := client.ChatWait(ctx, ctl.ChatWaitRequest{ID: second.ID, BoundMS: 10000})
	if err != nil {
		t.Fatalf("waiting for the second exit: %v", err)
	}
	if killed.ExitCode != -1 {
		t.Fatalf("second exit = %d, want -1", killed.ExitCode)
	}

	// A program started through the control protocol is driven like a chat.
	program, err := client.StartProgram(ctx, ctl.ProgramStartRequest{Path: standIn})
	if err != nil {
		t.Fatalf("starting the program: %v", err)
	}
	if program.ID == "" || program.PID <= 1 {
		t.Fatalf("program start = %+v, want an identifier and a pid", program)
	}
	if err := client.ChatWriteLine(ctx, ctl.ChatWriteRequest{ID: program.ID, Line: "prog"}); err != nil {
		t.Fatalf("writing a line to the program: %v", err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		lines, err := client.ChatLines(ctx, ctl.ChatIDRequest{ID: program.ID})
		if err != nil {
			t.Fatalf("reading program lines: %v", err)
		}
		if strings.Contains(strings.Join(lines.Lines, "\n"), "out:prog") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("program lines = %q, want out:prog", lines.Lines)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := client.ChatCloseInput(ctx, ctl.ChatIDRequest{ID: program.ID}); err != nil {
		t.Fatalf("closing the program input: %v", err)
	}
	if waited, err := client.ChatWait(ctx, ctl.ChatWaitRequest{ID: program.ID, BoundMS: 10000}); err != nil || waited.ExitCode != 0 {
		t.Fatalf("program wait = %+v, err %v, want exit 0", waited, err)
	}

	// The harness's remote backend drives the same control protocol.
	remote := &Node{impl: &remoteNode{t: t, name: "container", client: client}}
	chat := remote.StartChat(t, ChatSpec{Args: []string{"new", "bob"}})
	if chat.PID() <= 1 {
		t.Fatalf("remote PID() = %d, want a live process", chat.PID())
	}
	chat.WriteLine(t, "remote")
	chat.WaitLine(t, 10*time.Second, func(line string) bool { return line == "out:remote" })
	chat.CloseInput(t)
	if code, stderr := chat.Wait(t, 10*time.Second); code != 0 || stderr != "" {
		t.Fatalf("remote wait = %d, stderr %q, want 0 and empty", code, stderr)
	}
	remoteProgram := remote.StartProgram(t, ProgramSpec{Path: standIn})
	if remoteProgram.PID() <= 1 {
		t.Fatalf("remote program PID() = %d, want a live process", remoteProgram.PID())
	}
	remoteProgram.WriteLine(t, "remote-prog")
	remoteProgram.WaitLine(t, 10*time.Second, func(line string) bool { return line == "out:remote-prog" })
	remoteProgram.CloseInput(t)
	if code, stderr := remoteProgram.Wait(t, 10*time.Second); code != 0 || stderr != "" {
		t.Fatalf("remote program wait = %d, stderr %q, want 0 and empty", code, stderr)
	}
}
