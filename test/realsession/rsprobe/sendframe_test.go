package main

import (
	"bytes"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

// sendframeListener binds a Unix socket and returns one connection's bytes.
func sendframeListener(t *testing.T) (string, <-chan string) {
	t.Helper()
	socket := filepath.Join(socktest.DirRel(t, "rsprobe-", "inbox.sock"), "inbox.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	got := make(chan string, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			got <- ""
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(conn)
		got <- buf.String()
	}()
	return socket, got
}

// TestSendframePresentsTheTokenWithoutPrintingIt checks that the auth line
// carries the token read from the caller and that neither the token nor any
// other secret reaches the printed result.
func TestSendframePresentsTheTokenWithoutPrintingIt(t *testing.T) {
	socket, got := sendframeListener(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	const token = "0123456789abcdef0123456789abcdef"
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0o600); err != nil {
		t.Fatalf("writing the token file: %v", err)
	}

	var stdout bytes.Buffer
	if err := runSendframe([]string{
		"--socket", socket,
		"--body", "probe-marker",
		"--from-name", "writer-ext",
		"--token-file", tokenFile,
	}, &stdout, strings.NewReader("")); err != nil {
		t.Fatalf("sendframe: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(<-got), "\n")
	if len(lines) != 2 {
		t.Fatalf("the writer sent %d lines, want an auth line then one frame: %q", len(lines), lines)
	}
	if !strings.Contains(lines[0], `"type":"auth"`) || !strings.Contains(lines[0], token) {
		t.Errorf("the first line is not the auth frame carrying the token: %q", lines[0])
	}
	if !strings.Contains(lines[1], "probe-marker") || !strings.Contains(lines[1], "writer-ext") {
		t.Errorf("the second line does not carry the body and sender name: %q", lines[1])
	}

	if strings.Contains(stdout.String(), token) {
		t.Errorf("sendframe printed the token: %q", stdout.String())
	}
	var result sendframeResult
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatalf("decoding the result %q: %v", stdout.String(), err)
	}
	if !result.OK || result.PID != os.Getpid() || result.MsgID == "" {
		t.Errorf("result = %+v, want ok with this process's pid and a message id", result)
	}
}

// TestSendframeNoAuthSendsOneFrame checks that --no-auth sends the frame with
// no auth line.
func TestSendframeNoAuthSendsOneFrame(t *testing.T) {
	socket, got := sendframeListener(t)
	var stdout bytes.Buffer
	if err := runSendframe([]string{
		"--socket", socket,
		"--body", "unverified-marker",
		"--no-auth",
	}, &stdout, strings.NewReader("")); err != nil {
		t.Fatalf("sendframe: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(<-got), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], "unverified-marker") {
		t.Fatalf("the writer sent %q, want one frame with no auth line", lines)
	}
}

// TestSendframeReadsTheTokenFromStdin checks the pipe form a probe uses to keep
// the token off the command line.
func TestSendframeReadsTheTokenFromStdin(t *testing.T) {
	socket, got := sendframeListener(t)
	const token = "fedcba9876543210fedcba9876543210"
	var stdout bytes.Buffer
	if err := runSendframe([]string{
		"--socket", socket,
		"--body", "stdin-marker",
		"--token-stdin",
	}, &stdout, strings.NewReader(token)); err != nil {
		t.Fatalf("sendframe: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(<-got), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], token) {
		t.Fatalf("the writer sent %q, want an auth line carrying the stdin token", lines)
	}
	if strings.Contains(stdout.String(), token) {
		t.Errorf("sendframe printed the token: %q", stdout.String())
	}
}

// TestSendframeWritesThePidFile checks that the pid file lets a probe learn the
// writer's pid when a session's Bash command starts it.
func TestSendframeWritesThePidFile(t *testing.T) {
	socket, got := sendframeListener(t)
	pidFile := filepath.Join(t.TempDir(), "writer.pid")
	var stdout bytes.Buffer
	if err := runSendframe([]string{
		"--socket", socket,
		"--body", "pid-marker",
		"--no-auth",
		"--pid-file", pidFile,
		"--depth", "35",
	}, &stdout, strings.NewReader("")); err != nil {
		t.Fatalf("sendframe: %v", err)
	}
	<-got
	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("reading the pid file: %v", err)
	}
	if want := os.Getpid(); strings.TrimSpace(string(data)) != strconv.Itoa(want) {
		t.Errorf("pid file = %q, want this process's pid %d", strings.TrimSpace(string(data)), want)
	}
	if !strings.Contains(stdout.String(), `"depth":35`) {
		t.Errorf("the result does not record the caller's depth: %q", stdout.String())
	}
}

// TestSendframeWritesThePidFileBeforeAnEmptyToken checks that the pid file is
// written even when the named variable holds no token, so a probe still learns
// which process tried and why the case is unanswered.
func TestSendframeWritesThePidFileBeforeAnEmptyToken(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "writer.pid")
	err := runSendframe([]string{
		"--socket", filepath.Join(socktest.DirRel(t, "rsprobe-", "nobody.sock"), "nobody.sock"),
		"--body", "empty-token-marker",
		"--token-env", "RS_PROBE_ABSENT_TOKEN",
		"--pid-file", pidFile,
	}, &bytes.Buffer{}, strings.NewReader(""))
	if err == nil {
		t.Fatalf("sendframe accepted a missing token")
	}
	data, readErr := os.ReadFile(pidFile)
	if readErr != nil {
		t.Fatalf("reading the pid file: %v", readErr)
	}
	if strings.TrimSpace(string(data)) != strconv.Itoa(os.Getpid()) {
		t.Errorf("pid file = %q, want this process's pid", strings.TrimSpace(string(data)))
	}
}

// TestSendframeRefusesAmbiguousAuth checks that exactly one auth source is
// required, so a probe cannot silently send an unauthenticated frame.
func TestSendframeRefusesAmbiguousAuth(t *testing.T) {
	for _, args := range [][]string{
		{"--socket", "/tmp/x", "--body", "b"},
		{"--socket", "/tmp/x", "--body", "b", "--no-auth", "--token-stdin"},
	} {
		if err := runSendframe(args, &bytes.Buffer{}, strings.NewReader("")); err == nil {
			t.Errorf("sendframe %v was accepted, want a refusal", args)
		}
	}
}
