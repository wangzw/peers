package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	// authwitnessHoldEnv marks the re-executed test binary as the holder child.
	authwitnessHoldEnv = "RSPROBE_AUTHWITNESS_HOLD"

	authwitnessTestToken  = "0123456789abcdef0123456789abcdef"
	authwitnessOtherToken = "fedcba9876543210fedcba9876543210"
)

// TestAuthwitnessHoldHelper keeps a child process alive, holding the
// environment its parent gave it, for the tests that read /proc.
func TestAuthwitnessHoldHelper(t *testing.T) {
	if os.Getenv(authwitnessHoldEnv) != "1" {
		t.Skip("authwitness holder child only")
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
}

func startAuthwitnessHolder(t *testing.T, token *string) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestAuthwitnessHoldHelper$")
	cmd.Env = authwitnessHolderEnv(token)
	cmd.Stdout = io.Discard
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start holder: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return cmd.Process.Pid
}

func authwitnessHolderEnv(token *string) []string {
	env := make([]string, 0, len(os.Environ())+2)
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, authTokenEnv+"=") || strings.HasPrefix(entry, authwitnessHoldEnv+"=") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env, authwitnessHoldEnv+"=1")
	if token != nil {
		env = append(env, authTokenEnv+"="+*token)
	}
	return env
}

// waitAuthwitnessEnviron waits until the holder has exec'd, so /proc shows the
// environment the parent gave it, then reads the token state. Right after Start
// the child may still carry the parent's environment.
func waitAuthwitnessEnviron(t *testing.T, pid int) (envTokenState, string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
		if err == nil && bytes.Contains(data, []byte(authwitnessHoldEnv+"=1")) {
			return readTokenEnv(pid)
		}
		if time.Now().After(deadline) {
			t.Fatalf("holder %d did not run with the configured environment", pid)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAuthwitnessReadsEnviron checks the present, empty, absent and unreadable
// states of the adapter's initial environment.
func TestAuthwitnessReadsEnviron(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc only on Linux")
	}
	value := authwitnessTestToken
	if state, token := waitAuthwitnessEnviron(t, startAuthwitnessHolder(t, &value)); state != envPresent || token != value {
		t.Fatalf("present: state = %s, token matches = %v", state.label(), token == value)
	}
	empty := ""
	if state, token := waitAuthwitnessEnviron(t, startAuthwitnessHolder(t, &empty)); state != envEmpty || token != "" {
		t.Fatalf("empty: state = %s, token = %q", state.label(), token)
	}
	if state, _ := waitAuthwitnessEnviron(t, startAuthwitnessHolder(t, nil)); state != envAbsent {
		t.Fatalf("absent: state = %s", state.label())
	}
	if state, _ := readTokenEnv(2147483647); state != envUnreadable {
		t.Fatalf("unreadable: state = %s", state.label())
	}
}

// waitAuthwitnessZombie waits until the child has exited and is a zombie the
// test has not reaped yet.
func waitAuthwitnessZombie(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err == nil {
			if i := strings.LastIndexByte(string(data), ')'); i >= 0 && i+2 < len(data) && data[i+1] == ' ' && data[i+2] == 'Z' {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("child %d did not become a zombie", pid)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAuthwitnessReadsExitedChildAsUnreadable checks that an exited, unreaped
// child reads as unreadable, not absent: a zero-byte environment is no evidence
// that the token was absent.
func TestAuthwitnessReadsExitedChildAsUnreadable(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc only on Linux")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAuthwitnessHoldHelper$")
	cmd.Env = authwitnessHolderEnv(nil)
	cmd.Stdout = io.Discard
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	waitAuthwitnessZombie(t, cmd.Process.Pid)
	if state, _ := readTokenEnv(cmd.Process.Pid); state != envUnreadable {
		t.Fatalf("exited child: state = %s, want unreadable", state.label())
	}
}

// TestAuthwitnessReadsEmptyEnvironAsUnreadable checks that a zero-byte
// environment reads as unreadable, not absent: before exec completes,
// /proc/<pid>/environ is empty, and a zero-byte read is no evidence that the
// token was absent.
func TestAuthwitnessReadsEmptyEnvironAsUnreadable(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc only on Linux")
	}
	cmd := exec.Command("/bin/sleep", "30")
	cmd.Env = []string{}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	pid := cmd.Process.Pid
	deadline := time.Now().Add(5 * time.Second)
	for {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
		if err == nil && len(data) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("child %d never read an empty environment", pid)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if state, _ := readTokenEnv(pid); state != envUnreadable {
		t.Fatalf("empty environment: state = %s, want unreadable", state.label())
	}
}

// xxQuote renders s the way strace's -xx renders a string.
func xxQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		_, _ = fmt.Fprintf(&b, `\x%02x`, s[i])
	}
	b.WriteByte('"')
	return b.String()
}

func authwitnessConnectLine(pid, fd int, socket string) string {
	return fmt.Sprintf("%d connect(%d, {sa_family=AF_UNIX, sun_path=%s}, %d) = 0\n",
		pid, fd, xxQuote(socket), len(socket)+1)
}

func authwitnessWriteLine(pid, fd int, data string) string {
	return fmt.Sprintf("%d write(%d, %s, %d) = %d\n", pid, fd, xxQuote(data), len(data), len(data))
}

func authwitnessAuthLine(token string) string {
	return `{"type":"auth","token":"` + token + `"}`
}

func authwitnessFrameLine(marker string) string {
	return `{"msg_id":"m","text":"` + marker + `"}`
}

func authwitnessWriteTrace(t *testing.T, dir, content string) string {
	t.Helper()
	path := filepath.Join(dir, "trace.txt")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write trace: %v", err)
	}
	return path
}

func runAuthwitnessTest(t *testing.T, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	var out, errOut bytes.Buffer
	err := runAuthwitness(args, &out)
	code = report(err, &errOut)
	return out.String(), errOut.String(), code
}

func authwitnessValue(output, key string) string {
	for _, line := range strings.Split(output, "\n") {
		if strings.HasPrefix(line, key+"=") {
			return strings.TrimPrefix(line, key+"=")
		}
	}
	return ""
}

func authwitnessScan(output, dir string) string {
	for _, line := range strings.Split(output, "\n") {
		if strings.HasPrefix(line, "scan "+dir+" ") {
			return strings.TrimPrefix(line, "scan "+dir+" ")
		}
	}
	return ""
}

// TestAuthwitnessAuthResults checks that the auth line before the frame is
// compared with the environment's token and that only the socket's connection
// is examined.
func TestAuthwitnessAuthResults(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc only on Linux")
	}
	token := authwitnessTestToken
	pid := startAuthwitnessHolder(t, &token)
	waitAuthwitnessEnviron(t, pid)
	socket := "/tmp/authwitness-probe.sock"
	marker := "AUTHWITNESS-MARKER"
	auth := authwitnessAuthLine(authwitnessTestToken) + "\n"
	different := authwitnessAuthLine(authwitnessOtherToken) + "\n"
	frame := authwitnessFrameLine(marker) + "\n"

	cases := []struct {
		name  string
		trace string
		want  string
	}{
		{
			name:  "matching token in one write",
			trace: authwitnessConnectLine(101, 4, socket) + authwitnessWriteLine(101, 4, auth+frame),
			want:  "token-matches",
		},
		{
			name:  "another token",
			trace: authwitnessConnectLine(101, 4, socket) + authwitnessWriteLine(101, 4, different+frame),
			want:  "token-differs",
		},
		{
			name:  "no auth line",
			trace: authwitnessConnectLine(101, 4, socket) + authwitnessWriteLine(101, 4, frame),
			want:  "none",
		},
		{
			name:  "marker absent",
			trace: authwitnessConnectLine(101, 4, socket) + authwitnessWriteLine(101, 4, auth+`{"text":"nothing"}`+"\n"),
			want:  "frame-not-found",
		},
		{
			name: "frame on another socket",
			trace: authwitnessConnectLine(101, 4, "/tmp/other.sock") + authwitnessWriteLine(101, 4, frame) +
				authwitnessConnectLine(102, 5, socket) + authwitnessWriteLine(102, 5, authwitnessFrameLine("other")+"\n"),
			want: "frame-not-found",
		},
		{
			name: "frame on another socket beside the matching one",
			trace: authwitnessConnectLine(101, 4, "/tmp/other.sock") + authwitnessWriteLine(101, 4, frame) +
				authwitnessConnectLine(102, 5, socket) + authwitnessWriteLine(102, 5, auth+frame),
			want: "token-matches",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := authwitnessWriteTrace(t, t.TempDir(), tc.trace)
			out, errOut, code := runAuthwitnessTest(t,
				"--trace", path, "--pid", strconv.Itoa(pid), "--socket", socket, "--marker", marker)
			if code != 0 {
				t.Fatalf("code = %d, stderr = %q", code, errOut)
			}
			if got := authwitnessValue(out, "auth"); got != tc.want {
				t.Fatalf("auth = %q, want %q (output %q)", got, tc.want, out)
			}
			if got := authwitnessValue(out, "env_token"); got != "present" {
				t.Fatalf("env_token = %q, want present", got)
			}
			if strings.Contains(out, authwitnessTestToken) || strings.Contains(errOut, authwitnessTestToken) {
				t.Fatalf("the token appears in the output: %q %q", out, errOut)
			}
		})
	}
}

// TestAuthwitnessInterleavedThreads checks that an interrupted write's data is
// joined with its resumed result and ordered beside another thread's line.
func TestAuthwitnessInterleavedThreads(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc only on Linux")
	}
	token := authwitnessTestToken
	pid := startAuthwitnessHolder(t, &token)
	waitAuthwitnessEnviron(t, pid)
	socket := "/tmp/authwitness-interleaved.sock"
	marker := "INTERLEAVED-MARKER"
	auth := authwitnessAuthLine(authwitnessTestToken) + "\n"
	frame := authwitnessFrameLine(marker) + "\n"

	trace := authwitnessConnectLine(100, 4, socket) +
		fmt.Sprintf("100 write(4, %s, %d <unfinished ...>\n", xxQuote(auth), len(auth)) +
		fmt.Sprintf("[pid 200] write(9, %s, 5) = 5\n", xxQuote("noise")) +
		fmt.Sprintf("100 <... write resumed>)            = %d\n", len(auth)) +
		authwitnessWriteLine(100, 4, frame)

	path := authwitnessWriteTrace(t, t.TempDir(), trace)
	out, errOut, code := runAuthwitnessTest(t,
		"--trace", path, "--pid", strconv.Itoa(pid), "--socket", socket, "--marker", marker)
	if code != 0 {
		t.Fatalf("code = %d, stderr = %q", code, errOut)
	}
	if got := authwitnessValue(out, "auth"); got != "token-matches" {
		t.Fatalf("auth = %q, want token-matches (output %q)", got, out)
	}
}

// TestAuthwitnessUnverified checks that an auth line with an unreadable
// environment is reported as unverified.
func TestAuthwitnessUnverified(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc only on Linux")
	}
	socket := "/tmp/authwitness-unverified.sock"
	marker := "UNVERIFIED-MARKER"
	trace := authwitnessConnectLine(101, 4, socket) +
		authwitnessWriteLine(101, 4, authwitnessAuthLine(authwitnessTestToken)+"\n"+authwitnessFrameLine(marker)+"\n")
	path := authwitnessWriteTrace(t, t.TempDir(), trace)

	out, errOut, code := runAuthwitnessTest(t,
		"--trace", path, "--pid", "2147483647", "--socket", socket, "--marker", marker)
	if code != 0 {
		t.Fatalf("code = %d, stderr = %q", code, errOut)
	}
	if got := authwitnessValue(out, "auth"); got != "token-unverified" {
		t.Fatalf("auth = %q, want token-unverified", got)
	}
	if got := authwitnessValue(out, "env_token"); got != "unreadable" {
		t.Fatalf("env_token = %q, want unreadable", got)
	}
}

// TestAuthwitnessScan checks the found and absent scan results and that the
// trace file itself is skipped.
func TestAuthwitnessScan(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc only on Linux")
	}
	token := authwitnessTestToken
	pid := startAuthwitnessHolder(t, &token)
	waitAuthwitnessEnviron(t, pid)
	socket := "/tmp/authwitness-scan.sock"
	marker := "SCAN-MARKER"
	frame := authwitnessFrameLine(marker) + "\n"

	traceDir := t.TempDir()
	// The token is in the trace file as well, which the scan must skip.
	trace := "# " + token + "\n" + authwitnessConnectLine(101, 4, socket) +
		authwitnessWriteLine(101, 4, authwitnessAuthLine(token)+"\n"+frame)
	tracePath := authwitnessWriteTrace(t, traceDir, trace)

	foundDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(foundDir, "evidence.txt"), []byte("before "+token+" after"), 0o600); err != nil {
		t.Fatal(err)
	}
	cleanDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(cleanDir, "clean.txt"), []byte("clean"), 0o600); err != nil {
		t.Fatal(err)
	}

	out, errOut, code := runAuthwitnessTest(t,
		"--trace", tracePath, "--pid", strconv.Itoa(pid), "--socket", socket, "--marker", marker,
		"--scan", foundDir, "--scan", cleanDir, "--scan", traceDir)
	if code != 0 {
		t.Fatalf("code = %d, stderr = %q", code, errOut)
	}
	if got := authwitnessScan(out, foundDir); got != "found" {
		t.Fatalf("scan %s = %q, want found", foundDir, got)
	}
	if got := authwitnessScan(out, cleanDir); got != "absent" {
		t.Fatalf("scan %s = %q, want absent", cleanDir, got)
	}
	if got := authwitnessScan(out, traceDir); got != "absent" {
		t.Fatalf("scan %s = %q, want absent (the trace file is skipped)", traceDir, got)
	}
	if strings.Contains(out, token) || strings.Contains(errOut, token) {
		t.Fatalf("the token appears in the output: %q %q", out, errOut)
	}
}

// TestAuthwitnessUsageErrors checks that a missing or malformed argument exits
// 1 before the system check.
func TestAuthwitnessUsageErrors(t *testing.T) {
	cases := [][]string{
		{},
		{"--trace", "t", "--pid", "1", "--socket", "/tmp/x"},
		{"--trace", "t", "--pid", "0", "--socket", "/tmp/x", "--marker", "m"},
		{"--trace", "t", "--pid", "1", "--socket", "/tmp/x", "--marker", "m", "extra"},
		{"--bogus"},
	}
	for _, args := range cases {
		out, _, code := runAuthwitnessTest(t, args...)
		if code != 1 {
			t.Fatalf("args %q: code = %d, want 1", args, code)
		}
		if out != "" {
			t.Fatalf("args %q: stdout = %q, want nothing", args, out)
		}
	}
}

// TestAuthwitnessNonLinuxExitsTwo checks the system gate on a host that cannot
// read /proc.
func TestAuthwitnessNonLinuxExitsTwo(t *testing.T) {
	if runtime.GOOS == "linux" {
		t.Skip("Linux reads /proc")
	}
	out, errOut, code := runAuthwitnessTest(t,
		"--trace", "/nonexistent", "--pid", "1", "--socket", "/tmp/x", "--marker", "m")
	if code != 2 {
		t.Fatalf("code = %d, want 2 (stderr %q)", code, errOut)
	}
	if out != "" {
		t.Fatalf("stdout = %q, want nothing", out)
	}
}
