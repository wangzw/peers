package main

import (
	"bufio"
	"bytes"
	"encoding/json"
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

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/testkit/socktest"
)

const (
	inboxstubLogEnv = "RSPROBE_INBOXSTUB_LOG"
	inboxstubCtlEnv = "RSPROBE_INBOXSTUB_CTL"
)

// TestInboxstubHelper serves "rsprobe inboxstub" as the child half of the
// tests below, and skips otherwise.
func TestInboxstubHelper(t *testing.T) {
	logPath := os.Getenv(inboxstubLogEnv)
	ctlPath := os.Getenv(inboxstubCtlEnv)
	if logPath == "" || ctlPath == "" {
		t.Skip("inboxstub child process only")
	}
	if err := cmdInboxstub([]string{"--log", logPath, "--ctl", ctlPath}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type inboxstubProcess struct {
	t       *testing.T
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	done    chan error
	logPath string
	outFile *os.File
	errFile *os.File
	outPath string
	errPath string
}

func startInboxstub(t *testing.T, logPath, ctlPath string, env map[string]string) *inboxstubProcess {
	t.Helper()

	cmd := exec.Command(os.Args[0], "-test.run=^TestInboxstubHelper$", "-test.count=1")
	cmd.Env = inboxstubChildEnv(env, logPath, ctlPath)

	dir := t.TempDir()
	outFile, err := os.Create(filepath.Join(dir, "stdout"))
	if err != nil {
		t.Fatalf("creating the stdout file: %v", err)
	}
	errFile, err := os.Create(filepath.Join(dir, "stderr"))
	if err != nil {
		t.Fatalf("creating the stderr file: %v", err)
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}

	p := &inboxstubProcess{
		t:       t,
		cmd:     cmd,
		stdin:   stdin,
		done:    make(chan error, 1),
		logPath: logPath,
		outFile: outFile,
		errFile: errFile,
		outPath: outFile.Name(),
		errPath: errFile.Name(),
	}
	cmd.Stdout = outFile
	cmd.Stderr = errFile

	if err := cmd.Start(); err != nil {
		t.Fatalf("starting inboxstub: %v", err)
	}
	go func() { p.done <- cmd.Wait() }()
	t.Cleanup(p.stop)

	// Wait for the helper's ctl_listen event, which it emits after net.Listen
	// returns, rather than for the socket file: bind creates the file before
	// listen starts accepting, so a dial in that gap is refused. Match the ctl
	// path because TestInboxstubSecondProcessAppends shares one log.
	if !waitUntil(eventTimeout, func() bool {
		for _, ev := range readInboxstubEvents(t, logPath) {
			if ev["event"] == "ctl_listen" && inboxstubString(ev, "ctl") == ctlPath {
				return true
			}
		}
		return false
	}) {
		stdout, stderr := p.output()
		t.Fatalf("inboxstub did not start; stdout %q stderr %q", stdout, stderr)
	}
	return p
}

func (p *inboxstubProcess) stop() {
	if p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
	}
	select {
	case err := <-p.done:
		_ = err
	case <-time.After(eventTimeout):
		p.t.Errorf("inboxstub did not exit after SIGKILL")
	}
	_ = p.outFile.Close()
	_ = p.errFile.Close()
}

func (p *inboxstubProcess) output() (stdout, stderr string) {
	out, err := os.ReadFile(p.outPath)
	if err != nil {
		p.t.Fatalf("reading stdout: %v", err)
	}
	errOut, err := os.ReadFile(p.errPath)
	if err != nil {
		p.t.Fatalf("reading stderr: %v", err)
	}
	return string(out), string(errOut)
}

func inboxstubChildEnv(extra map[string]string, logPath, ctlPath string) []string {
	env := make([]string, 0, len(os.Environ())+len(extra)+2)
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		switch {
		case strings.HasPrefix(name, "CLAUDE_CODE_"), name == "CLAUDE_CONFIG_DIR", name == inboxstubLogEnv, name == inboxstubCtlEnv:
			continue
		}
		env = append(env, entry)
	}
	env = append(env, inboxstubLogEnv+"="+logPath, inboxstubCtlEnv+"="+ctlPath)
	for name, value := range extra {
		env = append(env, name+"="+value)
	}
	return env
}

func readInboxstubEvents(t testing.TB, path string) []map[string]any {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()

	var events []map[string]any
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var ev map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			continue
		}
		events = append(events, ev)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("reading %s: %v", path, err)
		return nil
	}
	return events
}

// recordingTB records the first failure instead of failing a test, so a test
// can check that a helper reports a broken event file.
type recordingTB struct {
	testing.TB
	fatal string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.fatal = fmt.Sprintf(format, args...)
}

// TestReadInboxstubEventsReportsScannerError checks that an event line over the
// scanner's 64 KiB limit fails the read instead of being dropped with every
// event after it. Before the fix the reader returned only the events ahead of
// the oversized line and reported nothing.
func TestReadInboxstubEventsReportsScannerError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	oversized := `{"event":"write","body":"` + strings.Repeat("x", 70*1024) + `"}`
	content := strings.Join([]string{
		`{"event":"start"}`,
		oversized,
		`{"event":"stop"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing the event file: %v", err)
	}

	rec := &recordingTB{}
	events := readInboxstubEvents(rec, path)

	if rec.fatal == "" {
		t.Fatalf("a line over %d bytes was not reported; got %d events", bufio.MaxScanTokenSize, len(events))
	}
	if !strings.Contains(rec.fatal, path) {
		t.Errorf("failure %q does not name %s", rec.fatal, path)
	}
	if !strings.Contains(rec.fatal, bufio.ErrTooLong.Error()) {
		t.Errorf("failure %q does not name %v", rec.fatal, bufio.ErrTooLong)
	}
}

func waitInboxstubEvent(t *testing.T, logPath string, match func(map[string]any) bool) map[string]any {
	t.Helper()
	var found map[string]any
	if !waitUntil(eventTimeout, func() bool {
		for _, ev := range readInboxstubEvents(t, logPath) {
			if match(ev) {
				found = ev
				return true
			}
		}
		return false
	}) {
		t.Fatalf("no matching event in %s; events: %v", logPath, readInboxstubEvents(t, logPath))
	}
	return found
}

func inboxstubString(ev map[string]any, key string) string {
	value, _ := ev[key].(string)
	return value
}

func inboxstubInt(ev map[string]any, key string) int {
	value, _ := ev[key].(float64)
	return int(value)
}

// inboxstubCall sends one request through the real "inboxstub call" path and
// returns the decoded response with the command's error, if any.
func inboxstubCall(t *testing.T, ctl string, request map[string]any) (map[string]any, error) {
	t.Helper()
	data, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encoding request: %v", err)
	}
	var out bytes.Buffer
	callErr := runInboxstubCall([]string{"--ctl", ctl, string(data)}, &out)
	var resp map[string]any
	if line := strings.TrimSpace(out.String()); line != "" {
		if err := json.Unmarshal([]byte(line), &resp); err != nil {
			t.Fatalf("decoding response %q: %v", line, err)
		}
	}
	if resp == nil {
		t.Fatalf("call produced no response: %v", callErr)
	}
	return resp, callErr
}

// listenInboxstubSocket starts a listener that reads a whole payload and then
// closes, which the writer waits for.
func listenInboxstubSocket(t *testing.T) (string, <-chan []byte) {
	t.Helper()
	path := socktest.Path(t, "inbox.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listening on %s: %v", path, err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	payloads := make(chan []byte, 8)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				data, _ := io.ReadAll(c)
				payloads <- data
			}(conn)
		}
	}()
	return path, payloads
}

func receiveInboxstubPayload(t *testing.T, payloads <-chan []byte) string {
	t.Helper()
	select {
	case data := <-payloads:
		return string(data)
	case <-time.After(eventTimeout):
		t.Fatal("timed out waiting for a frame")
		return ""
	}
}

func splitInboxstubPayload(payload string) []string {
	var lines []string
	for _, line := range strings.Split(payload, "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func decodeInboxstubFrame(t *testing.T, line string) map[string]any {
	t.Helper()
	var frame map[string]any
	if err := json.Unmarshal([]byte(line), &frame); err != nil {
		t.Fatalf("decoding frame %q: %v", line, err)
	}
	return frame
}

func inboxstubFrameContent(t *testing.T, frame map[string]any) string {
	t.Helper()
	message, ok := frame["message"].(map[string]any)
	if !ok {
		t.Fatalf("frame %v has no message object", frame)
	}
	content, _ := message["content"].(string)
	if content == "" {
		t.Fatalf("frame %v has no content", frame)
	}
	return content
}

// TestInboxstubWritesWithAndWithoutAuth checks that no-auth writes exactly one
// frame line and token writes the auth line before the frame.
func TestInboxstubWritesWithAndWithoutAuth(t *testing.T) {
	const token = "child-token-9f3a"
	socketPath, payloads := listenInboxstubSocket(t)
	logPath := filepath.Join(t.TempDir(), "events.jsonl")
	ctlPath := socktest.Path(t, "ctl.sock")
	startInboxstub(t, logPath, ctlPath, map[string]string{
		inboxstubSocketEnv:    socketPath,
		inboxstubConfigDirEnv: t.TempDir(),
		inboxstubTokenEnv:     token,
	})

	resp, err := inboxstubCall(t, ctlPath, map[string]any{
		"op": "write", "auth": "none", "from_name": "sender", "body": "body-none",
	})
	if err != nil {
		t.Fatalf("write none: %v (response %v)", err, resp)
	}
	if resp["ok"] != true {
		t.Fatalf("write none response = %v, want ok", resp)
	}
	noneMsgID, _ := resp["msg_id"].(string)
	if noneMsgID == "" {
		t.Fatalf("write none response has no msg_id: %v", resp)
	}

	lines := splitInboxstubPayload(receiveInboxstubPayload(t, payloads))
	if len(lines) != 1 {
		t.Fatalf("no-auth write sent %d lines, want 1: %q", len(lines), lines)
	}
	if strings.Contains(lines[0], `"type":"auth"`) {
		t.Fatalf("no-auth write sent an auth line: %q", lines[0])
	}
	frame := decodeInboxstubFrame(t, lines[0])
	if frame["msg_id"] != noneMsgID {
		t.Errorf("frame msg_id = %v, want response id %q", frame["msg_id"], noneMsgID)
	}
	if frame["priority"] != "next" {
		t.Errorf("frame priority = %v, want next", frame["priority"])
	}
	if content := inboxstubFrameContent(t, frame); !strings.Contains(content, "body-none") || !strings.Contains(content, `from-name="sender"`) {
		t.Errorf("frame content %q does not carry the body and sender", content)
	}

	resp, err = inboxstubCall(t, ctlPath, map[string]any{
		"op": "write", "auth": "token", "from_name": "sender", "body": "body-token",
	})
	if err != nil {
		t.Fatalf("write token: %v (response %v)", err, resp)
	}
	if resp["ok"] != true {
		t.Fatalf("write token response = %v, want ok", resp)
	}
	tokenMsgID, _ := resp["msg_id"].(string)

	lines = splitInboxstubPayload(receiveInboxstubPayload(t, payloads))
	if len(lines) != 2 {
		t.Fatalf("token write sent %d lines, want auth and frame: %q", len(lines), lines)
	}
	var auth struct {
		Type  string `json:"type"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &auth); err != nil {
		t.Fatalf("decoding auth line %q: %v", lines[0], err)
	}
	if auth.Type != "auth" || auth.Token != token {
		t.Errorf("auth line = %+v, want type auth and the child token", auth)
	}
	frame = decodeInboxstubFrame(t, lines[1])
	if frame["msg_id"] != tokenMsgID {
		t.Errorf("frame msg_id = %v, want response id %q", frame["msg_id"], tokenMsgID)
	}
}

// TestInboxstubRefusesTokenWithoutChildToken checks that a token write fails
// before connecting and writes no frame.
func TestInboxstubRefusesTokenWithoutChildToken(t *testing.T) {
	socketPath, payloads := listenInboxstubSocket(t)
	logPath := filepath.Join(t.TempDir(), "events.jsonl")
	ctlPath := socktest.Path(t, "ctl.sock")
	startInboxstub(t, logPath, ctlPath, map[string]string{
		inboxstubSocketEnv:    socketPath,
		inboxstubConfigDirEnv: t.TempDir(),
	})

	resp, err := inboxstubCall(t, ctlPath, map[string]any{
		"op": "write", "auth": "token", "from_name": "sender", "body": "body-token",
	})
	if err == nil {
		t.Fatalf("token write without a child token succeeded: %v", resp)
	}
	if resp["ok"] != false {
		t.Errorf("response = %v, want ok false", resp)
	}
	if got := resp["error"]; got != "no child token" {
		t.Errorf("response error = %v, want no child token", got)
	}
	if got := resp["msg_id"]; got != "" {
		t.Errorf("response msg_id = %v, want empty", got)
	}

	select {
	case data := <-payloads:
		t.Fatalf("token write without a token sent a frame: %q", data)
	case <-time.After(500 * time.Millisecond):
	}

	ev := waitInboxstubEvent(t, logPath, func(ev map[string]any) bool {
		return ev["event"] == "write"
	})
	if got := inboxstubString(ev, "result"); got != "no child token" {
		t.Errorf("write event result = %q, want no child token", got)
	}
	if got := inboxstubString(ev, "auth"); got != "token" {
		t.Errorf("write event auth = %q, want token", got)
	}
}

// TestInboxstubExportToken checks the exclusive 0600 file and its refusal.
func TestInboxstubExportToken(t *testing.T) {
	const token = "child-token-export-77"
	socketPath, _ := listenInboxstubSocket(t)
	logPath := filepath.Join(t.TempDir(), "events.jsonl")
	ctlPath := socktest.Path(t, "ctl.sock")
	startInboxstub(t, logPath, ctlPath, map[string]string{
		inboxstubSocketEnv:    socketPath,
		inboxstubConfigDirEnv: t.TempDir(),
		inboxstubTokenEnv:     token,
	})

	tokenPath := filepath.Join(t.TempDir(), "child-token")
	resp, err := inboxstubCall(t, ctlPath, map[string]any{"op": "export-token", "path": tokenPath})
	if err != nil {
		t.Fatalf("export-token: %v (response %v)", err, resp)
	}
	if resp["ok"] != true {
		t.Fatalf("export-token response = %v, want ok", resp)
	}
	info, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatalf("stat exported token: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("exported token mode = %#o, want 0600", got)
	}
	content, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatalf("reading exported token: %v", err)
	}
	if string(content) != token {
		t.Errorf("exported token content = %q, want the child token", content)
	}

	resp, err = inboxstubCall(t, ctlPath, map[string]any{"op": "export-token", "path": tokenPath})
	if err == nil {
		t.Fatalf("export-token over an existing file succeeded: %v", resp)
	}
	if resp["ok"] != false {
		t.Errorf("second export response = %v, want ok false", resp)
	}
	if msg, _ := resp["error"].(string); msg == "" || strings.Contains(msg, token) {
		t.Errorf("second export error = %q, want a reason without the token", msg)
	}
	again, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatalf("reading exported token again: %v", err)
	}
	if string(again) != token {
		t.Errorf("second export changed the file to %q", again)
	}

	t.Run("no token", func(t *testing.T) {
		plainLog := filepath.Join(t.TempDir(), "events.jsonl")
		plainCtl := socktest.Path(t, "plain.sock")
		startInboxstub(t, plainLog, plainCtl, map[string]string{
			inboxstubSocketEnv:    socketPath,
			inboxstubConfigDirEnv: t.TempDir(),
		})
		path := filepath.Join(t.TempDir(), "absent-token")
		resp, err := inboxstubCall(t, plainCtl, map[string]any{"op": "export-token", "path": path})
		if err == nil {
			t.Fatalf("export-token without a child token succeeded: %v", resp)
		}
		if got := resp["error"]; got != "no child token" {
			t.Errorf("response error = %v, want no child token", got)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("export-token without a child token created %s (stat error %v)", path, err)
		}
	})
}

// TestInboxstubHidesToken checks that the child token never reaches the log,
// the control responses, standard output or standard error.
func TestInboxstubHidesToken(t *testing.T) {
	const token = "secret-child-token-6b1d"
	socketPath, payloads := listenInboxstubSocket(t)
	logPath := filepath.Join(t.TempDir(), "events.jsonl")
	ctlPath := socktest.Path(t, "ctl.sock")
	p := startInboxstub(t, logPath, ctlPath, map[string]string{
		inboxstubSocketEnv:    socketPath,
		inboxstubConfigDirEnv: t.TempDir(),
		inboxstubTokenEnv:     token,
	})

	var responses strings.Builder
	envResp, err := inboxstubCall(t, ctlPath, map[string]any{"op": "env"})
	if err != nil {
		t.Fatalf("env: %v", err)
	}
	appendJSON(t, &responses, envResp)
	if envResp["token_present"] != true {
		t.Errorf("env token_present = %v, want true", envResp["token_present"])
	}
	if got := envResp["messaging_socket"]; got != socketPath {
		t.Errorf("env messaging_socket = %v, want %q", got, socketPath)
	}

	writeResp, err := inboxstubCall(t, ctlPath, map[string]any{
		"op": "write", "auth": "token", "from_name": "sender", "body": "body-secret",
	})
	if err != nil {
		t.Fatalf("write token: %v", err)
	}
	appendJSON(t, &responses, writeResp)
	receiveInboxstubPayload(t, payloads)

	if err := p.stdin.Close(); err != nil {
		t.Fatalf("closing stdin: %v", err)
	}
	waitInboxstubEvent(t, logPath, func(ev map[string]any) bool { return ev["event"] == "stdin_eof" })
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		if err := p.cmd.Process.Signal(sig); err != nil {
			t.Fatalf("sending %s: %v", signalName(sig), err)
		}
		want := signalName(sig)
		waitInboxstubEvent(t, logPath, func(ev map[string]any) bool {
			return ev["event"] == "signal" && ev["sig"] == want
		})
	}
	if !procsig.Alive(p.cmd.Process.Pid) {
		t.Fatalf("inboxstub exited after standard input and signals")
	}

	logData, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("reading the log: %v", err)
	}
	stdout, stderr := p.output()
	for name, text := range map[string]string{
		"log":               string(logData),
		"control responses": responses.String(),
		"standard output":   stdout,
		"standard error":    stderr,
	} {
		if strings.Contains(text, token) {
			t.Errorf("the child token appears in the %s", name)
		}
	}

	start := readInboxstubEvents(t, logPath)[0]
	if start["event"] != "start" || start["token_present"] != true {
		t.Errorf("start event = %v, want token_present true", start)
	}
	if inboxstubInt(start, "t_mono_ns") != 0 {
		t.Errorf("start t_mono_ns = %v, want 0", start["t_mono_ns"])
	}
	if _, err := time.Parse(time.RFC3339Nano, inboxstubString(start, "t")); err != nil {
		t.Errorf("start t = %q is not RFC 3339 with nanoseconds: %v", inboxstubString(start, "t"), err)
	}
}

func appendJSON(t *testing.T, out *strings.Builder, value map[string]any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encoding a control response: %v", err)
	}
	out.Write(data)
	out.WriteByte('\n')
}

// TestInboxstubLogsRecordLifecycle checks that a record appearing, changing
// its name and status, and disappearing each produce the right event.
func TestInboxstubLogsRecordLifecycle(t *testing.T) {
	const recordPID = 4321
	configDir := t.TempDir()
	sessions := filepath.Join(configDir, "sessions")
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry: %v", err)
	}
	socketPath := socktest.Path(t, "inbox.sock")
	logPath := filepath.Join(t.TempDir(), "events.jsonl")
	ctlPath := socktest.Path(t, "ctl.sock")
	startInboxstub(t, logPath, ctlPath, map[string]string{
		inboxstubSocketEnv:    socketPath,
		inboxstubConfigDirEnv: configDir,
	})

	writeInboxstubRecord(t, sessions, recordPID, "alpha", "idle", socketPath)
	ev := waitInboxstubEvent(t, logPath, func(ev map[string]any) bool {
		return ev["event"] == "record" && inboxstubString(ev, "name") == "alpha"
	})
	if got := inboxstubInt(ev, "record_pid"); got != recordPID {
		t.Errorf("record_pid = %d, want %d", got, recordPID)
	}
	if got := inboxstubString(ev, "status"); got != "idle" {
		t.Errorf("status = %q, want idle", got)
	}
	if got := inboxstubString(ev, "socket_path"); got != socketPath {
		t.Errorf("socket_path = %q, want %q", got, socketPath)
	}

	writeInboxstubRecord(t, sessions, recordPID, "beta", "idle", socketPath)
	waitInboxstubEvent(t, logPath, func(ev map[string]any) bool {
		return ev["event"] == "record" && inboxstubString(ev, "name") == "beta"
	})

	writeInboxstubRecord(t, sessions, recordPID, "beta", "busy", socketPath)
	waitInboxstubEvent(t, logPath, func(ev map[string]any) bool {
		return ev["event"] == "record" && inboxstubString(ev, "status") == "busy"
	})

	if err := os.Remove(filepath.Join(sessions, fmt.Sprintf("%d.json", recordPID))); err != nil {
		t.Fatalf("removing the record: %v", err)
	}
	waitInboxstubEvent(t, logPath, func(ev map[string]any) bool {
		return ev["event"] == "record_gone" && inboxstubInt(ev, "record_pid") == recordPID
	})

	var names []string
	for _, ev := range readInboxstubEvents(t, logPath) {
		if ev["event"] == "record" {
			names = append(names, inboxstubString(ev, "name"))
		}
	}
	if want := []string{"alpha", "beta", "beta"}; strings.Join(names, ",") != strings.Join(want, ",") {
		t.Errorf("record names = %v, want %v", names, want)
	}
}

// writeInboxstubRecord replaces the record atomically, so a reread sees either
// the old or the new content rather than a half-written file.
func writeInboxstubRecord(t *testing.T, sessions string, pid int, name, status, socketPath string) {
	t.Helper()
	data, err := json.Marshal(map[string]any{
		"name":                name,
		"status":              status,
		"messagingSocketPath": socketPath,
	})
	if err != nil {
		t.Fatalf("encoding the record: %v", err)
	}
	tmp := filepath.Join(sessions, fmt.Sprintf(".%d.tmp", pid))
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatalf("writing the record: %v", err)
	}
	if err := os.Rename(tmp, filepath.Join(sessions, fmt.Sprintf("%d.json", pid))); err != nil {
		t.Fatalf("installing the record: %v", err)
	}
}

// TestInboxstubLogsEndingsAndKeepsRunning checks that standard input ending and
// each catchable signal are logged without ending the process.
func TestInboxstubLogsEndingsAndKeepsRunning(t *testing.T) {
	socketPath := socktest.Path(t, "inbox.sock")
	logPath := filepath.Join(t.TempDir(), "events.jsonl")
	ctlPath := socktest.Path(t, "ctl.sock")
	p := startInboxstub(t, logPath, ctlPath, map[string]string{
		inboxstubSocketEnv:    socketPath,
		inboxstubConfigDirEnv: t.TempDir(),
	})

	if err := p.stdin.Close(); err != nil {
		t.Fatalf("closing stdin: %v", err)
	}
	waitInboxstubEvent(t, logPath, func(ev map[string]any) bool { return ev["event"] == "stdin_eof" })

	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		if err := p.cmd.Process.Signal(sig); err != nil {
			t.Fatalf("sending %s: %v", signalName(sig), err)
		}
		want := signalName(sig)
		waitInboxstubEvent(t, logPath, func(ev map[string]any) bool {
			return ev["event"] == "signal" && ev["sig"] == want
		})
	}

	select {
	case err := <-p.done:
		t.Fatalf("inboxstub exited: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	if !procsig.Alive(p.cmd.Process.Pid) {
		t.Fatalf("inboxstub is no longer alive")
	}

	var order []string
	for _, ev := range readInboxstubEvents(t, logPath) {
		switch event := inboxstubString(ev, "event"); event {
		case "stdin_eof", "signal":
			if event == "signal" {
				order = append(order, inboxstubString(ev, "sig"))
			} else {
				order = append(order, event)
			}
		}
	}
	want := []string{"stdin_eof", "SIGINT", "SIGTERM", "SIGHUP"}
	if strings.Join(order, ",") != strings.Join(want, ",") {
		t.Errorf("event order = %v, want %v", order, want)
	}
}

// TestInboxstubSecondProcessAppends checks that two processes share one log.
func TestInboxstubSecondProcessAppends(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "events.jsonl")
	first := startInboxstub(t, logPath, socktest.Path(t, "one.sock"), map[string]string{
		inboxstubSocketEnv:    socktest.Path(t, "one-inbox.sock"),
		inboxstubConfigDirEnv: t.TempDir(),
	})
	second := startInboxstub(t, logPath, socktest.Path(t, "two.sock"), map[string]string{
		inboxstubSocketEnv:    socktest.Path(t, "two-inbox.sock"),
		inboxstubConfigDirEnv: t.TempDir(),
	})

	waitUntil(eventTimeout, func() bool {
		pids := make(map[int]bool)
		for _, ev := range readInboxstubEvents(t, logPath) {
			if ev["event"] == "start" {
				pids[inboxstubInt(ev, "pid")] = true
			}
		}
		return pids[first.cmd.Process.Pid] && pids[second.cmd.Process.Pid]
	})

	pids := make(map[int]bool)
	for _, ev := range readInboxstubEvents(t, logPath) {
		if ev["event"] != "start" {
			continue
		}
		pid := inboxstubInt(ev, "pid")
		if pids[pid] {
			t.Errorf("duplicate start event for pid %d", pid)
		}
		pids[pid] = true
	}
	if !pids[first.cmd.Process.Pid] || !pids[second.cmd.Process.Pid] {
		t.Fatalf("start events for pids %v, want %d and %d", pids, first.cmd.Process.Pid, second.cmd.Process.Pid)
	}
	if !procsig.Alive(first.cmd.Process.Pid) || !procsig.Alive(second.cmd.Process.Pid) {
		t.Fatalf("a process sharing the log is not alive")
	}

	// Every line must still be a whole JSON object, so the two appenders did
	// not interleave inside a line.
	f, err := os.Open(logPath)
	if err != nil {
		t.Fatalf("reading the shared log: %v", err)
	}
	defer func() { _ = f.Close() }()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var ev map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			t.Fatalf("interleaved log line %q: %v", scanner.Text(), err)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("reading %s: %v", logPath, err)
	}
}
