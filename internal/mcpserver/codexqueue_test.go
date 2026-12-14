package mcpserver

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

const (
	codexTestThread  = "01a25b83-f08b-7bc1-81ea-95c1e00e59cd"
	codexTestMessage = "01a25b84-edf9-7873-82f9-bd813c05054f"
	codexTestLogMark = "the message body only the receiver may read"
)

func testLogger(t *testing.T) (*slog.Logger, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})), &buf
}

func newTestCodexQueueWriter(t *testing.T, home string, warnings *codexWarnings, log *slog.Logger) *codexQueueWriter {
	t.Helper()
	env := typeEnv{
		getenv: func(name string) string {
			if name == "CODEX_HOME" {
				return home
			}
			return ""
		},
		workDir: "/work/billing",
	}
	w := newCodexQueueWriter(env, identity{name: "billing", stableID: codexStableIDPrefix + codexTestThread}, log, warnings)
	w.lookPath = func(string) (string, error) { return "/toolchain/codex", nil }
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		return 0, []byte("Queued message 1 for thread " + codexTestThread + ".\n"), nil, nil
	}
	return w
}

func codexTestDelivery() peers.Message {
	return peers.Message{ID: codexTestMessage, From: "worker@hostA#1a2b3c4d5e6f", Text: codexTestLogMark}
}

func codexTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func rpcResult(id, result any) map[string]any {
	return map[string]any{"id": id, "result": result}
}

func rpcErrorReply(id any, code int, message string) map[string]any {
	return map[string]any{"id": id, "error": map[string]any{"code": code, "message": message}}
}

// rawReply is a frame the fake daemon writes verbatim, for a frame that is not
// JSON.
type rawReply []byte

// fakeCodexServer is a fake Codex daemon listening on a Unix socket.
type fakeCodexServer struct {
	handle func(map[string]any) any

	mu        sync.Mutex
	methods   []string
	queueAdd  chan struct{}
	queueOnce sync.Once
}

// queueAddReceived closes when the fake has received thread/queue/add.
func (s *fakeCodexServer) queueAddReceived() <-chan struct{} { return s.queueAdd }

func (s *fakeCodexServer) record(msg map[string]any) {
	method, _ := msg["method"].(string)
	if method == "" {
		return
	}
	s.mu.Lock()
	s.methods = append(s.methods, method)
	s.mu.Unlock()
	if method == "thread/queue/add" {
		s.queueOnce.Do(func() { close(s.queueAdd) })
	}
}

// sawMethod reports whether the fake received a request named name.
func (s *fakeCodexServer) sawMethod(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Contains(s.methods, name)
}

// listenFakeCodexSocket listens at sockPath and answers connections with
// handle, which returns nil for no reply, a rawReply written verbatim, or a
// value written as JSON.
func listenFakeCodexSocket(t *testing.T, sockPath string, handle func(map[string]any) any) *fakeCodexServer {
	t.Helper()
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listening on the control socket: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	server := &fakeCodexServer{handle: handle, queueAdd: make(chan struct{})}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go server.serve(conn)
		}
	}()
	return server
}

// startFakeCodexSocket starts a fake Codex daemon and returns it with a Codex
// home whose control socket is a symbolic link to the listener, as real Codex
// lays it out. The listener sits at socktest.Path, so its own path fits the
// budget whatever TMPDIR is.
func startFakeCodexSocket(t *testing.T, handle func(map[string]any) any) (*fakeCodexServer, string) {
	t.Helper()
	sockPath := socktest.Path(t, "codex.sock")
	server := listenFakeCodexSocket(t, sockPath, handle)
	home := socktest.Dir(t)
	if err := linkControlSocket(home, sockPath); err != nil {
		t.Fatal(err)
	}
	return server, home
}

// linkControlSocket makes home's control socket path a symbolic link to target.
func linkControlSocket(home, target string) error {
	control := filepath.Join(home, codexSocketPath)
	if err := os.MkdirAll(filepath.Dir(control), 0o700); err != nil {
		return fmt.Errorf("creating the control socket directory: %w", err)
	}
	if err := os.Symlink(target, control); err != nil {
		return fmt.Errorf("linking the control socket into the fake home: %w", err)
	}
	return nil
}

// serve answers one connection. It refuses thread/queue/add with -32600 unless
// initialize declared capabilities.experimentalApi, as the real daemon does.
func (s *fakeCodexServer) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	br := bufio.NewReader(conn)
	if err := acceptFakeWebSocket(br, conn); err != nil {
		return
	}
	ws := &wsConn{conn: conn, br: br}
	experimental := false
	for {
		_, payload, err := ws.readFrame()
		if err != nil {
			return
		}
		var msg map[string]any
		if err := json.Unmarshal(payload, &msg); err != nil {
			continue
		}
		s.record(msg)
		if msg["method"] == "initialize" {
			experimental = declaresExperimentalAPI(msg)
		}
		if msg["method"] == "thread/queue/add" && !experimental {
			refused, _ := json.Marshal(rpcErrorReply(msg["id"], -32600, "thread/queue/add requires experimentalApi capability"))
			if err := writeServerText(conn, refused); err != nil {
				return
			}
			continue
		}
		var reply any
		if s.handle != nil {
			reply = s.handle(msg)
		}
		switch r := reply.(type) {
		case nil:
			continue
		case rawReply:
			if err := writeServerText(conn, r); err != nil {
				return
			}
		default:
			encoded, err := json.Marshal(r)
			if err != nil {
				return
			}
			if err := writeServerText(conn, encoded); err != nil {
				return
			}
		}
	}
}

// declaresExperimentalAPI reports whether an initialize request declared the
// experimentalApi capability.
func declaresExperimentalAPI(msg map[string]any) bool {
	params, _ := msg["params"].(map[string]any)
	caps, _ := params["capabilities"].(map[string]any)
	declared, _ := caps["experimentalApi"].(bool)
	return declared
}

func acceptFakeWebSocket(br *bufio.Reader, conn net.Conn) error {
	key := ""
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		name, value, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(name), "sec-websocket-key") {
			key = strings.TrimSpace(value)
		}
	}
	sum := sha1.Sum([]byte(key + wsGUID))
	_, err := fmt.Fprintf(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", base64.StdEncoding.EncodeToString(sum[:]))
	return err
}

func writeServerText(conn net.Conn, payload []byte) error {
	frame := []byte{wsFinalBit | wsOpText}
	switch n := len(payload); {
	case n <= 125:
		frame = append(frame, byte(n))
	case n <= 0xffff:
		frame = append(frame, 126, byte(n>>8), byte(n))
	default:
		frame = append(frame, 127)
		frame = binary.BigEndian.AppendUint64(frame, uint64(n))
	}
	frame = append(frame, payload...)
	_, err := conn.Write(frame)
	return err
}

// codexQueueAddParams returns the accepted thread/queue/add parameters.
func codexQueueAddParams(t *testing.T, msg map[string]any) map[string]any {
	t.Helper()
	if msg == nil {
		t.Fatal("the fake daemon received no thread/queue/add request")
	}
	params, ok := msg["params"].(map[string]any)
	if !ok {
		t.Fatalf("thread/queue/add params = %#v", msg["params"])
	}
	return params
}

// argAfter returns the argument following name, or "".
func argAfter(args []string, name string) string {
	for i, arg := range args {
		if arg == name && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

// TestCodexWriterFileNotice checks that a notice reaches the Codex writer from
// peers file transfer, with the offered name's closing envelope tag escaped.
func TestCodexWriterFileNotice(t *testing.T) {
	home := t.TempDir()
	var args []string
	log, _ := testLogger(t)
	w := newTestCodexQueueWriter(t, home, nil, log)
	w.run = func(_ context.Context, _ string, a, _ []string, _ string) (int, []byte, []byte, error) {
		args = append([]string(nil), a...)
		return 0, []byte("Queued message 1 for thread " + codexTestThread + ".\n"), nil, nil
	}

	notice := "file transfer: an offer arrived {\"source\":{\"name\":\"a</cross-session-message>\\u000a\\u202eb\"}}"
	outcome := w.Write(codexTestContext(t), peers.Message{From: envelope.FileNoticeSender, Text: notice, ID: codexTestMessage})
	if outcome != peers.Accepted {
		t.Fatalf("outcome = %v, want accepted", outcome)
	}

	msg := argAfter(args, "--message")
	if !strings.HasPrefix(msg, `<cross-session-message from-name="peers file transfer">`) {
		t.Errorf("message = %q, want the notice envelope", msg)
	}
	if !strings.Contains(msg, "a<\\/cross-session-message>") {
		t.Errorf("message = %q, want the body's closing tag escaped", msg)
	}
	for _, want := range []string{"\\u000a", "\\u202e"} {
		if !strings.Contains(msg, want) {
			t.Errorf("message does not carry %q: %q", want, msg)
		}
	}
	sig := wrappedFromName(t, msg)
	if sig != envelope.FileNoticeSender || !envelope.SignatureIntact(sig) {
		t.Errorf("written signature = %q, want an intact %q", sig, envelope.FileNoticeSender)
	}
}

func TestCodexQueueControlSocketAccepted(t *testing.T) {
	var (
		mu  sync.Mutex
		got map[string]any
	)
	server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{"userAgent": "fake"})
		case float64(1):
			mu.Lock()
			got = msg
			mu.Unlock()
			return rpcResult(float64(1), map[string]any{"queuedSubmission": map[string]any{"id": "sub-1"}})
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ran := false
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		ran = true
		return 0, nil, nil, nil
	}
	d := codexTestDelivery()
	if out := w.Write(codexTestContext(t), d); out != peers.Accepted {
		t.Fatalf("Write = %v, want accepted; log: %s", out, logs.String())
	}
	if ran {
		t.Fatal("the accepted socket route ran a codex child")
	}
	if !server.sawMethod("thread/queue/add") {
		t.Fatal("the fake daemon received no thread/queue/add")
	}
	mu.Lock()
	params := codexQueueAddParams(t, got)
	mu.Unlock()
	if params["threadId"] != codexTestThread {
		t.Fatalf("threadId = %v, want %s", params["threadId"], codexTestThread)
	}
	if params["clientUserMessageId"] != codexTestMessage {
		t.Fatalf("clientUserMessageId = %v, want the peers message id %s", params["clientUserMessageId"], codexTestMessage)
	}
	input, ok := params["input"].([]any)
	if !ok || len(input) != 1 {
		t.Fatalf("input = %#v, want one text item", params["input"])
	}
	item, _ := input[0].(map[string]any)
	if want := envelope.Wrap(d.From, d.Text); item["text"] != want {
		t.Fatalf("queued text = %q, want the envelope %q", item["text"], want)
	}
	if strings.Contains(logs.String(), codexTestLogMark) {
		t.Fatalf("the message text reached the log: %s", logs.String())
	}
	if !strings.Contains(logs.String(), "sub-1") {
		t.Fatalf("the item id of the queued submission is missing from the debug log: %s", logs.String())
	}
}

// TestCodexQueueControlSocketWaitsForReply checks that Write reports accepted
// only after the daemon has answered thread/queue/add: the fake handler holds
// its reply on a channel, Write stays parked, and releasing the reply lets Write
// return accepted.
func TestCodexQueueControlSocketWaitsForReply(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	t.Cleanup(free)

	server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			<-release
			return rpcResult(float64(1), map[string]any{"queuedSubmission": map[string]any{"id": "sub-1"}})
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ctx := codexTestContext(t)
	done := make(chan peers.Outcome, 1)
	go func() { done <- w.Write(ctx, codexTestDelivery()) }()
	select {
	case <-server.queueAddReceived():
	case <-time.After(5 * time.Second):
		t.Fatal("the fake daemon never received thread/queue/add")
	}
	select {
	case out := <-done:
		t.Fatalf("Write returned %v before the daemon answered thread/queue/add", out)
	case <-time.After(200 * time.Millisecond):
	}
	free()
	select {
	case out := <-done:
		if out != peers.Accepted {
			t.Fatalf("Write = %v, want accepted after the daemon answered; log: %s", out, logs.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write did not return after the daemon answered")
	}
}

// TestCodexQueueControlSocketInitializeFields pins the initialize request's
// capabilities and client identity to the captured Codex client, so a later
// change that drops the experimentalApi declaration or misnames the client is
// caught here rather than only through a fallback.
func TestCodexQueueControlSocketInitializeFields(t *testing.T) {
	var initMsg map[string]any
	_, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			initMsg = msg
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			return rpcResult(float64(1), map[string]any{"queuedSubmission": map[string]any{"id": "sub-1"}})
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
		t.Fatalf("Write = %v, want accepted; log: %s", out, logs.String())
	}
	if initMsg == nil {
		t.Fatal("the fake daemon received no initialize request")
	}
	params, _ := initMsg["params"].(map[string]any)
	caps, _ := params["capabilities"].(map[string]any)
	if caps["experimentalApi"] != true {
		t.Fatalf("initialize experimentalApi = %v, want true", caps["experimentalApi"])
	}
	if caps["requiredHumanApproval"] != true || caps["requestAttestation"] != false {
		t.Fatalf("initialize capabilities = %#v, want the Codex client's requiredHumanApproval and requestAttestation", caps)
	}
	client, _ := params["clientInfo"].(map[string]any)
	if client["name"] != "peers" {
		t.Fatalf("initialize clientInfo.name = %v, want peers", client["name"])
	}
}

// TestCodexQueueFakeRequiresExperimentalAPI checks the fake daemon's guard: a
// thread/queue/add over a connection whose initialize did not declare the
// experimentalApi capability is refused with -32600, as the real daemon does.
func TestCodexQueueFakeRequiresExperimentalAPI(t *testing.T) {
	_, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			return rpcResult(float64(1), map[string]any{"queuedSubmission": map[string]any{"id": "sub-1"}})
		}
		return nil
	})
	resolved, err := filepath.EvalSymlinks(filepath.Join(home, codexSocketPath))
	if err != nil {
		t.Fatalf("resolving the control socket: %v", err)
	}
	ws, err := dialCodexControl(codexTestContext(t), resolved)
	if err != nil {
		t.Fatalf("dialing the control socket: %v", err)
	}
	defer func() { _ = ws.Close() }()
	if err := ws.writeJSON(map[string]any{
		"id":     "initialize",
		"method": "initialize",
		"params": map[string]any{"capabilities": map[string]any{"experimentalApi": false}},
	}); err != nil {
		t.Fatalf("writing initialize: %v", err)
	}
	if !ws.readInitializeReply() {
		t.Fatal("the fake rejected initialize")
	}
	if err := ws.writeJSON(codexQueueAddRequest(codexTestThread, codexTestMessage, "hello")); err != nil {
		t.Fatalf("writing thread/queue/add: %v", err)
	}
	if attempt := ws.readQueueAddReply(); attempt.outcome != codexSocketUnsupported || attempt.reason != codexReasonCapability {
		t.Fatalf("thread/queue/add without experimentalApi = %+v, want the -32600 capability refusal", attempt)
	}
}

func TestCodexQueueControlSocketUnknownThread(t *testing.T) {
	server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			return rpcErrorReply(float64(1), -32603, "thread/queue/add failed: failed to read thread: no rollout found for thread id "+codexTestThread)
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ran := false
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		ran = true
		return 0, nil, nil, nil
	}
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.NotAccepted {
		t.Fatalf("Write = %v, want not accepted", out)
	}
	if !server.sawMethod("thread/queue/add") {
		t.Fatal("the fake daemon received no thread/queue/add, so the reply cannot show an after-send outcome")
	}
	if ran {
		t.Fatal("a thread the home does not hold was retried on the queue route")
	}
	if strings.Contains(logs.String(), "falling back to the codex queue command") {
		t.Fatal("the unknown-thread answer was reported as a fallback")
	}
}

func TestCodexQueueControlSocketFallsBack(t *testing.T) {
	cases := []struct {
		name string
		// initReply answers initialize; queueReply answers thread/queue/add.
		initReply  func() any
		queueReply func() any
		reason     string
		queueSent  bool
	}{
		{
			name: "capability refused",
			queueReply: func() any {
				return rpcErrorReply(float64(1), -32600, "thread/queue/add requires experimentalApi capability")
			},
			reason:    "-32600",
			queueSent: true,
		},
		{
			name:       "method not found",
			queueReply: func() any { return rpcErrorReply(float64(1), -32601, "method not found") },
			reason:     "-32601",
			queueSent:  true,
		},
		{
			name:      "initialize failed",
			initReply: func() any { return rpcErrorReply("initialize", -32600, "bad initialize") },
			reason:    "initialize",
			queueSent: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
				switch msg["id"] {
				case "initialize":
					if tc.initReply != nil {
						return tc.initReply()
					}
					return rpcResult("initialize", map[string]any{})
				case float64(1):
					if tc.queueReply != nil {
						return tc.queueReply()
					}
				}
				return nil
			})
			log, logs := testLogger(t)
			w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
			var calls int
			w.run = func(_ context.Context, path string, args, env []string, dir string) (int, []byte, []byte, error) {
				calls++
				if path != "/toolchain/codex" {
					t.Errorf("codex path = %q, want the looked-up path", path)
				}
				if dir != "/work/billing" {
					t.Errorf("codex working directory = %q, want /work/billing", dir)
				}
				return 0, nil, nil, nil
			}
			if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
				t.Fatalf("Write = %v, want the fallback route's accepted; log: %s", out, logs.String())
			}
			if calls != 1 {
				t.Fatalf("the fallback ran codex %d times, want once", calls)
			}
			if got := server.sawMethod("thread/queue/add"); got != tc.queueSent {
				t.Fatalf("the fake received thread/queue/add = %v, want %v", got, tc.queueSent)
			}
			logged := logs.String()
			if got := strings.Count(logged, "falling back to the codex queue command"); got != 1 {
				t.Fatalf("fallback warnings = %d, want one: %s", got, logged)
			}
			if !strings.Contains(logged, tc.reason) {
				t.Fatalf("the fallback warning does not name %q: %s", tc.reason, logged)
			}
			if strings.Contains(logged, "requires experimentalApi capability") {
				t.Fatalf("the daemon's message text reached the log: %s", logged)
			}
			if strings.Contains(logged, codexTestLogMark) {
				t.Fatal("the message text reached the log")
			}
		})
	}
}

func TestCodexQueueControlSocketAbsentFallsBack(t *testing.T) {
	home := socktest.Dir(t)
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	calls := 0
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		calls++
		return 0, nil, nil, nil
	}
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
		t.Fatalf("Write = %v, want the fallback route's accepted", out)
	}
	if calls != 1 {
		t.Fatalf("the fallback ran codex %d times, want once", calls)
	}
	if got := strings.Count(logs.String(), "falling back to the codex queue command"); got != 1 {
		t.Fatalf("fallback warnings = %d, want one: %s", got, logs.String())
	}
}

func TestCodexQueueWarningOncePerProcess(t *testing.T) {
	home := socktest.Dir(t)
	log, logs := testLogger(t)
	warnings := &codexWarnings{}
	first := newTestCodexQueueWriter(t, home, warnings, log)
	second := newTestCodexQueueWriter(t, home, warnings, log)
	for _, w := range []*codexQueueWriter{first, second} {
		if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
			t.Fatalf("Write = %v, want accepted", out)
		}
	}
	if got := strings.Count(logs.String(), "falling back to the codex queue command"); got != 1 {
		t.Fatalf("fallback warnings = %d, want one for the process: %s", got, logs.String())
	}
}

func TestCodexQueueWarningOncePerProcessDefault(t *testing.T) {
	codexProcessWarnings = codexWarnings{}
	t.Cleanup(func() { codexProcessWarnings = codexWarnings{} })
	log, logs := testLogger(t)
	for i := 0; i < 2; i++ {
		// A different home each time, so the one warning shows the state is
		// shared per process, not per home.
		w := newTestCodexQueueWriter(t, socktest.Dir(t), nil, log)
		if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
			t.Fatalf("Write = %v, want accepted", out)
		}
	}
	if got := strings.Count(logs.String(), "falling back to the codex queue command"); got != 1 {
		t.Fatalf("fallback warnings through the package-level state = %d, want one: %s", got, logs.String())
	}
}

func TestCodexQueueControlSocketUncertainAfterSend(t *testing.T) {
	cases := []struct {
		name  string
		reply func() any
	}{
		{"result without queuedSubmission", func() any { return rpcResult(float64(1), map[string]any{}) }},
		{"frame that is not JSON", func() any { return rawReply("this frame is not json") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, home := startFakeCodexSocket(t, func(msg map[string]any) any {
				switch msg["id"] {
				case "initialize":
					return rpcResult("initialize", map[string]any{})
				case float64(1):
					return tc.reply()
				}
				return nil
			})
			log, logs := testLogger(t)
			w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
			ran := false
			w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
				ran = true
				return 0, nil, nil, nil
			}
			if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Uncertain {
				t.Fatalf("Write = %v, want uncertain after the request was sent; log: %s", out, logs.String())
			}
			if ran {
				t.Fatal("a request already sent was retried on the queue route")
			}
			logged := logs.String()
			if strings.Contains(logged, "falling back to the codex queue command") {
				t.Fatalf("an uncertain outcome was reported as a fallback: %s", logged)
			}
			if !strings.Contains(logged, "uncertain") {
				t.Fatalf("no line reports the uncertain outcome: %s", logged)
			}
			if strings.Contains(logged, codexTestLogMark) {
				t.Fatalf("the message text reached the log: %s", logged)
			}
		})
	}
}

func TestCodexQueueControlSocketErrorTextNotLogged(t *testing.T) {
	_, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			return rpcErrorReply(float64(1), -32600, "cannot queue the message: "+codexTestLogMark)
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		return 0, nil, nil, nil
	}
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
		t.Fatalf("Write = %v, want the fallback route's accepted", out)
	}
	logged := logs.String()
	if strings.Contains(logged, codexTestLogMark) {
		t.Fatalf("the daemon's message quoted in its error reached the log: %s", logged)
	}
	if !strings.Contains(logged, "-32600") {
		t.Fatalf("the fallback warning does not name the error code: %s", logged)
	}
}

func TestCodexQueueControlSocketLongHomeResolvesLink(t *testing.T) {
	sockPath := socktest.Path(t, "codex.sock")
	server := listenFakeCodexSocket(t, sockPath, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			return rpcResult(float64(1), map[string]any{"queuedSubmission": map[string]any{"id": "sub-1"}})
		}
		return nil
	})
	home := filepath.Join(t.TempDir(), strings.Repeat("long-home-", 9))
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatalf("creating the long Codex home: %v", err)
	}
	if err := linkControlSocket(home, sockPath); err != nil {
		t.Fatal(err)
	}
	control := filepath.Join(home, codexSocketPath)
	if len(control) <= socktest.MaxPath {
		t.Fatalf("the control path %q is %d bytes, within the %d-byte budget; the test proves nothing", control, len(control), socktest.MaxPath)
	}
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ran := false
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		ran = true
		return 0, nil, nil, nil
	}
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
		t.Fatalf("Write = %v, want accepted over the linked control socket; log: %s", out, logs.String())
	}
	if ran {
		t.Fatal("a long CODEX_HOME fell back to codex instead of following the control socket link")
	}
	if !server.sawMethod("thread/queue/add") {
		t.Fatal("the fake daemon received no thread/queue/add")
	}
}

// TestCodexQueueFakeSocketFitsLongTMPDIR checks that the fake daemon's listening
// socket fits the Unix path budget whatever TMPDIR is. A TMPDIR whose home is
// still within socktest's directory budget makes the raw control path (the home
// plus app-server-control/app-server-control.sock) exceed the budget, so only a
// short listening socket with the control path as a symbolic link binds.
func TestCodexQueueFakeSocketFitsLongTMPDIR(t *testing.T) {
	// A unique base is padded to a fixed length, so the name is not shared with
	// another run or account, yet the home is long enough that its raw control
	// path exceeds the Unix socket budget and short enough that the home still
	// fits socktest's directory budget.
	root, err := os.MkdirTemp("", "peers-long-tmp-")
	if err != nil {
		t.Fatalf("creating a base for a long TMPDIR: %v", err)
	}
	const wantLen = 57
	if len(root)+1 >= wantLen {
		if err := os.RemoveAll(root); err != nil {
			t.Fatalf("removing the too-long base: %v", err)
		}
		//tmp:allow the short socket-directory fallback when TMPDIR is already too long
		root, err = os.MkdirTemp("/tmp", "peers-long-tmp-")
		if err != nil {
			t.Fatalf("creating a base for a long TMPDIR: %v", err)
		}
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	pad := wantLen - len(root) - 1
	if pad < 1 {
		t.Fatalf("the base directory %q is %d bytes, too long to pad to %d", root, len(root), wantLen)
	}
	base := filepath.Join(root, strings.Repeat("p", pad))
	if err := os.Mkdir(base, 0o700); err != nil {
		t.Fatalf("creating a long TMPDIR: %v", err)
	}
	t.Setenv("TMPDIR", base)

	server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			return rpcResult(float64(1), map[string]any{"queuedSubmission": map[string]any{"id": "sub-1"}})
		}
		return nil
	})
	if control := filepath.Join(home, codexSocketPath); len(control) <= socktest.MaxPath {
		t.Fatalf("the raw control path %q is %d bytes, within the %d-byte budget; the test proves nothing", control, len(control), socktest.MaxPath)
	}
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
		t.Fatalf("Write = %v, want accepted over the short listening socket; log: %s", out, logs.String())
	}
	if !server.sawMethod("thread/queue/add") {
		t.Fatal("the fake daemon received no thread/queue/add")
	}
}

func TestCodexQueueControlSocketTimeoutAfterSend(t *testing.T) {
	server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		if msg["id"] == "initialize" {
			return rpcResult("initialize", map[string]any{})
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ran := false
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		ran = true
		return 0, nil, nil, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan peers.Outcome, 1)
	go func() { done <- w.Write(ctx, codexTestDelivery()) }()
	select {
	case <-server.queueAddReceived():
	case <-time.After(5 * time.Second):
		t.Fatal("the fake daemon never received thread/queue/add")
	}
	cancel()
	select {
	case out := <-done:
		if out != peers.Uncertain {
			t.Fatalf("Write = %v, want uncertain after the request was sent", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write did not return after the time limit")
	}
	if ran {
		t.Fatal("a request already sent was retried on the queue route")
	}
	logged := logs.String()
	if strings.Contains(logged, "falling back to the codex queue command") {
		t.Fatalf("a timeout after the request was sent was reported as a fallback: %s", logged)
	}
	if !strings.Contains(logged, "uncertain") {
		t.Fatalf("no line reports the uncertain outcome: %s", logged)
	}
	if strings.Contains(logged, codexTestLogMark) {
		t.Fatalf("the message text reached the log: %s", logged)
	}
}

// cancelingHandler delegates to a slog.Handler and calls cancel when it handles
// a record carrying a "reason" attribute, the fallback warning's shape. It lets
// a test make the delivery's time limit pass exactly while the fallback is
// announced, so the fallback-start timing is exercised deterministically.
type cancelingHandler struct {
	slog.Handler
	cancel context.CancelFunc
}

func (h cancelingHandler) Handle(ctx context.Context, r slog.Record) error {
	hasReason := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "reason" {
			hasReason = true
			return false
		}
		return true
	})
	if hasReason {
		h.cancel()
	}
	return h.Handler.Handle(ctx, r)
}

func (h cancelingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return cancelingHandler{Handler: h.Handler.WithAttrs(attrs), cancel: h.cancel}
}

func (h cancelingHandler) WithGroup(name string) slog.Handler {
	return cancelingHandler{Handler: h.Handler.WithGroup(name), cancel: h.cancel}
}

// TestCodexQueueFallbackAfterSendHonorsDeadline checks that a delivery whose
// time limit passes after the request was sent but before the queue fallback
// starts is UNCERTAIN, not NOT_ACCEPTED: the request may already be queued.
func TestCodexQueueFallbackAfterSendHonorsDeadline(t *testing.T) {
	_, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			// A capability error lets the writer fall back after sending.
			return rpcErrorReply(float64(1), -32600, "thread/queue/add requires experimentalApi capability")
		}
		return nil
	})
	var buf bytes.Buffer
	base := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := slog.New(cancelingHandler{Handler: base, cancel: cancel})
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ran := 0
	w.run = func(c context.Context, _ string, _ []string, _ []string, _ string) (int, []byte, []byte, error) {
		ran++
		return 0, nil, nil, c.Err()
	}
	if out := w.Write(ctx, codexTestDelivery()); out != peers.Uncertain {
		t.Fatalf("Write = %v, want uncertain: the request was sent before the time limit passed; log: %s", out, buf.String())
	}
	if ran != 0 {
		t.Fatalf("the queue fallback ran codex %d times after the time limit passed, want none", ran)
	}
}

// TestCodexQueueDialHonorsContext checks that opening the control socket honors
// the delivery's time limit, so a connect that would block is abandoned at the
// deadline instead of running past it.
func TestCodexQueueDialHonorsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := dialCodexControl(ctx, filepath.Join(t.TempDir(), "absent.sock")); !errors.Is(err, context.Canceled) {
		t.Fatalf("dialCodexControl with a cancelled context = %v, want context.Canceled", err)
	}
}

// TestCodexQueueControlSocketErrorReplyNotAccepted checks that an error reply
// other than the two fallback codes and the missing-thread error, arriving
// after the request was written, is not accepted: the request may have been
// rejected outright, so neither the queue route nor uncertainty applies.
func TestCodexQueueControlSocketErrorReplyNotAccepted(t *testing.T) {
	cases := []struct {
		name string
		code int
	}{
		{"invalid params", -32602},
		{"internal error", -32603},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
				switch msg["id"] {
				case "initialize":
					return rpcResult("initialize", map[string]any{})
				case float64(1):
					return rpcErrorReply(float64(1), tc.code, "the request was refused")
				}
				return nil
			})
			log, logs := testLogger(t)
			w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
			ran := false
			w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
				ran = true
				return 0, nil, nil, nil
			}
			if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.NotAccepted {
				t.Fatalf("Write = %v, want not accepted for a %d error reply after the request was sent; log: %s", out, tc.code, logs.String())
			}
			if !server.sawMethod("thread/queue/add") {
				t.Fatal("the fake daemon received no thread/queue/add")
			}
			if ran {
				t.Fatal("an error reply other than -32601/-32600 was retried on the queue route")
			}
			logged := logs.String()
			if strings.Contains(logged, "falling back to the codex queue command") {
				t.Fatalf("an error reply other than -32601/-32600 was reported as a fallback: %s", logged)
			}
			if !strings.Contains(logged, strconv.Itoa(tc.code)) {
				t.Fatalf("the log does not name the error code %d: %s", tc.code, logged)
			}
			if strings.Contains(logged, "the request was refused") {
				t.Fatalf("the daemon's message text reached the log: %s", logged)
			}
			if strings.Contains(logged, codexTestLogMark) {
				t.Fatalf("the message text reached the log: %s", logged)
			}
		})
	}
}

// TestCodexQueueDeadlineExpiredBeforeSend checks that a delivery whose time
// limit passes after initialize but before the queue request is written is not
// accepted and runs no queue child, because nothing was sent.
func TestCodexQueueDeadlineExpiredBeforeSend(t *testing.T) {
	_, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		if msg["id"] == "initialize" {
			return rpcResult("initialize", map[string]any{})
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.afterInitialize = cancel
	ran := false
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		ran = true
		return 0, nil, nil, nil
	}
	if out := w.Write(ctx, codexTestDelivery()); out != peers.NotAccepted {
		t.Fatalf("Write = %v, want not accepted: the time limit passed before the request was written; log: %s", out, logs.String())
	}
	if ran {
		t.Fatal("the queue route ran for a request that was never sent")
	}
	if strings.Contains(logs.String(), "falling back to the codex queue command") {
		t.Fatalf("an expired delivery that never sent a request was reported as a fallback: %s", logs.String())
	}
}

// TestCodexQueueExpiredSocketAttemptLogsNoWarning checks that a socket attempt
// that ends with the delivery's time limit already passed logs no fallback
// warning, because the queue route never runs.
func TestCodexQueueExpiredSocketAttemptLogsNoWarning(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		if msg["id"] == "initialize" {
			cancel()
			return rpcErrorReply("initialize", -32600, "bad initialize")
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ran := false
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		ran = true
		return 0, nil, nil, nil
	}
	if out := w.Write(ctx, codexTestDelivery()); out != peers.NotAccepted {
		t.Fatalf("Write = %v, want not accepted when the time limit passed before the fallback; log: %s", out, logs.String())
	}
	if ran {
		t.Fatal("the queue route ran after the time limit passed")
	}
	if strings.Contains(logs.String(), "falling back to the codex queue command") {
		t.Fatalf("an expired delivery logged a fallback warning: %s", logs.String())
	}
}

// TestCodexQueueControlSocketLargeMessage checks that the socket route carries
// a message larger than the queue route's argument limit, which applies to the
// fallback only.
func TestCodexQueueControlSocketLargeMessage(t *testing.T) {
	server, home := startFakeCodexSocket(t, func(msg map[string]any) any {
		switch msg["id"] {
		case "initialize":
			return rpcResult("initialize", map[string]any{})
		case float64(1):
			return rpcResult(float64(1), map[string]any{"queuedSubmission": map[string]any{"id": "sub-1"}})
		}
		return nil
	})
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, home, &codexWarnings{}, log)
	ran := false
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		ran = true
		return 0, nil, nil, nil
	}
	d := codexTestDelivery()
	d.Text = strings.Repeat("a", 200_000)
	if out := w.Write(codexTestContext(t), d); out != peers.Accepted {
		t.Fatalf("Write = %v, want accepted: the socket route takes a message over the fallback limit; log: %s", out, logs.String())
	}
	if ran {
		t.Fatal("the socket route fell back for a message over the fallback limit")
	}
	if !server.sawMethod("thread/queue/add") {
		t.Fatal("the fake daemon received no thread/queue/add")
	}
}

// TestCodexQueueNoCodexHomeFallsBack checks that an empty CODEX_HOME with no
// discoverable home falls back to the queue route with a warning naming that
// reason.
func TestCodexQueueNoCodexHomeFallsBack(t *testing.T) {
	t.Setenv("HOME", "")
	log, logs := testLogger(t)
	w := newTestCodexQueueWriter(t, "", &codexWarnings{}, log)
	calls := 0
	w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
		calls++
		return 0, nil, nil, nil
	}
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
		t.Fatalf("Write = %v, want the fallback route's accepted; log: %s", out, logs.String())
	}
	if calls != 1 {
		t.Fatalf("the fallback ran codex %d times, want once", calls)
	}
	if !strings.Contains(logs.String(), codexReasonNoHome) {
		t.Fatalf("the fallback warning does not name %q: %s", codexReasonNoHome, logs.String())
	}
}

// The queue route's tests run a fake codex: this test binary re-executed as the
// only codex on PATH, which behaves as PEERS_FAKE_CODEX_MODE says.

const (
	fakeCodexRole            = "fake-codex"
	fakeCodexChildRole       = "fake-codex-child"
	fakeCodexEscapeChildRole = "fake-codex-escape-child"

	fakeCodexModeEnv      = "PEERS_FAKE_CODEX_MODE"
	fakeCodexRecordEnv    = "PEERS_FAKE_CODEX_RECORD"
	fakeCodexPidsEnv      = "PEERS_FAKE_CODEX_PIDS"
	fakeCodexOrderEnv     = "PEERS_FAKE_CODEX_ORDER"
	fakeCodexEscapePidEnv = "PEERS_FAKE_CODEX_ESCAPE_PID"
)

func init() {
	testRoles[fakeCodexRole] = runFakeCodex
	testRoles[fakeCodexChildRole] = runFakeCodexChild
	testRoles[fakeCodexEscapeChildRole] = runFakeCodexEscapeChild
}

// fakeCodexRecord is what one fake codex invocation saw in its arguments and
// environment.
type fakeCodexRecord struct {
	Args             []string `json:"args"`
	CodexHome        string   `json:"codex_home"`
	CodexHomeEntries int      `json:"codex_home_entries"`
}

// fakeCodexPids records the fake's pid and its child's, for the kill test.
type fakeCodexPids struct {
	Parent int `json:"parent"`
	Child  int `json:"child"`
}

// runFakeCodex stands in for codex on the test's PATH. It records what it was
// given, then behaves as PEERS_FAKE_CODEX_MODE says.
func runFakeCodex() int {
	record := fakeCodexRecord{Args: os.Args[1:]}
	for _, entry := range os.Environ() {
		if value, ok := strings.CutPrefix(entry, "CODEX_HOME="); ok {
			record.CodexHome = value
			record.CodexHomeEntries++
		}
	}
	if path := os.Getenv(fakeCodexRecordEnv); path != "" {
		encoded, err := json.Marshal(record)
		if err != nil {
			return 3
		}
		if err := os.WriteFile(path, encoded, 0o600); err != nil {
			return 3
		}
	}
	if path := os.Getenv(fakeCodexOrderEnv); path != "" {
		appendFakeCodexOrder(path, "start "+fakeCodexBody(record.Args))
		defer appendFakeCodexOrder(path, "end "+fakeCodexBody(record.Args))
	}
	switch os.Getenv(fakeCodexModeEnv) {
	case "missing-thread":
		fmt.Fprintf(os.Stderr, "thread/queue/add failed: failed to read thread: no rollout found for thread id %s\n", codexTestThread)
		return 1
	case "other-error":
		fmt.Fprintln(os.Stderr, "boom: something else went wrong")
		return 1
	case "missing-thread-linger":
		return runFakeCodexMissingThreadLinger()
	case "hang":
		return runFakeCodexHang()
	case "escape":
		return runFakeCodexEscape()
	case "success-linger":
		fmt.Printf("Queued message 1 for thread %s.\n", codexTestThread)
		lingerDescendant()
		return 0
	case "slow":
		time.Sleep(500 * time.Millisecond)
	}
	fmt.Printf("Queued message 1 for thread %s.\n", codexTestThread)
	fmt.Fprintln(os.Stderr, "warning: could not create PATH aliases")
	return 0
}

// runFakeCodexChild is the fake's own child, standing in for the native binary
// the npm wrapper starts.
func runFakeCodexChild() int {
	time.Sleep(time.Hour)
	return 0
}

// runFakeCodexHang starts a child in the fake's process group and waits past
// any delivery deadline. It reports both pids so the test can check the kill.
func runFakeCodexHang() int {
	exe, err := os.Executable()
	if err != nil {
		return 3
	}
	child := exec.Command(exe)
	child.Env = append(os.Environ(), "PEERS_TEST_ROLE="+fakeCodexChildRole)
	if err := child.Start(); err != nil {
		return 3
	}
	writeFakeCodexPids(os.Getpid(), child.Process.Pid)
	time.Sleep(time.Hour)
	return 0
}

// runFakeCodexMissingThreadLinger writes the missing-thread error and exits 1
// while an escaping child still holds the fake's stdout, so the wait delay ends
// the wait with the standard error already written.
func runFakeCodexMissingThreadLinger() int {
	fmt.Fprintf(os.Stderr, "thread/queue/add failed: failed to read thread: no rollout found for thread id %s\n", codexTestThread)
	if startEscapingChild() == nil {
		return 3
	}
	return 1
}

// writeFakeCodexPids reports the fake's pid and its child's for the kill test.
func writeFakeCodexPids(parent, child int) {
	path := os.Getenv(fakeCodexPidsEnv)
	if path == "" {
		return
	}
	encoded, err := json.Marshal(fakeCodexPids{Parent: parent, Child: child})
	if err != nil {
		return
	}
	_ = os.WriteFile(path, encoded, 0o600)
}

// runFakeCodexEscape starts a child in a new session that keeps the fake's
// stdout open, then waits. The process-group kill at the deadline reaches the
// fake but not the child, so only the wait delay ends the fallback's wait.
func runFakeCodexEscape() int {
	child := startEscapingChild()
	if child == nil {
		return 3
	}
	writeFakeCodexPids(os.Getpid(), child.Process.Pid)
	time.Sleep(time.Hour)
	return 0
}

// lingerDescendant starts a child in a new session that keeps the fake's stdout
// open after the fake itself exits 0, as a re-parented wrapper child can.
func lingerDescendant() {
	startEscapingChild()
}

// startEscapingChild starts a child in a new session that inherits stdout.
func startEscapingChild() *exec.Cmd {
	exe, err := os.Executable()
	if err != nil {
		return nil
	}
	child := exec.Command(exe)
	child.Env = append(os.Environ(), "PEERS_TEST_ROLE="+fakeCodexEscapeChildRole)
	child.Stdout = os.Stdout
	child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := child.Start(); err != nil {
		return nil
	}
	return child
}

// runFakeCodexEscapeChild holds the escaping fake's stdout for a while, so a
// regression that waits for the pipe past the deadline makes the test exceed
// its bound. It reports its pid so the test can end it in cleanup, and exits on
// its own.
func runFakeCodexEscapeChild() int {
	if path := os.Getenv(fakeCodexEscapePidEnv); path != "" {
		_ = os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0o600)
	}
	time.Sleep(6 * time.Second)
	return 0
}

// fakeCodexMessage returns the --message argument, or "".
func fakeCodexMessage(args []string) string {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--message" {
			return args[i+1]
		}
	}
	return ""
}

// fakeCodexBody returns the body from the wrapped envelope, so an order log
// names a delivery by its body.
func fakeCodexBody(args []string) string {
	if lines := strings.SplitN(fakeCodexMessage(args), "\n", 3); len(lines) >= 2 {
		return lines[1]
	}
	return ""
}

func appendFakeCodexOrder(path, line string) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintln(f, line)
	_ = f.Close()
}

// installFakeCodex puts this test binary on PATH as the only codex and makes
// every child run as the fake. It returns the fake's record file path.
func installFakeCodex(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	dir := t.TempDir()
	link := filepath.Join(dir, "codex")
	if err := os.Symlink(exe, link); err != nil {
		t.Fatalf("putting the fake codex on PATH: %v", err)
	}
	if _, err := os.Stat(link); err != nil {
		t.Fatalf("the fake codex link to the test binary %q: %v", exe, err)
	}
	t.Setenv("PATH", dir)
	t.Setenv("PEERS_TEST_ROLE", fakeCodexRole)
	record := filepath.Join(t.TempDir(), "record.json")
	t.Setenv(fakeCodexRecordEnv, record)
	return record
}

// newRealCodexQueueWriter builds a writer over the real run seam and the real
// PATH lookup, with CODEX_HOME captured from home.
func newRealCodexQueueWriter(t *testing.T, home, workDir string) (*codexQueueWriter, *bytes.Buffer) {
	t.Helper()
	env := typeEnv{
		getenv: func(name string) string {
			if name == "CODEX_HOME" {
				return home
			}
			return ""
		},
		workDir: workDir,
	}
	log, logs := testLogger(t)
	w := newCodexQueueWriter(env, identity{name: "billing", stableID: codexStableIDPrefix + codexTestThread}, log, &codexWarnings{})
	return w, logs
}

func readFakeCodexRecord(t *testing.T, path string) fakeCodexRecord {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the fake codex record: %v", err)
	}
	var record fakeCodexRecord
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decoding the fake codex record: %v", err)
	}
	return record
}

func fakeCodexOrderLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("reading the fake codex order log: %v", err)
	}
	trimmed := strings.TrimRight(string(data), "\n")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

func waitForFakeCodexOrder(t *testing.T, path, line string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if slices.Contains(fakeCodexOrderLines(t, path), line) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the fake codex never logged %q; it logged %q", line, fakeCodexOrderLines(t, path))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitFakeCodexPids(t *testing.T, path string) fakeCodexPids {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for {
		data, err := os.ReadFile(path)
		if err == nil {
			var pids fakeCodexPids
			if err := json.Unmarshal(data, &pids); err == nil {
				return pids
			} else {
				lastErr = err
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("the fake codex reported no pids: %v", lastErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitProcessGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for procsig.Alive(pid) {
		if time.Now().After(deadline) {
			t.Fatalf("process %d is still alive after the deadline kill", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestCodexQueueReadsCodexHomeOnce checks that the writer captures CODEX_HOME
// at start, with one read, and keeps an empty value.
func TestCodexQueueReadsCodexHomeOnce(t *testing.T) {
	var names []string
	env := typeEnv{getenv: func(name string) string {
		names = append(names, name)
		return "/codex/home"
	}, workDir: "/work/billing"}
	log, _ := testLogger(t)
	w := newCodexQueueWriter(env, identity{name: "billing", stableID: codexStableIDPrefix + codexTestThread}, log, &codexWarnings{})
	if w.codexHome != "/codex/home" {
		t.Fatalf("codex home = %q, want the value read at start", w.codexHome)
	}
	if !slices.Equal(names, []string{"CODEX_HOME"}) {
		t.Fatalf("the writer read %v at start, want CODEX_HOME once", names)
	}

	empty := typeEnv{getenv: func(string) string { return "" }}
	w = newCodexQueueWriter(empty, identity{name: "billing", stableID: codexStableIDPrefix + codexTestThread}, log, &codexWarnings{})
	if w.codexHome != "" {
		t.Fatalf("codex home = %q, want an empty value kept", w.codexHome)
	}
}

func TestCodexQueueRunsCodexWithTheDelivery(t *testing.T) {
	record := installFakeCodex(t)
	t.Setenv("CODEX_HOME", "/parent/elsewhere")
	home := socktest.Dir(t)
	workDir := t.TempDir()
	w, logs := newRealCodexQueueWriter(t, home, workDir)
	d := codexTestDelivery()
	if out := w.Write(codexTestContext(t), d); out != peers.Accepted {
		t.Fatalf("Write = %v, want accepted; log: %s", out, logs.String())
	}
	got := readFakeCodexRecord(t, record)
	wantText := envelope.Wrap(d.From, d.Text)
	wantArgs := []string{"queue", "--thread", codexTestThread, "--message", wantText, "-C", workDir}
	if !slices.Equal(got.Args, wantArgs) {
		t.Fatalf("codex args = %q, want %q", got.Args, wantArgs)
	}
	if got.CodexHomeEntries != 1 || got.CodexHome != home {
		t.Fatalf("codex CODEX_HOME entries = %d value %q, want one entry %q", got.CodexHomeEntries, got.CodexHome, home)
	}
	logged := logs.String()
	if strings.Contains(logged, codexTestLogMark) {
		t.Fatalf("the message text reached the log: %s", logged)
	}
	if strings.Contains(logged, "could not create PATH aliases") {
		t.Fatalf("the standard error of a success was logged: %s", logged)
	}
	if !strings.Contains(logged, "Queued message 1") {
		t.Fatalf("the queued line of a success is missing from the log: %s", logged)
	}
}

func TestCodexQueueEmptyCodexHomePassesNone(t *testing.T) {
	record := installFakeCodex(t)
	t.Setenv("CODEX_HOME", "/parent/elsewhere")
	w, _ := newRealCodexQueueWriter(t, "", t.TempDir())
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
		t.Fatalf("Write = %v, want accepted", out)
	}
	if got := readFakeCodexRecord(t, record); got.CodexHomeEntries != 0 {
		t.Fatalf("codex CODEX_HOME entries = %d, want none for an empty captured value", got.CodexHomeEntries)
	}
}

func TestCodexQueueMissingThreadIsNotAccepted(t *testing.T) {
	record := installFakeCodex(t)
	t.Setenv(fakeCodexModeEnv, "missing-thread")
	w, _ := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.NotAccepted {
		t.Fatalf("Write = %v, want not accepted", out)
	}
	readFakeCodexRecord(t, record)
}

func TestCodexQueueOtherFailureIsUncertain(t *testing.T) {
	record := installFakeCodex(t)
	t.Setenv(fakeCodexModeEnv, "other-error")
	w, logs := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Uncertain {
		t.Fatalf("Write = %v, want uncertain", out)
	}
	readFakeCodexRecord(t, record)
	logged := logs.String()
	if !strings.Contains(logged, "boom: something else went wrong") {
		t.Fatalf("the standard error of a failed exit is missing from the log: %s", logged)
	}
	if strings.Contains(logged, codexTestLogMark) {
		t.Fatalf("the message text reached the log: %s", logged)
	}
}

func TestCodexQueueNotOnPathIsNotAccepted(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	record := filepath.Join(t.TempDir(), "record.json")
	t.Setenv(fakeCodexRecordEnv, record)
	w, _ := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.NotAccepted {
		t.Fatalf("Write = %v, want not accepted without codex on PATH", out)
	}
	if _, err := os.Stat(record); !os.IsNotExist(err) {
		t.Fatalf("a codex child ran without codex on PATH (record stat error %v)", err)
	}
}

func TestCodexQueueMessageSizeLimit(t *testing.T) {
	sender := codexTestDelivery().From
	overhead := len(envelope.Wrap(sender, ""))
	atLimit := strings.Repeat("a", codexMaxMessageBytes-overhead)
	if got := len(envelope.Wrap(sender, atLimit)); got != codexMaxMessageBytes {
		t.Fatalf("the crafted body composes to %d bytes, want %d", got, codexMaxMessageBytes)
	}

	t.Run("at the limit", func(t *testing.T) {
		record := installFakeCodex(t)
		w, _ := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())
		d := codexTestDelivery()
		d.Text = atLimit
		if out := w.Write(codexTestContext(t), d); out != peers.Accepted {
			t.Fatalf("Write = %v, want accepted at the limit", out)
		}
		got := readFakeCodexRecord(t, record)
		if size := len(fakeCodexMessage(got.Args)); size != codexMaxMessageBytes {
			t.Fatalf("codex got a %d-byte message, want %d", size, codexMaxMessageBytes)
		}
	})

	t.Run("over the limit", func(t *testing.T) {
		log, logs := testLogger(t)
		w := newTestCodexQueueWriter(t, socktest.Dir(t), &codexWarnings{}, log)
		calls := 0
		w.run = func(context.Context, string, []string, []string, string) (int, []byte, []byte, error) {
			calls++
			return 0, nil, nil, nil
		}
		d := codexTestDelivery()
		d.Text = atLimit + "a"
		if out := w.Write(codexTestContext(t), d); out != peers.NotAccepted {
			t.Fatalf("Write = %v, want not accepted over the limit", out)
		}
		if calls != 0 {
			t.Fatalf("the run seam ran %d times for a message over the limit, want none", calls)
		}
		if !strings.Contains(logs.String(), "codex_message_too_long") {
			t.Fatalf("the over-limit log does not use codex_message_too_long: %s", logs.String())
		}
	})
}

// stopPIDOnCleanup ends pid in the test's cleanup when it is still alive, for a
// child that outlives the delivery, such as one that left the process group.
func stopPIDOnCleanup(t *testing.T, pid int) {
	t.Helper()
	t.Cleanup(func() {
		if pid > 1 && procsig.Alive(pid) {
			_ = procsig.SendSignal(pid, syscall.SIGKILL)
		}
	})
}

// stopProcessOnCleanup ends in the test's cleanup the process whose pid a file
// reports, polling briefly because the child writes it after it starts.
func stopProcessOnCleanup(t *testing.T, pidPath string) {
	t.Helper()
	t.Cleanup(func() {
		deadline := time.Now().Add(2 * time.Second)
		for {
			data, err := os.ReadFile(pidPath)
			if err == nil {
				pid, perr := strconv.Atoi(strings.TrimSpace(string(data)))
				if perr == nil && pid > 1 && procsig.Alive(pid) {
					_ = procsig.SendSignal(pid, syscall.SIGKILL)
				}
				return
			}
			if time.Now().After(deadline) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

// TestCodexQueueDeadlineKillsTheProcessGroup checks that a delivery canceled
// at its deadline ends the fake codex together with the child it started, both
// in its process group. The test cancels once the fake reports both pids, so it
// waits on the fake rather than on a fixed duration.
func TestCodexQueueDeadlineKillsTheProcessGroup(t *testing.T) {
	installFakeCodex(t)
	t.Setenv(fakeCodexModeEnv, "hang")
	pidsPath := filepath.Join(t.TempDir(), "pids.json")
	t.Setenv(fakeCodexPidsEnv, pidsPath)
	w, _ := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan peers.Outcome, 1)
	go func() { done <- w.Write(ctx, codexTestDelivery()) }()
	pids := waitFakeCodexPids(t, pidsPath)
	cancel()
	select {
	case out := <-done:
		if out != peers.Uncertain {
			t.Fatalf("Write = %v, want uncertain at the deadline", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write did not return after the deadline")
	}
	waitProcessGone(t, pids.Parent)
	waitProcessGone(t, pids.Child)
}

// TestCodexQueueDeadlineBoundsWaitAfterKill checks that the wait after the
// process-group kill is bounded by the wait delay even when a descendant that
// left the group still holds stdout. The test cancels once the fake reports its
// pids, so the bound is measured from the cancel.
func TestCodexQueueDeadlineBoundsWaitAfterKill(t *testing.T) {
	installFakeCodex(t)
	t.Setenv(fakeCodexModeEnv, "escape")
	pidsPath := filepath.Join(t.TempDir(), "pids.json")
	t.Setenv(fakeCodexPidsEnv, pidsPath)
	w, logs := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan peers.Outcome, 1)
	go func() { done <- w.Write(ctx, codexTestDelivery()) }()
	pids := waitFakeCodexPids(t, pidsPath)
	stopPIDOnCleanup(t, pids.Child)
	cancel()
	start := time.Now()
	select {
	case out := <-done:
		if out != peers.Uncertain {
			t.Fatalf("Write = %v, want uncertain at the deadline; log: %s", out, logs.String())
		}
		if elapsed := time.Since(start); elapsed > 4*time.Second {
			t.Fatalf("Write took %v after the cancel; a descendant holding stdout past the kill was not bounded", elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write did not return after the deadline")
	}
}

// TestCodexQueueSuccessWithLingeringDescendant checks that a codex that exits 0
// while a re-parented descendant still holds its stdout is ACCEPTED: the wait
// delay ends the wait, and the exit status is the direct process's zero.
func TestCodexQueueSuccessWithLingeringDescendant(t *testing.T) {
	installFakeCodex(t)
	t.Setenv(fakeCodexModeEnv, "success-linger")
	escapePidPath := filepath.Join(t.TempDir(), "escape.pid")
	t.Setenv(fakeCodexEscapePidEnv, escapePidPath)
	stopProcessOnCleanup(t, escapePidPath)
	w, logs := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())
	start := time.Now()
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.Accepted {
		t.Fatalf("Write = %v, want accepted after a zero exit; log: %s", out, logs.String())
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("Write took %v; the wait delay did not bound the lingering descendant", elapsed)
	}
}

// TestCodexQueueMissingThreadWithLingeringDescendant checks that a nonzero exit
// whose standard error names a missing thread is not accepted even when a
// re-parented descendant holds stdout: the wait delay ends the wait only after
// the standard error is readable.
func TestCodexQueueMissingThreadWithLingeringDescendant(t *testing.T) {
	installFakeCodex(t)
	t.Setenv(fakeCodexModeEnv, "missing-thread-linger")
	escapePidPath := filepath.Join(t.TempDir(), "escape.pid")
	t.Setenv(fakeCodexEscapePidEnv, escapePidPath)
	stopProcessOnCleanup(t, escapePidPath)
	w, logs := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != peers.NotAccepted {
		t.Fatalf("Write = %v, want not accepted for a missing thread whose stdout a descendant holds; log: %s", out, logs.String())
	}
}

func TestCodexQueueExpiredFallbackOutcome(t *testing.T) {
	if out := codexExpiredFallbackOutcome(true); out != peers.Uncertain {
		t.Fatalf("a sent request past its time limit = %v, want uncertain", out)
	}
	if out := codexExpiredFallbackOutcome(false); out != peers.NotAccepted {
		t.Fatalf("an unsent request past its time limit = %v, want not accepted", out)
	}
}

func TestCodexQueueDeliveriesRunOneAtATimeInOrder(t *testing.T) {
	installFakeCodex(t)
	t.Setenv(fakeCodexModeEnv, "slow")
	orderPath := filepath.Join(t.TempDir(), "order.txt")
	t.Setenv(fakeCodexOrderEnv, orderPath)
	w, _ := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())

	first := codexTestDelivery()
	first.ID = "1"
	first.Text = "first"
	second := codexTestDelivery()
	second.ID = "2"
	second.Text = "second"

	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()
	done := make(chan peers.Outcome, 2)
	go func() { done <- w.Write(ctx1, first) }()
	waitForFakeCodexOrder(t, orderPath, "start first")

	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	go func() { done <- w.Write(ctx2, second) }()

	for i := 0; i < 2; i++ {
		if out := <-done; out != peers.Accepted {
			t.Fatalf("Write = %v, want accepted", out)
		}
	}
	want := []string{"start first", "end first", "start second", "end second"}
	if got := fakeCodexOrderLines(t, orderPath); !slices.Equal(got, want) {
		t.Fatalf("the fake codex saw %q, want %q", got, want)
	}
}

func TestCodexQueueWaitingDeliveryTimesOut(t *testing.T) {
	installFakeCodex(t)
	t.Setenv(fakeCodexModeEnv, "slow")
	orderPath := filepath.Join(t.TempDir(), "order.txt")
	t.Setenv(fakeCodexOrderEnv, orderPath)
	w, _ := newRealCodexQueueWriter(t, socktest.Dir(t), t.TempDir())

	first := codexTestDelivery()
	first.ID = "1"
	first.Text = "first"
	second := codexTestDelivery()
	second.ID = "2"
	second.Text = "second"

	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()
	done := make(chan peers.Outcome, 1)
	go func() { done <- w.Write(ctx1, first) }()
	waitForFakeCodexOrder(t, orderPath, "start first")

	ctx2, cancel2 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel2()
	if out := w.Write(ctx2, second); out != peers.NotAccepted {
		t.Fatalf("Write = %v, want not accepted when the time limit passes while waiting", out)
	}
	if out := <-done; out != peers.Accepted {
		t.Fatalf("the first Write = %v, want accepted", out)
	}
	want := []string{"start first", "end first"}
	if got := fakeCodexOrderLines(t, orderPath); !slices.Equal(got, want) {
		t.Fatalf("the fake codex saw %q, want only the first delivery %q", got, want)
	}
}
