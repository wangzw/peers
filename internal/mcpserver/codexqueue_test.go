package mcpserver

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/envelope"
	"github.com/wangzw/peers/internal/testkit/socktest"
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

func codexTestDelivery() adapter.Delivery {
	return adapter.Delivery{ID: 7, MessageID: codexTestMessage, Sender: "worker@hostA#1a2b3c4d5e6f", Text: codexTestLogMark}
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

// startFakeCodexSocket starts a fake Codex daemon on the home's control socket
// and returns the home. handle answers each client message; a nil answer sends
// nothing.
func startFakeCodexSocket(t *testing.T, handle func(map[string]any) map[string]any) string {
	t.Helper()
	home := socktest.Dir(t)
	sockPath := filepath.Join(home, codexSocketPath)
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		t.Fatalf("creating the control socket directory: %v", err)
	}
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listening on the control socket: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeCodexConn(conn, handle)
		}
	}()
	return home
}

func serveFakeCodexConn(conn net.Conn, handle func(map[string]any) map[string]any) {
	defer func() { _ = conn.Close() }()
	br := bufio.NewReader(conn)
	if err := acceptFakeWebSocket(br, conn); err != nil {
		return
	}
	server := &wsConn{conn: conn, br: br}
	for {
		_, payload, err := server.readFrame()
		if err != nil {
			return
		}
		var msg map[string]any
		if err := json.Unmarshal(payload, &msg); err != nil {
			continue
		}
		reply := handle(msg)
		if reply == nil {
			continue
		}
		encoded, err := json.Marshal(reply)
		if err != nil {
			return
		}
		if err := writeServerText(conn, encoded); err != nil {
			return
		}
	}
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

func TestCodexQueueControlSocketAccepted(t *testing.T) {
	var (
		mu  sync.Mutex
		got map[string]any
	)
	home := startFakeCodexSocket(t, func(msg map[string]any) map[string]any {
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
	if out := w.Write(codexTestContext(t), d); out != adapter.Accepted {
		t.Fatalf("Write = %v, want accepted", out)
	}
	if ran {
		t.Fatal("the accepted socket route ran a codex child")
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
	if want := envelope.Wrap(d.Sender, d.Text); item["text"] != want {
		t.Fatalf("queued text = %q, want the envelope %q", item["text"], want)
	}
	if strings.Contains(logs.String(), codexTestLogMark) {
		t.Fatalf("the message text reached the log: %s", logs.String())
	}
}

func TestCodexQueueControlSocketUnknownThread(t *testing.T) {
	home := startFakeCodexSocket(t, func(msg map[string]any) map[string]any {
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
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != adapter.NotAccepted {
		t.Fatalf("Write = %v, want not accepted", out)
	}
	if ran {
		t.Fatal("a thread the home does not hold was retried on the queue route")
	}
	if strings.Contains(logs.String(), "control socket is unusable") {
		t.Fatal("the unknown-thread answer was reported as a fallback")
	}
}

func TestCodexQueueControlSocketFallsBack(t *testing.T) {
	cases := []struct {
		name string
		// queueReply answers thread/queue/add; initReply answers initialize when
		// non-nil.
		initReply  func() map[string]any
		queueReply func() map[string]any
		reason     string
	}{
		{
			name: "capability refused",
			queueReply: func() map[string]any {
				return rpcErrorReply(float64(1), -32600, "thread/queue/add requires experimentalApi capability")
			},
			reason: "experimentalApi",
		},
		{
			name:       "method not found",
			queueReply: func() map[string]any { return rpcErrorReply(float64(1), -32601, "method not found") },
			reason:     "method not found",
		},
		{
			name:       "unexpected reply shape",
			queueReply: func() map[string]any { return rpcResult(float64(1), map[string]any{}) },
			reason:     "unexpected reply",
		},
		{
			name:      "initialize failed",
			initReply: func() map[string]any { return rpcErrorReply("initialize", -32600, "bad initialize") },
			reason:    "bad initialize",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := startFakeCodexSocket(t, func(msg map[string]any) map[string]any {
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
			if out := w.Write(codexTestContext(t), codexTestDelivery()); out != adapter.Accepted {
				t.Fatalf("Write = %v, want the fallback route's accepted", out)
			}
			if calls != 1 {
				t.Fatalf("the fallback ran codex %d times, want once", calls)
			}
			logged := logs.String()
			if got := strings.Count(logged, "control socket is unusable"); got != 1 {
				t.Fatalf("fallback warnings = %d, want one: %s", got, logged)
			}
			if !strings.Contains(logged, tc.reason) {
				t.Fatalf("the fallback warning does not name %q: %s", tc.reason, logged)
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
	if out := w.Write(codexTestContext(t), codexTestDelivery()); out != adapter.Accepted {
		t.Fatalf("Write = %v, want the fallback route's accepted", out)
	}
	if calls != 1 {
		t.Fatalf("the fallback ran codex %d times, want once", calls)
	}
	if got := strings.Count(logs.String(), "control socket is unusable"); got != 1 {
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
		if out := w.Write(codexTestContext(t), codexTestDelivery()); out != adapter.Accepted {
			t.Fatalf("Write = %v, want accepted", out)
		}
	}
	if got := strings.Count(logs.String(), "control socket is unusable"); got != 1 {
		t.Fatalf("fallback warnings = %d, want one for the process: %s", got, logs.String())
	}
}

func TestCodexQueueControlSocketTimeoutAfterSend(t *testing.T) {
	home := startFakeCodexSocket(t, func(msg map[string]any) map[string]any {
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
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if out := w.Write(ctx, codexTestDelivery()); out != adapter.Uncertain {
		t.Fatalf("Write = %v, want uncertain", out)
	}
	if ran {
		t.Fatal("a request already sent was retried on the queue route")
	}
	if strings.Contains(logs.String(), "control socket is unusable") {
		t.Fatal("a timeout after the request was sent was reported as a fallback")
	}
}
