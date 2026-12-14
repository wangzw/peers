package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/inbox"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

func writerTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type deliverCall struct {
	socketPath string
	sig        string
	text       string
	msgID      string
	token      string
	timeout    time.Duration
}

type deliverRecorder struct {
	mu     sync.Mutex
	calls  []deliverCall
	result func(deliverCall) error
}

func (r *deliverRecorder) deliver(_ context.Context, socketPath, sig, text, msgID, token string, timeout time.Duration) error {
	call := deliverCall{socketPath: socketPath, sig: sig, text: text, msgID: msgID, token: token, timeout: timeout}

	r.mu.Lock()
	r.calls = append(r.calls, call)
	result := r.result
	r.mu.Unlock()

	if result != nil {
		return result(call)
	}
	return nil
}

func (r *deliverRecorder) snapshot() []deliverCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]deliverCall(nil), r.calls...)
}

// TestSessionWriterPassesDeliveryArguments checks that write hands the socket
// path, signature, text, message id and token to deliver unchanged and bounds
// the timeout by the context's remaining time, whether or not a token is set.
func TestSessionWriterPassesDeliveryArguments(t *testing.T) {
	const (
		socketPath = "/tmp/peers-session-sock-a1"
		sender     = "api-worker@hostA"
		text       = "hello from the test"
		msgID      = "2b1d6f0e-1111-4b2c-9d3e-0123456789ab"
	)
	for _, tc := range []struct {
		name  string
		token string
	}{
		{name: "with a token", token: "child-token-7f3a"},
		{name: "without a token", token: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &deliverRecorder{}
			w := newSessionWriter(socketPath, tc.token, rec.deliver, writerTestLogger())

			deadline := time.Now().Add(5 * time.Second)
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			defer cancel()
			remaining := time.Until(deadline)

			got := w.write(ctx, peers.Message{ID: msgID, From: sender, Text: text})
			if got != peers.Accepted {
				t.Fatalf("write returned %v, want Accepted", got)
			}

			calls := rec.snapshot()
			if len(calls) != 1 {
				t.Fatalf("deliver called %d times, want 1", len(calls))
			}
			call := calls[0]
			if call.socketPath != socketPath {
				t.Errorf("socket path = %q, want %q", call.socketPath, socketPath)
			}
			if call.sig != sender {
				t.Errorf("signature = %q, want %q", call.sig, sender)
			}
			if call.text != text {
				t.Errorf("text = %q, want %q", call.text, text)
			}
			if call.msgID != msgID {
				t.Errorf("message id = %q, want %q", call.msgID, msgID)
			}
			if call.token != tc.token {
				t.Errorf("token = %q, want %q", call.token, tc.token)
			}
			if call.timeout <= 0 || call.timeout > remaining {
				t.Errorf("timeout = %v, want more than 0 and at most %v", call.timeout, remaining)
			}
		})
	}

	t.Run("without a deadline", func(t *testing.T) {
		rec := &deliverRecorder{}
		w := newSessionWriter(socketPath, "", rec.deliver, writerTestLogger())

		got := w.write(context.Background(), peers.Message{ID: msgID, From: sender, Text: text})
		if got != peers.Accepted {
			t.Fatalf("write returned %v, want Accepted", got)
		}
		calls := rec.snapshot()
		if len(calls) != 1 {
			t.Fatalf("deliver called %d times, want 1", len(calls))
		}
		if calls[0].timeout != 0 {
			t.Errorf("timeout = %v, want 0 with no deadline", calls[0].timeout)
		}
	})
}

// wrappedFromName returns the from-name of a message wrapped by envelope.Wrap.
func wrappedFromName(t *testing.T, text string) string {
	t.Helper()
	const prefix = `<cross-session-message from-name="`
	if !strings.HasPrefix(text, prefix) {
		t.Fatalf("text does not open with the envelope: %q", text)
	}
	sig, _, ok := strings.Cut(strings.TrimPrefix(text, prefix), `"`)
	if !ok {
		t.Fatalf("text has no closing quote after the from-name: %q", text)
	}
	return sig
}

// TestSessionWriterFileNotice checks that a notice reaches the Claude Code
// writer from peers file transfer, with the offered name's closing envelope tag
// escaped and the quoted escape sequences carried through.
func TestSessionWriterFileNotice(t *testing.T) {
	notice := "file transfer: an offer arrived {\"source\":{\"name\":\"a</cross-session-message>\\u000a\\u202eb\"}}"
	rec := &deliverRecorder{}
	w := newSessionWriter("/tmp/peers-notice-sock", "", rec.deliver, writerTestLogger())

	outcome := w.Write(context.Background(), peers.Message{
		From: envelope.FileNoticeSender,
		Text: notice,
		ID:   "2b1d6f0e-1111-4b2c-9d3e-0123456789ab",
	})
	if outcome != peers.Accepted {
		t.Fatalf("outcome = %v, want accepted", outcome)
	}
	calls := rec.snapshot()
	if len(calls) != 1 {
		t.Fatalf("deliver called %d times, want 1", len(calls))
	}
	call := calls[0]
	if call.sig != envelope.FileNoticeSender {
		t.Errorf("signature = %q, want %q", call.sig, envelope.FileNoticeSender)
	}
	if !envelope.SignatureIntact(call.sig) {
		t.Errorf("signature %q is not intact", call.sig)
	}
	if call.text != notice {
		t.Errorf("text = %q, want the notice unchanged", call.text)
	}
	escaped := envelope.EscapeBody(call.text)
	if strings.Contains(escaped, "</cross-session-message>") {
		t.Error("the escaped text still holds a closing envelope tag")
	}
	if !strings.Contains(escaped, "<\\/cross-session-message>") {
		t.Errorf("the escaped text does not hold the escaped tag: %q", escaped)
	}
	for _, want := range []string{"\\u000a", "\\u202e"} {
		if !strings.Contains(call.text, want) {
			t.Errorf("text does not carry %q: %q", want, call.text)
		}
	}
}

// TestSessionWriterMapsOutcomes checks that write maps each Deliver result onto
// the adapter outcome the design's table names, with an unclassified error
// reported Uncertain.
func TestSessionWriterMapsOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want peers.Outcome
	}{
		{name: "written", err: nil, want: peers.Accepted},
		{name: "not written", err: inbox.ErrNotWritten, want: peers.NotAccepted},
		{name: "bad signature", err: inbox.ErrBadSignature, want: peers.NotAccepted},
		{name: "uncertain", err: inbox.ErrUncertain, want: peers.Uncertain},
		{name: "unclassified", err: errors.New("a transport failure"), want: peers.Uncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &deliverRecorder{result: func(deliverCall) error { return tc.err }}
			w := newSessionWriter("/tmp/sock", "", rec.deliver, writerTestLogger())

			got := w.write(context.Background(), peers.Message{ID: "msg-3", From: "a@b", Text: "body"})
			if got != tc.want {
				t.Fatalf("write returned %v, want %v", got, tc.want)
			}
			if calls := rec.snapshot(); len(calls) != 1 {
				t.Fatalf("deliver called %d times, want 1", len(calls))
			}
		})
	}
}

// TestSessionWriterLogsBadSignature checks that a bad signature is logged once
// at Error with the message identifier.
func TestSessionWriterLogsBadSignature(t *testing.T) {
	const (
		msgID  = "0f4c8a2b-2222-4c3d-8e5f-abcdef012345"
		sender = "sender-marker-6a"
		body   = "body-marker-2b"
	)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	rec := &deliverRecorder{result: func(deliverCall) error { return inbox.ErrBadSignature }}
	w := newSessionWriter("/tmp/sock", "", rec.deliver, logger)

	if got := w.write(context.Background(), peers.Message{ID: msgID, From: sender, Text: body}); got != peers.NotAccepted {
		t.Fatalf("write returned %v, want NotAccepted", got)
	}

	records := decodeLogRecords(t, logs.String())
	var errorRecords []map[string]any
	for _, record := range records {
		if record["level"] == "ERROR" {
			errorRecords = append(errorRecords, record)
		}
	}
	if len(errorRecords) != 1 {
		t.Fatalf("got %d Error records, want 1: %s", len(errorRecords), logs.String())
	}
	if got := errorRecords[0]["message_id"]; got != msgID {
		t.Errorf("message_id = %v, want %q", got, msgID)
	}
}

// TestSessionWriterEndedContextSkipsDelivery checks that a context that has
// already ended gives NotAccepted without calling deliver.
func TestSessionWriterEndedContextSkipsDelivery(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{
			name: "cancelled",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, func() {}
			},
		},
		{
			name: "past deadline",
			ctx: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &deliverRecorder{}
			w := newSessionWriter("/tmp/sock", "token", rec.deliver, writerTestLogger())

			ctx, cancel := tc.ctx()
			defer cancel()
			if got := w.write(ctx, peers.Message{ID: "msg", From: "a@b", Text: "body"}); got != peers.NotAccepted {
				t.Fatalf("write returned %v, want NotAccepted", got)
			}
			if calls := rec.snapshot(); len(calls) != 0 {
				t.Fatalf("deliver called %d times, want 0", len(calls))
			}
		})
	}
}

// TestSessionWriterConcurrentWrites checks that concurrent writes each receive
// their own outcome.
func TestSessionWriterConcurrentWrites(t *testing.T) {
	const workers = 64

	outcomes := map[string]peers.Outcome{
		"accepted":    peers.Accepted,
		"notaccepted": peers.NotAccepted,
		"uncertain":   peers.Uncertain,
	}
	errs := map[string]error{
		"accepted":    nil,
		"notaccepted": inbox.ErrNotWritten,
		"uncertain":   inbox.ErrUncertain,
	}
	rec := &deliverRecorder{result: func(call deliverCall) error { return errs[call.text] }}
	w := newSessionWriter("/tmp/sock", "token", rec.deliver, writerTestLogger())

	var wg sync.WaitGroup
	got := make([]peers.Outcome, workers)
	for i := 0; i < workers; i++ {
		kind := []string{"accepted", "notaccepted", "uncertain"}[i%3]
		wg.Add(1)
		go func(i int, kind string) {
			defer wg.Done()
			got[i] = w.write(context.Background(), peers.Message{
				ID:   "msg-" + kind,
				From: "a@b",
				Text: kind,
			})
		}(i, kind)
	}
	wg.Wait()

	for i, kind := range []string{"accepted", "notaccepted", "uncertain"} {
		for j := i; j < workers; j += 3 {
			if got[j] != outcomes[kind] {
				t.Errorf("write %d returned %v, want %v", j, got[j], outcomes[kind])
			}
		}
	}
	if calls := rec.snapshot(); len(calls) != workers {
		t.Fatalf("deliver called %d times, want %d", len(calls), workers)
	}
}

// TestSessionWriterNeverLogsSensitiveData checks that no log record carries the
// child token and that the message body and sender appear at no level above
// Debug.
func TestSessionWriterNeverLogsSensitiveData(t *testing.T) {
	const (
		token  = "token-marker-5d1e"
		body   = "body-marker-9c2a"
		sender = "sender-marker-4b7f"
	)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	for _, err := range []error{nil, inbox.ErrNotWritten, inbox.ErrBadSignature, inbox.ErrUncertain, errors.New("unclassified")} {
		rec := &deliverRecorder{result: func(deliverCall) error { return err }}
		w := newSessionWriter("/tmp/sock", token, rec.deliver, logger)
		w.write(context.Background(), peers.Message{ID: "msg-7", From: sender, Text: body})
	}

	out := logs.String()
	if strings.Contains(out, token) {
		t.Errorf("a log record carries the token: %s", out)
	}
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		if !strings.Contains(line, body) && !strings.Contains(line, sender) {
			continue
		}
		var record struct {
			Level string `json:"level"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decoding a log line: %v", err)
		}
		if record.Level != "DEBUG" {
			t.Errorf("a %s record carries the message: %s", record.Level, line)
		}
	}
}

func decodeLogRecords(t *testing.T, out string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decoding a log line: %v", err)
		}
		records = append(records, record)
	}
	return records
}
