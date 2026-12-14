package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

// TestOpencodeHTTPClientDoesNotFollowRedirect checks that a 3xx answer is
// returned to the caller and its target is not requested.
func TestOpencodeHTTPClientDoesNotFollowRedirect(t *testing.T) {
	var followed atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		followed.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/elsewhere", http.StatusFound)
	}))
	defer redirecting.Close()

	resp, err := newOpencodeHTTPClient().Get(redirecting.URL)
	if err != nil {
		t.Fatalf("the request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusFound)
	}
	if got := followed.Load(); got != 0 {
		t.Fatalf("the redirect target was requested %d times, want 0", got)
	}
}

// TestOpencodeHTTPClientIgnoresProxy checks that the transport's own Proxy is
// nil, so HTTP_PROXY and HTTPS_PROXY are never consulted. It reads the field
// rather than setting the environment, because http.ProxyFromEnvironment caches
// the environment on first use and a later test's setting would not be seen.
func TestOpencodeHTTPClientIgnoresProxy(t *testing.T) {
	transport, ok := newOpencodeHTTPClient().Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport = %T, want *http.Transport", newOpencodeHTTPClient().Transport)
	}
	if transport.Proxy != nil {
		t.Fatalf("transport.Proxy is set, want nil so HTTP_PROXY and HTTPS_PROXY are ignored")
	}
}

// TestOpencodeHTTPClientOpensEachAttemptOnItsOwnConnection checks that two
// requests use two connections.
func TestOpencodeHTTPClientOpensEachAttemptOnItsOwnConnection(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	client := newOpencodeHTTPClient()
	for i := 0; i < 2; i++ {
		resp, err := client.Get(server.URL)
		if err != nil {
			t.Fatalf("request %d failed: %v", i+1, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	if got := connections.Load(); got != 2 {
		t.Fatalf("connections = %d, want 2", got)
	}
}

// TestOpencodeHTTPClientRefusesNonLoopbackDial checks that a host that is not a
// loopback IP literal is refused before any connection is opened. localhost
// resolves to the server but is refused all the same, because only the literal
// address is accepted.
func TestOpencodeHTTPClientRefusesNonLoopbackDial(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connections.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	_, port, err := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatalf("splitting %q: %v", server.URL, err)
	}
	for _, host := range []string{"localhost", "localhost.", "opencode.invalid"} {
		t.Run(host, func(t *testing.T) {
			before := connections.Load()
			_, err := newOpencodeHTTPClient().Get("http://" + host + ":" + port + "/")
			if err == nil || !strings.Contains(err.Error(), "must be a loopback address") {
				t.Fatalf("error = %v, want the loopback refusal", err)
			}
			if got := connections.Load() - before; got != 0 {
				t.Fatalf("the server was contacted %d times, want 0", got)
			}
		})
	}
}

// TestSyntheticWriterNonLoopbackDialIsNotAccepted checks that a dial the client
// refuses, because the service is not a loopback IP literal, is not accepted
// and never reaches a server. The record check refuses such a URL first, so the
// refusal is driven through the client and the writer's classifier, as a
// redirect target or a bypassed record check would reach it.
func TestSyntheticWriterNonLoopbackDialIsNotAccepted(t *testing.T) {
	log, logs := sessionRecordCapturedLogger()
	writer := &syntheticWriter{log: log, src: serviceRecordSource{path: "/state/opencode/service.json"}}
	_, err := newOpencodeHTTPClient().Get("http://192.0.2.1:9/")
	if err == nil || !errors.Is(err, errOpencodeNotLoopback) {
		t.Fatalf("client error = %v, want the loopback refusal", err)
	}
	if got := writer.classifyClientError(opencodeTestDelivery("hello"), err, false); got != peers.NotAccepted {
		t.Fatalf("outcome = %v, want not accepted", got)
	}
	if got := countSessionLogMessage(t, logs, "refusing to deliver to a non-loopback opencode service"); got != 1 {
		t.Fatalf("the refusal logged %d times, want 1; log:\n%s", got, logs.String())
	}
}

// TestIsLoopbackHost checks the host test. A12 accepts only loopback IP
// literals, so a name such as localhost is refused: it may resolve elsewhere.
func TestIsLoopbackHost(t *testing.T) {
	for _, tc := range []struct {
		host string
		want bool
	}{
		{"localhost", false},
		{"LocalHost", false},
		{"127.0.0.1", true},
		{"::1", true},
		{"127.0.0.2", true},
		{"localhost.", false},
		{"192.0.2.1", false},
		{"opencode.invalid", false},
		{"", false},
	} {
		if got := isLoopbackHost(tc.host); got != tc.want {
			t.Errorf("isLoopbackHost(%q) = %v, want %v", tc.host, got, tc.want)
		}
	}
}

const (
	testOpencodeSessionID = "ses_abc123"
	testOpencodeMessageID = "0f8fad5b-d9cb-469f-a165-70867728950e"
	testOpencodeSender    = "bob@hostB#9f8e7d6c5b4a"
	testOpencodeRecordPID = 4242
	// syntheticTestNoAttemptTimeout marks a writer whose attempts are bounded
	// only by the delivery's time limit.
	syntheticTestNoAttemptTimeout = -1 * time.Second
	// syntheticTestDeliveryLimit is what a test delivery gets when the test does
	// not guard the writer's time limits; only a stuck writer reaches it.
	syntheticTestDeliveryLimit = 30 * time.Second
)

// newSyntheticTestWriter returns a writer backed by a record naming url. The
// writer runs each attempt to the delivery's time limit, so a test that does
// not guard the attempt bound does not fail when the host delays a dial.
func newSyntheticTestWriter(t *testing.T, url string) (*syntheticWriter, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "service.json")
	writeOpencodeRecord(t, path, opencodeTestRecord(url, testOpencodeRecordPID))
	writer := newSyntheticWriter(opencodeTestSource(path, testOpencodeRecordPID), testOpencodeSessionID, newOpencodeHTTPClient(), sessionRecordDiscardLogger()).(*syntheticWriter)
	writer.attemptTimeout = syntheticTestNoAttemptTimeout
	return writer, path
}

// opencodeTestDelivery is one delivery to the test session.
func opencodeTestDelivery(text string) peers.Message {
	return peers.Message{
		ID:   testOpencodeMessageID,
		From: testOpencodeSender,
		Text: text,
	}
}

// decodeOpencodeBody decodes a request body the writer sent.
func decodeOpencodeBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Errorf("reading the request body: %v", err)
		return nil
	}
	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil {
		t.Errorf("decoding the request body %q: %v", body, err)
		return nil
	}
	return fields
}

// answerOpencodeItem answers with the accepted item for the id the request
// carries.
func answerOpencodeItem(t *testing.T, w http.ResponseWriter, id any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if _, err := fmt.Fprintf(w, `{"data":{"id":%q,"sessionID":%q}}`, id, testOpencodeSessionID); err != nil {
		t.Errorf("answering: %v", err)
	}
}

// TestSyntheticWriterRequestShape checks the request the writer sends.
func TestSyntheticWriterRequestShape(t *testing.T) {
	var (
		mu       sync.Mutex
		method   string
		path     string
		user     string
		password string
		authed   bool
		ctype    string
		fields   map[string]any
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		mu.Lock()
		method, path = r.Method, r.URL.Path
		user, password, authed = r.BasicAuth()
		ctype = r.Header.Get("Content-Type")
		fields = body
		mu.Unlock()
		answerOpencodeItem(t, w, body["id"])
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.Accepted {
		t.Fatalf("outcome = %v, want accepted", got)
	}

	mu.Lock()
	defer mu.Unlock()
	if method != http.MethodPost {
		t.Errorf("method = %q, want POST", method)
	}
	wantPath := "/api/session/" + testOpencodeSessionID + "/synthetic"
	if path != wantPath {
		t.Errorf("path = %q, want %q", path, wantPath)
	}
	if !authed || user != opencodeBasicUser || password != opencodeTestPassword {
		t.Errorf("basic auth = (%q, %q, %v), want (%q, the record's password, true)", user, password, authed, opencodeBasicUser)
	}
	if ctype != "application/json" {
		t.Errorf("content type = %q, want application/json", ctype)
	}
	if len(fields) != 5 {
		t.Errorf("body has %d fields %v, want exactly five", len(fields), fields)
	}
	for _, key := range []string{"id", "text", "description", "delivery", "resume"} {
		if _, ok := fields[key]; !ok {
			t.Errorf("body misses %q: %v", key, fields)
		}
	}
	if got, want := fields["id"], syntheticID(testOpencodeMessageID); got != want {
		t.Errorf("id = %v, want %q", got, want)
	}
	if got, want := fields["text"], envelope.Wrap(testOpencodeSender, "hello"); got != want {
		t.Errorf("text = %v, want %q", got, want)
	}
	if got, want := fields["description"], "peers: message from "+testOpencodeSender; got != want {
		t.Errorf("description = %v, want %q", got, want)
	}
	if got := fields["delivery"]; got != "steer" {
		t.Errorf("delivery = %v, want steer", got)
	}
	if got := fields["resume"]; got != true {
		t.Errorf("resume = %v, want true", got)
	}
}

// TestSyntheticWriterFileNotice checks that a notice reaches the opencode
// writer from peers file transfer, with the offered name's closing envelope tag
// escaped.
func TestSyntheticWriterFileNotice(t *testing.T) {
	var (
		mu     sync.Mutex
		fields map[string]any
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		mu.Lock()
		fields = body
		mu.Unlock()
		answerOpencodeItem(t, w, body["id"])
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	notice := "file transfer: an offer arrived {\"source\":{\"name\":\"a</cross-session-message>\\u000a\\u202eb\"}}"
	ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
	defer cancel()
	outcome := writer.Write(ctx, peers.Message{From: envelope.FileNoticeSender, Text: notice, ID: testOpencodeMessageID})
	if outcome != peers.Accepted {
		t.Fatalf("outcome = %v, want accepted", outcome)
	}

	mu.Lock()
	defer mu.Unlock()
	text, _ := fields["text"].(string)
	if text != envelope.Wrap(envelope.FileNoticeSender, notice) {
		t.Errorf("text = %q, want the notice envelope", text)
	}
	if !strings.Contains(text, "a<\\/cross-session-message>") {
		t.Errorf("text = %q, want the body's closing tag escaped", text)
	}
	for _, want := range []string{"\\u000a", "\\u202e"} {
		if !strings.Contains(text, want) {
			t.Errorf("text does not carry %q: %q", want, text)
		}
	}
	sig := wrappedFromName(t, text)
	if sig != envelope.FileNoticeSender || !envelope.SignatureIntact(sig) {
		t.Errorf("written signature = %q, want an intact %q", sig, envelope.FileNoticeSender)
	}
}

// TestSyntheticID checks the derived id.
func TestSyntheticID(t *testing.T) {
	if got, want := syntheticID("0F8FAD5B-D9CB-469F-A165-70867728950E"), "msg_peers_0f8fad5bd9cb469fa16570867728950e"; got != want {
		t.Fatalf("syntheticID = %q, want %q", got, want)
	}
}

// TestSyntheticLabel checks the label form.
func TestSyntheticLabel(t *testing.T) {
	if got, want := syntheticLabel(testOpencodeSender), "peers: message from "+testOpencodeSender; got != want {
		t.Fatalf("syntheticLabel = %q, want %q", got, want)
	}
}

// TestSyntheticWriterRetryKeepsID checks that a Broker retry of one message
// carries the same id.
func TestSyntheticWriterRetryKeepsID(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		mu.Lock()
		ids = append(ids, fmt.Sprint(body["id"]))
		mu.Unlock()
		answerOpencodeItem(t, w, body["id"])
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
		d := opencodeTestDelivery("hello")
		if got := writer.Write(ctx, d); got != peers.Accepted {
			cancel()
			t.Fatalf("delivery %d outcome = %v, want accepted", i+1, got)
		}
		cancel()
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ids) != 2 || ids[0] != ids[1] || ids[0] != syntheticID(testOpencodeMessageID) {
		t.Fatalf("ids = %v, want the same derived id twice", ids)
	}
}

// TestSyntheticWriterOutcomes maps the service's answers onto outcomes.
func TestSyntheticWriterOutcomes(t *testing.T) {
	tests := []struct {
		name     string
		status   int
		body     string
		want     peers.Outcome
		wantErr  string // a log message expected once
		wantNote bool
	}{
		{name: "item", status: http.StatusOK, body: `{"data":{"id":"ID","sessionID":"SID"}}`, want: peers.Accepted},
		{name: "item without text", status: http.StatusOK, body: `{"data":{"id":"ID","sessionID":"SID","type":"synthetic"}}`, want: peers.Accepted},
		{name: "html page", status: http.StatusOK, body: `<html>not the route</html>`, want: peers.Uncertain},
		{name: "json without data", status: http.StatusOK, body: `{}`, want: peers.Uncertain},
		{name: "item of another id", status: http.StatusOK, body: `{"data":{"id":"msg_other","sessionID":"SID"}}`, want: peers.Uncertain},
		{name: "unauthorized", status: http.StatusUnauthorized, want: peers.NotAccepted, wantErr: "opencode_unauthorized", wantNote: true},
		{name: "unknown session", status: http.StatusNotFound, want: peers.NotAccepted},
		{name: "conflict", status: http.StatusConflict, want: peers.NotAccepted, wantErr: "the opencode service holds the message id in another session"},
		{name: "bad request", status: http.StatusBadRequest, want: peers.NotAccepted},
		{name: "unprocessable", status: http.StatusUnprocessableEntity, want: peers.NotAccepted},
		{name: "payload too large", status: http.StatusRequestEntityTooLarge, want: peers.NotAccepted},
		{name: "redirect", status: http.StatusFound, want: peers.Uncertain},
		{name: "server error", status: http.StatusInternalServerError, want: peers.Uncertain},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body := decodeOpencodeBody(t, r)
				text := tc.body
				text = strings.ReplaceAll(text, `"ID"`, fmt.Sprintf("%q", body["id"]))
				text = strings.ReplaceAll(text, `"SID"`, fmt.Sprintf("%q", testOpencodeSessionID))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, text)
			}))
			defer server.Close()

			path := filepath.Join(t.TempDir(), "service.json")
			writeOpencodeRecord(t, path, opencodeTestRecord(server.URL, testOpencodeRecordPID))
			log, logs := sessionRecordCapturedLogger()
			writer := newSyntheticWriter(opencodeTestSource(path, testOpencodeRecordPID), testOpencodeSessionID, newOpencodeHTTPClient(), log).(*syntheticWriter)
			var notices []string
			writer.setNotice(func(text string) { notices = append(notices, text) })

			// Every outcome is decided by the first answer. An uncertain answer
			// would otherwise be retried to the deadline, so the retry wait is
			// replaced by one that refuses: the delivery ends at the first answer,
			// and the limit below is only a watchdog against a stuck writer. A
			// short limit instead keeps the test quick but lets a loaded runner
			// expire before the first attempt opens its connection, where the
			// writer correctly reports not accepted for a request it never sent.
			writer.attemptTimeout = syntheticTestNoAttemptTimeout
			writer.waitBackoff = func(context.Context, time.Duration) bool { return false }
			ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
			defer cancel()
			if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != tc.want {
				t.Fatalf("outcome = %v, want %v", got, tc.want)
			}
			if tc.wantErr != "" {
				if got := countSessionLogMessage(t, logs, tc.wantErr); got != 1 {
					t.Fatalf("%q logged %d times, want 1; log:\n%s", tc.wantErr, got, logs.String())
				}
			}
			if tc.wantNote {
				if len(notices) != 1 {
					t.Fatalf("notices = %v, want one", notices)
				}
				if !strings.Contains(notices[0], path) || !strings.Contains(notices[0], "opencode service restart") {
					t.Fatalf("notice = %q, want the record path and the remedy", notices[0])
				}
			} else if len(notices) != 0 {
				t.Fatalf("notices = %v, want none", notices)
			}
		})
	}
}

// TestSyntheticWriterRetriesAfterServerError checks that a 500 then a 200 is
// accepted, with the same id in both requests.
func TestSyntheticWriterRetriesAfterServerError(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		mu.Lock()
		ids = append(ids, fmt.Sprint(body["id"]))
		count := len(ids)
		mu.Unlock()
		if count == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		answerOpencodeItem(t, w, body["id"])
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.Accepted {
		t.Fatalf("outcome = %v, want accepted", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ids) != 2 || ids[0] != ids[1] {
		t.Fatalf("ids = %v, want two requests with the same id", ids)
	}
}

// TestSyntheticWriterDroppedConnectionRetried checks that a connection closed
// after the request was read is retried with the same id.
func TestSyntheticWriterDroppedConnectionRetried(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		mu.Lock()
		ids = append(ids, fmt.Sprint(body["id"]))
		count := len(ids)
		mu.Unlock()
		if count == 1 {
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				t.Errorf("the test server cannot hijack")
				return
			}
			conn, _, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("hijacking: %v", err)
				return
			}
			_ = conn.Close()
			return
		}
		answerOpencodeItem(t, w, body["id"])
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.Accepted {
		t.Fatalf("outcome = %v, want accepted", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ids) != 2 || ids[0] != ids[1] {
		t.Fatalf("ids = %v, want two requests with the same id", ids)
	}
}

// TestSyntheticWriterUncertainThenRefusalIsUncertain checks that a refusal
// after an uncertain attempt leaves the delivery uncertain.
func TestSyntheticWriterUncertainThenRefusalIsUncertain(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = decodeOpencodeBody(t, r)
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.Uncertain {
		t.Fatalf("outcome = %v, want uncertain", got)
	}
}

// TestSyntheticWriterRetryBackoffDoublesToCap checks the wait before each
// retry: it doubles from opencodeRetryBackoff and stops at opencodeMaxBackoff.
// The injected wait records the schedule, so the test runs without real time.
func TestSyntheticWriterRetryBackoffDoublesToCap(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = decodeOpencodeBody(t, r)
		attempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	var waits []time.Duration
	writer.waitBackoff = func(_ context.Context, d time.Duration) bool {
		waits = append(waits, d)
		return len(waits) < 6
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.Uncertain {
		t.Fatalf("outcome = %v, want uncertain", got)
	}
	want := []time.Duration{
		opencodeRetryBackoff,
		2 * opencodeRetryBackoff,
		4 * opencodeRetryBackoff,
		8 * opencodeRetryBackoff,
		opencodeMaxBackoff,
		opencodeMaxBackoff,
	}
	if len(waits) != len(want) {
		t.Fatalf("waits = %v, want %v", waits, want)
	}
	for i := range want {
		if waits[i] != want[i] {
			t.Fatalf("wait %d = %v, want %v; schedule %v", i, waits[i], want[i], waits)
		}
	}
	if got := attempts.Load(); got != int32(len(waits)) {
		t.Fatalf("attempts = %d, want one per recorded wait (%d)", got, len(waits))
	}
}

// TestSyntheticWriterWaitStopsUnderMinAttempt checks that no retry is waited
// for when less than opencodeMinAttempt is left: the wait function is not
// called.
func TestSyntheticWriterWaitStopsUnderMinAttempt(t *testing.T) {
	writer, _ := newSyntheticTestWriter(t, "http://127.0.0.1:1")
	var waits atomic.Int32
	writer.waitBackoff = func(context.Context, time.Duration) bool {
		waits.Add(1)
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), opencodeMinAttempt/2)
	defer cancel()
	if writer.waitBeforeRetry(ctx, opencodeRetryBackoff) {
		t.Fatalf("waitBeforeRetry allowed another attempt with less than %v left", opencodeMinAttempt)
	}
	if got := waits.Load(); got != 0 {
		t.Fatalf("the wait function was called %d times, want none", got)
	}
}

// TestSyntheticWriterRereadsRecordEachAttempt checks that each attempt reads
// the record again.
func TestSyntheticWriterRereadsRecordEachAttempt(t *testing.T) {
	const newPassword = "rotated-password"
	var (
		mu        sync.Mutex
		passwords []string
	)
	firstSeen := make(chan struct{})
	proceed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		_, password, _ := r.BasicAuth()
		mu.Lock()
		passwords = append(passwords, password)
		count := len(passwords)
		mu.Unlock()
		if count == 1 {
			close(firstSeen)
			<-proceed
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		answerOpencodeItem(t, w, body["id"])
	}))
	defer server.Close()

	writer, path := newSyntheticTestWriter(t, server.URL)
	done := make(chan peers.Outcome, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
		defer cancel()
		done <- writer.Write(ctx, opencodeTestDelivery("hello"))
	}()
	<-firstSeen
	// The service restarted between the attempts and wrote a new password.
	rotated := fmt.Sprintf(`{"url":%q,"pid":%d,"password":%q}`, server.URL, testOpencodeRecordPID, newPassword)
	writeOpencodeRecord(t, path, rotated)
	close(proceed)

	if got := <-done; got != peers.Accepted {
		t.Fatalf("outcome = %v, want accepted", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(passwords) != 2 || passwords[0] != opencodeTestPassword || passwords[1] != newPassword {
		t.Fatalf("passwords = %v, want the old one then the new one", passwords)
	}
}

// TestSyntheticWriterAttemptTimeoutIsUncertain checks that a service that
// never answers leaves the delivery uncertain.
func TestSyntheticWriterAttemptTimeoutIsUncertain(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	writer, _ := newSyntheticTestWriter(t, server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.Uncertain {
		t.Fatalf("outcome = %v, want uncertain", got)
	}
}

// TestSyntheticWriterZeroAttemptTimeoutUsesProductionBound checks that a writer
// built as a struct literal, without newSyntheticWriter, still bounds an
// attempt by opencodeAttemptTimeout.
func TestSyntheticWriterZeroAttemptTimeoutUsesProductionBound(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service.json")
	writeOpencodeRecord(t, path, opencodeTestRecord("http://127.0.0.1:9", testOpencodeRecordPID))
	var remaining time.Duration
	writer := &syntheticWriter{
		src:         opencodeTestSource(path, testOpencodeRecordPID),
		sessionID:   testOpencodeSessionID,
		client:      &http.Client{Transport: deadlineRecordingTransport{remaining: &remaining}},
		log:         sessionRecordDiscardLogger(),
		sem:         make(chan struct{}, 1),
		waitBackoff: waitContext,
	}
	ctx, cancel := context.WithTimeout(context.Background(), opencodeAttemptTimeout+10*time.Second)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.NotAccepted {
		t.Fatalf("outcome = %v, want not accepted", got)
	}
	if remaining <= opencodeAttemptTimeout/2 || remaining > opencodeAttemptTimeout {
		t.Fatalf("the attempt deadline is %v away, want about %v", remaining, opencodeAttemptTimeout)
	}
}

// deadlineRecordingTransport records the request's time left and sends nothing.
type deadlineRecordingTransport struct {
	remaining *time.Duration
}

func (t deadlineRecordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	deadline, ok := req.Context().Deadline()
	if !ok {
		return nil, errors.New("the attempt has no deadline")
	}
	*t.remaining = time.Until(deadline)
	return nil, errors.New("the test transport sent nothing")
}

// TestSyntheticWriterClosedListenerIsNotAccepted checks a refused connection.
func TestSyntheticWriterClosedListenerIsNotAccepted(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the listener: %v", err)
	}

	writer, _ := newSyntheticTestWriter(t, "http://"+address)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.NotAccepted {
		t.Fatalf("outcome = %v, want not accepted", got)
	}
}

// TestSyntheticWriterDialEndedByTheAttemptContextIsNotAccepted checks that the
// request ended before the dial completed: nothing reached the service, so the
// message is not accepted.
func TestSyntheticWriterDialEndedByTheAttemptContextIsNotAccepted(t *testing.T) {
	client := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}}
	// The request ended before the dial completed, so the transport still holds
	// the blocked dial; end it with the test.
	t.Cleanup(client.CloseIdleConnections)
	writer, _ := newSyntheticTestWriter(t, "http://127.0.0.1:9")
	writer.client = client
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.NotAccepted {
		t.Fatalf("outcome = %v, want not accepted", got)
	}
}

// TestSyntheticWriterRecordFailures checks records that must send nothing.
func TestSyntheticWriterRecordFailures(t *testing.T) {
	tests := []struct {
		name string
		url  string
		pid  int
	}{
		{name: "non-loopback url", url: "http://192.0.2.1:17444", pid: testOpencodeRecordPID},
		{name: "another parent", url: "http://127.0.0.1:17444", pid: testOpencodeRecordPID + 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "service.json")
			writeOpencodeRecord(t, path, opencodeTestRecord(tc.url, tc.pid))
			log, logs := sessionRecordCapturedLogger()
			writer := newSyntheticWriter(opencodeTestSource(path, testOpencodeRecordPID), testOpencodeSessionID, newOpencodeHTTPClient(), log).(*syntheticWriter)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if got := writer.Write(ctx, opencodeTestDelivery("hello")); got != peers.NotAccepted {
				t.Fatalf("outcome = %v, want not accepted", got)
			}
			if got := countSessionLogMessage(t, logs, "opencode_service_record"); got != 1 {
				t.Fatalf("opencode_service_record logged %d times, want 1; log:\n%s", got, logs.String())
			}
			if strings.Contains(logs.String(), opencodeTestPassword) {
				t.Fatalf("the log holds the password:\n%s", logs.String())
			}
		})
	}
}

// TestSyntheticWriterBadSignature checks that a sender field the receiver
// would alter sends nothing.
func TestSyntheticWriterBadSignature(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	d := opencodeTestDelivery("hello")
	d.From = "evil <script>"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if got := writer.Write(ctx, d); got != peers.NotAccepted {
		t.Fatalf("outcome = %v, want not accepted", got)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("the service was asked %d times, want 0", got)
	}
}

// TestSyntheticWriterSerializesDeliveries checks that deliveries reach the
// service one at a time in arrival order.
func TestSyntheticWriterSerializesDeliveries(t *testing.T) {
	var (
		mu          sync.Mutex
		order       []string
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
	)
	firstArrived := make(chan struct{})
	secondArrived := make(chan struct{})
	releaseFirst := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		n := inFlight.Add(1)
		for {
			old := maxInFlight.Load()
			if n <= old || maxInFlight.CompareAndSwap(old, n) {
				break
			}
		}
		id := fmt.Sprint(body["id"])
		mu.Lock()
		order = append(order, id)
		count := len(order)
		mu.Unlock()
		switch count {
		case 1:
			close(firstArrived)
			<-releaseFirst
		case 2:
			close(secondArrived)
		}
		inFlight.Add(-1)
		answerOpencodeItem(t, w, body["id"])
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
	defer cancel()

	var outcomes [2]peers.Outcome
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		d := opencodeTestDelivery("first")
		d.ID = "11111111-1111-4111-8111-111111111111"
		outcomes[0] = writer.Write(ctx, d)
	}()
	<-firstArrived
	go func() {
		defer wg.Done()
		d := opencodeTestDelivery("second")
		d.ID = "22222222-2222-4222-8222-222222222222"
		outcomes[1] = writer.Write(ctx, d)
	}()
	select {
	case <-secondArrived:
		t.Fatal("the second delivery reached the service before the first finished")
	case <-time.After(150 * time.Millisecond):
	}
	close(releaseFirst)
	wg.Wait()

	if outcomes[0] != peers.Accepted || outcomes[1] != peers.Accepted {
		t.Fatalf("outcomes = %v, want both accepted", outcomes)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != syntheticID("11111111-1111-4111-8111-111111111111") || order[1] != syntheticID("22222222-2222-4222-8222-222222222222") {
		t.Fatalf("arrival order = %v, want the arrival order", order)
	}
	if got := maxInFlight.Load(); got != 1 {
		t.Fatalf("max deliveries in flight = %d, want 1", got)
	}
}

// TestSyntheticWriterWaitingDeliveryExpires checks that a delivery whose time
// limit passes while it waits is not accepted and sends nothing.
func TestSyntheticWriterWaitingDeliveryExpires(t *testing.T) {
	var requests atomic.Int32
	firstArrived := make(chan struct{})
	releaseFirst := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		if requests.Add(1) == 1 {
			close(firstArrived)
			<-releaseFirst
		}
		answerOpencodeItem(t, w, body["id"])
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	firstDone := make(chan peers.Outcome, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), syntheticTestDeliveryLimit)
		defer cancel()
		firstDone <- writer.Write(ctx, opencodeTestDelivery("first"))
	}()
	<-firstArrived

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery("second")); got != peers.NotAccepted {
		t.Fatalf("waiting delivery outcome = %v, want not accepted", got)
	}
	close(releaseFirst)
	if got := <-firstDone; got != peers.Accepted {
		t.Fatalf("first delivery outcome = %v, want accepted", got)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("the service was asked %d times, want 1", got)
	}
}

// TestSyntheticWriterCarriesLargeText checks that a message near the system's
// size cap is carried intact. The answer echoes the whole text, as the probe
// saw, so the reply nears the frame cap and a reply limit shrunk below it
// fails the test.
func TestSyntheticWriterCarriesLargeText(t *testing.T) {
	text := strings.Repeat("x", envelope.MaxFrameBytes-100)
	var (
		mu       sync.Mutex
		received string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeOpencodeBody(t, r)
		mu.Lock()
		received, _ = body["text"].(string)
		mu.Unlock()
		// The real service echoes data.text in full (#514 item 8).
		w.Header().Set("Content-Type", "application/json")
		reply := map[string]any{"data": map[string]any{
			"id": body["id"], "sessionID": testOpencodeSessionID, "type": "synthetic", "text": body["text"],
		}}
		if err := json.NewEncoder(w).Encode(reply); err != nil {
			t.Errorf("answering: %v", err)
		}
	}))
	defer server.Close()

	writer, _ := newSyntheticTestWriter(t, server.URL)
	if got := writer.Write(t.Context(), opencodeTestDelivery(text)); got != peers.Accepted {
		t.Fatalf("outcome = %v, want accepted", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := envelope.Wrap(testOpencodeSender, text); received != want {
		t.Fatalf("received text of %d bytes, want %d", len(received), len(want))
	}
}

// TestSyntheticWriterLogsNoTextOrPassword checks that neither the message text
// nor the record's password reaches a log record.
func TestSyntheticWriterLogsNoTextOrPassword(t *testing.T) {
	const secret = "the-body-must-not-be-logged"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = decodeOpencodeBody(t, r)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()

	log, logs := sessionRecordCapturedLogger()
	path := filepath.Join(t.TempDir(), "service.json")
	writeOpencodeRecord(t, path, opencodeTestRecord(server.URL, testOpencodeRecordPID))
	writer := newSyntheticWriter(opencodeTestSource(path, testOpencodeRecordPID), testOpencodeSessionID, newOpencodeHTTPClient(), log).(*syntheticWriter)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if got := writer.Write(ctx, opencodeTestDelivery(secret)); got != peers.NotAccepted {
		t.Fatalf("outcome = %v, want not accepted", got)
	}
	logged := logs.String()
	if !strings.Contains(logged, "opencode_unauthorized") || !strings.Contains(logged, path) {
		t.Fatalf("the log misses the unauthorized record:\n%s", logged)
	}
	if strings.Contains(logged, secret) || strings.Contains(logged, opencodeTestPassword) {
		t.Fatalf("the log holds the message text or the password:\n%s", logged)
	}
}

// TestSyntheticWriterEnvelopeShape guards the envelope the receiving session
// reads against a change in the shared composition.
func TestSyntheticWriterEnvelopeShape(t *testing.T) {
	if got := envelope.Wrap("bob", "hi"); !strings.Contains(got, `from-name="bob"`) || !strings.Contains(got, "</cross-session-message>") {
		t.Fatalf("envelope.Wrap = %q", got)
	}
}
