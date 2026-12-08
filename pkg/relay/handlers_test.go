package relay

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const routingKey = "prk_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func keyHash(key string) [32]byte {
	return sha256.Sum256([]byte(key))
}

func doRequest(h http.Handler, method, path, key string, body string, header map[string]string) *httptest.ResponseRecorder {
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for name, value := range header {
		req.Header.Set(name, value)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) relayproto.ErrorBody {
	t.Helper()
	var body relayproto.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}
	if _, err := relayproto.DecodeErrorBody(rec.Body.Bytes()); err != nil {
		t.Fatalf("the error body is not decodable: %v", err)
	}
	return body
}

func TestRoutingAuthenticationOutcomes(t *testing.T) {
	srv, users, _, _, _ := newRoutingServer(t)
	h := srv.Handler()

	rec := doRequest(h, http.MethodGet, relayproto.PathMe, "", "", nil)
	if rec.Code != 401 {
		t.Fatalf("no key: status %d", rec.Code)
	}
	if got := rec.Header().Get("WWW-Authenticate"); got != `Bearer error="invalid_token"` {
		t.Fatalf("WWW-Authenticate = %q", got)
	}
	if body := decodeError(t, rec); body.Error.Code != relayproto.CodeKeyMissing {
		t.Fatalf("code = %q", body.Error.Code)
	}

	rec = doRequest(h, http.MethodGet, relayproto.PathMe, "not-a-key", "", nil)
	if body := decodeError(t, rec); rec.Code != 401 || body.Error.Code != relayproto.CodeKeyMissing {
		t.Fatalf("malformed key: status %d code %q", rec.Code, body.Error.Code)
	}

	unknown := "prk_" + strings.Repeat("b", 52)
	rec = doRequest(h, http.MethodGet, relayproto.PathMe, unknown, "", nil)
	if body := decodeError(t, rec); rec.Code != 401 || body.Error.Code != relayproto.CodeKeyUnknown {
		t.Fatalf("unknown key: status %d code %q", rec.Code, body.Error.Code)
	}

	revoked := "prk_" + strings.Repeat("c", 52)
	users.add(keyHash(revoked), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyRevoked})
	rec = doRequest(h, http.MethodGet, relayproto.PathMe, revoked, "", nil)
	if body := decodeError(t, rec); rec.Code != 401 || body.Error.Code != relayproto.CodeKeyRevoked {
		t.Fatalf("revoked key: status %d code %q", rec.Code, body.Error.Code)
	}

	disabled := "prk_" + strings.Repeat("d", 52)
	users.add(keyHash(disabled), KeyInfo{User: "carol", KeyID: "ghjk6789", State: UserDisabled})
	rec = doRequest(h, http.MethodGet, relayproto.PathMe, disabled, "", nil)
	if body := decodeError(t, rec); rec.Code != 403 || body.Error.Code != relayproto.CodeUserDisabled {
		t.Fatalf("disabled user: status %d code %q", rec.Code, body.Error.Code)
	}
}

func TestRoutingOriginBeforeCredential(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	rec := doRequest(srv.Handler(), http.MethodGet, relayproto.PathMe, "", "", map[string]string{"Origin": "https://example.test"})
	if rec.Code != 400 {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if body := decodeError(t, rec); body.Error.Code != relayproto.CodeBadRequest {
		t.Fatalf("code = %q", body.Error.Code)
	}
}

func TestRoutingVersionAndPathErrors(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	h := srv.Handler()

	rec := doRequest(h, http.MethodGet, "/v1/info", "", "", nil)
	body := decodeError(t, rec)
	if rec.Code != 404 || body.Error.Code != relayproto.CodeUnsupportedVersion {
		t.Fatalf("/v1/info: status %d code %q", rec.Code, body.Error.Code)
	}
	if len(body.Error.Supported) != 1 || body.Error.Supported[0] != 2 {
		t.Fatalf("supported = %v", body.Error.Supported)
	}

	rec = doRequest(h, http.MethodGet, "/v2/nope", "", "", nil)
	if body := decodeError(t, rec); rec.Code != 404 || body.Error.Code != relayproto.CodeNotFound {
		t.Fatalf("unknown path: status %d code %q", rec.Code, body.Error.Code)
	}

	rec = doRequest(h, http.MethodGet, relayproto.PathNonces, "", "", nil)
	if body := decodeError(t, rec); rec.Code != 405 || body.Error.Code != relayproto.CodeMethodNotAllowed {
		t.Fatalf("wrong method: status %d code %q", rec.Code, body.Error.Code)
	}
}

func TestRoutingBodyTooLarge(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	big := strings.Repeat("x", requestBodyLimit+1)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations, routingKey, big, nil)
	if rec.Code != 413 {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
	if body := decodeError(t, rec); body.Error.Code != relayproto.CodeRequestTooLarge {
		t.Fatalf("code = %q", body.Error.Code)
	}
}

func TestRoutingHeadersAndClosing(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	h := srv.Handler()

	rec := doRequest(h, http.MethodGet, relayproto.PathInfo, "", "", nil)
	if rec.Code != 200 {
		t.Fatalf("info status = %d", rec.Code)
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("info Cache-Control = %q", rec.Header().Get("Cache-Control"))
	}
	if rec.Header().Get("Connection") != "close" {
		t.Fatalf("info did not close its connection: Connection = %q", rec.Header().Get("Connection"))
	}
	var info relayproto.InfoResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
		t.Fatalf("decode info: %v", err)
	}
	if len(info.Versions) != 1 || info.Versions[0] != 2 {
		t.Fatalf("info versions = %v", info.Versions)
	}

	rec = doRequest(h, http.MethodGet, relayproto.PathMe, "", "", nil)
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("refusal Cache-Control = %q", rec.Header().Get("Cache-Control"))
	}
	if rec.Header().Get("Connection") != "close" {
		t.Fatalf("a refusal did not close: Connection = %q", rec.Header().Get("Connection"))
	}
	for name := range rec.Header() {
		if strings.HasPrefix(strings.ToLower(name), "access-control-") {
			t.Fatalf("the answer carries %s", name)
		}
	}

	rec = doRequest(h, http.MethodGet, relayproto.PathMe, routingKey, "", nil)
	if rec.Code != 200 {
		t.Fatalf("me status = %d", rec.Code)
	}
	if rec.Header().Get("Connection") == "close" {
		t.Fatal("a successful authenticated answer closed the connection")
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("me Cache-Control = %q", rec.Header().Get("Cache-Control"))
	}
}

func TestMeFields(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{
		Registrations:           7,
		RelayedConnections:      5,
		ControlConnections:      28,
		AttemptsPerMinute:       100,
		DialsPerTargetPerMinute: 20,
		Bandwidth:               1234,
		Quota:                   0,
		QuotaPeriod:             QuotaPeriodWeek,
	}})
	rec := doRequest(srv.Handler(), http.MethodGet, relayproto.PathMe, routingKey, "", nil)
	if rec.Code != 200 {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	resp, err := relayproto.DecodeMe(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode me: %v", err)
	}
	if resp.User != "alice" || resp.KeyID != "abcd1234" {
		t.Fatalf("user/key = %q/%q", resp.User, resp.KeyID)
	}
	if resp.Limits.Registrations != 7 || resp.Limits.RelayedConnections != 5 ||
		resp.Limits.ControlConnections != 28 || resp.Limits.Bandwidth != 1234 {
		t.Fatalf("limits = %+v", resp.Limits)
	}
	if resp.Limits.QuotaPeriod != string(QuotaPeriodWeek) {
		t.Fatalf("quota period = %q", resp.Limits.QuotaPeriod)
	}
	if resp.Usage.QuotaUsed != nil || resp.Usage.QuotaResetsAt != nil {
		t.Fatal("the usage carries quota fields without a quota")
	}
}

func TestNonceForm(t *testing.T) {
	srv, _, clock, _, _ := newRoutingServer(t)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathNonces, routingKey, "", nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	resp, err := relayproto.DecodeNonce(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode nonce: %v", err)
	}
	if resp.ExpiresInMS != nonceLifetime.Milliseconds() {
		t.Fatalf("expires_in_ms = %d", resp.ExpiresInMS)
	}
	srv.ledger.mu.Lock()
	entry, ok := srv.nonces[resp.Nonce]
	srv.ledger.mu.Unlock()
	if !ok {
		t.Fatal("the nonce was not stored")
	}
	if entry.user != "alice" {
		t.Fatalf("the nonce is bound to %q", entry.user)
	}
	if !entry.expires.Equal(clock.Now().Add(nonceLifetime)) {
		t.Fatalf("the nonce expires at %v", entry.expires)
	}
}

func TestPerKeyRates(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{Registrations: 2}})
	h := srv.Handler()
	for i := 0; i < 12; i++ {
		if rec := doRequest(h, http.MethodPost, relayproto.PathNonces, routingKey, "", nil); rec.Code != http.StatusCreated {
			t.Fatalf("nonce %d: status %d", i, rec.Code)
		}
	}
	rec := doRequest(h, http.MethodPost, relayproto.PathNonces, routingKey, "", nil)
	body := decodeError(t, rec)
	if rec.Code != 429 || body.Error.Code != relayproto.CodeRateLimited {
		t.Fatalf("13th nonce: status %d code %q", rec.Code, body.Error.Code)
	}
	if body.Error.RetryAfterMS == nil || *body.Error.RetryAfterMS <= 0 {
		t.Fatal("the refusal carries no retry_after_ms")
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("the refusal carries no Retry-After")
	}
	if rec := doRequest(h, http.MethodGet, relayproto.PathMe, routingKey, "", nil); rec.Code != 200 {
		t.Fatalf("me was limited together with nonces: status %d", rec.Code)
	}
}

// TestPerKeyRatesSeparateKeysOfOneUser checks that two keys of the same relay
// user have their own per-key windows: exhausting one key's nonce rate leaves
// the other key's nonce accepted.
func TestPerKeyRatesSeparateKeysOfOneUser(t *testing.T) {
	srv, users, _, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{Registrations: 2}})
	secondKey := "prk_" + strings.Repeat("e", 52)
	users.add(keyHash(secondKey), KeyInfo{User: "alice", KeyID: "efgh5678", State: KeyValid})
	h := srv.Handler()
	for i := 0; i < 12; i++ {
		if rec := doRequest(h, http.MethodPost, relayproto.PathNonces, routingKey, "", nil); rec.Code != http.StatusCreated {
			t.Fatalf("nonce %d under the first key: status %d", i, rec.Code)
		}
	}
	if rec := doRequest(h, http.MethodPost, relayproto.PathNonces, routingKey, "", nil); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("the first key's window was not exhausted: status %d", rec.Code)
	}
	if rec := doRequest(h, http.MethodPost, relayproto.PathNonces, secondKey, "", nil); rec.Code != http.StatusCreated {
		t.Fatalf("the second key of the same user: status %d, want 201; the keys share one rate window", rec.Code)
	}
}

// TestMeRateLimited checks that the per-key rate covers GET /v2/me, whose
// request past the window is refused 429 rate_limited.
func TestMeRateLimited(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{Registrations: 2}})
	h := srv.Handler()
	for i := 0; i < 12; i++ {
		if rec := doRequest(h, http.MethodGet, relayproto.PathMe, routingKey, "", nil); rec.Code != http.StatusOK {
			t.Fatalf("me %d: status %d", i, rec.Code)
		}
	}
	rec := doRequest(h, http.MethodGet, relayproto.PathMe, routingKey, "", nil)
	body := decodeError(t, rec)
	if rec.Code != http.StatusTooManyRequests || body.Error.Code != relayproto.CodeRateLimited {
		t.Fatalf("me past the per-key window: status %d code %q, want 429 rate_limited", rec.Code, body.Error.Code)
	}
}

func TestRefusalSuppression(t *testing.T) {
	srv, _, clock, sink, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{Registrations: 2}})
	h := srv.Handler()
	for i := 0; i < 12; i++ {
		doRequest(h, http.MethodPost, relayproto.PathNonces, routingKey, "", nil)
	}
	for i := 0; i < 12; i++ {
		doRequest(h, http.MethodPost, relayproto.PathNonces, routingKey, "", nil)
	}
	refused := 0
	for _, event := range sink.recorded() {
		switch e := event.(type) {
		case RequestRefused:
			refused++
			if e.User != "alice" {
				t.Fatalf("a refusal event names %q", e.User)
			}
		case RequestRefusalsSuppressed:
			t.Fatalf("a suppression was emitted before its minute ended: %+v", e)
		}
	}
	if refused != refusalsPerMinute {
		t.Fatalf("RequestRefused events = %d, want %d", refused, refusalsPerMinute)
	}

	clock.Advance(2 * time.Minute)
	srv.flushRefusalWindows()
	suppressed := 0
	for _, event := range sink.recorded() {
		if e, ok := event.(RequestRefusalsSuppressed); ok {
			suppressed += e.Count
		}
	}
	if suppressed != 2 {
		t.Fatalf("suppressed refusals = %d, want 2", suppressed)
	}
}

// postChunked sends a POST whose body is sent with chunked transfer encoding,
// so the request declares no length and the engine can learn the body is over
// the bound only while it reads it.
func postChunked(t *testing.T, ts *httptest.Server, path, key string, payload []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+path, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.ContentLength = -1 // unknown length: the transport sends chunked.
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	return resp
}

// TestKeepaliveBodyTooLargeIs413 checks that a keepalive body that turns out
// larger than 4 KiB while it is read is refused request_too_large, like the
// other endpoints.
func TestKeepaliveBodyTooLargeIs413(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 105)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	registered := readSSEEvent(t, reader, relayproto.EventRegistered)
	event, err := relayproto.DecodeEvent(relayproto.EventRegistered, registered)
	if err != nil {
		t.Fatalf("decode registered: %v", err)
	}
	id := event.(relayproto.Registered).RegistrationID

	answer := postChunked(t, ts, relayproto.PathRegistrations+"/"+id+"/keepalive", bobKey, bytes.Repeat([]byte("x"), 5000))
	defer func() { _ = answer.Body.Close() }()
	if answer.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("keepalive status = %d, want 413", answer.StatusCode)
	}
}

// TestAcceptBodyTooLargeIs413 checks that an accept with a chunked request body
// over the 4 KiB bound is refused request_too_large while it is read, before the
// dial is looked up.
func TestAcceptBodyTooLargeIs413(t *testing.T) {
	_, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	unknown := strings.Repeat("a", 22)
	resp := postChunked(t, ts, relayproto.PathDials+"/"+unknown+"/accept", bobKey, bytes.Repeat([]byte("x"), 5000))
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("accept status = %d: %s", resp.StatusCode, body)
	}
	body, _ := io.ReadAll(resp.Body)
	decoded, err := relayproto.DecodeErrorBody(body)
	if err != nil || decoded.Error.Code != relayproto.CodeRequestTooLarge {
		t.Fatalf("accept code = %q (%v), want request_too_large", decoded.Error.Code, err)
	}
}

// TestDeclineBodyTooLargeIs413 checks that a decline with a chunked request body
// over the 4 KiB bound is refused request_too_large while it is read, before the
// dial is looked up.
func TestDeclineBodyTooLargeIs413(t *testing.T) {
	_, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	unknown := strings.Repeat("a", 22)
	resp := postChunked(t, ts, relayproto.PathDials+"/"+unknown+"/decline", bobKey, bytes.Repeat([]byte("x"), 5000))
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("decline status = %d: %s", resp.StatusCode, body)
	}
	body, _ := io.ReadAll(resp.Body)
	decoded, err := relayproto.DecodeErrorBody(body)
	if err != nil || decoded.Error.Code != relayproto.CodeRequestTooLarge {
		t.Fatalf("decline code = %q (%v), want request_too_large", decoded.Error.Code, err)
	}
}

// TestDialsBodyTooLargeIs413 checks that a dial request body that turns out
// larger than 4 KiB while it is read is refused request_too_large.
func TestDialsBodyTooLargeIs413(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)
	conn, br := dialServe(t, addr)
	defer func() { _ = conn.Close() }()
	writeChunkedRequest(t, conn, relayproto.PathDials, routingKey, bytes.Repeat([]byte("x"), 5000))
	resp := readHTTP(t, br, http.MethodPost)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", resp.StatusCode)
	}
	body := decodeErrorBytes(t, drainResponse(t, resp))
	if body.Error.Code != relayproto.CodeRequestTooLarge {
		t.Fatalf("code = %q, want request_too_large", body.Error.Code)
	}
}

// TestNoncesBodyTooLargeIs413 checks that a nonce request body over 4 KiB while
// read is refused request_too_large.
func TestNoncesBodyTooLargeIs413(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)
	conn, br := dialServe(t, addr)
	defer func() { _ = conn.Close() }()
	writeChunkedRequest(t, conn, relayproto.PathNonces, routingKey, bytes.Repeat([]byte("x"), 5000))
	resp := readHTTP(t, br, http.MethodPost)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", resp.StatusCode)
	}
	body := decodeErrorBytes(t, drainResponse(t, resp))
	if body.Error.Code != relayproto.CodeRequestTooLarge {
		t.Fatalf("code = %q, want request_too_large", body.Error.Code)
	}
}

// writeChunkedRequest writes a POST with a chunked body over conn.
func writeChunkedRequest(t *testing.T, conn net.Conn, path, key string, payload []byte) {
	t.Helper()
	var b bytes.Buffer
	fmt.Fprintf(&b, "POST %s HTTP/1.1\r\nHost: relay.example\r\n", path)
	if key != "" {
		fmt.Fprintf(&b, "Authorization: Bearer %s\r\n", key)
	}
	b.WriteString("Content-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n")
	fmt.Fprintf(&b, "%x\r\n", len(payload))
	b.Write(payload)
	b.WriteString("\r\n0\r\n\r\n")
	if _, err := conn.Write(b.Bytes()); err != nil {
		t.Fatalf("write chunked request: %v", err)
	}
}
