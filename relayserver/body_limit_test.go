package relayserver

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wangzw/peers/relayproto"
)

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
