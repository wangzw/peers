package relayserver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/relayproto"
)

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



// TestSupersessionCrossUserReleasesOldCount checks that a takeover by another
// relay user releases the old user's registration count and counts the new.
func TestSupersessionCrossUserReleasesOldCount(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 40)

	respA, readerA := openTargetRegistration(t, srv, ts, routingKey, f)
	defer func() { _ = respA.Body.Close() }()
	readSSEEvent(t, readerA, relayproto.EventRegistered)

	respB, readerB := openTargetRegistration(t, srv, ts, bobKey, f)
	defer func() { _ = respB.Body.Close() }()
	readSSEEvent(t, readerB, relayproto.EventRegistered)
	readSSEEvent(t, readerA, relayproto.EventSuperseded)

	srv.ledger.mu.Lock()
	alice := srv.ledger.held("alice").registrations
	bob := srv.ledger.held("bob").registrations
	srv.ledger.mu.Unlock()
	if alice != 0 {
		t.Fatalf("alice registrations = %d after being superseded, want 0", alice)
	}
	if bob != 1 {
		t.Fatalf("bob registrations = %d, want 1", bob)
	}
}

// TestSupersessionSameUserKeepsCount checks that a takeover by the same relay
// user leaves that user's single count in place.
func TestSupersessionSameUserKeepsCount(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 41)

	respA, readerA := openTargetRegistration(t, srv, ts, routingKey, f)
	defer func() { _ = respA.Body.Close() }()
	readSSEEvent(t, readerA, relayproto.EventRegistered)
	respB, readerB := openTargetRegistration(t, srv, ts, routingKey, f)
	defer func() { _ = respB.Body.Close() }()
	readSSEEvent(t, readerB, relayproto.EventRegistered)
	readSSEEvent(t, readerA, relayproto.EventSuperseded)

	srv.ledger.mu.Lock()
	alice := srv.ledger.held("alice").registrations
	srv.ledger.mu.Unlock()
	if alice != 1 {
		t.Fatalf("alice registrations = %d after a same-user takeover, want 1", alice)
	}
}



// requestRefusedWith reports whether the sink recorded a RequestRefused.
func requestRefusedWith(sink *recordingSink, code, endpoint string) bool {
	for _, event := range sink.recorded() {
		if ev, ok := event.(RequestRefused); ok && ev.Code == code && ev.Endpoint == endpoint {
			return true
		}
	}
	return false
}

// TestRequestRefusedKeyRevoked checks that a revoked key is reported as a
// RequestRefused of the known user with the endpoint's name, not its path.
func TestRequestRefusedKeyRevoked(t *testing.T) {
	srv, users, _, sink, _ := newRoutingServer(t)
	revoked := "prk_" + strings.Repeat("c", 52)
	users.add(keyHash(revoked), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	rec := doRequest(srv.Handler(), http.MethodGet, relayproto.PathMe, revoked, "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	waitFor(t, func() bool { return requestRefusedWith(sink, string(relayproto.CodeKeyRevoked), "me") })
}
