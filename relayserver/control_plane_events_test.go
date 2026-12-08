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
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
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

// TestSessionsForceCloseRunsCloseFunctions checks that a Shutdown whose context
// has already ended force-closes the long-lived connections that cancellation
// alone does not reach.
func TestSessionsForceCloseRunsCloseFunctions(t *testing.T) {
	s := newSessions()
	closed := make(chan struct{})
	var id uint64
	var ok bool
	id, ok = s.enter(func() {
		s.leave(id)
		close(closed)
	})
	if !ok {
		t.Fatal("sessions.enter refused")
	}
	s.stop()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err := s.wait(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("wait returned %v, want context.Canceled", err)
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the force-close function did not run")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("wait took %v, want well under the force-close grace", elapsed)
	}
}

// TestConnectNonUpgradeClosesConnection checks that a data connection that does
// not upgrade is closed after its 400.
func TestConnectNonUpgradeClosesConnection(t *testing.T) {
	env := newServeDialEnv(t)
	regResp, reader, rid := env.register(t, 70)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, _ := env.dialAccept(t, reader, rid)

	conn, err := net.Dial("tcp", env.addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: relay.example\r\nAuthorization: Bearer %s\r\n\r\n", relayproto.PathConnect, dialerToken); err != nil {
		t.Fatalf("write request: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("the connection stayed open after the 400: %v", err)
	}
}

// TestConnectUsedTokenBeforeUpgrade checks that an already-used token is refused
// with token_used before the request is examined as an upgrade.
func TestConnectUsedTokenBeforeUpgrade(t *testing.T) {
	env := newServeDialEnv(t)
	regResp, reader, rid := env.register(t, 71)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	first, second := env.spliceData(t, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()

	conn, err := net.Dial("tcp", env.addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: relay.example\r\nAuthorization: Bearer %s\r\n\r\n", relayproto.PathConnect, dialerToken); err != nil {
		t.Fatalf("write request: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 token_used", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if decoded, err := relayproto.DecodeErrorBody(body); err != nil || decoded.Error.Code != relayproto.CodeTokenUsed {
		t.Fatalf("code = %q (%v), want token_used", decoded.Error.Code, err)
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

// dialFailedWith reports whether the sink recorded a DialFailed with reason.
func dialFailedWith(sink *recordingSink, reason string) bool {
	for _, event := range sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.CloseReason == reason {
			return true
		}
	}
	return false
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

// TestDialFailedDeclined checks that a declined dial reports DialFailed with
// close_reason declined.
func TestDialFailedDeclined(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 43)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, _ := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+event.(relayproto.Dial).DialID+"/decline", bobKey, `{"reason":"busy"}`, nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("decline status = %d", rec.Code)
	}
	<-dialCh
	waitFor(t, func() bool { return dialFailedWith(sink, "declined") })
}

// TestDialFailedNoAnswer checks that an accepted deadline passing reports
// DialFailed with close_reason no_answer.
func TestDialFailedNoAnswer(t *testing.T) {
	srv, ts, _, clock, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 44)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)
	advanceUntilResult(t, clock, dialCh)
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(sink, "no_answer")
		return ok
	})
	want := netip.MustParseAddr("127.0.0.1")
	if failed.DialerClient != want {
		t.Fatalf("dialer client = %v, want %v", failed.DialerClient, want)
	}
}

// TestDialFailedDialerGone checks that a dialer that abandons its request reports
// DialFailed with close_reason dialer_gone.
func TestDialFailedDialerGone(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 45)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)
	cancel()
	waitFor(t, func() bool { return dialFailedWith(sink, "dialer_gone") })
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
