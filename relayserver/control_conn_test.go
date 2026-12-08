package relayserver

import (
	"bufio"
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

// writeHTTP writes one HTTP/1.1 request on a raw connection.
func writeHTTP(t *testing.T, conn net.Conn, method, path, key string, header map[string]string, body string) {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s HTTP/1.1\r\nHost: relay.example\r\n", method, path)
	if key != "" {
		fmt.Fprintf(&b, "Authorization: Bearer %s\r\n", key)
	}
	for name, value := range header {
		fmt.Fprintf(&b, "%s: %s\r\n", name, value)
	}
	if body != "" {
		fmt.Fprintf(&b, "Content-Length: %d\r\n", len(body))
	}
	b.WriteString("\r\n")
	b.WriteString(body)
	if _, err := io.WriteString(conn, b.String()); err != nil {
		t.Fatalf("write request: %v", err)
	}
}

// readHTTP reads one response on a raw connection.
func readHTTP(t *testing.T, br *bufio.Reader, method string) *http.Response {
	t.Helper()
	resp, err := http.ReadResponse(br, &http.Request{Method: method})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp
}

// drainResponse reads and closes a response body.
func drainResponse(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	_ = resp.Body.Close()
	return body
}

// shutdownServe stops a served engine and checks that Serve returns.
func shutdownServe(t *testing.T, srv *Server, errCh <-chan error) {
	t.Helper()
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("Serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after Shutdown")
	}
}

// dialServe opens a raw connection to a served engine.
func dialServe(t *testing.T, addr string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return conn, bufio.NewReader(conn)
}

// TestServeKeepAliveConnectionServesRepeatedRequests checks that a keep-alive
// connection stays admitted and serves its second request.
func TestServeKeepAliveConnectionServesRepeatedRequests(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)

	conn, br := dialServe(t, addr)
	defer func() { _ = conn.Close() }()

	writeHTTP(t, conn, http.MethodPost, relayproto.PathNonces, routingKey, nil, "")
	resp := readHTTP(t, br, http.MethodPost)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("nonce status = %d", resp.StatusCode)
	}
	drainResponse(t, resp)

	if got := srv.Snapshot().Connections; got != 1 {
		t.Fatalf("Connections = %d while the connection is open, want 1", got)
	}

	writeHTTP(t, conn, http.MethodGet, relayproto.PathMe, routingKey, nil, "")
	resp = readHTTP(t, br, http.MethodGet)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("me status = %d", resp.StatusCode)
	}
	me, err := relayproto.DecodeMe(drainResponse(t, resp))
	if err != nil {
		t.Fatalf("the second request answered no MeResponse: %v", err)
	}
	if me.User != "alice" {
		t.Fatalf("me user = %q", me.User)
	}

	if got := srv.Snapshot().Connections; got != 1 {
		t.Fatalf("Connections = %d after the second request, want 1", got)
	}
}

// TestServeMaxConnectionsCountsIdleConnection checks that an authenticated
// keep-alive connection holds its place against MaxConnections.
func TestServeMaxConnectionsCountsIdleConnection(t *testing.T) {
	cfg := validConfig()
	cfg.MaxConnections = 1
	cfg.MaxUnauthenticated = 1
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	srv, err := New(cfg, Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		DialerTagKey: [32]byte{1},
		Clock:        newFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)

	first, firstBR := dialServe(t, addr)
	defer func() { _ = first.Close() }()
	writeHTTP(t, first, http.MethodPost, relayproto.PathNonces, routingKey, nil, "")
	resp := readHTTP(t, firstBR, http.MethodPost)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("first nonce status = %d", resp.StatusCode)
	}
	drainResponse(t, resp)

	if got := srv.Snapshot().Connections; got != 1 {
		t.Fatalf("Connections = %d, want 1", got)
	}

	second, secondBR := dialServe(t, addr)
	defer func() { _ = second.Close() }()
	writeHTTP(t, second, http.MethodGet, relayproto.PathInfo, "", nil, "")
	resp = readHTTP(t, secondBR, http.MethodGet)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("second connection status = %d, want 503", resp.StatusCode)
	}
	body := decodeErrorBytes(t, drainResponse(t, resp))
	if body.Error.Code != relayproto.CodeRelayFull || body.Error.Limit != relayproto.LimitMaxConnections {
		t.Fatalf("second connection body = %+v", body.Error)
	}
}

// decodeErrorBytes checks an error body read from a raw connection.
func decodeErrorBytes(t *testing.T, data []byte) relayproto.ErrorBody {
	t.Helper()
	body, err := relayproto.DecodeErrorBody(data)
	if err != nil {
		t.Fatalf("decode error body %q: %v", string(data), err)
	}
	return body
}

// TestControlConnectionLimitRefuses checks that the user's control-connection
// limit refuses the request that would exceed it and that /v2/me reports the
// held count.
func TestControlConnectionLimitRefuses(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{ControlConnections: 1, Registrations: 4}})
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)

	first, firstBR := dialServe(t, addr)
	defer func() { _ = first.Close() }()
	writeHTTP(t, first, http.MethodPost, relayproto.PathNonces, routingKey, nil, "")
	if resp := readHTTP(t, firstBR, http.MethodPost); resp.StatusCode != http.StatusCreated {
		t.Fatalf("first nonce status = %d", resp.StatusCode)
	} else {
		drainResponse(t, resp)
	}

	writeHTTP(t, first, http.MethodGet, relayproto.PathMe, routingKey, nil, "")
	resp := readHTTP(t, firstBR, http.MethodGet)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("me status = %d", resp.StatusCode)
	}
	me, err := relayproto.DecodeMe(drainResponse(t, resp))
	if err != nil {
		t.Fatalf("decode me: %v", err)
	}
	if me.Usage.ControlConnections != 1 {
		t.Fatalf("usage.control_connections = %d, want 1", me.Usage.ControlConnections)
	}

	second, secondBR := dialServe(t, addr)
	defer func() { _ = second.Close() }()
	writeHTTP(t, second, http.MethodPost, relayproto.PathNonces, routingKey, nil, "")
	resp = readHTTP(t, secondBR, http.MethodPost)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second connection status = %d, want 429", resp.StatusCode)
	}
	body := decodeErrorBytes(t, drainResponse(t, resp))
	if body.Error.Code != relayproto.CodeUserLimit || body.Error.Limit != relayproto.LimitControlConnections {
		t.Fatalf("second connection body = %+v", body.Error)
	}
}

// TestControlConnectionIdleDirectIsCharged checks that an idle direct
// connection holds its control-connection place until it closes.
func TestControlConnectionIdleDirectIsCharged(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{ControlConnections: 1, Registrations: 4}})
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)

	first, firstBR := dialServe(t, addr)
	defer func() { _ = first.Close() }()
	writeHTTP(t, first, http.MethodGet, relayproto.PathMe, routingKey, nil, "")
	if resp := readHTTP(t, firstBR, http.MethodGet); resp.StatusCode != http.StatusOK {
		t.Fatalf("first me status = %d", resp.StatusCode)
	} else {
		drainResponse(t, resp)
	}

	// The first connection is idle now, but a direct connection is charged until
	// it closes.
	second, secondBR := dialServe(t, addr)
	defer func() { _ = second.Close() }()
	writeHTTP(t, second, http.MethodGet, relayproto.PathMe, routingKey, nil, "")
	if resp := readHTTP(t, secondBR, http.MethodGet); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second me status = %d, want 429", resp.StatusCode)
	} else {
		drainResponse(t, resp)
	}
}

// TestControlConnectionSlotReturnedOnClose checks that closing a direct
// control connection returns its control-connection place, so a later
// connection is admitted.
func TestControlConnectionSlotReturnedOnClose(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.ledger.setLimits(fixedLimits{limits: Limits{ControlConnections: 1, Registrations: 4}})
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)

	first, firstBR := dialServe(t, addr)
	writeHTTP(t, first, http.MethodGet, relayproto.PathMe, routingKey, nil, "")
	if resp := readHTTP(t, firstBR, http.MethodGet); resp.StatusCode != http.StatusOK {
		t.Fatalf("first me status = %d", resp.StatusCode)
	} else {
		drainResponse(t, resp)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first: %v", err)
	}
	waitFor(t, func() bool { return srv.Snapshot().Connections == 0 })

	second, secondBR := dialServe(t, addr)
	defer func() { _ = second.Close() }()
	writeHTTP(t, second, http.MethodGet, relayproto.PathMe, routingKey, nil, "")
	if resp := readHTTP(t, secondBR, http.MethodGet); resp.StatusCode != http.StatusOK {
		t.Fatalf("second me status = %d after the first connection closed, want 200", resp.StatusCode)
	} else {
		drainResponse(t, resp)
	}
}

// TestSplicedConnectionsCountReturnsToZero checks that closing both ends of a
// spliced relayed connection, and the registration stream, returns the
// open-connection count to zero. It runs over a served listener so admission
// tracks each connection.
func TestSplicedConnectionsCountReturnsToZero(t *testing.T) {
	env := newServeDialEnv(t)
	// Close the control connections after each answer, so only the
	// registration stream and the two data connections stay open.
	env.client.Transport = &http.Transport{DisableKeepAlives: true}
	regResp, reader, rid := env.register(t, 64)
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	first, second := env.spliceData(t, dialerToken, targetToken)
	if err := first.WriteBinary([]byte("x")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readBinaryFrame(t, second); string(got) != "x" {
		t.Fatalf("forwarded %q", got)
	}
	_ = regResp.Body.Close()
	_ = first.Close()
	_ = second.Close()
	waitFor(t, func() bool { return env.srv.Snapshot().Connections == 0 })
}

// TestControlConnectionIdleGatewayIsNotCharged checks that a request behind a
// trusted gateway is charged while it runs and that an idle gateway connection
// holds nothing.
func TestControlConnectionIdleGatewayIsNotCharged(t *testing.T) {
	cfg := validConfig()
	cfg.TrustedGateways = []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	srv, err := New(cfg, Deps{
		Users:        users,
		Limits:       fixedLimits{limits: Limits{ControlConnections: 1, Registrations: 4}},
		DialerTagKey: [32]byte{1},
		Clock:        newFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)

	gateway := map[string]string{"X-Forwarded-For": "203.0.113.9"}
	first, firstBR := dialServe(t, addr)
	defer func() { _ = first.Close() }()
	writeHTTP(t, first, http.MethodGet, relayproto.PathMe, routingKey, gateway, "")
	resp := readHTTP(t, firstBR, http.MethodGet)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first me status = %d", resp.StatusCode)
	}
	me, err := relayproto.DecodeMe(drainResponse(t, resp))
	if err != nil {
		t.Fatalf("decode me: %v", err)
	}
	if me.Usage.ControlConnections != 1 {
		t.Fatalf("usage.control_connections = %d while the gateway request runs, want 1", me.Usage.ControlConnections)
	}

	// The first request has ended, so an idle gateway connection holds nothing.
	second, secondBR := dialServe(t, addr)
	defer func() { _ = second.Close() }()
	writeHTTP(t, second, http.MethodGet, relayproto.PathMe, routingKey, gateway, "")
	if resp := readHTTP(t, secondBR, http.MethodGet); resp.StatusCode != http.StatusOK {
		t.Fatalf("second me status = %d, want 200", resp.StatusCode)
	} else {
		drainResponse(t, resp)
	}
}
