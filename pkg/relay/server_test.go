package relay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

func validConfig() Config {
	cfg := DefaultConfig()
	cfg.Address = "relay.example:443"
	cfg.Mode = ModeOff
	cfg.TLS = nil
	return cfg
}

func validDeps() Deps {
	var key [32]byte
	key[0] = 1
	return Deps{
		Users:        newMemUsers(),
		Limits:       fixedLimits{limits: DefaultLimits()},
		DialerTagKey: key,
	}
}

// fixedLimits is a LimitSource whose answers a test sets.
type fixedLimits struct {
	limits Limits
}

func (f fixedLimits) LimitsFor(string) Limits { return f.limits }

// memUsers is an in-memory UserSource.
type memUsers struct {
	mu    sync.RWMutex
	keys  map[[32]byte]KeyInfo
	users map[string]bool
}

func newMemUsers() *memUsers {
	return &memUsers{keys: map[[32]byte]KeyInfo{}, users: map[string]bool{}}
}

func (m *memUsers) add(hash [32]byte, info KeyInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.keys[hash] = info
	m.users[info.User] = true
}

func (m *memUsers) Lookup(hash [32]byte) (KeyInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	info, ok := m.keys[hash]
	return info, ok
}

func (m *memUsers) HasUser(user string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.users[user]
}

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

// usageFor returns the snapshot record for user, or false.
func usageFor(snap Snapshot, user string) (UsageRecord, bool) {
	for _, record := range snap.Usage {
		if record.User == user {
			return record, true
		}
	}
	return UsageRecord{}, false
}

// TestSetUsersDropsDepartedUsersUsage checks that adopting a source that no
// longer holds a relay user drops that user's usage counters.
func TestSetUsersDropsDepartedUsersUsage(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	srv.meter.add("bob", 5)
	if _, ok := usageFor(srv.Snapshot(), "bob"); !ok {
		t.Fatal("bob has no usage before the adoption")
	}

	next := newMemUsers()
	next.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	finish := srv.SetUsers(next)
	finish()

	if _, ok := usageFor(srv.Snapshot(), "bob"); ok {
		t.Fatal("bob's usage was kept after a source that does not hold bob was adopted")
	}
}

// errorOf decodes an error body from a response.
func errorOf(t *testing.T, resp *http.Response) relayproto.ErrorBody {
	t.Helper()
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	decoded, err := relayproto.DecodeErrorBody(body)
	if err != nil {
		t.Fatalf("decode error body %q: %v", body, err)
	}
	return decoded
}

// userLimits is a mutable per-user LimitSource for tests that change a limit
// between a dial and its splice.
type userLimits struct {
	mu     sync.Mutex
	byUser map[string]Limits
	def    Limits
}

func newUserLimits() *userLimits {
	return &userLimits{byUser: map[string]Limits{}, def: DefaultLimits()}
}

func (u *userLimits) LimitsFor(user string) Limits {
	u.mu.Lock()
	defer u.mu.Unlock()
	if limits, ok := u.byUser[user]; ok {
		return limits
	}
	return u.def
}

func (u *userLimits) set(user string, limits Limits) {
	u.mu.Lock()
	u.byUser[user] = limits
	u.mu.Unlock()
}

// TestReconfigureAppliesRelayLimit checks that a Reconfigure lowering the
// relay-wide relayed-connection ceiling refuses the next dial as relay_full.
func TestReconfigureAppliesRelayLimit(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	cfg.MaxRelayedConnections = 1
	if err := srv.Reconfigure(cfg); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	target := newRegFixture(t, srv.config().Address, 81)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)
	dialerToken, targetToken := dialAcceptOn(t, srv, ts, reader, target.rid)
	first, second := openBoth(t, ts, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()

	call := advanceUntilResult(t, clock, startDialPerforming(context.Background(), ts, routingKey, target.rid))
	if call.err != nil {
		t.Fatalf("dial: %v", call.err)
	}
	body, err := relayproto.DecodeErrorBody(call.body)
	if err != nil {
		t.Fatalf("decode dial answer %q: %v", call.body, err)
	}
	if body.Error.Code != relayproto.CodeRelayFull || body.Error.Limit != relayproto.LimitMaxRelayedConnections {
		t.Fatalf("dial after Reconfigure: status %d code %q limit %q, want relay_full max_relayed_connections", call.status, body.Error.Code, body.Error.Limit)
	}
}

// TestRunMinuteSavesUsage checks that the per-minute loop writes usage to the
// store.
func TestRunMinuteSavesUsage(t *testing.T) {
	srv, _, clock, _, store := newRoutingServer(t)
	_, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)
	clock.WaitArmedFor(t, time.Minute)
	srv.meter.add("alice", 5)
	before := store.calls()
	clock.Advance(time.Minute)
	waitFor(t, func() bool { return store.calls() > before })
}

// TestKeepaliveResetsRegistrationTimeout checks that a keepalive outside the
// five-second spacing restarts the registration timeout, so the registration
// outlives its original deadline.
func TestKeepaliveResetsRegistrationTimeout(t *testing.T) {
	srv, _, clock, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 82)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), routingKey), f.rid)
	resp, reader := openRegistration(t, ts, routingKey, body)
	defer func() { _ = resp.Body.Close() }()
	data := readSSEEvent(t, reader, relayproto.EventRegistered)
	event, err := relayproto.DecodeEvent(relayproto.EventRegistered, data)
	if err != nil {
		t.Fatalf("decode registered: %v", err)
	}
	regID := event.(relayproto.Registered).RegistrationID

	clock.WaitArmedFor(t, cfg.RegistrationTimeout)
	// Six seconds is past the five-second spacing the design states, so this
	// keepalive must restart the registration timeout.
	clock.Advance(6 * time.Second)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", routingKey, "", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("keepalive status = %d", rec.Code)
	}
	// The keepalive must arm a fresh RegistrationTimeout; without the reset no
	// such timer appears and the wait below fails.
	clock.WaitArmedFor(t, cfg.RegistrationTimeout)
	// Go past the original deadline but not the reset one: only the reset keeps
	// the registration open here.
	clock.Advance(cfg.RegistrationTimeout - 6*time.Second + time.Second)
	rec = doRequest(srv.Handler(), http.MethodPost, relayproto.PathRegistrations+"/"+regID+"/keepalive", routingKey, "", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("keepalive after the original deadline status = %d, the reset did not hold the registration open", rec.Code)
	}
}

// TestAuthenticatedNotFoundClosesConnection checks that an authenticated 404
// closes the connection after its answer.
func TestAuthenticatedNotFoundClosesConnection(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, errCh := serveOn(t, srv)
	defer shutdownServe(t, srv, errCh)
	conn, br := dialServe(t, addr)
	defer func() { _ = conn.Close() }()
	unknown := strings.Repeat("a", 22)
	if _, err := io.WriteString(conn, "POST "+relayproto.PathRegistrations+"/"+unknown+"/keepalive HTTP/1.1\r\nHost: relay.example\r\nAuthorization: Bearer "+routingKey+"\r\nContent-Length: 0\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	resp := readHTTP(t, br, http.MethodPost)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
	_ = drainResponse(t, resp)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("the connection stayed open after an authenticated 404: %v", err)
	}
}

// dialAcceptOn dials one registration, accepts it and returns both data tokens.
func dialAcceptOn(t *testing.T, srv *Server, ts *httptest.Server, reader *bufio.Reader, rid string) (string, string) {
	t.Helper()
	dialCh := startDialPerforming(context.Background(), ts, routingKey, rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+notification.DialID+"/accept", bobKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	accept, err := relayproto.DecodeAcceptResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}
	call := <-dialCh
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	return dialResp.Token, accept.Token
}

// openBoth opens both data connections and returns them once joined.
func openBoth(t *testing.T, ts *httptest.Server, dialerToken, targetToken string) (*relayws.Conn, *relayws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	first, second := <-results, <-results
	if first.err != nil {
		t.Fatalf("first data connection: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second data connection: %v", second.err)
	}
	return first.conn, second.conn
}

// TestDialRefusedNotifiesRegistration checks that a dial refused because the
// target holds the most relayed connections writes dial_refused on the target's
// registration stream.
func TestDialRefusedNotifiesRegistration(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	limits := newUserLimits()
	srv.ledger.setLimits(limits)
	target := newRegFixture(t, srv.config().Address, 83)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	// Take the target's one relayed connection, then cap the target at one
	// while the dialer keeps its headroom.
	dialerToken, targetToken := dialAcceptOn(t, srv, ts, reader, target.rid)
	first, second := openBoth(t, ts, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	// Let the first connection's handshake share window expire, so the second
	// dial is refused by the target's relayed-connection limit rather than its
	// share of the target.
	clock.Advance(handshakeWindow + time.Second)
	limits.set("bob", Limits{RelayedConnections: 1})

	// A second dial to the capped target is refused and the target is told.
	startDialPerforming(context.Background(), ts, routingKey, target.rid)
	data := readSSEEvent(t, reader, relayproto.EventDialRefused)
	event, err := relayproto.DecodeEvent(relayproto.EventDialRefused, data)
	if err != nil {
		t.Fatalf("decode dial_refused: %v", err)
	}
	if event.(relayproto.DialRefused).Limit != relayproto.LimitRelayedConnections {
		t.Fatalf("dial_refused limit = %q", event.(relayproto.DialRefused).Limit)
	}
}

// TestExpiredTokenRefused checks that a data connection presenting a token past
// its expiry is refused token_expired.
func TestExpiredTokenRefused(t *testing.T) {
	env := newServeDialEnv(t)
	_, targetToken, err := benchmarkDial(env.srv, 0)
	if err != nil {
		t.Fatalf("seed dial: %v", err)
	}
	env.clock.Advance(env.srv.config().TokenLifetime + time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := openDataConnAddr(ctx, env.addr, targetToken)
	if result.err == nil {
		_ = result.conn.Close()
		t.Fatal("an expired token completed the data-connection handshake")
	}
	if result.resp == nil || result.resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %v, want 401 token_expired", result.resp)
	}
	if body := errorOf(t, result.resp); body.Error.Code != relayproto.CodeTokenExpired {
		t.Fatalf("code = %q, want token_expired", body.Error.Code)
	}
}

// TestSpliceRefusalTargetBusy checks that a splice refused because the target
// reached its relayed-connection limit answers both data connections
// target_unavailable target_busy.
func TestSpliceRefusalTargetBusy(t *testing.T) {
	env := newServeDialEnv(t)
	limits := newUserLimits()
	env.srv.ledger.setLimits(limits)
	regResp, reader, rid := env.register(t, 86)
	defer func() { _ = regResp.Body.Close() }()

	// One relayed connection already counts against the target.
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	first, second := env.spliceData(t, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()

	// Keep headroom for the second dial to pass its checks, then lower the
	// target's ceiling before its data connections splice.
	limits.set("bob", Limits{RelayedConnections: 4})
	secondDialer, secondTarget := env.dialAccept(t, reader, rid)
	limits.set("bob", Limits{RelayedConnections: 1})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConnAddr(ctx, env.addr, secondDialer) }()
	go func() { results <- openDataConnAddr(ctx, env.addr, secondTarget) }()
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatal("a data connection was accepted past the target's relayed-connection limit")
		}
		if result.resp == nil || result.resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %v, want 503 target_busy", result.resp)
		}
		body := errorOf(t, result.resp)
		if body.Error.Code != relayproto.CodeTargetUnavailable || body.Error.Cause != relayproto.CauseTargetBusy {
			t.Fatalf("code = %q cause = %q, want target_unavailable target_busy", body.Error.Code, body.Error.Cause)
		}
	}
}

// selfDialAdmissionWait bounds how long a test waits for a same-user dial to be
// refused at the request before taking the relay to have admitted it.
const selfDialAdmissionWait = 2 * time.Second

// acceptSelfDial accepts the dial the registration just received and returns
// its two data tokens and the admitted dial's answer.
func acceptSelfDial(t *testing.T, ts *httptest.Server, reader *bufio.Reader, key string, dialCh <-chan dialCall) (string, string, dialCall) {
	t.Helper()
	data := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, data)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)

	req, err := http.NewRequest(http.MethodPost, ts.URL+relayproto.PathDials+"/"+notification.DialID+"/accept", nil)
	if err != nil {
		t.Fatalf("new accept request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("accept request: %v", err)
	}
	acceptBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("accept status = %d: %s", resp.StatusCode, acceptBody)
	}
	accept, err := relayproto.DecodeAcceptResponse(acceptBody)
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial response: %v", err)
	}
	return dialResp.Token, accept.Token, call
}

// joinDataConn opens both data connections of an accepted dial and returns them
// joined, failing the test when either is refused.
func joinDataConn(t *testing.T, ts *httptest.Server, dialerToken, targetToken string) (*relayws.Conn, *relayws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	first, second := <-results, <-results
	if first.err != nil {
		t.Fatalf("first data connection: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second data connection: %v", second.err)
	}
	return first.conn, second.conn
}

// joinRefusal opens both data connections of an accepted dial and returns the
// refusal both received, failing the test when either is joined.
func joinRefusal(t *testing.T, ts *httptest.Server, dialerToken, targetToken string) relayproto.ErrorObject {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	var refusal relayproto.ErrorObject
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatal("a data connection joined a dial that was expected to be refused")
		}
		if result.resp == nil {
			t.Fatalf("data connection %d: %v", i+1, result.err)
		}
		refusal = errorOf(t, result.resp).Error
	}
	return refusal
}

// admitSelfDial starts and accepts a same-user dial without joining its data
// connections, returning its tokens.
func admitSelfDial(t *testing.T, ts *httptest.Server, reader *bufio.Reader, key, rid string) (string, string) {
	t.Helper()
	dialCh := startDialPerforming(context.Background(), ts, key, rid)
	dialerToken, targetToken, _ := acceptSelfDial(t, ts, reader, key, dialCh)
	return dialerToken, targetToken
}

// joinSelfDial dials a registration of the same relay user, joins both data
// connections and returns them open, so their counts stay held.
func joinSelfDial(t *testing.T, ts *httptest.Server, reader *bufio.Reader, key, rid string) (*relayws.Conn, *relayws.Conn) {
	t.Helper()
	dialCh := startDialPerforming(context.Background(), ts, key, rid)
	dialerToken, targetToken, _ := acceptSelfDial(t, ts, reader, key, dialCh)
	return joinDataConn(t, ts, dialerToken, targetToken)
}

// selfDialOutcome starts a dial to a registration of the same relay user. When
// the relay refuses the dial at the request it returns that answer. Otherwise
// it accepts the dial and opens both data connections, returning the join's
// refusal, so a test can report what the dialer saw in its place.
func selfDialOutcome(t *testing.T, ts *httptest.Server, reader *bufio.Reader, key, rid string) (dialCall, *relayproto.ErrorObject) {
	t.Helper()
	dialCh := startDialPerforming(context.Background(), ts, key, rid)
	select {
	case call := <-dialCh:
		return call, nil
	case <-time.After(selfDialAdmissionWait):
	}

	dialerToken, targetToken, call := acceptSelfDial(t, ts, reader, key, dialCh)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	var join relayproto.ErrorObject
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatal("a data connection joined a dial that was expected to be refused")
		}
		if result.resp == nil {
			t.Fatalf("data connection %d: %v", i+1, result.err)
		}
		join = errorOf(t, result.resp).Error
	}
	return call, &join
}

// wantSelfDialRefused checks that a same-user dial was refused at the request
// with 429 user_limit naming relayed_connections, or reports the join refusal
// the relay gave instead.
func wantSelfDialRefused(t *testing.T, call dialCall, join *relayproto.ErrorObject) {
	t.Helper()
	if join != nil {
		t.Fatalf("the dial was admitted and its join refused with %q cause %q, want the dial refused 429 user_limit naming relayed_connections", join.Code, join.Cause)
	}
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != http.StatusTooManyRequests {
		t.Fatalf("dial status = %d, want 429: %s", call.status, call.body)
	}
	body, err := relayproto.DecodeErrorBody(call.body)
	if err != nil {
		t.Fatalf("decode dial error %q: %v", call.body, err)
	}
	if body.Error.Code != relayproto.CodeUserLimit || body.Error.Limit != relayproto.LimitRelayedConnections {
		t.Fatalf("dial refusal = code %q limit %q, want user_limit naming relayed_connections", body.Error.Code, body.Error.Limit)
	}
}

// TestSelfDialBeyondTheLimit checks REQ-relay-094 and REQ-relay-024: a dial
// whose dialer and target are the same relay user is refused at the request,
// naming the limit on relayed connections, when joining it would put the user
// past that limit counting both sides.
func TestSelfDialBeyondTheLimit(t *testing.T) {
	t.Run("limit one", func(t *testing.T) {
		srv, ts, _, _, _ := newDialServer(t)
		defer ts.Close()
		limits := newUserLimits()
		limits.set("bob", Limits{RelayedConnections: 1})
		srv.ledger.setLimits(limits)
		target := newRegFixture(t, srv.config().Address, 90)
		resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
		defer func() { _ = resp.Body.Close() }()
		readSSEEvent(t, reader, relayproto.EventRegistered)

		call, join := selfDialOutcome(t, ts, reader, bobKey, target.rid)
		wantSelfDialRefused(t, call, join)
	})
	t.Run("one slot left", func(t *testing.T) {
		srv, ts, _, _, _ := newDialServer(t)
		defer ts.Close()
		limits := newUserLimits()
		limits.set("bob", Limits{RelayedConnections: 3})
		srv.ledger.setLimits(limits)
		target := newRegFixture(t, srv.config().Address, 91)
		resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
		defer func() { _ = resp.Body.Close() }()
		readSSEEvent(t, reader, relayproto.EventRegistered)
		first, second := joinSelfDial(t, ts, reader, bobKey, target.rid)
		defer func() { _ = first.Close() }()
		defer func() { _ = second.Close() }()

		call, join := selfDialOutcome(t, ts, reader, bobKey, target.rid)
		wantSelfDialRefused(t, call, join)
	})
	t.Run("two dials waiting for the splice", func(t *testing.T) {
		srv, ts, _, _, _ := newDialServer(t)
		defer ts.Close()
		limits := newUserLimits()
		limits.set("bob", Limits{RelayedConnections: 4})
		srv.ledger.setLimits(limits)
		target := newRegFixture(t, srv.config().Address, 93)
		resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
		defer func() { _ = resp.Body.Close() }()
		readSSEEvent(t, reader, relayproto.EventRegistered)

		dialerOne, targetOne := admitSelfDial(t, ts, reader, bobKey, target.rid)
		dialerTwo, targetTwo := admitSelfDial(t, ts, reader, bobKey, target.rid)

		dialCh := startDialPerforming(context.Background(), ts, bobKey, target.rid)
		select {
		case call := <-dialCh:
			wantSelfDialRefused(t, call, nil)
		case <-time.After(selfDialAdmissionWait):
			// The relay admitted the third dial: show that an earlier admitted
			// dial is refused at the splice in its place.
			acceptSelfDial(t, ts, reader, bobKey, dialCh)
			first, second := joinDataConn(t, ts, dialerOne, targetOne)
			defer func() { _ = first.Close() }()
			defer func() { _ = second.Close() }()
			refusal := joinRefusal(t, ts, dialerTwo, targetTwo)
			t.Fatalf("a second admitted same-user dial was refused at the splice with %q cause %q, want the third dial refused at the request", refusal.Code, refusal.Cause)
		}

		first, second := joinDataConn(t, ts, dialerOne, targetOne)
		defer func() { _ = first.Close() }()
		defer func() { _ = second.Close() }()
		third, fourth := joinDataConn(t, ts, dialerTwo, targetTwo)
		defer func() { _ = third.Close() }()
		defer func() { _ = fourth.Close() }()
	})
	t.Run("REQ-relay-094 acceptance", func(t *testing.T) {
		srv, ts, _, _, _ := newDialServer(t)
		defer ts.Close()
		limits := newUserLimits()
		limits.set("bob", Limits{RelayedConnections: 4})
		srv.ledger.setLimits(limits)
		target := newRegFixture(t, srv.config().Address, 92)
		resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
		defer func() { _ = resp.Body.Close() }()
		readSSEEvent(t, reader, relayproto.EventRegistered)
		for i := 0; i < 2; i++ {
			first, second := joinSelfDial(t, ts, reader, bobKey, target.rid)
			defer func() { _ = first.Close() }()
			defer func() { _ = second.Close() }()
		}

		call, join := selfDialOutcome(t, ts, reader, bobKey, target.rid)
		wantSelfDialRefused(t, call, join)
	})
}

// TestRelayedConnectionClosedCountsDialerBytes checks that a relayed connection
// reports the bytes the dialer sent in RelayedConnectionClosed.
func TestRelayedConnectionClosedCountsDialerBytes(t *testing.T) {
	env := newServeDialEnv(t)
	regResp, reader, rid := env.register(t, 87)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)

	type opened struct {
		conn   *relayws.Conn
		dialer bool
		err    error
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ch := make(chan opened, 2)
	go func() { r := openDataConnAddr(ctx, env.addr, dialerToken); ch <- opened{r.conn, true, r.err} }()
	go func() { r := openDataConnAddr(ctx, env.addr, targetToken); ch <- opened{r.conn, false, r.err} }()
	var dialerConn, targetConn *relayws.Conn
	for i := 0; i < 2; i++ {
		got := <-ch
		if got.err != nil {
			t.Fatalf("open data connection: %v", got.err)
		}
		if got.dialer {
			dialerConn = got.conn
		} else {
			targetConn = got.conn
		}
	}
	defer func() { _ = dialerConn.Close() }()
	defer func() { _ = targetConn.Close() }()
	payload := []byte("from the dialer")
	if err := dialerConn.WriteBinary(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readBinaryFrame(t, targetConn); !bytes.Equal(got, payload) {
		t.Fatalf("forwarded %q", got)
	}
	_ = dialerConn.WriteClose(1000, "")

	var closed RelayedConnectionClosed
	waitFor(t, func() bool {
		for _, event := range env.sink.recorded() {
			if ev, ok := event.(RelayedConnectionClosed); ok {
				closed = ev
				return true
			}
		}
		return false
	})
	if closed.BytesFromDialer != int64(len(payload)) {
		t.Fatalf("BytesFromDialer = %d, want %d", closed.BytesFromDialer, len(payload))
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

// registrationClosedFor returns the RegistrationClosed recorded for rid.
func registrationClosedFor(sink *recordingSink, rid string) (RegistrationClosed, bool) {
	for _, event := range sink.recorded() {
		if ev, ok := event.(RegistrationClosed); ok && ev.RendezvousID == rid {
			return ev, true
		}
	}
	return RegistrationClosed{}, false
}

// TestDialEndedBeforeNotificationIsNoAnswer checks that a dial whose event is
// still in the registration's queue when the registration ends is answered
// no_answer at once, without waiting for the accept deadline.
func TestDialEndedBeforeNotificationIsNoAnswer(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 96)
	defer func() { _ = regResp.Body.Close() }()

	// Hold a heartbeat write so the stream cannot drain the queue.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	env.srv.stopRegistration(reg, regSuperseded)

	call := <-dialCh
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil || body.Error.Cause != relayproto.CauseNoAnswer {
		t.Fatalf("cause = %q (%v), want no_answer", body.Error.Cause, err)
	}
	// The dial's event never reached the stream, so the registration closed
	// with no notified dial.
	closed, ok := registrationClosedFor(env.sink, rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 0 {
		t.Fatalf("DialsNotified = %d, want 0", closed.DialsNotified)
	}
}

// TestRegistrationClosedCountsWrittenDials checks that a dial whose event the
// target read is counted in the RegistrationClosed event when the registration
// ends.
func TestRegistrationClosedCountsWrittenDials(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 111)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	srv.ledger.mu.Lock()
	reg := srv.regsByRendezvous[target.rid]
	srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	srv.stopRegistration(reg, regSuperseded)

	closed, ok := registrationClosedFor(sink, target.rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 1 {
		t.Fatalf("DialsNotified = %d, want 1", closed.DialsNotified)
	}
	cancel()
	<-dialCh
}

// TestDialAbandonedBeforeNotificationSendsNothing checks that a dial abandoned
// while its event is still queued is neither written to the target nor counted
// as notified, and that the target receives no dial_cancelled for a dial it
// never saw.
func TestDialAbandonedBeforeNotificationSendsNothing(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 112)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the next write so the dial's event stays in the queue.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}

	cancel()
	select {
	case <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the abandoned dial request did not return")
	}

	// The server must have ended the dial before the write is released, or the
	// stream can write the queued event as notified.
	waitFor(t, func() bool { return sinkDialFailed(env.sink, relayproto.ReasonDialerGone) })

	gate.releaseAll()
	// The stream drops the queued dial event and returns its count.
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		return reg.dialsNotified == 0
	})
	// Drain the queue before ending the registration, so a dial_cancelled sent
	// for an unnotified dial would be read below.
	waitFor(t, func() bool { return len(reg.queue) == 0 })
	env.srv.stopRegistration(reg, regSuperseded)
	closed, ok := registrationClosedFor(env.sink, rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 0 {
		t.Fatalf("DialsNotified = %d, want 0", closed.DialsNotified)
	}

	rest, err := io.ReadAll(regResp.Body)
	if err != nil {
		t.Fatalf("read the rest of the stream: %v", err)
	}
	for _, line := range strings.Split(string(rest), "\n") {
		switch strings.TrimSpace(line) {
		case "event: " + relayproto.EventDial, "event: " + relayproto.EventDialCancelled:
			t.Fatalf("the target received %q", strings.TrimSpace(line))
		}
	}
}

// TestDialAbandonedInQueueBeforeRegistrationEndCountsZero checks that a dial
// abandoned while its event is still queued is not reported as notified when
// the registration ends before the stream dequeues it.
func TestDialAbandonedInQueueBeforeRegistrationEndCountsZero(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 114)
	defer func() { _ = regResp.Body.Close() }()

	// Hold a heartbeat write so the stream cannot drain the queue.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}

	cancel()
	select {
	case <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the abandoned dial request did not return")
	}
	waitFor(t, func() bool { return sinkDialFailed(env.sink, relayproto.ReasonDialerGone) })

	// The stream is still held before the queued event, so ending the
	// registration here must not report the dial as notified.
	env.srv.stopRegistration(reg, regSuperseded)
	closed, ok := registrationClosedFor(env.sink, rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 0 {
		t.Fatalf("DialsNotified = %d, want 0", closed.DialsNotified)
	}
}

// TestDialBeingWrittenSurvivesRegistrationEnd checks that a dial marked
// notified before its event's write is left for its accept deadline when the
// registration ends during that write, rather than being answered no_answer.
func TestDialBeingWrittenSurvivesRegistrationEnd(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, reader, rid := env.register(t, 113)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the dial event's write.
	gate.arm()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial write was not held")
	}

	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	// The dial was marked notified before the write, so ending the registration
	// leaves it for its accept deadline.
	env.srv.stopRegistration(reg, regSuperseded)
	select {
	case call := <-dialCh:
		t.Fatalf("the dial was answered before its event was written: %d %s", call.status, call.body)
	case <-time.After(100 * time.Millisecond):
	}
	closed, ok := registrationClosedFor(env.sink, rid)
	if !ok {
		t.Fatal("no RegistrationClosed event for the registration")
	}
	if closed.DialsNotified != 1 {
		t.Fatalf("DialsNotified = %d, want 1", closed.DialsNotified)
	}

	gate.releaseAll()
	data := readSSEEvent(t, reader, relayproto.EventDial)
	if _, err := relayproto.DecodeEvent(relayproto.EventDial, data); err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	cancel()
	<-dialCh
}

// TestDialSurvivesSupersessionUntilAccept checks that a dial whose event the
// target has already seen is not ended when its registration is superseded, and
// that the same user's key can still accept it before the deadline.
func TestDialSurvivesSupersessionUntilAccept(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 97)

	respA, readerA := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = respA.Body.Close() }()
	readSSEEvent(t, readerA, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	aID := srv.regsByRendezvous[target.rid].id
	srv.ledger.mu.Unlock()

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, readerA, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)

	respB, readerB := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = respB.Body.Close() }()
	readSSEEvent(t, readerB, relayproto.EventRegistered)
	readSSEEvent(t, readerA, relayproto.EventSuperseded)
	_ = respA.Body.Close()
	// Wait until the relay's own stopRegistration has run, so the accept below
	// exercises the surviving dial rather than racing the superseded stream.
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[aID]
		return !still
	})

	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+notification.DialID+"/accept", bobKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	call := <-dialCh
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
}

// TestDialAfterSupersessionWaitsForAcceptTimeout checks that a dial whose
// registration was superseded after the target saw it waits for its accept
// deadline before it is answered no_answer.
func TestDialAfterSupersessionWaitsForAcceptTimeout(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 98)

	respA, readerA := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = respA.Body.Close() }()
	readSSEEvent(t, readerA, relayproto.EventRegistered)
	srv.ledger.mu.Lock()
	aID := srv.regsByRendezvous[target.rid].id
	srv.ledger.mu.Unlock()
	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, readerA, relayproto.EventDial)

	respB, readerB := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = respB.Body.Close() }()
	readSSEEvent(t, readerB, relayproto.EventRegistered)
	readSSEEvent(t, readerA, relayproto.EventSuperseded)
	_ = respA.Body.Close()
	// Wait until the relay's own stopRegistration has run; only then is a dial
	// answered early if the surviving dial is not kept.
	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		_, still := srv.regsByID[aID]
		return !still
	})

	select {
	case call := <-dialCh:
		t.Fatalf("the dial was answered before its accept deadline: %d %s", call.status, call.body)
	case <-time.After(100 * time.Millisecond):
	}
	call := advanceUntilResult(t, clock, dialCh)
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil || body.Error.Cause != relayproto.CauseNoAnswer {
		t.Fatalf("cause = %q (%v), want no_answer", body.Error.Cause, err)
	}
}

// TestStopRegistrationRelayStoppingAnswersRelayStopping checks that a waiting
// dial that never reached the stream is answered relay_stopping, not no_answer,
// when the registration ends because the relay stops.
func TestStopRegistrationRelayStoppingAnswersRelayStopping(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 99)
	defer func() { _ = regResp.Body.Close() }()

	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	env.srv.stopRegistration(reg, regRelayStopping)

	call := <-dialCh
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil || body.Error.Code != relayproto.CodeRelayStopping {
		t.Fatalf("code = %q (%v), want relay_stopping", body.Error.Code, err)
	}
	waitFor(t, func() bool { return sinkDialFailed(env.sink, relayproto.ReasonRelayStopping) })
}

// TestDialFailedRegistrationKeyInvalid checks that a waiting dial whose
// target's registration key becomes invalid is answered no_answer but reported
// as key_invalid in the relay's log.
func TestDialFailedRegistrationKeyInvalid(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 100)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyRevoked})
	finish := srv.SetUsers(revoked)
	finish()

	call := <-dialCh
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil || body.Error.Cause != relayproto.CauseNoAnswer {
		t.Fatalf("cause = %q (%v), want no_answer", body.Error.Cause, err)
	}
	waitFor(t, func() bool { return sinkDialFailed(sink, "key_invalid") })
}

// TestDeclineReasonReachesTheLog checks that the decline reason is carried on
// the dial failed line, with a missing or other reason read as busy.
func TestDeclineReasonReachesTheLog(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{name: "busy", body: `{"reason":"busy"}`, want: "busy"},
		{name: "unsupported_protocol", body: `{"reason":"unsupported_protocol"}`, want: "unsupported_protocol"},
		{name: "missing", body: ``, want: "busy"},
		{name: "other", body: `{"reason":"other"}`, want: "busy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, ts, _, _, sink := newDialServer(t)
			defer ts.Close()
			cfg := srv.config()
			target := newRegFixture(t, cfg.Address, 101)
			resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
			defer func() { _ = resp.Body.Close() }()
			readSSEEvent(t, reader, relayproto.EventRegistered)

			dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
			dialData := readSSEEvent(t, reader, relayproto.EventDial)
			event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
			if err != nil {
				t.Fatalf("decode dial: %v", err)
			}
			dialID := event.(relayproto.Dial).DialID
			rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+dialID+"/decline", bobKey, tc.body, nil)
			if rec.Code != http.StatusNoContent {
				t.Fatalf("decline status = %d", rec.Code)
			}
			<-dialCh
			var failed DialFailed
			waitFor(t, func() bool {
				var ok bool
				failed, ok = dialFailedEvent(sink, "declined")
				return ok
			})
			if failed.DeclineReason != tc.want {
				t.Fatalf("decline reason = %q, want %q", failed.DeclineReason, tc.want)
			}
		})
	}
}

// TestDialFailedCarriesDialerClient checks that a dial failed before any data
// connection carries the address the dial request came from.
func TestDialFailedCarriesDialerClient(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 102)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	dialID := event.(relayproto.Dial).DialID
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+dialID+"/decline", bobKey, `{"reason":"busy"}`, nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("decline status = %d", rec.Code)
	}
	<-dialCh
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(sink, "declined")
		return ok
	})
	want := netip.MustParseAddr("127.0.0.1")
	if failed.DialerClient != want {
		t.Fatalf("dialer client = %v, want %v", failed.DialerClient, want)
	}
}

// dialFailedEvent returns the first DialFailed with the given close reason.
func dialFailedEvent(sink *recordingSink, reason string) (DialFailed, bool) {
	for _, event := range sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.CloseReason == reason {
			return ev, true
		}
	}
	return DialFailed{}, false
}

// countDialFailed counts the DialFailed events with the given close reason.
func countDialFailed(sink *recordingSink, reason string) int {
	n := 0
	for _, event := range sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.CloseReason == reason {
			n++
		}
	}
	return n
}

// countRequestRefused counts the RequestRefused events with the given code and
// cause.
func countRequestRefused(sink *recordingSink, code, cause string) int {
	n := 0
	for _, event := range sink.recorded() {
		if ev, ok := event.(RequestRefused); ok && ev.Code == code && ev.Cause == cause {
			n++
		}
	}
	return n
}

// TestDialQueueFullReportsEachEventOnce checks that a dial refused because the
// event queue is full produces exactly one dial failed line and exactly one
// refused-request line.
func TestDialQueueFullReportsEachEventOnce(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 107)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the next stream write so the queue stays full.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	for i := 0; i < cap(reg.queue); i++ {
		if !reg.send(streamEvent{name: relayproto.EventHeartbeat, data: relayproto.Heartbeat{Time: env.clock.Now()}}) {
			t.Fatalf("queue send %d was refused before the queue was full", i)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	var call dialCall
	select {
	case call = <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial was not answered")
	}
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	waitFor(t, func() bool { return countDialFailed(env.sink, "queue_full") > 0 })
	if n := countDialFailed(env.sink, "queue_full"); n != 1 {
		t.Fatalf("dial failed lines with queue_full = %d, want 1", n)
	}
	if n := countRequestRefused(env.sink, string(relayproto.CodeTargetUnavailable), relayproto.CauseNoAnswer); n != 1 {
		t.Fatalf("refused-request lines = %d, want 1", n)
	}
}

// TestDialFailedQueueFull checks that a dial whose event cannot be queued is
// answered no_answer and reported DialFailed with close_reason queue_full.
func TestDialFailedQueueFull(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 82)
	defer func() { _ = regResp.Body.Close() }()

	// Hold the next stream write (a heartbeat) so runRegistration stops draining
	// the queue, then fill the queue to its bound.
	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}
	env.srv.ledger.mu.Lock()
	reg := env.srv.regsByRendezvous[rid]
	env.srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}
	for i := 0; i < cap(reg.queue); i++ {
		if !reg.send(streamEvent{name: relayproto.EventHeartbeat, data: relayproto.Heartbeat{Time: env.clock.Now()}}) {
			t.Fatalf("queue send %d was refused before the queue was full", i)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	var call dialCall
	select {
	case call = <-dialCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial was not answered")
	}
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(env.sink, "queue_full")
		return ok
	})
	if failed.DialerClient != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("dialer client = %v, want 127.0.0.1", failed.DialerClient)
	}
}

// TestDialFailedWaitingKeyInvalid checks that a dial waiting when the dialer's
// key is revoked is answered key_invalid and reported DialFailed with
// close_reason key_invalid.
func TestDialFailedWaitingKeyInvalid(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 83)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	finish := srv.SetUsers(revoked)
	finish()

	call := <-dialCh
	if call.status != http.StatusUnauthorized && call.status != http.StatusForbidden {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(sink, "key_invalid")
		return ok
	})
	if failed.DialerClient != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("dialer client = %v, want 127.0.0.1", failed.DialerClient)
	}
}

// TestDialFailedRelayStopping checks that a dial waiting when Shutdown begins is
// answered relay_stopping and reported DialFailed with close_reason
// relay_stopping. The registration's stream is held in a heartbeat write so it
// cannot end the registration, and with it the dial as no_answer, before the
// waiting dialer sees the stop.
func TestDialFailedRelayStopping(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, _, rid := env.register(t, 84)
	defer func() { _ = regResp.Body.Close() }()

	gate.arm()
	env.clock.Advance(env.srv.config().HeartbeatInterval)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat write was not held")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCh := startDialAtAddr(ctx, env.addr, routingKey, rid)
	// Let the dial reach the registry before Shutdown closes the listener, so
	// the request is served rather than refused at connect.
	waitFor(t, func() bool {
		env.srv.ledger.mu.Lock()
		defer env.srv.ledger.mu.Unlock()
		for _, d := range env.srv.dials {
			if d.rendezvousID == rid {
				return true
			}
		}
		return false
	})
	done := make(chan error, 1)
	go func() { done <- env.srv.Shutdown(context.Background()) }()

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	if err := decodeErrorBody(call.body, &body); err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	if body.Error.Code != relayproto.CodeRelayStopping {
		t.Fatalf("code = %q, want relay_stopping", body.Error.Code)
	}
	var failed DialFailed
	waitFor(t, func() bool {
		var ok bool
		failed, ok = dialFailedEvent(env.sink, relayproto.ReasonRelayStopping)
		return ok
	})
	if failed.DialerClient != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("dialer client = %v, want 127.0.0.1", failed.DialerClient)
	}
	gate.releaseAll()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
}

const bobKey = "prk_cccccccccccccccccccccccccccccccccccccccccccccccccccc"

type dialCall struct {
	status int
	body   []byte
	err    error
}

func newDialServer(t *testing.T) (*Server, *httptest.Server, *memUsers, *fakeClock, *recordingSink) {
	t.Helper()
	srv, users, clock, sink, _ := newRoutingServer(t)
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	return srv, httptest.NewServer(srv.Handler()), users, clock, sink
}

// startDialPerforming starts a link dial request and returns its result
// channel.
func startDialPerforming(ctx context.Context, ts *httptest.Server, key, rid string) <-chan dialCall {
	return startDialWithPurpose(ctx, ts, key, rid, relayproto.PurposeLink)
}

// startDialWithPurpose starts a dial request with the given connection type and
// returns its result channel.
func startDialWithPurpose(ctx context.Context, ts *httptest.Server, key, rid string, purpose relayproto.Purpose) <-chan dialCall {
	ch := make(chan dialCall, 1)
	go func() {
		body := `{"rendezvous_id":"` + rid + `","purpose":"` + string(purpose) + `"}`
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+relayproto.PathDials, strings.NewReader(body))
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := ts.Client().Do(req)
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		data, _ := io.ReadAll(resp.Body)
		ch <- dialCall{status: resp.StatusCode, body: data}
	}()
	return ch
}

// awaitDialCall reads a dial result, failing the test when it does not arrive
// within sseReadTimeout.
func awaitDialCall(t *testing.T, ch <-chan dialCall) dialCall {
	t.Helper()
	select {
	case call := <-ch:
		return call
	case <-time.After(sseReadTimeout):
		t.Fatalf("the dial did not finish within %v", sseReadTimeout)
		return dialCall{}
	}
}

// openTargetRegistration registers the fixture under key and returns its reader.
func openTargetRegistration(t *testing.T, srv *Server, ts *httptest.Server, key string, f regFixture) (*http.Response, *bufio.Reader) {
	t.Helper()
	cfg := srv.config()
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), key), f.rid)
	return openRegistration(t, ts, key, body)
}

func TestDialSuccess(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 20)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)
	if len(notification.Endpoints) != 1 || notification.Endpoints[0].Protocol != relayproto.ProtocolWebSocket {
		t.Fatalf("dial endpoints = %+v", notification.Endpoints)
	}

	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+notification.DialID+"/accept", bobKey, "", nil)
	if rec.Code != 200 {
		t.Fatalf("accept status = %d: %s", rec.Code, rec.Body.String())
	}
	accept, err := relayproto.DecodeAcceptResponse(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != 200 {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	if dialResp.DialID != notification.DialID {
		t.Fatalf("dial id = %q", dialResp.DialID)
	}
	if dialResp.Address != cfg.Address {
		t.Fatalf("address = %q", dialResp.Address)
	}

	dialerParsed, err := parseToken(dialResp.Token)
	if err != nil || !dialerParsed.verify(srv.macKey, "alice", "abcd1234") {
		t.Fatalf("the dialer token does not verify: %v", err)
	}
	targetParsed, err := parseToken(accept.Token)
	if err != nil || !targetParsed.verify(srv.macKey, "bob", "wxyz2345") {
		t.Fatalf("the target token does not verify: %v", err)
	}
}

func TestDialNotRegistered(t *testing.T) {
	_, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	ch := startDialPerforming(context.Background(), ts, routingKey, strings.Repeat("a", 32))
	call := <-ch
	if call.err != nil {
		t.Fatalf("dial: %v", call.err)
	}
	if call.status != 404 {
		t.Fatalf("status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	_ = json.Unmarshal(call.body, &body)
	if body.Error.Code != relayproto.CodeTargetNotRegistered {
		t.Fatalf("code = %q", body.Error.Code)
	}
}

// TestDialEndpointUsesWSS checks that the endpoint list of a dial names the
// connect path over wss at the relay's canonical address.
func TestDialEndpointUsesWSS(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 85)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDialPerforming(ctx, ts, routingKey, target.rid)
	data := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, data)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	endpoints := event.(relayproto.Dial).Endpoints
	if len(endpoints) != 1 {
		t.Fatalf("endpoints = %+v", endpoints)
	}
	want := "wss://" + cfg.Address + relayproto.PathConnect
	if endpoints[0].URL != want {
		t.Fatalf("endpoint URL = %q, want %q", endpoints[0].URL, want)
	}
}

// countRemainingEvents reads SSE events until the stream ends and returns how
// many of each it saw.
func countRemainingEvents(t *testing.T, reader *bufio.Reader) map[string]int {
	t.Helper()
	done := make(chan map[string]int, 1)
	go func() {
		counts := map[string]int{}
		name := ""
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				done <- counts
				return
			}
			line = strings.TrimRight(line, "\r\n")
			switch {
			case strings.HasPrefix(line, "event: "):
				name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
			case line == "":
				if name != "" {
					counts[name]++
					name = ""
				}
			}
		}
	}()
	select {
	case counts := <-done:
		return counts
	case <-time.After(sseReadTimeout):
		t.Fatalf("the registration stream did not end within %v", sseReadTimeout)
		return nil
	}
}

// TestDialRefusedNotifiesRegistrationOncePerMinute checks that a dial refused
// at the target's limit writes dial_refused at most once per minute per limit.
func TestDialRefusedNotifiesRegistrationOncePerMinute(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	// A long registration timeout keeps the registration alive across the minute
	// below without keepalives.
	cfg.RegistrationTimeout = 5 * time.Minute
	cfg.IdleTimeout = 10 * time.Minute
	if err := srv.Reconfigure(cfg); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	limits := newUserLimits()
	srv.ledger.setLimits(limits)
	target := newRegFixture(t, cfg.Address, 86)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	// Hold one relayed connection so a later dial is refused at the target's
	// limit, then let the handshake share expire so the refusal is the limit's.
	dialerToken, targetToken := dialAcceptOn(t, srv, ts, reader, target.rid)
	first, second := openBoth(t, ts, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	clock.Advance(handshakeWindow + time.Second)
	limits.set("bob", Limits{RelayedConnections: 1})

	// The first refusal is written.
	if call := awaitDialCall(t, startDialPerforming(context.Background(), ts, routingKey, target.rid)); call.status != http.StatusServiceUnavailable {
		t.Fatalf("first refused dial status = %d", call.status)
	}
	readSSEEvent(t, reader, relayproto.EventDialRefused)

	// Just under a minute later, a second refusal is still suppressed.
	clock.Advance(time.Minute - time.Second)
	if call := awaitDialCall(t, startDialPerforming(context.Background(), ts, routingKey, target.rid)); call.status != http.StatusServiceUnavailable {
		t.Fatalf("second refused dial status = %d", call.status)
	}

	// Past the minute a refusal is written again.
	clock.Advance(2 * time.Second)
	if call := awaitDialCall(t, startDialPerforming(context.Background(), ts, routingKey, target.rid)); call.status != http.StatusServiceUnavailable {
		t.Fatalf("third refused dial status = %d", call.status)
	}

	// Replace the registration so its stream ends after its queued events, then
	// count the dial_refused events written after the first was read: exactly
	// one, from the third dial.
	body := target.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), target.rid)
	secondResp, secondReader := openRegistration(t, ts, bobKey, body)
	defer func() { _ = secondResp.Body.Close() }()
	readSSEEvent(t, secondReader, relayproto.EventRegistered)
	if counts := countRemainingEvents(t, reader); counts[relayproto.EventDialRefused] != 1 {
		t.Fatalf("dial_refused events after the first = %d, want 1; the second refusal was not suppressed", counts[relayproto.EventDialRefused])
	}
}

func TestDialBadRendezvousID(t *testing.T) {
	srv, _, _, _, _ := newDialServer(t)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials, routingKey, `{"rendezvous_id":"short"}`, nil)
	if body := decodeError(t, rec); rec.Code != 400 || body.Error.Code != relayproto.CodeBadRendezvousID {
		t.Fatalf("status %d code %q", rec.Code, body.Error.Code)
	}
}

// TestDialRequiresPurpose checks that a dial without a defined connection type
// is refused bad_request before the ledger, leaving no dial or notification,
// and that a link and a file dial reach the stream with the value they sent.
func TestDialRequiresPurpose(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 24)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	for _, body := range []string{
		`{"rendezvous_id":"` + target.rid + `"}`,
		`{"rendezvous_id":"` + target.rid + `","purpose":""}`,
		`{"rendezvous_id":"` + target.rid + `","purpose":"other"}`,
	} {
		rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials, routingKey, body, nil)
		eb := decodeError(t, rec)
		if rec.Code != http.StatusBadRequest || eb.Error.Code != relayproto.CodeBadRequest {
			t.Fatalf("dial %s: status %d code %q", body, rec.Code, eb.Error.Code)
		}
		if !strings.Contains(eb.Error.Message, "purpose") {
			t.Fatalf("dial %s: refusal message %q does not name purpose", body, eb.Error.Message)
		}
	}
	srv.ledger.mu.Lock()
	dials := len(srv.dials)
	reg := srv.regsByRendezvous[target.rid]
	notified := 0
	if reg != nil {
		notified = reg.dialsNotified
	}
	attempts, perTarget := 0, 0
	if st := srv.ledger.users["alice"]; st != nil {
		attempts = len(st.attempts)
		perTarget = len(st.perTarget)
	}
	srv.ledger.mu.Unlock()
	if dials != 0 || notified != 0 || attempts != 0 || perTarget != 0 {
		t.Fatalf("a refused dial reached the ledger: %d dials, %d notified, %d attempts, %d per-target windows",
			dials, notified, attempts, perTarget)
	}

	for _, purpose := range []relayproto.Purpose{relayproto.PurposeLink, relayproto.PurposeFile} {
		ch := startDialWithPurpose(context.Background(), ts, routingKey, target.rid, purpose)
		event, err := relayproto.DecodeEvent(relayproto.EventDial, readSSEEvent(t, reader, relayproto.EventDial))
		if err != nil {
			t.Fatalf("decode dial: %v", err)
		}
		dial := event.(relayproto.Dial)
		if dial.Purpose != purpose {
			t.Fatalf("dial purpose = %q, want %q", dial.Purpose, purpose)
		}
		rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+dial.DialID+"/decline", bobKey, `{"reason":"busy"}`, nil)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("decline status = %d", rec.Code)
		}
		_ = awaitDialCall(t, ch)
	}
}

func TestDialTargetShare(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	srv.ledger.setLimits(fixedLimits{limits: Limits{RelayedConnections: 2}})
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 21)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	second := <-startDialPerforming(context.Background(), ts, routingKey, target.rid)
	if second.err != nil {
		t.Fatalf("second dial: %v", second.err)
	}
	if second.status != 429 {
		t.Fatalf("second dial status = %d: %s", second.status, second.body)
	}
	var body relayproto.ErrorBody
	_ = json.Unmarshal(second.body, &body)
	if body.Error.Limit != relayproto.LimitTargetShare {
		t.Fatalf("limit = %q", body.Error.Limit)
	}
}

// advanceUntilResult advances the fake clock until a dial result appears.
func advanceUntilResult(t *testing.T, clock *fakeClock, ch <-chan dialCall) dialCall {
	t.Helper()
	for i := 0; i < 40; i++ {
		clock.Advance(500 * time.Millisecond)
		select {
		case call := <-ch:
			return call
		default:
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the dial did not finish within the advanced time")
	return dialCall{}
}

func TestDialAcceptTimeout(t *testing.T) {
	srv, ts, _, clock, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 22)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)
	call := advanceUntilResult(t, clock, dialCh)
	if call.err != nil {
		t.Fatalf("dial: %v", call.err)
	}
	if call.status != 503 {
		t.Fatalf("status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	_ = json.Unmarshal(call.body, &body)
	if body.Error.Cause != relayproto.CauseNoAnswer {
		t.Fatalf("cause = %q", body.Error.Cause)
	}
}

func TestDialDecline(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 23)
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
	call := <-dialCh
	if call.status != 503 {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	var body relayproto.ErrorBody
	_ = json.Unmarshal(call.body, &body)
	if body.Error.Cause != relayproto.CauseDeclined {
		t.Fatalf("cause = %q", body.Error.Cause)
	}
}

func TestDialAbandoned(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 24)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	ctx, cancel := context.WithCancel(context.Background())
	startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)
	cancel()
	data := readSSEEvent(t, reader, relayproto.EventDialCancelled)
	event, err := relayproto.DecodeEvent(relayproto.EventDialCancelled, data)
	if err != nil {
		t.Fatalf("decode dial_cancelled: %v", err)
	}
	if event.(relayproto.DialCancelled).Reason != relayproto.ReasonDialerGone {
		t.Fatalf("reason = %q", event.(relayproto.DialCancelled).Reason)
	}
}

func TestAcceptUnknownDial(t *testing.T) {
	srv, _, _, _, _ := newDialServer(t)
	rec := doRequest(srv.Handler(), http.MethodPost, relayproto.PathDials+"/"+strings.Repeat("a", 22)+"/accept", bobKey, "", nil)
	if body := decodeError(t, rec); rec.Code != 404 || body.Error.Code != relayproto.CodeDialNotFound {
		t.Fatalf("status %d code %q", rec.Code, body.Error.Code)
	}
}

// pairGate blocks the first write after arm until releaseAll, so a test can
// time an action against a write that is held mid-flight. It is local to this
// file so the tests it serves also compile against the pre-fix tree, where the
// registration-order gate does not exist.
type pairGate struct {
	mu      sync.Mutex
	armed   bool
	blocked chan struct{}
	release chan struct{}
}

func newPairGate() *pairGate {
	return &pairGate{blocked: make(chan struct{}), release: make(chan struct{})}
}

func (g *pairGate) arm() {
	g.mu.Lock()
	g.armed = true
	g.mu.Unlock()
}

func (g *pairGate) wait() {
	g.mu.Lock()
	if !g.armed {
		g.mu.Unlock()
		return
	}
	g.armed = false
	close(g.blocked)
	g.mu.Unlock()
	<-g.release
}

func (g *pairGate) releaseAll() {
	select {
	case <-g.release:
	default:
		close(g.release)
	}
}

type pairGatedListener struct {
	net.Listener
	gate *pairGate
}

func (l *pairGatedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &pairGatedConn{Conn: c, gate: l.gate}, nil
}

type pairGatedConn struct {
	net.Conn
	gate *pairGate
}

func (c *pairGatedConn) Write(p []byte) (int, error) {
	c.gate.wait()
	return c.Conn.Write(p)
}

// newGatedServeDialEnv starts a served engine whose connection writes can be
// held, with an alice (dialer) and a bob (target) key.
func newGatedServeDialEnv(t *testing.T) (*serveDialEnv, *pairGate) {
	t.Helper()
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	sink := &recordingSink{}
	store := &memoryUsageStore{}
	clock := newFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	srv, err := New(validConfig(), Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		Usage:        store,
		Events:       sink,
		DialerTagKey: [32]byte{1},
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gate := newPairGate()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(&pairGatedListener{Listener: base, gate: gate}) }()
	env := &serveDialEnv{
		srv:    srv,
		addr:   base.Addr().String(),
		client: &http.Client{},
		errCh:  errCh,
		sink:   sink,
		store:  store,
		clock:  clock,
	}
	return env, gate
}

// stopGatedServe releases the gate, stops the engine and checks Serve returns.
func stopGatedServe(t *testing.T, env *serveDialEnv, gate *pairGate) {
	t.Helper()
	gate.releaseAll()
	if err := env.srv.Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
	select {
	case err := <-env.errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("Serve did not return after Shutdown")
	}
}

// sinkDialFailed reports whether the sink recorded a DialFailed with reason.
func sinkDialFailed(sink *recordingSink, reason string) bool {
	for _, event := range sink.recorded() {
		if ev, ok := event.(DialFailed); ok && ev.CloseReason == reason {
			return true
		}
	}
	return false
}

// startDialAtAddr starts a dial request against a served address.
func startDialAtAddr(ctx context.Context, addr, key, rid string) <-chan dialCall {
	ch := make(chan dialCall, 1)
	go func() {
		client := &http.Client{}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+relayproto.PathDials, strings.NewReader(`{"rendezvous_id":"`+rid+`","purpose":"link"}`))
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body := make([]byte, 0, 256)
		buf := make([]byte, 256)
		for {
			n, err := resp.Body.Read(buf)
			body = append(body, buf[:n]...)
			if err != nil {
				break
			}
		}
		ch <- dialCall{status: resp.StatusCode, body: body}
	}()
	return ch
}

// startDataConns opens both data connections concurrently and returns a channel
// that carries both results. It does not wait for the handshakes, so a test can
// hold the 101 write while the clients are still blockied reading it.
func startDataConns(ctx context.Context, addr, dialerToken, targetToken string) <-chan dataResult {
	results := make(chan dataResult, 2)
	go func() { results <- openDataConnAddr(ctx, addr, dialerToken) }()
	go func() { results <- openDataConnAddr(ctx, addr, targetToken) }()
	return results
}

// decodeErrorBody unmarshals a relayproto.ErrorBody.
func decodeErrorBody(data []byte, body *relayproto.ErrorBody) error {
	decoded, err := relayproto.DecodeErrorBody(data)
	if err != nil {
		return err
	}
	*body = decoded
	return nil
}

// TestRevocationDuringPairingWriteClosesKeyInvalid holds the first 101 write of
// a pair, revokes the target's key while the write is held, and requires both
// data connections to close with 4002 once the write is released. The pair's
// cancel must exist from the moment it is paired, or the revocation cannot
// reach the connection that is being answered.
func TestRevocationDuringPairingWriteClosesKeyInvalid(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer stopGatedServe(t, env, gate)
	regResp, reader, rid := env.register(t, 80)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)

	gate.arm()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := startDataConns(ctx, env.addr, dialerToken, targetToken)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the pair's 101 was not held at the write")
	}

	revoked := newMemUsers()
	revoked.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	revoked.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyRevoked})
	finish := env.srv.SetUsers(revoked)
	finish()
	gate.releaseAll()

	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("data connections: %v, %v", first.err, second.err)
	}
	defer func() { _ = first.conn.Close() }()
	defer func() { _ = second.conn.Close() }()
	for i, conn := range []*relayws.Conn{first.conn, second.conn} {
		if code := readFrameUntilClose(t, conn); code != relayproto.CloseKeyInvalid {
			t.Fatalf("data connection %d closed with %d, want %d", i, code, relayproto.CloseKeyInvalid)
		}
	}
}

// TestShutdownDuringPairingWriteClosesRelayStopping holds the first 101 write of
// a pair, starts Shutdown while the write is held, and requires both data
// connections to close with 1001 once the write is released.
func TestShutdownDuringPairingWriteClosesRelayStopping(t *testing.T) {
	env, gate := newGatedServeDialEnv(t)
	defer func() {
		gate.releaseAll()
		select {
		case err := <-env.errCh:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve returned %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return")
		}
	}()
	regResp, reader, rid := env.register(t, 81)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)

	gate.arm()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := startDataConns(ctx, env.addr, dialerToken, targetToken)
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the pair's 101 was not held at the write")
	}

	done := make(chan error, 1)
	go func() { done <- env.srv.Shutdown(context.Background()) }()
	gate.releaseAll()

	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("data connections: %v, %v", first.err, second.err)
	}
	defer func() { _ = first.conn.Close() }()
	defer func() { _ = second.conn.Close() }()
	for i, conn := range []*relayws.Conn{first.conn, second.conn} {
		if code := readFrameUntilClose(t, conn); code != relayproto.CloseRelayStopping {
			t.Fatalf("data connection %d closed with %d, want %d", i, code, relayproto.CloseRelayStopping)
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
}

// writeGate blocks the first write after arm until it is released.
type writeGate struct {
	mu      sync.Mutex
	armed   bool
	blocked chan struct{}
	release chan struct{}
}

func newWriteGate() *writeGate {
	return &writeGate{blocked: make(chan struct{}), release: make(chan struct{})}
}

// arm makes the first write after the call block.
func (g *writeGate) arm() {
	g.mu.Lock()
	g.armed = true
	g.mu.Unlock()
}

// wait blocks the first write after arm until release.
func (g *writeGate) wait() {
	g.mu.Lock()
	if !g.armed {
		g.mu.Unlock()
		return
	}
	g.armed = false
	close(g.blocked)
	g.mu.Unlock()
	<-g.release
}

// releaseUnblocked lets every blocked and later write through.
func (g *writeGate) releaseUnblocked() {
	select {
	case <-g.release:
	default:
		close(g.release)
	}
}

// gatedListener wraps accepted connections so their next write can be held.
type gatedListener struct {
	net.Listener
	gate *writeGate
}

func (l *gatedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &gatedConn{Conn: c, gate: l.gate}, nil
}

type gatedConn struct {
	net.Conn
	gate *writeGate
}

func (c *gatedConn) Write(p []byte) (int, error) {
	c.gate.wait()
	return c.Conn.Write(p)
}

// sessionsStopped reports whether the engine refuses new long-lived
// connections, which Shutdown arranges just after it marks itself stopped.
func sessionsStopped(s *Server) bool {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	return s.sessions.closed
}

// TestShutdownBeforeRegistrationStreamStartsSendsClosing checks that a
// registration whose client has already read registered still receives a
// closing event when Shutdown begins after authentication and before
// runRegistration. The registered write is held so Shutdown lands in that
// window; the client must read closing(relay_stopping) before EOF.
func TestShutdownBeforeRegistrationStreamStartsSendsClosing(t *testing.T) {
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	srv, err := New(validConfig(), Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		DialerTagKey: [32]byte{1},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gate := newWriteGate()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(&gatedListener{Listener: base, gate: gate}) }()
	defer func() {
		gate.releaseUnblocked()
		_ = srv.Shutdown(context.Background())
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve returned %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return")
		}
	}()
	addr := base.Addr().String()
	client := &http.Client{Transport: &http.Transport{}}

	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 16)
	nonceReq, _ := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathNonces, nil)
	nonceReq.Header.Set("Authorization", "Bearer "+bobKey)
	nonceResp, err := client.Do(nonceReq)
	if err != nil {
		t.Fatalf("nonce: %v", err)
	}
	nonceBody, _ := io.ReadAll(nonceResp.Body)
	_ = nonceResp.Body.Close()
	nonce, err := relayproto.DecodeNonce(nonceBody)
	if err != nil {
		t.Fatalf("decode nonce: %v", err)
	}
	body := f.registrationBody(t, cfg.Address, nonce.Nonce, f.rid)

	regClient := &http.Client{Transport: &http.Transport{}}
	gate.arm()
	respCh := make(chan *http.Response, 1)
	regErr := make(chan error, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathRegistrations, bytes.NewReader(body))
		if err != nil {
			regErr <- err
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Authorization", "Bearer "+bobKey)
		resp, err := regClient.Do(req)
		if err != nil {
			regErr <- err
			return
		}
		respCh <- resp
	}()
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the registered event was not held at the write")
	}

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- srv.Shutdown(context.Background()) }()
	deadline := time.Now().Add(5 * time.Second)
	for !sessionsStopped(srv) {
		if time.Now().After(deadline) {
			t.Fatal("Shutdown did not stop new long-lived connections")
		}
		time.Sleep(time.Millisecond)
	}
	gate.releaseUnblocked()

	var resp *http.Response
	select {
	case resp = <-respCh:
	case err := <-regErr:
		t.Fatalf("registration request: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the registration request did not return")
	}
	defer func() { _ = resp.Body.Close() }()
	reader := bufio.NewReader(resp.Body)
	readSSEEvent(t, reader, relayproto.EventRegistered)
	data := readSSEEvent(t, reader, relayproto.EventClosing)
	event, err := relayproto.DecodeEvent(relayproto.EventClosing, data)
	if err != nil {
		t.Fatalf("decode closing: %v", err)
	}
	if reason := event.(relayproto.Closing).Reason; reason != relayproto.ReasonRelayStopping {
		t.Fatalf("closing reason = %q, want %q", reason, relayproto.ReasonRelayStopping)
	}
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
}

// startDialAt starts a dial against a served address and returns its result.
func startDialAt(ctx context.Context, client *http.Client, addr, key, rid string) <-chan dialCall {
	ch := make(chan dialCall, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+relayproto.PathDials, strings.NewReader(`{"rendezvous_id":"`+rid+`","purpose":"link"}`))
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			ch <- dialCall{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		ch <- dialCall{status: resp.StatusCode, body: body}
	}()
	return ch
}

// TestRegistrationInstalledBeforeRegisteredWrite checks that a dial sent while
// the registered event is being written finds the registration and is queued
// behind it, so the registration is installed before the event leaves.
func TestRegistrationInstalledBeforeRegisteredWrite(t *testing.T) {
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	srv, err := New(validConfig(), Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		DialerTagKey: [32]byte{1},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gate := newWriteGate()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(&gatedListener{Listener: base, gate: gate}) }()
	defer func() {
		gate.releaseUnblocked()
		_ = srv.Shutdown(context.Background())
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve returned %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return")
		}
	}()
	addr := base.Addr().String()
	client := &http.Client{Transport: &http.Transport{}}

	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 15)
	// The nonce is bound to the registering user.
	nonceReq, _ := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathNonces, nil)
	nonceReq.Header.Set("Authorization", "Bearer "+bobKey)
	nonceResp, err := client.Do(nonceReq)
	if err != nil {
		t.Fatalf("nonce: %v", err)
	}
	nonceBody, _ := io.ReadAll(nonceResp.Body)
	_ = nonceResp.Body.Close()
	if nonceResp.StatusCode != http.StatusCreated {
		t.Fatalf("nonce status = %d", nonceResp.StatusCode)
	}
	nonce, err := relayproto.DecodeNonce(nonceBody)
	if err != nil {
		t.Fatalf("decode nonce: %v", err)
	}
	body := f.registrationBody(t, cfg.Address, nonce.Nonce, f.rid)

	regClient := &http.Client{Transport: &http.Transport{}}
	gate.arm()
	type regResult struct {
		resp *http.Response
		err  error
	}
	regCh := make(chan regResult, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathRegistrations, bytes.NewReader(body))
		if err != nil {
			regCh <- regResult{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Authorization", "Bearer "+bobKey)
		resp, err := regClient.Do(req)
		regCh <- regResult{resp: resp, err: err}
	}()
	select {
	case <-gate.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the registered event was not held at the write")
	}

	// The dial is sent while the registered write is held. The registration is
	// installed before that write, so the dial finds it.
	dialCtx, dialCancel := context.WithCancel(context.Background())
	defer dialCancel()
	dialCh := startDialAt(dialCtx, client, addr, routingKey, f.rid)
	select {
	case call := <-dialCh:
		t.Fatalf("the dial answered %d while the registered event was being written", call.status)
	case <-time.After(200 * time.Millisecond):
	}

	gate.releaseUnblocked()
	var rr regResult
	select {
	case rr = <-regCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the registration request did not return")
	}
	if rr.err != nil {
		t.Fatalf("registration request: %v", rr.err)
	}
	defer func() { _ = rr.resp.Body.Close() }()
	reader := bufio.NewReader(rr.resp.Body)
	readSSEEvent(t, reader, relayproto.EventRegistered)
	data := readSSEEvent(t, reader, relayproto.EventDial)
	dialCancel()
	if _, err := relayproto.DecodeEvent(relayproto.EventDial, data); err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	<-dialCh
}

func TestSetUsersRevokesRequest(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	next := newMemUsers()
	next.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	finish := srv.SetUsers(next)
	rec := doRequest(srv.Handler(), http.MethodGet, relayproto.PathMe, routingKey, "", nil)
	if body := decodeError(t, rec); rec.Code != 401 || body.Error.Code != relayproto.CodeKeyRevoked {
		t.Fatalf("status %d code %q", rec.Code, body.Error.Code)
	}
	finish()
	finish()
}

func TestSetUsersFinishRegistration(t *testing.T) {
	srv, users, _, _, _ := newRoutingServer(t)
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 40)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, f)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	next := newMemUsers()
	next.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyRevoked})
	finish := srv.SetUsers(next)
	finish()

	data := readSSEEvent(t, reader, relayproto.EventKeyInvalid)
	event, err := relayproto.DecodeEvent(relayproto.EventKeyInvalid, data)
	if err != nil {
		t.Fatalf("decode key_invalid: %v", err)
	}
	if got := event.(relayproto.KeyInvalid).Code; got != relayproto.CodeKeyRevoked {
		t.Fatalf("key_invalid code = %q", got)
	}
}

func TestSetUsersFinishWaitingDialer(t *testing.T) {
	srv, _, _, _, _ := newDialServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 41)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	dialCh := startDialPerforming(context.Background(), ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)

	next := newMemUsers()
	next.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyRevoked})
	next.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	finish := srv.SetUsers(next)
	finish()

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial: %v", call.err)
	}
	var body relayproto.ErrorBody
	if err := json.Unmarshal(call.body, &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if call.status != 401 || body.Error.Code != relayproto.CodeKeyRevoked {
		t.Fatalf("dial status %d code %q", call.status, body.Error.Code)
	}
}

func TestUsageWarnings(t *testing.T) {
	cases := []struct {
		name string
		load error
		code string
	}{
		{name: "reset", load: errors.New("usage.json: permission denied"), code: "usage_reset"},
		{name: "restored", load: fmt.Errorf("read backup: %w", ErrUsageRestored), code: "usage_restored"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &memoryUsageStore{loadErr: tc.load}
			sink := &recordingSink{}
			deps := validDeps()
			deps.Usage = store
			deps.Events = sink
			srv, err := New(validConfig(), deps)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			snap := srv.Snapshot()
			found := false
			for _, warning := range snap.Warnings {
				if warning.Code == tc.code {
					found = true
				}
			}
			if !found {
				t.Fatalf("Snapshot warnings = %+v", snap.Warnings)
			}
			raised := 0
			for _, event := range sink.recorded() {
				if warning, ok := event.(WarningRaised); ok && warning.Code == tc.code {
					raised++
				}
			}
			if raised != 1 {
				t.Fatalf("WarningRaised for %s = %d", tc.code, raised)
			}
		})
	}
}

func TestWarningsRaisedAndCleared(t *testing.T) {
	srv, _, clock, sink, _ := newRoutingServer(t)
	// An untrusted peer carrying a forwarding header.
	doRequest(srv.Handler(), http.MethodGet, relayproto.PathInfo, "", "", map[string]string{"X-Forwarded-For": "203.0.113.5"})
	srv.syncWarnings()
	clock.Advance(11 * time.Minute)
	srv.syncWarnings()
	raised, cleared := 0, 0
	for _, event := range sink.recorded() {
		switch e := event.(type) {
		case WarningRaised:
			if e.Code == "untrusted_forwarding" {
				raised++
			}
		case WarningCleared:
			if e.Code == "untrusted_forwarding" {
				cleared++
			}
		}
	}
	if raised != 1 {
		t.Fatalf("untrusted_forwarding raised %d times, want 1", raised)
	}
	if cleared != 1 {
		t.Fatalf("untrusted_forwarding cleared %d times, want 1", cleared)
	}

	// connection_caps is raised and cleared by Reconfigure.
	bad := validConfig()
	bad.MaxRelayedConnections = 2000
	if err := srv.Reconfigure(bad); err != nil {
		t.Fatalf("Reconfigure on: %v", err)
	}
	good := validConfig()
	if err := srv.Reconfigure(good); err != nil {
		t.Fatalf("Reconfigure off: %v", err)
	}
	raised, cleared = 0, 0
	for _, event := range sink.recorded() {
		switch e := event.(type) {
		case WarningRaised:
			if e.Code == "connection_caps" {
				raised++
			}
		case WarningCleared:
			if e.Code == "connection_caps" {
				cleared++
			}
		}
	}
	if raised != 1 || cleared != 1 {
		t.Fatalf("connection_caps raised %d cleared %d", raised, cleared)
	}
}

// gatedWarningSink holds the first connection_caps raise until released, so a
// test can order another warning change against an event still being emitted.
type gatedWarningSink struct {
	mu       sync.Mutex
	events   []Event
	entered  chan struct{}
	release  chan struct{}
	heldOnce sync.Once
}

func (s *gatedWarningSink) Event(event Event) {
	if raised, ok := event.(WarningRaised); ok && raised.Code == "connection_caps" {
		s.heldOnce.Do(func() {
			close(s.entered)
			<-s.release
		})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *gatedWarningSink) recorded() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Event(nil), s.events...)
}

// TestReconfigureWaitsForEarlierWarningEvent checks that a Reconfigure whose
// change clears a warning does not return while an earlier warning event is
// still being emitted, and that the raise is recorded before its clear.
func TestReconfigureWaitsForEarlierWarningEvent(t *testing.T) {
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	sink := &gatedWarningSink{entered: make(chan struct{}), release: make(chan struct{})}
	var key [32]byte
	key[0] = 1
	srv, err := New(validConfig(), Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		Events:       sink,
		DialerTagKey: key,
		Clock:        newFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	bad := validConfig()
	bad.MaxRelayedConnections = 2000
	raised := make(chan error, 1)
	go func() { raised <- srv.Reconfigure(bad) }()
	<-sink.entered

	good := validConfig()
	cleared := make(chan error, 1)
	go func() { cleared <- srv.Reconfigure(good) }()
	returnedEarly := false
	select {
	case err := <-cleared:
		if err != nil {
			t.Fatalf("Reconfigure off: %v", err)
		}
		returnedEarly = true
	case <-time.After(100 * time.Millisecond):
	}

	close(sink.release)
	if err := <-raised; err != nil {
		t.Fatalf("Reconfigure on: %v", err)
	}
	if returnedEarly {
		t.Fatalf("Reconfigure returned while the earlier warning event was still being emitted")
	}
	if err := <-cleared; err != nil {
		t.Fatalf("Reconfigure off: %v", err)
	}

	var order []string
	for _, event := range sink.recorded() {
		switch e := event.(type) {
		case WarningRaised:
			if e.Code == "connection_caps" {
				order = append(order, "raised")
			}
		case WarningCleared:
			if e.Code == "connection_caps" {
				order = append(order, "cleared")
			}
		}
	}
	if len(order) != 2 || order[0] != "raised" || order[1] != "cleared" {
		t.Fatalf("connection_caps events = %v, want [raised cleared]", order)
	}
}

func TestReconfigureApplies(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	changed := validConfig()
	changed.MaxRelayedConnections = 100
	changed.HeartbeatInterval = 10 * time.Second
	changed.RegistrationTimeout = 20 * time.Second
	if err := srv.Reconfigure(changed); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	if snap := srv.Snapshot(); snap.MaxRelayedConnections != 100 {
		t.Fatalf("MaxRelayedConnections = %d", snap.MaxRelayedConnections)
	}
	if got := srv.config().HeartbeatInterval; got != 10*time.Second {
		t.Fatalf("HeartbeatInterval = %v", got)
	}
}

func TestSnapshotCounts(t *testing.T) {
	srv, _, _, _, _ := newDialServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	target := newRegFixture(t, cfg.Address, 42)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	if snap := srv.Snapshot(); snap.Registrations != 1 {
		t.Fatalf("Registrations = %d", snap.Registrations)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDialPerforming(ctx, ts, routingKey, target.rid)
	readSSEEvent(t, reader, relayproto.EventDial)
	snap := srv.Snapshot()
	if snap.PendingDials != 1 {
		t.Fatalf("PendingDials = %d", snap.PendingDials)
	}
	if snap.RelayedConnections != 1 {
		t.Fatalf("RelayedConnections = %d", snap.RelayedConnections)
	}
}

func TestShutdownClosesRegistration(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 43)
	resp, reader := openTargetRegistration(t, srv, ts, routingKey, f)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	done := make(chan error, 1)
	go func() { done <- srv.Shutdown(context.Background()) }()
	data := readSSEEvent(t, reader, relayproto.EventClosing)
	event, err := relayproto.DecodeEvent(relayproto.EventClosing, data)
	if err != nil {
		t.Fatalf("decode closing: %v", err)
	}
	if event.(relayproto.Closing).Reason != relayproto.ReasonRelayStopping {
		t.Fatalf("closing reason = %q", event.(relayproto.Closing).Reason)
	}
	if err := <-done; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// serveOn starts the engine on a loopback listener.
func serveOn(t *testing.T, srv *Server) (string, <-chan error) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(l) }()
	return l.Addr().String(), errCh
}

func TestServeInfoAndShutdown(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, errCh := serveOn(t, srv)

	resp, err := http.Get("http://" + addr + relayproto.PathInfo)
	if err != nil {
		t.Fatalf("get info: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("info status = %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-errCh; !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve returned %v, want ErrServerClosed", err)
	}
	l2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = l2.Close() }()
	if err := srv.Serve(l2); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("second Serve returned %v, want ErrServerClosed", err)
	}
}

func TestServeAuthenticatedRequest(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	addr, _ := serveOn(t, srv)
	defer func() { _ = srv.Shutdown(context.Background()) }()

	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathNonces, nil)
	req.Header.Set("Authorization", "Bearer "+routingKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("nonce request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("nonce status = %d", resp.StatusCode)
	}
}

// rewriteListener wraps a listener and gives each accepted connection the remote
// address remote assigns, so a test can present a gateway peer or a source per
// connection.
type rewriteListener struct {
	net.Listener
	mu     sync.Mutex
	next   int
	remote func(i int) net.Addr
}

func (l *rewriteListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	i := l.next
	l.next++
	l.mu.Unlock()
	return &rewriteConn{Conn: c, remote: l.remote(i)}, nil
}

// rewriteConn is a connection whose RemoteAddr the listener set.
type rewriteConn struct {
	net.Conn
	remote net.Addr
}

func (c *rewriteConn) RemoteAddr() net.Addr { return c.remote }

// gatedUsers is a UserSource whose lookup of one key blocks until released.
type gatedUsers struct {
	inner   UserSource
	block   [32]byte
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedUsers) Lookup(hash [32]byte) (KeyInfo, bool) {
	if hash == g.block {
		g.once.Do(func() { close(g.entered) })
		<-g.release
	}
	return g.inner.Lookup(hash)
}

func (g *gatedUsers) HasUser(user string) bool { return g.inner.HasUser(user) }

// writeRequest writes one raw HTTP/1.1 request with a forwarded client.
func writeRequest(t *testing.T, conn net.Conn, method, path, key, client string) {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s HTTP/1.1\r\nHost: relay.example\r\n", method, path)
	if key != "" {
		fmt.Fprintf(&b, "Authorization: Bearer %s\r\n", key)
	}
	if client != "" {
		fmt.Fprintf(&b, "X-Forwarded-For: %s\r\n", client)
	}
	b.WriteString("\r\n")
	if _, err := io.WriteString(conn, b.String()); err != nil {
		t.Fatalf("write request: %v", err)
	}
}

// TestHeadersRefusalSkipsRequestHandling checks that when admission's headers
// check ends a connection for the per-source limit, its request is not
// authenticated or served, so no nonce is issued.
func TestHeadersRefusalSkipsRequestHandling(t *testing.T) {
	inner := newMemUsers()
	inner.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	secondKey := "prk_" + strings.Repeat("f", 52)
	inner.add(keyHash(secondKey), KeyInfo{User: "alice", KeyID: "efgh5678", State: KeyValid})
	gate := &gatedUsers{inner: inner, block: keyHash(routingKey), entered: make(chan struct{}), release: make(chan struct{})}
	cfg := validConfig()
	cfg.TrustedGateways = []netip.Prefix{netip.MustParsePrefix("198.51.100.0/24")}
	cfg.MaxUnauthenticatedPerSource = 1
	cfg.MaxUnauthenticated = 8
	cfg.MaxConnections = 32
	srv, err := New(cfg, Deps{
		Users:        gate,
		Limits:       fixedLimits{limits: DefaultLimits()},
		DialerTagKey: [32]byte{1},
		Clock:        newFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	listener := &rewriteListener{Listener: raw, remote: func(int) net.Addr {
		return &net.TCPAddr{IP: net.IPv4(198, 51, 100, 1), Port: 5000}
	}}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(listener) }()
	defer shutdownServe(t, srv, errCh)
	defer close(gate.release)

	// A: from the gateway, counted under the forwarded client, held before it
	// authenticates so its slot keeps the client's per-source count.
	a, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatalf("dial first: %v", err)
	}
	defer func() { _ = a.Close() }()
	writeRequest(t, a, http.MethodGet, relayproto.PathMe, routingKey, "203.0.113.9")
	select {
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("the first request did not reach the credential check")
	}

	// B: the same forwarded client, refused by the per-source limit before its
	// request is served.
	b, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatalf("dial second: %v", err)
	}
	defer func() { _ = b.Close() }()
	writeRequest(t, b, http.MethodPost, relayproto.PathNonces, secondKey, "203.0.113.9")
	_ = b.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = b.Read(make([]byte, 1))

	srv.ledger.mu.Lock()
	nonces := len(srv.nonces)
	srv.ledger.mu.Unlock()
	if nonces != 0 {
		t.Fatalf("the refused connection stored %d nonces; its request was served despite the headers check closing it", nonces)
	}
}

// TestAdmissionEvictionPrefersTheIdleConnection checks that a connection that
// has read bytes is evicted after one that has not, because the listener moves
// it to a later progress level.
func TestAdmissionEvictionPrefersTheIdleConnection(t *testing.T) {
	srv, _, clock, _, _ := newRoutingServer(t)
	cfg := srv.config()
	cfg.MaxUnauthenticated = 2
	cfg.MaxUnauthenticatedPerSource = 8
	if err := srv.Reconfigure(cfg); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	remotes := []netip.Addr{
		netip.MustParseAddr("192.0.2.1"),
		netip.MustParseAddr("192.0.2.2"),
		netip.MustParseAddr("192.0.2.3"),
	}
	listener := &rewriteListener{Listener: raw, remote: func(i int) net.Addr {
		ip := remotes[len(remotes)-1]
		if i < len(remotes) {
			ip = remotes[i]
		}
		return &net.TCPAddr{IP: ip.AsSlice(), Port: 40000 + i}
	}}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(listener) }()
	defer shutdownServe(t, srv, errCh)

	// A reads the start of a request, so the listener advances it to levelReading.
	a, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatalf("dial a: %v", err)
	}
	defer func() { _ = a.Close() }()
	if _, err := io.WriteString(a, "GET /v2/me HTTP/1.1\r\n"); err != nil {
		t.Fatalf("write a: %v", err)
	}
	waitFor(t, func() bool {
		srv.admission.mu.Lock()
		defer srv.admission.mu.Unlock()
		return len(srv.admission.levels[levelReading]) == 1
	})

	// B sends nothing, so it stays at levelAccepted.
	b, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatalf("dial b: %v", err)
	}
	defer func() { _ = b.Close() }()
	waitFor(t, func() bool { return srv.admission.state().unauthenticated == 2 })

	clock.Advance(evictionProtected + time.Second/2)

	// C is admitted by evicting one connection: the idle B, not the reading A.
	c, err := net.Dial("tcp", raw.Addr().String())
	if err != nil {
		t.Fatalf("dial c: %v", err)
	}
	defer func() { _ = c.Close() }()
	waitFor(t, func() bool { return srv.admission.state().evictions == 1 })
	if got := evictedSource(srv.admission.summaries()); got != "192.0.2.2" {
		t.Fatalf("the evicted connection's source = %q, want the idle connection 192.0.2.2 (the reading one stayed)", got)
	}
}

// evictedSource returns the source with a recorded eviction, or "".
func evictedSource(summaries []sourceSummary) string {
	for _, summary := range summaries {
		if summary.reasons[reasonEvicted] > 0 {
			return summary.source
		}
	}
	return ""
}

func TestServeRelayFull(t *testing.T) {
	cfg := validConfig()
	cfg.MaxConnections = 1
	cfg.MaxUnauthenticated = 1
	srv, err := New(cfg, validDeps())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	addr, _ := serveOn(t, srv)
	defer func() { _ = srv.Shutdown(context.Background()) }()

	first, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("first connection: %v", err)
	}
	defer func() { _ = first.Close() }()

	second, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("second connection: %v", err)
	}
	defer func() { _ = second.Close() }()
	if _, err := second.Write([]byte("GET /v2/info HTTP/1.1\r\nHost: relay.example\r\n\r\n")); err != nil {
		t.Fatalf("write request: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(second), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("relay_full status = %d", resp.StatusCode)
	}
	var body relayproto.ErrorBody
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.Error.Code != relayproto.CodeRelayFull || body.Error.Limit != relayproto.LimitMaxConnections {
		t.Fatalf("relay_full body = %+v", body.Error)
	}
}

// TestShutdownForceClosesStalledRegistration checks that a Shutdown whose
// context has already ended force-closes a registration stream that is stuck in
// a write because its client stopped reading. The stream's registered close
// function sets its write deadline, which cancellation alone does not do.
func TestShutdownForceClosesStalledRegistration(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	cfg := srv.config()
	f := newRegFixture(t, cfg.Address, 106)
	body := f.registrationBody(t, cfg.Address, obtainNonce(t, srv.Handler(), bobKey), f.rid)

	raw, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = raw.Close() }()
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetReadBuffer(2048)
	}
	if _, err := fmt.Fprintf(raw, "POST %s HTTP/1.1\r\nHost: relay.example\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nAccept: text/event-stream\r\nContent-Length: %d\r\n\r\n", relayproto.PathRegistrations, bobKey, len(body)); err != nil {
		t.Fatalf("write request: %v", err)
	}
	if _, err := raw.Write(body); err != nil {
		t.Fatalf("write body: %v", err)
	}
	// The client never reads the response.

	waitFor(t, func() bool {
		srv.ledger.mu.Lock()
		defer srv.ledger.mu.Unlock()
		return srv.regsByRendezvous[f.rid] != nil
	})
	srv.ledger.mu.Lock()
	reg := srv.regsByRendezvous[f.rid]
	srv.ledger.mu.Unlock()
	if reg == nil {
		t.Fatal("the registration is not installed")
	}

	// Fill the stream until the server's write to the unread socket blocks.
	payload := strings.Repeat("x", 4000)
	idle := time.Now()
	blocked := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		if reg.send(streamEvent{name: relayproto.EventHeartbeat, data: payload}) {
			idle = time.Now()
		} else if time.Since(idle) > 300*time.Millisecond {
			blocked = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !blocked {
		t.Fatal("the registration stream did not stall")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err = srv.Shutdown(ctx)
	elapsed := time.Since(start)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown returned %v, want context.Canceled", err)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("Shutdown took %v, want well under the force-close grace", elapsed)
	}
	// The registration must have ended, not merely be abandoned by the client.
	select {
	case <-reg.done:
	default:
		t.Fatal("the registration stream did not end")
	}

	// The connection must be closed, so a read now reaches EOF or an error.
	_ = raw.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4096)
	for {
		if _, rerr := raw.Read(buf); rerr != nil {
			break
		}
	}
}

// serveDialEnv is a served engine with an alice (dialer) and a bob (target) key.
type serveDialEnv struct {
	srv    *Server
	addr   string
	client *http.Client
	errCh  <-chan error
	sink   *recordingSink
	store  *memoryUsageStore
	clock  *fakeClock
}

// newServeDialEnv starts an engine on a loopback listener.
func newServeDialEnv(t *testing.T) *serveDialEnv {
	t.Helper()
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	users.add(keyHash(bobKey), KeyInfo{User: "bob", KeyID: "wxyz2345", State: KeyValid})
	sink := &recordingSink{}
	store := &memoryUsageStore{}
	clock := newFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	srv, err := New(validConfig(), Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		Usage:        store,
		Events:       sink,
		DialerTagKey: [32]byte{1},
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	addr, errCh := serveOn(t, srv)
	return &serveDialEnv{srv: srv, addr: addr, client: &http.Client{}, errCh: errCh, sink: sink, store: store, clock: clock}
}

// nonce obtains a nonce for one key over the served listener.
func (e *serveDialEnv) nonce(t *testing.T, key string) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+e.addr+relayproto.PathNonces, nil)
	if err != nil {
		t.Fatalf("new nonce request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := e.client.Do(req)
	if err != nil {
		t.Fatalf("nonce request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("nonce status = %d", resp.StatusCode)
	}
	decoded, err := relayproto.DecodeNonce(body)
	if err != nil {
		t.Fatalf("decode nonce: %v", err)
	}
	return decoded.Nonce
}

// register opens bob's registration and returns its response, stream reader and
// rendezvous id.
func (e *serveDialEnv) register(t *testing.T, seed byte) (*http.Response, *bufio.Reader, string) {
	t.Helper()
	cfg := e.srv.config()
	f := newRegFixture(t, cfg.Address, seed)
	body := f.registrationBody(t, cfg.Address, e.nonce(t, bobKey), f.rid)
	req, err := http.NewRequest(http.MethodPost, "http://"+e.addr+relayproto.PathRegistrations, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new registration request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Authorization", "Bearer "+bobKey)
	resp, err := e.client.Do(req)
	if err != nil {
		t.Fatalf("registration request: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("registration status = %d: %s", resp.StatusCode, body)
	}
	reader := bufio.NewReader(resp.Body)
	readSSEEvent(t, reader, relayproto.EventRegistered)
	return resp, reader, f.rid
}

// dialAccept performs a dial and accepts it, returning both data tokens.
func (e *serveDialEnv) dialAccept(t *testing.T, reader *bufio.Reader, rid string) (string, string) {
	t.Helper()
	dialCh := make(chan dialCall, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+e.addr+relayproto.PathDials, strings.NewReader(`{"rendezvous_id":"`+rid+`","purpose":"link"}`))
		if err != nil {
			dialCh <- dialCall{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+routingKey)
		resp, err := e.client.Do(req)
		if err != nil {
			dialCh <- dialCall{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		dialCh <- dialCall{status: resp.StatusCode, body: body}
	}()
	dialData := readSSEEvent(t, reader, relayproto.EventDial)
	event, err := relayproto.DecodeEvent(relayproto.EventDial, dialData)
	if err != nil {
		t.Fatalf("decode dial: %v", err)
	}
	notification := event.(relayproto.Dial)

	req, err := http.NewRequest(http.MethodPost, "http://"+e.addr+relayproto.PathDials+"/"+notification.DialID+"/accept", nil)
	if err != nil {
		t.Fatalf("new accept request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+bobKey)
	resp, err := e.client.Do(req)
	if err != nil {
		t.Fatalf("accept request: %v", err)
	}
	acceptBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("accept status = %d: %s", resp.StatusCode, acceptBody)
	}
	accept, err := relayproto.DecodeAcceptResponse(acceptBody)
	if err != nil {
		t.Fatalf("decode accept: %v", err)
	}

	call := <-dialCh
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != http.StatusOK {
		t.Fatalf("dial status = %d: %s", call.status, call.body)
	}
	dialResp, err := relayproto.DecodeDialResponse(call.body)
	if err != nil {
		t.Fatalf("decode dial answer: %v", err)
	}
	return dialResp.Token, accept.Token
}

// openDataConnAddr opens one data connection against a served listener.
func openDataConnAddr(ctx context.Context, addr, token string) dataResult {
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		return dataResult{err: err}
	}
	req := relayws.ClientRequest{
		URL:         &url.URL{Scheme: "http", Host: addr, Path: relayproto.PathConnect},
		Subprotocol: relayproto.Subprotocol,
		Header:      http.Header{},
	}
	req.Header.Set("Authorization", "Bearer "+token)
	conn, resp, err := relayws.Client(ctx, raw, req)
	if err != nil {
		_ = raw.Close()
		return dataResult{resp: resp, err: err}
	}
	return dataResult{conn: conn}
}

// spliceData opens both data connections and waits until they are joined.
func (e *serveDialEnv) spliceData(t *testing.T, dialerToken, targetToken string) (*relayws.Conn, *relayws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConnAddr(ctx, e.addr, dialerToken) }()
	go func() { results <- openDataConnAddr(ctx, e.addr, targetToken) }()
	first, second := <-results, <-results
	if first.err != nil {
		t.Fatalf("first data connection: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second data connection: %v", second.err)
	}
	return first.conn, second.conn
}

// countRelayedConnectionClosed counts the RelayedConnectionClosed events.
func countRelayedConnectionClosed(sink *recordingSink) int {
	n := 0
	for _, event := range sink.recorded() {
		if _, ok := event.(RelayedConnectionClosed); ok {
			n++
		}
	}
	return n
}

// TestShutdownWaitsForSplicedConnection checks that a served Shutdown returns
// only after a relayed connection has ended and both sides got 1001.
func TestShutdownWaitsForSplicedConnection(t *testing.T) {
	env := newServeDialEnv(t)
	regResp, reader, rid := env.register(t, 60)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	first, second := env.spliceData(t, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	if err := first.WriteBinary([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readBinaryFrame(t, second); string(got) != "hello" {
		t.Fatalf("forwarded %q", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- env.srv.Shutdown(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
	if got := env.srv.Snapshot().RelayedConnections; got != 0 {
		t.Fatalf("RelayedConnections = %d after Shutdown, want 0", got)
	}
	if got := countRelayedConnectionClosed(env.sink); got != 1 {
		t.Fatalf("RelayedConnectionClosed events = %d, want 1", got)
	}
	for _, conn := range []*relayws.Conn{first, second} {
		if code := readFrameUntilClose(t, conn); code != relayproto.CloseRelayStopping {
			t.Fatalf("close code = %d, want %d", code, relayproto.CloseRelayStopping)
		}
	}
	select {
	case err := <-env.errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("Serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
}

// TestShutdownHandlerModeWaitsForSplicedConnection checks that a Shutdown under
// Handler waits for a relayed connection too.
func TestShutdownHandlerModeWaitsForSplicedConnection(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	dialerToken, targetToken, _, cleanup := acceptedDial(t, srv, ts, 62)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConn(ctx, ts, dialerToken) }()
	go func() { results <- openDataConn(ctx, ts, targetToken) }()
	first, second := <-results, <-results
	if first.err != nil {
		t.Fatalf("first data connection: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second data connection: %v", second.err)
	}
	defer func() { _ = first.conn.Close() }()
	defer func() { _ = second.conn.Close() }()
	if err := first.conn.WriteBinary([]byte("hi")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readBinaryFrame(t, second.conn); string(got) != "hi" {
		t.Fatalf("forwarded %q", got)
	}

	done := make(chan error, 1)
	go func() { done <- srv.Shutdown(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
	if got := srv.Snapshot().RelayedConnections; got != 0 {
		t.Fatalf("RelayedConnections = %d after Shutdown, want 0", got)
	}
	if got := countRelayedConnectionClosed(sink); got != 1 {
		t.Fatalf("RelayedConnectionClosed events = %d, want 1", got)
	}
	for _, conn := range []*relayws.Conn{first.conn, second.conn} {
		if code := readFrameUntilClose(t, conn); code != relayproto.CloseRelayStopping {
			t.Fatalf("close code = %d, want %d", code, relayproto.CloseRelayStopping)
		}
	}
}

// TestShutdownContextExpiryClosesConnections checks that Shutdown force-closes
// what is still registered when its context has already ended. The engine ends
// a spliced connection on its own stop path, so on some runs nothing is left
// when Shutdown reaches its wait and it rightly returns nil; a held session
// keeps the expired context in play so the wait always finds work.
func TestShutdownContextExpiryClosesConnections(t *testing.T) {
	env := newServeDialEnv(t)
	regResp, reader, rid := env.register(t, 61)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	first, second := env.spliceData(t, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	if err := first.WriteBinary([]byte("still open")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readBinaryFrame(t, second); string(got) != "still open" {
		t.Fatalf("forwarded %q", got)
	}

	// Hold one long-lived session open until Shutdown force-closes it, so the
	// wait cannot observe an empty tracker and return nil without looking at
	// its context.
	forceClosed := make(chan struct{})
	var closeOnce sync.Once
	var held uint64
	var running bool
	held, running = env.srv.sessions.enter(func() {
		env.srv.sessions.leave(held)
		closeOnce.Do(func() { close(forceClosed) })
	})
	if !running {
		t.Fatal("could not hold a session open")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err := env.srv.Shutdown(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown returned %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Shutdown took %v past its context", elapsed)
	}
	select {
	case <-forceClosed:
	default:
		t.Fatal("Shutdown did not force-close the held session")
	}
	if got := env.srv.Snapshot().RelayedConnections; got != 0 {
		t.Fatalf("RelayedConnections = %d after a forced Shutdown, want 0", got)
	}
	select {
	case err := <-env.errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("Serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
}

// TestShutdownSavesUsageAfterForwardingEnds checks that the last save sees the
// forwarding finished and every byte counted.
func TestShutdownSavesUsageAfterForwardingEnds(t *testing.T) {
	env := newServeDialEnv(t)
	regResp, reader, rid := env.register(t, 63)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	first, second := env.spliceData(t, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	payload := bytes.Repeat([]byte("x"), 4096)
	if err := first.WriteBinary(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readBinaryFrame(t, second); len(got) != len(payload) {
		t.Fatalf("forwarded %d bytes, want %d", len(got), len(payload))
	}

	var mu sync.Mutex
	savedWhileOpen := false
	env.store.onSave = func() {
		if env.srv.Snapshot().RelayedConnections != 0 {
			mu.Lock()
			savedWhileOpen = true
			mu.Unlock()
		}
	}
	if err := env.srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	mu.Lock()
	open := savedWhileOpen
	mu.Unlock()
	if open {
		t.Fatal("usage was saved while a relayed connection was still forwarding")
	}
	saved := env.store.saved()
	if len(saved) == 0 {
		t.Fatal("Shutdown saved no usage")
	}
	if got := saved[len(saved)-1].Relay.BytesForwarded; got < int64(len(payload)) {
		t.Fatalf("saved relay bytes = %d, want at least %d", got, len(payload))
	}
	select {
	case err := <-env.errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("Serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
}

// TestServeShutdownRace checks that a Serve concurrent with a Shutdown always
// returns http.ErrServerClosed.
func TestServeShutdownRace(t *testing.T) {
	for i := 0; i < 30; i++ {
		srv, err := New(validConfig(), validDeps())
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		served := make(chan error, 1)
		go func() { served <- srv.Serve(l) }()
		if err := srv.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		select {
		case err := <-served:
			if !errors.Is(err, http.ErrServerClosed) {
				t.Fatalf("Serve returned %v, want ErrServerClosed", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Serve did not return after Shutdown")
		}
		_ = l.Close()
	}
}

func newRoutingServer(t *testing.T) (*Server, *memUsers, *fakeClock, *recordingSink, *memoryUsageStore) {
	t.Helper()
	users := newMemUsers()
	users.add(keyHash(routingKey), KeyInfo{User: "alice", KeyID: "abcd1234", State: KeyValid})
	clock := newFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	sink := &recordingSink{}
	store := &memoryUsageStore{}
	cfg := validConfig()
	deps := Deps{
		Users:        users,
		Limits:       fixedLimits{limits: DefaultLimits()},
		Usage:        store,
		Events:       sink,
		DialerTagKey: [32]byte{1},
		Clock:        clock,
	}
	srv, err := New(cfg, deps)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return srv, users, clock, sink, store
}

// regFixture is one Broker identity a test registers.
type regFixture struct {
	priv   ed25519.PrivateKey
	pub    ed25519.PublicKey
	pubB64 string
	rid    string
}

// registrationBody builds the JSON body of a registration.
func (f regFixture) registrationBody(t *testing.T, address, nonce, rid string) []byte {
	t.Helper()
	nonceBytes, ok := decodeNonce(nonce)
	if !ok {
		t.Fatalf("nonce %q is not decodable", nonce)
	}
	statement := relayproto.RegistrationStatement(nonceBytes, address, rid)
	signature := ed25519.Sign(f.priv, statement)
	body, err := json.Marshal(relayproto.RegistrationRequest{
		PublicKey:    f.pubB64,
		Address:      address,
		RendezvousID: rid,
		Nonce:        nonce,
		Signature:    base64.RawURLEncoding.EncodeToString(signature),
	})
	if err != nil {
		t.Fatalf("marshal registration: %v", err)
	}
	return body
}

// sseReadTimeout bounds one SSE event read, so a missing event fails the test
// instead of blocking the package.
const sseReadTimeout = 5 * time.Second

func newRegFixture(t *testing.T, address string, seed byte) regFixture {
	t.Helper()
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
	pub := priv.Public().(ed25519.PublicKey)
	rid, err := relayaddr.ID(address, relayproto.Fingerprint(pub))
	if err != nil {
		t.Fatalf("derive rendezvous id: %v", err)
	}
	return regFixture{priv: priv, pub: pub, pubB64: base64.RawURLEncoding.EncodeToString(pub), rid: rid}
}

// readSSEEvent reads one event from a stream, failing the test when it does not
// arrive within sseReadTimeout.
func readSSEEvent(t *testing.T, reader *bufio.Reader, want string) []byte {
	t.Helper()
	type read struct {
		data []byte
		err  error
	}
	done := make(chan read, 1)
	go func() {
		name := ""
		var data []byte
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				done <- read{err: err}
				return
			}
			line = strings.TrimRight(line, "\r\n")
			switch {
			case strings.HasPrefix(line, "event: "):
				name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				data = []byte(strings.TrimPrefix(line, "data: "))
			case line == "":
				if name == want {
					done <- read{data: data}
					return
				}
				name = ""
				data = nil
			}
		}
	}()
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("reading %s: %v", want, got.err)
		}
		return got.data
	case <-time.After(sseReadTimeout):
		t.Fatalf("no %s event within %v", want, sseReadTimeout)
		return nil
	}
}
