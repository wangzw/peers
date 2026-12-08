package relayserver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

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
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+e.addr+relayproto.PathDials, strings.NewReader(`{"rendezvous_id":"`+rid+`"}`))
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
