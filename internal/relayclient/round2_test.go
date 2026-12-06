package relayclient

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/relayproto"
)

// clientWithRoots builds a client for entry with the given roots and dial
// timeout, without a fake clock.
func clientWithRoots(t *testing.T, entry config.RelayEntry, identity *relaytest.Identity, roots *x509.CertPool, dial time.Duration, onAccepted func(net.Conn)) *Client {
	t.Helper()
	if onAccepted == nil {
		onAccepted = func(net.Conn) {}
	}
	settings := &fakeSettings{
		relays: []config.RelayEntry{entry},
		min:    40 * time.Millisecond,
		max:    80 * time.Millisecond,
		grace:  200 * time.Millisecond,
		dial:   dial,
	}
	c, err := New(Options{
		Identity:   identity,
		Settings:   settings,
		OnAccepted: onAccepted,
		RootCAs:    roots,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// countPath returns how many requests matching method and path prefix the relay
// received.
func countPath(r *relaytest.Relay, method, prefix string) int {
	n := 0
	for _, req := range r.Requests() {
		if req.Method == method && strings.HasPrefix(req.Path, prefix) {
			n++
		}
	}
	return n
}

// TestNonceAnswerBounded checks that a held POST /v2/nonces fails the attempt
// with a relay-unreachable text once the nonce bound passes.
func TestNonceAnswerBounded(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	release := r.HoldNextAnswer("/v2/nonces")
	t.Cleanup(release)
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, identity, r.RootCAs(), 2*time.Second, nil)
	c.Start()
	waitFor(t, 13*time.Second, "the nonce bound", func() bool {
		states := c.States()
		return len(states) == 1 && strings.HasPrefix(states[0].Detail, "relay unreachable:")
	})
	release()
}

// TestResponseHeadersBounded checks that a server that sends no response
// headers fails the request once the header bound passes, independent of the
// probe deadline.
func TestResponseHeadersBounded(t *testing.T) {
	stop := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-req.Context().Done():
		case <-stop:
		}
	}))
	t.Cleanup(func() { close(stop); srv.Close() })
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	entry := config.RelayEntry{Name: "home", Address: strings.TrimPrefix(srv.URL, "https://"), APIKey: validKey("a")}
	clients := newHTTPClients(entry, roots, "dev", 2*time.Second)
	reqCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "https://"+entry.Address+"/v2/me", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+entry.APIKey)
	done := make(chan error, 1)
	go func() {
		_, derr := doRequest(reqCtx, clients.request, entry, nil, req)
		done <- derr
	}()
	select {
	case derr := <-done:
		e, ok := derr.(*Error)
		if !ok || e == nil || !strings.HasPrefix(e.Error(), "relay unreachable:") {
			t.Fatalf("error = %v, want a relay-unreachable error", derr)
		}
	case <-time.After(18 * time.Second):
		t.Fatal("the response-header bound did not fire")
	}
}

// TestTLSHandshakeBounded checks that a peer that never completes the TLS
// handshake fails the attempt once link.dial_timeout passes.
func TestTLSHandshakeBounded(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	var conns []net.Conn
	var mu sync.Mutex
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		mu.Unlock()
	})
	entry := config.RelayEntry{Name: "home", Address: ln.Addr().String(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), nil, 400*time.Millisecond, nil)
	c.Start()
	waitFor(t, 4*time.Second, "the TLS handshake bound", func() bool {
		states := c.States()
		return len(states) == 1 && strings.HasPrefix(states[0].Detail, "relay unreachable:")
	})
}

// TestLiveProbeKeepsStreamRunning checks that a held live-phase probe leaves
// keepalives and silence detection running.
func TestLiveProbeKeepsStreamRunning(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 10 * time.Second,
	}})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, identity, r.RootCAs(), 2*time.Second, nil)
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })

	release := r.HoldNextAnswer("/v2/me")
	t.Cleanup(release)
	rec := c.find(entry.Address)
	beforeMe := countPath(r, "GET", "/v2/me")
	rec.dataConnClosed(int(relayproto.CloseKeyInvalid))
	waitFor(t, 5*time.Second, "the held live probe", func() bool { return countPath(r, "GET", "/v2/me") > beforeMe })

	// Keepalives keep flowing while the probe answer is held.
	beforeKeepalive := countPath(r, "POST", "/v2/registrations/")
	waitFor(t, 7*time.Second, "a keepalive while the probe is held", func() bool {
		return countPath(r, "POST", "/v2/registrations/") > beforeKeepalive
	})

	// Silence detection still fires while the probe answer is held.
	r.StallRegistrations()
	waitFor(t, 20*time.Second, "the registration loss while the probe is held", func() bool {
		return stateOf(c) != Registered
	})
	release()
}

// The goroutine frames a leaked decline or live-phase probe leaves behind.
const (
	declineFrame = "relayclient.(*record).decline("
	probeFrame   = "relayclient.(*record).doProbe("
)

// gatedRequestTransport holds matching requests until release, ignoring the
// request context, so a Close that cancels the record's context cannot end them
// and only the record's wait group decides when they are done.
type gatedRequestTransport struct {
	base     http.RoundTripper
	match    func(*http.Request) bool
	armed    atomic.Bool
	inflight atomic.Int32
	entered  chan struct{}
	release  chan struct{}
}

func newGatedRequestTransport(base http.RoundTripper, match func(*http.Request) bool) *gatedRequestTransport {
	return &gatedRequestTransport{
		base:    base,
		match:   match,
		entered: make(chan struct{}, 64),
		release: make(chan struct{}),
	}
}

func (g *gatedRequestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !g.armed.Load() || !g.match(req) {
		return g.base.RoundTrip(req)
	}
	g.inflight.Add(1)
	select {
	case g.entered <- struct{}{}:
	default:
	}
	<-g.release
	g.inflight.Add(-1)
	return nil, errors.New("gated transport released without an answer")
}

// waitGated waits until n matching requests are held.
func (g *gatedRequestTransport) waitGated(t *testing.T, n int32, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, "the gated requests in flight", func() bool { return g.inflight.Load() >= n })
}

// goroutineStacks returns every goroutine's stack.
func goroutineStacks() string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return string(buf[:n])
		}
		buf = make([]byte, 2*len(buf))
	}
}

// hasFrame reports whether any goroutine carries frame.
func hasFrame(frame string) bool {
	return strings.Contains(goroutineStacks(), frame)
}

// TestCloseWaitsForDeclines checks that Close waits for decline goroutines: it
// does not return while a decline is held in a transport the context cannot
// end, and no (*record).decline goroutine survives it.
func TestCloseWaitsForDeclines(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	gated := newGatedRequestTransport(rec.http.request.Transport, func(req *http.Request) bool {
		return strings.HasSuffix(req.URL.Path, "/decline")
	})
	rec.http.request.Transport = gated
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	if hasFrame(declineFrame) {
		t.Fatal("a decline goroutine ran before the test started one")
	}
	rec.mu.Lock()
	rec.accepts = acceptsPerRecord
	rec.mu.Unlock()
	gated.armed.Store(true)
	for i := 0; i < 5; i++ {
		rec.onDial(relayproto.Dial{
			DialID:    fmt.Sprintf("dddddddddddddddddddd%02d", i),
			DialerTag: "dddddddddddddddddddddd",
		})
	}
	gated.waitGated(t, 5, 6*time.Second)
	done := make(chan struct{})
	go func() { c.Close(); close(done) }()
	select {
	case <-done:
		t.Fatal("Close returned while declines were held; declines are not tracked")
	case <-time.After(500 * time.Millisecond):
	}
	close(gated.release)
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("Close did not return after the declines were released")
	}
	if hasFrame(declineFrame) {
		t.Fatal("a (*record).decline goroutine survived Close")
	}
}

// TestCloseWaitsForLiveProbe checks that Close waits for a live-phase probe held
// in a transport the context cannot end, and no (*record).probe goroutine
// survives it.
func TestCloseWaitsForLiveProbe(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	gated := newGatedRequestTransport(rec.http.request.Transport, func(req *http.Request) bool {
		return req.URL.Path == relayproto.PathMe
	})
	rec.http.request.Transport = gated
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	if hasFrame(probeFrame) {
		t.Fatal("a probe goroutine ran before the test started one")
	}
	gated.armed.Store(true)
	rec.dataConnClosed(int(relayproto.CloseKeyInvalid))
	gated.waitGated(t, 1, 6*time.Second)
	done := make(chan struct{})
	go func() { c.Close(); close(done) }()
	select {
	case <-done:
		t.Fatal("Close returned while the live probe was held; the probe is not tracked")
	case <-time.After(500 * time.Millisecond):
	}
	close(gated.release)
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("Close did not return after the probe was released")
	}
	if hasFrame(probeFrame) {
		t.Fatal("a (*record).probe goroutine survived Close")
	}
}

// TestDeclinesBoundedToMaxInFlight checks that a record runs at most its bound
// of declines at once and drops the rest.
func TestDeclinesBoundedToMaxInFlight(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	gated := newGatedRequestTransport(rec.http.request.Transport, func(req *http.Request) bool {
		return strings.HasSuffix(req.URL.Path, "/decline")
	})
	rec.http.request.Transport = gated
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	rec.mu.Lock()
	rec.accepts = acceptsPerRecord
	rec.mu.Unlock()
	gated.armed.Store(true)
	for i := 0; i < 20; i++ {
		rec.onDial(relayproto.Dial{
			DialID:    fmt.Sprintf("dddddddddddddddddddd%02d", i),
			DialerTag: "dddddddddddddddddddddd",
		})
	}
	gated.waitGated(t, maxDeclinesInFlight, 6*time.Second)
	// A goroutine over the bound would start within this window.
	time.Sleep(100 * time.Millisecond)
	var released bool
	release := func() {
		if !released {
			released = true
			close(gated.release)
		}
	}
	if got := gated.inflight.Load(); got != maxDeclinesInFlight {
		// Release the declines so a failing bound does not leave them in flight
		// past the test.
		release()
		t.Fatalf("declines in flight = %d, want the bound %d", got, maxDeclinesInFlight)
	}
	done := make(chan struct{})
	go func() { c.Close(); close(done) }()
	select {
	case <-done:
		t.Fatal("Close returned while declines were held")
	case <-time.After(300 * time.Millisecond):
	}
	release()
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("Close did not return after the declines were released")
	}
	if hasFrame(declineFrame) {
		t.Fatal("a (*record).decline goroutine survived Close")
	}
}

// TestRelayMessageLoggedAtDebug checks that a refusal's message reaches a Debug
// run-log line and never an error text.
func TestRelayMessageLoggedAtDebug(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	r.RefuseNext("/v2/me", relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code:    relayproto.CodeUserLimit,
		Limit:   relayproto.LimitRegistrations,
		Message: "relay-secret-text",
	}})
	log := &syncBuffer{}
	settings := &fakeSettings{
		relays: []config.RelayEntry{{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}},
		min:    40 * time.Millisecond, max: 80 * time.Millisecond, grace: 200 * time.Millisecond, dial: 2 * time.Second,
	}
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   settings,
		OnAccepted: func(net.Conn) {},
		RootCAs:    r.RootCAs(),
		Logger:     slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	c.Start()
	waitFor(t, 5*time.Second, "the relay message at Debug", func() bool {
		return strings.Contains(log.String(), "relay-secret-text")
	})
	for _, st := range c.States() {
		if strings.Contains(st.Detail, "relay-secret-text") {
			t.Fatalf("the relay message reached the detail: %q", st.Detail)
		}
	}
}

// syncBuffer is an io.Writer safe to read while a logger writes to it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
