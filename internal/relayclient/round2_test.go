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
	"github.com/wangzw/peers/pkg/relay/relayproto"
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

// TestHeldKeepaliveDoesNotDelaySilence checks that a keepalive whose answer is
// held cannot park the live loop: with the stream stalled as in the end-to-end
// test, so only the silence rule can declare the loss, three heartbeat
// intervals after the last event the registration is lost even while a
// keepalive is in flight.
func TestHeldKeepaliveDoesNotDelaySilence(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   5 * time.Second,
		RegistrationTimeout: 60 * time.Second,
	}})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	registerOnce(t, c)

	// The first keepalive proves the registration live; then stall the stream,
	// as the end-to-end test does, so no heartbeat event can move the silence
	// deadline and only the rule under test can declare the loss.
	waitFor(t, 8*time.Second, "the first keepalive", func() bool {
		return countRoute(r, "POST", "/keepalive") > 0
	})
	r.StallRegistrations()

	release := r.HoldNextKeepaliveAnswer()
	t.Cleanup(release)
	before := countRoute(r, "POST", "/keepalive")
	waitFor(t, 8*time.Second, "the held keepalive", func() bool {
		return countRoute(r, "POST", "/keepalive") > before
	})

	clk.Advance(16 * time.Second)
	waitFor(t, time.Second, "the loss after three heartbeats with a keepalive in flight", func() bool {
		return stateOf(c) != Registered
	})
}

// keepaliveCadenceMargin is how far past one heartbeat interval the cadence
// test waits for the next keepalive, allowing for scheduling and the request's
// trip to the relay.
const keepaliveCadenceMargin = 3 * time.Second

// TestKeepaliveEveryHeartbeatWhileAnAnswerIsHeld checks that a keepalive is
// started on every heartbeat interval whatever the state of the previous one:
// with the first keepalive's answer held, the second still reaches the relay one
// heartbeat later, so a slow answer cannot halve the cadence the relay's
// registration timeout is measured against.
func TestKeepaliveEveryHeartbeatWhileAnAnswerIsHeld(t *testing.T) {
	const heartbeat = 5 * time.Second
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	registerOnce(t, c)

	release := r.HoldNextKeepaliveAnswer()
	t.Cleanup(release)
	waitFor(t, 8*time.Second, "the first keepalive, whose answer is held", func() bool {
		return countRoute(r, "POST", "/keepalive") >= 1
	})
	first := countRoute(r, "POST", "/keepalive")
	waitFor(t, heartbeat+keepaliveCadenceMargin, "the second keepalive one heartbeat after the first, while the first answer is held", func() bool {
		return countRoute(r, "POST", "/keepalive") > first
	})
}

// TestCloseCancelsAndWaitsForHeldKeepalive checks that Close cancels a held
// keepalive and returns well under its one-heartbeat limit, and no
// (*record).keepalive goroutine survives it.
func TestCloseCancelsAndWaitsForHeldKeepalive(t *testing.T) {
	const heartbeat = 5 * time.Second
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	// A keepalive whose request is canceled still has the settle delay to run
	// before its goroutine ends, so a Close that does not wait for it is caught
	// even when the request itself returns at once.
	rec.http.request.Transport = &delayedRequestTransport{
		base:  rec.http.request.Transport,
		delay: closeKeepaliveSettle,
		match: func(req *http.Request) bool { return strings.HasSuffix(req.URL.Path, "/keepalive") },
	}
	registerOnce(t, c)

	release := r.HoldNextKeepaliveAnswer()
	t.Cleanup(release)
	waitFor(t, 8*time.Second, "the keepalive whose answer is held", func() bool {
		return countRoute(r, "POST", "/keepalive") >= 1
	})
	if !hasFrame(keepaliveFrame) {
		t.Fatal("no keepalive goroutine ran while its answer was held")
	}

	start := time.Now()
	c.Close()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Close took %s with a keepalive answer held, want well under the one-heartbeat limit %s", elapsed, heartbeat)
	}
	if hasFrame(keepaliveFrame) {
		t.Fatal("a (*record).keepalive goroutine survived Close")
	}
}

// closeKeepaliveSettle is how long a keepalive request's transport delays its
// result after the request ends, so a Close that did not wait for the keepalive
// goroutine is observed still inside it.
const closeKeepaliveSettle = 200 * time.Millisecond

// delayedRequestTransport delays a matching request's result after the base
// transport returns, whether it answered or failed.
type delayedRequestTransport struct {
	base  http.RoundTripper
	delay time.Duration
	match func(*http.Request) bool
}

func (t *delayedRequestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if t.match(req) {
		time.Sleep(t.delay)
	}
	return resp, err
}

// The goroutine frames a leaked keepalive, decline or live-phase probe leaves
// behind.
const (
	keepaliveFrame = "relayclient.(*record).keepalive("
	declineFrame   = "relayclient.(*record).decline("
	probeFrame     = "relayclient.(*record).doProbe("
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

// closeParkedInShutdown reports whether one goroutine is in Client.Close and
// parked in a record's shutdown.
func closeParkedInShutdown() bool {
	for _, g := range strings.Split(goroutineStacks(), "\n\n") {
		if strings.Contains(g, "relayclient.(*Client).Close(") && strings.Contains(g, "relayclient.(*record).shutdown(") {
			return true
		}
	}
	return false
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
	release := closeOnce(gated.release)
	t.Cleanup(release)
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
	release := closeOnce(gated.release)
	t.Cleanup(release)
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
	release()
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
	release := closeOnce(gated.release)
	t.Cleanup(release)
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

// TestKeepaliveRefusalMessageLoggedAtDebug checks that a refusal answering a
// keepalive with a message reaches a Debug run-log line and never the detail.
func TestKeepaliveRefusalMessageLoggedAtDebug(t *testing.T) {
	const heartbeat = 5 * time.Second
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	r.RefuseNext(keepaliveRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code:    relayproto.CodeUserLimit,
		Limit:   relayproto.LimitRegistrations,
		Message: "relay-keepalive-secret",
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
	waitFor(t, 2*heartbeat, "the keepalive refusal at Debug", func() bool {
		return strings.Contains(log.String(), "relay-keepalive-secret")
	})
	found := false
	for _, line := range strings.Split(log.String(), "\n") {
		if !strings.Contains(line, "relay-keepalive-secret") {
			continue
		}
		found = true
		if !strings.Contains(line, "level=DEBUG") {
			t.Fatalf("the keepalive refusal line is not at Debug: %q", line)
		}
	}
	if !found {
		t.Fatal("no log line carried the keepalive refusal message")
	}
	for _, st := range c.States() {
		if strings.Contains(st.Detail, "relay-keepalive-secret") {
			t.Fatalf("the keepalive refusal message reached the detail: %q", st.Detail)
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
