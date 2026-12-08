package relayserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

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
