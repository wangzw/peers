package relayclient

import (
	"context"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/relayproto"
)

// dialedConn records whether the transport closed the connection it wraps.
type dialedConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *dialedConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// watchRequestDials wraps the record's request transport dialer so the test
// sees every connection it dials and whether it is closed.
func watchRequestDials(t *testing.T, rec *record) func() []*dialedConn {
	t.Helper()
	rt, ok := rec.http.request.Transport.(*relayRoundTripper)
	if !ok {
		t.Fatalf("request transport is %T, want *relayRoundTripper", rec.http.request.Transport)
	}
	inner, ok := rt.base.(*http.Transport)
	if !ok {
		t.Fatalf("base transport is %T, want *http.Transport", rt.base)
	}
	orig := inner.DialContext
	var mu sync.Mutex
	var conns []*dialedConn
	inner.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := orig(ctx, network, address)
		if err != nil {
			return nil, err
		}
		tracked := &dialedConn{Conn: conn}
		mu.Lock()
		conns = append(conns, tracked)
		mu.Unlock()
		return tracked, nil
	}
	return func() []*dialedConn {
		mu.Lock()
		defer mu.Unlock()
		return append([]*dialedConn(nil), conns...)
	}
}

// heldProbeTransport holds a matching request until the test releases it, then
// runs it with the cancellation detached, so only the record's wait group
// decides when it finishes. Like gatedRequestTransport it ignores the context;
// it models a request that asks for a connection after the record's shutdown
// closed its idle connections.
type heldProbeTransport struct {
	base    http.RoundTripper
	match   func(*http.Request) bool
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (h *heldProbeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !h.armed.Load() || !h.match(req) {
		return h.base.RoundTrip(req)
	}
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return h.base.RoundTrip(req.WithContext(context.WithoutCancel(req.Context())))
}

// CloseIdleConnections forwards to the base, so the record's idle-connection
// close reaches the transport this wrapper stands in front of.
func (h *heldProbeTransport) CloseIdleConnections() {
	if c, ok := h.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// TestCloseClosesReplacedRecordPool checks that Close returns only after the
// pool of a record a Reconfigure replaced is closed. The record's probe is held
// past the record's shutdown and released only after Close has begun, so it
// opens its connection and returns it to the pool after shutdown closed the
// pool; Close must still leave no connection of the replaced record open.
func TestCloseClosesReplacedRecordPool(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	dialed := watchRequestDials(t, rec)
	held := &heldProbeTransport{
		base:    rec.http.request.Transport,
		match:   func(req *http.Request) bool { return req.URL.Path == relayproto.PathMe },
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	rec.http.request.Transport = held
	held.armed.Store(true)
	// Registered after the client, so this cleanup runs before Close; otherwise
	// an early failure leaves the held probe in flight and Close hangs.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	c.Start()
	select {
	case <-held.entered:
	case <-time.After(6 * time.Second):
		t.Fatal("the record's probe did not reach the held transport")
	}

	reconfigured := make(chan struct{})
	go func() {
		c.Reconfigure(nil)
		close(reconfigured)
	}()
	waitFor(t, 3*time.Second, "the replaced record stopping", func() bool { return rec.isStopping() })
	select {
	case <-reconfigured:
	case <-time.After(6 * time.Second):
		t.Fatal("Reconfigure did not return while the probe was held")
	}

	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned while the replaced record's probe was held")
	case <-time.After(300 * time.Millisecond):
	}
	release()
	select {
	case <-closeDone:
	case <-time.After(6 * time.Second):
		t.Fatal("Close did not return after the probe was released")
	}

	conns := dialed()
	if len(conns) == 0 {
		t.Fatal("the probe opened no connection")
	}
	for i, conn := range conns {
		if !conn.closed.Load() {
			t.Fatalf("connection %d of the replaced record stayed open after Close returned", i)
		}
	}
}

// TestCloseClosesAnIdleRequestConnection checks that Close closes a connection
// a record's request has already returned to its pool. The connection is idle
// before Close begins, so any close in Close closes it, and only
// relayRoundTripper lets such a close reach the pool.
func TestCloseClosesAnIdleRequestConnection(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	dialed := watchRequestDials(t, rec)
	c.Start()
	waitFor(t, 6*time.Second, "the probe to finish", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.facts != nil
	})
	conns := dialed()
	if len(conns) == 0 {
		t.Fatal("the probe opened no connection")
	}
	c.Close()
	for i, conn := range conns {
		if !conn.closed.Load() {
			t.Fatalf("connection %d stayed open in the record's pool after Close returned", i)
		}
	}
}
