package relayclient

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// dialResult carries a Dial's outcome off the dialing goroutine.
type dialResult struct {
	conn net.Conn
	err  error
}

// runHeldDial starts a Dial and waits until its request reaches held.
func runHeldDial(t *testing.T, c *Client, r *relaytest.Relay, held *heldProbeTransport) <-chan dialResult {
	t.Helper()
	done := make(chan dialResult, 1)
	go func() {
		conn, err := c.Dial(context.Background(), r.Addr(), "dial-id")
		done <- dialResult{conn: conn, err: err}
	}()
	select {
	case <-held.entered:
	case <-time.After(6 * time.Second):
		t.Fatal("the dial did not reach the held transport")
	}
	return done
}

// heldDialTransport arms a held transport for POST /v2/dials, after the
// watches that must see the connection it opens.
func heldDialTransport(t *testing.T, rec *record) *heldProbeTransport {
	t.Helper()
	held := &heldProbeTransport{
		base:    rec.http.request.Transport,
		match:   func(req *http.Request) bool { return req.URL.Path == relayproto.PathDials },
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	rec.http.request.Transport = held
	held.armed.Store(true)
	return held
}

// waitCloseDone waits for a Close started by the test to return.
func waitCloseDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// TestCloseClosesReplacedRecordDialPool checks that Close closes the connection
// a dial opens through a record a Reconfigure replaced.
func TestCloseClosesReplacedRecordDialPool(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	dialed := watchRequestDials(t, rec)
	held := heldDialTransport(t, rec)
	c.Start()
	waitFor(t, 6*time.Second, "the record's first probe", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.facts != nil
	})
	// Registered after the client, so this cleanup runs before Close; otherwise
	// an early failure leaves the dial in flight and Close hangs.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	heldDial := runHeldDial(t, c, r, held)

	reconfigured := make(chan struct{})
	go func() {
		c.Reconfigure(nil)
		close(reconfigured)
	}()
	waitFor(t, 3*time.Second, "the replaced record stopping", func() bool { return rec.isStopping() })
	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()

	release()
	var res dialResult
	select {
	case res = <-heldDial:
	case <-time.After(6 * time.Second):
		t.Fatal("the dial did not return after its request was released")
	}
	if res.conn != nil {
		t.Cleanup(func() { _ = res.conn.Close() })
	}
	waitCloseDone(t, reconfigured, "Reconfigure")
	waitCloseDone(t, closeDone, "Close")
	assertClosedConns(t, dialed(), "the replaced record's dial")
}

// TestCloseClosesHaltedRecordDialPool checks that Close closes the connection
// a dial opens through a current record whose loop has exited after a
// registration stop.
func TestCloseClosesHaltedRecordDialPool(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	dialed := watchRequestDials(t, rec)
	held := heldDialTransport(t, rec)
	c.Start()
	waitFor(t, 6*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	rec.setRegistrationStop("relay.invalid:443")
	waitFor(t, 3*time.Second, "the halted record's loop to exit", func() bool {
		return rec.isHalted() && !hasFrame("relayclient.(*record).run")
	})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	heldDial := runHeldDial(t, c, r, held)

	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()
	// Release only once Close has returned or its goroutine is in the halted
	// record's shutdown, where it waits for the dial before closing the pool;
	// a release while Close is elsewhere would let a fix that never waits pass.
	waitFor(t, 6*time.Second, "Close to return or wait in the halted record's shutdown", func() bool {
		select {
		case <-closeDone:
			return true
		default:
			return closeParkedInShutdown()
		}
	})
	release()
	var res dialResult
	select {
	case res = <-heldDial:
	case <-time.After(6 * time.Second):
		t.Fatal("the dial did not return after its request was released")
	}
	if res.conn != nil {
		t.Cleanup(func() { _ = res.conn.Close() })
	}
	waitCloseDone(t, closeDone, "Close")
	assertClosedConns(t, dialed(), "the halted record's dial")
}

// TestDialCancelledByClose checks that Close cancels a dial in flight: Close
// returns and the dial fails as a canceled request.
func TestDialCancelledByClose(t *testing.T) {
	checkDialCancelledByShutdown(t, true)
}

// TestDialCancelledByReconfigure checks that Reconfigure cancels a dial in
// flight on the record it replaces: Reconfigure returns and the dial fails as a
// canceled request.
func TestDialCancelledByReconfigure(t *testing.T) {
	checkDialCancelledByShutdown(t, false)
}

// checkDialCancelledByShutdown holds a dial's answer and shuts the record down,
// by Close when byClose is set and by Reconfigure otherwise.
func checkDialCancelledByShutdown(t *testing.T, byClose bool) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	release := r.HoldNextDialAnswer()
	t.Cleanup(release)
	dialDone := make(chan error, 1)
	go func() {
		_, err := c.Dial(context.Background(), r.Addr(), "dial-id")
		dialDone <- err
	}()
	waitFor(t, 6*time.Second, "the dial request in flight", func() bool {
		return countRequests(r, "POST", relayproto.PathDials) > 0
	})

	done := make(chan struct{})
	if byClose {
		go func() {
			c.Close()
			close(done)
		}()
	} else {
		go func() {
			c.Reconfigure(nil)
			close(done)
		}()
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		if byClose {
			t.Fatal("Close did not return while the dial was in flight")
		}
		t.Fatal("Reconfigure did not return while the dial was in flight")
	}
	select {
	case err := <-dialDone:
		if err == nil {
			t.Fatal("the cancelled dial returned no error")
		}
		if e := asRelayError(t, err); e.Reason != Unreachable {
			t.Fatalf("reason = %v, want Unreachable", e.Reason)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error %q does not wrap context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dial did not return after the record's shutdown")
	}
}

// TestDialOnStoppingRecordSendsNoRequest checks that a Dial on a record that is
// shutting down fails as a canceled request would and sends no request.
func TestDialOnStoppingRecordSendsNoRequest(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	held := &heldProbeTransport{
		base:    rec.http.request.Transport,
		match:   func(req *http.Request) bool { return req.URL.Path == relayproto.PathMe },
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	rec.http.request.Transport = held
	held.armed.Store(true)
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	c.Start()
	select {
	case <-held.entered:
	case <-time.After(6 * time.Second):
		t.Fatal("the record's probe did not reach the held transport")
	}
	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()
	waitFor(t, 3*time.Second, "the record stopping", func() bool { return rec.isStopping() })

	_, err := c.Dial(context.Background(), r.Addr(), "dial-id")
	if err == nil {
		t.Fatal("Dial on a stopping record returned no error")
	}
	e := asRelayError(t, err)
	if e.Reason != Unreachable {
		t.Fatalf("reason = %v, want Unreachable, the failure of a canceled request", e.Reason)
	}
	if got := countPath(r, "POST", relayproto.PathDials); got != 0 {
		t.Fatalf("the refused dial sent %d request(s)", got)
	}

	release()
	waitCloseDone(t, closeDone, "Close")
}

// assertClosedConns fails for every connection that stayed open.
func assertClosedConns(t *testing.T, conns []*dialedConn, what string) {
	t.Helper()
	if len(conns) == 0 {
		t.Fatalf("%s opened no connection", what)
	}
	for i, conn := range conns {
		if !conn.closed.Load() {
			t.Fatalf("connection %d of %s stayed open after Close returned", i, what)
		}
	}
}
