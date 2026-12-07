package relayclient

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/relayproto"
)

// TestCloseWaitsForReplacedRecordDeclines checks that Close waits for a decline
// goroutine of a record a concurrent Reconfigure replaced.
func TestCloseWaitsForReplacedRecordDeclines(t *testing.T) {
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
	// Registered after the client, so this cleanup runs before Close; otherwise
	// an early failure hangs Close.
	var releaseOnce sync.Once
	releaseGated := func() { releaseOnce.Do(func() { close(gated.release) }) }
	t.Cleanup(releaseGated)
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
			DialerTag: "dddddddddddddddddddd",
		})
	}
	gated.waitGated(t, 5, 6*time.Second)

	reconfigured := make(chan struct{})
	go func() {
		c.Reconfigure(nil)
		close(reconfigured)
	}()
	waitFor(t, 3*time.Second, "the replaced record stopping", func() bool { return rec.isStopping() })

	done := make(chan struct{})
	go func() {
		c.Close()
		close(done)
	}()
	select {
	case <-done:
		releaseGated()
		t.Fatal("Close returned while the replaced record's declines were held; the replaced record's goroutines are not tracked")
	case <-time.After(500 * time.Millisecond):
	}
	releaseGated()
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("Close did not return after the declines were released")
	}
	select {
	case <-reconfigured:
	case <-time.After(6 * time.Second):
		t.Fatal("Reconfigure did not return")
	}
}

// TestCloseWaitsForReplacedRecordDelivery checks that Close waits for an
// OnAccepted call in flight on a record a concurrent Reconfigure replaced.
func TestCloseWaitsForReplacedRecordDelivery(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	entered := make(chan struct{})
	hold := make(chan struct{})
	finished := make(chan struct{})
	var enteredOnce, finishedOnce, releaseOnce sync.Once
	onAccepted := func(conn net.Conn) {
		_ = conn.Close()
		enteredOnce.Do(func() { close(entered) })
		<-hold
		finishedOnce.Do(func() { close(finished) })
	}
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity, onAccepted, nil)
	// Registered after the client, so this cleanup runs before Close; otherwise
	// an early failure hangs Close.
	releaseHold := func() { releaseOnce.Do(func() { close(hold) }) }
	t.Cleanup(releaseHold)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	dialer := dialerClient(t, r, "dialer")
	var connMu sync.Mutex
	var dialedConn net.Conn
	var connsClosed bool
	trackConn := func(conn net.Conn) {
		connMu.Lock()
		if connsClosed {
			connMu.Unlock()
			_ = conn.Close()
			return
		}
		dialedConn = conn
		connMu.Unlock()
	}
	t.Cleanup(func() {
		connMu.Lock()
		connsClosed = true
		conn := dialedConn
		connMu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
	})
	go func() {
		conn, derr := dialer.Dial(context.Background(), r.Addr(), id)
		if derr == nil {
			trackConn(conn)
		}
	}()
	select {
	case <-entered:
	case <-time.After(8 * time.Second):
		t.Fatal("OnAccepted was not called")
	}

	reconfigured := make(chan struct{})
	go func() {
		target.Reconfigure(nil)
		close(reconfigured)
	}()
	waitFor(t, 3*time.Second, "the replaced record stopping", func() bool { return rec.isStopping() })

	closeDone := make(chan struct{})
	go func() {
		target.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		releaseHold()
		t.Fatal("Close returned while OnAccepted on the replaced record was still running")
	case <-time.After(300 * time.Millisecond):
	}
	releaseHold()
	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return after OnAccepted was released")
	}
	select {
	case <-finished:
	default:
		t.Fatal("Close returned before OnAccepted finished")
	}
	select {
	case <-reconfigured:
	case <-time.After(3 * time.Second):
		t.Fatal("Reconfigure did not return")
	}
}

// TestDeliveryAfterCloseClosesTheConnection checks that a delivery that reaches
// deliverAccepted after Close closes the connection without calling OnAccepted.
func TestDeliveryAfterCloseClosesTheConnection(t *testing.T) {
	accepted := make(chan struct{}, 1)
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   &fakeSettings{},
		OnAccepted: func(net.Conn) { accepted <- struct{}{} },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c.Close()

	server, client := net.Pipe()
	t.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})
	rec := &closedRecorder{Conn: client}
	c.deliverAccepted(rec)
	select {
	case <-accepted:
		t.Fatal("OnAccepted ran for a delivery that started after Close")
	default:
	}
	if !rec.closed {
		t.Fatal("the connection of a delivery that started after Close was not closed")
	}
}

type closedRecorder struct {
	net.Conn
	closed bool
}

func (c *closedRecorder) Close() error {
	c.closed = true
	return c.Conn.Close()
}
