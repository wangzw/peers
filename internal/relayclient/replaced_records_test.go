package relayclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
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

// acceptIDCatcher records the dial id of the record's accept request and fails
// that request, so a test can answer the dial itself.
type acceptIDCatcher struct {
	base http.RoundTripper

	mu   sync.Mutex
	id   string
	seen chan struct{}
}

func (c *acceptIDCatcher) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(req.URL.Path, "/accept") {
		return c.base.RoundTrip(req)
	}
	c.mu.Lock()
	c.id = strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, relayproto.PathDials+"/"), "/accept")
	c.mu.Unlock()
	select {
	case c.seen <- struct{}{}:
	default:
	}
	return nil, errors.New("the test caught the accept request")
}

func (c *acceptIDCatcher) CloseIdleConnections() {
	if closeIdler, ok := c.base.(interface{ CloseIdleConnections() }); ok {
		closeIdler.CloseIdleConnections()
	}
}

func (c *acceptIDCatcher) dialID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.id
}

// TestAcceptDeliveryAfterCloseClosesTheConnection checks that an accept whose
// delivery starts after Close began closes the data connection it opened and
// calls no OnAccepted, through the accept's own request and data connection
// rather than a direct call of deliverAccepted.
//
// The accept runs on a context the test owns: Close cancels every record's
// context, which ends a production accept before its data connection, so only
// an accept the test keeps alive reaches delivery after Close. Its held answer
// is the seam between the request it sends and the data connection it opens.
func TestAcceptDeliveryAfterCloseClosesTheConnection(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	accepted := make(chan net.Conn, 1)
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(conn net.Conn) { accepted <- conn }, nil)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}

	// The record's own accept only names the dial's id: the catcher fails it so
	// the dial stays unanswered for the test's accept.
	catcher := &acceptIDCatcher{base: rec.http.request.Transport, seen: make(chan struct{}, 1)}
	rec.http.request.Transport = catcher
	dialer := dialerClient(t, r, "dialer")
	dialed := make(chan dialResult, 1)
	go func() {
		conn, derr := dialer.Dial(context.Background(), r.Addr(), id)
		dialed <- dialResult{conn: conn, err: derr}
	}()
	select {
	case <-catcher.seen:
	case <-time.After(8 * time.Second):
		t.Fatal("the record did not try to accept the dial")
	}
	dialID := catcher.dialID()
	if dialID == "" {
		t.Fatal("the caught accept named no dial")
	}
	rec.http.request.Transport = catcher.base

	releaseAnswer := r.HoldNextAcceptAnswer()
	t.Cleanup(releaseAnswer)
	acceptCtx, cancelAccept := context.WithCancel(context.Background())
	t.Cleanup(cancelAccept)
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		rec.acceptDial(acceptCtx, relayproto.Dial{DialID: dialID, DialerTag: "tag"})
	}()
	waitFor(t, 6*time.Second, "the accept request in flight", func() bool {
		return countSuffix(r, "POST", "/accept") >= 1
	})

	closed := make(chan struct{})
	go func() {
		target.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(6 * time.Second):
		releaseAnswer()
		t.Fatal("Close did not return")
	}
	releaseAnswer()

	select {
	case <-acceptDone:
	case <-time.After(8 * time.Second):
		t.Fatal("the accept did not finish after its answer was released")
	}
	select {
	case conn := <-accepted:
		_ = conn.Close()
		t.Fatal("OnAccepted ran for a delivery that started after Close")
	default:
	}

	var res dialResult
	select {
	case res = <-dialed:
	case <-time.After(8 * time.Second):
		t.Fatal("the dialer's Dial did not return after the accept")
	}
	if res.err != nil {
		t.Fatalf("the dialer's Dial failed: %v", res.err)
	}
	t.Cleanup(func() { _ = res.conn.Close() })
	_ = res.conn.SetReadDeadline(time.Now().Add(6 * time.Second))
	if _, err := res.conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("the accepted data connection stayed open after Close")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("the accepted data connection stayed open after Close")
	}
}
