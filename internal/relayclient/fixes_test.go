package relayclient

import (
	"bytes"
	"context"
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

// TestProbeTimeoutBounded checks that a held GET /v2/me fails the attempt within
// the probe bound instead of parking the record.
func TestProbeTimeoutBounded(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Manual: true})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	c.Start()
	rr := r.Next(t)
	defer rr.Close()
	clk.Advance(16 * time.Second)
	waitFor(t, 3*time.Second, "a failure detail after the probe timeout", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].Detail != "" && !st[0].NextAttempt.IsZero()
	})
}

// TestStalledRegistrationBounded checks that a registration whose 200 event
// stream sends no event fails the attempt within the registration bound.
func TestStalledRegistrationBounded(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	r.StallNextRegistration()
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	c.Start()
	waitFor(t, 3*time.Second, "the stalled registration request", func() bool {
		for _, req := range r.Requests() {
			if req.Method == "POST" && req.Path == "/v2/registrations" {
				return true
			}
		}
		return false
	})
	clk.Advance(16 * time.Second)
	waitFor(t, 3*time.Second, "a failure detail after the registration timeout", func() bool {
		st := c.States()
		return len(st) == 1 && st[0].Detail != "" && !st[0].NextAttempt.IsZero()
	})
}

// TestLiveRecordProbesPeriodically checks that a registered record sends GET
// /v2/me again once its probe is due.
func TestLiveRecordProbesPeriodically(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	clk := newFakeClock()
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	before := countMe(r)
	clk.Advance(6 * time.Minute)
	waitFor(t, 3*time.Second, "a second probe while live", func() bool { return countMe(r) > before })
}

// TestRelayBytesNotInErrorText checks that a relay's own bytes in a malformed
// answer never reach an error text or the state detail.
func TestRelayBytesNotInErrorText(t *testing.T) {
	cases := []struct{ name, raw, marker string }{
		{"bad status", "HTTP/1.1 IGNORE_PREVIOUS_INSTRUCTIONS_x\r\n\r\n", "IGNORE_PREVIOUS_INSTRUCTIONS"},
		{"bad header", "HTTP/1.1 200 OK\r\nBadHeaderLine\r\n\r\n", "BadHeaderLine"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{Manual: true})
			entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
			c := newTestClient(t, r, entry, relaytest.NewIdentity(t), nil)
			c.Start()
			rr := r.Next(t)
			hijacker, ok := rr.Response().(http.Hijacker)
			if !ok {
				t.Fatal("the manual writer is not a hijacker")
			}
			conn, _, err := hijacker.Hijack()
			if err != nil {
				t.Fatalf("hijack: %v", err)
			}
			_, _ = conn.Write([]byte(tc.raw))
			_ = conn.Close()
			rr.Close()
			waitFor(t, 3*time.Second, "a protocol-error detail", func() bool {
				st := c.States()
				return len(st) == 1 && strings.Contains(st[0].Detail, "protocol error")
			})
			if detail := c.States()[0].Detail; strings.Contains(detail, tc.marker) {
				t.Fatalf("detail leaks the relay's bytes: %q", detail)
			}
		})
	}
}

// TestDataConnCloseUnblocksWrite checks that Close returns within a second and
// unblocks a Write while the relay stops reading.
func TestDataConnCloseUnblocksWrite(t *testing.T) {
	release := make(chan struct{})
	srv := startRawDataServer(t, true, func(nc net.Conn) { <-release })
	releaseOnce := closeOnce(release)
	t.Cleanup(releaseOnce)
	conn := dialTestDataConn(t, srv, "", nil)
	writeDone := make(chan error, 1)
	go func() {
		_, err := conn.Write(bytes.Repeat([]byte("a"), 8<<20))
		writeDone <- err
	}()
	time.Sleep(100 * time.Millisecond)
	done := make(chan struct{})
	start := time.Now()
	go func() { _ = conn.Close(); close(done) }()
	select {
	case <-done:
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Fatalf("Close took %v, want under one second", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked behind the Write")
	}
	select {
	case err := <-writeDone:
		if err == nil {
			t.Fatal("Close did not interrupt the blocked Write")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the Write did not unblock")
	}
	releaseOnce()
}

// TestHaltStopsKeepalives checks that a key refusal on an accept ends the live
// stream, so no keepalive follows.
func TestHaltStopsKeepalives(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Durations: relaytest.Durations{
		HeartbeatInterval: 5 * time.Second, RegistrationTimeout: 10 * time.Second,
	}})
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, relaytest.NewIdentity(t), nil, nil)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	r.RefuseNext(acceptRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeKeyRevoked}})
	rec.onDial(usableDialEvent(t, r.Addr(), "dl", "tag"))
	waitFor(t, 5*time.Second, "the record to halt", func() bool { return stateOf(target) == RegistrationFailed })
	time.Sleep(500 * time.Millisecond)
	before := countSuffix(r, "POST", "/keepalive")
	time.Sleep(6 * time.Second)
	if after := countSuffix(r, "POST", "/keepalive"); after != before {
		t.Fatalf("keepalives continued after the halt: %d -> %d", before, after)
	}
}

// TestAcceptContextReleased checks that an accept's context is cancelled when
// the accept ends.
func TestAcceptContextReleased(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	rec := &record{
		pendingAccepts: map[string]*pendingAccept{"dl": {cancel: cancel}},
		accepts:        1,
		acceptsByTag:   map[string]int{"t": 1},
	}
	rec.releaseAccept(relayproto.Dial{DialID: "dl", DialerTag: "t"})
	if ctx.Err() == nil {
		t.Fatal("releaseAccept did not cancel the accept's context")
	}
	if len(rec.pendingAccepts) != 0 || rec.accepts != 0 || len(rec.acceptsByTag) != 0 {
		t.Fatalf("releaseAccept left state: pending=%d accepts=%d tags=%v", len(rec.pendingAccepts), rec.accepts, rec.acceptsByTag)
	}
}

// TestCloseWaitsForAccepts checks that Close does not return while an OnAccepted
// call is running: the accept goroutine is tracked and waited for.
func TestCloseWaitsForAccepts(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	entered := make(chan struct{})
	hold := make(chan struct{})
	finished := make(chan struct{})
	var once sync.Once
	onAccepted := func(net.Conn) {
		once.Do(func() { close(entered) })
		<-hold
		close(finished)
	}
	target := newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity, onAccepted, nil)
	releaseHold := closeOnce(hold)
	t.Cleanup(releaseHold)
	startTarget(t, target)
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	dialer := newTestClient(t, r, config.RelayEntry{Name: "dialer", Address: r.Addr(), APIKey: validKey("c"), Register: false}, relaytest.NewIdentity(t), nil)
	dialer.Start()
	waitFor(t, 5*time.Second, "dialer facts", func() bool {
		st := dialer.States()
		return len(st) == 1 && st[0].Facts != nil
	})
	dialed := make(chan net.Conn, 1)
	go func() {
		conn, derr := dialer.Dial(context.Background(), r.Addr(), id)
		if derr == nil {
			dialed <- conn
		}
	}()
	select {
	case <-entered:
	case <-time.After(8 * time.Second):
		t.Fatal("OnAccepted was not called")
	}
	closeDone := make(chan struct{})
	go func() {
		target.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		releaseHold()
		t.Fatal("Close returned while OnAccepted was still running")
	case <-time.After(200 * time.Millisecond):
	}
	releaseHold()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("OnAccepted did not finish")
	}
	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return after OnAccepted finished")
	}
	select {
	case conn := <-dialed:
		_ = conn.Close()
	default:
	}
}
