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
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// closeOnce returns a function that closes ch on its first call, so a test can
// release a held gate on its success path and again from a cleanup.
func closeOnce(ch chan struct{}) func() {
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) }
}

// TestNewRequiresOptions checks that New rejects a missing required option.
func TestNewRequiresOptions(t *testing.T) {
	if _, err := New(Options{}); err == nil {
		t.Fatal("New accepted empty Options")
	}
	if _, err := New(Options{Identity: relaytest.NewIdentity(t)}); err == nil {
		t.Fatal("New accepted Options without Settings")
	}
	if _, err := New(Options{Identity: relaytest.NewIdentity(t), Settings: &fakeSettings{}}); err == nil {
		t.Fatal("New accepted Options without OnAccepted")
	}
}

// TestNewKeepsEntrySource checks that the client keeps the entry source it was
// built with, and that the zero value is EntryFromConfigFile.
func TestNewKeepsEntrySource(t *testing.T) {
	for _, tt := range []struct {
		name   string
		source EntrySource
	}{
		{"config file", EntryFromConfigFile},
		{"startup option", EntryFromStartupOption},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := New(Options{
				Identity:    relaytest.NewIdentity(t),
				Settings:    &fakeSettings{},
				OnAccepted:  func(net.Conn, Purpose) {},
				EntrySource: tt.source,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			t.Cleanup(c.Close)
			if got := c.source; got != tt.source {
				t.Errorf("source = %v, want %v", got, tt.source)
			}
		})
	}
}

// TestCloseIsIdempotent checks that a second Close does nothing.
func TestCloseIsIdempotent(t *testing.T) {
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   &fakeSettings{},
		OnAccepted: func(net.Conn, Purpose) {},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c.Close()
	c.Close()
	if len(c.States()) != 0 {
		t.Error("States is not empty after Close")
	}
}

// attemptCounter records the times handed to OnAttemptWait.
type attemptCounter struct {
	mu    sync.Mutex
	times []time.Time
}

func (c *attemptCounter) add(when time.Time) {
	c.mu.Lock()
	c.times = append(c.times, when)
	c.mu.Unlock()
}

func (c *attemptCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.times)
}

// TestOnAttemptWaitCountsEachRegistrationAttempt checks that the hook fires once
// per registration attempt and not for a probe wait or a registration-off wait.
func TestOnAttemptWaitCountsEachRegistrationAttempt(t *testing.T) {
	settings := func(e config.RelayEntry) *fakeSettings {
		return &fakeSettings{relays: []config.RelayEntry{e}, min: 40 * time.Millisecond, max: 80 * time.Millisecond, grace: 200 * time.Millisecond, dial: 2 * time.Second}
	}

	t.Run("matches the registration attempts", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		refusal := relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations}}
		r.RefuseNext("/v2/nonces", refusal)
		r.RefuseNext("/v2/nonces", refusal)
		counter := &attemptCounter{}
		c, err := New(Options{
			Identity:      relaytest.NewIdentity(t),
			Settings:      settings(config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}),
			OnAccepted:    func(net.Conn, Purpose) {},
			RootCAs:       r.RootCAs(),
			OnAttemptWait: counter.add,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(c.Close)
		c.Start()
		waitFor(t, 6*time.Second, "registered after the refused nonces", func() bool { return stateOf(c) == Registered })
		attempts := countPath(r, "POST", "/v2/nonces")
		waitFor(t, 3*time.Second, "one hook call per registration attempt", func() bool {
			return counter.count() == attempts
		})
		if attempts < 3 {
			t.Fatalf("registration attempts = %d, want at least the two refusals and the success", attempts)
		}
	})

	t.Run("no call for a probe wait", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		refusal := relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations}}
		for i := 0; i < 30; i++ {
			r.RefuseNext("/v2/me", refusal)
		}
		counter := &attemptCounter{}
		c, err := New(Options{
			Identity:      relaytest.NewIdentity(t),
			Settings:      settings(config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}),
			OnAccepted:    func(net.Conn, Purpose) {},
			RootCAs:       r.RootCAs(),
			OnAttemptWait: counter.add,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(c.Close)
		c.Start()
		waitFor(t, 3*time.Second, "several refused probes", func() bool { return countPath(r, "GET", "/v2/me") >= 3 })
		if got := counter.count(); got != 0 {
			t.Fatalf("OnAttemptWait fired %d times for probe waits", got)
		}
	})

	t.Run("no call for a registration-off wait", func(t *testing.T) {
		r := relaytest.New(t, relaytest.Options{})
		counter := &attemptCounter{}
		c, err := New(Options{
			Identity:      relaytest.NewIdentity(t),
			Settings:      settings(config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: false}),
			OnAccepted:    func(net.Conn, Purpose) {},
			RootCAs:       r.RootCAs(),
			OnAttemptWait: counter.add,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(c.Close)
		c.Start()
		waitFor(t, 5*time.Second, "facts", func() bool {
			st := c.States()
			return len(st) == 1 && st[0].Facts != nil
		})
		time.Sleep(300 * time.Millisecond)
		if got := counter.count(); got != 0 {
			t.Fatalf("OnAttemptWait fired %d times for a probe-only record", got)
		}
	})
}

// TestReconfigureDoesNotHoldTheClientLockWhileItWaits checks that Reconfigure
// releases the map mutex before it waits for a replaced record's accepts, so an
// OnAccepted that calls back into the client completes instead of deadlocking.
func TestReconfigureDoesNotHoldTheClientLockWhileItWaits(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	targetIdentity := relaytest.NewIdentity(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	statesDone := make(chan int, 1)
	var once sync.Once
	var target *Client
	target = newAcceptClient(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, targetIdentity,
		func(conn net.Conn, purpose Purpose) {
			_ = conn.Close()
			once.Do(func() { entered <- struct{}{} })
			<-release
			out := make(chan int, 1)
			go func() { out <- len(target.States()) }()
			select {
			case n := <-out:
				statesDone <- n
			case <-time.After(3 * time.Second):
				t.Errorf("States blocked during Reconfigure: the client lock is held while shutdown waits")
				statesDone <- -1
			}
		}, nil)
	releaseOnce := closeOnce(release)
	t.Cleanup(releaseOnce)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	id, err := relayaddr.ID(r.Addr(), targetIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	releaseAnswer := r.HoldNextAcceptAnswer()
	t.Cleanup(releaseAnswer)
	dialer := dialerClient(t, r, "dialer")
	go func() { _, _ = dialer.Dial(context.Background(), r.Addr(), id, PurposeLink) }()
	waitFor(t, 6*time.Second, "the held accept request", func() bool { return countSuffix(r, "POST", "/accept") > 0 })
	releaseAnswer()
	select {
	case <-entered:
	case <-time.After(6 * time.Second):
		t.Fatal("OnAccepted was not entered")
	}
	reconfigured := make(chan struct{})
	go func() {
		target.Reconfigure(nil)
		close(reconfigured)
	}()
	waitFor(t, 3*time.Second, "the replaced record stopping", func() bool { return rec.isStopping() })
	releaseOnce()
	select {
	case <-statesDone:
	case <-time.After(5 * time.Second):
		t.Fatal("States did not return during Reconfigure")
	}
	select {
	case <-reconfigured:
	case <-time.After(5 * time.Second):
		t.Fatal("Reconfigure did not return")
	}
}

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
	armed := watchLiveArmed(c)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	waitLiveArmed(t, armed)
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

// TestHaltStopsKeepalives checks that a key refusal on an accept ends the live
// stream, so no keepalive follows.
func TestHaltStopsKeepalives(t *testing.T) {
	t.Parallel()
	const heartbeat = 5 * time.Second
	clock := relaytest.NewClock(time.Now())
	r := relaytest.New(t, relaytest.Options{Clock: clock, Durations: relaytest.Durations{
		HeartbeatInterval: heartbeat, RegistrationTimeout: 10 * time.Second,
	}})
	target := newAcceptClientWithClock(t, r, config.RelayEntry{Name: "target", Address: r.Addr(), APIKey: validKey("b"), Register: true}, relaytest.NewIdentity(t), nil, nil, clock)
	startTarget(t, target)
	rec := target.find(r.Addr())
	if rec == nil {
		t.Fatal("no record for the target")
	}
	r.RefuseNext(acceptRoute, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeKeyRevoked}})
	rec.onDial(usableDialEvent(t, r.Addr(), "dl", "tag"))
	waitFor(t, 5*time.Second, "the record to halt", func() bool { return stateOf(target) == RegistrationFailed })
	before := countSuffix(r, "POST", "/keepalive")
	clock.Advance(2 * heartbeat)
	time.Sleep(time.Second)
	if after := countSuffix(r, "POST", "/keepalive"); after != before {
		t.Fatalf("keepalives continued after the halt: %d -> %d", before, after)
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
	onAccepted := func(net.Conn, Purpose) {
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
		conn, derr := dialer.Dial(context.Background(), r.Addr(), id, PurposeLink)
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

// clientWithRoots builds a client for entry with the given roots and dial
// timeout, without a fake clock.
func clientWithRoots(t *testing.T, entry config.RelayEntry, identity *relaytest.Identity, roots *x509.CertPool, dial time.Duration, onAccepted func(net.Conn, Purpose)) *Client {
	t.Helper()
	if onAccepted == nil {
		onAccepted = func(net.Conn, Purpose) {}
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
		LookupEnv:  emptyEnv,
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
	t.Parallel()
	r := relaytest.New(t, relaytest.Options{})
	release := r.HoldNextAnswer("/v2/nonces")
	t.Cleanup(release)
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	clk := newFakeClock()
	c := newTestClientWithClock(t, r, entry, identity, nil, clk)
	c.Start()
	waitFor(t, 3*time.Second, "the held nonce request", func() bool {
		return countPath(r, "POST", relayproto.PathNonces) > 0
	})
	clk.Advance(11 * time.Second)
	waitFor(t, 3*time.Second, "the nonce bound", func() bool {
		states := c.States()
		return len(states) == 1 && strings.HasPrefix(states[0].Detail, "relay unreachable:")
	})
	release()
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
// keepalives and silence detection running. Everything runs on the client's
// clock, so the test advances it rather than waiting the heartbeat intervals
// out in real time, and does not advance it after the loss, so the client
// cannot re-register before the test has seen the loss.
func TestLiveProbeKeepsStreamRunning(t *testing.T) {
	t.Parallel()
	const heartbeat = 5 * time.Second
	const silent = 3 * heartbeat
	clk := relaytest.NewClock(time.Now())
	r := relaytest.New(t, relaytest.Options{Clock: clk, Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 10 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)
	rec := c.find(entry.Address)

	// Stall the stream before any advance, so no heartbeat can move the silence
	// deadline once the clock moves; the registered event is the last stream
	// event, at the clock's start. The keepalive the advance starts proves the
	// registration live. The count is taken before the advance, not after: the
	// advance fires the client's heartbeat timer synchronously on this clock,
	// and the keepalive it starts can reach the relay before the test next reads
	// the count, so a count taken after the advance can hold the very keepalive
	// it waits for and no further keepalive comes until the clock moves again.
	r.StallRegistrations()
	beforeKeepalive := countPath(r, "POST", "/v2/registrations/")
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "a keepalive after the stall", func() bool {
		return countPath(r, "POST", "/v2/registrations/") > beforeKeepalive
	})

	release := r.HoldNextAnswer("/v2/me")
	t.Cleanup(release)
	beforeMe := countPath(r, "GET", "/v2/me")
	rec.dataConnClosed(int(relayproto.CloseKeyInvalid))
	waitFor(t, time.Second, "the held live probe", func() bool { return countPath(r, "GET", "/v2/me") > beforeMe })

	// Keepalives keep flowing while the probe answer is held.
	before := countPath(r, "POST", "/v2/registrations/")
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "a keepalive while the probe is held", func() bool {
		return countPath(r, "POST", "/v2/registrations/") > before
	})

	// Advance past the silence deadline, three heartbeats after the last stream
	// event at T+0 and one second beyond it, while the held probe's fifteen-second
	// timeout, started at T+5, is still ahead: the loss is declared while the
	// probe answer is held, not after the probe gave up. The wait before the next
	// attempt is on the same clock, so the client cannot re-register until the
	// clock moves again and the lost state stays observable.
	clk.Advance(silent - 2*heartbeat + time.Second)
	waitFor(t, time.Second, "the registration loss while the probe is held", func() bool {
		return stateOf(c) != Registered
	})
	release()
}

// TestKeepaliveEveryHeartbeatWhileAnAnswerIsHeld checks that a keepalive is
// started on every heartbeat interval whatever the state of the previous one:
// with the first keepalive's answer held, the second still reaches the relay one
// heartbeat later, so a slow answer cannot halve the cadence the relay's
// registration timeout is measured against.
func TestKeepaliveEveryHeartbeatWhileAnAnswerIsHeld(t *testing.T) {
	t.Parallel()
	const heartbeat = 5 * time.Second
	clk := relaytest.NewClock(time.Now())
	r := relaytest.New(t, relaytest.Options{Clock: clk, Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)

	release := r.HoldNextKeepaliveAnswer()
	t.Cleanup(release)
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "the first keepalive, whose answer is held", func() bool {
		return countRoute(r, "POST", "/keepalive") >= 1
	})
	first := countRoute(r, "POST", "/keepalive")
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "the second keepalive one heartbeat after the first, while the first answer is held", func() bool {
		return countRoute(r, "POST", "/keepalive") > first
	})
}

// TestCloseCancelsAndWaitsForHeldKeepalive checks that Close cancels a held
// keepalive and returns well under its one-heartbeat limit, and no
// (*record).keepalive goroutine survives it.
func TestCloseCancelsAndWaitsForHeldKeepalive(t *testing.T) {
	const heartbeat = 5 * time.Second
	clk := relaytest.NewClock(time.Now())
	r := relaytest.New(t, relaytest.Options{Clock: clk, Durations: relaytest.Durations{
		HeartbeatInterval:   heartbeat,
		RegistrationTimeout: 60 * time.Second,
	}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithClock(t, r, entry, relaytest.NewIdentity(t), nil, clk)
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
	armed := watchLiveArmed(c)
	registerOnce(t, c)
	waitLiveArmed(t, armed)

	release := r.HoldNextKeepaliveAnswer()
	t.Cleanup(release)
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "the keepalive whose answer is held", func() bool {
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
		OnAccepted: func(net.Conn, Purpose) {},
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
	t.Parallel()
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
	clk := newFakeClock()
	settings := &fakeSettings{
		relays: []config.RelayEntry{{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}},
		min:    40 * time.Millisecond, max: 80 * time.Millisecond, grace: 200 * time.Millisecond, dial: 2 * time.Second,
	}
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   settings,
		OnAccepted: func(net.Conn, Purpose) {},
		RootCAs:    r.RootCAs(),
		Logger:     slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Clock:      clk,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	armed := watchLiveArmed(c)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	waitLiveArmed(t, armed)
	clk.Advance(heartbeat)
	waitFor(t, time.Second, "the keepalive refusal at Debug", func() bool {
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

// TestLegSelfSignedRefusedWithoutTheControl checks that a self-signed relay is
// refused for an entry that does not trust it, and the text names the remedy.
func TestLegSelfSignedRefusedWithoutTheControl(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "the certificate refusal", func() bool {
		states := c.States()
		return len(states) == 1 && strings.Contains(states[0].Detail, "relay certificate could not be verified")
	})
	detail := c.States()[0].Detail
	if !strings.Contains(detail, "peers relay change home --trust-self-signed") {
		t.Errorf("detail = %q, want the --trust-self-signed remedy", detail)
	}
	if !strings.Contains(detail, "relays.home.trust_self_signed") {
		t.Errorf("detail = %q, want the configuration key", detail)
	}
}

// TestClientSelfSignedControlOnRegisters checks that an entry that trusts a
// self-signed relay registers, and registers again after the relay replaces its
// certificate.
func TestClientSelfSignedControlOnRegisters(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true, TrustSelfSigned: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	before := countRegistrations(r)
	r.ReplaceCertificate(t)
	waitFor(t, 5*time.Second, "a second registration after the certificate changed", func() bool {
		return countRegistrations(r) > before
	})
	waitFor(t, 5*time.Second, "registered again", func() bool { return stateOf(c) == Registered })
}

// TestRegSelfSignedCertificateFailureWaitsReconnectMax checks that a
// certificate failure waits reconnect_max even inside the grace period.
func TestRegSelfSignedCertificateFailureWaitsReconnectMax(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	clock := newFakeClock()
	c := newTestClientWithClock(t, r, entry, identity, nil, clock)
	c.Start()
	waitFor(t, 5*time.Second, "the certificate failure", func() bool {
		states := c.States()
		return len(states) == 1 && !states[0].NextAttempt.IsZero() && strings.Contains(states[0].Detail, "certificate")
	})
	st := c.States()[0]
	const reconnectMax = 80 * time.Millisecond
	if wait := st.NextAttempt.Sub(clock.Now()); wait < reconnectMax {
		t.Errorf("next attempt in %v, want at least reconnect_max %v", wait, reconnectMax)
	}
}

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
	onAccepted := func(conn net.Conn, purpose Purpose) {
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
		conn, derr := dialer.Dial(context.Background(), r.Addr(), id, PurposeLink)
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

// TestFileCapSurvivesReconfigure checks that a file-transfer slot held through
// a relay stays counted after Reconfigure replaces the record for an entry with
// a changed field: a file dial through the fresh record fails
// FileConnectionsFull without a request while the earlier connection is open.
func TestFileCapSurvivesReconfigure(t *testing.T) {
	dKey := validKey("d")
	sKey := validKey("s")
	r := relaytest.New(t, relaytest.Options{Users: []relaytest.User{
		{Name: "dialer", Keys: []relaytest.Key{{ID: "dddddddd", Secret: dKey}}, Limits: relaytest.Limits{RelayedConnections: 2}},
		{Name: "sink", Keys: []relaytest.Key{{ID: "ssssssss", Secret: sKey}}},
	}})

	sinkIdentity := relaytest.NewIdentity(t)
	var sinkMu sync.Mutex
	var sinkConns []net.Conn
	sink := newAcceptClient(t, r, config.RelayEntry{Name: "sink", Address: r.Addr(), APIKey: sKey, Register: true}, sinkIdentity,
		func(c net.Conn, _ Purpose) {
			sinkMu.Lock()
			sinkConns = append(sinkConns, c)
			sinkMu.Unlock()
		}, nil)
	startTarget(t, sink)
	sinkID, err := relayaddr.ID(r.Addr(), sinkIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the sink id: %v", err)
	}

	dialer := newTestClient(t, r, config.RelayEntry{Name: "dialer", Address: r.Addr(), APIKey: dKey, Register: false}, relaytest.NewIdentity(t), nil)
	dialer.Start()
	waitFor(t, 5*time.Second, "dialer facts", func() bool {
		st := dialer.States()
		return len(st) == 1 && st[0].Facts != nil
	})

	// One dialed file connection fills the cap of one.
	conn, err := dialer.Dial(context.Background(), r.Addr(), sinkID, PurposeFile)
	if err != nil {
		t.Fatalf("file dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// Toggling Register changes the entry, so Reconfigure replaces the record.
	dialer.Reconfigure([]config.RelayEntry{{Name: "dialer", Address: r.Addr(), APIKey: dKey, Register: true}})

	before := countRequests(r, "POST", "/v2/dials")
	_, derr := dialer.Dial(context.Background(), r.Addr(), sinkID, PurposeFile)
	var re *Error
	if !errors.As(derr, &re) || re.Reason != FileConnectionsFull {
		t.Fatalf("dial after Reconfigure = %v, want FileConnectionsFull", derr)
	}
	if got := countRequests(r, "POST", "/v2/dials"); got != before {
		t.Fatalf("the relay saw %d dial requests, want %d", got, before)
	}

	sinkMu.Lock()
	for _, c := range sinkConns {
		_ = c.Close()
	}
	sinkMu.Unlock()
}

// TestFileCapSharedAcrossDialAndAdmit checks that a client counts the file
// connections it dials and the accepted file connections it admits under one
// cap per relay: with one of each at a cap of two, a further file dial fails
// FileConnectionsFull without a request and a file dial notification is
// declined busy.
func TestFileCapSharedAcrossDialAndAdmit(t *testing.T) {
	bothKey := validKey("b")
	peerKey := validKey("p")
	otherKey := validKey("e")
	sinkKey := validKey("s")
	r := relaytest.New(t, relaytest.Options{Users: []relaytest.User{
		{Name: "both", Keys: []relaytest.Key{{ID: "bbbbbbbb", Secret: bothKey}}, Limits: relaytest.Limits{RelayedConnections: 4}},
		{Name: "peer", Keys: []relaytest.Key{{ID: "pppppppp", Secret: peerKey}}},
		{Name: "other", Keys: []relaytest.Key{{ID: "eeeeeeee", Secret: otherKey}}},
		{Name: "sink", Keys: []relaytest.Key{{ID: "ssssssss", Secret: sinkKey}}},
	}})

	// The sink accepts and holds what the "both" client dials.
	sinkIdentity := relaytest.NewIdentity(t)
	var sinkMu sync.Mutex
	var sinkConns []net.Conn
	sink := newAcceptClient(t, r, config.RelayEntry{Name: "sink", Address: r.Addr(), APIKey: sinkKey, Register: true}, sinkIdentity,
		func(c net.Conn, _ Purpose) {
			sinkMu.Lock()
			sinkConns = append(sinkConns, c)
			sinkMu.Unlock()
		}, nil)
	startTarget(t, sink)
	sinkID, err := relayaddr.ID(r.Addr(), sinkIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the sink id: %v", err)
	}

	// The "both" client is a target too; it admits the file connection the peer
	// dials to it.
	bothIdentity := relaytest.NewIdentity(t)
	accepted := make(chan net.Conn, 4)
	both := newAcceptClient(t, r, config.RelayEntry{Name: "both", Address: r.Addr(), APIKey: bothKey, Register: true}, bothIdentity,
		func(c net.Conn, purpose Purpose) {
			if purpose == PurposeFile {
				accepted <- c
			}
		}, nil)
	startTarget(t, both)
	bothID, err := relayaddr.ID(r.Addr(), bothIdentity.Fingerprint())
	if err != nil {
		t.Fatalf("derive the both id: %v", err)
	}

	newDialer := func(name, key string) *Client {
		c := newTestClient(t, r, config.RelayEntry{Name: name, Address: r.Addr(), APIKey: key, Register: false}, relaytest.NewIdentity(t), nil)
		c.Start()
		waitFor(t, 5*time.Second, name+" facts", func() bool {
			st := c.States()
			return len(st) == 1 && st[0].Facts != nil
		})
		return c
	}
	peer := newDialer("peer", peerKey)
	other := newDialer("other", otherKey)

	// One admitted accepted file connection.
	peerConn, err := peer.Dial(context.Background(), r.Addr(), bothID, PurposeFile)
	if err != nil {
		t.Fatalf("peer file dial: %v", err)
	}
	defer func() { _ = peerConn.Close() }()
	var acceptedConn net.Conn
	select {
	case acceptedConn = <-accepted:
	case <-time.After(8 * time.Second):
		t.Fatal("the both client was not handed the peer's file connection")
	}
	defer func() { _ = acceptedConn.Close() }()
	if aerr := both.AdmitFile(acceptedConn); aerr != nil {
		t.Fatalf("AdmitFile: %v", aerr)
	}

	// One dialed file connection; with the admitted one this fills the cap.
	dialed, err := both.Dial(context.Background(), r.Addr(), sinkID, PurposeFile)
	if err != nil {
		t.Fatalf("both file dial: %v", err)
	}
	defer func() { _ = dialed.Close() }()

	// A further file dial fails FileConnectionsFull without a request.
	before := countRequests(r, "POST", "/v2/dials")
	if _, derr := both.Dial(context.Background(), r.Addr(), sinkID, PurposeFile); derr == nil {
		t.Fatal("a file dial succeeded at the shared cap")
	} else {
		var re *Error
		if !errors.As(derr, &re) || re.Reason != FileConnectionsFull {
			t.Fatalf("reason = %v, want FileConnectionsFull", derr)
		}
	}
	if got := countRequests(r, "POST", "/v2/dials"); got != before {
		t.Fatalf("the relay saw %d dial requests at the cap, want %d", got, before)
	}

	// A file dial notification to the same client is declined busy.
	if _, derr := other.Dial(context.Background(), r.Addr(), bothID, PurposeFile); derr == nil {
		t.Fatal("a file dial to a client at its shared cap succeeded")
	}
	waitFor(t, 5*time.Second, "busy decline", func() bool {
		for _, reason := range declineReasons(r) {
			if reason == relayproto.DeclineBusy {
				return true
			}
		}
		return false
	})

	sinkMu.Lock()
	for _, c := range sinkConns {
		_ = c.Close()
	}
	sinkMu.Unlock()
}
