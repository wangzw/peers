package link

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
)

// unreachableAddr is intercepted by dialContext and fails the dial, so a test
// that needs a failed dial does not depend on a port staying free.
const unreachableAddr = "127.0.0.1:1"

type dialEvent struct {
	up   bool
	peer Fingerprint
	salt []byte
}

type dialHarness struct {
	l        *Link
	peers    *linktest.FakePeers
	settings *linktest.FakeSettings
	clock    *linktest.FakeClock

	mu     sync.Mutex
	events []dialEvent
	dialed []string
}

func newDialHarness(t *testing.T) *dialHarness {
	t.Helper()
	return newDialHarnessWithClock(t, nil)
}

func newDialHarnessWithClock(t *testing.T, wrap func(*linktest.FakeClock) Clock) *dialHarness {
	t.Helper()
	peers := linktest.NewFakePeers(t)
	settings := linktest.NewFakeSettings("self")
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	var linkClock Clock = clock
	if wrap != nil {
		linkClock = wrap(clock)
	}
	h := &dialHarness{peers: peers, settings: settings, clock: clock}
	l, err := New(Options{
		Peers:    peers,
		Settings: settings,
		Clock:    linkClock,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.l = l
	l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == unreachableAddr {
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	l.Subscribe(h.onUp, h.onDown)

	t.Cleanup(l.notifier.stop)
	t.Cleanup(func() {
		for _, peer := range peers.Peers() {
			l.Drop(peer.Fingerprint)
		}
	})
	return h
}

func (h *dialHarness) onUp(peer Fingerprint, salt []byte) {
	h.mu.Lock()
	h.events = append(h.events, dialEvent{up: true, peer: peer, salt: append([]byte(nil), salt...)})
	h.mu.Unlock()
}

func (h *dialHarness) onDown(peer Fingerprint) {
	h.mu.Lock()
	h.events = append(h.events, dialEvent{peer: peer})
	h.mu.Unlock()
}

func (h *dialHarness) recordDial(address string) {
	h.mu.Lock()
	h.dialed = append(h.dialed, address)
	h.mu.Unlock()
}

func (h *dialHarness) start() {
	SetTestKnobs(h.l, TestKnobs{OnDial: h.recordDial})
	h.l.Start()
}

func (h *dialHarness) dialedAddrs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.dialed...)
}

func (h *dialHarness) dialCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.dialed)
}

func (h *dialHarness) waitDialCount(t *testing.T, n int) {
	t.Helper()
	waitFor(t, func() bool { return h.dialCount() >= n })
}

func (h *dialHarness) waitEventCount(t *testing.T, n int) []dialEvent {
	t.Helper()
	waitFor(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.events) >= n
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]dialEvent(nil), h.events...)
}

func (h *dialHarness) waitUp(t *testing.T, peer Fingerprint) []byte {
	t.Helper()
	waitFor(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, ev := range h.events {
			if ev.up && ev.peer == peer {
				return true
			}
		}
		return false
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ev := range h.events {
		if ev.up && ev.peer == peer {
			return ev.salt
		}
	}
	return nil
}

func (h *dialHarness) upCount(peer Fingerprint) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, ev := range h.events {
		if ev.up && ev.peer == peer {
			n++
		}
	}
	return n
}

func (h *dialHarness) downCount(peer Fingerprint) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, ev := range h.events {
		if !ev.up && ev.peer == peer {
			n++
		}
	}
	return n
}

func (h *dialHarness) state(peer Fingerprint) LinkState {
	return h.l.State(peer)
}

func (h *dialHarness) waitState(t *testing.T, peer Fingerprint, what string, cond func(LinkState) bool) LinkState {
	t.Helper()
	waitFor(t, func() bool { return cond(h.l.State(peer)) })
	st := h.l.State(peer)
	if !cond(st) {
		t.Fatalf("link state of %s: %+v (%s)", peer, st, what)
	}
	return st
}

func (h *dialHarness) waitWorkers(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		h.l.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatalf("dial loop did not exit within %v", eventTimeout)
	}
}

func (h *dialHarness) hasEvent(kind config.EventKind) bool {
	for _, ev := range h.settings.Events() {
		if ev.Event == kind {
			return true
		}
	}
	return false
}

func serveAcceptor(t *testing.T, h *dialHarness) string {
	return serveAcceptorWith(t, h, nil)
}

func serveAcceptorWith(t *testing.T, h *dialHarness, onStream func(c *conn, tr *trackedConn)) string {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveAcceptorOn(t, h, raw, onStream)
	return raw.Addr().String()
}

// serveAcceptorOn serves the acceptor on raw, so a test can wrap the listener
// to observe the connections the server accepts.
func serveAcceptorOn(t *testing.T, h *dialHarness, raw net.Listener, onStream func(c *conn, tr *trackedConn)) {
	t.Helper()
	if onStream == nil {
		onStream = func(c *conn, tr *trackedConn) {
			if delivered, ok := h.l.serveInbound(c, tr); ok {
				h.l.runConn(c, delivered)
			}
		}
	}
	ln := &trackingListener{Listener: raw, reg: h.l.unauth}
	srv := h.l.newGRPCServer(onStream)
	h.l.notifier.start()
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = ln.Close()
	})
}

// TestREQBrokerPairing019_StartDialsDialerPeersImmediately checks that Start
// dials every peer this side is the dialer of and never dials an
// acceptor-side peer.
func TestREQBrokerPairing019_StartDialsDialerPeersImmediately(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	otherFP := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(otherFP, pairing.RoleAcceptor, "other")

	dialer.start()

	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	if st := dialer.state(otherFP); st.Phase != PhaseWaiting {
		t.Fatalf("acceptor-side peer phase = %v, want waiting", st.Phase)
	}
	addrs := dialer.dialedAddrs()
	if len(addrs) != 1 || addrs[0] != addr {
		t.Fatalf("dialed %v, want only %s", addrs, addr)
	}
}

// TestDialOrderUsesLastConnectedFirst checks that a dial round tries the last
// connected address first.
func TestDialOrderUsesLastConnectedFirst(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	good := serveAcceptor(t, acceptor)
	bad := unreachableAddr

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", bad, good)
	dialer.peers.SetCandidates(acceptorFP, []string{bad, good}, good)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	dialer.waitUp(t, acceptorFP)

	addrs := dialer.dialedAddrs()
	if len(addrs) == 0 || addrs[0] != good {
		t.Fatalf("first dialed address %v, want %s", addrs, good)
	}
}

// tlsRecorder is a plain TLS server that records what its clients present. The
// server side of link is out of scope here, so a test that needs to see the
// client's certificate uses this instead of a Link acceptor.
type tlsRecorder struct {
	addr        string
	handshakes  atomic.Int32
	finished    atomic.Int32
	completed   atomic.Int32
	clientCerts atomic.Int32
	bytesAfter  atomic.Int64
}

func startTLSRecorder(t *testing.T, id linktest.Identity) *tlsRecorder {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	r := &tlsRecorder{addr: ln.Addr().String()}
	go func() {
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			go r.serve(raw, id)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return r
}

func (r *tlsRecorder) serve(raw net.Conn, id linktest.Identity) {
	defer r.finished.Add(1)
	defer func() { _ = raw.Close() }()
	_ = raw.SetDeadline(time.Now().Add(eventTimeout))
	tc := tls.Server(raw, id.TLSConfig())
	r.handshakes.Add(1)
	if err := tc.Handshake(); err != nil {
		return
	}
	if len(tc.ConnectionState().PeerCertificates) > 0 {
		r.clientCerts.Add(1)
	}
	r.completed.Add(1)
	buf := make([]byte, 4096)
	for {
		n, err := tc.Read(buf)
		if n > 0 {
			r.bytesAfter.Add(int64(n))
		}
		if err != nil {
			return
		}
	}
}

// TestFingerprintMismatchSkipsAddress checks that an address whose certificate
// fingerprint is not the peer's is abandoned before this side presents its
// certificate, and the next one is tried.
func TestFingerprintMismatchSkipsAddress(t *testing.T) {
	dialer := newDialHarness(t)
	target := newDialHarness(t)
	impostor := startTLSRecorder(t, linktest.NewIdentity(t))

	targetAddr := serveAcceptor(t, target)

	dialerFP := dialer.peers.Fingerprint()
	targetFP := target.peers.Fingerprint()
	dialer.peers.Add(targetFP, pairing.RoleDialer, "target", impostor.addr, targetAddr)
	target.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	dialer.waitUp(t, targetFP)

	waitFor(t, func() bool { return impostor.finished.Load() >= 1 })
	if n := impostor.handshakes.Load(); n < 1 {
		t.Fatalf("impostor saw %d handshakes, want at least 1", n)
	}
	if n := impostor.clientCerts.Load(); n != 0 {
		t.Fatalf("impostor saw %d client certificates, want 0", n)
	}
	if st := dialer.state(targetFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase = %v, want established", st.Phase)
	}
}

// TestREQBrokerPairing053_RedialPresentsNoCertificateToAnotherHost checks that
// redialing a peer whose address now leads to another host presents no
// certificate and sends no frame, and that the link recovers once the address
// leads to the peer again.
func TestREQBrokerPairing053_RedialPresentsNoCertificateToAnotherHost(t *testing.T) {
	dialer := newDialHarness(t)
	target := newDialHarness(t)
	impostor := startTLSRecorder(t, linktest.NewIdentity(t))
	targetAddr := serveAcceptor(t, target)
	proxy := linktest.NewProxy(t, targetAddr)

	dialerFP := dialer.peers.Fingerprint()
	targetFP := target.peers.Fingerprint()
	dialer.peers.Add(targetFP, pairing.RoleDialer, "target", proxy.Addr())
	target.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	dialer.waitUp(t, targetFP)
	target.waitUp(t, dialerFP)

	proxy.Close()
	dialer.waitState(t, targetFP, "backoff after the link went down", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})

	// The peer's only candidate address now leads to another host.
	dialer.peers.SetCandidates(targetFP, []string{impostor.addr}, "")

	for round := 1; round <= 2; round++ {
		st := dialer.waitState(t, targetFP, "backoff before a redial", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
		})
		delay := st.NextDial.Sub(dialer.clock.Now())
		dialer.clock.WaitPending(t, 1)
		dialer.clock.Advance(delay)
		waitFor(t, func() bool { return impostor.handshakes.Load() >= int32(round) })
	}

	waitFor(t, func() bool { return impostor.finished.Load() >= 2 })
	if n := impostor.clientCerts.Load(); n != 0 {
		t.Fatalf("impostor saw %d client certificates across redials, want 0", n)
	}
	if n := impostor.bytesAfter.Load(); n != 0 {
		t.Fatalf("impostor read %d bytes after a handshake, want no stream", n)
	}
	if st := dialer.state(targetFP); st.Phase != PhaseDialing && st.Phase != PhaseBackoff {
		t.Fatalf("phase after redials = %v, want dialing or backoff", st.Phase)
	}

	// The address leads to the peer again; the link recovers with no call.
	dialer.peers.SetCandidates(targetFP, []string{targetAddr}, "")
	st := dialer.waitState(t, targetFP, "backoff before recovery", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(st.NextDial.Sub(dialer.clock.Now()))
	waitFor(t, func() bool { return dialer.upCount(targetFP) >= 2 })
	if st := dialer.state(targetFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase after recovery = %v, want established", st.Phase)
	}
}

// TestAllCandidatesFailBackoff checks that a round in which every candidate
// fails enters backoff, with the interval doubling and the timer armed for the
// published NextDial.
func TestAllCandidatesFailBackoff(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	addr := unreachableAddr
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", addr)

	dialer.start()

	first := dialer.waitState(t, fp, "first backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	if first.LastFailure != FailUnreachable {
		t.Fatalf("last failure = %v, want unreachable", first.LastFailure)
	}
	if want := dialer.clock.Now().Add(time.Second); !first.NextDial.Equal(want) {
		t.Fatalf("next dial = %v, want %v", first.NextDial, want)
	}

	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, 2)

	second := dialer.waitState(t, fp, "second backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	if want := dialer.clock.Now().Add(2 * time.Second); !second.NextDial.Equal(want) {
		t.Fatalf("next dial = %v, want %v", second.NextDial, want)
	}

	dialer.clock.WaitPending(t, 1)
	earliest, ok := dialer.clock.Earliest()
	if !ok {
		t.Fatal("no pending backoff timer")
	}
	if !earliest.Equal(second.NextDial) {
		t.Fatalf("earliest timer deadline = %v, want next dial %v", earliest, second.NextDial)
	}
}

// delayedAfterFuncClock delays every timer registration, widening the window
// between a backoff becoming visible and its timer being armed.
type delayedAfterFuncClock struct {
	Clock
	delay time.Duration
}

func (c delayedAfterFuncClock) AfterFunc(d time.Duration, f func()) func() bool {
	time.Sleep(c.delay)
	return c.Clock.AfterFunc(d, f)
}

// TestBackoffTimerIsRegisteredWhenPhaseIsVisible checks that a dialer which
// publishes PhaseBackoff has already armed the timer that ends the backoff.
func TestBackoffTimerIsRegisteredWhenPhaseIsVisible(t *testing.T) {
	dialer := newDialHarnessWithClock(t, func(c *linktest.FakeClock) Clock {
		return delayedAfterFuncClock{Clock: c, delay: 250 * time.Millisecond}
	})
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	dialer.waitState(t, fp, "backoff published with its timer", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	before := dialer.dialCount()
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, before+1)
}

// TestKickEndsBackoff checks that Kick makes a dial loop in backoff dial at
// once.
func TestKickEndsBackoff(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	dialer.start()
	dialer.waitState(t, fp, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})
	before := dialer.dialCount()

	dialer.l.Kick(fp)
	dialer.waitDialCount(t, before+1)
}

// TestREQBrokerPairing035_RejectedStopsRedialing checks that a peer rejecting
// with not-a-peer moves the link to rejected, audits it and stops dialing.
func TestREQBrokerPairing035_RejectedStopsRedialing(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)

	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)

	dialer.start()

	st := dialer.waitState(t, acceptorFP, "rejected", func(st LinkState) bool {
		return st.Phase == PhaseRejected
	})
	if st.LastFailure != FailNotAPeer {
		t.Fatalf("last failure = %v, want not_a_peer", st.LastFailure)
	}
	waitFor(t, func() bool { return dialer.hasEvent(config.EventRejectedByPeer) })
	ev := dialer.settings.Events()
	var found bool
	for _, e := range ev {
		if e.Event == config.EventRejectedByPeer {
			found = true
			if e.Peer == nil || e.Peer.Fingerprint != acceptorFP {
				t.Fatalf("rejected_by_peer peer = %+v, want %s", e.Peer, acceptorFP)
			}
		}
	}
	if !found {
		t.Fatal("no rejected_by_peer audit event")
	}

	before := dialer.dialCount()
	dialer.waitWorkers(t)
	if n := dialer.clock.Pending(); n != 0 {
		t.Fatalf("%d fake timers pending after the rejection, want none", n)
	}
	for i := 0; i < 3; i++ {
		dialer.clock.Advance(10 * time.Minute)
	}
	dialer.l.Kick(acceptorFP)
	if got := dialer.dialCount(); got != before {
		t.Fatalf("dialed %d more times after rejection, want none", got-before)
	}
}

// TestRoleMismatchBacksOff checks that a role mismatch puts the dialer into
// backoff and it dials again after the interval.
func TestRoleMismatchBacksOff(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	acceptor.peers.Add(dialerFP, pairing.RoleDialer, "dialer")

	dialer.start()

	st := dialer.waitState(t, acceptorFP, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})
	if st.LastFailure != FailRoleMismatch {
		t.Fatalf("last failure = %v, want role_mismatch", st.LastFailure)
	}

	dialer.clock.WaitPending(t, 1)
	before := dialer.dialCount()
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, before+1)
}

// TestREQBrokerPairing018_ReconnectAfterOutage checks that a dialer backs off
// with connection_lost after an outage and reconnects after the interval.
func TestREQBrokerPairing018_ReconnectAfterOutage(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	acceptorAddr := serveAcceptor(t, acceptor)
	proxy := linktest.NewProxy(t, acceptorAddr)

	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	obs := dialer.peers.Observed(acceptorFP)
	if len(obs.Connected) == 0 || obs.Connected[len(obs.Connected)-1] != proxy.Addr() {
		t.Fatalf("connected addresses = %v, want last %s", obs.Connected, proxy.Addr())
	}

	proxy.CloseConns()
	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })

	st := dialer.waitState(t, acceptorFP, "backoff after outage", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	if st.LastFailure != FailConnectionLost {
		t.Fatalf("last failure = %v, want connection_lost", st.LastFailure)
	}
	offset := st.NextDial.Sub(dialer.clock.Now())
	if offset < 0 || offset >= time.Second/2 {
		t.Fatalf("first wait after the outage = %v, want an offset below %v", offset, time.Second/2)
	}

	dialer.clock.Advance(offset)
	waitFor(t, func() bool { return dialer.upCount(acceptorFP) >= 2 })
	if st := dialer.state(acceptorFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase after reconnect = %v, want established", st.Phase)
	}
}

// TestBackoffCappedOverManyFailures checks that the backoff interval stays
// within the configured maximum over many failures.
func TestBackoffCappedOverManyFailures(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	const max = 60 * time.Second
	for i := 0; i < 10; i++ {
		st := dialer.waitState(t, fp, "backoff", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
		})
		d := st.NextDial.Sub(dialer.clock.Now())
		if d <= 0 || d >= max+max/2 {
			t.Fatalf("round %d backoff = %v, want within (0, %v)", i+1, d, max+max/2)
		}
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, i+2)
	}
}

// TestBackoffReadsSettingsEachTime checks that a reconnect bound changed during
// a backoff applies to the next round.
func TestBackoffReadsSettingsEachTime(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	dialer.waitState(t, fp, "first backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	dialer.settings.SetReconnect(3*time.Second, 60*time.Second)

	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, 2)

	st := dialer.waitState(t, fp, "second backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	if want := dialer.clock.Now().Add(6 * time.Second); !st.NextDial.Equal(want) {
		t.Fatalf("next dial = %v, want %v", st.NextDial, want)
	}
}

// TestSuccessResetsBackoff checks that an established link resets the doubling
// backoff to the configured minimum.
func TestSuccessResetsBackoff(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	acceptor := newDialHarness(t)
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))

	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", unreachableAddr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	dialer.start()

	dialer.waitState(t, acceptorFP, "first backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(time.Second)

	second := dialer.waitState(t, acceptorFP, "second backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	if want := dialer.clock.Now().Add(2 * time.Second); !second.NextDial.Equal(want) {
		t.Fatalf("second next dial = %v, want %v", second.NextDial, want)
	}

	dialer.peers.SetCandidates(acceptorFP, []string{proxy.Addr()}, "")
	dialer.clock.WaitPending(t, 1)
	dialer.clock.Advance(2 * time.Second)
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	before := dialer.dialCount()
	proxy.Close()
	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })

	// The first wait after the interruption is only the offset, zero here, so
	// the dialer redials at once; the wait after that round is
	// link.reconnect_min again, not the interval of the failed rounds before the
	// link came up.
	dialer.waitDialCount(t, before+1)
	if d := nextBackoff(t, dialer, acceptorFP); d != time.Second {
		t.Fatalf("next dial after success = %v, want %v (backoff not reset)", d, time.Second)
	}
}

// TestSuccessResetsBackoffOutsideTheGracePeriod checks that establishing a link
// drops the waits reached before it, which the waits inside the grace period
// cannot show: fail two rounds first, link, then cut with a short grace and
// check the first wait after the grace period is link.reconnect_min again.
func TestSuccessResetsBackoffOutsideTheGracePeriod(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	acceptor := newDialHarness(t)
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))

	fp := acceptor.peers.Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "acceptor", unreachableAddr)
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	dialer.start()

	// Two failed rounds take the doubling sequence to 2s, so the record's
	// backoff step is past zero before the link comes up.
	for i, want := range []time.Duration{time.Second, 2 * time.Second} {
		st := dialer.waitState(t, fp, "backoff before the link", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
		})
		if d := st.NextDial.Sub(dialer.clock.Now()); d != want {
			t.Fatalf("wait %d before the link = %v, want %v", i+1, d, want)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(want)
		dialer.waitDialCount(t, before+1)
	}

	st := dialer.waitState(t, fp, "third backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	if d := st.NextDial.Sub(dialer.clock.Now()); d != 4*time.Second {
		t.Fatalf("third wait before the link = %v, want 4s", d)
	}
	dialer.peers.SetCandidates(fp, []string{proxy.Addr()}, "")
	dialer.clock.Advance(4 * time.Second)
	dialer.waitUp(t, fp)

	// A grace of 500ms lets the offset-only wait and one link.reconnect_min wait
	// pass inside it; the wait that starts after it must be link.reconnect_min,
	// not the 4s a sequence left at the second step would reach.
	dialer.settings.SetReconnectGrace(500 * time.Millisecond)
	proxy.Close()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 1 })

	// The offset-only wait is zero here; consume the wait inside the 500ms grace,
	// then the wait after it starts after the grace and must be link.reconnect_min.
	advanceBackoff(t, dialer, fp)
	if d := advanceBackoff(t, dialer, fp); d != time.Second {
		t.Fatalf("first wait after the grace = %v, want %v (backoff not reset on success)", d, time.Second)
	}
}

// establishThenCut links h to acceptor through a fresh proxy and closes the
// proxy, so every redial is refused; it returns the peer's fingerprint.
func establishThenCut(t *testing.T, h, acceptor *dialHarness) Fingerprint {
	t.Helper()
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))
	fp := acceptor.peers.Fingerprint()
	h.peers.Add(fp, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(h.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	h.start()
	h.waitUp(t, fp)
	proxy.Close()
	waitFor(t, func() bool { return h.downCount(fp) >= 1 })
	return fp
}

// nextBackoff waits for the next armed backoff and returns its wait.
func nextBackoff(t *testing.T, h *dialHarness, fp Fingerprint) time.Duration {
	t.Helper()
	st := h.waitState(t, fp, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(h.clock.Now())
	})
	return st.NextDial.Sub(h.clock.Now())
}

// advanceBackoff advances the clock to the next dial of the armed backoff, waits
// for the wait after that round to be armed, and returns the wait it passed.
func advanceBackoff(t *testing.T, h *dialHarness, fp Fingerprint) time.Duration {
	t.Helper()
	st := h.waitState(t, fp, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(h.clock.Now())
	})
	d := st.NextDial.Sub(h.clock.Now())
	h.clock.Advance(d)
	waitFor(t, func() bool {
		next := h.state(fp)
		return next.Phase == PhaseBackoff && next.NextDial.After(st.NextDial)
	})
	return d
}

// TestRedialFirstWaitIsOnlyAnOffset checks that after an established link ends,
// the first wait is only a random offset below half of link.reconnect_min.
func TestRedialFirstWaitIsOnlyAnOffset(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	fp := establishThenCut(t, dialer, acceptor)

	st := dialer.waitState(t, fp, "first backoff after the interruption", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	if d := st.NextDial.Sub(dialer.clock.Now()); d < 0 || d >= time.Second/2 {
		t.Fatalf("first wait after the interruption = %v, want less than %v", d, time.Second/2)
	}
}

// TestRedialWaitsReconnectMinWithinGrace checks that every wait after the first
// one, inside the default grace period, is link.reconnect_min plus an offset.
func TestRedialWaitsReconnectMinWithinGrace(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	fp := establishThenCut(t, dialer, acceptor)

	first := nextBackoff(t, dialer, fp)
	before := dialer.dialCount()
	dialer.clock.Advance(first)
	dialer.waitDialCount(t, before+1)

	for i := 0; i < 2; i++ {
		d := nextBackoff(t, dialer, fp)
		if d < time.Second || d >= 3*time.Second/2 {
			t.Fatalf("wait %d inside the grace period = %v, want within [1s, 1.5s)", i+1, d)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}
}

// TestRedialBackoffRestartsAfterGrace checks that once the default grace period
// has passed, the waits start at link.reconnect_min again and double up to
// link.reconnect_max.
func TestRedialBackoffRestartsAfterGrace(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	dialer.settings.SetReconnect(10*time.Second, 40*time.Second)
	fp := establishThenCut(t, dialer, acceptor)
	graceEnd := dialer.clock.Now().Add(2 * time.Minute)

	for dialer.clock.Now().Before(graceEnd) {
		d := nextBackoff(t, dialer, fp)
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}

	for i, interval := range []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second, 40 * time.Second} {
		d := nextBackoff(t, dialer, fp)
		if d < interval || d >= interval*3/2 {
			t.Fatalf("wait %d after the grace period = %v, want within [%v, %v)", i+1, d, interval, interval*3/2)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}
}

// TestRedialBackoffDoublesBeforeFirstLink checks that before the first link
// since Start the waits double from link.reconnect_min.
func TestRedialBackoffDoublesBeforeFirstLink(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	for i, interval := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second} {
		d := nextBackoff(t, dialer, fp)
		if d < interval || d >= interval*3/2 {
			t.Fatalf("wait %d before the first link = %v, want within [%v, %v)", i+1, d, interval, interval*3/2)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}
}

// halfOffset draws half of the bound the wait passes to the source.
func halfOffset(bound time.Duration) time.Duration { return bound / 2 }

// zeroOffset keeps the waits of a test deterministic.
func zeroOffset(time.Duration) time.Duration { return 0 }

// TestRedialOffsetsComeFromTheRandomSource checks that a wait is its interval
// plus the offset the replaceable random source returns.
func TestRedialOffsetsComeFromTheRandomSource(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	dialer.settings.SetReconnect(4*time.Second, 64*time.Second)
	fp := establishThenCut(t, dialer, acceptor)

	if d := nextBackoff(t, dialer, fp); d != time.Second {
		t.Fatalf("first wait = %v, want the offset %v only", d, time.Second)
	}
	before := dialer.dialCount()
	dialer.clock.Advance(time.Second)
	dialer.waitDialCount(t, before+1)

	if d := nextBackoff(t, dialer, fp); d != 5*time.Second {
		t.Fatalf("second wait = %v, want interval %v plus offset %v", d, 4*time.Second, time.Second)
	}
}

// TestReconnectGraceSetThroughFakeSettings checks that a short grace period set
// on the fake ends the link.reconnect_min waits and restarts the doubling.
func TestReconnectGraceSetThroughFakeSettings(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	dialer.settings.SetReconnectGrace(2 * time.Second)
	fp := establishThenCut(t, dialer, acceptor)

	want := []time.Duration{
		250 * time.Millisecond,  // the interrupted wait: half of link.reconnect_min/2
		1250 * time.Millisecond, // inside the grace: link.reconnect_min plus half its half
		1250 * time.Millisecond, // the last wait that starts inside the 2s grace
		1250 * time.Millisecond, // outside it, the doubling starts again at link.reconnect_min
		2500 * time.Millisecond, // the second step of the doubling: 2s plus half its half
	}
	for i, w := range want {
		d := nextBackoff(t, dialer, fp)
		if d != w {
			t.Fatalf("wait %d = %v, want %v", i+1, d, w)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
	}
}

// TestReconnectGraceChangeAppliesToTheNextInterruption checks that setting the
// grace period between two interruptions changes only the waits after the
// second one.
func TestReconnectGraceChangeAppliesToTheNextInterruption(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	// One acceptor listener serves both proxies: a listener opened after the
	// first proxy closes can take over the port it freed, and the dialer's last
	// connected address, still the first proxy's, would then reach the acceptor
	// directly instead of through the second proxy.
	target := serveAcceptor(t, acceptor)
	proxy := linktest.NewProxy(t, target)
	fp := acceptor.peers.Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	dialer.start()
	dialer.waitUp(t, fp)

	proxy.Close()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 1 })

	// The default grace of 2 minutes keeps three later waits at
	// link.reconnect_min.
	advance := func() time.Duration {
		d := nextBackoff(t, dialer, fp)
		before := dialer.dialCount()
		dialer.clock.Advance(d)
		dialer.waitDialCount(t, before+1)
		return d
	}
	advance()
	for i := 0; i < 3; i++ {
		if d := advance(); d != 1250*time.Millisecond {
			t.Fatalf("wait %d of the first interruption = %v, want %v", i+1, d, 1250*time.Millisecond)
		}
	}

	proxy2 := linktest.NewProxy(t, target)
	dialer.peers.SetCandidates(fp, []string{proxy2.Addr()}, "")
	advance()
	waitFor(t, func() bool { return dialer.upCount(fp) >= 2 })
	// The interruption below must be the one the test waits for: wait until
	// proxy2 carries the second link before closing it.
	proxy2.WaitAccepted(t, 1)

	dialer.settings.SetReconnectGrace(time.Second)
	proxy2.Close()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 2 })

	advance()
	var doubled bool
	for i := 0; i < 4; i++ {
		if d := advance(); d >= 2500*time.Millisecond {
			doubled = true
		}
	}
	if !doubled {
		t.Fatal("no wait doubled after the second interruption, want the 1s grace to apply")
	}
}

// TestReconnectGraceIsReadAtTheInterruption checks that the grace period is
// stamped when the link goes down: shortening it while it runs leaves the
// waits at link.reconnect_min until the original end.
func TestReconnectGraceIsReadAtTheInterruption(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	dialer.settings.SetReconnectGrace(10 * time.Second)
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))

	fp := acceptor.peers.Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	dialer.start()
	dialer.waitUp(t, fp)

	cutAt := dialer.clock.Now()
	proxy.Close()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 1 })

	// One wait inside the grace period is consumed before the grace is
	// shortened; the offset-only first wait is zero here.
	advanceBackoff(t, dialer, fp)

	dialer.settings.SetReconnectGrace(time.Second)

	// The original end is ten seconds after the interruption, so every wait
	// that starts before it stays link.reconnect_min.
	for dialer.clock.Now().Before(cutAt.Add(10 * time.Second)) {
		d := advanceBackoff(t, dialer, fp)
		if d != time.Second {
			t.Fatalf("wait %v after the interruption = %v, want %v", dialer.clock.Now().Sub(cutAt), d, time.Second)
		}
	}
	if d := nextBackoff(t, dialer, fp); d != time.Second {
		t.Fatalf("first wait after the original grace = %v, want %v", d, time.Second)
	}
}

// randomSourceBytes returns a randRead stand-in that hands out values in turn,
// so a test can predict every draw the production path makes.
func randomSourceBytes(values ...uint64) func([]byte) (int, error) {
	var mu sync.Mutex
	i := 0
	return func(b []byte) (int, error) {
		mu.Lock()
		v := values[i%len(values)]
		i++
		mu.Unlock()
		clear(b)
		binary.LittleEndian.PutUint64(b, v)
		return len(b), nil
	}
}

// TestRedialOffsetsComeFromTheRandomSourceThroughAWait checks that the waits the
// dialer arms draw their offsets from the random source over the whole range,
// through the code a wait runs rather than a test-only helper.
func TestRedialOffsetsComeFromTheRandomSourceThroughAWait(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	dialer.settings.SetReconnect(time.Second, 8*time.Second)
	const bound = time.Second / 2
	dialer.l.randRead = randomSourceBytes(0, uint64(bound)/4, uint64(bound)/2, 3*uint64(bound)/4)

	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))
	fp := acceptor.peers.Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	dialer.start()
	dialer.waitUp(t, fp)
	proxy.Close()
	waitFor(t, func() bool { return dialer.downCount(fp) >= 1 })

	// Consume the first wait after the interruption; the waits measured below
	// all start inside the grace period. Teardown publishes PhaseBackoff before
	// waitBackoff publishes the time it ends, so skip that transient.
	st := dialer.waitState(t, fp, "first backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && !st.NextDial.IsZero()
	})
	dialer.clock.Advance(st.NextDial.Sub(dialer.clock.Now()))
	waitFor(t, func() bool {
		next := dialer.state(fp)
		return next.Phase == PhaseBackoff && next.NextDial.After(st.NextDial)
	})

	// Every later wait inside the grace period is link.reconnect_min plus the
	// offset drawn above.
	var low, high bool
	for i := 0; i < 8; i++ {
		d := advanceBackoff(t, dialer, fp)
		offset := d - time.Second
		if offset < 0 || offset >= bound {
			t.Fatalf("wait %d = %v, want link.reconnect_min plus an offset in [0, %v)", i+1, d, bound)
		}
		if offset < bound/4 {
			low = true
		}
		if offset >= 3*bound/4 {
			high = true
		}
	}
	if !low || !high {
		t.Fatalf("offsets cover low=%v high=%v, want both over [0, %v)", low, high, bound)
	}
}

// TestRandomOffsetSpread checks that the replaceable source stays inside its
// bound and covers the range on both sides.
func TestRandomOffsetSpread(t *testing.T) {
	dialer := newDialHarness(t)
	const bound = 500 * time.Millisecond
	var low, high bool
	for i := 0; i < 1000; i++ {
		d := dialer.l.randomOffset(bound)
		if d < 0 || d >= bound {
			t.Fatalf("offset %v outside [0, %v)", d, bound)
		}
		if d < bound/4 {
			low = true
		}
		if d >= 3*bound/4 {
			high = true
		}
	}
	if !low || !high {
		t.Fatalf("offsets cover low=%v high=%v, want both", low, high)
	}
	if got := dialer.l.randomOffset(0); got != 0 {
		t.Fatalf("offset with zero bound = %v, want 0", got)
	}
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	if got := dialer.l.randomOffset(8 * time.Second); got != 4*time.Second {
		t.Fatalf("offset from the replaced source = %v, want 4s", got)
	}
}

// TestPairDialRunsConnAfterDrop checks that a connection PairDial installed
// still runs after Drop removes the record, so Drop's down notification
// completes.
func TestPairDialRunsConnAfterDrop(t *testing.T) {
	dialer, acceptor, addr := pairHarness(t)
	acceptorFP := acceptor.peers.Fingerprint()

	// Drop the peer once the dial loop starts: startDialLoop has already taken
	// the record, and the goroutine it launched has not run the connection yet.
	var dropOnce sync.Once
	SetTestKnobs(dialer.l, TestKnobs{BeforeDialLoop: func() {
		dropOnce.Do(func() { dialer.l.Drop(acceptorFP) })
	}})

	if err := dialer.l.PairDial(context.Background(), addr, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}

	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })

	dialed := make(chan error, 1)
	go func() {
		dialed <- dialer.l.PairDial(context.Background(), addr, nil, linktest.FakePairRun(dialer.peers, "acceptor"))
	}()
	select {
	case err := <-dialed:
		if err != nil {
			t.Fatalf("second PairDial: %v", err)
		}
	case <-time.After(eventTimeout):
		t.Fatalf("second PairDial did not return within %v", eventTimeout)
	}
	waitFor(t, func() bool { return dialer.upCount(acceptorFP) >= 2 })

	closed := make(chan struct{})
	go func() {
		dialer.l.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(eventTimeout):
		t.Fatalf("Close did not return within %v", eventTimeout)
	}
}

// TestClosedDialLoopClosesInitialConnection checks that startDialLoop closes an
// initial connection Close never collected before running it.
func TestClosedDialLoopClosesInitialConnection(t *testing.T) {
	h := newDialHarness(t)
	var (
		c       *conn
		handled atomic.Bool
	)
	h.l.HandleState(200, func(Fingerprint, Frame) {
		handled.Store(true)
		c.closeAsync(FailConnectionLost)
	})
	h.l.Close()

	fp := Fingerprint{0xC1}
	c = newConn(nil, nil, peerIdentity{fp: fp}, 8)
	c.in <- &linkpb.Frame{Kind: 200}
	delivered := make(chan struct{})
	close(delivered)
	h.l.startDialLoop(fp, c, delivered, false)

	if handled.Load() {
		t.Fatal("state handler ran after Close returned")
	}
}

// TestStartDialLoopRunsInitialAfterDrop checks that startDialLoop runs an
// initial connection whose record Drop removed before the call: Drop's state
// handler only finishes once the connection runs, so its down notification
// depends on it.
func TestStartDialLoopRunsInitialAfterDrop(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{0xD1}
	c := newRecordConn(t, peer, pairing.RoleDialer)
	delivered, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("salt"), h.l.dropGeneration(peer))
	if !ok {
		t.Fatal("install returned false")
	}

	h.l.Drop(peer)
	h.l.startDialLoop(peer, c, delivered, false)

	evs := h.waitCount(t, 2)
	if evs[1].up || evs[1].peer != peer {
		t.Fatalf("second event = %+v, want a down for the dropped peer", evs[1])
	}
}

// TestDropStopsDialLoop checks that Drop removes the record, stops the dial loop
// and cancels its timer.
func TestDropStopsDialLoop(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	dialer.start()

	dialer.waitState(t, fp, "backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})
	before := dialer.dialCount()

	dialer.l.Drop(fp)
	if st := dialer.state(fp); st.Phase != PhaseNone {
		t.Fatalf("phase after Drop = %v, want none", st.Phase)
	}
	dialer.waitWorkers(t)
	if n := dialer.clock.Pending(); n != 0 {
		t.Fatalf("%d fake timers pending after Drop, want none", n)
	}
	dialer.clock.Advance(time.Hour)
	if got := dialer.dialCount(); got != before {
		t.Fatalf("dialed %d more times after Drop, want none", got-before)
	}
}
