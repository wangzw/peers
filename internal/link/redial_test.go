package link

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

// TestRedialErrorsChangeNothing checks the error order and that no error
// changes the record.
func TestRedialErrorsChangeNothing(t *testing.T) {
	t.Run("no record", func(t *testing.T) {
		h := newDialHarness(t)
		h.start()
		fp := linktest.NewIdentity(t).Fingerprint
		err := h.l.Redial(fp)
		if !errors.Is(err, ErrNoRecord) || !errors.Is(err, ErrNotEstablished) {
			t.Fatalf("Redial(unknown) = %v, want ErrNoRecord wrapping ErrNotEstablished", err)
		}
		if st := h.state(fp); st.Phase != PhaseNone {
			t.Fatalf("state after Redial(unknown) = %+v, want none", st)
		}
	})

	t.Run("established", func(t *testing.T) {
		dialer := newDialHarness(t)
		acceptor := newDialHarness(t)
		addr := serveAcceptor(t, acceptor)
		dialerFP := dialer.peers.Fingerprint()
		acceptorFP := acceptor.peers.Fingerprint()
		dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
		acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
		dialer.start()
		dialer.waitUp(t, acceptorFP)
		acceptor.waitUp(t, dialerFP)
		before := dialer.state(acceptorFP)
		dials := dialer.dialCount()

		if err := dialer.l.Redial(acceptorFP); !errors.Is(err, ErrEstablished) {
			t.Fatalf("Redial(established) = %v, want ErrEstablished", err)
		}
		if after := dialer.state(acceptorFP); after != before {
			t.Fatalf("state after Redial(established) = %+v, want unchanged %+v", after, before)
		}
		if got := dialer.dialCount(); got != dials {
			t.Fatalf("dial attempts after Redial(established) = %d, want %d", got, dials)
		}
	})

	t.Run("no candidates", func(t *testing.T) {
		h := newDialHarness(t)
		h.start()
		fp := linktest.NewIdentity(t).Fingerprint
		h.peers.Add(fp, pairing.RoleAcceptor, "dialer")
		h.l.Track(fp)
		before := h.state(fp)
		if before.Phase != PhaseWaiting {
			t.Fatalf("state before Redial = %+v, want waiting", before)
		}

		if err := h.l.Redial(fp); !errors.Is(err, ErrNoCandidates) {
			t.Fatalf("Redial(no candidates) = %v, want ErrNoCandidates", err)
		}
		if after := h.state(fp); after != before {
			t.Fatalf("state after Redial(no candidates) = %+v, want unchanged %+v", after, before)
		}
		if got := h.dialCount(); got != 0 {
			t.Fatalf("dial attempts after Redial(no candidates) = %d, want 0", got)
		}
	})

	t.Run("no candidates dialer", func(t *testing.T) {
		h := newDialHarness(t)
		SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
		h.start()
		fp := linktest.NewIdentity(t).Fingerprint
		h.peers.Add(fp, pairing.RoleDialer, "peer")
		h.l.Track(fp)
		before := h.waitState(t, fp, "backoff with no candidates", func(st LinkState) bool {
			return st.Phase == PhaseBackoff
		})

		if err := h.l.Redial(fp); !errors.Is(err, ErrNoCandidates) {
			t.Fatalf("Redial(dialer no candidates) = %v, want ErrNoCandidates", err)
		}
		if after := h.state(fp); after != before {
			t.Fatalf("state after Redial(dialer no candidates) = %+v, want unchanged %+v", after, before)
		}
		if got := h.dialCount(); got != 0 {
			t.Fatalf("dial attempts after Redial(dialer no candidates) = %d, want 0", got)
		}
	})
}

// TestRedialStoppedDialerStartsNewWindow checks that Redial on a stopped dialer
// leaves stopped at once, dials immediately, and gives it a fresh window with
// waits doubling from link.reconnect_min.
func TestRedialStoppedDialerStartsNewWindow(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.settings.SetReconnect(time.Second, 4*time.Second)
	h.settings.SetRedialFor(3 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	start := h.clock.Now()
	h.start()
	h.waitDialCount(t, 1)
	h.waitState(t, fp, "backoff after round 1", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(time.Second))
	})
	h.clock.Advance(time.Second)
	h.waitDialCount(t, 2)
	h.waitState(t, fp, "backoff after round 2", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(3*time.Second))
	})
	h.clock.Advance(2 * time.Second)
	st := h.waitState(t, fp, "stopped after the window", func(st LinkState) bool {
		return st.Phase == PhaseStopped
	})
	if !st.StoppedSince.Equal(start.Add(3 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want %v", st.StoppedSince, start.Add(3*time.Second))
	}
	before := h.dialCount()

	now := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(stopped) = %v, want nil", err)
	}
	st = h.state(fp)
	if st.Phase != PhaseDialing && st.Phase != PhaseHandshaking && st.Phase != PhaseBackoff {
		t.Fatalf("phase before Redial returned = %v, want dialing, handshaking or backoff", st.Phase)
	}
	if !st.RedialUntil.Equal(now.Add(3 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, now.Add(3*time.Second))
	}
	h.waitDialCount(t, before+1)
	h.waitState(t, fp, "backoff after the redialled round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(now.Add(time.Second))
	})
	h.clock.Advance(time.Second)
	h.waitDialCount(t, before+2)
	h.waitState(t, fp, "backoff after the second round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(now.Add(3*time.Second))
	})
	h.clock.Advance(2 * time.Second)
	st = h.waitState(t, fp, "stopped after the new window", func(st LinkState) bool {
		return st.Phase == PhaseStopped
	})
	if !st.StoppedSince.Equal(now.Add(3 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want %v", st.StoppedSince, now.Add(3*time.Second))
	}
	h.clock.Advance(10 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := h.dialCount(); got != before+2 {
		t.Fatalf("dial attempts after the new window = %d, want %d", got, before+2)
	}
}

// TestRedialRejectedDialerDialsAtOnce checks that Redial on a rejected dialer
// leaves the rejected state before returning and dials at once.
func TestRedialRejectedDialerDialsAtOnce(t *testing.T) {
	server := newDialHarness(t)
	var conns atomic.Int32
	release := make(chan struct{})
	addr := serveAcceptorWith(t, server, func(c *conn, _ *trackedConn) {
		if conns.Add(1) == 1 {
			if _, err := c.recv(context.Background()); err != nil {
				return
			}
			_ = c.sendDirect(context.Background(), encodeReject(linkpb.RejectReason_REJECT_REASON_NOT_A_PEER))
			<-c.done()
			return
		}
		select {
		case <-release:
		case <-c.done():
		}
		c.closeAsync(FailConnectionLost)
		<-c.done()
	})
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.settings.SetRedialFor(30 * time.Second)
	server.peers.Add(h.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	fp := server.peers.Fingerprint()
	h.peers.Add(fp, pairing.RoleDialer, "peer", addr)
	h.start()
	h.waitState(t, fp, "rejected after Start", func(st LinkState) bool {
		return st.Phase == PhaseRejected && st.LastFailure == FailNotAPeer
	})
	h.waitWorkers(t)
	before := h.dialCount()

	now := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(rejected) = %v, want nil", err)
	}
	st := h.state(fp)
	if st.Phase != PhaseDialing && st.Phase != PhaseHandshaking && st.Phase != PhaseBackoff {
		t.Fatalf("phase before Redial returned = %v, want dialing, handshaking or backoff", st.Phase)
	}
	if !st.RedialUntil.Equal(now.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, now.Add(30*time.Second))
	}
	h.waitDialCount(t, before+1)
	close(release)
	h.waitState(t, fp, "backoff after the released round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(now.Add(time.Second))
	})
	h.clock.Advance(time.Second)
	h.waitDialCount(t, before+2)
	h.waitState(t, fp, "backoff after the second redialled round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(now.Add(3*time.Second))
	})
}

// TestRedialAcceptorRunsThreeRoundsOverEveryCandidate checks that Redial on a
// waiting acceptor leaves waiting before returning, runs 3 rounds with no
// startup test, and waits after the third.
func TestRedialAcceptorRunsThreeRoundsOverEveryCandidate(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.start()
	fp := linktest.NewIdentity(t).Fingerprint
	const privateAddr = "10.0.0.5:17443"
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", privateAddr)
	h.l.Track(fp)
	st := h.state(fp)
	if st.Phase != PhaseWaiting {
		t.Fatalf("state before Redial = %+v, want waiting", st)
	}

	callTime := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(waiting acceptor) = %v, want nil", err)
	}
	st = h.state(fp)
	if st.Phase != PhaseDialing && st.Phase != PhaseHandshaking && st.Phase != PhaseBackoff {
		t.Fatalf("phase before Redial returned = %v, want dialing, handshaking or backoff", st.Phase)
	}
	h.waitDialCount(t, 1)
	acceptorBackoffAt(t, h, fp, callTime.Add(30*time.Second))

	h.clock.Advance(30 * time.Second)
	h.waitDialCount(t, 2)
	acceptorBackoffAt(t, h, fp, callTime.Add(2*time.Minute))

	h.clock.Advance(90 * time.Second)
	h.waitDialCount(t, 3)
	h.waitState(t, fp, "waiting after redial rounds", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
	for _, addr := range h.dialedAddrs() {
		if addr != privateAddr {
			t.Fatalf("Redial dialed %q, want every candidate %q", addr, privateAddr)
		}
	}
	h.clock.Advance(10 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := h.dialCount(); got != 3 {
		t.Fatalf("dial attempts after redial rounds = %d, want 3", got)
	}
}

// TestRedialAcceptorRestartsRoundsAtSecondCall checks that a second Redial
// during an acceptor's rounds restarts the due times from the second call.
func TestRedialAcceptorRestartsRoundsAtSecondCall(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.start()
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", unreachableAddr)
	h.l.Track(fp)

	first := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("first Redial = %v", err)
	}
	h.waitDialCount(t, 1)
	acceptorBackoffAt(t, h, fp, first.Add(30*time.Second))

	h.clock.Advance(10 * time.Second)
	second := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("second Redial = %v", err)
	}
	st := h.state(fp)
	if st.Phase != PhaseDialing && st.Phase != PhaseHandshaking && st.Phase != PhaseBackoff {
		t.Fatalf("phase before the second Redial returned = %v, want dialing, handshaking or backoff", st.Phase)
	}
	h.waitDialCount(t, 2)
	acceptorBackoffAt(t, h, fp, second.Add(30*time.Second))

	// The first schedule's second round would have been due 20 seconds after
	// the second call; it must not run.
	h.clock.Advance(20 * time.Second)
	time.Sleep(20 * time.Millisecond)
	if got := h.dialCount(); got != 2 {
		t.Fatalf("dial attempts at the old due time = %d, want 2", got)
	}
	h.clock.Advance(10 * time.Second)
	h.waitDialCount(t, 3)
	acceptorBackoffAt(t, h, fp, second.Add(2*time.Minute))
	h.clock.Advance(90 * time.Second)
	h.waitDialCount(t, 4)
	h.waitState(t, fp, "waiting after restarted rounds", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
}

// TestRedialWhileDialerRoundInFlightDoesNotDouble checks that Redial during a
// dialer round in flight starts no second attempt and the window counts from
// the call.
func TestRedialWhileDialerRoundInFlightDoesNotDouble(t *testing.T) {
	responder := newDialHarness(t)
	responderAddr := serveAcceptor(t, responder)
	proxy := linktest.NewProxy(t, responderAddr)
	proxy.Pause()

	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.settings.SetReconnect(time.Second, 4*time.Second)
	h.settings.SetRedialFor(30 * time.Second)
	h.settings.SetDialTimeout(30 * time.Second)
	respFP := responder.peers.Fingerprint()
	responder.peers.Add(h.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	h.peers.Add(respFP, pairing.RoleDialer, "responder", proxy.Addr())
	h.start()
	proxy.WaitAccepted(t, 1)
	h.waitDialCount(t, 1)

	h.clock.Advance(5 * time.Second)
	callTime := h.clock.Now()
	if err := h.l.Redial(respFP); err != nil {
		t.Fatalf("Redial(in flight) = %v, want nil", err)
	}
	st := h.state(respFP)
	if !st.RedialUntil.Equal(callTime.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, callTime.Add(30*time.Second))
	}
	time.Sleep(30 * time.Millisecond)
	if got := proxy.Accepted(); got != 1 || h.dialCount() != 1 {
		t.Fatalf("after Redial in flight: accepted %d, dials %d; want one attempt", got, h.dialCount())
	}

	proxy.Refuse()
	h.waitState(t, respFP, "backoff after the released attempt", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(callTime.Add(time.Second))
	})
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts after the released attempt = %d, want 1", got)
	}
}

// TestRedialWhileAcceptorRoundInFlightDoesNotDouble checks that Redial during
// an acceptor's second round in flight starts no second attempt, and that the
// two rounds after the call are due 30 seconds and 2 minutes later.
func TestRedialWhileAcceptorRoundInFlightDoesNotDouble(t *testing.T) {
	target, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		close(done)
		_ = target.Close()
	})
	var accepted atomic.Int32
	go func() {
		for {
			c, err := target.Accept()
			if err != nil {
				return
			}
			if accepted.Add(1) == 1 {
				_, _ = c.Write([]byte("not a TLS server"))
				_ = c.Close()
				continue
			}
			go func(c net.Conn) {
				<-done
				_ = c.Close()
			}(c)
		}
	}()
	proxy := linktest.NewProxy(t, target.Addr().String())

	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.start()
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", proxy.Addr())
	h.l.Track(fp)
	first := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial = %v", err)
	}
	acceptorBackoffAt(t, h, fp, first.Add(30*time.Second))
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts after round 1 = %d, want 1", got)
	}

	h.clock.Advance(30 * time.Second)
	h.waitDialCount(t, 2)
	proxy.WaitAccepted(t, 2)
	h.clock.Advance(2 * time.Second)
	callTime := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(in flight) = %v, want nil", err)
	}
	st := h.state(fp)
	if st.Phase == PhaseWaiting || st.Phase == PhaseEstablished || st.Phase == PhaseStopped || st.Phase == PhaseRejected {
		t.Fatalf("phase before Redial returned = %v, want an active phase", st.Phase)
	}
	time.Sleep(30 * time.Millisecond)
	if got := proxy.Accepted(); got != 2 || h.dialCount() != 2 {
		t.Fatalf("after Redial in flight: accepted %d, dials %d; want two attempts", got, h.dialCount())
	}

	proxy.Refuse()
	acceptorBackoffAt(t, h, fp, callTime.Add(30*time.Second))
	if got := h.dialCount(); got != 2 {
		t.Fatalf("dial attempts after the released attempt = %d, want 2", got)
	}
	h.clock.Advance(30 * time.Second)
	h.waitDialCount(t, 3)
	acceptorBackoffAt(t, h, fp, callTime.Add(2*time.Minute))
	h.clock.Advance(90 * time.Second)
	h.waitDialCount(t, 4)
	h.waitState(t, fp, "waiting after the redialled rounds", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
}

// TestRedialDialerInBackoffEntersDialingWithStaleFailure checks that Redial on
// a dialer in backoff with a failure recorded before the call leaves backoff
// for dialing before it returns, so the stale failure is not read with backoff
// as the outcome of the new round.
func TestRedialDialerInBackoffEntersDialingWithStaleFailure(t *testing.T) {
	h := refusingHarness(t)
	var block atomic.Bool
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseLoop := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseLoop)
	SetTestKnobs(h.l, TestKnobs{
		Offset:    zeroOffset,
		LocalNets: emptyLocalNets,
		BeforeDialLoop: func() {
			if block.Load() {
				<-release
			}
		},
	})
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(30 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.start()
	h.waitDialCount(t, 1)
	h.waitState(t, fp, "backoff after the startup round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.LastFailure == FailUnreachable
	})

	h.l.mu.Lock()
	rec := h.l.records[fp]
	rec.lastFailure = FailVersionIncompatible
	h.l.mu.Unlock()
	block.Store(true)

	now := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(backoff) = %v, want nil", err)
	}
	st := h.state(fp)
	if st.Phase != PhaseDialing {
		t.Fatalf("phase before Redial returned = %v, want dialing", st.Phase)
	}
	if !st.NextDial.IsZero() {
		t.Fatalf("NextDial before Redial returned = %v, want zero", st.NextDial)
	}
	if st.LastFailure != FailVersionIncompatible {
		t.Fatalf("LastFailure = %v, want the stale version failure", st.LastFailure)
	}
	if !st.RedialUntil.Equal(now.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, now.Add(30*time.Second))
	}
	releaseLoop()
}

// TestRedialDialerInStartupBackoffDialsAllCandidatesAtOnce checks that Redial
// while a dialer's startup window is in backoff cancels the wait, dials every
// candidate without the startup test at once, and ends its window redial_for
// after the call.
func TestRedialDialerInStartupBackoffDialsAllCandidatesAtOnce(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(30 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	const privateAddr = "10.0.0.5:17443"
	h.peers.Add(fp, pairing.RoleDialer, "peer", privateAddr, unreachableAddr)

	start := h.clock.Now()
	h.start()
	h.waitDialCount(t, 1)
	if got := h.dialedAddrs(); len(got) != 1 || got[0] != unreachableAddr {
		t.Fatalf("startup round dialed %v, want only %s", got, unreachableAddr)
	}
	h.waitState(t, fp, "backoff after the startup round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(time.Second))
	})

	h.clock.Advance(500 * time.Millisecond)
	callTime := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(startup backoff) = %v, want nil", err)
	}
	st := h.state(fp)
	if st.Phase != PhaseDialing && st.Phase != PhaseHandshaking && st.Phase != PhaseBackoff {
		t.Fatalf("phase before Redial returned = %v, want dialing, handshaking or backoff", st.Phase)
	}
	if !st.RedialUntil.Equal(callTime.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, callTime.Add(30*time.Second))
	}
	h.waitDialCount(t, 3)
	addrs := h.dialedAddrs()
	if len(addrs) != 3 || addrs[0] != unreachableAddr || addrs[1] != privateAddr || addrs[2] != unreachableAddr {
		t.Fatalf("dialed %v, want the redial round to try %s and %s", addrs, privateAddr, unreachableAddr)
	}
	st = h.waitState(t, fp, "backoff after the redial round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(callTime.Add(time.Second))
	})
	if !st.RedialUntil.Equal(callTime.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil after the round = %v, want %v", st.RedialUntil, callTime.Add(30*time.Second))
	}
}

// TestRedialDuringStartupTestedRoundTriesSkippedCandidates checks that a
// startup-tested round in progress at Redial remains the first round, is not
// doubled, and after its remaining candidates tries those the test skipped.
func TestRedialDuringStartupTestedRoundTriesSkippedCandidates(t *testing.T) {
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(30 * time.Second)
	entered := make(chan string, 4)
	release := make(chan struct{})
	h.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		select {
		case entered <- address:
		default:
		}
		if address == unreachableAddr {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}
	const privateAddr = "10.0.0.5:17443"
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", privateAddr, unreachableAddr)
	h.start()
	select {
	case address := <-entered:
		if address != unreachableAddr {
			t.Fatalf("first attempt dialed %q, want %q", address, unreachableAddr)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the startup round did not start its attempt")
	}
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts before Redial = %d, want 1; the startup test let %s through", got, privateAddr)
	}

	h.clock.Advance(500 * time.Millisecond)
	callTime := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(in flight) = %v, want nil", err)
	}
	if got := h.dialCount(); got != 1 {
		t.Fatalf("Redial started a second attempt while the round was in flight: %d attempts", got)
	}
	close(release)
	h.waitDialCount(t, 2)
	addrs := h.dialedAddrs()
	if len(addrs) != 2 || addrs[0] != unreachableAddr || addrs[1] != privateAddr {
		t.Fatalf("attempts after Redial = %v, want %s then the skipped %s", addrs, unreachableAddr, privateAddr)
	}
	st := h.waitState(t, fp, "backoff after the expanded round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(callTime.Add(time.Second))
	})
	if !st.RedialUntil.Equal(callTime.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, callTime.Add(30*time.Second))
	}
}

// TestRedialDuringAcceptorStartupTestedRoundTriesSkippedCandidates checks that
// an acceptor's startup-tested round in progress at Redial remains the first
// round, is not doubled, tries the candidates the test skipped before it ends,
// and that the later rounds do not apply the startup test.
func TestRedialDuringAcceptorStartupTestedRoundTriesSkippedCandidates(t *testing.T) {
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	entered := make(chan string, 8)
	release := make(chan struct{})
	h.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		select {
		case entered <- address:
		default:
		}
		if address == unreachableAddr {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}
	const privateAddr = "10.0.0.5:17443"
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", privateAddr, unreachableAddr)
	h.start()
	select {
	case address := <-entered:
		if address != unreachableAddr {
			t.Fatalf("first attempt dialed %q, want %q", address, unreachableAddr)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor startup round did not start its attempt")
	}
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts before Redial = %d, want 1; the startup test let %s through", got, privateAddr)
	}

	h.clock.Advance(500 * time.Millisecond)
	callTime := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(in flight) = %v, want nil", err)
	}
	if got := h.dialCount(); got != 1 {
		t.Fatalf("Redial started a second attempt while the acceptor round was in flight: %d attempts", got)
	}
	close(release)
	h.waitDialCount(t, 2)
	addrs := h.dialedAddrs()
	if len(addrs) != 2 || addrs[0] != unreachableAddr || addrs[1] != privateAddr {
		t.Fatalf("attempts after Redial = %v, want %s then the skipped %s", addrs, unreachableAddr, privateAddr)
	}
	acceptorBackoffAt(t, h, fp, callTime.Add(30*time.Second))

	h.clock.Advance(30 * time.Second)
	h.waitDialCount(t, 4)
	addrs = h.dialedAddrs()
	if addrs[2] != privateAddr || addrs[3] != unreachableAddr {
		t.Fatalf("round after Redial dialed %v, want %s and %s without the startup test", addrs[2:], privateAddr, unreachableAddr)
	}
	acceptorBackoffAt(t, h, fp, callTime.Add(2*time.Minute))
}

// TestRedialRetriesWhenRecordIsReplaced checks that a record replaced while
// Redial reads the candidates is re-evaluated instead of reported as missing.
func TestRedialRetriesWhenRecordIsReplaced(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.start()
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.l.Track(fp)
	h.waitState(t, fp, "backoff before replacement", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})

	wrapper := &redialReplacingPeers{FakePeers: h.peers}
	wrapper.onCandidates = func() {
		h.peers.Add(fp, pairing.RoleAcceptor, "peer")
		h.l.Track(fp)
	}
	h.l.peers = wrapper
	if err := h.l.Redial(fp); !errors.Is(err, ErrNoCandidates) {
		t.Fatalf("Redial with replaced record = %v, want ErrNoCandidates of the new record", err)
	}
	st := h.state(fp)
	if st.Phase != PhaseWaiting || st.Role != pairing.RoleAcceptor {
		t.Fatalf("state after Redial with replaced record = %+v, want waiting acceptor", st)
	}
}

type redialReplacingPeers struct {
	*linktest.FakePeers
	onCandidates func()
}

func (p *redialReplacingPeers) Candidates(fp pairing.Fingerprint) ([]string, []string, string) {
	addresses, relationship, last := p.FakePeers.Candidates(fp)
	if p.onCandidates != nil {
		onCandidates := p.onCandidates
		p.onCandidates = nil
		onCandidates()
	}
	return addresses, relationship, last
}

// TestRedialDoesNotCountAFailedRoundAsInFlight checks that recording a round's
// failure clears its in-progress mark in the same critical section, so Redial
// starts a new round at once instead of treating the failed round as in flight.
func TestRedialDoesNotCountAFailedRoundAsInFlight(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.settings.SetRedialFor(30 * time.Second)
	h.start()
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.l.mu.Lock()
	rec := h.l.ensureRecord(fp, pairing.RoleDialer, PhaseDialing)
	rec.roundSeq = 1
	rec.roundInProgress = true
	rec.cancelLoop = func() {}
	h.l.roundFailureLocked(context.Background(), rec, 1, FailUnreachable, 0, nil)
	if rec.roundInProgress {
		h.l.mu.Unlock()
		t.Fatal("roundFailureLocked left the failed round in progress")
	}
	h.l.mu.Unlock()

	callTime := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial after a failed round = %v, want nil", err)
	}
	h.waitDialCount(t, 1)
	st := h.waitState(t, fp, "backoff after the redialled round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(callTime.Add(time.Second))
	})
	if !st.RedialUntil.Equal(callTime.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, callTime.Add(30*time.Second))
	}
}

// TestRedialWhileDialerRoundInFlightIgnoresPhaseBackoff checks that an inbound
// answer restoring a record's phase to backoff while its dialer round is still
// in progress does not make Redial start a second attempt to the peer.
func TestRedialWhileDialerRoundInFlightIgnoresPhaseBackoff(t *testing.T) {
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.settings.SetReconnect(time.Second, 4*time.Second)
	h.settings.SetRedialFor(30 * time.Second)
	h.settings.SetDialTimeout(30 * time.Second)
	entered := make(chan string, 4)
	release := make(chan struct{})
	h.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		select {
		case entered <- address:
		default:
		}
		if address == unreachableAddr {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.start()
	select {
	case address := <-entered:
		if address != unreachableAddr {
			t.Fatalf("first attempt dialed %q, want %q", address, unreachableAddr)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the dialer startup round did not start its attempt")
	}
	restorePhaseBackoffDuringRound(t, h.l, fp)

	h.clock.Advance(500 * time.Millisecond)
	callTime := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(in flight) = %v, want nil", err)
	}
	select {
	case address := <-entered:
		t.Fatalf("Redial started a second attempt to %q while the round was in flight", address)
	case <-time.After(100 * time.Millisecond):
	}
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts after Redial = %d, want 1", got)
	}
	close(release)
	st := h.waitState(t, fp, "backoff after the released attempt", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(callTime.Add(time.Second))
	})
	if !st.RedialUntil.Equal(callTime.Add(30 * time.Second)) {
		t.Fatalf("RedialUntil = %v, want %v", st.RedialUntil, callTime.Add(30*time.Second))
	}
}

// TestRedialWhileAcceptorRoundInFlightIgnoresPhaseBackoff checks that an
// inbound answer restoring a record's phase to backoff while its acceptor round
// is still in progress does not make Redial start a second attempt to the peer.
func TestRedialWhileAcceptorRoundInFlightIgnoresPhaseBackoff(t *testing.T) {
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	h.settings.SetDialTimeout(30 * time.Second)
	entered := make(chan string, 4)
	release := make(chan struct{})
	h.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		select {
		case entered <- address:
		default:
		}
		if address == unreachableAddr {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", unreachableAddr)
	h.start()
	select {
	case address := <-entered:
		if address != unreachableAddr {
			t.Fatalf("first attempt dialed %q, want %q", address, unreachableAddr)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor startup round did not start its attempt")
	}
	restorePhaseBackoffDuringRound(t, h.l, fp)

	h.clock.Advance(500 * time.Millisecond)
	callTime := h.clock.Now()
	if err := h.l.Redial(fp); err != nil {
		t.Fatalf("Redial(in flight) = %v, want nil", err)
	}
	select {
	case address := <-entered:
		t.Fatalf("Redial started a second attempt to %q while the acceptor round was in flight", address)
	case <-time.After(100 * time.Millisecond):
	}
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts after Redial = %d, want 1", got)
	}
	close(release)
	acceptorBackoffAt(t, h, fp, callTime.Add(30*time.Second))
}

// TestRestoreInboundHandshakeDuringRoundKeepsDialingFromPreCallPhase checks
// that an inbound restore during a round keeps dialing when the phase
// remembered before the call was stopped, rejected or waiting.
func TestRestoreInboundHandshakeDuringRoundKeepsDialingFromPreCallPhase(t *testing.T) {
	cases := []struct {
		name string
		prev Phase
	}{
		{"stopped", PhaseStopped},
		{"rejected", PhaseRejected},
		{"waiting", PhaseWaiting},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newDialHarness(t)
			SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
			h.settings.SetDialTimeout(30 * time.Second)
			entered := make(chan string, 4)
			release := make(chan struct{})
			h.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				select {
				case entered <- address:
				default:
				}
				if address == unreachableAddr {
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
				return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
			}
			fp := linktest.NewIdentity(t).Fingerprint
			h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
			h.start()
			select {
			case address := <-entered:
				if address != unreachableAddr {
					t.Fatalf("first attempt dialed %q, want %q", address, unreachableAddr)
				}
			case <-time.After(eventTimeout):
				t.Fatal("the startup round did not start its attempt")
			}
			restoreInboundPhaseDuringRound(t, h.l, fp, tc.prev)
			close(release)
			h.waitState(t, fp, "backoff after the released attempt", func(st LinkState) bool {
				return st.Phase == PhaseBackoff
			})
		})
	}
}

// restorePhaseBackoffDuringRound drives the inbound answer mark and restore on
// rec while its dial round is in flight, as when the mark remembered backoff
// and the restore runs during the round's handshaking phase. A round in
// progress keeps dialing, never backoff, after the restore.
func restorePhaseBackoffDuringRound(t *testing.T, l *Link, fp Fingerprint) {
	t.Helper()
	restoreInboundPhaseDuringRound(t, l, fp, PhaseBackoff)
}

// restoreInboundPhaseDuringRound marks rec in handshaking with prev remembered
// as the pre-call phase while its dial round is in flight, restores the mark,
// and asserts the record is still dialing in its round.
func restoreInboundPhaseDuringRound(t *testing.T, l *Link, fp Fingerprint, prev Phase) {
	t.Helper()
	l.mu.Lock()
	rec := l.records[fp]
	if rec == nil || !rec.roundInProgress {
		l.mu.Unlock()
		t.Fatalf("record for %s is not in a round: %+v", fp, rec)
	}
	rec.phase = prev
	l.mu.Unlock()
	duplicate, mark := l.checkInboundOneLink(fp, false)
	if duplicate || !mark.set {
		t.Fatalf("checkInboundOneLink = duplicate %v, mark set %v; want false, true", duplicate, mark.set)
	}
	if mark.prev != prev {
		t.Fatalf("mark remembered phase %v, want %v", mark.prev, prev)
	}
	l.restoreInboundHandshake(fp, mark)
	l.mu.Lock()
	phase, inProgress := rec.phase, rec.roundInProgress
	l.mu.Unlock()
	if phase != PhaseDialing || !inProgress {
		t.Fatalf("after inbound restore from %v = phase %v, roundInProgress %v; want dialing, true", prev, phase, inProgress)
	}
}

type usableHookRelays struct {
	*relaylinktest.FakeRelays
	usable func(string) bool
}

func (r *usableHookRelays) Usable(relay string) bool {
	return r.usable(relay)
}

// TestRedialDuringStartupTestedRoundRechecksRelayUsableAfterSlotWait checks
// that the skipped-candidate pass of a startup-tested round takes a slot when
// its relay is usable, and asks Usable again after the wait: a relay disabled
// while the round waits for the slot is not dialed.
func TestRedialDuringStartupTestedRoundRechecksRelayUsableAfterSlotWait(t *testing.T) {
	fake := relaylinktest.NewFakeRelays()
	var calls atomic.Int32
	var relayUsable atomic.Bool
	relayUsable.Store(true)
	relays := &usableHookRelays{
		FakeRelays: fake,
		usable: func(string) bool {
			switch calls.Add(1) {
			case 1:
				return false // the startup test skips the relay
			case 2:
				return true // the skipped pass takes a slot
			default:
				return relayUsable.Load()
			}
		},
	}
	dialer := newAcceptTestLink(t, "a", relays)
	dialer.settings.SetReconnect(time.Second, time.Second)
	dialer.settings.SetRedialFor(10 * time.Second)
	SetTestKnobs(dialer.Link, TestKnobs{Offset: zeroOffset})

	holderFP := linktest.NewFakePeers(t).Fingerprint()
	dialer.mu.Lock()
	holder := dialer.ensureRecord(holderFP, pairing.RoleAcceptor, PhaseWaiting)
	dialer.mu.Unlock()
	held := holdRoundSlots(t, dialer.Link, holder, roundSlotLimit)
	t.Cleanup(func() { releaseSlotReleases(held) })

	localEntered := make(chan struct{})
	localRelease := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	releaseLocal := func() { releaseOnce.Do(func() { close(localRelease) }) }
	t.Cleanup(releaseLocal)
	SetTestKnobs(dialer.Link, TestKnobs{
		LocalNets: func() ([]*net.IPNet, error) {
			enteredOnce.Do(func() { close(localEntered) })
			<-localRelease
			return nil, nil
		},
	})
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	select {
	case <-localEntered:
	case <-time.After(eventTimeout):
		t.Fatal("the startup round did not reach the startup test")
	}
	if err := dialer.Redial(fp); err != nil {
		t.Fatalf("Redial(in flight) = %v, want nil", err)
	}
	releaseLocal()
	waitFor(t, func() bool {
		_, waiters := slotCounts(dialer.Link)
		return waiters == 1
	})
	relayUsable.Store(false)
	held[0]()
	waitFor(t, func() bool { return dialer.State(fp).Phase == PhaseBackoff })
	if got := fake.DialCount(roundRelayOne); got != 0 {
		t.Fatalf("relay disabled during the slot wait was dialed %d times, want 0", got)
	}
}
