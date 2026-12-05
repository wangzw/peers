package link

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
)

const kickRedialTimeout = 10 * time.Second

// holdFirstDial replaces l's dialer with one that blocks the first attempt until
// release is called, then runs after. It reports when that attempt started.
func holdFirstDial(l *Link, after func(context.Context, string, string) (net.Conn, error)) (<-chan struct{}, func()) {
	held := make(chan struct{})
	release := make(chan struct{})
	var once atomic.Bool
	l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if once.CompareAndSwap(false, true) {
			close(held)
			<-release
		}
		return after(ctx, network, address)
	}
	return held, func() { close(release) }
}

func dialRefused(context.Context, string, string) (net.Conn, error) {
	return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
}

// waitDialWithoutAdvancing waits for h to dial want times while the fake clock
// stays still, and fails with reason when the next round does not start.
func waitDialWithoutAdvancing(t *testing.T, h *dialHarness, want int, reason string) {
	t.Helper()
	now := h.clock.Now()
	deadline := time.Now().Add(kickRedialTimeout)
	for h.dialCount() < want {
		if !h.clock.Now().Equal(now) {
			t.Fatalf("the clock advanced from %v to %v before the next round dialed", now, h.clock.Now())
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s (dialed %d times, want %d, with the clock still at %v)", reason, h.dialCount(), want, now)
		}
		time.Sleep(time.Millisecond)
	}
	if !h.clock.Now().Equal(now) {
		t.Fatalf("the next round dialed only after the clock advanced from %v to %v", now, h.clock.Now())
	}
}

// waitHeldDial waits for the first dial of a held round and checks that the
// record reports the round in progress.
func waitHeldDial(t *testing.T, h *dialHarness, held <-chan struct{}, fp Fingerprint) {
	t.Helper()
	select {
	case <-held:
	case <-time.After(eventTimeout):
		t.Fatal("the first dial did not start")
	}
	if st := h.state(fp); st.Phase != PhaseDialing {
		t.Fatalf("phase of the held round = %v, want dialing", st.Phase)
	}
}

// TestKickDuringDialingEndsTheWaitAfterTheRound checks that a Kick that arrives
// while a dial round holds the record in PhaseDialing is kept for the wait after
// that round, so the next round starts without the clock advancing.
func TestKickDuringDialingEndsTheWaitAfterTheRound(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	held, release := holdFirstDial(dialer.l, dialRefused)
	dialer.start()

	waitHeldDial(t, dialer, held, fp)
	dialer.l.Kick(fp)
	release()

	waitDialWithoutAdvancing(t, dialer, 2,
		"a Kick during the round did not start the next round at once; the wait after the round ignored it")
}

// TestPairDialHelloFailureThenKickEndsTheWaitAfterTheRound checks that a Kick
// right after PairDial's Hello exchange fails, as Broker.Connect sends it, starts
// the first redial without the clock advancing.
func TestPairDialHelloFailureThenKickEndsTheWaitAfterTheRound(t *testing.T) {
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	dialer := newDialHarness(t)
	// A protocol version the acceptor does not speak fails the Hello exchange and
	// leaves a dial loop that backs off.
	dialer.l.protocolVersion = linkpb.ProtocolVersion + 1
	acceptorFP := acceptor.peers.Fingerprint()
	// The acceptor must know the dialer, or it rejects with not-a-peer and PairDial
	// starts no dial loop.
	acceptor.peers.Add(dialer.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	SetTestKnobs(dialer.l, TestKnobs{OnDial: dialer.recordDial})
	// The pairing records the acceptor without an address; keep the address for
	// the redial inside run, before PairDial returns.
	run := func(pc pairing.PairConn) error {
		if err := linktest.FakePairRun(dialer.peers, "acceptor")(pc); err != nil {
			return err
		}
		dialer.peers.SetCandidates(pc.PeerFingerprint(), []string{addr}, "")
		return nil
	}

	if err := dialer.l.PairDial(context.Background(), addr, nil, run); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	before := dialer.dialCount()
	dialer.l.Kick(acceptorFP)

	waitDialWithoutAdvancing(t, dialer, before+1,
		"a Kick right after the pairing's Hello failed did not start the next round at once")
}

// TestKickDuringEstablishedRoundLeavesTheTeardownWaitUnchanged checks that a
// Kick that arrives while a round is in progress is discarded when that round
// establishes the link, so the wait after a later teardown is the one the same
// scenario gives with no Kick.
func TestKickDuringEstablishedRoundLeavesTheTeardownWaitUnchanged(t *testing.T) {
	withKick := teardownWaitAfterHeldRound(t, true)
	withoutKick := teardownWaitAfterHeldRound(t, false)
	if withKick != withoutKick {
		t.Fatalf("wait after the teardown = %v with a Kick during the round, %v without it", withKick, withoutKick)
	}
}

// teardownWaitAfterHeldRound holds a round open, optionally Kicks it, lets the
// round establish, tears the link down and returns the wait it published.
func teardownWaitAfterHeldRound(t *testing.T, kick bool) time.Duration {
	t.Helper()
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	proxy := linktest.NewProxy(t, serveAcceptor(t, acceptor))
	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", proxy.Addr())
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	// Both runs must draw the same offset to compare the teardown waits.
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	held, release := holdFirstDial(dialer.l, (&net.Dialer{}).DialContext)
	dialer.start()
	waitHeldDial(t, dialer, held, acceptorFP)
	if kick {
		dialer.l.Kick(acceptorFP)
	}
	release()

	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)

	proxy.CloseConns()
	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })
	st := dialer.waitState(t, acceptorFP, "backoff after the teardown", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})

	// A kept prompt would end this wait without the clock advancing and redial
	// through the proxy, which still listens.
	dialed := dialer.dialCount()
	time.Sleep(100 * time.Millisecond)
	if got := dialer.dialCount(); got != dialed {
		t.Fatalf("redialed %d times without the clock advancing after the teardown; the Kick from the established round was kept", got-dialed)
	}
	return st.NextDial.Sub(dialer.clock.Now())
}

// TestTwoKicksDuringOneRoundSkipOneWait checks that a second Kick during a round
// is dropped, so only the wait after that round is skipped and the wait after
// the next failed round is the usual one.
func TestTwoKicksDuringOneRoundSkipOneWait(t *testing.T) {
	dialer := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	dialer.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	// A zero offset keeps the wait after the second round exact.
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	held, release := holdFirstDial(dialer.l, dialRefused)
	dialer.start()

	waitHeldDial(t, dialer, held, fp)
	dialer.l.Kick(fp)
	dialer.l.Kick(fp)
	release()

	// The single kept prompt skips the wait after the first round.
	waitDialWithoutAdvancing(t, dialer, 2,
		"the kept Kick did not skip the wait after the first round")

	st := dialer.waitState(t, fp, "backoff after the second round", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(dialer.clock.Now())
	})
	want := backoffDelay(1, dialer.settings.ReconnectMin(), dialer.settings.ReconnectMax())
	if got := st.NextDial.Sub(dialer.clock.Now()); got != want {
		t.Fatalf("wait after the second round = %v, want the usual %v; a second Kick from the first round was kept", got, want)
	}
}
