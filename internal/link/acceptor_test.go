package link

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

// emptyLocalNets injects no non-loopback interface networks, so the startup
// test does not consult the host's interfaces.
func emptyLocalNets() ([]*net.IPNet, error) { return nil, nil }

// refusingHarness returns a dial harness whose direct dials all fail at once.
func refusingHarness(t *testing.T) *dialHarness {
	t.Helper()
	h := newDialHarness(t)
	h.l.dialContext = func(context.Context, string, string) (net.Conn, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	}
	return h
}

func acceptorBackoffAt(t *testing.T, h *dialHarness, fp Fingerprint, next time.Time) LinkState {
	t.Helper()
	return h.waitState(t, fp, "acceptor backoff", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(next)
	})
}

// TestAcceptorStartupRoundsAtDueTimes checks that an acceptor makes exactly 3
// startup rounds at the due times, backs off between them, posts a report for
// every failed round including the last, and waits after the third.
func TestAcceptorStartupRoundsAtDueTimes(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", unreachableAddr)
	recorder := newFailureRecorder()
	h.l.OnFailure(recorder.onFailure)

	start := h.clock.Now()
	h.start()
	h.waitDialCount(t, 1)
	st := acceptorBackoffAt(t, h, fp, start.Add(30*time.Second))
	if st.LastFailure != FailUnreachable {
		t.Fatalf("LastFailure after round 1 = %v, want unreachable", st.LastFailure)
	}
	if !st.RedialUntil.IsZero() || !st.StoppedSince.IsZero() {
		t.Fatalf("acceptor state carries dialer fields: %+v", st)
	}
	time.Sleep(20 * time.Millisecond)
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts before round 2 = %d, want 1", got)
	}

	h.clock.Advance(30 * time.Second)
	h.waitDialCount(t, 2)
	acceptorBackoffAt(t, h, fp, start.Add(2*time.Minute))

	h.clock.Advance(90 * time.Second)
	h.waitDialCount(t, 3)
	st = h.waitState(t, fp, "acceptor waiting after round 3", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
	if st.LastFailure != FailUnreachable {
		t.Fatalf("LastFailure after round 3 = %v, want unreachable", st.LastFailure)
	}
	for i := range 3 {
		got := recorder.next(t)
		if got.peer != fp || got.report.LastFailure != FailUnreachable {
			t.Fatalf("report %d = %+v, want unreachable for %s", i+1, got, fp)
		}
	}
	recorder.none(t, 100*time.Millisecond)

	h.clock.Advance(10 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := h.dialCount(); got != 3 {
		t.Fatalf("dial attempts after the rounds = %d, want 3", got)
	}
}

// TestAcceptorStartupUndividedRoundTimes checks with the injected clock and no
// wait divisor that an acceptor's second startup round starts between 30 and 45
// seconds after Start and its third between 2 minutes and 2 minutes 15 seconds
// after it.
func TestAcceptorStartupUndividedRoundTimes(t *testing.T) {
	if linkWaitDivisor() != 1 {
		t.Skip("requires a build without the test-environment wait divisor")
	}
	h := refusingHarness(t)
	const offset = time.Millisecond
	h.settings.SetReconnect(time.Second, time.Minute)
	SetTestKnobs(h.l, TestKnobs{
		Offset: func(bound time.Duration) time.Duration {
			if bound <= offset {
				return 0
			}
			return offset
		},
		LocalNets: emptyLocalNets,
	})
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", unreachableAddr)

	start := h.clock.Now()
	h.start()
	h.l.mu.Lock()
	rec := h.l.records[fp]
	if rec == nil {
		h.l.mu.Unlock()
		t.Fatal("no acceptor record after Start")
	}
	due := rec.acceptorDue
	h.l.mu.Unlock()
	if got := due[1].Sub(start); got < 30*time.Second || got >= 45*time.Second {
		t.Fatalf("second round due %v after Start, want between 30s and 45s", got)
	} else if got != 30*time.Second+offset {
		t.Fatalf("second round due %v after Start, want the undivided 30s plus the offset", got)
	}
	if got := due[2].Sub(start); got < 2*time.Minute || got >= 2*time.Minute+15*time.Second {
		t.Fatalf("third round due %v after Start, want between 2m and 2m15s", got)
	} else if got != 2*time.Minute+offset {
		t.Fatalf("third round due %v after Start, want the undivided 2m plus the offset", got)
	}

	h.clock.Advance(due[0].Sub(h.clock.Now()))
	h.waitDialCount(t, 1)
	acceptorBackoffAt(t, h, fp, due[1])
	h.clock.Advance(due[1].Sub(h.clock.Now()))
	h.waitDialCount(t, 2)
	acceptorBackoffAt(t, h, fp, due[2])
	h.clock.Advance(due[2].Sub(h.clock.Now()))
	h.waitDialCount(t, 3)
	h.waitState(t, fp, "waiting after the undivided rounds", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
}

// TestAcceptorStartupAppliesStartupTestAtEachRound checks that a round with no
// passing candidate makes no attempt and takes no round slot, and that an
// interface network injected after Start makes a later round try the address.
func TestAcceptorStartupAppliesStartupTestAtEachRound(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	var localMu sync.Mutex
	var local []*net.IPNet
	h.l.localNets = func() ([]*net.IPNet, error) {
		localMu.Lock()
		defer localMu.Unlock()
		return append([]*net.IPNet(nil), local...), nil
	}
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", "10.0.0.5:17443")
	recorder := newFailureRecorder()
	h.l.OnFailure(recorder.onFailure)

	start := h.clock.Now()
	h.start()
	acceptorBackoffAt(t, h, fp, start.Add(30*time.Second))
	if got := h.dialCount(); got != 0 {
		t.Fatalf("round 1 dialed %d addresses, want none", got)
	}
	h.l.mu.Lock()
	held := h.l.roundSlots.held
	h.l.mu.Unlock()
	if held != 0 {
		t.Fatalf("round with no candidate holds %d round slots, want 0", held)
	}
	if got := recorder.next(t); got.report.LastFailure != FailUnreachable {
		t.Fatalf("report of the empty round = %+v, want unreachable", got.report)
	}

	localMu.Lock()
	_, network, err := net.ParseCIDR("10.0.0.0/24")
	if err != nil {
		t.Fatal(err)
	}
	local = []*net.IPNet{network}
	localMu.Unlock()

	h.clock.Advance(30 * time.Second)
	h.waitDialCount(t, 1)
	acceptorBackoffAt(t, h, fp, start.Add(2*time.Minute))
	addrs := h.dialedAddrs()
	if len(addrs) != 1 || addrs[0] != "10.0.0.5:17443" {
		t.Fatalf("round 2 dialed %v, want the address that passed after injection", addrs)
	}

	h.clock.Advance(90 * time.Second)
	h.waitDialCount(t, 2)
	h.waitState(t, fp, "waiting after round 3", func(st LinkState) bool {
		return st.Phase == PhaseWaiting
	})
}

// TestAcceptorStartupInboundConnectionEndsRounds checks that an inbound
// connection ends an acceptor's remaining startup rounds, and that its loss
// leaves the acceptor waiting with no further attempt.
func TestAcceptorStartupInboundConnectionEndsRounds(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	dialer := newDialHarness(t)
	dialerFP := dialer.peers.Fingerprint()
	h.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer", unreachableAddr)

	start := h.clock.Now()
	h.start()
	h.waitDialCount(t, 1)
	acceptorBackoffAt(t, h, dialerFP, start.Add(30*time.Second))

	addr := serveAcceptor(t, h)
	proxy := linktest.NewProxy(t, addr)
	dialer.peers.Add(h.peers.Fingerprint(), pairing.RoleDialer, "acceptor", proxy.Addr())
	dialer.start()
	dialer.waitUp(t, h.peers.Fingerprint())
	h.waitUp(t, dialerFP)

	proxy.CloseConns()
	waitFor(t, func() bool { return h.downCount(dialerFP) >= 1 })
	h.waitState(t, dialerFP, "acceptor waiting after the link ended", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
	h.clock.Advance(30 * time.Second)
	time.Sleep(20 * time.Millisecond)
	st := h.state(dialerFP)
	if st.Phase != PhaseWaiting || !st.NextDial.IsZero() {
		t.Fatalf("state at round 2 after the link ended = %+v, want waiting with no next dial", st)
	}
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts at round 2 after the link ended = %d, want 1", got)
	}
	h.clock.Advance(90 * time.Second)
	time.Sleep(20 * time.Millisecond)
	st = h.state(dialerFP)
	if st.Phase != PhaseWaiting || !st.NextDial.IsZero() {
		t.Fatalf("state at round 3 after the link ended = %+v, want waiting with no next dial", st)
	}
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts at round 3 after the link ended = %d, want 1", got)
	}
}

// TestAcceptorStartupOwnRoundEstablishesEndsRounds checks that an acceptor
// whose own startup round establishes the link makes no later round and
// returns to waiting when the link ends.
func TestAcceptorStartupOwnRoundEstablishesEndsRounds(t *testing.T) {
	acceptor := newDialHarness(t)
	SetTestKnobs(acceptor.l, TestKnobs{Offset: zeroOffset})
	dialer := newDialHarness(t)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor")
	addr := serveAcceptor(t, dialer)
	proxy := linktest.NewProxy(t, addr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer", proxy.Addr())

	acceptor.start()
	acceptor.waitUp(t, dialerFP)
	dialer.waitUp(t, acceptorFP)
	if st := acceptor.state(dialerFP); st.Phase != PhaseEstablished || !st.OpenedHere {
		t.Fatalf("acceptor state after its round = %+v, want established opened here", st)
	}
	if got := acceptor.dialCount(); got != 1 {
		t.Fatalf("dial attempts in round 1 = %d, want 1", got)
	}
	acceptor.clock.Advance(40 * time.Second)
	time.Sleep(20 * time.Millisecond)
	if got := acceptor.dialCount(); got != 1 {
		t.Fatalf("dial attempts after round 1 = %d, want 1", got)
	}

	proxy.CloseConns()
	waitFor(t, func() bool { return acceptor.downCount(dialerFP) >= 1 })
	acceptor.waitState(t, dialerFP, "acceptor waiting after the link ended", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
	acceptor.clock.Advance(2 * time.Minute)
	acceptor.clock.Advance(10 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := acceptor.dialCount(); got != 1 {
		t.Fatalf("dial attempts after the link ended = %d, want 1", got)
	}
}

// TestAcceptorStartupOldDialerRoleMismatchEndsRounds checks that a role
// mismatch from an earlier-release dialer ends the acceptor's rounds with
// nothing recorded and no report.
func TestAcceptorStartupOldDialerRoleMismatchEndsRounds(t *testing.T) {
	oldPeer := newDialHarness(t)
	opener := newDialHarness(t)
	SetTestKnobs(opener.l, TestKnobs{Offset: zeroOffset})
	addr := serveAcceptorWith(t, oldPeer, func(c *conn, _ *trackedConn) {
		if _, err := c.recv(context.Background()); err != nil {
			return
		}
		if err := c.sendDirect(context.Background(), encodeReject(linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH)); err != nil {
			return
		}
		<-c.done()
	})
	oldFP := oldPeer.peers.Fingerprint()
	openerFP := opener.peers.Fingerprint()
	oldPeer.peers.Add(openerFP, pairing.RoleDialer, "opener")
	opener.peers.Add(oldFP, pairing.RoleAcceptor, "old", addr)
	recorder := newFailureRecorder()
	opener.l.OnFailure(recorder.onFailure)

	opener.start()
	opener.waitState(t, oldFP, "acceptor waiting after old dialer mismatch", func(st LinkState) bool {
		return st.Phase == PhaseWaiting
	})
	st := opener.state(oldFP)
	if st.LastFailure != FailNone {
		t.Fatalf("state after old dialer mismatch = %+v, want no failure recorded", st)
	}
	recorder.none(t, 100*time.Millisecond)
	opener.clock.Advance(2 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := opener.dialCount(); got != 1 {
		t.Fatalf("dial attempts after old dialer mismatch = %d, want 1", got)
	}
}

// TestAcceptorStartupNotAPeerRecordsFailureWithoutReport checks that a
// not-a-peer refusal on an acceptor's round records the failure, leaves the
// acceptor waiting with no further round, posts no report, and writes no
// rejected state or audit.
func TestAcceptorStartupNotAPeerRecordsFailureWithoutReport(t *testing.T) {
	server := newDialHarness(t)
	opener := newDialHarness(t)
	SetTestKnobs(opener.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	addr := serveAcceptorWith(t, server, func(c *conn, _ *trackedConn) {
		if _, err := c.recv(context.Background()); err != nil {
			return
		}
		if err := c.sendDirect(context.Background(), encodeReject(linkpb.RejectReason_REJECT_REASON_NOT_A_PEER)); err != nil {
			return
		}
		<-c.done()
	})
	serverFP := server.peers.Fingerprint()
	openerFP := opener.peers.Fingerprint()
	server.peers.Add(openerFP, pairing.RoleDialer, "opener")
	opener.peers.Add(serverFP, pairing.RoleAcceptor, "server", addr)
	recorder := newFailureRecorder()
	opener.l.OnFailure(recorder.onFailure)

	opener.start()
	st := opener.waitState(t, serverFP, "waiting after not a peer", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.LastFailure == FailNotAPeer
	})
	if !st.NextDial.IsZero() {
		t.Fatalf("NextDial after not a peer = %v, want zero", st.NextDial)
	}
	recorder.none(t, 100*time.Millisecond)
	if opener.hasEvent(config.EventRejectedByPeer) {
		t.Fatal("an acceptor's not-a-peer refusal wrote rejected_by_peer")
	}
	opener.clock.Advance(2 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := opener.dialCount(); got != 1 {
		t.Fatalf("dial attempts after not a peer = %d, want 1", got)
	}
}

// installedConn returns a copy of the salt of the connection installed for
// peer, and whether a dial round of that peer is still in progress.
func installedConn(l *Link, peer Fingerprint) (salt []byte, roundInProgress bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.records[peer]
	if rec == nil {
		return nil, false
	}
	if rec.conn != nil {
		salt = append([]byte(nil), rec.salt...)
	}
	return salt, rec.roundInProgress
}

// settledOneLink reports the two link states and whether both sides hold the
// same installed connection with no dial round in progress. A connection both
// sides hold can still be replaced while the other side's dial round is in
// progress, so the caller waits for this before advancing the clocks.
func settledOneLink(dialer, acceptor *dialHarness, dialerFP, acceptorFP Fingerprint) (ds, as LinkState, same bool) {
	ds = dialer.state(acceptorFP)
	as = acceptor.state(dialerFP)
	dSalt, dRound := installedConn(dialer.l, acceptorFP)
	aSalt, aRound := installedConn(acceptor.l, dialerFP)
	return ds, as, len(dSalt) > 0 && !dRound && !aRound && bytes.Equal(dSalt, aSalt)
}

// TestBothSidesStartupDialAtOnceLeaveOneLink checks that when both sides start
// at once with each other's loopback address, exactly one link remains.
func TestBothSidesStartupDialAtOnceLeaveOneLink(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	SetTestKnobs(acceptor.l, TestKnobs{Offset: zeroOffset})
	dialerAddr := serveAcceptor(t, dialer)
	acceptorAddr := serveAcceptor(t, acceptor)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", acceptorAddr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer", dialerAddr)

	dialer.start()
	acceptor.start()
	waitFor(t, func() bool {
		ds, as, same := settledOneLink(dialer, acceptor, dialerFP, acceptorFP)
		return ds.Phase == PhaseEstablished && as.Phase == PhaseEstablished &&
			ds.OpenedHere != as.OpenedHere && same
	})
	ds := dialer.state(acceptorFP)
	as := acceptor.state(dialerFP)
	if ds.OpenedHere == as.OpenedHere {
		t.Fatalf("opened flags: dialer %+v, acceptor %+v; want one opener", ds, as)
	}
	if ds.Role != pairing.RoleDialer || as.Role != pairing.RoleAcceptor {
		t.Fatalf("roles: dialer %v, acceptor %v; want dialer/acceptor", ds.Role, as.Role)
	}
	dialer.clock.Advance(2 * time.Minute)
	acceptor.clock.Advance(2 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	ds2, as2, same := settledOneLink(dialer, acceptor, dialerFP, acceptorFP)
	if ds2.Phase != PhaseEstablished || as2.Phase != PhaseEstablished || !same {
		t.Fatalf("states after the startup rounds: dialer %+v, acceptor %+v; want established on one link", ds2, as2)
	}
}

// TestAcceptorStartupDuplicateBacksOffUntilRoundsUsedUp checks that a duplicate
// refusal records no failure or report, leaves the acceptor in backoff while
// rounds remain, and leaves it waiting once the rounds are used up.
func TestAcceptorStartupDuplicateBacksOffUntilRoundsUsedUp(t *testing.T) {
	server := newDialHarness(t)
	opener := newDialHarness(t)
	SetTestKnobs(opener.l, TestKnobs{Offset: zeroOffset, LocalNets: emptyLocalNets})
	addr := serveAcceptorWith(t, server, func(c *conn, _ *trackedConn) {
		if _, err := c.recv(context.Background()); err != nil {
			return
		}
		if err := c.sendDirect(context.Background(), encodeReject(linkpb.RejectReason_REJECT_REASON_DUPLICATE)); err != nil {
			return
		}
		<-c.done()
	})
	serverFP := server.peers.Fingerprint()
	openerFP := opener.peers.Fingerprint()
	server.peers.Add(openerFP, pairing.RoleDialer, "opener")
	opener.peers.Add(serverFP, pairing.RoleAcceptor, "server", addr)
	recorder := newFailureRecorder()
	opener.l.OnFailure(recorder.onFailure)

	start := opener.clock.Now()
	opener.start()
	st := acceptorBackoffAt(t, opener, serverFP, start.Add(30*time.Second))
	if st.LastFailure != FailNone {
		t.Fatalf("LastFailure after duplicate = %v, want none", st.LastFailure)
	}
	recorder.none(t, 100*time.Millisecond)

	opener.clock.Advance(30 * time.Second)
	opener.waitDialCount(t, 2)
	acceptorBackoffAt(t, opener, serverFP, start.Add(2*time.Minute))
	opener.clock.Advance(90 * time.Second)
	opener.waitDialCount(t, 3)
	st = opener.waitState(t, serverFP, "waiting after the last duplicate round", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
	if st.LastFailure != FailNone {
		t.Fatalf("LastFailure after the last duplicate round = %v, want none", st.LastFailure)
	}
	recorder.none(t, 100*time.Millisecond)
	opener.clock.Advance(10 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := opener.dialCount(); got != 3 {
		t.Fatalf("dial attempts after the duplicate rounds = %d, want 3", got)
	}
}

// TestAcceptorStartupBothAcceptorsBacksOff checks that FailBothAcceptors posts
// a report and keeps the remaining rounds, then leaves the acceptor waiting.
func TestAcceptorStartupBothAcceptorsBacksOff(t *testing.T) {
	responder := newDialHarness(t)
	opener := newDialHarness(t)
	SetTestKnobs(opener.l, TestKnobs{Offset: zeroOffset})
	addr := serveAcceptor(t, responder)
	responderFP := responder.peers.Fingerprint()
	openerFP := opener.peers.Fingerprint()
	responder.peers.Add(openerFP, pairing.RoleAcceptor, "opener")
	opener.peers.Add(responderFP, pairing.RoleAcceptor, "responder", addr)
	recorder := newFailureRecorder()
	opener.l.OnFailure(recorder.onFailure)

	start := opener.clock.Now()
	opener.start()
	st := acceptorBackoffAt(t, opener, responderFP, start.Add(30*time.Second))
	if st.LastFailure != FailBothAcceptors {
		t.Fatalf("LastFailure = %v, want both acceptors", st.LastFailure)
	}
	got := recorder.next(t)
	if got.report.LastFailure != FailBothAcceptors {
		t.Fatalf("report = %+v, want both acceptors", got.report)
	}
	if got := responder.state(openerFP); got.Phase == PhaseEstablished {
		t.Fatalf("answering acceptor installed the link: %+v", got)
	}

	opener.clock.Advance(30 * time.Second)
	opener.waitDialCount(t, 2)
	acceptorBackoffAt(t, opener, responderFP, start.Add(2*time.Minute))
	opener.clock.Advance(90 * time.Second)
	opener.waitDialCount(t, 3)
	opener.waitState(t, responderFP, "waiting after round 3", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.LastFailure == FailBothAcceptors
	})
	_ = recorder.next(t)
	_ = recorder.next(t)
	recorder.none(t, 100*time.Millisecond)
	if got := opener.dialCount(); got != 3 {
		t.Fatalf("dial attempts = %d, want 3", got)
	}
}

// TestAcceptorStartupRelayFailureInReports checks that each relay attempt of an
// acceptor's round records LastRelayFailure and that every failed round's
// report, including the last that leaves it waiting, carries it.
func TestAcceptorStartupRelayFailureInReports(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	relays.SetDialError(roundRelayOne, &relayclient.Error{Reason: relayclient.TargetNotRegistered, Relay: roundRelayOne})
	h := newDialHarness(t)
	h.l.relays = relays
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", relayCandidateFor(t, roundRelayOne, fp))
	recorder := newFailureRecorder()
	h.l.OnFailure(recorder.onFailure)

	start := h.clock.Now()
	h.start()
	st := acceptorBackoffAt(t, h, fp, start.Add(30*time.Second))
	if st.LastFailure != FailUnreachable {
		t.Fatalf("LastFailure = %v, want unreachable", st.LastFailure)
	}
	wantRelay := RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: roundRelayOne}
	if st.LastRelayFailure != wantRelay {
		t.Fatalf("LastRelayFailure = %+v, want %+v", st.LastRelayFailure, wantRelay)
	}
	got := recorder.next(t)
	if got.report.LastFailure != FailUnreachable || got.report.LastRelayFailure != wantRelay {
		t.Fatalf("report = %+v, want both failures", got.report)
	}

	h.clock.Advance(30 * time.Second)
	waitFor(t, func() bool { return relays.DialCount(roundRelayOne) == 2 })
	acceptorBackoffAt(t, h, fp, start.Add(2*time.Minute))
	got = recorder.next(t)
	if got.report.LastRelayFailure != wantRelay {
		t.Fatalf("round 2 report = %+v, want relay failure", got.report)
	}

	h.clock.Advance(90 * time.Second)
	waitFor(t, func() bool { return relays.DialCount(roundRelayOne) == 3 })
	st = h.waitState(t, fp, "waiting after round 3", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
	if st.LastFailure != FailUnreachable || st.LastRelayFailure != wantRelay {
		t.Fatalf("state after round 3 = %+v, want last failure and relay failure", st)
	}
	got = recorder.next(t)
	if got.report.LastFailure != FailUnreachable || got.report.LastRelayFailure != wantRelay {
		t.Fatalf("round 3 report = %+v, want both failures", got.report)
	}
	recorder.none(t, 100*time.Millisecond)
}

// acceptorSlotGate holds one dial until opened or canceled.
type acceptorSlotGate struct {
	ch   chan struct{}
	once sync.Once
}

func (g *acceptorSlotGate) open() { g.once.Do(func() { close(g.ch) }) }

// TestAcceptorRoundsShareTheFourRoundSlots checks that a round with no passing
// candidate takes no round slot and enters backoff at once, and that an
// acceptor round with a dialable candidate waits for a slot while four dialer
// rounds hold all slots and dials once a slot is freed.
func TestAcceptorRoundsShareTheFourRoundSlots(t *testing.T) {
	h := newDialHarness(t)
	const min = time.Second
	h.settings.SetReconnect(min, 10*time.Second)
	h.settings.SetRedialFor(10 * time.Minute)
	SetTestKnobs(h.l, TestKnobs{
		Offset: func(bound time.Duration) time.Duration {
			if bound == min/2 {
				return 400 * time.Millisecond
			}
			return 0
		},
		LocalNets: emptyLocalNets,
	})
	var gateMu sync.Mutex
	gates := map[string]*acceptorSlotGate{}
	gateFor := func(address string) *acceptorSlotGate {
		gateMu.Lock()
		defer gateMu.Unlock()
		g := gates[address]
		if g == nil {
			g = &acceptorSlotGate{ch: make(chan struct{})}
			gates[address] = g
		}
		return g
	}
	entered := make(chan string, 16)
	h.l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		g := gateFor(address)
		select {
		case entered <- address:
		default:
		}
		select {
		case <-g.ch:
		case <-ctx.Done():
		}
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}

	dialerAddrs := []string{"127.0.0.1:18001", "127.0.0.1:18002", "127.0.0.1:18003", "127.0.0.1:18004"}
	for _, address := range dialerAddrs {
		h.peers.Add(linktest.NewIdentity(t).Fingerprint, pairing.RoleDialer, "dialer", address)
	}
	const (
		noCandidateAddr = "10.0.0.5:17443"
		candidateAddr   = "127.0.0.1:18005"
	)
	noCandidateFP := linktest.NewIdentity(t).Fingerprint
	candidateFP := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(noCandidateFP, pairing.RoleAcceptor, "acceptor-no-candidate", noCandidateAddr)
	h.peers.Add(candidateFP, pairing.RoleAcceptor, "acceptor-candidate", candidateAddr)
	recorder := newFailureRecorder()
	h.l.OnFailure(recorder.onFailure)

	start := h.clock.Now()
	h.start()
	h.waitDialCount(t, 4)
	h.l.mu.Lock()
	held := h.l.roundSlots.held
	h.l.mu.Unlock()
	if held != roundSlotLimit {
		t.Fatalf("held round slots = %d, want %d", held, roundSlotLimit)
	}
	hasAddr := func(list []string, target string) bool {
		for _, address := range list {
			if address == target {
				return true
			}
		}
		return false
	}

	h.clock.Advance(400 * time.Millisecond)
	st := acceptorBackoffAt(t, h, noCandidateFP, start.Add(30*time.Second))
	if st.LastFailure != FailUnreachable {
		t.Fatalf("empty acceptor round state = %+v, want unreachable", st)
	}
	got := recorder.next(t)
	if got.peer != noCandidateFP || got.report.LastFailure != FailUnreachable {
		t.Fatalf("empty acceptor round report = %+v, want unreachable for %s", got, noCandidateFP)
	}
	h.l.mu.Lock()
	held = h.l.roundSlots.held
	h.l.mu.Unlock()
	if held != roundSlotLimit {
		t.Fatalf("held round slots after the empty round = %d, want %d", held, roundSlotLimit)
	}
	time.Sleep(20 * time.Millisecond)
	if hasAddr(h.dialedAddrs(), candidateAddr) {
		t.Fatal("the acceptor round dialed while all four slots were held")
	}
	if st := h.state(candidateFP); st.Phase != PhaseDialing {
		t.Fatalf("acceptor round waiting for a slot is in phase %v, want dialing", st.Phase)
	}

	gateFor(dialerAddrs[0]).open()
	waitFor(t, func() bool { return hasAddr(h.dialedAddrs(), candidateAddr) })
	for _, address := range append(append([]string(nil), dialerAddrs...), candidateAddr) {
		gateFor(address).open()
	}
}
