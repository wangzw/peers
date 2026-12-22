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

func TestTrackDialsAddedDialerPeerAtOnce(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.start()
	if st := dialer.state(acceptorFP); st.Phase != PhaseNone {
		t.Fatalf("phase before Track = %v, want none", st.Phase)
	}
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	dialer.l.Track(acceptorFP)

	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	if st := dialer.state(acceptorFP); st.Phase != PhaseEstablished || st.Role != pairing.RoleDialer {
		t.Fatalf("state after Track = %+v, want established dialer", st)
	}
	if addrs := dialer.dialedAddrs(); len(addrs) != 1 || addrs[0] != addr {
		t.Fatalf("dialed %v, want only %s", addrs, addr)
	}
}

func TestTrackClearsRejectedRecord(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	dialer.start()

	st := dialer.waitState(t, acceptorFP, "rejected", func(st LinkState) bool {
		return st.Phase == PhaseRejected
	})
	if st.LastFailure != FailNotAPeer {
		t.Fatalf("last failure = %v, want not_a_peer", st.LastFailure)
	}
	dialer.waitWorkers(t)

	before := dialer.dialCount()
	gate := make(chan struct{})
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset, OnDial: func(address string) {
		dialer.recordDial(address)
		<-gate
	}})
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	dialer.l.Track(acceptorFP)
	dialer.waitDialCount(t, before+1)
	st = dialer.state(acceptorFP)
	if st.Phase == PhaseRejected || st.LastFailure != FailNone {
		t.Fatalf("state after Track = %+v, want the rejected state and failure cleared", st)
	}
	close(gate)
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	if st := dialer.state(acceptorFP); st.Phase != PhaseEstablished || st.LastFailure != FailNone {
		t.Fatalf("state after establishment = %+v, want established with no failure", st)
	}
}

func TestTrackRebuildsEstablishedDialerLink(t *testing.T) {
	dialer := newDialHarness(t)
	SetTestKnobs(dialer.l, TestKnobs{Offset: zeroOffset})
	acceptor := newDialHarness(t)
	addr := serveAcceptor(t, acceptor)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	dialer.start()
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	before := dialer.dialCount()

	dialer.l.Track(acceptorFP)
	waitFor(t, func() bool { return dialer.upCount(acceptorFP) >= 2 })
	if got := dialer.downCount(acceptorFP); got != 1 {
		t.Fatalf("down events after Track = %d, want 1", got)
	}
	if got := dialer.dialCount(); got != before+1 {
		t.Fatalf("dial attempts after Track = %d, want %d", got, before+1)
	}
	if st := dialer.state(acceptorFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase after Track = %v, want established", st.Phase)
	}
}

func TestTrackRoleChangedToAcceptorWaitsAndDialsNothing(t *testing.T) {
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

	dialer.peers.Add(acceptorFP, pairing.RoleAcceptor, "acceptor", addr)
	before := dialer.dialCount()
	dialer.l.Track(acceptorFP)
	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })
	if st := dialer.state(acceptorFP); st.Phase != PhaseWaiting || st.Role != pairing.RoleAcceptor {
		t.Fatalf("state after Track = %+v, want waiting acceptor", st)
	}
	dialer.clock.Advance(3 * (dialer.settings.ReconnectMax() + time.Second))
	if got := dialer.dialCount(); got != before {
		t.Fatalf("dialed %d more times after Track, want none", got-before)
	}
	dialer.waitWorkers(t)
}

func TestTrackAcceptorPeerWaitsForInbound(t *testing.T) {
	acceptor := newDialHarness(t)
	dialer := newDialHarness(t)
	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()

	acceptor.start()
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	acceptor.l.Track(dialerFP)
	if st := acceptor.state(dialerFP); st.Phase != PhaseWaiting || st.Role != pairing.RoleAcceptor {
		t.Fatalf("state after Track = %+v, want waiting acceptor", st)
	}
	if n := acceptor.dialCount(); n != 0 {
		t.Fatalf("dial attempts after Track = %d, want 0", n)
	}

	addr := serveAcceptor(t, acceptor)
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	dialer.start()
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	if st := acceptor.state(dialerFP); st.Phase != PhaseEstablished {
		t.Fatalf("phase after inbound connection = %v, want established", st.Phase)
	}
	if n := acceptor.dialCount(); n != 0 {
		t.Fatalf("dial attempts after inbound connection = %d, want 0", n)
	}
}

func TestTrackRemovedPeerLeavesNoRecord(t *testing.T) {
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

	dialer.peers.Remove(acceptorFP)
	before := dialer.dialCount()
	dialer.l.Track(acceptorFP)
	waitFor(t, func() bool { return dialer.downCount(acceptorFP) >= 1 })
	if st := dialer.state(acceptorFP); st.Phase != PhaseNone {
		t.Fatalf("state after Track = %+v, want none", st)
	}
	absentFP := linktest.NewIdentity(t).Fingerprint
	dialer.l.Track(absentFP)
	if st := dialer.state(absentFP); st.Phase != PhaseNone {
		t.Fatalf("state of absent peer after Track = %+v, want none", st)
	}
	dialer.clock.Advance(3 * (dialer.settings.ReconnectMax() + time.Second))
	if got := dialer.dialCount(); got != before {
		t.Fatalf("dialed %d more times after removing the peer, want none", got-before)
	}
}

func TestTrackBeforeStartCreatesNoRecord(t *testing.T) {
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	dialerFP := linktest.NewIdentity(t).Fingerprint
	acceptorFP := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(dialerFP, pairing.RoleDialer, "dialer", unreachableAddr)
	h.peers.Add(acceptorFP, pairing.RoleAcceptor, "acceptor")

	h.l.Track(dialerFP)
	h.l.Track(acceptorFP)
	if st := h.state(dialerFP); st.Phase != PhaseNone {
		t.Fatalf("dialer state after Track before Start = %+v, want none", st.Phase)
	}
	if st := h.state(acceptorFP); st.Phase != PhaseNone {
		t.Fatalf("acceptor state after Track before Start = %+v, want none", st.Phase)
	}
	if n := h.dialCount(); n != 0 {
		t.Fatalf("dial attempts before Start = %d, want 0", n)
	}

	start := h.clock.Now()
	h.start()
	h.waitDialCount(t, 1)
	h.waitState(t, dialerFP, "backoff after Start", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})
	h.waitState(t, acceptorFP, "startup backoff after Start", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(30*time.Second))
	})
}

func TestTrackAfterCloseDoesNothing(t *testing.T) {
	h := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.start()
	h.waitState(t, fp, "backoff before Close", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})
	h.l.Close()
	beforeState := h.state(fp)
	beforeDials := h.dialCount()

	h.l.Track(fp)
	if st := h.state(fp); st != beforeState {
		t.Fatalf("state after Track after Close = %+v, want unchanged %+v", st, beforeState)
	}
	addedFP := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(addedFP, pairing.RoleDialer, "added", unreachableAddr)
	h.l.Track(addedFP)
	if st := h.state(addedFP); st.Phase != PhaseNone {
		t.Fatalf("state of added peer after Track after Close = %+v, want none", st)
	}
	h.clock.Advance(3 * (h.settings.ReconnectMax() + time.Second))
	if got := h.dialCount(); got != beforeDials {
		t.Fatalf("dial attempts after Close = %d, want %d", got, beforeDials)
	}
	h.waitWorkers(t)
}

func TestTrackAbandonsInFlightHandshake(t *testing.T) {
	acceptor := newDialHarness(t)
	dialer := newDialHarness(t)
	acceptorFP := acceptor.peers.Fingerprint()
	dialerFP := dialer.peers.Fingerprint()

	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	acceptor.start()
	helloSeen := make(chan struct{})
	release := make(chan struct{})
	SetTestKnobs(acceptor.l, TestKnobs{AfterHelloSent: func() {
		close(helloSeen)
		<-release
	}})
	addr := serveAcceptor(t, acceptor)

	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	dialer.start()
	select {
	case <-helloSeen:
	case <-time.After(eventTimeout):
		t.Fatal("inbound handshake did not reach Hello")
	}

	acceptor.l.Track(dialerFP)
	close(release)

	waitFor(t, func() bool { return dialer.state(acceptorFP).Phase == PhaseBackoff })
	if n := acceptor.upCount(dialerFP); n != 0 {
		t.Fatalf("inbound handshake begun before Track installed: %d up events", n)
	}
	if st := acceptor.state(dialerFP); st.Phase != PhaseWaiting || st.Role != pairing.RoleAcceptor {
		t.Fatalf("state after Track = %+v, want waiting acceptor", st)
	}
}

func TestTrackDialerBackoffDoublesFromMin(t *testing.T) {
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	h.start()
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	if st := h.state(fp); st.Phase != PhaseNone {
		t.Fatalf("phase before Track = %v, want none", st.Phase)
	}
	h.l.Track(fp)

	min := h.settings.ReconnectMin()
	for i, want := range []time.Duration{min, 2 * min, 4 * min} {
		st := h.waitState(t, fp, "backoff after the round", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && !st.NextDial.IsZero() && st.NextDial.After(h.clock.Now())
		})
		if got := st.NextDial.Sub(h.clock.Now()); got != want {
			t.Fatalf("wait %d after Track = %v, want %v", i+1, got, want)
		}
		h.clock.Advance(want)
		h.waitDialCount(t, i+2)
	}
}

// TestTrackBeginsBoundedWindowAndStops checks that a dialer record Track builds
// begins a no-grace redial window whose waits double and whose end stops the
// record, and that Track on a stopped record begins a new window.
func TestTrackBeginsBoundedWindowAndStops(t *testing.T) {
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(5 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	h.start()
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)

	start := h.clock.Now()
	h.l.Track(fp)
	for i, step := range []struct {
		next time.Time
		wait time.Duration
	}{
		{start.Add(time.Second), time.Second},
		{start.Add(3 * time.Second), 2 * time.Second},
		{start.Add(5 * time.Second), 2 * time.Second},
	} {
		waitFor(t, func() bool {
			st := h.state(fp)
			return st.Phase == PhaseBackoff && st.NextDial.Equal(step.next)
		})
		st := h.state(fp)
		if !st.RedialUntil.Equal(start.Add(5 * time.Second)) {
			t.Fatalf("wait %d RedialUntil = %v, want %v", i+1, st.RedialUntil, start.Add(5*time.Second))
		}
		if got := st.NextDial.Sub(h.clock.Now()); got != step.wait {
			t.Fatalf("wait %d after Track = %v, want %v", i+1, got, step.wait)
		}
		h.clock.Advance(step.wait)
	}
	waitFor(t, func() bool { return h.state(fp).Phase == PhaseStopped })
	st := h.state(fp)
	if !st.StoppedSince.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("StoppedSince = %v, want %v", st.StoppedSince, start.Add(5*time.Second))
	}
	if !st.RedialUntil.IsZero() {
		t.Fatalf("stopped record RedialUntil = %v, want zero", st.RedialUntil)
	}
	dials := h.dialCount()
	h.clock.Advance(30 * time.Second)
	if got := h.dialCount(); got != dials {
		t.Fatalf("dial attempts after stopping = %d, want %d", got, dials)
	}

	again := h.clock.Now()
	h.l.Track(fp)
	waitFor(t, func() bool {
		st := h.state(fp)
		return st.Phase == PhaseBackoff && h.dialCount() > dials && st.NextDial.After(again)
	})
	st = h.state(fp)
	if !st.RedialUntil.Equal(again.Add(5 * time.Second)) {
		t.Fatalf("new window RedialUntil = %v, want %v", st.RedialUntil, again.Add(5*time.Second))
	}
	if !st.StoppedSince.IsZero() {
		t.Fatalf("StoppedSince after Track = %v, want zero", st.StoppedSince)
	}
}

func TestTrackConcurrentOperationsLeaveConsistentRecord(t *testing.T) {
	local := newDialHarness(t)
	remote := newDialHarness(t)
	localFP := local.peers.Fingerprint()
	remoteFP := remote.peers.Fingerprint()
	local.peers.Add(remoteFP, pairing.RoleAcceptor, "remote")
	local.start()
	addr := serveAcceptor(t, local)
	remote.peers.Add(localFP, pairing.RoleDialer, "local", addr)
	remote.start()
	remote.waitUp(t, localFP)
	local.waitUp(t, remoteFP)

	initialRemoteDials := remote.dialCount()
	stop := make(chan struct{})
	remoteDone := make(chan struct{})
	go func() {
		defer close(remoteDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			remote.l.Kick(localFP)
			time.Sleep(time.Millisecond)
		}
	}()

	var ops sync.WaitGroup
	startOps := func(fn func()) {
		ops.Add(1)
		go func() {
			defer ops.Done()
			for i := 0; i < 30; i++ {
				fn()
			}
		}()
	}
	startOps(func() { local.l.Track(remoteFP) })
	startOps(func() { local.l.Drop(remoteFP) })
	startOps(func() {
		local.l.Kick(remoteFP)
		local.l.KickRelay("relay.example:17444")
	})
	ops.Wait()
	waitFor(t, func() bool { return remote.dialCount() > initialRemoteDials })
	close(stop)
	<-remoteDone

	local.l.mu.Lock()
	if len(local.l.records) > 1 {
		local.l.mu.Unlock()
		t.Fatalf("records after the race = %d, want at most 1", len(local.l.records))
	}
	if rec := local.l.records[remoteFP]; rec != nil {
		if rec.fp != remoteFP || rec.role != pairing.RoleAcceptor {
			local.l.mu.Unlock()
			t.Fatalf("record after the race = %+v, want acceptor record of %s", rec, remoteFP)
		}
		switch rec.phase {
		case PhaseWaiting, PhaseHandshaking, PhaseEstablished:
		default:
			local.l.mu.Unlock()
			t.Fatalf("record phase after the race = %v, want waiting, handshaking or established", rec.phase)
		}
		if (rec.conn != nil) != (rec.phase == PhaseEstablished) {
			local.l.mu.Unlock()
			t.Fatalf("record phase %v with conn %v is inconsistent", rec.phase, rec.conn != nil)
		}
	}
	local.l.mu.Unlock()

	closed := make(chan struct{})
	go func() {
		local.l.Close()
		remote.l.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(eventTimeout):
		t.Fatal("Close did not return after the race")
	}
	local.waitWorkers(t)
	remote.waitWorkers(t)
}

func TestTrackRacesClose(t *testing.T) {
	h := newDialHarness(t)
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.start()
	h.waitState(t, fp, "backoff before the race", func(st LinkState) bool {
		return st.Phase == PhaseBackoff
	})

	var ops sync.WaitGroup
	for i := 0; i < 4; i++ {
		ops.Add(1)
		go func() {
			defer ops.Done()
			for j := 0; j < 20; j++ {
				h.l.Track(fp)
			}
		}()
	}
	closed := make(chan struct{})
	go func() {
		h.l.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(eventTimeout):
		t.Fatal("Close did not return while Track ran")
	}
	ops.Wait()

	st := h.state(fp)
	if st.Phase != PhaseNone && st.Role != pairing.RoleDialer {
		t.Fatalf("state after Close = %+v, want none or a dialer record", st)
	}
	h.waitWorkers(t)
}

// TestTrackStoppedDialerStartsWindowWithUnchangedWaits checks that Track on a
// stopped dialer begins a new no-grace window whose first round is immediate
// and whose wait starts at link.reconnect_min.
func TestTrackStoppedDialerStartsWindowWithUnchangedWaits(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(2 * time.Second)
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.start()
	h.waitDialCount(t, 1)
	h.clock.Advance(time.Second)
	h.waitDialCount(t, 2)
	h.clock.Advance(time.Second)
	st := h.waitState(t, fp, "stopped after Start", func(st LinkState) bool {
		return st.Phase == PhaseStopped
	})
	if !st.StoppedSince.Equal(h.clock.Now()) {
		t.Fatalf("StoppedSince = %v, want now %v", st.StoppedSince, h.clock.Now())
	}
	before := h.dialCount()

	now := h.clock.Now()
	h.l.Track(fp)
	h.waitDialCount(t, before+1)
	st = h.waitState(t, fp, "backoff after Track", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(now.Add(time.Second))
	})
	if !st.RedialUntil.Equal(now.Add(2 * time.Second)) {
		t.Fatalf("RedialUntil after Track = %v, want %v", st.RedialUntil, now.Add(2*time.Second))
	}
	h.l.mu.Lock()
	rec := h.l.records[fp]
	if rec == nil || rec.startupTest || !rec.graceUntil.IsZero() || rec.interrupted {
		h.l.mu.Unlock()
		t.Fatalf("new Track record has startup test or grace state")
	}
	h.l.mu.Unlock()
	h.clock.Advance(time.Second)
	h.waitDialCount(t, before+2)
	h.clock.Advance(time.Second)
	st = h.waitState(t, fp, "stopped after the Track window", func(st LinkState) bool {
		return st.Phase == PhaseStopped
	})
	if !st.StoppedSince.Equal(now.Add(2 * time.Second)) {
		t.Fatalf("StoppedSince after Track = %v, want %v", st.StoppedSince, now.Add(2*time.Second))
	}
}

// TestTrackRejectedDialerStartsWindowWithUnchangedWaits checks that Track on a
// rejected dialer clears the rejected state and dials at once with waits from
// link.reconnect_min.
func TestTrackRejectedDialerStartsWindowWithUnchangedWaits(t *testing.T) {
	server := newDialHarness(t)
	addr := serveAcceptorWith(t, server, func(c *conn, _ *trackedConn) {
		if _, err := c.recv(context.Background()); err != nil {
			return
		}
		if err := c.sendDirect(context.Background(), encodeReject(linkpb.RejectReason_REJECT_REASON_NOT_A_PEER)); err != nil {
			return
		}
		<-c.done()
	})
	h := newDialHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetRedialFor(2 * time.Second)
	server.peers.Add(h.peers.Fingerprint(), pairing.RoleAcceptor, "dialer")
	fp := server.peers.Fingerprint()
	h.peers.Add(fp, pairing.RoleDialer, "peer", addr)
	h.start()
	h.waitState(t, fp, "rejected after Start", func(st LinkState) bool {
		return st.Phase == PhaseRejected && st.LastFailure == FailNotAPeer
	})
	h.waitWorkers(t)
	h.peers.SetCandidates(fp, []string{unreachableAddr}, nil, "")
	before := h.dialCount()

	now := h.clock.Now()
	h.l.Track(fp)
	h.waitDialCount(t, before+1)
	st := h.waitState(t, fp, "backoff after Track", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(now.Add(time.Second))
	})
	if st.LastFailure == FailNotAPeer {
		t.Fatalf("LastFailure after Track = %v, want the rejected failure cleared", st.LastFailure)
	}
	h.clock.Advance(time.Second)
	h.waitDialCount(t, before+2)
	h.clock.Advance(time.Second)
	st = h.waitState(t, fp, "stopped after the Track window", func(st LinkState) bool {
		return st.Phase == PhaseStopped
	})
	if !st.StoppedSince.Equal(now.Add(2 * time.Second)) {
		t.Fatalf("StoppedSince after Track = %v, want %v", st.StoppedSince, now.Add(2*time.Second))
	}
}

// TestTrackAcceptorDuringStartupRoundsMakesNoFurtherAttempt checks that Track
// on an acceptor record during its startup rounds dials nothing and ends the
// rounds.
func TestTrackAcceptorDuringStartupRoundsMakesNoFurtherAttempt(t *testing.T) {
	h := refusingHarness(t)
	SetTestKnobs(h.l, TestKnobs{Offset: zeroOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleAcceptor, "dialer", unreachableAddr)
	h.start()
	h.waitDialCount(t, 1)
	start := h.clock.Now()
	h.waitState(t, fp, "backoff after round 1", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.Equal(start.Add(30*time.Second))
	})

	h.l.Track(fp)
	st := h.waitState(t, fp, "waiting after Track", func(st LinkState) bool {
		return st.Phase == PhaseWaiting && st.NextDial.IsZero()
	})
	if st.Role != pairing.RoleAcceptor {
		t.Fatalf("role after Track = %v, want acceptor", st.Role)
	}
	h.clock.Advance(2 * time.Minute)
	h.clock.Advance(10 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if got := h.dialCount(); got != 1 {
		t.Fatalf("dial attempts after Track = %d, want 1", got)
	}
}

// TestTrackReplacingEstablishedDialerLinkRedialsAtReconnectCadence checks
// REQ-broker-pairing-018: replacing a connected dialer peer is a link loss, so
// the first attempt follows after only an offset and each later wait during
// link.reconnect_grace is link.reconnect_min plus its offset.
func TestTrackReplacingEstablishedDialerLinkRedialsAtReconnectCadence(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := raw.Addr().String()
	serveAcceptorOn(t, acceptor, raw, nil)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	dialer.settings.SetReconnect(time.Second, 10*time.Second)
	dialer.settings.SetReconnectGrace(20 * time.Second)
	dialer.settings.SetRedialFor(time.Minute)
	halfOffset := func(bound time.Duration) time.Duration { return bound / 2 }
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	dialer.start()
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	if err := raw.Close(); err != nil {
		t.Fatalf("closing the listener: %v", err)
	}

	start := dialer.clock.Now()
	before := dialer.dialCount()
	dialer.l.Track(acceptorFP)

	st := dialer.waitState(t, acceptorFP, "first wait after Track", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(start)
	})
	if got := st.NextDial.Sub(start); got != 250*time.Millisecond {
		t.Fatalf("first wait after Track = %v, want %v", got, 250*time.Millisecond)
	}
	if !st.RedialUntil.Equal(start.Add(time.Minute)) {
		t.Fatalf("RedialUntil after Track = %v, want %v", st.RedialUntil, start.Add(time.Minute))
	}
	dialer.clock.Advance(250 * time.Millisecond)
	dialer.waitDialCount(t, before+1)

	for i := 0; i < 2; i++ {
		now := dialer.clock.Now()
		st = dialer.waitState(t, acceptorFP, "backoff in the grace period", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.After(now)
		})
		if got := st.NextDial.Sub(now); got != 1250*time.Millisecond {
			t.Fatalf("wait %d in the grace period after Track = %v, want %v", i+1, got, 1250*time.Millisecond)
		}
		before := dialer.dialCount()
		dialer.clock.Advance(1250 * time.Millisecond)
		dialer.waitDialCount(t, before+1)
	}
}

// TestTrackRetryKeepsEstablishedLinkLoss checks that a second record created
// between Track's dropPeer and its rebuild cannot turn the established link it
// closed into the card window when Track retries.
func TestTrackRetryKeepsEstablishedLinkLoss(t *testing.T) {
	dialer := newDialHarness(t)
	acceptor := newDialHarness(t)
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := raw.Addr().String()
	serveAcceptorOn(t, acceptor, raw, nil)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", addr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	dialer.settings.SetReconnect(time.Second, 10*time.Second)
	dialer.settings.SetReconnectGrace(20 * time.Second)
	dialer.settings.SetRedialFor(time.Minute)
	halfOffset := func(bound time.Duration) time.Duration { return bound / 2 }
	SetTestKnobs(dialer.l, TestKnobs{Offset: halfOffset})
	dialer.start()
	dialer.waitUp(t, acceptorFP)
	acceptor.waitUp(t, dialerFP)
	if err := raw.Close(); err != nil {
		t.Fatalf("closing the listener: %v", err)
	}

	var injected atomic.Bool
	dialer.peers.SetRoleHook(func(fp pairing.Fingerprint) {
		if fp == acceptorFP && injected.CompareAndSwap(false, true) {
			dialer.l.Track(acceptorFP)
		}
	})
	start := dialer.clock.Now()
	dialer.l.Track(acceptorFP)

	st := dialer.waitState(t, acceptorFP, "first wait after retried Track", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(start)
	})
	if got := st.NextDial.Sub(start); got != 250*time.Millisecond {
		t.Fatalf("first wait after retried Track = %v, want %v", got, 250*time.Millisecond)
	}
}

// TestTrackReplacingHeldRelayedLossRedialsAtReconnectCadence checks that a
// relayed link whose interruption a direct probe holds still counts as
// established when Track replaces its peer, so the new window is a link-loss
// window.
func TestTrackReplacingHeldRelayedLossRedialsAtReconnectCadence(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	acceptorFP := acceptor.peers.Fingerprint()
	dialer.settings.SetDirectProbeInterval(time.Minute)
	dialer.settings.SetReconnect(time.Second, 10*time.Second)
	dialer.settings.SetReconnectGrace(20 * time.Second)
	dialer.settings.SetRedialFor(time.Minute)
	halfOffset := func(bound time.Duration) time.Duration { return bound / 2 }
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")
	_, unblockAcceptor := blockAcceptorInstall(acceptor)
	defer unblockAcceptor()

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProbe := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseProbe()
	SetTestKnobs(dialer.Link, TestKnobs{
		Offset: halfOffset,
		BeforeProbeInstall: func() {
			close(entered)
			<-release
		},
	})
	dialer.clock.Advance(time.Minute)
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the probe never reached its install")
	}
	dialer.peers.SetCandidates(acceptorFP, []string{unreachableAddr}, nil, "")
	relays.SetDialError(testRelayOne, errors.New("relay unavailable"))
	closeRelayedConn(t, dialer, acceptorFP)
	if st := dialer.State(acceptorFP); st.Phase != PhaseEstablished || st.Via != testRelayOne {
		t.Fatalf("state while the replacement holds the loss = %+v, want the relayed link", st)
	}

	start := dialer.clock.Now()
	dialer.Track(acceptorFP)
	st := dialer.waitState(t, acceptorFP, "first wait after Track over a held relayed loss", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(start)
	})
	releaseProbe()
	if got := st.NextDial.Sub(start); got != 250*time.Millisecond {
		t.Fatalf("first wait after Track = %v, want %v", got, 250*time.Millisecond)
	}
	waitFor(t, func() bool { return len(dialer.eventSnapshot()) >= 2 })
	evs := dialer.eventSnapshot()
	if len(evs) != 2 || !evs[0].up || evs[1].up {
		t.Fatalf("dialer events = %+v, want up then down once", evs)
	}
}

// TestTrackPeerWithoutEstablishedLinkKeepsCardWindow checks that Track on a
// dialer whose link was never established keeps the card window: the first
// round starts at once and later waits double from link.reconnect_min with no
// reconnect grace period.
func TestTrackPeerWithoutEstablishedLinkKeepsCardWindow(t *testing.T) {
	h := newDialHarness(t)
	h.settings.SetReconnect(time.Second, 10*time.Second)
	h.settings.SetReconnectGrace(20 * time.Second)
	h.settings.SetRedialFor(5 * time.Second)
	halfOffset := func(bound time.Duration) time.Duration { return bound / 2 }
	SetTestKnobs(h.l, TestKnobs{Offset: halfOffset})
	fp := linktest.NewIdentity(t).Fingerprint
	h.peers.Add(fp, pairing.RoleDialer, "peer", unreachableAddr)
	h.start()
	h.waitDialCount(t, 1)
	h.waitState(t, fp, "backoff before Track", func(st LinkState) bool {
		return st.Phase == PhaseBackoff && st.NextDial.After(h.clock.Now())
	})
	before := h.dialCount()
	h.l.Track(fp)

	h.waitDialCount(t, before+1)
	for i, want := range []time.Duration{1250 * time.Millisecond, 2500 * time.Millisecond} {
		st := h.waitState(t, fp, "backoff after the card window round", func(st LinkState) bool {
			return st.Phase == PhaseBackoff && st.NextDial.After(h.clock.Now())
		})
		if got := st.NextDial.Sub(h.clock.Now()); got != want {
			t.Fatalf("wait %d after Track = %v, want %v", i+1, got, want)
		}
		before := h.dialCount()
		h.clock.Advance(want)
		h.waitDialCount(t, before+1)
	}
}
