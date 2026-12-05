package broker

import (
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

const (
	testReconnectGrace = 2 * time.Minute
	testReconnectMin   = time.Second

	reachStartupText        = "no link has been established since this Broker started"
	reachConnectionLostText = "the connection was lost"
	reachNotAPeerText       = "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect"
	reachRoleMismatchText   = "both Brokers consider themselves the dialer for this pair; pair again to fix the roles"
	reachVersionText        = "link protocol version incompatible with this peer; upgrade the older Broker"
)

func reachabilityTestPeer(role pairing.Role) pairing.Peer {
	return pairing.Peer{Fingerprint: fp(2), Alias: "hostB", Role: role}
}

func newReachabilityRig(t *testing.T, peers ...pairing.Peer) (*reachabilityTracker, *fakePairing, *fakeLinkEvents, *fakeRoster, *fakeClock) {
	t.Helper()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	p := &fakePairing{peers: peers}
	link := newFakeLinkEvents()
	roster := newFakeRoster()
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      p,
		Link:         link,
		Roster:       roster,
		Clock:        clock,
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	return tr, p, link, roster, clock
}

// reachLinkStatusHook calls hook inside Status before returning the stored
// status, so a test can land a link event between a tracker method's status read
// and its next lock.
type reachLinkStatusHook struct {
	*fakeLinkEvents
	hook func()
}

func (l *reachLinkStatusHook) Status(peer peerID) PeerLinkStatus {
	if l.hook != nil {
		l.hook()
	}
	return l.fakeLinkEvents.Status(peer)
}

func newReachabilityHookRig(t *testing.T, peer pairing.Peer, link *reachLinkStatusHook) (*reachabilityTracker, *fakePairing, *fakeClock) {
	t.Helper()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	p := &fakePairing{peers: []pairing.Peer{peer}}
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      p,
		Link:         link,
		Roster:       newFakeRoster(),
		Clock:        clock,
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	return tr, p, clock
}

func requireReach(t *testing.T, tr *reachabilityTracker, peer peerID, want Reachability) {
	t.Helper()
	got, ok := tr.Reachability(peer)
	if !ok {
		t.Fatalf("Reachability(%v) reported not a peer, want %+v", peer, want)
	}
	if got.State != want.State || !got.Since.Equal(want.Since) || got.Reason != want.Reason || got.Refused != want.Refused {
		t.Fatalf("Reachability(%v) = %+v, want %+v", peer, got, want)
	}
}

func reachabilityGen(t *testing.T, tr *reachabilityTracker, peer peerID) uint64 {
	t.Helper()
	tr.mu.Lock()
	defer tr.mu.Unlock()
	r := tr.records[peer]
	if r == nil {
		t.Fatalf("no record for %v", peer)
	}
	return r.gen
}

func addPeer(p *fakePairing, peer pairing.Peer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.peers = append(p.peers, peer)
}

func removePeer(p *fakePairing, peer peerID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	kept := p.peers[:0]
	for _, existing := range p.peers {
		if existing.Fingerprint != peer {
			kept = append(kept, existing)
		}
	}
	p.peers = kept
}

// TestReachabilityStartupRecordsUnreachable checks that every paired peer starts
// unreachable since the tracker started, and a non-peer has no record.
func TestReachabilityStartupRecordsUnreachable(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, _, _, clock := newReachabilityRig(t, peer)

	requireReach(t, tr, peer.Fingerprint, Reachability{
		State:  ReachUnreachable,
		Since:  clock.Now(),
		Reason: reachStartupText,
	})
	if _, ok := tr.Reachability(fp(9)); ok {
		t.Fatal("a non-peer has a reachability record")
	}
}

// TestReachabilityFailureReportReplacesStartupReason checks that a failure report
// replaces the startup reason without changing when the state began.
func TestReachabilityFailureReportReplacesStartupReason(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, link, _, clock := newReachabilityRig(t, peer)
	start := clock.Now()
	clock.Advance(10 * time.Second)

	link.Report(peer.Fingerprint, PeerFailureReport{Failure: FailureUnreachable})

	requireReach(t, tr, peer.Fingerprint, Reachability{
		State:  ReachUnreachable,
		Since:  start,
		Reason: "none of its addresses could be reached",
	})
}

// TestReachabilityUpMakesConnected checks that an up event makes the record
// connected, with no time and no timer.
func TestReachabilityUpMakesConnected(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, link, _, clock := newReachabilityRig(t, peer)

	link.Up(peer.Fingerprint)

	requireReach(t, tr, peer.Fingerprint, Reachability{State: ReachConnected})
	if n := clock.pendingTimers(); n != 0 {
		t.Fatalf("pending timers = %d, want 0 after up", n)
	}
}

// TestReachabilityDownMakesReconnecting checks that a down event makes a
// connected record reconnecting since the event with the teardown reason.
func TestReachabilityDownMakesReconnecting(t *testing.T) {
	tests := []struct {
		name   string
		status PeerLinkStatus
		want   string
	}{
		{name: "connection lost", status: PeerLinkStatus{Phase: LinkBackoff, Failure: FailureConnectionLost}, want: reachConnectionLostText},
		{name: "no failure reported", status: PeerLinkStatus{Phase: LinkBackoff}, want: reachConnectionLostText},
		{name: "unreachable", status: PeerLinkStatus{Phase: LinkBackoff, Failure: FailureUnreachable}, want: "none of its addresses could be reached"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			peer := reachabilityTestPeer(pairing.RoleDialer)
			tr, _, link, _, clock := newReachabilityRig(t, peer)
			link.Up(peer.Fingerprint)
			clock.Advance(5 * time.Second)
			link.SetStatus(peer.Fingerprint, tt.status)

			link.Down(peer.Fingerprint)

			requireReach(t, tr, peer.Fingerprint, Reachability{
				State:  ReachReconnecting,
				Since:  clock.Now(),
				Reason: tt.want,
			})
			if n := clock.pendingTimers(); n != 1 {
				t.Fatalf("pending timers = %d, want the grace timer", n)
			}
		})
	}
}

// TestReachabilityGraceExpiryMakesUnreachable checks that the grace timer makes
// the record unreachable and discards the retained roster once.
func TestReachabilityGraceExpiryMakesUnreachable(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, link, roster, clock := newReachabilityRig(t, peer)
	link.Up(peer.Fingerprint)
	link.Down(peer.Fingerprint)
	down := clock.Now()

	clock.Advance(testReconnectGrace)

	requireReach(t, tr, peer.Fingerprint, Reachability{
		State:  ReachUnreachable,
		Since:  down.Add(testReconnectGrace),
		Reason: reachConnectionLostText,
	})
	if got := roster.Discards(); len(got) != 1 || got[0] != peer.Fingerprint {
		t.Fatalf("discards = %v, want one for %v", got, peer.Fingerprint)
	}

	clock.Advance(testReconnectGrace)
	if got := roster.Discards(); len(got) != 1 {
		t.Fatalf("discards after a later advance = %v, want still one", got)
	}
}

// TestReachabilityStaleTimerIgnored checks that a grace callback of an earlier
// generation does nothing.
func TestReachabilityStaleTimerIgnored(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, link, _, clock := newReachabilityRig(t, peer)
	link.Up(peer.Fingerprint)
	link.Down(peer.Fingerprint)
	stale := reachabilityGen(t, tr, peer.Fingerprint)
	link.Up(peer.Fingerprint)
	clock.Advance(10 * time.Second)
	link.Down(peer.Fingerprint)

	tr.graceExpired(peer.Fingerprint, stale)

	requireReach(t, tr, peer.Fingerprint, Reachability{
		State:  ReachReconnecting,
		Since:  clock.Now(),
		Reason: reachConnectionLostText,
	})
	clock.Advance(testReconnectGrace)
	if got, _ := tr.Reachability(peer.Fingerprint); got.State != ReachUnreachable {
		t.Fatalf("state after the live timer = %v, want unreachable", got.State)
	}
}

// TestReachabilityDirectProbeReplacement checks that a down followed by an up
// leaves the record connected with no timer.
func TestReachabilityDirectProbeReplacement(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, link, _, clock := newReachabilityRig(t, peer)
	link.Up(peer.Fingerprint)
	link.Down(peer.Fingerprint)
	link.Up(peer.Fingerprint)

	requireReach(t, tr, peer.Fingerprint, Reachability{State: ReachConnected})
	if n := clock.pendingTimers(); n != 0 {
		t.Fatalf("pending timers = %d, want 0", n)
	}
	clock.Advance(testReconnectGrace)
	requireReach(t, tr, peer.Fingerprint, Reachability{State: ReachConnected})
}

// TestReachabilityRefusals checks that a refusal report makes the record
// unreachable at once, refused, with the right text.
func TestReachabilityRefusals(t *testing.T) {
	tests := []struct {
		name   string
		status PeerLinkStatus
		report PeerFailureReport
		want   string
	}{
		{
			name:   "not a peer",
			report: PeerFailureReport{Failure: FailureNotAPeer},
			want:   reachNotAPeerText,
		},
		{
			name:   "role mismatch",
			report: PeerFailureReport{Failure: FailureRoleMismatch},
			want:   reachRoleMismatchText,
		},
		{
			name:   "version incompatible with a known version",
			status: PeerLinkStatus{Failure: FailureVersionIncompatible, Detail: "peer speaks link protocol version 2"},
			report: PeerFailureReport{Failure: FailureVersionIncompatible},
			want:   reachVersionText + ": peer speaks link protocol version 2",
		},
		{
			name:   "version incompatible without a known version",
			report: PeerFailureReport{Failure: FailureVersionIncompatible},
			want:   reachVersionText,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			peer := reachabilityTestPeer(pairing.RoleDialer)
			tr, _, link, roster, clock := newReachabilityRig(t, peer)
			link.SetStatus(peer.Fingerprint, tt.status)
			clock.Advance(3 * time.Second)

			link.Report(peer.Fingerprint, tt.report)

			requireReach(t, tr, peer.Fingerprint, Reachability{
				State:   ReachUnreachable,
				Since:   clock.Now(),
				Reason:  tt.want,
				Refused: true,
			})
			if got := roster.Discards(); len(got) != 1 {
				t.Fatalf("discards = %v, want one", got)
			}
		})
	}
}

// TestReachabilityRelayFailureReason checks that a report's relay failure sets
// the reason without changing a reconnecting record's state or time.
func TestReachabilityRelayFailureReason(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, link, _, clock := newReachabilityRig(t, peer)
	link.Up(peer.Fingerprint)
	link.Down(peer.Fingerprint)
	down := clock.Now()

	link.Report(peer.Fingerprint, PeerFailureReport{
		Failure:      FailureUnreachable,
		RelayFailure: RelayFailure{Reason: RelayFailureUserLimit, Relay: "r.example:17444"},
	})

	requireReach(t, tr, peer.Fingerprint, Reachability{
		State:  ReachReconnecting,
		Since:  down,
		Reason: "relay r.example:17444 refused: this relay user exceeded a limit",
	})
	if n := clock.pendingTimers(); n != 1 {
		t.Fatalf("pending timers = %d, want the grace timer still armed", n)
	}
}

// TestReachabilityNotRegisteredOnly checks that a NotRegisteredOnly report makes
// a reconnecting record unreachable at once.
func TestReachabilityNotRegisteredOnly(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, link, roster, clock := newReachabilityRig(t, peer)
	link.Up(peer.Fingerprint)
	link.Down(peer.Fingerprint)
	clock.Advance(5 * time.Second)

	link.Report(peer.Fingerprint, PeerFailureReport{NotRegisteredOnly: true})

	requireReach(t, tr, peer.Fingerprint, Reachability{
		State:  ReachUnreachable,
		Since:  clock.Now(),
		Reason: reachConnectionLostText,
	})
	if got := roster.Discards(); len(got) != 1 {
		t.Fatalf("discards = %v, want one", got)
	}
}

// TestReachabilityCommit checks that a committed pairing is connected when its
// link is established and otherwise reconnecting until the grace period ends.
func TestReachabilityCommit(t *testing.T) {
	t.Run("established", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleDialer)
		tr, _, link, _, _ := newReachabilityRig(t, peer)
		link.SetStatus(peer.Fingerprint, PeerLinkStatus{Phase: LinkEstablished})

		tr.PairingCommitted(peer)

		requireReach(t, tr, peer.Fingerprint, Reachability{State: ReachConnected})
	})

	t.Run("not established", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleDialer)
		tr, _, _, roster, clock := newReachabilityRig(t, peer)
		clock.Advance(7 * time.Second)

		tr.PairingCommitted(peer)

		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachReconnecting,
			Since:  clock.Now(),
			Reason: reachConnectionLostText,
		})
		clock.Advance(testReconnectGrace)
		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachUnreachable,
			Since:  clock.Now(),
			Reason: reachConnectionLostText,
		})
		if got := roster.Discards(); len(got) != 1 {
			t.Fatalf("discards = %v, want one", got)
		}
	})
}

// TestReachabilityCommitKeepsUpDuringStatus checks that an up event landing after
// PairingCommitted reads the link status and before it locks is not overwritten
// by the commit.
func TestReachabilityCommitKeepsUpDuringStatus(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	base := newFakeLinkEvents()
	base.SetStatus(peer.Fingerprint, PeerLinkStatus{Phase: LinkBackoff})
	link := &reachLinkStatusHook{fakeLinkEvents: base}
	tr, _, clock := newReachabilityHookRig(t, peer, link)
	link.hook = func() { base.Up(peer.Fingerprint) }

	tr.PairingCommitted(peer)

	requireReach(t, tr, peer.Fingerprint, Reachability{State: ReachConnected})
	if n := clock.pendingTimers(); n != 0 {
		t.Fatalf("pending timers = %d, want 0 after the up event won", n)
	}
	clock.Advance(testReconnectGrace)
	requireReach(t, tr, peer.Fingerprint, Reachability{State: ReachConnected})
}

// TestReachabilityCommitKeepsDownDuringStatus checks that a down event landing
// after PairingCommitted reads the link status and before it locks is not
// overwritten by the commit.
func TestReachabilityCommitKeepsDownDuringStatus(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	base := newFakeLinkEvents()
	base.SetStatus(peer.Fingerprint, PeerLinkStatus{Phase: LinkEstablished})
	link := &reachLinkStatusHook{fakeLinkEvents: base}
	tr, _, clock := newReachabilityHookRig(t, peer, link)
	base.Up(peer.Fingerprint)

	fired := false
	link.hook = func() {
		if fired {
			return
		}
		fired = true
		base.Down(peer.Fingerprint)
	}

	tr.PairingCommitted(peer)

	requireReach(t, tr, peer.Fingerprint, Reachability{
		State:  ReachReconnecting,
		Since:  clock.Now(),
		Reason: reachConnectionLostText,
	})
	clock.Advance(testReconnectGrace)
	requireReach(t, tr, peer.Fingerprint, Reachability{
		State:  ReachUnreachable,
		Since:  clock.Now(),
		Reason: reachConnectionLostText,
	})
}

// TestReachabilityDownAfterUnpairLeavesNoRecord checks that a down event whose
// peer is unpaired between its read and its lock does not rebuild a record.
func TestReachabilityDownAfterUnpairLeavesNoRecord(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	base := newFakeLinkEvents()
	base.SetStatus(peer.Fingerprint, PeerLinkStatus{Phase: LinkBackoff, Failure: FailureConnectionLost})
	link := &reachLinkStatusHook{fakeLinkEvents: base}
	tr, p, _ := newReachabilityHookRig(t, peer, link)
	base.Up(peer.Fingerprint)

	fired := false
	link.hook = func() {
		if fired {
			return
		}
		fired = true
		removePeer(p, peer.Fingerprint)
		tr.PairingUnpaired(peer.Fingerprint)
	}

	base.Down(peer.Fingerprint)

	if _, ok := tr.Reachability(peer.Fingerprint); ok {
		t.Fatal("an unpaired peer got a reachability record from a late down event")
	}
}

// TestReachabilityReadAfterUnpairLeavesNoRecord checks that a read whose peer is
// unpaired between its status read and its lock does not commit a record.
func TestReachabilityReadAfterUnpairLeavesNoRecord(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleAcceptor)
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	p := &fakePairing{}
	link := &reachLinkStatusHook{fakeLinkEvents: newFakeLinkEvents()}
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      p,
		Link:         link,
		Roster:       newFakeRoster(),
		Clock:        clock,
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	// Add the peer after the tracker started, so it has no record yet: the read
	// below takes the path that commits one.
	addPeer(p, peer)

	fired := false
	link.hook = func() {
		if fired {
			return
		}
		fired = true
		removePeer(p, peer.Fingerprint)
		tr.PairingUnpaired(peer.Fingerprint)
	}

	if _, ok := tr.Reachability(peer.Fingerprint); ok {
		t.Fatal("an unpaired peer got a reachability record from a late read")
	}
	tr.mu.Lock()
	_, has := tr.records[peer.Fingerprint]
	tr.mu.Unlock()
	if has {
		t.Fatal("an unpaired peer still has a reachability record after a late read")
	}
}

// TestReachabilityPeerMetWithoutRecord checks that a peer with no record, as on
// the accepting side, gets the committed-peer record when first met.
func TestReachabilityPeerMetWithoutRecord(t *testing.T) {
	t.Run("read finds an established link", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleAcceptor)
		tr, p, link, _, _ := newReachabilityRig(t)
		addPeer(p, peer)
		link.SetStatus(peer.Fingerprint, PeerLinkStatus{Phase: LinkEstablished})

		requireReach(t, tr, peer.Fingerprint, Reachability{State: ReachConnected})
	})

	t.Run("up event", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleAcceptor)
		tr, p, link, _, _ := newReachabilityRig(t)
		addPeer(p, peer)

		link.Up(peer.Fingerprint)

		requireReach(t, tr, peer.Fingerprint, Reachability{State: ReachConnected})
	})

	t.Run("read finds no link", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleAcceptor)
		tr, p, _, _, clock := newReachabilityRig(t)
		addPeer(p, peer)

		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachReconnecting,
			Since:  clock.Now(),
			Reason: reachConnectionLostText,
		})
	})
}

// TestReachabilityUnpair checks that unpairing deletes the record, stops its
// timer, discards the retained roster and ends the waits.
func TestReachabilityUnpair(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, p, link, roster, clock := newReachabilityRig(t, peer)
	link.Up(peer.Fingerprint)
	link.Down(peer.Fingerprint)
	wait := tr.Unreachable(peer.Fingerprint)

	removePeer(p, peer.Fingerprint)
	tr.PairingUnpaired(peer.Fingerprint)

	if _, ok := tr.Reachability(peer.Fingerprint); ok {
		t.Fatal("an unpaired peer still has a reachability record")
	}
	if n := clock.pendingTimers(); n != 0 {
		t.Fatalf("pending timers = %d, want 0", n)
	}
	if got := roster.Discards(); len(got) != 1 || got[0] != peer.Fingerprint {
		t.Fatalf("discards = %v, want one for %v", got, peer.Fingerprint)
	}
	select {
	case <-wait:
	default:
		t.Fatal("unpairing did not end the wait")
	}
}

// TestReachabilityPromptRedial checks the redial prompt's rate and the cases it
// must not kick.
func TestReachabilityPromptRedial(t *testing.T) {
	t.Run("dialer at most once per reconnect_min", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleDialer)
		tr, _, link, _, clock := newReachabilityRig(t, peer)

		tr.PromptRedial(peer.Fingerprint)
		tr.PromptRedial(peer.Fingerprint)
		if got := link.Kicks(); len(got) != 1 {
			t.Fatalf("kicks = %v, want one", got)
		}
		clock.Advance(testReconnectMin)
		tr.PromptRedial(peer.Fingerprint)
		if got := link.Kicks(); len(got) != 2 {
			t.Fatalf("kicks after the interval = %v, want two", got)
		}
	})

	t.Run("acceptor never", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleAcceptor)
		tr, _, link, _, _ := newReachabilityRig(t, peer)
		tr.PromptRedial(peer.Fingerprint)
		if got := link.Kicks(); len(got) != 0 {
			t.Fatalf("kicks = %v, want none for an acceptor", got)
		}
	})

	t.Run("refused record never", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleDialer)
		tr, _, link, _, _ := newReachabilityRig(t, peer)
		link.Report(peer.Fingerprint, PeerFailureReport{Failure: FailureNotAPeer})
		tr.PromptRedial(peer.Fingerprint)
		if got := link.Kicks(); len(got) != 0 {
			t.Fatalf("kicks = %v, want none for a refused record", got)
		}
	})
}

// TestReachabilityConcurrentEventsAndReads runs events, reads and prompts at once
// to check the tracker's locking.
func TestReachabilityConcurrentEventsAndReads(t *testing.T) {
	peer := reachabilityTestPeer(pairing.RoleDialer)
	tr, _, link, _, clock := newReachabilityRig(t, peer)

	var wg sync.WaitGroup
	const rounds = 50
	for i := 0; i < rounds; i++ {
		wg.Add(4)
		go func() {
			defer wg.Done()
			link.Up(peer.Fingerprint)
		}()
		go func() {
			defer wg.Done()
			link.Down(peer.Fingerprint)
		}()
		go func() {
			defer wg.Done()
			link.Report(peer.Fingerprint, PeerFailureReport{Failure: FailureUnreachable})
		}()
		go func() {
			defer wg.Done()
			_, _ = tr.Reachability(peer.Fingerprint)
			tr.PromptRedial(peer.Fingerprint)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			clock.Advance(testReconnectMin)
		}
	}()
	wg.Wait()

	got, ok := tr.Reachability(peer.Fingerprint)
	if !ok {
		t.Fatal("the concurrent run lost the peer's record")
	}
	switch got.State {
	case ReachConnected, ReachReconnecting, ReachUnreachable:
	default:
		t.Fatalf("state = %v, want one of the three states", got.State)
	}
}
