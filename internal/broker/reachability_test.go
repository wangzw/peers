package broker

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	testReconnectGrace = 2 * time.Minute
	testReconnectMin   = time.Second

	reachStartupText        = "no link has been established since this Broker started"
	reachConnectionLostText = "the connection was lost"
	reachNotAPeerText       = "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect"
	reachRoleMismatchText   = "both Brokers consider themselves the dialer for this pair; pair again to fix the roles"
	reachBothAcceptorsText  = "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles"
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
			name:   "both acceptors",
			report: PeerFailureReport{Failure: FailureBothAcceptors},
			want:   reachBothAcceptorsText,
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

// TestReachabilityAcceptorFailureReportInListBrokers checks that an acceptor's
// failure report gives the peer its reason in ListBrokers, for the both
// acceptors refusal and for a relay failure.
func TestReachabilityAcceptorFailureReportInListBrokers(t *testing.T) {
	relay := RelayFailure{Reason: RelayFailureUserLimit, Relay: "r.example:17444"}
	tests := []struct {
		name   string
		status PeerLinkStatus
		report PeerFailureReport
		want   string
	}{
		{
			name:   "both acceptors",
			status: PeerLinkStatus{Phase: LinkBackoff, Failure: FailureBothAcceptors},
			report: PeerFailureReport{Failure: FailureBothAcceptors},
			want:   reachBothAcceptorsText,
		},
		{
			name:   "relay failure",
			status: PeerLinkStatus{Phase: LinkBackoff, Failure: FailureUnreachable, RelayFailure: relay},
			report: PeerFailureReport{Failure: FailureUnreachable, RelayFailure: relay},
			want:   "relay r.example:17444 refused: this relay user exceeded a limit",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			peer := reachabilityTestPeer(pairing.RoleAcceptor)
			tr, p, link, _, clock := newReachabilityRig(t, peer)
			link.SetStatus(peer.Fingerprint, tc.status)
			links := &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{
				peer.Fingerprint: tc.status,
			}}
			tb := newTestBroker(t, withPeers(p, links), func(d *Deps) { d.Reachability = tr })
			clock.Advance(3 * time.Second)
			link.Report(peer.Fingerprint, tc.report)

			resp, err := tb.client.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
			if err != nil {
				t.Fatalf("ListBrokers: %v", err)
			}
			info := brokerInfosByAlias(t, resp.GetBrokers())[peer.Alias]
			if info == nil {
				t.Fatalf("%s is missing from ListBrokers", peer.Alias)
			}
			if got := info.GetStatusDetail(); got != tc.want {
				t.Fatalf("status_detail = %q, want %q", got, tc.want)
			}
		})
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

	t.Run("stopped record never", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleDialer)
		tr, _, link, _, _ := newReachabilityRig(t, peer)
		link.SetStatus(peer.Fingerprint, PeerLinkStatus{Phase: LinkStopped})
		tr.PromptRedial(peer.Fingerprint)
		if got := link.Kicks(); len(got) != 0 {
			t.Fatalf("kicks = %v, want none for a stopped record", got)
		}
	})
}

// removalCall is one call of the tracker's removal callback.
type removalCall struct {
	fp       pairing.Fingerprint
	pairedAt time.Time
}

// removalRecorder collects the tracker's removal callbacks.
type removalRecorder struct {
	mu    sync.Mutex
	calls []removalCall
}

func (r *removalRecorder) remove(fp pairing.Fingerprint, pairedAt time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, removalCall{fp: fp, pairedAt: pairedAt})
}

func (r *removalRecorder) recorded() []removalCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]removalCall(nil), r.calls...)
}

// ephemeralRig is a tracker wired for the ephemeral removal tests.
type ephemeralRig struct {
	tr      *reachabilityTracker
	pairing *fakePairing
	link    *fakeLinkEvents
	roster  *fakeRoster
	clock   *fakeClock
	removal *removalRecorder
}

func newEphemeralRig(t *testing.T, grace func() time.Duration, peers ...pairing.Peer) *ephemeralRig {
	t.Helper()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	p := &fakePairing{peers: peers}
	link := newFakeLinkEvents()
	roster := newFakeRoster()
	removal := &removalRecorder{}
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:         p,
		Link:            link,
		Roster:          roster,
		Clock:           clock,
		Grace:           grace,
		ReconnectMin:    func() time.Duration { return testReconnectMin },
		removeEphemeral: removal.remove,
	})
	return &ephemeralRig{tr: tr, pairing: p, link: link, roster: roster, clock: clock, removal: removal}
}

// ephemeralTestPeer returns an ephemeral peer paired at pairedAt.
func ephemeralTestPeer(pairedAt time.Time) pairing.Peer {
	return pairing.Peer{
		Fingerprint: fp(2),
		Alias:       "hostB",
		Role:        pairing.RoleDialer,
		PairedAt:    pairedAt,
		Ephemeral:   true,
	}
}

// replacePeer replaces the fake's entry for peer's fingerprint.
func replacePeer(p *fakePairing, peer pairing.Peer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.peers {
		if p.peers[i].Fingerprint == peer.Fingerprint {
			p.peers[i] = peer
			return
		}
	}
	p.peers = append(p.peers, peer)
}

// TestReachabilityEphemeralRemovalAfterGrace checks that a downed ephemeral
// peer's removal callback runs once, one grace period later, with the peer's
// fingerprint and pairing time.
func TestReachabilityEphemeralRemovalAfterGrace(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	peer := ephemeralTestPeer(pairedAt)
	rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
	rig.link.Up(peer.Fingerprint)
	rig.link.Down(peer.Fingerprint)

	rig.clock.Advance(testReconnectGrace - time.Second)
	if got := rig.removal.recorded(); len(got) != 0 {
		t.Fatalf("removal calls before the grace = %v, want none", got)
	}
	rig.clock.Advance(time.Second)

	got := rig.removal.recorded()
	if len(got) != 1 || got[0].fp != peer.Fingerprint || !got[0].pairedAt.Equal(pairedAt) {
		t.Fatalf("removal calls = %v, want one for %v at %v", got, peer.Fingerprint, pairedAt)
	}
	if n := rig.clock.pendingTimers(); n != 0 {
		t.Fatalf("pending timers = %d, want none after the removal", n)
	}
}

// TestReachabilityEphemeralUpCancelsRemoval checks that an up event before the
// grace cancels the removal.
func TestReachabilityEphemeralUpCancelsRemoval(t *testing.T) {
	peer := ephemeralTestPeer(time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC))
	rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
	rig.link.Up(peer.Fingerprint)
	rig.link.Down(peer.Fingerprint)
	rig.link.Up(peer.Fingerprint)

	rig.clock.Advance(testReconnectGrace)

	if got := rig.removal.recorded(); len(got) != 0 {
		t.Fatalf("removal calls = %v, want none after an up", got)
	}
}

// TestReachabilityEphemeralRemovalSurvivesUnreachable checks that a report that
// makes the record unreachable before the grace does not cancel the removal.
func TestReachabilityEphemeralRemovalSurvivesUnreachable(t *testing.T) {
	tests := []struct {
		name   string
		report PeerFailureReport
	}{
		{name: "not a peer", report: PeerFailureReport{Failure: FailureNotAPeer}},
		{name: "not registered", report: PeerFailureReport{NotRegisteredOnly: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			peer := ephemeralTestPeer(time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC))
			rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
			rig.link.Up(peer.Fingerprint)
			rig.link.Down(peer.Fingerprint)

			rig.link.Report(peer.Fingerprint, tt.report)

			rig.clock.Advance(testReconnectGrace)
			if got := rig.removal.recorded(); len(got) != 1 {
				t.Fatalf("removal calls = %v, want one after the grace", got)
			}
		})
	}
}

// TestReachabilityEphemeralRemovalTokenReplaced checks that a new commit or an
// unpairing makes an earlier removal firing do nothing.
func TestReachabilityEphemeralRemovalTokenReplaced(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	later := pairedAt.Add(time.Hour)

	t.Run("new commit with an established link", func(t *testing.T) {
		peer := ephemeralTestPeer(pairedAt)
		rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
		rig.link.Up(peer.Fingerprint)
		rig.link.Down(peer.Fingerprint)

		renewed := peer
		renewed.PairedAt = later
		replacePeer(rig.pairing, renewed)
		rig.link.SetStatus(peer.Fingerprint, PeerLinkStatus{Phase: LinkEstablished})
		rig.tr.PairingCommitted(renewed)

		rig.clock.Advance(testReconnectGrace)
		if got := rig.removal.recorded(); len(got) != 0 {
			t.Fatalf("removal calls = %v, want none for the earlier entry", got)
		}
	})

	t.Run("new commit without a link fires for the new entry", func(t *testing.T) {
		peer := ephemeralTestPeer(pairedAt)
		rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
		rig.link.Up(peer.Fingerprint)
		rig.link.Down(peer.Fingerprint)

		renewed := peer
		renewed.PairedAt = later
		replacePeer(rig.pairing, renewed)
		rig.tr.PairingCommitted(renewed)

		rig.clock.Advance(testReconnectGrace)
		got := rig.removal.recorded()
		if len(got) != 1 || !got[0].pairedAt.Equal(later) {
			t.Fatalf("removal calls = %v, want one for the new entry at %v", got, later)
		}
	})

	t.Run("unpaired", func(t *testing.T) {
		peer := ephemeralTestPeer(pairedAt)
		rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
		rig.link.Up(peer.Fingerprint)
		rig.link.Down(peer.Fingerprint)

		removePeer(rig.pairing, peer.Fingerprint)
		rig.tr.PairingUnpaired(peer.Fingerprint)

		rig.clock.Advance(testReconnectGrace)
		if got := rig.removal.recorded(); len(got) != 0 {
			t.Fatalf("removal calls = %v, want none for an unpaired peer", got)
		}
	})
}

// TestReachabilityEphemeralCommitWithoutLinkArmsRemoval checks that committing
// an ephemeral peer whose link is not established arms the removal.
func TestReachabilityEphemeralCommitWithoutLinkArmsRemoval(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	peer := ephemeralTestPeer(pairedAt)
	rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)

	rig.tr.PairingCommitted(peer)

	rig.clock.Advance(testReconnectGrace)
	got := rig.removal.recorded()
	if len(got) != 1 || got[0].fp != peer.Fingerprint || !got[0].pairedAt.Equal(pairedAt) {
		t.Fatalf("removal calls = %v, want one for the commit", got)
	}
}

// TestReachabilityPersistentPeerNoRemoval checks that a peer that is not
// ephemeral never gets a removal timer, on a down or on a commit.
func TestReachabilityPersistentPeerNoRemoval(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	peer := reachabilityTestPeer(pairing.RoleDialer)
	peer.PairedAt = pairedAt
	rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)

	rig.link.Up(peer.Fingerprint)
	rig.link.Down(peer.Fingerprint)
	rig.tr.PairingCommitted(peer)

	rig.clock.Advance(testReconnectGrace)
	if got := rig.removal.recorded(); len(got) != 0 {
		t.Fatalf("removal calls = %v, want none for a persistent peer", got)
	}
}

// TestReachabilityEphemeralGraceReadAtArmTime checks that a grace value changed
// after the link went down does not move a timer already armed.
func TestReachabilityEphemeralGraceReadAtArmTime(t *testing.T) {
	peer := ephemeralTestPeer(time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC))
	grace := testReconnectGrace
	rig := newEphemeralRig(t, func() time.Duration { return grace }, peer)
	rig.link.Up(peer.Fingerprint)
	rig.link.Down(peer.Fingerprint)

	grace = time.Second
	rig.clock.Advance(2 * time.Second)
	if got := rig.removal.recorded(); len(got) != 0 {
		t.Fatalf("removal calls = %v, want none while the armed grace runs", got)
	}

	rig.clock.Advance(testReconnectGrace - 2*time.Second)
	if got := rig.removal.recorded(); len(got) != 1 {
		t.Fatalf("removal calls = %v, want one at the armed grace", got)
	}
}

// TestReachabilityEphemeralLazyCommitArmsRemoval checks that the acceptor's
// first record, committed when the tracker first meets a peer with no link,
// arms the removal for an ephemeral entry.
func TestReachabilityEphemeralLazyCommitArmsRemoval(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	peer := ephemeralTestPeer(pairedAt)
	rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace })
	addPeer(rig.pairing, peer)

	if _, ok := rig.tr.Reachability(peer.Fingerprint); !ok {
		t.Fatal("the tracker did not meet the committed peer")
	}
	rig.clock.Advance(testReconnectGrace)

	got := rig.removal.recorded()
	if len(got) != 1 || got[0].fp != peer.Fingerprint || !got[0].pairedAt.Equal(pairedAt) {
		t.Fatalf("removal calls = %v, want one for %v at %v", got, peer.Fingerprint, pairedAt)
	}
}

// TestReachabilityEphemeralFailureArmsRemoval checks that a failure report that
// creates the first record for an ephemeral peer arms the removal.
func TestReachabilityEphemeralFailureArmsRemoval(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	peer := ephemeralTestPeer(pairedAt)
	rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace })
	addPeer(rig.pairing, peer)

	rig.link.Report(peer.Fingerprint, PeerFailureReport{Failure: FailureUnreachable})
	rig.clock.Advance(testReconnectGrace)

	got := rig.removal.recorded()
	if len(got) != 1 || got[0].fp != peer.Fingerprint || !got[0].pairedAt.Equal(pairedAt) {
		t.Fatalf("removal calls = %v, want one for %v at %v", got, peer.Fingerprint, pairedAt)
	}
}

// TestReachabilityEphemeralFailureDuringCommitArmsRemoval checks that a failure
// report landing between PairingCommitted's record snapshot and its lock still
// arms the removal for the committed entry when the report creates the record.
func TestReachabilityEphemeralFailureDuringCommitArmsRemoval(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	peer := ephemeralTestPeer(pairedAt)
	base := newFakeLinkEvents()
	link := &reachLinkStatusHook{fakeLinkEvents: base}
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	p := &fakePairing{}
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      p,
		Link:         link,
		Roster:       newFakeRoster(),
		Clock:        clock,
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	addPeer(p, peer)
	removal := &removalRecorder{}
	tr.removeEphemeral = removal.remove

	fired := false
	link.hook = func() {
		if fired {
			return
		}
		fired = true
		base.Report(peer.Fingerprint, PeerFailureReport{Failure: FailureUnreachable})
	}

	tr.PairingCommitted(peer)
	clock.Advance(testReconnectGrace)

	got := removal.recorded()
	if len(got) != 1 || got[0].fp != peer.Fingerprint || !got[0].pairedAt.Equal(pairedAt) {
		t.Fatalf("removal calls = %v, want one for the committed entry at %v", got, pairedAt)
	}
}

// TestReachabilityEphemeralRepairDuringCommitUsesNewPairedAt checks that a
// pairing that replaces an ephemeral entry while a link event lands between
// PairingCommitted's record snapshot and its lock re-arms the removal for the
// new entry, so the removal that fires belongs to it and removes it.
func TestReachabilityEphemeralRepairDuringCommitUsesNewPairedAt(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	repairedAt := pairedAt.Add(time.Hour)
	first := ephemeralTestPeer(pairedAt)
	repaired := first
	repaired.PairedAt = repairedAt

	base := newFakeLinkEvents()
	link := &reachLinkStatusHook{fakeLinkEvents: base}
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	p := &fakePairing{peers: []pairing.Peer{first}}
	tr := newReachabilityTracker(reachabilityOptions{
		Pairing:      p,
		Link:         link,
		Roster:       newFakeRoster(),
		Clock:        clock,
		Grace:        func() time.Duration { return testReconnectGrace },
		ReconnectMin: func() time.Duration { return testReconnectMin },
	})
	removal := &removalRecorder{}
	// Broker's callback: the removal applies only while the entry is still the
	// one the timer was armed for.
	tr.removeEphemeral = func(fp pairing.Fingerprint, at time.Time) {
		removal.remove(fp, at)
		if p.RemoveEphemeral(fp, at) {
			tr.removalUnpaired(fp)
		}
	}

	// The constructor armed the removal for the startup record; take the link up
	// and down so the record is a downed ephemeral peer with its timer armed.
	base.Up(first.Fingerprint)
	base.Down(first.Fingerprint)
	replacePeer(p, repaired)

	fired := false
	link.hook = func() {
		if fired {
			return
		}
		fired = true
		base.Report(first.Fingerprint, PeerFailureReport{Failure: FailureNotAPeer})
	}

	tr.PairingCommitted(repaired)
	clock.Advance(testReconnectGrace)

	got := removal.recorded()
	if len(got) != 1 || !got[0].pairedAt.Equal(repairedAt) {
		t.Fatalf("removal calls = %v, want one for the replacement entry at %v", got, repairedAt)
	}
	if p.IsPeer(first.Fingerprint) {
		t.Fatal("the replacement ephemeral entry was not removed")
	}
}

// TestReachabilityEphemeralDueRemovalGuarded checks that a removal callback that
// is already due does nothing when an up, a commit or an unpairing replaced its
// record or token.
func TestReachabilityEphemeralDueRemovalGuarded(t *testing.T) {
	pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		cancel func(rig *ephemeralRig, peer pairing.Peer)
	}{
		{
			name: "up",
			cancel: func(rig *ephemeralRig, peer pairing.Peer) {
				rig.link.Up(peer.Fingerprint)
			},
		},
		{
			name: "commit",
			cancel: func(rig *ephemeralRig, peer pairing.Peer) {
				renewed := peer
				renewed.PairedAt = pairedAt.Add(time.Hour)
				replacePeer(rig.pairing, renewed)
				rig.link.SetStatus(peer.Fingerprint, PeerLinkStatus{Phase: LinkEstablished})
				rig.tr.PairingCommitted(renewed)
			},
		},
		{
			name: "unpaired",
			cancel: func(rig *ephemeralRig, peer pairing.Peer) {
				removePeer(rig.pairing, peer.Fingerprint)
				rig.tr.PairingUnpaired(peer.Fingerprint)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			peer := ephemeralTestPeer(pairedAt)
			rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
			// The cancel runs as a timer already due in the same Advance as the
			// removal, after the removal timer was collected.
			rig.clock.AfterFunc(testReconnectGrace, func() { tt.cancel(rig, peer) })
			rig.link.Up(peer.Fingerprint)
			rig.link.Down(peer.Fingerprint)

			rig.clock.Advance(testReconnectGrace)

			if got := rig.removal.recorded(); len(got) != 0 {
				t.Fatalf("removal calls = %v, want none for a replaced record or token", got)
			}
		})
	}
}

// TestReachabilityStopCancelsRemoval checks that stopping the tracker stops the
// removal timers, so no removal fires after shutdown.
func TestReachabilityStopCancelsRemoval(t *testing.T) {
	peer := ephemeralTestPeer(time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC))
	rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
	rig.link.Up(peer.Fingerprint)
	rig.link.Down(peer.Fingerprint)

	rig.tr.stop()
	rig.clock.Advance(testReconnectGrace)

	if got := rig.removal.recorded(); len(got) != 0 {
		t.Fatalf("removal calls after stop = %v, want none", got)
	}
	if n := rig.clock.pendingTimers(); n != 0 {
		t.Fatalf("pending timers after stop = %d, want 0", n)
	}
}

// TestReachabilityEphemeralRemovalCallbackReenters checks that the removal
// callback may call the tracker back without deadlocking.
func TestReachabilityEphemeralRemovalCallbackReenters(t *testing.T) {
	peer := ephemeralTestPeer(time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC))
	rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
	reentered := false
	rig.tr.removeEphemeral = func(fp pairing.Fingerprint, _ time.Time) {
		rig.tr.PairingUnpaired(fp)
		_, _ = rig.tr.Reachability(fp)
		reentered = true
	}
	rig.link.Up(peer.Fingerprint)
	rig.link.Down(peer.Fingerprint)

	done := make(chan struct{})
	go func() {
		rig.clock.Advance(testReconnectGrace)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the removal callback deadlocked the tracker")
	}
	if !reentered {
		t.Fatal("the removal callback did not run")
	}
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

// TestReachabilityNotHeldReasonAndSendText checks that a card-added peer
// rejected as not a peer records the not-held reason, a paired peer keeps the
// unpaired reason, and the send failure description carries each.
func TestReachabilityNotHeldReasonAndSendText(t *testing.T) {
	cardPeer := pairing.Peer{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer, FromCard: true}
	pairedPeer := pairing.Peer{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleDialer}
	tr, _, link, _, clock := newReachabilityRig(t, cardPeer, pairedPeer)
	clock.Advance(3 * time.Second)
	since := clock.Now()

	link.Report(cardPeer.Fingerprint, PeerFailureReport{Failure: FailureNotAPeer})
	link.Report(pairedPeer.Fingerprint, PeerFailureReport{Failure: FailureNotAPeer})

	cardWant := notHeldDetail(cardPeer, nil)
	requireReach(t, tr, cardPeer.Fingerprint, Reachability{
		State:   ReachUnreachable,
		Since:   since,
		Reason:  cardWant,
		Refused: true,
	})
	requireReach(t, tr, pairedPeer.Fingerprint, Reachability{
		State:   ReachUnreachable,
		Since:   since,
		Reason:  reachNotAPeerText,
		Refused: true,
	})

	cardRec, _ := tr.Reachability(cardPeer.Fingerprint)
	cardErr := (&delivery{}).unreachableError("hostB", cardPeer.Fingerprint, cardRec, pairing.RoleDialer)
	wantCard := "Not sent: Broker hostB has been unreachable since " +
		since.UTC().Format(time.RFC3339) + "; latest reason: " + cardWant
	if cardErr.Message != wantCard {
		t.Fatalf("card peer send description = %q, want %q", cardErr.Message, wantCard)
	}
	if strings.Contains(cardErr.Message, "unpaired") {
		t.Fatalf("card peer send description = %q, must not say unpaired", cardErr.Message)
	}

	pairedRec, _ := tr.Reachability(pairedPeer.Fingerprint)
	pairedErr := (&delivery{}).unreachableError("hostC", pairedPeer.Fingerprint, pairedRec, pairing.RoleDialer)
	wantPaired := "Not sent: Broker hostC has been unreachable since " +
		since.UTC().Format(time.RFC3339) + "; latest reason: " + reachNotAPeerText
	if pairedErr.Message != wantPaired {
		t.Fatalf("paired peer send description = %q, want %q", pairedErr.Message, wantPaired)
	}
}

// TestReachabilityPairingCommittedNotHeldReason checks that PairingCommitted
// records the not-held reason for a card-added dialer whose status is
// FailureNotAPeer, and keeps the unpaired reason for a paired peer.
func TestReachabilityPairingCommittedNotHeldReason(t *testing.T) {
	cardPeer := pairing.Peer{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer, FromCard: true}
	pairedPeer := pairing.Peer{Fingerprint: fp(3), Alias: "hostC", Role: pairing.RoleDialer}
	tr, _, link, _, clock := newReachabilityRig(t, cardPeer, pairedPeer)
	clock.Advance(3 * time.Second)
	since := clock.Now()
	link.SetStatus(cardPeer.Fingerprint, PeerLinkStatus{Phase: LinkRejected, Failure: FailureNotAPeer})
	link.SetStatus(pairedPeer.Fingerprint, PeerLinkStatus{Phase: LinkRejected, Failure: FailureNotAPeer})

	tr.PairingCommitted(cardPeer)
	tr.PairingCommitted(pairedPeer)

	requireReach(t, tr, cardPeer.Fingerprint, Reachability{
		State:  ReachReconnecting,
		Since:  since,
		Reason: notHeldDetail(cardPeer, []pairing.Peer{cardPeer, pairedPeer}),
	})
	requireReach(t, tr, pairedPeer.Fingerprint, Reachability{
		State:  ReachReconnecting,
		Since:  since,
		Reason: reachNotAPeerText,
	})
}

// TestReachabilityNotHeldReasonFromDownAndStartup checks the not-held reason
// when a card-added peer is first seen through a down event and through a
// status read, and that a paired peer keeps the unpaired text.
func TestReachabilityNotHeldReasonFromDownAndStartup(t *testing.T) {
	cardPeer := pairing.Peer{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleDialer, FromCard: true}
	tr, _, link, _, clock := newReachabilityRig(t, cardPeer)
	link.Up(cardPeer.Fingerprint)
	clock.Advance(2 * time.Second)
	link.SetStatus(cardPeer.Fingerprint, PeerLinkStatus{Phase: LinkRejected, Failure: FailureNotAPeer})
	clock.Advance(1 * time.Second)
	since := clock.Now()
	link.Down(cardPeer.Fingerprint)

	requireReach(t, tr, cardPeer.Fingerprint, Reachability{
		State:   ReachReconnecting,
		Since:   since,
		Reason:  notHeldDetail(cardPeer, nil),
		Refused: false,
	})
}

// TestReachabilityPeerLoaded checks how a peer loaded without a pairing
// handshake, such as one added from its card, gets or keeps its record.
func TestReachabilityPeerLoaded(t *testing.T) {
	t.Run("new peer starts unreachable with the startup reason", func(t *testing.T) {
		tr, p, _, _, clock := newReachabilityRig(t)
		peer := reachabilityTestPeer(pairing.RoleAcceptor)
		clock.Advance(4 * time.Second)
		now := clock.Now()
		addPeer(p, peer)

		tr.PeerLoaded(peer)

		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachUnreachable,
			Since:  now,
			Reason: reachStartupText,
		})
		if n := clock.pendingTimers(); n != 0 {
			t.Fatalf("pending timers = %d, want none", n)
		}
	})

	t.Run("unreachable record keeps its reason and since", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleDialer)
		tr, _, link, _, clock := newReachabilityRig(t, peer)
		link.Up(peer.Fingerprint)
		link.Down(peer.Fingerprint)
		link.Report(peer.Fingerprint, PeerFailureReport{Failure: FailureUnreachable})
		clock.Advance(testReconnectGrace)
		graceEnd := clock.Now()
		const wantReason = "none of its addresses could be reached"
		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachUnreachable,
			Since:  graceEnd,
			Reason: wantReason,
		})
		clock.Advance(time.Minute)

		tr.PeerLoaded(peer)

		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachUnreachable,
			Since:  graceEnd,
			Reason: wantReason,
		})
		if n := clock.pendingTimers(); n != 0 {
			t.Fatalf("pending timers = %d, want none", n)
		}
	})

	t.Run("connected peer becomes reconnecting", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleDialer)
		tr, _, link, roster, clock := newReachabilityRig(t, peer)
		link.Up(peer.Fingerprint)
		clock.Advance(3 * time.Second)
		now := clock.Now()

		tr.PeerLoaded(peer)

		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachReconnecting,
			Since:  now,
			Reason: reachConnectionLostText,
		})
		// The link's down event after the card replacement changes nothing.
		link.Down(peer.Fingerprint)
		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachReconnecting,
			Since:  now,
			Reason: reachConnectionLostText,
		})
		if n := clock.pendingTimers(); n != 1 {
			t.Fatalf("pending timers = %d, want the grace timer", n)
		}
		if got := roster.Discards(); len(got) != 0 {
			t.Fatalf("discards = %v, want none while reconnecting", got)
		}
		clock.Advance(testReconnectGrace)
		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachUnreachable,
			Since:  now.Add(testReconnectGrace),
			Reason: reachConnectionLostText,
		})
		if got := roster.Discards(); len(got) != 1 {
			t.Fatalf("discards = %v, want one at the grace expiry", got)
		}
	})

	t.Run("reconnecting peer keeps its timer and reason", func(t *testing.T) {
		peer := reachabilityTestPeer(pairing.RoleDialer)
		tr, _, link, _, clock := newReachabilityRig(t, peer)
		link.Up(peer.Fingerprint)
		link.Down(peer.Fingerprint)
		link.Report(peer.Fingerprint, PeerFailureReport{Failure: FailureUnreachable})
		down := clock.Now()
		const wantReason = "none of its addresses could be reached"
		clock.Advance(10 * time.Second)

		tr.PeerLoaded(peer)

		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachReconnecting,
			Since:  down,
			Reason: wantReason,
		})
		clock.Advance(testReconnectGrace - 10*time.Second)
		requireReach(t, tr, peer.Fingerprint, Reachability{
			State:  ReachUnreachable,
			Since:  down.Add(testReconnectGrace),
			Reason: wantReason,
		})
	})

	t.Run("card replacement clears the removal timer", func(t *testing.T) {
		pairedAt := time.Date(2025, 12, 31, 8, 0, 0, 0, time.UTC)
		peer := ephemeralTestPeer(pairedAt)
		rig := newEphemeralRig(t, func() time.Duration { return testReconnectGrace }, peer)
		rig.link.Up(peer.Fingerprint)
		rig.link.Down(peer.Fingerprint)
		persistent := peer
		persistent.Ephemeral = false
		persistent.PairedAt = pairedAt.Add(time.Hour)
		replacePeer(rig.pairing, persistent)

		rig.tr.PeerLoaded(persistent)
		rig.clock.Advance(testReconnectGrace)

		if got := rig.removal.recorded(); len(got) != 0 {
			t.Fatalf("removal calls = %v, want none after the card replacement", got)
		}
		if n := rig.clock.pendingTimers(); n != 0 {
			t.Fatalf("pending timers = %d, want none after the grace", n)
		}
	})
}
