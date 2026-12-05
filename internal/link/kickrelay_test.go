package link

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
)

func TestKickRelayEndsMatchingBackoff(t *testing.T) {
	fpKick := linktest.NewFakePeers(t).Fingerprint()
	fpOther := linktest.NewFakePeers(t).Fingerprint()
	fpAcceptor := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fpKick, pairing.RoleDialer, "kick", unreachableAddr, relayCandidateFor(t, roundRelayOne, fpKick))
	dialer.peers.Add(fpOther, pairing.RoleDialer, "other", unreachableAddr, relayCandidateFor(t, roundRelayTwo, fpOther))
	dialer.peers.Add(fpAcceptor, pairing.RoleAcceptor, "acceptor")
	dialer.Start()

	kickState := waitBackoff(t, dialer.Link, fpKick, dialer.clock, time.Second)
	otherState := waitBackoff(t, dialer.Link, fpOther, dialer.clock, time.Second)

	dialer.KickRelay(roundRelayOne)

	// Every offset is below link.reconnect_min/2, so advancing half the minimum
	// fires the kick of any matching record.
	dialer.clock.Advance(time.Second / 2)

	waitFor(t, func() bool {
		st := dialer.State(fpKick)
		return st.Phase == PhaseBackoff && st.NextDial.After(kickState.NextDial)
	})
	if got := dialer.State(fpOther); got.Phase != PhaseBackoff || !got.NextDial.Equal(otherState.NextDial) {
		t.Fatalf("peer with another relay = %+v, want its original backoff at %v", got, otherState.NextDial)
	}
	if got := dialer.State(fpAcceptor); got.Phase != PhaseWaiting {
		t.Fatalf("acceptor peer = %+v, want still waiting", got)
	}
}

func TestKickRelayLeavesDialerNotInBackoff(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	dialer.dialContext = func(context.Context, string, string) (net.Conn, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil, errors.New("connection refused")
	}
	var dials atomic.Int32
	second := make(chan struct{}, 1)
	dialer.onDial = func(string) {
		if dials.Add(1) >= 2 {
			select {
			case second <- struct{}{}:
			default:
			}
		}
	}
	dialer.Start()

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the dial round never started")
	}
	// The peer is dialing, not in backoff, so KickRelay does not select it.
	dialer.KickRelay(roundRelayOne)
	close(release)

	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
	dialer.clock.Advance(time.Second / 2)
	select {
	case <-second:
		t.Fatal("a peer that was not in backoff was kicked")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestKickRelaySkipsPeerThatLeftBackoff(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))

	var dials atomic.Int32
	second := make(chan struct{}, 1)
	dialer.onDial = func(string) {
		if dials.Add(1) >= 2 {
			select {
			case second <- struct{}{}:
			default:
			}
		}
	}
	dialer.Start()

	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
	dialer.KickRelay(roundRelayOne)

	// Simulate the peer starting a round before the kick's offset elapses.
	dialer.mu.Lock()
	dialer.records[fp].phase = PhaseDialing
	dialer.mu.Unlock()

	dialer.clock.Advance(time.Second / 2)
	select {
	case <-second:
		t.Fatal("a peer that left backoff was kicked")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestKickRelayAfterCloseDoesNothing(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()

	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
	dialer.KickRelay(roundRelayOne)
	dialer.Close()

	// The timer armed before Close fires after it; it must do nothing.
	dialer.clock.Advance(time.Second / 2)
	dialer.KickRelay(roundRelayOne)
}
