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

	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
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

	dialer.Start()

	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
	// Any dial after this point starts a round the relay kick caused: the wait
	// is published only after the first round finished.
	second := make(chan struct{}, 1)
	dialer.onDial = func(string) {
		select {
		case second <- struct{}{}:
		default:
		}
	}
	// A non-zero offset keeps the kick pending past the phase change below; a
	// zero offset runs its timer in another goroutine at once.
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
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

// TestKickRelayEndsBackoffAtItsOffset checks that the kick waits an offset from
// the replaceable source, below half of link.reconnect_min, before it ends the
// backoff.
func TestKickRelayEndsBackoffAtItsOffset(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)

	dials := make(chan struct{}, 8)
	dialer.onDial = func(string) {
		select {
		case dials <- struct{}{}:
		default:
		}
	}
	// halfOffset halves the bound, so the kick waits link.reconnect_min/4.
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)

	dialer.clock.Advance(time.Second/4 - time.Millisecond)
	select {
	case <-dials:
		t.Fatal("the backoff ended before the kick's offset")
	case <-time.After(200 * time.Millisecond):
	}
	dialer.clock.Advance(time.Millisecond)
	select {
	case <-dials:
	case <-time.After(eventTimeout):
		t.Fatal("the backoff did not end at the kick's offset")
	}
}

// TestKickRelaySkipsAReplacedRecord checks that the kick acts only on the record
// it selected: a record recreated for the same peer before the offset elapses
// keeps its backoff.
func TestKickRelaySkipsAReplacedRecord(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)

	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)

	// Replace the record with a new one in backoff before the offset elapses.
	dialer.Drop(fp)
	dialer.mu.Lock()
	rec := dialer.ensureRecord(fp, pairing.RoleDialer, PhaseBackoff)
	dialer.mu.Unlock()

	// A timer at the same deadline is registered after the kick timer, so its
	// firing means the kick callback has run.
	fired := make(chan struct{})
	dialer.clock.AfterFunc(time.Second/4, func() { close(fired) })
	dialer.clock.Advance(time.Second / 4)
	select {
	case <-fired:
	case <-time.After(eventTimeout):
		t.Fatal("the kick timer never fired")
	}
	select {
	case <-rec.kick:
		t.Fatal("a record that replaced the armed one was kicked")
	default:
	}
}

// TestKickRelayKicksTheSameRecordBackInBackoff checks that a record that ran a
// whole round and published a new backoff between the kick and its offset is
// still kicked: the timer acts on the record, not on the wait it was in when
// the kick was armed.
func TestKickRelayKicksTheSameRecordBackInBackoff(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	st := waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)

	// halfOffset makes the kick wait link.reconnect_min/4.
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)

	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }
	// End the wait the record is in now and let it run a round: the failed dial
	// publishes a new backoff, later than the one the kick saw.
	dialer.Kick(fp)
	waitFor(t, func() bool {
		next := dialer.State(fp)
		return dials.Load() >= 1 && next.Phase == PhaseBackoff && next.NextDial.After(st.NextDial)
	})

	// The kick's offset is far below the new backoff, so only the kick ends it.
	dialer.clock.Advance(time.Second / 4)
	waitFor(t, func() bool { return dials.Load() >= 2 })
}

// TestKickRelayActsOnTheRecordItSelected checks that the kick is armed on the
// record KickRelay selected: a record that replaces it for the same peer before
// the offset is armed keeps its backoff.
func TestKickRelayActsOnTheRecordItSelected(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()
	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)

	// Hold the offset draw to replace the record between the selection and the
	// arming.
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	SetTestKnobs(dialer.Link, TestKnobs{Offset: func(bound time.Duration) time.Duration {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return bound / 2
	}})
	kicked := make(chan struct{})
	go func() {
		dialer.KickRelay(roundRelayOne)
		close(kicked)
	}()
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("KickRelay did not draw its offset")
	}

	dialer.Drop(fp)
	dialer.mu.Lock()
	rec := dialer.ensureRecord(fp, pairing.RoleDialer, PhaseBackoff)
	dialer.mu.Unlock()
	close(release)
	select {
	case <-kicked:
	case <-time.After(eventTimeout):
		t.Fatal("KickRelay did not return")
	}

	// A timer at the same deadline is registered after the kick timer, so its
	// firing means the kick callback has run.
	fired := make(chan struct{})
	dialer.clock.AfterFunc(time.Second/4, func() { close(fired) })
	dialer.clock.Advance(time.Second / 4)
	select {
	case <-fired:
	case <-time.After(eventTimeout):
		t.Fatal("the kick timer never fired")
	}
	select {
	case <-rec.kick:
		t.Fatal("a record that replaced the selected one was kicked")
	default:
	}
}

func TestKickRelayAfterCloseDoesNothing(t *testing.T) {
	fp := linktest.NewFakePeers(t).Fingerprint()
	dialer := newAcceptTestLink(t, "b", nil)
	dialer.peers.Add(fp, pairing.RoleDialer, "a", unreachableAddr, relayCandidateFor(t, roundRelayOne, fp))
	dialer.Start()

	waitBackoff(t, dialer.Link, fp, dialer.clock, time.Second)
	// A non-zero offset keeps the timer pending until after Close; a zero offset
	// would run it before Close.
	SetTestKnobs(dialer.Link, TestKnobs{Offset: halfOffset})
	dialer.KickRelay(roundRelayOne)
	dialer.Close()

	// The timer armed before Close fires after it; it must do nothing.
	dialer.clock.Advance(time.Second / 2)
	dialer.KickRelay(roundRelayOne)
}
