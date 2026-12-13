package relay

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

type ledgerTakeResult struct {
	waited time.Duration
	err    error
}

// ledgerTakeConnAsync charges cost to a specific direction's bucket at purpose,
// so a test can control the per-connection bucket and its type.
func ledgerTakeConnAsync(l *ledger, ctx context.Context, user string, purpose relayproto.Purpose, conn *bucket, cost int) <-chan ledgerTakeResult {
	ch := make(chan ledgerTakeResult, 1)
	go func() {
		waited, err := l.takeBandwidth(ctx, user, purpose, conn, cost)
		ch <- ledgerTakeResult{waited: waited, err: err}
	}()
	return ch
}

func ledgerTakeConn(l *ledger, user string, purpose relayproto.Purpose, conn *bucket, cost int) ledgerTakeResult {
	waited, err := l.takeBandwidth(context.Background(), user, purpose, conn, cost)
	return ledgerTakeResult{waited: waited, err: err}
}

// ledgerTakeAsync and ledgerTake charge with a fresh link bucket, for the tests
// whose subject is the user and relay-wide buckets.
func ledgerTakeAsync(l *ledger, ctx context.Context, user string, cost int) <-chan ledgerTakeResult {
	return ledgerTakeConnAsync(l, ctx, user, relayproto.PurposeLink, &bucket{}, cost)
}

func ledgerTake(l *ledger, user string, cost int) ledgerTakeResult {
	return ledgerTakeConn(l, user, relayproto.PurposeLink, &bucket{}, cost)
}

func ledgerBandwidthNew(userRate, relayRate int64) (*ledger, *fakeClock) {
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {Bandwidth: userRate}}})
	l.setRelayLimits(512, relayRate)
	return l, c
}

// TestLedgerBandwidthMinimumCost checks that a message under the minimum costs
// the minimum.
func TestLedgerBandwidthMinimumCost(t *testing.T) {
	l, c := ledgerBandwidthNew(1000, 1<<30)
	if got := ledgerTake(l, "alice", 100); got.waited != 0 || got.err != nil {
		t.Fatalf("first small message = %+v, want no wait", got)
	}
	ch := ledgerTakeAsync(l, context.Background(), "alice", 100)
	c.WaitArmed(t)
	c.Advance(24 * time.Millisecond)
	if got := <-ch; got.waited != 24*time.Millisecond || got.err != nil {
		t.Fatalf("second small message = %+v, want a 24ms wait", got)
	}
}

// TestLedgerBandwidthFullThenEmpty checks that a full bucket admits at once and
// an empty one waits for a refill at its rate.
func TestLedgerBandwidthFullThenEmpty(t *testing.T) {
	l, c := ledgerBandwidthNew(1000, 1<<30)
	if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("message from a full bucket = %+v, want no wait", got)
	}
	ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-ch; got.waited != time.Second || got.err != nil {
		t.Fatalf("message from an empty user bucket = %+v, want a 1s wait", got)
	}
}

// TestLedgerBandwidthRelayRate checks that the relay-wide bucket waits at the
// relay rate.
func TestLedgerBandwidthRelayRate(t *testing.T) {
	l, c := ledgerBandwidthNew(1<<30, 1000)
	if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("message from a full relay bucket = %+v, want no wait", got)
	}
	ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-ch; got.waited != time.Second || got.err != nil {
		t.Fatalf("message from an empty relay bucket = %+v, want a 1s wait", got)
	}
}

// TestLedgerBandwidthParts checks that a message larger than one second's worth
// is taken in parts of one second's worth, each reserved and waited for in
// turn.
func TestLedgerBandwidthParts(t *testing.T) {
	l, c := ledgerBandwidthNew(100, 1<<30)
	ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	for i := 0; i < 9; i++ {
		c.WaitArmed(t)
		c.Advance(time.Second)
	}
	if got := <-ch; got.waited != 9*time.Second || got.err != nil {
		t.Fatalf("message above one second's worth = %+v, want a 9s wait", got)
	}
}

// TestLedgerBandwidthSumsWaits checks that waited sums the user and relay
// waits, each taken in parts of one second's worth.
func TestLedgerBandwidthSumsWaits(t *testing.T) {
	l, c := ledgerBandwidthNew(100, 100)
	ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	for i := 0; i < 18; i++ {
		c.WaitArmed(t)
		c.Advance(time.Second)
	}
	if got := <-ch; got.waited != 18*time.Second || got.err != nil {
		t.Fatalf("message waiting on both buckets = %+v, want an 18s wait", got)
	}
}

// TestLedgerBandwidthRateChange checks that a changed rate applies to the next
// refill.
func TestLedgerBandwidthRateChange(t *testing.T) {
	t.Run("lowered", func(t *testing.T) {
		src := &ledgerSource{limits: map[string]Limits{"alice": {Bandwidth: 1000}}}
		c := newFakeClock(time.Unix(0, 0))
		l := newLedger(c)
		l.setLimits(src)
		l.setRelayLimits(512, 1<<30)
		if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
			t.Fatalf("draining message = %+v, want no wait", got)
		}
		src.limits["alice"] = Limits{Bandwidth: 500}
		ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
		c.WaitArmed(t)
		c.Advance(2 * time.Second)
		if got := <-ch; got.waited != 2*time.Second || got.err != nil {
			t.Fatalf("message after lowering the rate = %+v, want a 2s wait", got)
		}
	})
	t.Run("raised", func(t *testing.T) {
		src := &ledgerSource{limits: map[string]Limits{"alice": {Bandwidth: 1000}}}
		c := newFakeClock(time.Unix(0, 0))
		l := newLedger(c)
		l.setLimits(src)
		l.setRelayLimits(512, 1<<30)
		if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
			t.Fatalf("draining message = %+v, want no wait", got)
		}
		src.limits["alice"] = Limits{Bandwidth: 2000}
		ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
		c.WaitArmed(t)
		c.Advance(500 * time.Millisecond)
		if got := <-ch; got.waited != 500*time.Millisecond || got.err != nil {
			t.Fatalf("message after raising the rate = %+v, want a 500ms wait", got)
		}
	})
}

// TestLedgerBandwidthOrder checks that waiting senders are served in the order
// they asked.
func TestLedgerBandwidthOrder(t *testing.T) {
	l, c := ledgerBandwidthNew(1000, 1<<30)
	if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("draining message = %+v, want no wait", got)
	}

	first := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	c.WaitArmed(t)
	second := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	c.WaitArmed(t)

	c.Advance(time.Second)
	if got := <-first; got.waited != time.Second || got.err != nil {
		t.Fatalf("first sender = %+v, want a 1s wait", got)
	}
	select {
	case got := <-second:
		t.Fatalf("second sender finished before its turn: %+v", got)
	default:
	}
	c.Advance(time.Second)
	if got := <-second; got.waited != 2*time.Second || got.err != nil {
		t.Fatalf("second sender = %+v, want a 2s wait", got)
	}
}

// TestLedgerBandwidthCounts checks that counts reports the waits in progress
// and those on the relay-wide bucket.
func TestLedgerBandwidthCounts(t *testing.T) {
	t.Run("user bucket", func(t *testing.T) {
		l, c := ledgerBandwidthNew(1000, 1<<30)
		if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
			t.Fatalf("draining message = %+v, want no wait", got)
		}
		ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
		c.WaitArmed(t)
		if got := ledgerCountsNow(l); got.bandwidthWaits != 1 || got.relayBandwidthWaits != 0 {
			t.Fatalf("counts on the user bucket = %+v, want one wait and none relay-wide", got)
		}
		c.Advance(time.Second)
		if got := <-ch; got.err != nil {
			t.Fatalf("message failed: %v", got.err)
		}
	})
	t.Run("relay bucket", func(t *testing.T) {
		l, c := ledgerBandwidthNew(1<<30, 1000)
		if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
			t.Fatalf("draining message = %+v, want no wait", got)
		}
		ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
		c.WaitArmed(t)
		if got := ledgerCountsNow(l); got.bandwidthWaits != 1 || got.relayBandwidthWaits != 1 {
			t.Fatalf("counts on the relay bucket = %+v, want one wait relay-wide", got)
		}
		c.Advance(time.Second)
		if got := <-ch; got.err != nil {
			t.Fatalf("message failed: %v", got.err)
		}
	})
	t.Run("direction bucket", func(t *testing.T) {
		src := &ledgerSource{limits: map[string]Limits{
			"alice": {Bandwidth: 1 << 30, LinkConnectionBandwidth: 1000},
		}}
		l, c := ledgerConnNew(src)
		conn := &bucket{}
		if got := ledgerTakeConn(l, "alice", relayproto.PurposeLink, conn, 1000); got.waited != 0 || got.err != nil {
			t.Fatalf("draining message = %+v, want no wait", got)
		}
		ch := ledgerTakeConnAsync(l, context.Background(), "alice", relayproto.PurposeLink, conn, 1000)
		c.WaitArmed(t)
		// A wait on the direction's own bucket is not a wait for the relay-wide
		// bucket.
		if got := ledgerCountsNow(l); got.bandwidthWaits != 1 || got.relayBandwidthWaits != 0 {
			t.Fatalf("counts on the direction bucket = %+v, want one wait and none relay-wide", got)
		}
		c.Advance(time.Second)
		if got := <-ch; got.err != nil {
			t.Fatalf("message failed: %v", got.err)
		}
	})
}

// TestLedgerBandwidthMutexNotHeld checks that a dial completes while a sender
// waits.
func TestLedgerBandwidthMutexNotHeld(t *testing.T) {
	l, c := ledgerBandwidthNew(1000, 1<<30)
	if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("draining message = %+v, want no wait", got)
	}

	ch := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	c.WaitArmed(t)
	ledgerDo(l, func() {
		if _, ref := l.dial(dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !ref.ok() {
			t.Fatalf("dial while a sender waits refused: %+v", ref)
		}
	})
	c.Advance(time.Second)
	if got := <-ch; got.err != nil {
		t.Fatalf("message failed: %v", got.err)
	}
}

// TestLedgerBandwidthContextEnd checks that an ended context returns its error,
// returns the reserved part, and that an already ended context takes nothing.
func TestLedgerBandwidthContextEnd(t *testing.T) {
	l, c := ledgerBandwidthNew(1000, 1<<30)
	if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("draining message = %+v, want no wait", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	ch := ledgerTakeAsync(l, ctx, "alice", 1000)
	c.WaitArmed(t)
	cancel()
	got := <-ch
	if got.err != context.Canceled {
		t.Fatalf("ended context error = %v, want %v", got.err, context.Canceled)
	}
	if got.waited != 0 {
		t.Fatalf("ended context waited %v, want 0", got.waited)
	}

	next := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-next; got.waited != time.Second || got.err != nil {
		t.Fatalf("next sender = %+v, want a 1s wait", got)
	}

	ended, cancelEnded := context.WithCancel(context.Background())
	cancelEnded()
	if waited, err := l.takeBandwidth(ended, "alice", relayproto.PurposeLink, &bucket{}, 1000); err != context.Canceled || waited != 0 {
		t.Fatalf("already ended context = %v, %v; want 0, %v", waited, err, context.Canceled)
	}
	after := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-after; got.waited != time.Second || got.err != nil {
		t.Fatalf("sender after an ended context = %+v, want a 1s wait", got)
	}
}

// TestLedgerBandwidthCancelReturnsWaitingPart checks that a cancel returns only
// the part the sender was waiting for, so the bucket never exceeds its
// capacity and a later sender waits its turn.
func TestLedgerBandwidthCancelReturnsWaitingPart(t *testing.T) {
	l, c := ledgerBandwidthNew(1000, 1<<30)
	ctx, cancel := context.WithCancel(context.Background())
	first := ledgerTakeAsync(l, ctx, "alice", 2000)
	c.WaitArmed(t) // the second 1000-byte part
	c.Advance(900 * time.Millisecond)
	second := ledgerTakeAsync(l, context.Background(), "alice", 512)
	c.WaitArmed(t)
	cancel()
	if got := <-first; got.err != context.Canceled {
		t.Fatalf("cancelled sender = %+v, want context.Canceled", got)
	}
	ledgerDo(l, func() {
		if got := l.users["alice"].bucket.tokens; got > 1000 {
			t.Fatalf("bucket holds %v tokens after the cancel, want at most 1000", got)
		}
	})
	third := ledgerTakeAsync(l, context.Background(), "alice", 1388)
	c.WaitArmed(t)
	c.Advance(612 * time.Millisecond)
	c.WaitArmed(t)
	c.Advance(388 * time.Millisecond)
	if got := <-third; got.waited != time.Second || got.err != nil {
		t.Fatalf("sender after the cancel = %+v, want a 1s wait", got)
	}
	<-second
}

// TestLedgerBandwidthCancelCountsWaited checks that a cancel reports the time
// the sender had waited so far on the part being waited for.
func TestLedgerBandwidthCancelCountsWaited(t *testing.T) {
	t.Run("user bucket", func(t *testing.T) {
		l, c := ledgerBandwidthNew(1000, 1<<30)
		if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
			t.Fatalf("draining message = %+v, want no wait", got)
		}
		ctx, cancel := context.WithCancel(context.Background())
		ch := ledgerTakeAsync(l, ctx, "alice", 1000)
		c.WaitArmed(t)
		c.Advance(600 * time.Millisecond)
		cancel()
		if got := <-ch; got.err != context.Canceled || got.waited != 600*time.Millisecond {
			t.Fatalf("cancelled sender = %+v, want a 600ms wait and context.Canceled", got)
		}
	})
	t.Run("both buckets", func(t *testing.T) {
		l, c := ledgerBandwidthNew(100, 100)
		ctx, cancel := context.WithCancel(context.Background())
		ch := ledgerTakeAsync(l, ctx, "alice", 1000)
		for i := 0; i < 9; i++ {
			c.WaitArmed(t)
			c.Advance(time.Second)
		}
		c.WaitArmed(t)
		c.Advance(600 * time.Millisecond)
		cancel()
		if got := <-ch; got.err != context.Canceled || got.waited != 9600*time.Millisecond {
			t.Fatalf("cancelled sender = %+v, want a 9.6s wait and context.Canceled", got)
		}
	})
}

// TestLedgerBandwidthCancelCapsToLoweredRate checks that a cancel after the
// rate dropped returns the waiting part but leaves the bucket at the new
// rate's one-second capacity.
func TestLedgerBandwidthCancelCapsToLoweredRate(t *testing.T) {
	src := &ledgerSource{limits: map[string]Limits{"alice": {Registrations: 1, Bandwidth: 1000}}}
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(src)
	l.setRelayLimits(512, 1<<30)
	ledgerDo(l, func() {
		if r := l.addRegistration("alice", false); !r.ok() {
			t.Fatalf("registration refused: %+v", r)
		}
	})
	if got := ledgerTake(l, "alice", 512); got.waited != 0 || got.err != nil {
		t.Fatalf("first message = %+v, want no wait", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	ch := ledgerTakeAsync(l, ctx, "alice", 1000)
	c.WaitArmed(t)
	src.limits["alice"] = Limits{Bandwidth: 10}
	cancel()
	if got := <-ch; got.err != context.Canceled {
		t.Fatalf("cancelled sender = %+v, want context.Canceled", got)
	}
	ledgerDo(l, func() {
		if got := l.users["alice"].bucket.tokens; got > 10 {
			t.Fatalf("bucket holds %v tokens after the cancel, want at most 10", got)
		}
	})
}

// TestLedgerSweepKeepsChargingUser checks that a sweep keeps a user whose
// bandwidth charge is in progress, even once its bucket has refilled.
func TestLedgerSweepKeepsChargingUser(t *testing.T) {
	l, c := ledgerBandwidthNew(1000, 8)
	ledgerDo(l, func() { _ = l.attempt("bob") })

	ctx, cancel := context.WithCancel(context.Background())
	ch := ledgerTakeAsync(l, ctx, "alice", 512)
	c.WaitArmed(t)

	// The user bucket has refilled to full, but the relay-wide bucket still
	// holds the charge a minute later.
	c.Advance(rateWindow + time.Second)
	ledgerDo(l, func() { _ = l.attempt("bob") })
	ledgerDo(l, func() {
		if _, ok := l.users["alice"]; !ok {
			t.Fatal("alice's state was swept while her bandwidth charge was in progress")
		}
	})

	cancel()
	if got := <-ch; got.err != context.Canceled {
		t.Fatalf("cancelled charge = %+v, want context.Canceled", got)
	}
}

// TestLedgerBandwidthRelayCancel checks that a cancel on the relay-wide bucket
// returns its part and the time waited.
func TestLedgerBandwidthRelayCancel(t *testing.T) {
	l, c := ledgerBandwidthNew(1<<30, 1000)
	if got := ledgerTake(l, "alice", 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("draining message = %+v, want no wait", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ch := ledgerTakeAsync(l, ctx, "alice", 1000)
	c.WaitArmed(t)
	c.Advance(600 * time.Millisecond)
	cancel()
	if got := <-ch; got.err != context.Canceled || got.waited != 600*time.Millisecond {
		t.Fatalf("relay-bucket cancel = %+v, want a 600ms wait and context.Canceled", got)
	}
	next := ledgerTakeAsync(l, context.Background(), "alice", 1000)
	c.WaitArmed(t)
	c.Advance(400 * time.Millisecond)
	select {
	case got := <-next:
		if got.waited != 400*time.Millisecond || got.err != nil {
			t.Fatalf("next sender = %+v, want a 400ms wait", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the next sender still waits after the returned part, want a 400ms wait")
	}
}

// ledgerConnNew returns a ledger with per-type connection rates and a huge
// relay-wide bucket, so the connection bucket's rate is what a test sees.
func ledgerConnNew(src *ledgerSource) (*ledger, *fakeClock) {
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(src)
	l.setRelayLimits(512, 1<<30)
	return l, c
}

// TestLedgerConnectionBandwidthPerType checks that a direction's own bucket is
// charged first and refills at its connection type's rate, while the user's
// bucket has room.
func TestLedgerConnectionBandwidthPerType(t *testing.T) {
	src := &ledgerSource{limits: map[string]Limits{
		"alice": {Bandwidth: 1 << 30, LinkConnectionBandwidth: 2000, FileConnectionBandwidth: 1000},
	}}
	l, c := ledgerConnNew(src)

	link := &bucket{}
	if got := ledgerTakeConn(l, "alice", relayproto.PurposeLink, link, 2000); got.waited != 0 || got.err != nil {
		t.Fatalf("first link message = %+v, want no wait", got)
	}
	ch := ledgerTakeConnAsync(l, context.Background(), "alice", relayproto.PurposeLink, link, 2000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-ch; got.waited != time.Second || got.err != nil {
		t.Fatalf("second link message = %+v, want a 1s wait at 2000 B/s", got)
	}

	file := &bucket{}
	if got := ledgerTakeConn(l, "alice", relayproto.PurposeFile, file, 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("first file message = %+v, want no wait", got)
	}
	ch = ledgerTakeConnAsync(l, context.Background(), "alice", relayproto.PurposeFile, file, 1000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-ch; got.waited != time.Second || got.err != nil {
		t.Fatalf("second file message = %+v, want a 1s wait at 1000 B/s", got)
	}
}

// TestLedgerConnectionBandwidthTwoConnectionsShareUser checks that two
// connections of one user are held together to the user's bucket, even though
// each direction's own bucket is full.
func TestLedgerConnectionBandwidthTwoConnectionsShareUser(t *testing.T) {
	src := &ledgerSource{limits: map[string]Limits{
		"alice": {Bandwidth: 1000, LinkConnectionBandwidth: 1 << 30},
	}}
	l, c := ledgerConnNew(src)
	first := &bucket{}
	second := &bucket{}
	if got := ledgerTakeConn(l, "alice", relayproto.PurposeLink, first, 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("first connection's message = %+v, want no wait", got)
	}
	ch := ledgerTakeConnAsync(l, context.Background(), "alice", relayproto.PurposeLink, second, 1000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-ch; got.waited != time.Second || got.err != nil {
		t.Fatalf("second connection's message = %+v, want a 1s wait on the shared user bucket", got)
	}
}

// TestLedgerConnectionBandwidthPerUserSendingSide checks that a per-user
// override applies to that user's sending side only.
func TestLedgerConnectionBandwidthPerUserSendingSide(t *testing.T) {
	src := &ledgerSource{limits: map[string]Limits{
		"alice": {Bandwidth: 1 << 30, FileConnectionBandwidth: 1000},
		"bob":   {Bandwidth: 1 << 30, FileConnectionBandwidth: 2000},
	}}
	l, c := ledgerConnNew(src)

	aliceConn := &bucket{}
	if got := ledgerTakeConn(l, "alice", relayproto.PurposeFile, aliceConn, 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("alice's first message = %+v, want no wait", got)
	}
	ch := ledgerTakeConnAsync(l, context.Background(), "alice", relayproto.PurposeFile, aliceConn, 1000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-ch; got.waited != time.Second || got.err != nil {
		t.Fatalf("alice's second message = %+v, want a 1s wait at 1000 B/s", got)
	}

	bobConn := &bucket{}
	if got := ledgerTakeConn(l, "bob", relayproto.PurposeFile, bobConn, 2000); got.waited != 0 || got.err != nil {
		t.Fatalf("bob's first message = %+v, want no wait", got)
	}
	ch = ledgerTakeConnAsync(l, context.Background(), "bob", relayproto.PurposeFile, bobConn, 2000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-ch; got.waited != time.Second || got.err != nil {
		t.Fatalf("bob's second message = %+v, want a 1s wait at 2000 B/s", got)
	}
}

// TestLedgerConnectionBandwidthRateChange checks that a changed per-connection
// rate applies at the next refill.
func TestLedgerConnectionBandwidthRateChange(t *testing.T) {
	src := &ledgerSource{limits: map[string]Limits{
		"alice": {Bandwidth: 1 << 30, LinkConnectionBandwidth: 1000},
	}}
	l, c := ledgerConnNew(src)
	conn := &bucket{}
	if got := ledgerTakeConn(l, "alice", relayproto.PurposeLink, conn, 1000); got.waited != 0 || got.err != nil {
		t.Fatalf("draining message = %+v, want no wait", got)
	}
	src.limits["alice"] = Limits{Bandwidth: 1 << 30, LinkConnectionBandwidth: 500}
	ch := ledgerTakeConnAsync(l, context.Background(), "alice", relayproto.PurposeLink, conn, 1000)
	c.WaitArmed(t)
	c.Advance(time.Second)
	c.WaitArmed(t)
	c.Advance(time.Second)
	if got := <-ch; got.waited != 2*time.Second || got.err != nil {
		t.Fatalf("message after lowering the connection rate = %+v, want a 2s wait", got)
	}
}

// TestLedgerBandwidthLoweredRateRefillCaps checks that a refill at a lowered
// rate caps the bucket at once, without waiting for the clock to advance.
func TestLedgerBandwidthLoweredRateRefillCaps(t *testing.T) {
	src := &ledgerSource{limits: map[string]Limits{"alice": {Bandwidth: 1000}}}
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(src)
	l.setRelayLimits(512, 1<<30)
	if got := ledgerTake(l, "alice", 512); got.waited != 0 || got.err != nil {
		t.Fatalf("message = %+v, want no wait", got)
	}

	src.limits["alice"] = Limits{Bandwidth: 10}
	ledgerDo(l, func() {
		st := l.users["alice"]
		if st == nil {
			t.Fatal("alice's state is gone after a message")
		}
		st.bucket.refill(c.Now(), l.limitsFor("alice").Bandwidth)
		if got := st.bucket.tokens; got > 10 {
			t.Fatalf("bucket holds %v tokens after a refill at the lowered rate, want at most 10", got)
		}
	})
}
