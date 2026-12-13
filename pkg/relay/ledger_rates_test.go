package relay

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// ledgerDo runs f with the ledger's mutex held.
func ledgerDo(l *ledger, f func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f()
}

// ledgerControl returns the control-plane connections user holds now.
func ledgerControl(l *ledger, user string) int {
	if st := l.users[user]; st != nil {
		return st.controlConnections
	}
	return 0
}

// TestLedgerAttempt checks the attempt window, its retry delay and that a
// refused attempt is not recorded.
func TestLedgerAttempt(t *testing.T) {
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {AttemptsPerMinute: 2}}})

	var r refusal
	ledgerDo(l, func() { r = l.attempt("alice") })
	if !r.ok() {
		t.Fatalf("first attempt refused: %+v", r)
	}
	c.Advance(30 * time.Second)
	ledgerDo(l, func() { r = l.attempt("alice") })
	if !r.ok() {
		t.Fatalf("second attempt refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.attempt("alice") })
	if r.limit != limitAttempts {
		t.Fatalf("third attempt = %+v, want limit %q", r, limitAttempts)
	}
	if r.retryAfter != 30*time.Second {
		t.Fatalf("retryAfter = %v, want 30s", r.retryAfter)
	}

	c.Advance(30 * time.Second)
	ledgerDo(l, func() { r = l.attempt("alice") })
	if !r.ok() {
		t.Fatalf("attempt after the oldest left the window refused: %+v", r)
	}
}

// TestLedgerPerKey checks the per-key rate per kind and key id and its retry
// delay.
func TestLedgerPerKey(t *testing.T) {
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {Registrations: 5}}})

	var r refusal
	for i := 0; i < 15; i++ {
		ledgerDo(l, func() { r = l.perKey("alice", "k1", perKeyNonce) })
		if !r.ok() {
			t.Fatalf("request %d refused: %+v", i+1, r)
		}
	}
	ledgerDo(l, func() { r = l.perKey("alice", "k1", perKeyNonce) })
	if r.limit != limitPerKey {
		t.Fatalf("request beyond the limit = %+v, want limit %q", r, limitPerKey)
	}
	if r.retryAfter != time.Minute {
		t.Fatalf("retryAfter = %v, want 1m", r.retryAfter)
	}
	ledgerDo(l, func() { r = l.perKey("alice", "k1", perKeyMe) })
	if !r.ok() {
		t.Fatalf("another kind refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.perKey("alice", "k2", perKeyNonce) })
	if !r.ok() {
		t.Fatalf("another key refused: %+v", r)
	}

	c.Advance(time.Minute)
	ledgerDo(l, func() { r = l.perKey("alice", "k1", perKeyNonce) })
	if !r.ok() {
		t.Fatalf("request after the window emptied refused: %+v", r)
	}
}

// TestLedgerPerKeyIsNotAttempt checks that per-key requests leave the
// attempt window alone.
func TestLedgerPerKeyIsNotAttempt(t *testing.T) {
	l := newLedger(newFakeClock(time.Unix(0, 0)))
	l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {Registrations: 1, AttemptsPerMinute: 1}}})

	var r refusal
	ledgerDo(l, func() { r = l.perKey("alice", "k1", perKeyNonce) })
	ledgerDo(l, func() { r = l.perKey("alice", "k1", perKeyNonce) })
	if !r.ok() {
		t.Fatalf("per-key request refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.attempt("alice") })
	if !r.ok() {
		t.Fatalf("attempt after per-key requests refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.attempt("alice") })
	if r.limit != limitAttempts {
		t.Fatalf("second attempt = %+v, want limit %q", r, limitAttempts)
	}
}

// TestLedgerDialRate checks the per-target window, its retry delay and that an
// emptied entry is dropped.
func TestLedgerDialRate(t *testing.T) {
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {DialsPerTargetPerMinute: 1}}})

	var r refusal
	ledgerDo(l, func() { r = l.dialRate("alice", "id1") })
	if !r.ok() {
		t.Fatalf("first dial refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.dialRate("alice", "id1") })
	if r.limit != limitDialsPerTarget {
		t.Fatalf("second dial = %+v, want limit %q", r, limitDialsPerTarget)
	}
	if r.retryAfter != time.Minute {
		t.Fatalf("retryAfter = %v, want 1m", r.retryAfter)
	}
	ledgerDo(l, func() { r = l.dialRate("alice", "id2") })
	if !r.ok() {
		t.Fatalf("dial to another id refused: %+v", r)
	}

	c.Advance(61 * time.Second)
	ledgerDo(l, func() { r = l.dialRate("alice", "id3") })
	if !r.ok() {
		t.Fatalf("dial after the window emptied refused: %+v", r)
	}
	ledgerDo(l, func() {
		if got := len(l.users["alice"].perTarget); got != 1 {
			t.Fatalf("per-target entries = %d, want 1", got)
		}
	})
}

// TestLedgerPerTargetBoundedByAttempts checks that the per-target map never
// holds more ids than the attempt limit.
func TestLedgerPerTargetBoundedByAttempts(t *testing.T) {
	l := newLedger(newFakeClock(time.Unix(0, 0)))
	l.setLimits(&ledgerSource{limits: map[string]Limits{
		"alice": {AttemptsPerMinute: 3, DialsPerTargetPerMinute: 100},
	}})

	for _, id := range []string{"a", "b", "c", "d", "e"} {
		var attempt refusal
		ledgerDo(l, func() { attempt = l.attempt("alice") })
		if !attempt.ok() {
			continue
		}
		ledgerDo(l, func() { _ = l.dialRate("alice", id) })
	}
	ledgerDo(l, func() {
		st := l.users["alice"]
		if st == nil || len(st.perTarget) > 3 {
			t.Fatalf("alice holds no state or more than 3 per-target entries")
		}
	})
}

// TestLedgerChargeDirect checks that a direct connection is charged to its
// latest user, not twice for the same user, moved between users and released
// when it closes.
func TestLedgerChargeDirect(t *testing.T) {
	l := newLedger(newFakeClock(time.Unix(0, 0)))
	l.setLimits(&ledgerSource{limits: map[string]Limits{
		"alice": {ControlConnections: 2},
		"bob":   {ControlConnections: 2},
	}})

	var r refusal
	ledgerDo(l, func() { r = l.charge("c1", "alice", false, true) })
	if !r.ok() {
		t.Fatalf("first charge refused: %+v", r)
	}
	ledgerDo(l, func() { _ = l.charge("c1", "alice", false, true) })
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 1 {
			t.Fatalf("alice holds %d connections, want 1", got)
		}
	})
	ledgerDo(l, func() { r = l.charge("c1", "bob", false, true) })
	if !r.ok() {
		t.Fatalf("move to bob refused: %+v", r)
	}
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 0 {
			t.Fatalf("alice holds %d connections after the move, want 0", got)
		}
		if got := ledgerControl(l, "bob"); got != 1 {
			t.Fatalf("bob holds %d connections, want 1", got)
		}
	})
	ledgerDo(l, func() { _ = l.charge("c1", "bob", false, true) })
	ledgerDo(l, func() { l.connClosed("c1") })
	ledgerDo(l, func() {
		if got := ledgerControl(l, "bob"); got != 0 {
			t.Fatalf("bob holds %d connections after close, want 0", got)
		}
	})
}

// TestLedgerChargeDirectRefused checks that a refused move releases the old
// user and takes nothing.
func TestLedgerChargeDirectRefused(t *testing.T) {
	l := newLedger(newFakeClock(time.Unix(0, 0)))
	l.setLimits(&ledgerSource{limits: map[string]Limits{
		"alice": {ControlConnections: 1},
		"bob":   {ControlConnections: 1},
	}})

	var r refusal
	ledgerDo(l, func() { r = l.charge("c1", "alice", false, true) })
	if !r.ok() {
		t.Fatalf("alice charge refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.charge("c2", "bob", false, true) })
	if !r.ok() {
		t.Fatalf("bob charge refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.charge("c1", "bob", false, true) })
	if r.limit != limitControlConnections {
		t.Fatalf("move to a full user = %+v, want limit %q", r, limitControlConnections)
	}
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 0 {
			t.Fatalf("alice holds %d connections after the refused move, want 0", got)
		}
		if got := ledgerControl(l, "bob"); got != 1 {
			t.Fatalf("bob holds %d connections after the refused move, want 1", got)
		}
	})

	// The refused charge left nothing on the connection: charging the refused
	// user's slot on another connection and closing the refused one leaves it.
	ledgerDo(l, func() { r = l.charge("c3", "alice", false, true) })
	if !r.ok() {
		t.Fatalf("charge after the refused move refused: %+v", r)
	}
	ledgerDo(l, func() { l.connClosed("c1") })
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 1 {
			t.Fatalf("alice holds %d connections after closing the refused connection, want 1", got)
		}
	})
}

// TestLedgerChargeGateway checks that a gateway connection is charged only
// while active and released when it closes.
func TestLedgerChargeGateway(t *testing.T) {
	l := newLedger(newFakeClock(time.Unix(0, 0)))
	l.setLimits(&ledgerSource{limits: map[string]Limits{
		"alice": {ControlConnections: 1},
		"bob":   {ControlConnections: 1},
	}})

	var r refusal
	ledgerDo(l, func() { r = l.charge("g1", "alice", true, true) })
	if !r.ok() {
		t.Fatalf("first active charge refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.charge("g1", "alice", true, true) })
	if !r.ok() {
		t.Fatalf("second active charge of the same user refused: %+v", r)
	}
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 1 {
			t.Fatalf("alice holds %d connections, want 1", got)
		}
	})
	ledgerDo(l, func() { _ = l.charge("g1", "alice", true, false) })
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 1 {
			t.Fatalf("alice holds %d connections after one of two requests ended, want 1", got)
		}
	})
	ledgerDo(l, func() { _ = l.charge("g1", "alice", true, false) })
	ledgerDo(l, func() { _ = l.charge("g2", "alice", true, false) })
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 0 {
			t.Fatalf("alice holds %d connections while idle, want 0", got)
		}
	})

	ledgerDo(l, func() { _ = l.charge("g2", "bob", true, true) })
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 0 {
			t.Fatalf("alice holds %d connections while bob is active, want 0", got)
		}
	})

	ledgerDo(l, func() { r = l.charge("g3", "alice", true, true) })
	if !r.ok() {
		t.Fatalf("charge on a free slot refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.charge("g4", "alice", true, true) })
	if r.limit != limitControlConnections {
		t.Fatalf("charge beyond the limit = %+v, want limit %q", r, limitControlConnections)
	}
	ledgerDo(l, func() { l.connClosed("g3") })
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 0 {
			t.Fatalf("alice holds %d connections after close, want 0", got)
		}
	})
	ledgerDo(l, func() { l.connClosed("g2") })
	ledgerDo(l, func() {
		if got := ledgerControl(l, "bob"); got != 0 {
			t.Fatalf("bob holds %d connections after close, want 0", got)
		}
	})
}

// TestLedgerChargeLoweredLimit checks that a lowered limit refuses new
// charges while the held ones stay, and that a connection already charged to
// the user is never refused for its own charge.
func TestLedgerChargeLoweredLimit(t *testing.T) {
	src := &ledgerSource{limits: map[string]Limits{"alice": {ControlConnections: 8}}}
	l := newLedger(newFakeClock(time.Unix(0, 0)))
	l.setLimits(src)

	for _, id := range []string{"c1", "c2", "c3", "c4", "c5"} {
		var r refusal
		ledgerDo(l, func() { r = l.charge(id, "alice", false, true) })
		if !r.ok() {
			t.Fatalf("charge %s refused: %+v", id, r)
		}
	}
	src.limits["alice"] = Limits{ControlConnections: 4}

	var r refusal
	ledgerDo(l, func() { r = l.charge("c6", "alice", false, true) })
	if r.limit != limitControlConnections {
		t.Fatalf("charge under a lowered limit = %+v, want limit %q", r, limitControlConnections)
	}
	ledgerDo(l, func() {
		if got := ledgerControl(l, "alice"); got != 5 {
			t.Fatalf("alice holds %d connections, want 5", got)
		}
	})
	ledgerDo(l, func() { r = l.charge("c1", "alice", false, true) })
	if !r.ok() {
		t.Fatalf("a connection charging the user it already holds under a lowered limit = %+v, want admitted", r)
	}
	ledgerDo(l, func() { l.connClosed("c1") })
	ledgerDo(l, func() { l.connClosed("c2") })
	ledgerDo(l, func() { r = l.charge("c6", "alice", false, true) })
	if !r.ok() {
		t.Fatalf("charge after the count fell below the limit refused: %+v", r)
	}
}

// TestLedgerUserStateReclaimed checks that a user's state is dropped once the
// user holds nothing, its windows are empty and its bucket is full.
func TestLedgerUserStateReclaimed(t *testing.T) {
	t.Run("after a forwarded message", func(t *testing.T) {
		c := newFakeClock(time.Unix(0, 0))
		l := newLedger(c)
		l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {Bandwidth: 1000}}})
		if waited, err := l.takeBandwidth(context.Background(), "alice", relayproto.PurposeLink, &bucket{}, 512); err != nil || waited != 0 {
			t.Fatalf("message = %v, %v; want no wait and no error", waited, err)
		}
		c.Advance(rateWindow + time.Second)
		ledgerDo(l, func() { _ = l.held("bob") })
		ledgerDo(l, func() {
			if _, ok := l.users["alice"]; ok {
				t.Fatal("alice's state is still held after her windows expired and her bucket refilled")
			}
		})
	})
	t.Run("after one attempt", func(t *testing.T) {
		c := newFakeClock(time.Unix(0, 0))
		l := newLedger(c)
		l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {}}})
		ledgerDo(l, func() { _ = l.attempt("alice") })
		c.Advance(rateWindow + time.Second)
		ledgerDo(l, func() { _ = l.held("bob") })
		ledgerDo(l, func() {
			if _, ok := l.users["alice"]; ok {
				t.Fatal("alice's state is still held 61 seconds after her only attempt")
			}
		})
	})
	t.Run("while an entry is inside the window", func(t *testing.T) {
		c := newFakeClock(time.Unix(0, 0))
		l := newLedger(c)
		l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {}}})
		// A seam at t0 sets the sweep's window; the attempt comes one second
		// later, so the sweep at t0+60s runs while the attempt is still inside
		// the window.
		ledgerDo(l, func() { _ = l.perKey("bob", "k", perKeyNonce) })
		c.Advance(time.Second)
		ledgerDo(l, func() { _ = l.attempt("alice") })
		c.Advance(rateWindow - time.Second)
		ledgerDo(l, func() { _ = l.perKey("bob", "k", perKeyNonce) })
		ledgerDo(l, func() {
			if _, ok := l.users["alice"]; !ok {
				t.Fatal("alice's state is gone while her attempt is still inside the window")
			}
		})
		c.Advance(rateWindow + time.Second)
		ledgerDo(l, func() { _ = l.perKey("bob", "k", perKeyNonce) })
		ledgerDo(l, func() {
			if _, ok := l.users["alice"]; ok {
				t.Fatal("alice's state is still held after her window emptied")
			}
		})
	})
}

// TestLedgerChargeClosedReclaimsUser checks that closing a connection drops the
// user's state at the end of the seam, without a clock advance or a sweep.
func TestLedgerChargeClosedReclaimsUser(t *testing.T) {
	l := newLedger(newFakeClock(time.Unix(0, 0)))
	l.setLimits(&ledgerSource{limits: map[string]Limits{"alice": {ControlConnections: 4}}})

	ledgerDo(l, func() {
		if r := l.charge("c1", "alice", false, true); !r.ok() {
			t.Fatalf("charge refused: %+v", r)
		}
	})
	ledgerDo(l, func() {
		if _, ok := l.users["alice"]; !ok {
			t.Fatal("alice's state is gone while the connection holds a charge")
		}
	})
	ledgerDo(l, func() { l.connClosed("c1") })
	ledgerDo(l, func() {
		if _, ok := l.users["alice"]; ok {
			t.Fatal("alice's state is still held after the connection closed")
		}
	})
}

// TestLedgerSweepThrottled checks that a sweep runs at most once per rate
// window: a seam call just after one leaves a droppable user until the next
// sweep.
func TestLedgerSweepThrottled(t *testing.T) {
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(&ledgerSource{limits: map[string]Limits{}})

	// t0 runs the first sweep; alice's only attempt comes one second later.
	ledgerDo(l, func() { _ = l.attempt("bob") })
	c.Advance(time.Second)
	ledgerDo(l, func() { _ = l.attempt("alice") })

	// t0+60s sweeps again while alice's attempt is still inside the window.
	c.Advance(rateWindow - time.Second)
	ledgerDo(l, func() { _ = l.attempt("bob") })

	// t0+61s finds alice's attempt outside the window but the sweep throttled.
	c.Advance(time.Second)
	ledgerDo(l, func() { _ = l.attempt("bob") })
	ledgerDo(l, func() {
		if _, ok := l.users["alice"]; !ok {
			t.Fatal("alice's state was swept inside the sweep window")
		}
	})

	// The next window lets the sweep drop her.
	c.Advance(rateWindow)
	ledgerDo(l, func() { _ = l.attempt("bob") })
	ledgerDo(l, func() {
		if _, ok := l.users["alice"]; ok {
			t.Fatal("alice's state is still held after the next sweep")
		}
	})
}

// TestLedgerRetryAfterLoweredLimit checks that retryAfter is the time until the
// count falls below a lowered limit.
func TestLedgerRetryAfterLoweredLimit(t *testing.T) {
	t.Run("attempts", func(t *testing.T) {
		src := &ledgerSource{limits: map[string]Limits{"alice": {AttemptsPerMinute: 8}}}
		c := newFakeClock(time.Unix(0, 0))
		l := newLedger(c)
		l.setLimits(src)
		for i := 0; i < 5; i++ {
			if i > 0 {
				c.Advance(10 * time.Second)
			}
			ledgerDo(l, func() {
				if r := l.attempt("alice"); !r.ok() {
					t.Fatalf("attempt %d refused: %+v", i+1, r)
				}
			})
		}
		c.Advance(5 * time.Second)
		src.limits["alice"] = Limits{AttemptsPerMinute: 4}

		var r refusal
		ledgerDo(l, func() { r = l.attempt("alice") })
		if r.limit != limitAttempts {
			t.Fatalf("attempt under the lowered limit = %+v, want limit %q", r, limitAttempts)
		}
		if r.retryAfter != 25*time.Second {
			t.Fatalf("retryAfter = %v, want 25s", r.retryAfter)
		}
	})
	t.Run("per-key", func(t *testing.T) {
		src := &ledgerSource{limits: map[string]Limits{"alice": {Registrations: 5}}}
		c := newFakeClock(time.Unix(0, 0))
		l := newLedger(c)
		l.setLimits(src)
		for i := 0; i < 15; i++ {
			if i > 0 {
				c.Advance(4 * time.Second)
			}
			ledgerDo(l, func() {
				if r := l.perKey("alice", "k1", perKeyNonce); !r.ok() {
					t.Fatalf("request %d refused: %+v", i+1, r)
				}
			})
		}
		c.Advance(time.Second)
		src.limits["alice"] = Limits{Registrations: 1}

		var r refusal
		ledgerDo(l, func() { r = l.perKey("alice", "k1", perKeyNonce) })
		if r.limit != limitPerKey {
			t.Fatalf("request under the lowered limit = %+v, want limit %q", r, limitPerKey)
		}
		if r.retryAfter != 19*time.Second {
			t.Fatalf("retryAfter = %v, want 19s", r.retryAfter)
		}
	})
	t.Run("per-target", func(t *testing.T) {
		src := &ledgerSource{limits: map[string]Limits{"alice": {DialsPerTargetPerMinute: 8}}}
		c := newFakeClock(time.Unix(0, 0))
		l := newLedger(c)
		l.setLimits(src)
		for i := 0; i < 5; i++ {
			if i > 0 {
				c.Advance(10 * time.Second)
			}
			ledgerDo(l, func() {
				if r := l.dialRate("alice", "id"); !r.ok() {
					t.Fatalf("dial %d refused: %+v", i+1, r)
				}
			})
		}
		c.Advance(5 * time.Second)
		src.limits["alice"] = Limits{DialsPerTargetPerMinute: 4}

		var r refusal
		ledgerDo(l, func() { r = l.dialRate("alice", "id") })
		if r.limit != limitDialsPerTarget {
			t.Fatalf("dial under the lowered limit = %+v, want limit %q", r, limitDialsPerTarget)
		}
		if r.retryAfter != 25*time.Second {
			t.Fatalf("retryAfter = %v, want 25s", r.retryAfter)
		}
	})
}
