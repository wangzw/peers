package relayserver

import (
	"sync"
	"testing"
	"time"
)

func ledgerDialsNew(limits map[string]Limits) (*ledger, *fakeClock) {
	c := newFakeClock(time.Unix(0, 0))
	l := newLedger(c)
	l.setLimits(&ledgerSource{limits: limits})
	l.setRelayLimits(1000, 1<<20)
	return l, c
}

func ledgerDial(l *ledger, req dialReq) (*reservation, refusal) {
	var r *reservation
	var ref refusal
	ledgerDo(l, func() { r, ref = l.dial(req) })
	return r, ref
}

func ledgerSplice(l *ledger, r *reservation) refusal {
	var ref refusal
	ledgerDo(l, func() { ref = l.splice(r) })
	return ref
}

func ledgerRelease(l *ledger, r *reservation) {
	ledgerDo(l, func() { l.release(r) })
}

func ledgerWindowEnd(l *ledger, r *reservation) time.Time {
	var end time.Time
	ledgerDo(l, func() { end = l.windowEnd(r) })
	return end
}

func ledgerHeld(l *ledger, user string) heldCounts {
	var h heldCounts
	ledgerDo(l, func() { h = l.held(user) })
	return h
}

func ledgerCountsNow(l *ledger) ledgerCounts {
	var c ledgerCounts
	ledgerDo(l, func() { c = l.counts() })
	return c
}

// TestLedgerRegistration checks the registration limit and same-user
// supersession.
func TestLedgerRegistration(t *testing.T) {
	l, _ := ledgerDialsNew(map[string]Limits{"alice": {Registrations: 2}})

	var r refusal
	ledgerDo(l, func() { r = l.addRegistration("alice", false) })
	if !r.ok() {
		t.Fatalf("first registration refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.addRegistration("alice", false) })
	if !r.ok() {
		t.Fatalf("second registration refused: %+v", r)
	}
	ledgerDo(l, func() { r = l.addRegistration("alice", false) })
	if r.limit != limitRegistrations {
		t.Fatalf("registration beyond the limit = %+v, want limit %q", r, limitRegistrations)
	}
	ledgerDo(l, func() { r = l.addRegistration("alice", true) })
	if !r.ok() {
		t.Fatalf("superseding registration refused: %+v", r)
	}
	if got := ledgerHeld(l, "alice").registrations; got != 2 {
		t.Fatalf("registrations after supersession = %d, want 2", got)
	}
	ledgerDo(l, func() { l.endRegistration("alice") })
	ledgerDo(l, func() { l.endRegistration("alice") })
	if got := ledgerHeld(l, "alice").registrations; got != 0 {
		t.Fatalf("registrations after both ended = %d, want 0", got)
	}
}

// TestLedgerDialChecks checks each dial check refuses with its limit name when
// that limit alone is full.
func TestLedgerDialChecks(t *testing.T) {
	t.Run("attempts", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {AttemptsPerMinute: 1}})
		_, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: ""})
		if r.limit != limitTargetNotRegistered {
			t.Fatalf("first dial = %+v, want limit %q", r, limitTargetNotRegistered)
		}
		if _, r = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: ""}); r.limit != limitAttempts {
			t.Fatalf("second dial = %+v, want limit %q", r, limitAttempts)
		}
	})
	t.Run("relayed connections of the dialer", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {RelayedConnections: 1}})
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !r.ok() {
			t.Fatalf("first dial refused: %+v", r)
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"}); r.limit != limitRelayedConnections || r.target {
			t.Fatalf("second dial = %+v, want limit %q on the dialer", r, limitRelayedConnections)
		}
	})
	t.Run("dials per target", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {DialsPerTargetPerMinute: 1}})
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !r.ok() {
			t.Fatalf("first dial refused: %+v", r)
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); r.limit != limitDialsPerTarget {
			t.Fatalf("second dial = %+v, want limit %q", r, limitDialsPerTarget)
		}
	})
	t.Run("per-target entry for an unregistered id", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {DialsPerTargetPerMinute: 1}})
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: ""}); r.limit != limitTargetNotRegistered {
			t.Fatalf("first dial = %+v, want limit %q", r, limitTargetNotRegistered)
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: ""}); r.limit != limitDialsPerTarget {
			t.Fatalf("second dial = %+v, want limit %q", r, limitDialsPerTarget)
		}
	})
	t.Run("target not registered", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {}})
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: ""}); r.limit != limitTargetNotRegistered {
			t.Fatalf("dial = %+v, want limit %q", r, limitTargetNotRegistered)
		}
	})
	t.Run("pending dials", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {}})
		for i := 0; i < maxPendingDials; i++ {
			if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !r.ok() {
				t.Fatalf("pending dial %d refused: %+v", i+1, r)
			}
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); r.limit != limitPendingDials {
			t.Fatalf("dial beyond the pending limit = %+v, want limit %q", r, limitPendingDials)
		}
		if got := ledgerHeld(l, "alice").relayedConnections; got != maxPendingDials {
			t.Fatalf("a refused dial left the dialer holding %d connections, want %d", got, maxPendingDials)
		}
		if got := ledgerCountsNow(l).pendingDials; got != maxPendingDials {
			t.Fatalf("a refused dial left %d pending dials, want %d", got, maxPendingDials)
		}
	})
	t.Run("pending dials to the same user", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {}})
		for i := 0; i < maxPendingDials; i++ {
			if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "alice"}); !r.ok() {
				t.Fatalf("self pending dial %d refused: %+v", i+1, r)
			}
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "alice"}); r.limit != limitPendingDials {
			t.Fatalf("self dial beyond the pending limit = %+v, want limit %q", r, limitPendingDials)
		}
	})
	t.Run("target share", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !r.ok() {
			t.Fatalf("first dial refused: %+v", r)
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"}); r.limit != limitTargetShare {
			t.Fatalf("second dial = %+v, want limit %q", r, limitTargetShare)
		}
	})
	t.Run("relay-wide relayed connections", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {}})
		l.setRelayLimits(1, 1<<20)
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !r.ok() {
			t.Fatalf("first dial refused: %+v", r)
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"}); r.limit != limitMaxRelayedConnections {
			t.Fatalf("second dial = %+v, want limit %q", r, limitMaxRelayedConnections)
		}
	})
	t.Run("target at the dial", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
		self, r := ledgerDial(l, dialReq{dialer: "bob", rendezvousID: "own", target: "bob"})
		if !r.ok() {
			t.Fatalf("self dial refused: %+v", r)
		}
		if r = ledgerSplice(l, self); !r.ok() {
			t.Fatalf("self splice refused: %+v", r)
		}
		if _, r = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); r.limit != limitRelayedConnections || !r.target {
			t.Fatalf("dial to a busy target = %+v, want target limit %q", r, limitRelayedConnections)
		}
	})
	t.Run("target at the splice", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
		dialed, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
		if !r.ok() {
			t.Fatalf("dial refused: %+v", r)
		}
		self, r := ledgerDial(l, dialReq{dialer: "bob", rendezvousID: "own", target: "bob"})
		if !r.ok() {
			t.Fatalf("self dial refused: %+v", r)
		}
		if r = ledgerSplice(l, self); !r.ok() {
			t.Fatalf("self splice refused: %+v", r)
		}
		if r = ledgerSplice(l, dialed); r.limit != limitRelayedConnections || !r.target {
			t.Fatalf("splice to a busy target = %+v, want target limit %q", r, limitRelayedConnections)
		}
		if got := ledgerHeld(l, "bob").relayedConnections; got != 2 {
			t.Fatalf("a refused splice left the target holding %d connections, want 2", got)
		}
		if got := ledgerCountsNow(l).relayedConnections; got != 2 {
			t.Fatalf("a refused splice left %d relay-wide connections, want 2", got)
		}
	})
	t.Run("attempts before the dialer's connections", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {AttemptsPerMinute: 1, RelayedConnections: 1}})
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !r.ok() {
			t.Fatalf("first dial refused: %+v", r)
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"}); r.limit != limitAttempts {
			t.Fatalf("dial with the attempts and the dialer's connections full = %+v, want limit %q", r, limitAttempts)
		}
	})
	t.Run("the dialer's connections before the per-target rate", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {RelayedConnections: 1, DialsPerTargetPerMinute: 1}})
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "used", target: "bob"}); !r.ok() {
			t.Fatalf("first dial refused: %+v", r)
		}
		ledgerDo(l, func() { _ = l.dialRate("alice", "full") })
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "fresh", target: "bob"}); r.limit != limitRelayedConnections {
			t.Fatalf("dial with the dialer at its connection limit = %+v, want limit %q", r, limitRelayedConnections)
		}
		ledgerDo(l, func() {
			if _, ok := l.users["alice"].perTarget["fresh"]; ok {
				t.Fatal("a per-target entry was recorded for a dial the dialer's connection limit refused")
			}
		})
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "full", target: "bob"}); r.limit != limitRelayedConnections {
			t.Fatalf("dial with both the connection and per-target limits full = %+v, want limit %q", r, limitRelayedConnections)
		}
	})
	t.Run("pending dials before the share", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 16}})
		for i := 0; i < maxPendingDials; i++ {
			if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !r.ok() {
				t.Fatalf("pending dial %d refused: %+v", i+1, r)
			}
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); r.limit != limitPendingDials {
			t.Fatalf("dial with the pending dials and the share full = %+v, want limit %q", r, limitPendingDials)
		}
	})
	t.Run("the share before the relay-wide limit", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
		l.setRelayLimits(1, 1<<20)
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !r.ok() {
			t.Fatalf("first dial refused: %+v", r)
		}
		if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"}); r.limit != limitTargetShare {
			t.Fatalf("dial with the share and the relay-wide limit full = %+v, want limit %q", r, limitTargetShare)
		}
	})
	t.Run("the relay-wide limit before the target's", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
		l.setRelayLimits(1, 1<<20)
		self, r := ledgerDial(l, dialReq{dialer: "bob", rendezvousID: "own", target: "bob"})
		if !r.ok() {
			t.Fatalf("self dial refused: %+v", r)
		}
		if r = ledgerSplice(l, self); !r.ok() {
			t.Fatalf("self splice refused: %+v", r)
		}
		if _, r = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); r.limit != limitMaxRelayedConnections || r.target {
			t.Fatalf("dial with the relay-wide and target limits full = %+v, want limit %q", r, limitMaxRelayedConnections)
		}
	})
}

// TestLedgerRelease checks that release returns every count once from each
// state and changes nothing when called again.
func TestLedgerRelease(t *testing.T) {
	t.Run("pending", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{})
		r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
		if !ref.ok() {
			t.Fatalf("dial refused: %+v", ref)
		}
		ledgerRelease(l, r)
		ledgerRelease(l, r)
		if got := ledgerHeld(l, "alice").relayedConnections; got != 0 {
			t.Fatalf("dialer holds %d connections, want 0", got)
		}
		if got := ledgerCountsNow(l); got.relayedConnections != 0 || got.pendingDials != 0 {
			t.Fatalf("relay counts = %+v after release, want none", got)
		}
	})
	t.Run("unspliced self dial", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
		r, ref := ledgerDial(l, dialReq{dialer: "bob", rendezvousID: "own", target: "bob"})
		if !ref.ok() {
			t.Fatalf("first self dial refused: %+v", ref)
		}
		ledgerRelease(l, r)
		if _, ref = ledgerDial(l, dialReq{dialer: "bob", rendezvousID: "own2", target: "bob"}); !ref.ok() {
			t.Fatalf("dial after releasing an unspliced self dial refused: %+v", ref)
		}
	})
	t.Run("spliced in the window", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{})
		r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
		if !ref.ok() {
			t.Fatalf("dial refused: %+v", ref)
		}
		if ref = ledgerSplice(l, r); !ref.ok() {
			t.Fatalf("splice refused: %+v", ref)
		}
		ledgerRelease(l, r)
		ledgerRelease(l, r)
		if got := ledgerHeld(l, "alice").relayedConnections; got != 0 {
			t.Fatalf("dialer holds %d connections, want 0", got)
		}
		if got := ledgerHeld(l, "bob").relayedConnections; got != 0 {
			t.Fatalf("target holds %d connections, want 0", got)
		}
		if got := ledgerCountsNow(l); got.relayedConnections != 0 || got.pendingDials != 0 {
			t.Fatalf("relay counts = %+v after release, want none", got)
		}
	})
	t.Run("spliced after the window", func(t *testing.T) {
		l, c := ledgerDialsNew(map[string]Limits{})
		r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
		if !ref.ok() {
			t.Fatalf("dial refused: %+v", ref)
		}
		if ref = ledgerSplice(l, r); !ref.ok() {
			t.Fatalf("splice refused: %+v", ref)
		}
		c.Advance(21 * time.Second)
		ledgerRelease(l, r)
		if got := ledgerCountsNow(l); got.relayedConnections != 0 || got.pendingDials != 0 {
			t.Fatalf("relay counts = %+v after release, want none", got)
		}
	})
	t.Run("pending freed for a new dial", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{})
		var held []*reservation
		for i := 0; i < maxPendingDials; i++ {
			r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
			if !ref.ok() {
				t.Fatalf("pending dial %d refused: %+v", i+1, ref)
			}
			held = append(held, r)
		}
		for _, r := range held {
			ledgerRelease(l, r)
		}
		if got := ledgerHeld(l, "alice").relayedConnections; got != 0 {
			t.Fatalf("dialer holds %d connections after releasing every pending dial, want 0", got)
		}
		if got := ledgerCountsNow(l).pendingDials; got != 0 {
			t.Fatalf("relay holds %d pending dials after releasing every pending dial, want 0", got)
		}
		if _, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "new", target: "bob"}); !ref.ok() {
			t.Fatalf("dial after releasing every pending dial refused: %+v", ref)
		}
	})
	t.Run("share place returned", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
		r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
		if !ref.ok() {
			t.Fatalf("dial refused: %+v", ref)
		}
		if ref = ledgerSplice(l, r); !ref.ok() {
			t.Fatalf("splice refused: %+v", ref)
		}
		if _, ref = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"}); ref.limit != limitTargetShare {
			t.Fatalf("dial inside the window = %+v, want limit %q", ref, limitTargetShare)
		}
		ledgerRelease(l, r)
		if _, ref = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id3", target: "bob"}); !ref.ok() {
			t.Fatalf("dial after the share place was released refused: %+v", ref)
		}
	})
	t.Run("twice with another reservation", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{})
		first, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "a", target: "bob"})
		if !ref.ok() {
			t.Fatalf("first dial refused: %+v", ref)
		}
		second, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "b", target: "bob"})
		if !ref.ok() {
			t.Fatalf("second dial refused: %+v", ref)
		}
		ledgerRelease(l, first)
		ledgerRelease(l, first)
		if got := ledgerHeld(l, "alice").relayedConnections; got != 1 {
			t.Fatalf("alice holds %d connections after releasing one reservation twice, want 1", got)
		}
		counts := ledgerCountsNow(l)
		if counts.relayedConnections != 1 || counts.pendingDials != 1 {
			t.Fatalf("relay counts = %+v after releasing one reservation twice, want one connection and one pending dial", counts)
		}
		if got := counts.users["alice"].relayedConnections; got != 1 {
			t.Fatalf("counts().users[alice] holds %d connections, want 1", got)
		}
		ledgerRelease(l, second)
		if got := ledgerCountsNow(l); got.relayedConnections != 0 || got.pendingDials != 0 {
			t.Fatalf("relay counts = %+v after both releases, want none", got)
		}
	})
	t.Run("a second splice changes nothing", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{})
		r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
		if !ref.ok() {
			t.Fatalf("dial refused: %+v", ref)
		}
		if ref = ledgerSplice(l, r); !ref.ok() {
			t.Fatalf("splice refused: %+v", ref)
		}
		before := ledgerCountsNow(l)
		aliceBefore := ledgerHeld(l, "alice")
		bobBefore := ledgerHeld(l, "bob")
		if ref = ledgerSplice(l, r); !ref.ok() {
			t.Fatalf("second splice = %+v, want admitted", ref)
		}
		after := ledgerCountsNow(l)
		if after.relayedConnections != before.relayedConnections || after.pendingDials != before.pendingDials {
			t.Fatalf("relay counts after a second splice = %+v, want %+v", after, before)
		}
		if after.users["alice"] != before.users["alice"] || after.users["bob"] != before.users["bob"] {
			t.Fatalf("user counts after a second splice = %+v, want %+v", after.users, before.users)
		}
		if got := ledgerHeld(l, "alice"); got != aliceBefore {
			t.Fatalf("alice after a second splice = %+v, want %+v", got, aliceBefore)
		}
		if got := ledgerHeld(l, "bob"); got != bobBefore {
			t.Fatalf("bob after a second splice = %+v, want %+v", got, bobBefore)
		}
	})
	t.Run("a released reservation is not spliced", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{})
		r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
		if !ref.ok() {
			t.Fatalf("dial refused: %+v", ref)
		}
		ledgerRelease(l, r)
		if ref = ledgerSplice(l, r); !ref.ok() {
			t.Fatalf("splicing a released reservation = %+v, want admitted", ref)
		}
		if got := ledgerHeld(l, "bob").relayedConnections; got != 0 {
			t.Fatalf("bob holds %d connections after splicing a released reservation, want 0", got)
		}
		if got := ledgerCountsNow(l); got.relayedConnections != 0 || got.pendingDials != 0 || len(got.users) != 0 {
			t.Fatalf("relay counts = %+v after splicing a released reservation, want none", got)
		}
	})
}

// TestLedgerWindowEnd checks the handshake window's end.
func TestLedgerWindowEnd(t *testing.T) {
	l, c := ledgerDialsNew(map[string]Limits{})
	r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
	if !ref.ok() {
		t.Fatalf("dial refused: %+v", ref)
	}
	if got := ledgerWindowEnd(l, r); !got.IsZero() {
		t.Fatalf("window end before the splice = %v, want zero", got)
	}
	spliceNow := c.Now()
	if ref = ledgerSplice(l, r); !ref.ok() {
		t.Fatalf("splice refused: %+v", ref)
	}
	if got, want := ledgerWindowEnd(l, r), spliceNow.Add(20*time.Second); !got.Equal(want) {
		t.Fatalf("window end = %v, want %v", got, want)
	}
}

// TestLedgerShareWindow checks that the target share counts pending dials and
// spliced connections inside the window until the window ends.
func TestLedgerShareWindow(t *testing.T) {
	l, c := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
	r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
	if !ref.ok() {
		t.Fatalf("first dial refused: %+v", ref)
	}
	if _, ref = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"}); ref.limit != limitTargetShare {
		t.Fatalf("second dial = %+v, want limit %q", ref, limitTargetShare)
	}
	if ref = ledgerSplice(l, r); !ref.ok() {
		t.Fatalf("splice refused: %+v", ref)
	}
	if _, ref = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"}); ref.limit != limitTargetShare {
		t.Fatalf("dial during the window = %+v, want limit %q", ref, limitTargetShare)
	}
	c.Advance(19900 * time.Millisecond)
	if _, ref = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id3", target: "bob"}); ref.limit != limitTargetShare {
		t.Fatalf("dial at 19.9 seconds = %+v, want limit %q", ref, limitTargetShare)
	}
	c.Advance(100 * time.Millisecond)
	if _, ref = ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id3", target: "bob"}); !ref.ok() {
		t.Fatalf("dial at 20 seconds refused: %+v", ref)
	}
}

// TestLedgerShareNotCheckedAtSplice checks that a splice is never refused for
// the dialer's share.
func TestLedgerShareNotCheckedAtSplice(t *testing.T) {
	l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 4}})
	first, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"})
	if !ref.ok() {
		t.Fatalf("first dial refused: %+v", ref)
	}
	second, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id2", target: "bob"})
	if !ref.ok() {
		t.Fatalf("second dial refused: %+v", ref)
	}
	if ref = ledgerSplice(l, first); !ref.ok() {
		t.Fatalf("first splice refused: %+v", ref)
	}
	if ref = ledgerSplice(l, second); !ref.ok() {
		t.Fatalf("second splice refused: %+v", ref)
	}
}

// TestLedgerSelfDialShare checks that a dial to the user's own registration
// leaves no place in the target share.
func TestLedgerSelfDialShare(t *testing.T) {
	l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 4}})
	r, ref := ledgerDial(l, dialReq{dialer: "bob", rendezvousID: "own", target: "bob"})
	if !ref.ok() {
		t.Fatalf("self dial refused: %+v", ref)
	}
	if ref = ledgerSplice(l, r); !ref.ok() {
		t.Fatalf("self splice refused: %+v", ref)
	}
	ledgerDo(l, func() {
		tw := l.users["bob"].targetWindows["bob"]
		if tw != nil && len(tw.windows) != 0 {
			t.Fatalf("a spliced self dial left %d share windows, want none", len(tw.windows))
		}
	})
}

// TestLedgerShareRounding checks the target share at half the limit, rounded
// down and at least one.
func TestLedgerShareRounding(t *testing.T) {
	for _, tt := range []struct {
		limit int
		share int
	}{{1, 1}, {3, 1}, {5, 2}} {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: tt.limit}})
		for i := 0; i < tt.share; i++ {
			if _, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); !ref.ok() {
				t.Fatalf("limit %d: dial %d refused: %+v", tt.limit, i+1, ref)
			}
		}
		if _, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: "bob"}); ref.limit != limitTargetShare {
			t.Fatalf("limit %d: dial beyond the share = %+v, want limit %q", tt.limit, ref, limitTargetShare)
		}
	}
}

// TestLedgerSelfDialCounts checks that a spliced self-dial counts twice for the
// user and once relay-wide.
func TestLedgerSelfDialCounts(t *testing.T) {
	l, _ := ledgerDialsNew(map[string]Limits{})
	r, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "own", target: "alice"})
	if !ref.ok() {
		t.Fatalf("self dial refused: %+v", ref)
	}
	if got := ledgerHeld(l, "alice").relayedConnections; got != 1 {
		t.Fatalf("self dialer holds %d connections, want 1", got)
	}
	if ref = ledgerSplice(l, r); !ref.ok() {
		t.Fatalf("self splice refused: %+v", ref)
	}
	if got := ledgerHeld(l, "alice").relayedConnections; got != 2 {
		t.Fatalf("spliced self-dial holds %d connections, want 2", got)
	}
	if got := ledgerCountsNow(l).relayedConnections; got != 1 {
		t.Fatalf("relay-wide relayed connections = %d, want 1", got)
	}
}

// TestLedgerPerTargetIDWindowsBounded checks that the dial-rate windows keyed by
// rendezvous id stay bounded by the attempt limit when dials are refused later.
func TestLedgerPerTargetIDWindowsBounded(t *testing.T) {
	l, c := ledgerDialsNew(map[string]Limits{"alice": {AttemptsPerMinute: 3, DialsPerTargetPerMinute: 100}})
	for round := 0; round < 2; round++ {
		refused := 0
		for _, id := range []string{"a", "b", "c", "d", "e"} {
			if _, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: id, target: ""}); ref.limit == limitAttempts {
				refused++
			}
		}
		if refused != 2 {
			t.Fatalf("round %d: %d dials refused at the attempt limit, want 2", round+1, refused)
		}
		ledgerDo(l, func() {
			if st := l.users["alice"]; st != nil && len(st.perTarget) > 3 {
				t.Fatalf("round %d: per-target id windows = %d, want at most 3", round+1, len(st.perTarget))
			}
		})
		c.Advance(rateWindow + time.Second)
	}
}

// TestLedgerPendingDialsPerTarget checks that each dialer and target user pair
// admits at most maxPendingDials pending dials.
func TestLedgerPendingDialsPerTarget(t *testing.T) {
	const want = 8
	l, _ := ledgerDialsNew(map[string]Limits{})
	for _, target := range []string{"bob", "carol"} {
		for i := 0; i < want; i++ {
			if _, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: target}); !ref.ok() {
				t.Fatalf("%s pending dial %d refused: %+v", target, i+1, ref)
			}
		}
		if _, ref := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "id", target: target}); ref.limit != limitPendingDials {
			t.Fatalf("%s dial beyond the pending limit = %+v, want limit %q", target, ref, limitPendingDials)
		}
	}
}

// ledgerConcurrent counts how many of n concurrent calls are admitted.
func ledgerConcurrent(n int, f func(i int) bool) int {
	var wg sync.WaitGroup
	var mu sync.Mutex
	admitted := 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if f(i) {
				mu.Lock()
				admitted++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	return admitted
}

// TestLedgerConcurrentLastSlot checks that each limit admits exactly one of two
// concurrent requests for its last slot.
func TestLedgerConcurrentLastSlot(t *testing.T) {
	ids := []string{"a", "b"}
	t.Run("registrations", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {Registrations: 1}})
		admitted := ledgerConcurrent(2, func(int) bool {
			var r refusal
			ledgerDo(l, func() { r = l.addRegistration("alice", false) })
			return r.ok()
		})
		if admitted != 1 {
			t.Fatalf("admitted %d registrations, want 1", admitted)
		}
	})
	t.Run("the dialer's relayed connections", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"alice": {RelayedConnections: 1}})
		admitted := ledgerConcurrent(2, func(i int) bool {
			_, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: ids[i], target: "bob"})
			return r.ok()
		})
		if admitted != 1 {
			t.Fatalf("admitted %d dials, want 1", admitted)
		}
	})
	t.Run("pending dials", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{})
		for i := 0; i < maxPendingDials-1; i++ {
			if _, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: "fill", target: "bob"}); !r.ok() {
				t.Fatalf("filling dial %d refused: %+v", i+1, r)
			}
		}
		admitted := ledgerConcurrent(2, func(i int) bool {
			_, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: ids[i], target: "bob"})
			return r.ok()
		})
		if admitted != 1 {
			t.Fatalf("admitted %d dials, want 1", admitted)
		}
	})
	t.Run("the target share", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 2}})
		admitted := ledgerConcurrent(2, func(i int) bool {
			_, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: ids[i], target: "bob"})
			return r.ok()
		})
		if admitted != 1 {
			t.Fatalf("admitted %d dials, want 1", admitted)
		}
	})
	t.Run("the target's relayed connections", func(t *testing.T) {
		l, _ := ledgerDialsNew(map[string]Limits{"bob": {RelayedConnections: 1}})
		var res [2]*reservation
		for i, dialer := range []string{"alice", "carol"} {
			r, ref := ledgerDial(l, dialReq{dialer: dialer, rendezvousID: dialer, target: "bob"})
			if !ref.ok() {
				t.Fatalf("%s dial refused: %+v", dialer, ref)
			}
			res[i] = r
		}
		admitted := ledgerConcurrent(2, func(i int) bool {
			return ledgerSplice(l, res[i]).ok()
		})
		if admitted != 1 {
			t.Fatalf("admitted %d splices, want 1", admitted)
		}
	})
}

// TestLedgerConcurrentDials checks that concurrent dials for the last
// relay-wide slot admit exactly one.
func TestLedgerConcurrentDials(t *testing.T) {
	l, _ := ledgerDialsNew(map[string]Limits{})
	l.setRelayLimits(1, 1<<20)

	if admitted := ledgerConcurrent(2, func(i int) bool {
		_, r := ledgerDial(l, dialReq{dialer: "alice", rendezvousID: []string{"a", "b"}[i], target: "bob"})
		return r.ok()
	}); admitted != 1 {
		t.Fatalf("admitted %d dials, want 1", admitted)
	}
}
