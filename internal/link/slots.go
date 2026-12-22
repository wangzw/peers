package link

import (
	"context"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

// roundSlotLimit is the fixed number of rounds that may run at once across all
// peers of one Link.
const roundSlotLimit = 4

// roundSlotWaiter is one round waiting for a round slot.
type roundSlotWaiter struct {
	rec  *record
	due  time.Time
	seq  uint64
	done chan struct{}
	// granted and abandoned are guarded by Link.mu; done is closed when either
	// is set.
	granted   bool
	abandoned bool
}

// roundSlotPool is the Link's first-in-first-out counting semaphore of round
// slots, ordered by due time and then arrival; guarded by Link.mu.
type roundSlotPool struct {
	held    int
	seq     uint64
	waiters []*roundSlotWaiter
}

// acquireRoundSlot waits for one of the Link's 4 round slots, first in first out
// by due time. ok is false when the wait was abandoned: rec's redial window ended,
// a connection with the peer was installed, rec was dropped or rebuilt, or the
// Link closed. release returns the slot; call it once when the round ends in an
// installed connection or in failure.
func (l *Link) acquireRoundSlot(ctx context.Context, rec *record, due time.Time) (release func(), ok bool) {
	l.mu.Lock()
	if ctx.Err() != nil || !l.roundSlotRecordLiveLocked(rec) || rec.windowEnded(l.clock.Now()) {
		l.mu.Unlock()
		return nil, false
	}
	if l.roundSlots.held < roundSlotLimit {
		l.roundSlots.held++
		l.mu.Unlock()
		return l.roundSlotReleaser(), true
	}
	w := &roundSlotWaiter{rec: rec, due: due, seq: l.roundSlots.seq, done: make(chan struct{})}
	l.roundSlots.seq++
	l.roundSlots.waiters = append(l.roundSlots.waiters, w)
	l.mu.Unlock()

	for {
		windowEnd := l.roundSlotWindowEnd(rec)
		var windowC chan struct{}
		var stop func() bool
		if !windowEnd.IsZero() {
			windowC = make(chan struct{})
			d := windowEnd.Sub(l.clock.Now())
			if d <= 0 {
				close(windowC)
			} else {
				var once sync.Once
				stop = l.clock.AfterFunc(d, func() { once.Do(func() { close(windowC) }) })
			}
		}
		select {
		case <-w.done:
		case <-ctx.Done():
		case <-windowC:
		}
		if stop != nil {
			stop()
		}

		l.mu.Lock()
		if w.granted && !w.abandoned {
			if ctx.Err() != nil || !l.roundSlotRecordLiveLocked(rec) || rec.windowEnded(l.clock.Now()) {
				l.releaseRoundSlotLocked()
				l.mu.Unlock()
				return nil, false
			}
			l.mu.Unlock()
			return l.roundSlotReleaser(), true
		}
		if w.abandoned {
			l.mu.Unlock()
			return nil, false
		}
		if ctx.Err() != nil || !l.roundSlotRecordLiveLocked(rec) || rec.windowEnded(l.clock.Now()) {
			l.abandonRoundSlotWaiterLocked(w)
			l.mu.Unlock()
			return nil, false
		}
		// The window moved later while this waiter slept; wait for the new end.
		l.mu.Unlock()
	}
}

// roundSlotRecordLiveLocked reports whether rec still covers the peer with no
// connection installed and the Link is open.
func (l *Link) roundSlotRecordLiveLocked(rec *record) bool {
	return !l.closed && l.records[rec.fp] == rec && rec.conn == nil
}

// roundSlotWindowEnd returns the current end of rec's dialer redial window, or
// zero when none is open.
func (l *Link) roundSlotWindowEnd(rec *record) time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.records[rec.fp] != rec || rec.role != pairing.RoleDialer {
		return time.Time{}
	}
	return rec.redialUntil
}

// roundSlotReleaser returns the release function of one acquired slot.
func (l *Link) roundSlotReleaser() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			l.releaseRoundSlotLocked()
			l.mu.Unlock()
		})
	}
}

// releaseRoundSlotLocked returns one held slot, granting it to the pending
// waiter that became due earliest. The caller holds l.mu.
func (l *Link) releaseRoundSlotLocked() {
	if l.roundSlots.held == 0 {
		return
	}
	if w := l.nextRoundSlotWaiterLocked(); w != nil {
		w.granted = true
		close(w.done)
		return
	}
	l.roundSlots.held--
}

// nextRoundSlotWaiterLocked removes and returns the pending waiter with the
// earliest due time, ties in arrival order. The caller holds l.mu.
func (l *Link) nextRoundSlotWaiterLocked() *roundSlotWaiter {
	best := -1
	for i, w := range l.roundSlots.waiters {
		if best < 0 || w.due.Before(l.roundSlots.waiters[best].due) ||
			(w.due.Equal(l.roundSlots.waiters[best].due) && w.seq < l.roundSlots.waiters[best].seq) {
			best = i
		}
	}
	if best < 0 {
		return nil
	}
	w := l.roundSlots.waiters[best]
	l.roundSlots.waiters = append(l.roundSlots.waiters[:best], l.roundSlots.waiters[best+1:]...)
	return w
}

// abandonRoundSlotWaiterLocked removes a pending waiter and wakes its
// acquisition with ok false. The caller holds l.mu.
func (l *Link) abandonRoundSlotWaiterLocked(w *roundSlotWaiter) {
	if w.abandoned || w.granted {
		return
	}
	w.abandoned = true
	close(w.done)
	for i, cur := range l.roundSlots.waiters {
		if cur == w {
			l.roundSlots.waiters = append(l.roundSlots.waiters[:i], l.roundSlots.waiters[i+1:]...)
			break
		}
	}
}

// abandonRoundWaitersPeerLocked abandons every pending acquisition of peer;
// the caller holds l.mu.
func (l *Link) abandonRoundWaitersPeerLocked(peer Fingerprint) {
	for _, w := range append([]*roundSlotWaiter(nil), l.roundSlots.waiters...) {
		if w.rec.fp == peer {
			l.abandonRoundSlotWaiterLocked(w)
		}
	}
}

// abandonAllRoundWaitersLocked abandons every pending acquisition; the caller
// holds l.mu.
func (l *Link) abandonAllRoundWaitersLocked() {
	for _, w := range append([]*roundSlotWaiter(nil), l.roundSlots.waiters...) {
		l.abandonRoundSlotWaiterLocked(w)
	}
}

// roundAbandoned translates an abandoned slot wait into the round's outcome:
// it stops the record when its redial window ended, and otherwise ends the
// round in failure so the loop continues with any new window.
func (l *Link) roundAbandoned(ctx context.Context, rec *record) dialOutcome {
	l.mu.Lock()
	if l.closed || l.records[rec.fp] != rec || rec.conn != nil {
		l.mu.Unlock()
		return roundRejected
	}
	if rec.windowEnded(l.clock.Now()) {
		info, ok := l.stopLocked(rec, rec.redialUntil)
		l.mu.Unlock()
		if ok {
			l.logStopped(info)
		}
		return roundStopped
	}
	l.mu.Unlock()
	return roundFailed
}
