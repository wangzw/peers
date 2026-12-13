package relay

import (
	"context"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// bucket is a token bucket that refills continuously at a rate and holds at
// most one second's worth.
type bucket struct {
	tokens float64
	last   time.Time
	init   bool
}

// reservePart takes one part of at most one second's worth from the bucket at
// rate and returns how long the caller must wait for it.
func (b *bucket) reservePart(now time.Time, rate int64, part int) time.Duration {
	if rate < 1 {
		rate = 1
	}
	b.refill(now, rate)
	b.tokens -= float64(part)
	if b.tokens >= 0 {
		return 0
	}
	return time.Duration(-b.tokens / float64(rate) * float64(time.Second))
}

// refill brings the bucket up to now at rate, holding at most one second's
// worth.
func (b *bucket) refill(now time.Time, rate int64) {
	capacity := float64(rate)
	if !b.init {
		b.tokens = capacity
		b.last = now
		b.init = true
		return
	}
	if now.After(b.last) {
		b.tokens += now.Sub(b.last).Seconds() * float64(rate)
		b.last = now
	}
	if b.tokens > capacity {
		b.tokens = capacity
	}
}

// capTo holds the bucket to at most one second's worth at rate.
func (b *bucket) capTo(rate int64) {
	if capacity := float64(rate); b.tokens > capacity {
		b.tokens = capacity
	}
}

// refund returns n bytes to the bucket.
func (b *bucket) refund(n int) {
	b.tokens += float64(n)
}

// takeBandwidth charges cost, at least the minimum message cost, to the
// direction's own bucket, then to the user's bucket and then to the relay-wide
// bucket, and returns the time spent waiting for all three. The direction's
// bucket refills at the rate user sends over one connection of purpose. Each
// bucket is charged in parts of at most one second's worth. A context that ends
// during a wait returns its error, the time waited so far and the part being
// waited for.
func (l *ledger) takeBandwidth(ctx context.Context, user string, purpose relayproto.Purpose, conn *bucket, cost int) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if cost < minMessageCost {
		cost = minMessageCost
	}

	l.mu.Lock()
	st := l.user(user)
	st.charging++
	l.mu.Unlock()

	waited, err := l.takeParts(ctx, conn, false, func() int64 { return l.connectionRate(user, purpose) }, cost)
	if err == nil {
		var userWaited time.Duration
		userWaited, err = l.takeParts(ctx, &st.bucket, false, func() int64 { return l.limitsFor(user).Bandwidth }, cost)
		waited += userWaited
	}
	if err == nil {
		var relayWaited time.Duration
		relayWaited, err = l.takeParts(ctx, &l.relayBucket, true, func() int64 { return l.relayBandwidth }, cost)
		waited += relayWaited
	}

	l.mu.Lock()
	st.charging--
	now := l.clock.Now()
	l.maybeDrop(user, now)
	l.sweep(now)
	l.mu.Unlock()
	return waited, err
}

// connectionRate returns the rate at which one relayed connection of purpose
// charges the sending side of user: the user's per-type per-connection limit.
func (l *ledger) connectionRate(user string, purpose relayproto.Purpose) int64 {
	lim := l.limitsFor(user)
	if purpose == relayproto.PurposeFile {
		return lim.FileConnectionBandwidth
	}
	return lim.LinkConnectionBandwidth
}

// takeParts reserves cost from b in parts of at most one second's worth at the
// rate rate reports now. It reserves a part, waits for it, and only then
// reserves the next, so a context that ends during a wait returns only the part
// it was waiting for. relay says whether b is the relay-wide bucket.
func (l *ledger) takeParts(ctx context.Context, b *bucket, relay bool, rate func() int64, cost int) (time.Duration, error) {
	var waited time.Duration
	remaining := cost
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return waited, err
		}
		l.mu.Lock()
		r := rate()
		if r < 1 {
			r = 1
		}
		part := remaining
		if int64(part) > r {
			part = int(r)
		}
		wait := b.reservePart(l.clock.Now(), r, part)
		l.mu.Unlock()

		if wait > 0 {
			l.startBandwidthWait(relay)
			elapsed, err := l.sleep(ctx, wait)
			l.endBandwidthWait(relay)
			if err != nil {
				l.mu.Lock()
				refillRate := rate()
				if refillRate < 1 {
					refillRate = 1
				}
				b.refill(l.clock.Now(), refillRate)
				b.refund(part)
				b.capTo(refillRate)
				l.mu.Unlock()
				return waited + elapsed, err
			}
			waited += elapsed
		}
		remaining -= part
	}
	return waited, nil
}

// startBandwidthWait counts a caller that starts waiting, on the relay-wide
// bucket when relay is true.
func (l *ledger) startBandwidthWait(relay bool) {
	l.mu.Lock()
	l.bandwidthWaits++
	if relay {
		l.relayBandwidthWaits++
	}
	l.mu.Unlock()
}

// endBandwidthWait ends the wait startBandwidthWait began.
func (l *ledger) endBandwidthWait(relay bool) {
	l.mu.Lock()
	l.bandwidthWaits--
	if relay {
		l.relayBandwidthWaits--
	}
	l.mu.Unlock()
}

// sleep waits for d on the ledger's clock and reports the time that passed, or
// the context's error when it ends first.
func (l *ledger) sleep(ctx context.Context, d time.Duration) (time.Duration, error) {
	if d <= 0 {
		return 0, nil
	}
	start := l.clock.Now()
	t := l.clock.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C():
		return l.clock.Now().Sub(start), nil
	case <-ctx.Done():
		return l.clock.Now().Sub(start), ctx.Err()
	}
}
