package relay

import (
	"math"
	"net/netip"
	"time"
)

const (
	attemptWindowLength = 60 * time.Second
	maxAnsweredExtras   = 64
)

// userState holds one relay user's live limit counts: registrations, relayed
// connections (joined and pending), the requests of the last 60 seconds and
// the bandwidth bucket. It carries no lock; the server guards it with its
// state mutex.
type userState struct {
	registrations      int
	relayedConnections int
	attempts           attemptWindow
	bucket             tokenBucket
}

// attemptWindow is a relay user's sliding 60-second window of registration
// and dial requests, oldest first. It carries no lock.
type attemptWindow struct {
	times []time.Time
}

// admit records a request at now and reports whether it is allowed under
// limit requests in the window. A refused request is not recorded; retryAfter
// is then the time until the oldest recorded request leaves the window,
// rounded up to a whole millisecond.
func (w *attemptWindow) admit(now time.Time, limit int) (allowed bool, retryAfter time.Duration) {
	cutoff := now.Add(-attemptWindowLength)
	kept := w.times[:0]
	for _, t := range w.times {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	w.times = kept
	if len(w.times) >= limit {
		return false, roundUp(w.times[0].Add(attemptWindowLength).Sub(now), time.Millisecond)
	}
	w.times = append(w.times, now)
	return true, 0
}

// roundUp returns d rounded up to a multiple of unit; zero or negative
// durations stay zero.
func roundUp(d, unit time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return (d + unit - 1) / unit * unit
}

// tokenBucket is a relay user's bandwidth allowance: bytes that refill at the
// user's rate and hold at most one second's worth. A reservation takes n
// bytes at once even beyond that capacity and the bucket then goes into debt,
// so the wait the bucket reports is the time the copy must let pass to stay
// within the rate. It carries no lock.
type tokenBucket struct {
	tokens float64
	last   time.Time
}

// reserve charges n bytes to the bucket at now, with rate bytes per second,
// and returns how long the copy must wait before those bytes fit the user's
// rate. A reservation larger than one second's worth is split across that
// capacity and still completes.
func (b *tokenBucket) reserve(now time.Time, rate int64, n int64) time.Duration {
	if rate < 1 {
		rate = 1
	}
	capacity := float64(rate)
	if b.last.IsZero() {
		b.tokens = capacity
	} else if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = math.Min(capacity, b.tokens+elapsed*float64(rate))
	}
	b.last = now
	if n <= 0 {
		return 0
	}
	b.tokens -= float64(n)
	if b.tokens >= 0 {
		return 0
	}
	return time.Duration(math.Ceil(-b.tokens / float64(rate) * float64(time.Second)))
}

// reserveCopy charges n bytes at now to the buckets of the dialer's and the
// target's relay users, charging once when both are the same user, and
// returns the longer of their waits.
func reserveCopy(now time.Time, n int64, dialer, target *tokenBucket, dialerRate, targetRate int64) time.Duration {
	if dialer == target {
		return dialer.reserve(now, dialerRate, n)
	}
	return max(dialer.reserve(now, dialerRate, n), target.reserve(now, targetRate, n))
}

// sourcePrefix returns the limit source of a remote host:port address: the
// IPv4 address as a /32 prefix, or the IPv6 address without zone masked to
// /64. It returns "" when the address does not parse.
func sourcePrefix(remote string) string {
	ap, err := netip.ParseAddrPort(remote)
	if err != nil {
		return ""
	}
	addr := ap.Addr().Unmap()
	if addr.Is4() {
		return netip.PrefixFrom(addr, 32).Masked().String()
	}
	return netip.PrefixFrom(addr.WithZone(""), 64).Masked().String()
}

// limitState is the relay's limit accounting: each relay user's counters, the
// unauthenticated connections of each source, and the relay-wide connection
// counts. It carries no lock; the server calls it under its state mutex and
// lets bandwidth waits happen outside it.
type limitState struct {
	users   map[string]*userState
	sources map[string]int
	open    int
	extras  int
	// throttledWaiting counts the relayed connections waiting for bandwidth
	// now, for the status record.
	throttledWaiting int
}

func newLimitState() *limitState {
	return &limitState{
		users:   make(map[string]*userState),
		sources: make(map[string]int),
	}
}

// user returns the counters of the named relay user, creating them on first
// use.
func (l *limitState) user(name string) *userState {
	u := l.users[name]
	if u == nil {
		u = &userState{}
		l.users[name] = u
	}
	return u
}

// admitAttempt records a registration or dial request of the named relay user
// at now and reports whether it is allowed under limit requests per minute.
func (l *limitState) admitAttempt(now time.Time, name string, limit int) (bool, time.Duration) {
	return l.user(name).attempts.admit(now, limit)
}

// reserveBandwidth charges n bytes at now to the named relay users' bandwidth
// buckets and returns the time the copy must wait.
func (l *limitState) reserveBandwidth(now time.Time, dialer, target string, dialerRate, targetRate int64, n int64) time.Duration {
	d, t := l.user(dialer), l.user(target)
	return reserveCopy(now, n, &d.bucket, &t.bucket, dialerRate, targetRate)
}

// accept decides whether a connection accepted from remote may proceed at TCP
// accept. It returns the connection's source, whether it was admitted, and
// whether it was taken beyond maxConnections and must therefore be answered
// UNAVAILABLE after its ClientHello. A connection refused at accept is not
// counted; an admitted one is released with release, and its source with
// releaseSource once its key is valid or it closes unauthenticated.
func (l *limitState) accept(remote string, maxConnections, maxPerSource int) (source string, admitted, beyond bool) {
	source = sourcePrefix(remote)
	if l.open >= maxConnections {
		if l.extras >= maxAnsweredExtras {
			return source, false, false
		}
		beyond = true
	}
	if l.sources[source] >= maxPerSource {
		return source, false, false
	}
	l.open++
	if beyond {
		l.extras++
	}
	l.sources[source]++
	return source, true, beyond
}

// releaseSource stops counting one connection of source as unauthenticated.
func (l *limitState) releaseSource(source string) {
	if n := l.sources[source] - 1; n > 0 {
		l.sources[source] = n
	} else {
		delete(l.sources, source)
	}
}

// release drops one open connection; beyond reports whether it was taken
// beyond maxConnections.
func (l *limitState) release(beyond bool) {
	l.open--
	if beyond {
		l.extras--
	}
}

// full reports whether maxConnections connections are open, leaving none for
// an accept leg.
func (l *limitState) full(maxConnections int) bool {
	return l.open >= maxConnections
}
