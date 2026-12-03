package relay

import (
	"testing"
	"time"
)

var limitBase = time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)

// TestAttemptWindowLimit checks that a window admits a limit's worth of
// requests, refuses the next with the time until the oldest leaves, does not
// record a refused request, and admits again once the oldest has left.
func TestAttemptWindowLimit(t *testing.T) {
	var w attemptWindow
	for i := range 3 {
		if ok, _ := w.admit(limitBase.Add(time.Duration(i)*10*time.Second), 3); !ok {
			t.Fatalf("request %d refused", i+1)
		}
	}
	if ok, retry := w.admit(limitBase.Add(30*time.Second), 3); ok {
		t.Fatal("fourth request admitted")
	} else if want := 30 * time.Second; retry != want {
		t.Fatalf("retry = %v, want %v", retry, want)
	}
	if ok, retry := w.admit(limitBase.Add(59*time.Second), 3); ok {
		t.Fatal("fifth request admitted")
	} else if want := time.Second; retry != want {
		t.Fatalf("retry = %v, want %v", retry, want)
	}
	if ok, _ := w.admit(limitBase.Add(60*time.Second), 3); !ok {
		t.Fatal("request refused after the oldest left the window")
	}
}

// TestAttemptWindowRetryRoundedUp checks that the retry delay is rounded up to
// a whole millisecond.
func TestAttemptWindowRetryRoundedUp(t *testing.T) {
	var w attemptWindow
	if ok, _ := w.admit(limitBase, 1); !ok {
		t.Fatal("first request refused")
	}
	if ok, retry := w.admit(limitBase.Add(60*time.Second-600*time.Microsecond), 1); ok {
		t.Fatal("second request admitted")
	} else if want := time.Millisecond; retry != want {
		t.Fatalf("retry = %v, want %v", retry, want)
	}
}

// TestBucketBurstThenRate checks that a fresh bucket passes one second's worth
// at once and afterwards only the rate.
func TestBucketBurstThenRate(t *testing.T) {
	var b tokenBucket
	now := limitBase
	if got := b.reserve(now, 1000, 1000); got != 0 {
		t.Fatalf("first one second's worth waits %v, want 0", got)
	}
	for i := range 3 {
		if got := b.reserve(now, 1000, 1000); got != time.Second {
			t.Fatalf("request %d waits %v, want 1s", i+1, got)
		}
		now = now.Add(time.Second)
	}
}

// TestBucketSplitsLargeReservation checks that a reservation larger than one
// second's worth returns the wait for its whole size and completes.
func TestBucketSplitsLargeReservation(t *testing.T) {
	var b tokenBucket
	if got := b.reserve(limitBase, 1000, 2500); got != 1500*time.Millisecond {
		t.Fatalf("reservation of 2500 waits %v, want 1.5s", got)
	}
	now := limitBase.Add(1500 * time.Millisecond)
	if got := b.reserve(now, 1000, 1); got != time.Millisecond {
		t.Fatalf("follow-up reservation waits %v, want 1ms", got)
	}
}

// TestBucketTwoUsersLowerRate checks that a copy charged to two users is
// slowed to the lower of their rates.
func TestBucketTwoUsersLowerRate(t *testing.T) {
	for _, tt := range []struct {
		name                 string
		dialerRate, peerRate int64
	}{
		{"dialer lower", 1000, 4000},
		{"target lower", 4000, 1000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var dialer, target tokenBucket
			if got := reserveCopy(limitBase, 1000, &dialer, &target, tt.dialerRate, tt.peerRate); got != 0 {
				t.Fatalf("first copy waits %v, want 0", got)
			}
			if got := reserveCopy(limitBase, 1000, &dialer, &target, tt.dialerRate, tt.peerRate); got != time.Second {
				t.Fatalf("second copy waits %v, want 1s", got)
			}
		})
	}
}

// TestBucketSharedByTwoCopies checks that two copies of one user share its
// bucket, so the second waits for the first one's bytes to be earned.
func TestBucketSharedByTwoCopies(t *testing.T) {
	var b tokenBucket
	if got := reserveCopy(limitBase, 1000, &b, &b, 1000, 1000); got != 0 {
		t.Fatalf("first copy waits %v, want 0", got)
	}
	if got := reserveCopy(limitBase, 1000, &b, &b, 1000, 1000); got != time.Second {
		t.Fatalf("second copy waits %v, want 1s", got)
	}
	if got := reserveCopy(limitBase.Add(time.Second), 1000, &b, &b, 1000, 1000); got != time.Second {
		t.Fatalf("third copy waits %v, want 1s", got)
	}
}

// TestBucketChargesSameUserOnce checks that a copy whose two users are the
// same is charged to the bucket once.
func TestBucketChargesSameUserOnce(t *testing.T) {
	var b tokenBucket
	if got := reserveCopy(limitBase, 1500, &b, &b, 1000, 1000); got != 500*time.Millisecond {
		t.Fatalf("copy waits %v, want 0.5s", got)
	}
}

// TestBucketLoweredRate checks that a lowered rate applies to the next
// reservation.
func TestBucketLoweredRate(t *testing.T) {
	var fast tokenBucket
	if got := fast.reserve(limitBase, 1000, 1000); got != 0 {
		t.Fatalf("fast bucket first reservation waits %v, want 0", got)
	}
	if got := fast.reserve(limitBase.Add(time.Second), 1000, 1000); got != 0 {
		t.Fatalf("fast bucket second reservation waits %v, want 0", got)
	}

	var slow tokenBucket
	if got := slow.reserve(limitBase, 1000, 1000); got != 0 {
		t.Fatalf("slow bucket first reservation waits %v, want 0", got)
	}
	if got := slow.reserve(limitBase.Add(time.Second), 500, 1000); got != time.Second {
		t.Fatalf("slow bucket second reservation waits %v, want 1s", got)
	}
}

// TestSourcePrefix checks that a source is the IPv4 address or the /64 of an
// IPv6 address, with the literal prefixes the link uses.
func TestSourcePrefix(t *testing.T) {
	tests := []struct {
		name   string
		remote string
		want   string
	}{
		{"ipv4", "203.0.113.7:443", "203.0.113.7/32"},
		{"ipv4 another address", "203.0.113.8:443", "203.0.113.8/32"},
		{"ipv6 same network", "[2001:db8:1:2::1]:443", "2001:db8:1:2::/64"},
		{"ipv6 other network", "[2001:db8:1:3::1]:443", "2001:db8:1:3::/64"},
		{"ipv4-mapped ipv6", "[::ffff:203.0.113.7]:443", "203.0.113.7/32"},
		{"ipv6 with zone", "[fe80::1%eth0]:443", "fe80::/64"},
		{"no port", "203.0.113.7", ""},
		{"empty", "", ""},
		{"hostname", "example.com:443", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := sourcePrefix(tt.remote); got != tt.want {
				t.Fatalf("sourcePrefix(%q) = %q, want %q", tt.remote, got, tt.want)
			}
		})
	}
}

// TestLimitStateCounters checks that a user's counters are kept per user and
// are reachable from the state.
func TestLimitStateCounters(t *testing.T) {
	l := newLimitState()
	u := l.user("alice")
	if l.user("alice") != u {
		t.Fatal("user returned a different state")
	}
	u.registrations++
	u.relayedConnections += 2
	if got := l.user("alice").registrations; got != 1 {
		t.Fatalf("registrations = %d, want 1", got)
	}
	if got := l.user("alice").relayedConnections; got != 2 {
		t.Fatalf("relayed connections = %d, want 2", got)
	}
	if got := l.user("bob").registrations; got != 0 {
		t.Fatalf("bob's registrations = %d, want 0", got)
	}
}

// TestLimitStateAccept checks the per-source limit at accept: connections from
// one source share a count, another source is unaffected, and releasing one
// makes room.
func TestLimitStateAccept(t *testing.T) {
	l := newLimitState()
	source, admitted, beyond := l.accept("192.0.2.7:1000", 10, 2)
	if source != "192.0.2.7/32" {
		t.Fatalf("source = %q, want 192.0.2.7/32", source)
	}
	if !admitted || beyond {
		t.Fatalf("first connection admitted = %v, beyond = %v; want true, false", admitted, beyond)
	}
	if _, admitted, _ := l.accept("192.0.2.7:2000", 10, 2); !admitted {
		t.Fatal("second connection of the source refused")
	}
	if _, admitted, _ := l.accept("192.0.2.7:3000", 10, 2); admitted {
		t.Fatal("third connection of the source admitted")
	}
	if _, admitted, _ := l.accept("192.0.2.8:1000", 10, 2); !admitted {
		t.Fatal("connection of another source refused")
	}
	l.releaseSource(source)
	if _, admitted, _ := l.accept("192.0.2.7:3000", 10, 2); !admitted {
		t.Fatal("connection refused after a release")
	}
}

// TestLimitStateTotal checks the relay-wide total: connections beyond it are
// admitted only up to the answered extras, and releasing one makes room.
func TestLimitStateTotal(t *testing.T) {
	const maxConnections = 5
	l := newLimitState()
	if l.full(maxConnections) {
		t.Fatal("empty state reports full")
	}
	for i := range maxConnections {
		if _, admitted, beyond := l.accept("198.51.100.1:1000", maxConnections, 1000); !admitted || beyond {
			t.Fatalf("connection %d admitted = %v, beyond = %v; want true, false", i+1, admitted, beyond)
		}
	}
	if !l.full(maxConnections) {
		t.Fatal("state at the total does not report full")
	}
	for i := range maxAnsweredExtras {
		if _, admitted, beyond := l.accept("198.51.100.1:1000", maxConnections, 1000); !admitted || !beyond {
			t.Fatalf("extra connection %d admitted = %v, beyond = %v; want true, true", i+1, admitted, beyond)
		}
	}
	if _, admitted, _ := l.accept("198.51.100.1:1000", maxConnections, 1000); admitted {
		t.Fatal("connection admitted beyond the answered extras")
	}
	l.release(true)
	if _, admitted, beyond := l.accept("198.51.100.1:1000", maxConnections, 1000); !admitted || !beyond {
		t.Fatalf("connection after releasing an extra admitted = %v, beyond = %v; want true, true", admitted, beyond)
	}
}

// TestLimitStateAttempt checks that the state records attempts per relay user
// against the limit passed at the call.
func TestLimitStateAttempt(t *testing.T) {
	l := newLimitState()
	if ok, _ := l.admitAttempt(limitBase, "alice", 1); !ok {
		t.Fatal("first attempt refused")
	}
	if ok, retry := l.admitAttempt(limitBase.Add(time.Second), "alice", 1); ok || retry != 59*time.Second {
		t.Fatalf("second attempt: allowed = %v, retry = %v; want false, 59s", ok, retry)
	}
	if ok, _ := l.admitAttempt(limitBase, "bob", 1); !ok {
		t.Fatal("another user's attempt refused")
	}
}

// TestLimitStateBandwidth checks that bandwidth is charged per relay user
// through the state, once when both names are the same user.
func TestLimitStateBandwidth(t *testing.T) {
	l := newLimitState()
	if got := l.reserveBandwidth(limitBase, "alice", "alice", 1000, 1000, 1500); got != 500*time.Millisecond {
		t.Fatalf("same-user copy waits %v, want 0.5s", got)
	}
	if got := l.reserveBandwidth(limitBase, "bob", "carol", 4000, 1000, 1000); got != 0 {
		t.Fatalf("first two-user copy waits %v, want 0", got)
	}
	if got := l.reserveBandwidth(limitBase, "bob", "carol", 4000, 1000, 1000); got != time.Second {
		t.Fatalf("second two-user copy waits %v, want 1s", got)
	}
}
