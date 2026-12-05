package relayserver

import (
	"sync"
	"testing"
	"time"
)

// fakeClock is a Clock whose time a test moves by hand.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
	armed  chan struct{}
	arms   chan time.Duration
}

func newFakeClock(now time.Time) *fakeClock {
	return &fakeClock{now: now, armed: make(chan struct{}, 1), arms: make(chan time.Duration, 64)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	t := &fakeTimer{clock: c, deadline: c.now.Add(d), ch: make(chan time.Time, 1)}
	c.timers = append(c.timers, t)
	c.mu.Unlock()
	select {
	case c.armed <- struct{}{}:
	default:
	}
	select {
	case c.arms <- d:
	default:
	}
	return t
}

// Advance moves the clock forward and fires every timer that has come due.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	kept := c.timers[:0]
	for _, t := range c.timers {
		if t.stopped {
			continue
		}
		if !t.fired && !t.deadline.After(c.now) {
			t.fired = true
			t.ch <- t.deadline
		}
		if !t.fired {
			kept = append(kept, t)
		}
	}
	c.timers = kept
}

// WaitArmed blocks until a timer has been created since the last call. It fails
// the test when no timer appears within a bounded real time; it is not a way to
// wait for real time to pass.
func (c *fakeClock) WaitArmed(t *testing.T) {
	t.Helper()
	select {
	case <-c.armed:
	case <-time.After(2 * time.Second):
		t.Fatal("no timer was armed within 2 seconds")
	}
}

// WaitArmedFor blocks until a timer of duration d has been created since the
// last call. It fails the test when no such timer appears within a bounded real
// time.
func (c *fakeClock) WaitArmedFor(t *testing.T, d time.Duration) {
	t.Helper()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case got := <-c.arms:
			if got == d {
				return
			}
		case <-timeout:
			t.Fatalf("no timer of %v was armed within 2 seconds", d)
		}
	}
}

type fakeTimer struct {
	clock    *fakeClock
	deadline time.Time
	ch       chan time.Time
	stopped  bool
	fired    bool
}

func (t *fakeTimer) C() <-chan time.Time {
	return t.ch
}

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.fired || t.stopped {
		return false
	}
	t.stopped = true
	return true
}

// TestSystemClockNow checks that the system clock reads a recent time.
func TestSystemClockNow(t *testing.T) {
	if d := time.Since(SystemClock().Now()); d < 0 || d > time.Second {
		t.Fatalf("SystemClock().Now() is %v away from time.Now()", d)
	}
}

// TestSystemClockTimer checks that a system timer fires after its duration and
// that Stop reports as time.Timer.Stop does.
func TestSystemClockTimer(t *testing.T) {
	c := SystemClock()
	timer := c.NewTimer(time.Millisecond)
	select {
	case <-timer.C():
	case <-time.After(5 * time.Second):
		t.Fatal("the timer did not fire within 5 seconds")
	}
	if timer.Stop() {
		t.Fatal("Stop reported stopping a timer that had fired")
	}
	pending := c.NewTimer(time.Hour)
	if !pending.Stop() {
		t.Fatal("Stop reported not stopping a timer that had not fired")
	}
}
