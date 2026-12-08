package pairing

import (
	"testing"
	"time"
)

// TestRealClockNowAndTimer checks that the real clock reports the current time
// and produces timers that fire and stop.
func TestRealClockNowAndTimer(t *testing.T) {
	t.Parallel()

	c := realClock{}
	before := time.Now()
	got := c.Now()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Fatalf("Now() = %s, want a value between %s and %s", got, before, after)
	}

	fired := c.NewTimer(time.Millisecond)
	select {
	case <-fired.C():
	case <-time.After(testWaitBound):
		t.Fatal("NewTimer(1ms) did not fire")
	}

	stopped := c.NewTimer(time.Hour)
	if !stopped.Stop() {
		t.Fatal("Stop() on a running timer = false, want true")
	}
	if stopped.Stop() {
		t.Fatal("second Stop() = true, want false")
	}
	if stopped.C() == nil {
		t.Fatal("C() = nil, want the timer channel")
	}
}
