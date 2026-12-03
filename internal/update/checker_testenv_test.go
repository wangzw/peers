//go:build peers_testenv

package update

import (
	"context"
	"testing"
	"time"
)

// TestUpdateCheckInitialDelayUsesTestOverride checks that a peers_testenv build
// reads the override as a Go duration.
func TestUpdateCheckInitialDelayUsesTestOverride(t *testing.T) {
	t.Setenv(testUpdateInitialDelayEnv, "3s")
	if got, want := checkInitialDelay(), 3*time.Second; got != want {
		t.Fatalf("checkInitialDelay() = %v with the override, want %v", got, want)
	}
}

// TestUpdateCheckInitialDelayFallsBackWhenInvalid checks that an unset,
// unparsable or non-positive override keeps the one-minute default.
func TestUpdateCheckInitialDelayFallsBackWhenInvalid(t *testing.T) {
	for _, value := range []string{"", "not-a-duration", "5", "0s", "-1s"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(testUpdateInitialDelayEnv, value)
			if got, want := checkInitialDelay(), time.Minute; got != want {
				t.Fatalf("checkInitialDelay() = %v for %q, want the default %v", got, value, want)
			}
		})
	}
}

// TestUpdateCheckInitialDelaySchedulesTheFirstCheck checks that Start uses the
// overridden delay for the first check.
func TestUpdateCheckInitialDelaySchedulesTheFirstCheck(t *testing.T) {
	t.Setenv(testUpdateInitialDelayEnv, "7s")
	sched := newFakeScheduler()
	c := NewChecker(CheckerOptions{
		Version:   "0.1.1",
		Enabled:   func() bool { return true },
		Interval:  func() time.Duration { return time.Hour },
		Lookup:    func(context.Context) (Release, error) { return Release{}, nil },
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx)

	if got, want := sched.lastTimer().delay, 7*time.Second; got != want {
		t.Fatalf("first check scheduled after %v, want the override %v", got, want)
	}
}
