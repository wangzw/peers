//go:build !peers_testenv

package update

import (
	"context"
	"testing"
	"time"
)

// TestUpdateCheckInitialDelayIgnoresTestOverrideInReleaseBuild checks that a
// release build ignores the test override even when the variable is set.
func TestUpdateCheckInitialDelayIgnoresTestOverrideInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_UPDATE_INITIAL_DELAY", "1ms")
	if got, want := checkInitialDelay(), time.Minute; got != want {
		t.Fatalf("checkInitialDelay() = %v, want the release default %v", got, want)
	}
}

// TestUpdateCheckDefaultInitialDelayIsOneMinute checks that a release build
// schedules the first check after exactly one minute.
func TestUpdateCheckDefaultInitialDelayIsOneMinute(t *testing.T) {
	sched := newFakeScheduler()
	c := NewChecker(CheckerOptions{
		Version:   "0.1.1",
		Enabled:   func() bool { return true },
		Lookup:    func(context.Context) (Release, error) { return Release{}, nil },
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx)

	if got, want := sched.lastTimer().delay, time.Minute; got != want {
		t.Fatalf("first check scheduled after %v, want %v", got, want)
	}
}
