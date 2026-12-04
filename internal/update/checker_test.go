package update

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeScheduler is an AfterFunc that records timers and fires them on demand,
// so the tests never wait on the wall clock.
type fakeScheduler struct {
	mu     sync.Mutex
	timers []*fakeTimer
}

type fakeTimer struct {
	sched     *fakeScheduler
	delay     time.Duration
	f         func()
	stopped   bool
	fired     bool
	stoppedCh chan struct{}
}

func newFakeScheduler() *fakeScheduler { return &fakeScheduler{} }

func (s *fakeScheduler) AfterFunc(d time.Duration, f func()) Timer {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &fakeTimer{sched: s, delay: d, f: f, stoppedCh: make(chan struct{})}
	s.timers = append(s.timers, t)
	return t
}

func (s *fakeScheduler) lastTimer() *fakeTimer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.timers[len(s.timers)-1]
}

func (s *fakeScheduler) pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, t := range s.timers {
		if !t.stopped && !t.fired {
			n++
		}
	}
	return n
}

// next marks the earliest pending timer fired and returns it.
func (s *fakeScheduler) next() *fakeTimer {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, candidate := range s.timers {
		if !candidate.stopped && !candidate.fired {
			candidate.fired = true
			return candidate
		}
	}
	return nil
}

func (s *fakeScheduler) fire(t *testing.T) {
	t.Helper()
	due := s.next()
	if due == nil {
		t.Fatal("fakeScheduler: no pending timer")
	}
	due.f()
}

func (t *fakeTimer) Stop() bool {
	t.sched.mu.Lock()
	defer t.sched.mu.Unlock()
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	close(t.stoppedCh)
	return true
}

// syncScheduler is an AfterFunc that runs its callback before returning for a
// bounded number of calls, modelling one that fires synchronously or a zero
// delay that fires under load, and leaves the later calls pending.
type syncScheduler struct {
	mu        sync.Mutex
	syncCalls int
	timers    []*syncTimer
}

func newSyncScheduler(syncCalls int) *syncScheduler {
	return &syncScheduler{syncCalls: syncCalls}
}

func (s *syncScheduler) AfterFunc(_ time.Duration, f func()) Timer {
	s.mu.Lock()
	fire := s.syncCalls > 0
	if fire {
		s.syncCalls--
	}
	t := &syncTimer{stoppedCh: make(chan struct{})}
	s.timers = append(s.timers, t)
	s.mu.Unlock()

	if fire {
		t.markFired()
		f()
	}
	return t
}

// lastTimer returns the timer the scheduler returned last.
func (s *syncScheduler) lastTimer() *syncTimer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.timers[len(s.timers)-1]
}

// syncTimer is a Timer that records whether it fired or was stopped.
type syncTimer struct {
	mu        sync.Mutex
	fired     bool
	stopped   bool
	stoppedCh chan struct{}
}

func (t *syncTimer) markFired() {
	t.mu.Lock()
	t.fired = true
	t.mu.Unlock()
}

func (t *syncTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	close(t.stoppedCh)
	return true
}

// TestCheckerSchedulesTheFirstCheckAfterTheInitialDelay checks the first
// period and that the next period uses the default interval.
func TestCheckerSchedulesTheFirstCheckAfterTheInitialDelay(t *testing.T) {
	sched := newFakeScheduler()
	lookups := 0
	c := NewChecker(CheckerOptions{
		Version: "0.1.1",
		Enabled: func() bool { return true },
		Lookup: func(context.Context) (Release, error) {
			lookups++
			return Release{Version: "0.1.2", URL: "https://example.test/release"}, nil
		},
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx)

	if got, want := sched.lastTimer().delay, checkInitialDelay(); got != want {
		t.Fatalf("first check scheduled after %v, want %v", got, want)
	}
	if lookups != 0 {
		t.Fatalf("lookups = %d before the first period, want 0", lookups)
	}

	sched.fire(t)
	if lookups != 1 {
		t.Fatalf("lookups = %d after the first period, want 1", lookups)
	}
	if got, want := sched.lastTimer().delay, checkDefaultInterval; got != want {
		t.Fatalf("next check scheduled after %v, want the default %v", got, want)
	}
}

// TestCheckerSkipsNonReleaseVersions checks that Start schedules nothing for
// a build that is not a formal release.
func TestCheckerSkipsNonReleaseVersions(t *testing.T) {
	for _, version := range []string{"", "dev", "e2e", "0.1.0-SNAPSHOT"} {
		t.Run(version, func(t *testing.T) {
			sched := newFakeScheduler()
			lookups := 0
			c := NewChecker(CheckerOptions{
				Version: version,
				Enabled: func() bool { return true },
				Lookup: func(context.Context) (Release, error) {
					lookups++
					return Release{}, nil
				},
				AfterFunc: sched.AfterFunc,
			})
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			c.Start(ctx)

			if got := sched.pending(); got != 0 {
				t.Fatalf("pending timers = %d for version %q, want none", got, version)
			}
			if lookups != 0 {
				t.Fatalf("lookups = %d for version %q, want none", lookups, version)
			}
		})
	}
}

// TestCheckerUsesChangedIntervalAfterNextPeriod checks that an interval
// changed between periods applies from the period after the next check.
func TestCheckerUsesChangedIntervalAfterNextPeriod(t *testing.T) {
	sched := newFakeScheduler()
	interval := time.Duration(0)
	lookups := 0
	c := NewChecker(CheckerOptions{
		Version:   "0.1.1",
		Enabled:   func() bool { return true },
		Interval:  func() time.Duration { return interval },
		Lookup:    func(context.Context) (Release, error) { lookups++; return Release{Version: "0.1.2"}, nil },
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx)

	sched.fire(t)
	if lookups != 1 {
		t.Fatalf("lookups = %d after the first period, want 1", lookups)
	}
	if got, want := sched.lastTimer().delay, checkDefaultInterval; got != want {
		t.Fatalf("next check scheduled after %v, want the default %v", got, want)
	}

	interval = 2 * time.Hour
	sched.fire(t)
	if lookups != 2 {
		t.Fatalf("lookups = %d after the second period, want 2", lookups)
	}
	if got, want := sched.lastTimer().delay, 2*time.Hour; got != want {
		t.Fatalf("check after the change scheduled after %v, want %v", got, want)
	}
}

// TestCheckerDisabledSkipsLookups checks that a disabled check makes no lookup
// and still schedules the next period, so re-enabling takes effect.
func TestCheckerDisabledSkipsLookups(t *testing.T) {
	sched := newFakeScheduler()
	enabled := false
	lookups := 0
	c := NewChecker(CheckerOptions{
		Version:   "0.1.1",
		Enabled:   func() bool { return enabled },
		Lookup:    func(context.Context) (Release, error) { lookups++; return Release{Version: "0.1.2"}, nil },
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx)

	sched.fire(t)
	if lookups != 0 {
		t.Fatalf("lookups = %d while disabled, want none", lookups)
	}
	if got := sched.pending(); got != 1 {
		t.Fatalf("pending timers = %d while disabled, want the next period scheduled", got)
	}

	enabled = true
	sched.fire(t)
	if lookups != 1 {
		t.Fatalf("lookups = %d after re-enabling, want 1", lookups)
	}
}

// TestCheckerFailedLookupCallsLookupFailedOnceAndKeepsTheResult checks that a
// failed lookup reports once and leaves the previous result in place.
func TestCheckerFailedLookupCallsLookupFailedOnceAndKeepsTheResult(t *testing.T) {
	sched := newFakeScheduler()
	fail := false
	lookups := 0
	var failures []error
	c := NewChecker(CheckerOptions{
		Version: "0.1.1",
		Enabled: func() bool { return true },
		Lookup: func(context.Context) (Release, error) {
			lookups++
			if fail {
				return Release{}, errors.New("network is down")
			}
			return Release{Version: "0.1.2", URL: "https://example.test/release"}, nil
		},
		AfterFunc:    sched.AfterFunc,
		LookupFailed: func(err error) { failures = append(failures, err) },
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx)

	sched.fire(t)
	if v, u := c.Available(); v != "0.1.2" || u != "https://example.test/release" {
		t.Fatalf("Available = (%q, %q) after the first check, want the release", v, u)
	}

	fail = true
	sched.fire(t)
	if lookups != 2 {
		t.Fatalf("lookups = %d, want 2", lookups)
	}
	if len(failures) != 1 {
		t.Fatalf("LookupFailed called %d times, want once", len(failures))
	}
	if got := failures[0].Error(); got != "network is down" {
		t.Fatalf("LookupFailed got %q, want the lookup error", got)
	}
	if v, u := c.Available(); v != "0.1.2" || u != "https://example.test/release" {
		t.Fatalf("Available = (%q, %q) after the failed check, want the previous result", v, u)
	}
}

// TestCheckerIntervalFloor checks that an interval below one hour, zero
// included, schedules 24 hours.
func TestCheckerIntervalFloor(t *testing.T) {
	cases := []struct {
		interval time.Duration
		want     time.Duration
	}{
		{0, 24 * time.Hour},
		{59 * time.Minute, 24 * time.Hour},
		{time.Hour, time.Hour},
		{2 * time.Hour, 2 * time.Hour},
	}
	for _, tc := range cases {
		t.Run(tc.interval.String(), func(t *testing.T) {
			sched := newFakeScheduler()
			c := NewChecker(CheckerOptions{
				Version:   "0.1.1",
				Enabled:   func() bool { return true },
				Interval:  func() time.Duration { return tc.interval },
				Lookup:    func(context.Context) (Release, error) { return Release{Version: "0.1.2"}, nil },
				AfterFunc: sched.AfterFunc,
			})
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			c.Start(ctx)

			sched.fire(t)
			if got := sched.lastTimer().delay; got != tc.want {
				t.Fatalf("interval %v scheduled after %v, want %v", tc.interval, got, tc.want)
			}
		})
	}
}

// TestCheckerAvailableIsEmptyWhileDisabled checks that Available hides the
// result while the check is off and shows it again when it is on.
func TestCheckerAvailableIsEmptyWhileDisabled(t *testing.T) {
	sched := newFakeScheduler()
	enabled := true
	lookups := 0
	c := NewChecker(CheckerOptions{
		Version: "0.1.1",
		Enabled: func() bool { return enabled },
		Lookup: func(context.Context) (Release, error) {
			lookups++
			return Release{Version: "0.1.2", URL: "https://example.test/release"}, nil
		},
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx)
	sched.fire(t)

	enabled = false
	if v, u := c.Available(); v != "" || u != "" {
		t.Fatalf("Available = (%q, %q) while disabled, want empty", v, u)
	}

	enabled = true
	if v, u := c.Available(); v != "0.1.2" || u != "https://example.test/release" {
		t.Fatalf("Available = (%q, %q) after re-enabling, want the stored result", v, u)
	}
	if lookups != 1 {
		t.Fatalf("lookups = %d, want the result shown without a new lookup", lookups)
	}
}

// TestCheckerClearEmptiesTheResult checks that Clear forgets the result.
func TestCheckerClearEmptiesTheResult(t *testing.T) {
	sched := newFakeScheduler()
	c := NewChecker(CheckerOptions{
		Version: "0.1.1",
		Enabled: func() bool { return true },
		Lookup: func(context.Context) (Release, error) {
			return Release{Version: "0.1.2", URL: "https://example.test/release"}, nil
		},
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx)
	sched.fire(t)

	c.Clear()
	if v, u := c.Available(); v != "" || u != "" {
		t.Fatalf("Available = (%q, %q) after Clear, want empty", v, u)
	}
}

// TestCheckerWorksBeforeStart checks that Available and Clear work when no
// check has been started.
func TestCheckerWorksBeforeStart(t *testing.T) {
	c := NewChecker(CheckerOptions{
		Version: "0.1.1",
		Enabled: func() bool { return true },
	})
	if v, u := c.Available(); v != "" || u != "" {
		t.Fatalf("Available = (%q, %q) before Start, want empty", v, u)
	}
	c.Clear()
	if v, u := c.Available(); v != "" || u != "" {
		t.Fatalf("Available = (%q, %q) after Clear before Start, want empty", v, u)
	}
}

// TestCheckerCancelStopsPendingTimer checks that cancelling the context stops
// the scheduled check.
func TestCheckerCancelStopsPendingTimer(t *testing.T) {
	sched := newFakeScheduler()
	c := NewChecker(CheckerOptions{
		Version:   "0.1.1",
		Enabled:   func() bool { return true },
		Lookup:    func(context.Context) (Release, error) { return Release{}, nil },
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	c.Start(ctx)

	pending := sched.lastTimer()
	cancel()
	select {
	case <-pending.stoppedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("cancelling the context did not stop the pending timer")
	}
}

// TestCheckerCancelStopsTimerScheduledInsideSynchronousCallback checks that a
// timer scheduled while an earlier callback is still running is stopped when
// the context is cancelled. The callback runs before AfterFunc returns, so
// tick schedules the next period before the outer schedule records its timer.
func TestCheckerCancelStopsTimerScheduledInsideSynchronousCallback(t *testing.T) {
	sched := newSyncScheduler(3)
	c := NewChecker(CheckerOptions{
		Version:   "0.1.1",
		Enabled:   func() bool { return true },
		Lookup:    func(context.Context) (Release, error) { return Release{Version: "0.1.2"}, nil },
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	c.Start(ctx)

	pending := sched.lastTimer()
	cancel()
	select {
	case <-pending.stoppedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("cancelling the context did not stop the timer scheduled inside the callback")
	}
}

// TestCheckerConcurrentAvailableAndClear checks that reads and Clear do not
// race with a running check.
func TestCheckerConcurrentAvailableAndClear(t *testing.T) {
	sched := newFakeScheduler()
	c := NewChecker(CheckerOptions{
		Version:   "0.1.1",
		Enabled:   func() bool { return true },
		Lookup:    func(context.Context) (Release, error) { return Release{Version: "0.1.2"}, nil },
		AfterFunc: sched.AfterFunc,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			due := sched.next()
			if due == nil {
				return
			}
			due.f()
		}
	}()
	for i := 0; i < 200; i++ {
		c.Available()
		c.Clear()
	}
	<-done
}
