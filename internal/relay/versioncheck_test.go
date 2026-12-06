package relay

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/update"
)

// checkScheduler replaces the checker's timer so a test fires checks on
// command and reads the delay the checker scheduled.
type checkScheduler struct {
	mu     sync.Mutex
	timers []*checkTimer
}

type checkTimer struct {
	d     time.Duration
	f     func()
	fired bool
}

// Stop reports that it stopped nothing; the tests check that a fired timer
// after the context ends makes no lookup instead.
func (t *checkTimer) Stop() bool { return true }

func newCheckScheduler() *checkScheduler { return &checkScheduler{} }

func (s *checkScheduler) afterFunc(d time.Duration, f func()) update.Timer {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &checkTimer{d: d, f: f}
	s.timers = append(s.timers, t)
	return t
}

// fire runs the most recently scheduled timer, if it has not fired yet. It
// waits briefly for the checker to schedule one, since the relay signals its
// address before it starts the check.
func (s *checkScheduler) fire() bool {
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.mu.Lock()
		var next *checkTimer
		for i := len(s.timers) - 1; i >= 0; i-- {
			if !s.timers[i].fired {
				next = s.timers[i]
				break
			}
		}
		if next != nil {
			next.fired = true
			f := next.f
			s.mu.Unlock()
			f()
			return true
		}
		s.mu.Unlock()
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// scheduled returns the delays of every timer scheduled so far.
func (s *checkScheduler) scheduled() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	delays := make([]time.Duration, len(s.timers))
	for i, t := range s.timers {
		delays[i] = t.d
	}
	return delays
}

// versionRelay is one Run with the version check driven by a test scheduler.
type versionRelay struct {
	run        *startedRun
	prog       *program
	statusPath string
	configPath string
	logs       *syncBuffer
	sched      *checkScheduler
	lookups    atomic.Int64
}

// newVersionRelay starts a relay whose version check uses lookup and the test
// scheduler. extra is appended to the configuration file.
func newVersionRelay(t *testing.T, extra, version string, lookup func(context.Context) (update.Release, error)) *versionRelay {
	t.Helper()
	return newVersionRelayWithAfter(t, extra, version, lookup, nil)
}

// newVersionRelayWithAfter is newVersionRelay with the timer seam chosen by the
// caller; a nil after uses the test scheduler.
func newVersionRelayWithAfter(t *testing.T, extra, version string, lookup func(context.Context) (update.Release, error), after func(time.Duration, func()) update.Timer) *versionRelay {
	t.Helper()
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := filepath.Join(dir, "relay.yaml")
	body := relayConfigBody(testCanonical, "off", "127.0.0.1:0", extra)
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatalf("write configuration: %v", err)
	}
	oldLookup, oldAfter := updateCheckLookup, updateCheckAfterFunc
	sched := newCheckScheduler()
	v := &versionRelay{
		statusPath: filepath.Join(dir, "relay-status.json"),
		configPath: configPath,
		logs:       new(syncBuffer),
		sched:      sched,
	}
	updateCheckLookup = func(ctx context.Context) (update.Release, error) {
		v.lookups.Add(1)
		return lookup(ctx)
	}
	if after == nil {
		after = sched.afterFunc
	}
	updateCheckAfterFunc = after
	t.Cleanup(func() {
		updateCheckLookup, updateCheckAfterFunc = oldLookup, oldAfter
	})
	v.run = startTestRun(t, Options{
		Paths:     testPaths(dir, configPath, usersPath),
		Version:   version,
		Logger:    slog.New(slog.NewJSONHandler(v.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		onProgram: func(p *program) { v.prog = p },
	})
	return v
}

// waitAvailable waits until the status record's available_version is want.
func (v *versionRelay) waitAvailable(t *testing.T, want string) {
	t.Helper()
	waitFor(t, 10*time.Second, "available_version "+want, func() bool {
		return readStatusNoFail(v.statusPath).AvailableVersion == want
	})
}

// fixedLookup returns lookup without a dynamic change.
func fixedLookup(release update.Release, err error) func(context.Context) (update.Release, error) {
	return func(context.Context) (update.Release, error) { return release, err }
}

// TestVersionCheckFillsAvailableVersion checks that a newer release appears in
// the status record and the same version leaves it empty.
func TestVersionCheckFillsAvailableVersion(t *testing.T) {
	t.Run("newer", func(t *testing.T) {
		v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.1", URL: "https://example.test/0.8.1"}, nil))
		if !v.sched.fire() {
			t.Fatal("the checker scheduled no timer")
		}
		v.waitAvailable(t, "0.8.1")
	})
	t.Run("same", func(t *testing.T) {
		v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.0"}, nil))
		if !v.sched.fire() {
			t.Fatal("the checker scheduled no timer")
		}
		time.Sleep(1500 * time.Millisecond)
		if got := readStatusNoFail(v.statusPath).AvailableVersion; got != "" {
			t.Errorf("available_version = %q, want empty", got)
		}
	})
}

// TestVersionCheckFailure checks that a failing lookup is logged at Debug and
// does not stop the relay serving.
func TestVersionCheckFailure(t *testing.T) {
	v := newVersionRelay(t, "log:\n  level: debug\n", "0.8.0", fixedLookup(update.Release{}, errors.New("lookup failed badly")))
	if !v.sched.fire() {
		t.Fatal("the checker scheduled no timer")
	}
	waitFor(t, 5*time.Second, "the update_check_failed line", func() bool {
		return countLines(decodedLines([]byte(v.logs.String())), "update_check_failed", nil) >= 1
	})
	if !bytes.Contains([]byte(v.logs.String()), []byte("lookup failed badly")) {
		t.Errorf("the update_check_failed line does not carry the error: %s", v.logs.String())
	}

	// The relay still serves.
	client := newV2Client(t, v.run.addr, "off")
	if info := client.info(); len(info.Versions) != 1 || info.Versions[0] != 2 {
		t.Errorf("protocol_versions = %v, want [2] after a failed lookup", info.Versions)
	}
}

// TestVersionCheckDisabled checks that update.check false makes no lookup and
// that turning it off while running empties available_version.
func TestVersionCheckDisabled(t *testing.T) {
	t.Run("off at start", func(t *testing.T) {
		v := newVersionRelay(t, "update:\n  check: false\n", "0.8.0", fixedLookup(update.Release{Version: "0.8.1"}, nil))
		if !v.sched.fire() {
			t.Fatal("the checker scheduled no timer")
		}
		time.Sleep(200 * time.Millisecond)
		if got := v.lookups.Load(); got != 0 {
			t.Errorf("%d lookups ran with update.check false", got)
		}
	})
	t.Run("turned off while running", func(t *testing.T) {
		v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.1"}, nil))
		if !v.sched.fire() {
			t.Fatal("the checker scheduled no timer")
		}
		v.waitAvailable(t, "0.8.1")
		body := relayConfigBody(testCanonical, "off", "127.0.0.1:0", "update:\n  check: false\n")
		if err := os.WriteFile(v.configPath, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		v.waitAvailable(t, "")
	})
}

// TestVersionCheckInterval checks that a changed update.check_interval is used
// for the next period.
func TestVersionCheckInterval(t *testing.T) {
	v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.1"}, nil))
	if !v.sched.fire() {
		t.Fatal("the checker scheduled no timer")
	}
	v.waitAvailable(t, "0.8.1")
	body := relayConfigBody(testCanonical, "off", "127.0.0.1:0", "update:\n  check_interval: 2h\n")
	if err := os.WriteFile(v.configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the interval to be adopted", func() bool {
		return v.prog.cfg.Load().updateCheckPeriod == 2*time.Hour
	})
	if !v.sched.fire() {
		t.Fatal("the checker scheduled no next timer")
	}
	delays := v.sched.scheduled()
	if last := delays[len(delays)-1]; last != 2*time.Hour {
		t.Errorf("the next period is %v, want 2h", last)
	}
}

// TestVersionCheckDevelopmentVersion checks that a development build schedules
// no check.
func TestVersionCheckDevelopmentVersion(t *testing.T) {
	v := newVersionRelay(t, "", "dev", fixedLookup(update.Release{Version: "0.8.1"}, nil))
	if delays := v.sched.scheduled(); len(delays) != 0 {
		t.Errorf("a development build scheduled %v, want nothing", delays)
	}
	if got := v.lookups.Load(); got != 0 {
		t.Errorf("%d lookups ran for a development build", got)
	}
}

// TestVersionCheckStopsWithContext checks that no lookup runs after Run
// returns.
func TestVersionCheckStopsWithContext(t *testing.T) {
	v := newVersionRelay(t, "", "0.8.0", fixedLookup(update.Release{Version: "0.8.1"}, nil))
	if !v.sched.fire() {
		t.Fatal("the checker scheduled no timer")
	}
	v.waitAvailable(t, "0.8.1")
	before := v.lookups.Load()
	v.run.stop(t)
	v.sched.fire()
	time.Sleep(200 * time.Millisecond)
	if got := v.lookups.Load(); got != before {
		t.Errorf("%d lookups ran after Run returned", got-before)
	}
}

// immediateTimer is the timer an immediate afterFunc returns; Stop reports that
// it stopped nothing.
type immediateTimer struct{}

func (immediateTimer) Stop() bool { return false }

// TestVersionCheckWaitsForLookup checks that Run waits for an in-flight lookup
// before returning: the lookup finishes first, and the run log stops growing
// once Run returns.
func TestVersionCheckWaitsForLookup(t *testing.T) {
	started := make(chan struct{})
	var startedOnce sync.Once
	var finished atomic.Bool
	lookup := func(context.Context) (update.Release, error) {
		startedOnce.Do(func() { close(started) })
		time.Sleep(300 * time.Millisecond)
		finished.Store(true)
		return update.Release{}, errors.New("lookup failed after the delay")
	}
	after := func(_ time.Duration, f func()) update.Timer {
		go f()
		return immediateTimer{}
	}
	v := newVersionRelayWithAfter(t, "log:\n  level: debug\n", "0.8.0", lookup, after)
	<-started
	v.run.stop(t)
	if !finished.Load() {
		t.Error("Run returned before the in-flight lookup finished")
	}
	size := len(v.logs.String())
	time.Sleep(400 * time.Millisecond)
	if got := len(v.logs.String()); got != size {
		t.Errorf("the run log grew by %d bytes after Run returned:\n%s", got-size, v.logs.String())
	}
}

// stoppingTimer reports that Stop stopped it, as the test scheduler's timer
// does.
type stoppingTimer struct{}

func (stoppingTimer) Stop() bool { return true }

// stopRecordingTimer records that Stop stopped it and reports it.
type stopRecordingTimer struct {
	stopped bool
}

func (t *stopRecordingTimer) Stop() bool {
	t.stopped = true
	return true
}

// TestVersionCheckRunnerStopsTimersTheCheckerLost checks that a timer the
// checker scheduled while it was still installing an earlier one cannot keep
// Run from returning. The checker records only the older timer, so the runner
// must stop the newer one itself.
func TestVersionCheckRunnerStopsTimersTheCheckerLost(t *testing.T) {
	fireFirst := true
	after := func(_ time.Duration, f func()) update.Timer {
		if fireFirst {
			fireFirst = false
			f()
		}
		return stoppingTimer{}
	}
	runner := newVersionCheckRunner(after)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	checker := update.NewChecker(update.CheckerOptions{
		Version:   "0.8.0",
		Enabled:   func() bool { return true },
		Interval:  func() time.Duration { return time.Minute },
		Lookup:    fixedLookup(update.Release{Version: "0.8.1"}, nil),
		AfterFunc: runner.after,
	})
	checker.Start(ctx)
	cancel()
	done := make(chan struct{})
	go func() {
		runner.wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("wait did not return: a timer the checker cannot stop kept its count")
	}
}

// TestVersionCheckRunnerWaitDoesNotHoldItsLock checks that a callback
// scheduling its next check does not deadlock against wait: wait must not hold
// the runner's lock while it waits for the callback to return.
func TestVersionCheckRunnerWaitDoesNotHoldItsLock(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	after := func(_ time.Duration, f func()) update.Timer {
		go f()
		return immediateTimer{}
	}
	runner := newVersionCheckRunner(after)
	runner.after(time.Minute, func() {
		close(entered)
		<-release
		runner.after(time.Minute, func() {})
	})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the callback did not start within 5s")
	}
	done := make(chan struct{})
	go func() {
		runner.wait()
		close(done)
	}()
	// Release the callback once wait has set stopped and either holds its lock
	// while waiting (the defect) or has released it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if runner.mu.TryLock() {
			stopped := runner.stopped
			runner.mu.Unlock()
			if stopped {
				break
			}
		} else {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wait never started")
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("wait did not return: it held its lock while waiting")
	}
}

// TestTrackedVersionTimerStopsATimerInstalledAfterStop checks that a timer
// stopped before its own timer existed stops the timer set afterwards, so its
// count is released.
func TestTrackedVersionTimerStopsATimerInstalledAfterStop(t *testing.T) {
	timer := &trackedVersionTimer{}
	released := make(chan struct{})
	var once sync.Once
	timer.done = func() { once.Do(func() { close(released) }) }
	if timer.Stop() {
		t.Fatal("Stop with no timer reported stopping one")
	}
	next := &stopRecordingTimer{}
	timer.setTimer(next)
	if !next.stopped {
		t.Error("the timer set after Stop was not stopped")
	}
	select {
	case <-released:
	default:
		t.Error("the timer set after Stop did not release its count")
	}
}

// TestVersionCheckTurnedOffByTheFirstWatchAdoption checks that the
// configuration watch's first adoption after start finds the version check's
// callback already set: the check starts before the watch, runs against the
// start configuration, and the adoption then clears its result.
func TestVersionCheckTurnedOffByTheFirstWatchAdoption(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfigBody(testCanonical, "off", "127.0.0.1:0", ""))

	oldLookup, oldAfter := updateCheckLookup, updateCheckAfterFunc
	var lookups atomic.Int64
	updateCheckLookup = func(context.Context) (update.Release, error) {
		lookups.Add(1)
		return update.Release{Version: "0.8.1"}, nil
	}
	var fired bool
	updateCheckAfterFunc = func(_ time.Duration, f func()) update.Timer {
		if !fired {
			fired = true
			f()
		}
		return stoppingTimer{}
	}
	t.Cleanup(func() { updateCheckLookup, updateCheckAfterFunc = oldLookup, oldAfter })

	paths := testPaths(dir, configPath, usersPath)
	var prog *program
	run := startTestRun(t, Options{
		Paths:   paths,
		Version: "0.8.0",
		onProgram: func(p *program) {
			prog = p
			body := relayConfigBody(testCanonical, "off", "127.0.0.1:0", "update:\n  check: false\n")
			if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
				t.Fatalf("rewrite the configuration before the watch: %v", err)
			}
		},
	})

	if got := lookups.Load(); got != 1 {
		t.Errorf("%d update lookups ran before the first adoption, want 1: the check must start before the configuration watch", got)
	}
	waitFor(t, 5*time.Second, "the first adoption to apply update.check false", func() bool {
		cfg := prog.cfg.Load()
		return cfg != nil && !cfg.updateCheck
	})
	// update.check false hides the stored version through Enabled alone, so
	// turning it back on proves the adoption cleared it: a cleared version stays
	// absent until a new check runs, while one left in place reappears without a
	// lookup.
	if err := os.WriteFile(configPath, []byte(relayConfigBody(testCanonical, "off", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the second adoption to apply update.check true", func() bool {
		cfg := prog.cfg.Load()
		return cfg != nil && cfg.updateCheck
	})
	reEnabledAt := time.Now()
	waitFor(t, 15*time.Second, "the status record rewritten after the check was turned back on", func() bool {
		return readStatusNoFail(paths.StatusFile).UpdatedAt.After(reEnabledAt)
	})
	if got := readStatusNoFail(paths.StatusFile).AvailableVersion; got != "" {
		t.Errorf("available_version = %q after update.check was turned back on, want empty until the next check", got)
	}
	run.stop(t)
}
