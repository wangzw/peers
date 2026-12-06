package relay

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/update"
)

// updateCheckTimeout bounds one version-check lookup.
const updateCheckTimeout = 30 * time.Second

// updateCheckLookup and updateCheckAfterFunc are seams tests replace; production
// code never replaces them.
var (
	updateCheckLookup = func(ctx context.Context) (update.Release, error) {
		ctx, cancel := context.WithTimeout(ctx, updateCheckTimeout)
		defer cancel()
		return update.Latest(ctx, nil, update.APIBase())
	}
	updateCheckAfterFunc func(time.Duration, func()) update.Timer
)

// startVersionCheck starts the relay's periodic update check against the
// configuration in force at each call and fills the status record's
// available_version from it. A configuration that turns update.check off
// clears the result at once. The check ends when ctx does. The returned
// function stops the pending checks and waits until a running one has returned.
func startVersionCheck(ctx context.Context, prog *program, st *statusWriter, version string, log *slog.Logger) func() {
	runner := newVersionCheckRunner(updateCheckAfterFunc)
	checker := update.NewChecker(update.CheckerOptions{
		Version:   version,
		Enabled:   func() bool { return prog.cfg.Load().updateCheck },
		Interval:  func() time.Duration { return prog.cfg.Load().updateCheckPeriod },
		Lookup:    updateCheckLookup,
		AfterFunc: relayUpdateAfterFunc(runner.after),
		LookupFailed: func(err error) {
			log.Debug("update_check_failed", "error", err)
		},
	})
	st.setAvailable(func() string {
		version, _ := checker.Available()
		return version
	})
	prog.onConfigAdopted = func(cfg Config) {
		if !cfg.updateCheck {
			checker.Clear()
		}
	}
	checker.Start(ctx)
	return runner.wait
}

// versionCheckRunner tracks every timer the checker schedules and the callbacks
// they start, so Run can stop the pending timers and wait for a check already
// running when it returns. The checker stops only the timer it holds and does
// not wait for a running check, so the runner keeps its own list of both.
type versionCheckRunner struct {
	afterFunc func(time.Duration, func()) update.Timer

	mu      sync.Mutex
	stopped bool
	wg      sync.WaitGroup
	timers  map[*trackedVersionTimer]struct{}
}

// newVersionCheckRunner returns a runner scheduling through after; a nil after
// means time.AfterFunc, as update.NewChecker would use.
func newVersionCheckRunner(after func(time.Duration, func()) update.Timer) *versionCheckRunner {
	if after == nil {
		after = func(d time.Duration, f func()) update.Timer { return time.AfterFunc(d, f) }
	}
	return &versionCheckRunner{afterFunc: after, timers: make(map[*trackedVersionTimer]struct{})}
}

// after schedules f and counts it until it returns or its timer is stopped.
func (r *versionCheckRunner) after(d time.Duration, f func()) update.Timer {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return stoppedVersionTimer{}
	}
	r.wg.Add(1)
	var once sync.Once
	t := &trackedVersionTimer{}
	t.done = func() {
		once.Do(func() {
			r.wg.Done()
			r.mu.Lock()
			delete(r.timers, t)
			r.mu.Unlock()
		})
	}
	r.timers[t] = struct{}{}
	r.mu.Unlock()

	t.setTimer(r.afterFunc(d, func() {
		defer t.done()
		f()
	}))
	return t
}

// wait stops accepting new callbacks, stops every timer still pending, and
// waits until every scheduled callback has returned or been stopped. The lock
// is released before the wait: a callback schedules its next check through
// after, which takes the same lock.
func (r *versionCheckRunner) wait() {
	r.mu.Lock()
	r.stopped = true
	pending := make([]*trackedVersionTimer, 0, len(r.timers))
	for t := range r.timers {
		pending = append(pending, t)
	}
	r.mu.Unlock()

	for _, t := range pending {
		t.Stop()
	}
	r.wg.Wait()
}

// trackedVersionTimer releases the runner's count when its callback returns or
// its timer stops. It is stopped before its timer exists when wait runs while
// the runner's AfterFunc is still returning; the timer set after that is
// stopped at once so its count is not left behind.
type trackedVersionTimer struct {
	mu      sync.Mutex
	timer   update.Timer
	stopped bool
	done    func()
}

// setTimer stores the timer the runner scheduled. The callback may already have
// run and released the count by now, and Stop may already have run before the
// timer existed.
func (t *trackedVersionTimer) setTimer(timer update.Timer) {
	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		if timer.Stop() {
			t.done()
		}
		return
	}
	t.timer = timer
	t.mu.Unlock()
}

func (t *trackedVersionTimer) Stop() bool {
	t.mu.Lock()
	if t.timer == nil {
		t.stopped = true
		t.mu.Unlock()
		return false
	}
	timer := t.timer
	t.mu.Unlock()
	if timer.Stop() {
		t.done()
		return true
	}
	return false
}

// stoppedVersionTimer is returned for a callback scheduled after the runner
// stopped; it never runs.
type stoppedVersionTimer struct{}

func (stoppedVersionTimer) Stop() bool { return false }
