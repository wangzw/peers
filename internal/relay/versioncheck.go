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
// function waits until the check's pending callback has returned.
func startVersionCheck(ctx context.Context, srv *server, st *statusWriter, version string, log *slog.Logger) func() {
	runner := newVersionCheckRunner(updateCheckAfterFunc)
	checker := update.NewChecker(update.CheckerOptions{
		Version:   version,
		Enabled:   func() bool { return srv.cfg.Load().updateCheck },
		Interval:  func() time.Duration { return srv.cfg.Load().updateCheckInterval },
		Lookup:    updateCheckLookup,
		AfterFunc: runner.after,
		LookupFailed: func(err error) {
			log.Debug("update_check_failed", "error", err)
		},
	})
	st.setAvailable(func() string {
		version, _ := checker.Available()
		return version
	})
	srv.onConfigAdopted = func(cfg Config) {
		if !cfg.updateCheck {
			checker.Clear()
		}
	}
	checker.Start(ctx)
	return runner.wait
}

// versionCheckRunner tracks the callbacks the checker's timer starts, so Run
// can wait for one already running when it returns.
type versionCheckRunner struct {
	afterFunc func(time.Duration, func()) update.Timer

	mu      sync.Mutex
	stopped bool
	wg      sync.WaitGroup
}

// newVersionCheckRunner returns a runner scheduling through after; a nil after
// means time.AfterFunc, as update.NewChecker would use.
func newVersionCheckRunner(after func(time.Duration, func()) update.Timer) *versionCheckRunner {
	if after == nil {
		after = func(d time.Duration, f func()) update.Timer { return time.AfterFunc(d, f) }
	}
	return &versionCheckRunner{afterFunc: after}
}

// after schedules f and counts it until it returns or its timer is stopped.
func (r *versionCheckRunner) after(d time.Duration, f func()) update.Timer {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return stoppedVersionTimer{}
	}
	r.wg.Add(1)
	r.mu.Unlock()
	var once sync.Once
	done := func() { once.Do(r.wg.Done) }
	return &trackedVersionTimer{
		Timer: r.afterFunc(d, func() {
			defer done()
			f()
		}),
		done: done,
	}
}

// wait stops accepting new callbacks and waits until every scheduled callback
// has returned or been stopped.
func (r *versionCheckRunner) wait() {
	r.mu.Lock()
	r.stopped = true
	r.wg.Wait()
	r.mu.Unlock()
}

// trackedVersionTimer releases the runner's count when its callback returns or
// its timer stops.
type trackedVersionTimer struct {
	update.Timer
	done func()
}

func (t *trackedVersionTimer) Stop() bool {
	if t.Timer.Stop() {
		t.done()
		return true
	}
	return false
}

// stoppedVersionTimer is returned for a callback scheduled after the runner
// stopped; it never runs.
type stoppedVersionTimer struct{}

func (stoppedVersionTimer) Stop() bool { return false }
