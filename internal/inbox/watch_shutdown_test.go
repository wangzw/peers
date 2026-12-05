package inbox

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

// aShutdownCheckBounds bounds how long the test lets a goroutine that called
// shutdown run before it concludes that shutdown is waiting; it only decides how
// long a check that should find shutdown still waiting takes on a shutdown that
// returns.
const aShutdownCheckBounds = 200 * time.Millisecond

// TestWatch_ShutdownWaitsForRunToExit checks that shutdown returns only after
// the run goroutine has left handleEvent, so no hook or callback of the watcher
// runs after it returns.
func TestWatch_ShutdownWaitsForRunToExit(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	events := make(chan fsnotify.Event)
	testWatchEventSource = func() <-chan fsnotify.Event { return events }
	t.Cleanup(func() { testWatchEventSource = nil })

	var callbacks atomic.Int64
	w, err := newWatcher(dir, func(int) { callbacks.Add(1) })
	if err != nil {
		t.Fatalf("newWatcher: %v", err)
	}
	t.Cleanup(w.shutdown)

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHook := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseHook)

	var pauseOnce sync.Once
	beforeHandle := func(fsnotify.Event) {
		pauseOnce.Do(func() {
			close(entered)
			<-release
		})
	}
	testWatchBeforeHandleEvent.Store(&beforeHandle)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	var afterRan atomic.Int64
	var shutdownReturned atomic.Bool
	var lateHooks atomic.Int64
	afterHandle := func(fsnotify.Event) {
		afterRan.Add(1)
		if shutdownReturned.Load() {
			lateHooks.Add(1)
		}
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	events <- fsnotify.Event{Name: filepath.Join(dir, "probe")}
	select {
	case <-entered:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not enter handleEvent")
	}

	stopped := make(chan struct{})
	go func() {
		w.shutdown()
		shutdownReturned.Store(true)
		close(stopped)
	}()

	// shutdown closes stopCh and then the file watcher before waiting for the
	// run goroutine; the closed event channel shows that cleanup is over, so
	// what remains of a shutdown that does not wait is to return.
	select {
	case <-w.stopCh:
	case <-time.After(aWaitTimeout):
		t.Fatal("shutdown did not close stopCh")
	}
	for open := true; open; {
		select {
		case _, ok := <-w.fsw.Events:
			open = ok
		case <-time.After(aWaitTimeout):
			t.Fatal("shutdown did not close the file watcher")
		}
	}

	select {
	case <-stopped:
		t.Fatal("shutdown returned while the run goroutine was still inside handleEvent")
	case <-time.After(aShutdownCheckBounds):
	}

	releaseHook()
	select {
	case <-stopped:
	case <-time.After(aWaitTimeout):
		t.Fatal("shutdown did not return after the run goroutine left handleEvent")
	}

	if got := afterRan.Load(); got != 1 {
		t.Fatalf("the after-handle hook ran %d times before shutdown returned, want once", got)
	}
	if got := lateHooks.Load(); got != 0 {
		t.Fatalf("%d after-handle hooks ran after shutdown returned, want none", got)
	}
	if got := callbacks.Load(); got != 0 {
		t.Fatalf("%d callbacks ran, want none", got)
	}
}

// TestWatch_StopFromCallbackReturns checks that the last stop called from the
// watcher's own callback returns instead of waiting for the goroutine that is
// running the callback.
func TestWatch_StopFromCallbackReturns(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	returned := make(chan struct{})
	ready := make(chan struct{})
	var once sync.Once
	var stop func()
	stop, err := Watch(dir, func(int) {
		<-ready
		once.Do(func() {
			stop()
			close(returned)
		})
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	t.Cleanup(stop)
	close(ready)

	aWriteRecord(t, dir, 7801, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-shutdown-callback.sock",
	})
	select {
	case <-returned:
	case <-time.After(aWaitTimeout):
		t.Fatal("stop called from the watcher's callback did not return")
	}
}
