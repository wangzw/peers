package inbox

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

// aWaitTimeout bounds a wait that is expected to succeed; it only decides how long a wait that never completes takes to fail.
const aWaitTimeout = 30 * time.Second

func aSessionsDir(configDir string) string {
	return filepath.Join(configDir, "sessions")
}

func aWaitPID(t *testing.T, pids <-chan int, want int) {
	t.Helper()
	aWaitPIDs(t, pids, want)
}

func aWaitPIDs(t *testing.T, pids <-chan int, want ...int) {
	t.Helper()
	remaining := make(map[int]bool, len(want))
	for _, pid := range want {
		remaining[pid] = true
	}
	timer := time.NewTimer(aWaitTimeout)
	defer timer.Stop()
	for len(remaining) > 0 {
		select {
		case got := <-pids:
			delete(remaining, got)
		case <-timer.C:
			t.Fatalf("timed out; still waiting for callbacks reporting %v", remaining)
		}
	}
}

func aDrain(pids <-chan int) {
	for {
		select {
		case <-pids:
		default:
			return
		}
	}
}

// TestREQAgentMessaging001_WatchReportsNewRecord checks that Watch reports a
// newly written registry record by its process id.
func TestREQAgentMessaging001_WatchReportsNewRecord(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}
	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	aWriteRecord(t, dir, 6101, map[string]any{
		"name":                "api-worker",
		"messagingSocketPath": "/tmp/watch-new.sock",
	})
	aWaitPID(t, pids, 6101)
}

// TestREQAgentMessaging005_WatchReportsRename checks that rewriting a record
// under the same file name is reported by its process id.
func TestREQAgentMessaging005_WatchReportsRename(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "inbox.sock")
	aWriteRecord(t, dir, 6201, map[string]any{
		"name":                "api-worker",
		"messagingSocketPath": socket,
	})
	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	aWriteRecord(t, dir, 6201, map[string]any{
		"name":                "api-v2",
		"messagingSocketPath": socket,
	})
	aWaitPID(t, pids, 6201)
}

// TestWatch_ReportsDeletion checks that deleting a record is reported by its
// process id.
func TestWatch_ReportsDeletion(t *testing.T) {
	dir := t.TempDir()
	path := aWriteRecord(t, dir, 6301, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-delete.sock",
	})
	pids := make(chan int, 16)
	w, err := newWatcher(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("newWatcher: %v", err)
	}
	t.Cleanup(w.shutdown)

	if err := os.Remove(path); err != nil {
		t.Fatalf("removing record: %v", err)
	}
	aWaitPID(t, pids, 6301)
}

// TestWatch_ReportsRecordFileRename checks that renaming a record file reports
// both the old and the new process id.
func TestWatch_ReportsRecordFileRename(t *testing.T) {
	dir := t.TempDir()
	path := aWriteRecord(t, dir, 6801, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-file-rename.sock",
	})
	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	if err := os.Rename(path, filepath.Join(aSessionsDir(dir), "6802.json")); err != nil {
		t.Fatalf("renaming record: %v", err)
	}
	aWaitPIDs(t, pids, 6801, 6802)
}

// TestWatch_SameSizeSameMtimeRewrite checks that a rewrite with the same size
// and modification time as the snapshot is still reported.
func TestWatch_SameSizeSameMtimeRewrite(t *testing.T) {
	dir := t.TempDir()
	fixed := time.Unix(1_700_000_000, 0)
	path := aWriteRecord(t, dir, 6501, map[string]any{
		"name":                "agent",
		"status":              "idle",
		"messagingSocketPath": "",
	})
	aSetModTime(t, path, fixed)

	pids := make(chan int, 16)
	w, err := newWatcher(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("newWatcher: %v", err)
	}
	t.Cleanup(w.shutdown)

	// "idle" and "busy" encode to the same JSON length; do not change one to a
	// value of a different length.
	aWriteRecord(t, dir, 6501, map[string]any{
		"name":                "agent",
		"status":              "busy",
		"messagingSocketPath": "",
	})
	aSetModTime(t, path, fixed)

	aWaitPID(t, pids, 6501)
}

// TestWatch_StopSkipsPendingCallback checks that a registration stopped while
// another callback is running is not invoked afterwards.
func TestWatch_StopSkipsPendingCallback(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	invoked := make(chan int, 16)
	var firstStarted atomic.Bool
	var firstID atomic.Int64
	firstID.Store(-1)

	blocker := func(id int) func(int) {
		return func(int) {
			if firstStarted.CompareAndSwap(false, true) {
				firstID.Store(int64(id))
				close(entered)
				<-release
			}
			invoked <- id
		}
	}

	stopOne, err := Watch(dir, blocker(1))
	if err != nil {
		t.Fatalf("first Watch: %v", err)
	}
	defer stopOne()
	stopTwo, err := Watch(dir, blocker(2))
	if err != nil {
		t.Fatalf("second Watch: %v", err)
	}
	defer stopTwo()
	stopThree, err := Watch(dir, blocker(3))
	if err != nil {
		t.Fatalf("third Watch: %v", err)
	}
	defer stopThree()

	// The sentinel is registered last, so callbacks run serially before it.
	sentinel := make(chan int, 16)
	stopSentinel, err := Watch(dir, func(pid int) { sentinel <- pid })
	if err != nil {
		t.Fatalf("sentinel Watch: %v", err)
	}
	defer stopSentinel()

	aWriteRecord(t, dir, 7101, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-stop-race.sock",
	})

	select {
	case <-entered:
	case <-time.After(aWaitTimeout):
		t.Fatal("no callback started")
	}

	oneStopped := make(chan struct{})
	go func() {
		stopOne()
		close(oneStopped)
	}()
	stopTwo()
	close(release)
	select {
	case <-oneStopped:
	case <-time.After(aWaitTimeout):
		t.Fatal("stopOne did not return after its callback finished")
	}

	select {
	case pid := <-sentinel:
		if pid != 7101 {
			t.Fatalf("sentinel reported pid %d, want 7101", pid)
		}
	case <-time.After(aWaitTimeout):
		t.Fatal("sentinel did not report the record")
	}
	startedID := int(firstID.Load())
	for {
		select {
		case id := <-invoked:
			if (id == 1 || id == 2) && id != startedID {
				t.Fatalf("callback %d was invoked after its stop returned", id)
			}
		default:
			return
		}
	}
}

// TestWatch_StopAndShared checks that Watch shares one watcher per directory
// and that a stopped registration stops receiving while the others continue.
func TestWatch_StopAndShared(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}
	first := make(chan int, 16)
	second := make(chan int, 16)
	stopFirst, err := Watch(dir, func(pid int) { first <- pid })
	if err != nil {
		t.Fatalf("first Watch: %v", err)
	}
	stopSecond, err := Watch(dir, func(pid int) { second <- pid })
	if err != nil {
		t.Fatalf("second Watch: %v", err)
	}
	if got := sharedWatcherCount(dir); got != 1 {
		t.Fatalf("sharedWatcherCount = %d after two Watch calls, want 1", got)
	}

	stopFirst()
	stopFirst() // idempotent
	if got := sharedWatcherCount(dir); got != 1 {
		t.Fatalf("sharedWatcherCount = %d after removing one callback, want 1", got)
	}

	sentinel := make(chan int, 16)
	stopSentinel, err := Watch(dir, func(pid int) { sentinel <- pid })
	if err != nil {
		t.Fatalf("sentinel Watch: %v", err)
	}

	aWriteRecord(t, dir, 6601, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-shared.sock",
	})
	aWaitPID(t, sentinel, 6601)
	select {
	case got := <-first:
		t.Fatalf("stopped callback reported pid %d", got)
	default:
	}
	select {
	case got := <-second:
		if got != 6601 {
			t.Fatalf("live callback reported pid %d, want 6601", got)
		}
	default:
		t.Fatal("live callback did not report the record before the sentinel")
	}

	stopSentinel()
	if got := sharedWatcherCount(dir); got != 1 {
		t.Fatalf("sharedWatcherCount = %d after removing the sentinel, want 1", got)
	}
	stopSecond()
	stopSecond() // idempotent
	if got := sharedWatcherCount(dir); got != 0 {
		t.Fatalf("sharedWatcherCount = %d after the last stop, want 0", got)
	}
	aDrain(second)

	sentinel = make(chan int, 16)
	stopSentinel, err = Watch(dir, func(pid int) { sentinel <- pid })
	if err != nil {
		t.Fatalf("second sentinel Watch: %v", err)
	}
	defer stopSentinel()
	aWriteRecord(t, dir, 6602, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-shared-2.sock",
	})
	aWaitPID(t, sentinel, 6602)
	select {
	case got := <-second:
		t.Fatalf("stopped callback reported pid %d after its Stop returned", got)
	default:
	}
}

// TestWatch_CleanupStopsBeforeTempDirRemoval checks that the registered stop
// runs before t.TempDir removes the directory.
func TestWatch_CleanupStopsBeforeTempDirRemoval(t *testing.T) {
	dir := t.TempDir()
	stop, err := Watch(dir, func(int) {})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if got := sharedWatcherCount(dir); got != 1 {
		t.Fatalf("sharedWatcherCount = %d after Watch, want 1", got)
	}

	// This cleanup is registered before stop, so it runs after stop and while
	// the temporary directory still exists; the two registrations must not be swapped.
	t.Cleanup(func() {
		if got := sharedWatcherCount(dir); got != 0 {
			t.Errorf("sharedWatcherCount = %d in cleanup after stop, want 0: the watcher outlived the stop that should precede the directory removal", got)
		}
		if _, err := os.Stat(dir); err != nil {
			t.Errorf("temporary directory %s is gone in cleanup after stop: %v", dir, err)
		}
	})
	t.Cleanup(stop)
}

// TestWatch_UnknownEventCallsZero checks that an event on a file that is not a
// registry record is reported as 0.
func TestWatch_UnknownEventCallsZero(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}
	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	aWriteFile(t, filepath.Join(aSessionsDir(dir), "notes.txt"), []byte("not a record"))
	aWaitPID(t, pids, 0)
}

// TestWatch_RegistryDirectoryAppears checks that a registry directory created
// after Watch starts is watched and a record written there is reported.
func TestWatch_RegistryDirectoryAppears(t *testing.T) {
	dir := t.TempDir()
	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	aWriteRecord(t, dir, 6701, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-late.sock",
	})
	aWaitPID(t, pids, 6701)
}

// TestWatch_MissingConfigDir checks that a configuration directory absent at
// startup is not an error and is reported as 0.
func TestWatch_MissingConfigDir(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	pids := make(chan int, 16)
	stop, err := Watch(missing, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch on a missing configuration directory: %v", err)
	}
	defer stop()

	aWaitPID(t, pids, 0)
}

// TestWatch_StopWaitsForRunningCallback checks that Stop waits for a running
// callback and that no callback of that registration starts after it returns.
func TestWatch_StopWaitsForRunningCallback(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	invoked := make(chan int, 16)
	var starts atomic.Int64

	stop, err := Watch(dir, func(pid int) {
		invoked <- pid
		if starts.Add(1) == 1 {
			close(entered)
			<-release
		}
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	aWriteRecord(t, dir, 7201, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-stop-wait.sock",
	})
	select {
	case <-entered:
	case <-time.After(aWaitTimeout):
		t.Fatal("callback did not start")
	}

	stopCommitted := make(chan struct{})
	var commitOnce sync.Once
	testWatchBeforeStopWait = func() { commitOnce.Do(func() { close(stopCommitted) }) }
	t.Cleanup(func() { testWatchBeforeStopWait = nil })

	stopReturned := make(chan struct{})
	go func() {
		stop()
		close(stopReturned)
	}()

	select {
	case <-stopCommitted:
	case <-time.After(aWaitTimeout):
		t.Fatal("Stop did not reach its wait for the running callback")
	}
	select {
	case <-stopReturned:
		t.Fatal("Stop returned while its callback was still running")
	default:
	}

	aDrain(invoked)
	close(release)
	select {
	case <-stopReturned:
	case <-time.After(aWaitTimeout):
		t.Fatal("Stop did not return after the callback finished")
	}

	sentinel := make(chan int, 16)
	stopSentinel, err := Watch(dir, func(pid int) { sentinel <- pid })
	if err != nil {
		t.Fatalf("sentinel Watch: %v", err)
	}
	defer stopSentinel()
	aWriteRecord(t, dir, 7202, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-stop-wait-2.sock",
	})
	aWaitPID(t, sentinel, 7202)
	select {
	case pid := <-invoked:
		t.Fatalf("callback reporting pid %d started after Stop returned", pid)
	default:
	}
}

// TestWatch_ConcurrentStopsDoNotDeadlock checks that a stop called from inside
// a callback does not deadlock against a concurrent external stop.
func TestWatch_ConcurrentStopsDoNotDeadlock(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	entered := make(chan struct{})
	callbackMayStop := make(chan struct{})
	callbackStopReturned := make(chan struct{})
	externalStopCommitted := make(chan struct{})
	externalStopReturned := make(chan struct{})

	var enterOnce, commitOnce sync.Once
	var stop func()
	var err error
	stop, err = Watch(dir, func(int) {
		enterOnce.Do(func() {
			close(entered)
			<-callbackMayStop
			stop()
			close(callbackStopReturned)
		})
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	testWatchBeforeStopWait = func() {
		commitOnce.Do(func() { close(externalStopCommitted) })
	}
	t.Cleanup(func() { testWatchBeforeStopWait = nil })

	aWriteRecord(t, dir, 7501, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-concurrent-stop.sock",
	})

	select {
	case <-entered:
	case <-time.After(aWaitTimeout):
		t.Fatal("callback did not start")
	}

	go func() {
		stop()
		close(externalStopReturned)
	}()

	select {
	case <-externalStopCommitted:
	case <-time.After(aWaitTimeout):
		t.Fatal("external Stop did not commit to releasing the callback")
	}

	// The callback's own Stop is released only after the external Stop has
	// entered its wait.
	close(callbackMayStop)

	select {
	case <-callbackStopReturned:
	case <-time.After(aWaitTimeout):
		t.Fatal("Stop called from inside its callback deadlocked against the external Stop")
	}
	select {
	case <-externalStopReturned:
	case <-time.After(aWaitTimeout):
		t.Fatal("external Stop did not return after the callback finished")
	}
}

// TestWatch_StopFromCallbackDoesNotDeadlock checks that a callback may stop its
// own registration without waiting for itself.
func TestWatch_StopFromCallbackDoesNotDeadlock(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	ready := make(chan struct{})
	finished := make(chan struct{}, 1)
	invoked := make(chan int, 16)
	var stop func()

	var err error
	stop, err = Watch(dir, func(pid int) {
		invoked <- pid
		<-ready
		stop()
		finished <- struct{}{}
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	close(ready)

	aWriteRecord(t, dir, 7301, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-reentrant-stop.sock",
	})
	select {
	case <-finished:
	case <-time.After(aWaitTimeout):
		t.Fatal("Stop called from its own callback deadlocked")
	}

	aDrain(invoked)

	sentinel := make(chan int, 16)
	stopSentinel, err := Watch(dir, func(pid int) { sentinel <- pid })
	if err != nil {
		t.Fatalf("sentinel Watch: %v", err)
	}
	defer stopSentinel()
	aWriteRecord(t, dir, 7302, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-reentrant-stop-2.sock",
	})
	aWaitPID(t, sentinel, 7302)
	select {
	case pid := <-invoked:
		t.Fatalf("callback reporting pid %d started after Stop returned", pid)
	default:
	}
}

// TestWatch_StartupWindowReportsRecord checks that a record created after the
// watch is installed and before the post-install snapshot is reported.
func TestWatch_StartupWindowReportsRecord(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	const pid = 7401
	testWatchAfterInstall = func() {
		aWriteRecord(t, dir, pid, map[string]any{
			"name":                "agent",
			"messagingSocketPath": "/tmp/watch-startup-window.sock",
		})
	}
	t.Cleanup(func() { testWatchAfterInstall = nil })

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(p int) { pids <- p })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	aWaitPID(t, pids, pid)
}

// TestWatch_ErrorsChannelReachesCallback checks that an error from the file
// watcher is reported to callbacks as 0.
func TestWatch_ErrorsChannelReachesCallback(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	errs := make(chan error, 1)
	testWatchErrorSource = func() <-chan error { return errs }
	t.Cleanup(func() { testWatchErrorSource = nil })

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	errs <- errors.New("watch error")
	aWaitPID(t, pids, 0)
}

func aSkipWithoutFilePermissions(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root bypasses file permissions, so this denial cannot be produced")
	}
}

// TestWatch_UnresolvableConfigDir checks that a missing home is reported by both
// entry points and a watcher starts once a home exists.
func TestWatch_UnresolvableConfigDir(t *testing.T) {
	t.Setenv("HOME", "")
	if w, entry, err := makeWatcher("", func(int) {}); err == nil || w != nil || entry != nil ||
		!strings.Contains(err.Error(), "cannot resolve the home directory") {
		t.Fatalf("makeWatcher with an unresolvable home = (%v, %v, %v), want the home directory error", w, entry, err)
	}
	if stop, err := Watch("", func(int) {}); err == nil || stop != nil ||
		!strings.Contains(err.Error(), "cannot resolve the home directory") {
		t.Fatalf("Watch with an unresolvable home error = %v (stop returned: %t), want the home directory error", err, stop != nil)
	}

	t.Setenv("HOME", t.TempDir())
	stop, err := Watch("", func(int) {})
	if err != nil {
		t.Fatalf("Watch with a resolvable home: %v", err)
	}
	stop()
}

type aWatchResult struct {
	stop func()
	err  error
}

// TestWatch_WaiterUsesCreationInFlight checks that a second Watch joins the
// in-flight creation of the first Watch.
func TestWatch_WaiterUsesCreationInFlight(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCreation := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseCreation)

	var installed atomic.Int32
	var enterOnce sync.Once
	testWatchAfterInstall = func() {
		installed.Add(1)
		enterOnce.Do(func() { close(entered) })
		<-release
	}
	t.Cleanup(func() { testWatchAfterInstall = nil })

	firstPIDs := make(chan int, 16)
	firstResults := make(chan aWatchResult, 1)
	go func() {
		stop, err := Watch(dir, func(pid int) { firstPIDs <- pid })
		firstResults <- aWatchResult{stop: stop, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(aWaitTimeout):
		t.Fatal("the first Watch did not reach the blocked creation")
	}

	// The hook lets the test release the creator only after the waiter has
	// found the in-flight creation.
	waiting := make(chan struct{})
	var waitOnce sync.Once
	testWatchBeforePendingWait = func() { waitOnce.Do(func() { close(waiting) }) }
	t.Cleanup(func() { testWatchBeforePendingWait = nil })

	secondPIDs := make(chan int, 16)
	secondResults := make(chan aWatchResult, 1)
	go func() {
		stop, err := Watch(dir, func(pid int) { secondPIDs <- pid })
		secondResults <- aWatchResult{stop: stop, err: err}
	}()
	select {
	case <-waiting:
	case <-time.After(aWaitTimeout):
		t.Fatal("the second Watch did not wait for the creation in flight")
	}

	releaseCreation()
	first := aWaitWatchResult(t, firstResults, "the first Watch")
	second := aWaitWatchResult(t, secondResults, "the second Watch")
	t.Cleanup(func() {
		if first.stop != nil {
			first.stop()
		}
	})
	t.Cleanup(func() {
		if second.stop != nil {
			second.stop()
		}
	})
	if first.err != nil {
		t.Fatalf("first Watch: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second Watch: %v", second.err)
	}
	if got := installed.Load(); got != 1 {
		t.Fatalf("watcher creations = %d, want 1: the second Watch built its own watcher", got)
	}

	const pid = 7701
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-creation.sock",
	})
	aWaitPID(t, firstPIDs, pid)
	aWaitPID(t, secondPIDs, pid)

	second.stop()
	first.stop()
	if got := sharedWatcherCount(dir); got != 0 {
		t.Fatalf("sharedWatcherCount = %d after both stops, want 0", got)
	}
}

func aWaitWatchResult(t *testing.T, results <-chan aWatchResult, what string) aWatchResult {
	t.Helper()
	select {
	case r := <-results:
		return r
	case <-time.After(aWaitTimeout):
		t.Fatalf("%s did not return", what)
		return aWatchResult{}
	}
}

// TestWatch_UnwatchableRegistryFallsBack checks that a record written after an
// unwatchable registry directory becomes readable is reported.
func TestWatch_UnwatchableRegistryFallsBack(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	dir := t.TempDir()
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}
	if err := os.Chmod(sessions, 0o000); err != nil {
		t.Fatalf("removing permissions from the registry directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(sessions, 0o700) })

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch on an unwatchable registry directory: %v", err)
	}
	defer stop()

	if err := os.Chmod(sessions, 0o700); err != nil {
		t.Fatalf("restoring registry directory permissions: %v", err)
	}
	const pid = 7801
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-fallback.sock",
	})
	aWriteFile(t, filepath.Join(dir, "trigger"), []byte("x"))

	aWaitPID(t, pids, pid)
}

// TestWatch_SwitchedReconcileNotifiesZero checks that an event arriving while
// the watch moves down to the configuration directory is reported as 0.
func TestWatch_SwitchedReconcileNotifiesZero(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")

	pids := make(chan int, 16)
	w, err := newWatcher(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("newWatcher on a missing configuration directory: %v", err)
	}
	t.Cleanup(w.shutdown)

	aWaitPID(t, pids, 0)
	aDrain(pids)

	// The configuration directory appears while the sibling's event is handled,
	// so that event belongs to the old watch.
	sibling := filepath.Join(root, "sibling")
	var created sync.Once
	createConfig := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) != sibling {
			return
		}
		created.Do(func() {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Errorf("creating the configuration directory: %v", err)
			}
		})
	}
	testWatchBeforeHandleEvent.Store(&createConfig)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	aWriteFile(t, sibling, []byte("x"))
	aWaitPID(t, pids, 0)

	const pid = 7901
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-switched.sock",
	})
	aWaitPID(t, pids, pid)
}

// TestPathWithin checks that pathWithin accepts only paths strictly inside the
// parent.
func TestPathWithin(t *testing.T) {
	cases := []struct {
		name   string
		parent string
		child  string
		want   bool
	}{
		{"child", "/a/b", "/a/b/c", true},
		{"itself", "/a/b", "/a/b", false},
		{"ancestor", "/a/b", "/a", false},
		{"sibling with shared prefix", "/a", "/ab", false},
		{"unrelated", "/a/b", "/c/d", false},
		{"mixed spelling", "relative", "/absolute", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := pathWithin(tc.parent, tc.child); got != tc.want {
				t.Fatalf("pathWithin(%q, %q) = %v, want %v", tc.parent, tc.child, got, tc.want)
			}
		})
	}
}

// fallbackHandled is one event the watcher handled, with the watch path and the
// number of callbacks reporting process id 0 observed by the end of that event.
type fallbackHandled struct {
	name      string
	watchPath string
	zeros     int
}

// TestWatch_FallbackBelowTwoUnwatchableLevels is the regression test for a
// watcher whose registry directory and configuration directory both exist but
// cannot be watched. One reconciliation must skip each failing directory and
// fall back to the nearest watchable ancestor, so Watch succeeds, reports the
// fallback once, and moves the watch back down when the directories become
// watchable again.
func TestWatch_FallbackBelowTwoUnwatchableLevels(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	if runtime.GOOS == "darwin" {
		t.Skip("kqueue opens directories with O_EVTONLY, which needs no read permission, so a 0o100 configuration directory stays watchable")
	}
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}
	if err := os.Chmod(sessions, 0o000); err != nil {
		t.Fatalf("removing permissions from the registry directory: %v", err)
	}
	if err := os.Chmod(dir, 0o100); err != nil {
		t.Fatalf("removing permissions from the configuration directory: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(dir, 0o700)
		_ = os.Chmod(sessions, 0o700)
	})

	// zeros is touched only on the watcher's run goroutine: by the callback and
	// by the afterHandle hook that reports it here.
	var zeros int
	pids := make(chan int, 256)
	stop, err := Watch(dir, func(pid int) {
		if pid == 0 {
			zeros++
		}
		pids <- pid
	})
	if err != nil {
		t.Fatalf("Watch above unwatchable configuration and registry directories: %v", err)
	}
	defer stop()

	// The fallback to the ancestor is reported once, before any event arrives.
	aWaitPID(t, pids, 0)

	handled := make(chan fallbackHandled, 512)
	moved := make(chan struct{})
	var movedOnce sync.Once
	afterHandle := func(event fsnotify.Event) {
		var path string
		if w := sharedWatcherForTest(dir); w != nil {
			path = w.watchPath
		}
		got := fallbackHandled{name: filepath.Clean(event.Name), watchPath: path, zeros: zeros}
		handled <- got
		if got.watchPath == sessions {
			movedOnce.Do(func() { close(moved) })
		}
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	// Events in the ancestor are unrelated to every candidate directory. The
	// watcher must stay on the ancestor and must not report the fallback again.
	const unrelated = 5
	for i := 0; i <= unrelated; i++ {
		name := filepath.Join(root, "aaa-"+strconv.Itoa(i))
		aWriteFile(t, name, []byte("x"))
		got := aWaitFallbackHandled(t, handled, name)
		if got.watchPath != root {
			t.Fatalf("event %d: watch path = %q, want the configuration directory parent %q", i+1, got.watchPath, root)
		}
		if got.zeros != 1 {
			t.Fatalf("event %d: %d callbacks reported process id 0, want the single fallback report", i+1, got.zeros)
		}
	}

	// Block the event loop inside handleEvent, restore both modes while it is
	// blocked, then release it: the reconciliation handling that event sees the
	// restored directories.
	arrived := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHandling := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseHandling)
	restoreEvent := filepath.Join(root, "zzz-restore")
	var pauseOnce sync.Once
	beforeHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) != restoreEvent {
			return
		}
		pauseOnce.Do(func() {
			close(arrived)
			<-release
		})
	}
	testWatchBeforeHandleEvent.Store(&beforeHandle)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	aWriteFile(t, restoreEvent, []byte("x"))
	select {
	case <-arrived:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not receive an event on the ancestor watch")
	}

	if err := os.Chmod(sessions, 0o700); err != nil {
		t.Fatalf("restoring registry directory permissions: %v", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("restoring configuration directory permissions: %v", err)
	}
	releaseHandling()
	select {
	case <-moved:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not move its watch down to the registry directory after the directories became watchable")
	}

	// No ancestor event follows this write, so only a watch on the registry
	// directory reports it.
	aDrain(pids)
	const pid = 7852
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-fallback-both.sock",
	})
	aWaitPID(t, pids, pid)
}

// TestWatch_FallbackSkipsFailedAdds asserts the same fallback through the Add
// seam, so it runs where the platform cannot be made to refuse a directory:
// kqueue opens with O_EVTONLY, which needs no read permission. Both deeper
// levels fail in one reconciliation, which must skip them and fall back to the
// ancestor, then move down once Add succeeds again.
func TestWatch_FallbackSkipsFailedAdds(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	fail := func(fsw *fsnotify.Watcher, path string) error {
		if path == sessions || path == dir {
			return errors.New("injected watch failure")
		}
		return fsw.Add(path)
	}
	testWatchAdd.Store(&fail)
	t.Cleanup(func() { testWatchAdd.Store(nil) })

	var zeros int
	pids := make(chan int, 256)
	stop, err := Watch(dir, func(pid int) {
		if pid == 0 {
			zeros++
		}
		pids <- pid
	})
	if err != nil {
		t.Fatalf("Watch with two failing Add attempts: %v", err)
	}
	defer stop()

	aWaitPID(t, pids, 0)

	handled := make(chan fallbackHandled, 512)
	moved := make(chan struct{})
	var movedOnce sync.Once
	afterHandle := func(event fsnotify.Event) {
		var path string
		if w := sharedWatcherForTest(dir); w != nil {
			path = w.watchPath
		}
		got := fallbackHandled{name: filepath.Clean(event.Name), watchPath: path, zeros: zeros}
		handled <- got
		if got.watchPath == sessions {
			movedOnce.Do(func() { close(moved) })
		}
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	// These names are outside the configuration directory, so an event about
	// one adds no 0 of its own.
	const unrelated = 5
	for i := 0; i <= unrelated; i++ {
		name := filepath.Join(root, "aaa-"+strconv.Itoa(i))
		aWriteFile(t, name, []byte("x"))
		got := aWaitFallbackHandled(t, handled, name)
		if got.watchPath != root {
			t.Fatalf("event %d: watch path = %q, want the configuration directory parent %q", i+1, got.watchPath, root)
		}
		if got.zeros != 1 {
			t.Fatalf("event %d: %d callbacks reported process id 0, want the single fallback report", i+1, got.zeros)
		}
	}

	// Block the event loop inside handleEvent, let Add succeed again while it is
	// blocked, then release it so that event's reconciliation moves the watch
	// down.
	arrived := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHandling := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseHandling)
	restoreEvent := filepath.Join(root, "zzz-restore")
	var pauseOnce sync.Once
	beforeHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) != restoreEvent {
			return
		}
		pauseOnce.Do(func() {
			close(arrived)
			<-release
		})
	}
	testWatchBeforeHandleEvent.Store(&beforeHandle)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	aWriteFile(t, restoreEvent, []byte("x"))
	select {
	case <-arrived:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not receive an event on the ancestor watch")
	}
	testWatchAdd.Store(nil)
	releaseHandling()
	select {
	case <-moved:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not move its watch down to the registry directory after Add succeeded again")
	}

	aDrain(pids)
	const pid = 7853
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-fallback-failed-adds.sock",
	})
	aWaitPID(t, pids, pid)
}

// aWaitFallbackHandled waits until the watcher has handled the event for want.
// Events for other names are ignored.
func aWaitFallbackHandled(t *testing.T, handled <-chan fallbackHandled, want string) fallbackHandled {
	t.Helper()
	timer := time.NewTimer(aWaitTimeout)
	defer timer.Stop()
	for {
		select {
		case got := <-handled:
			if got.name == want {
				return got
			}
		case <-timer.C:
			t.Fatalf("the watcher did not handle the event for %s", want)
			return fallbackHandled{}
		}
	}
}

// failureSetEvent is one event the watcher handled, with the watch path and the
// number of callbacks reporting process id 0 that handling that event added.
type failureSetEvent struct {
	name      string
	watchPath string
	zeros     int
}

// TestWatch_StartupReportsUnwatchableRegistry checks that a startup pass whose
// registry directory cannot be watched reports the fallback with exactly one 0
// even though the configuration directory itself is watchable.
func TestWatch_StartupReportsUnwatchableRegistry(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}
	if runtime.GOOS == "darwin" {
		// kqueue opens directories with O_EVTONLY, which needs no read
		// permission, so the failure is injected through the Add seam instead.
		fail := func(fsw *fsnotify.Watcher, path string) error {
			if path == sessions {
				return errors.New("injected watch failure")
			}
			return fsw.Add(path)
		}
		testWatchAdd.Store(&fail)
		t.Cleanup(func() { testWatchAdd.Store(nil) })
	} else {
		if err := os.Chmod(sessions, 0o000); err != nil {
			t.Fatalf("removing permissions from the registry directory: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(sessions, 0o700) })
	}

	var zeros atomic.Int64
	pids := make(chan int, 256)
	stop, err := Watch(dir, func(pid int) {
		if pid == 0 {
			zeros.Add(1)
		}
		pids <- pid
	})
	if err != nil {
		t.Fatalf("Watch with an unwatchable registry directory and a watchable configuration directory: %v", err)
	}
	defer stop()

	aWaitPID(t, pids, 0)
	aDrain(pids)
	if got := zeros.Load(); got != 1 {
		t.Fatalf("%d callbacks reported process id 0 after Watch, want exactly one", got)
	}

	// An unchanged failure set adds only the event's own 0; a second 0 means the
	// startup failure was reported again.
	handled := make(chan failureSetEvent, 16)
	afterHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) != filepath.Join(dir, "probe") {
			return
		}
		var path string
		if w := sharedWatcherForTest(dir); w != nil {
			path = w.watchPath
		}
		handled <- failureSetEvent{name: filepath.Clean(event.Name), watchPath: path, zeros: int(zeros.Load())}
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	if err := os.Mkdir(filepath.Join(dir, "probe"), 0o700); err != nil {
		t.Fatalf("creating a probe directory: %v", err)
	}
	got := aWaitFailureSetEvent(t, handled, filepath.Join(dir, "probe"))
	if got.watchPath != dir {
		t.Fatalf("watch path = %q, want the configuration directory %q", got.watchPath, dir)
	}
	if got.zeros != 2 {
		t.Fatalf("%d callbacks reported process id 0 after one more event, want the startup report plus the event's own", got.zeros)
	}
}

// TestWatch_FallbackReportsFailureSetChanges checks that a changed failure set
// is reported once, an unchanged one is not, and a failure-free pass clears the
// record so the same failure is reported again after it recurs.
func TestWatch_FallbackReportsFailureSetChanges(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	sessions := aSessionsDir(dir)
	// The registry directory exists before the watcher starts; created
	// afterwards, the watch would stay on whichever directory the first
	// notification happened to observe.
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	// The seam fails the two deepest candidates with a message the test
	// controls; an empty message lets Add through.
	var (
		seamMu  sync.Mutex
		failMsg string
	)
	fail := func(fsw *fsnotify.Watcher, path string) error {
		seamMu.Lock()
		msg := failMsg
		seamMu.Unlock()
		if msg != "" && (path == sessions || path == dir) {
			return errors.New(msg)
		}
		return fsw.Add(path)
	}
	setFail := func(msg string) {
		seamMu.Lock()
		failMsg = msg
		seamMu.Unlock()
	}
	testWatchAdd.Store(&fail)
	t.Cleanup(func() { testWatchAdd.Store(nil) })

	var zeros atomic.Int64
	stop, err := Watch(dir, func(pid int) {
		if pid == 0 {
			zeros.Add(1)
		}
	})
	if err != nil {
		t.Fatalf("Watch on a watchable registry directory: %v", err)
	}
	defer stop()

	// An armed loss drops the installed watch once, when the event for the
	// record it targets is handled, leaving the state a watch removal leaves, so
	// that event's reconciliation must re-add the candidates.
	var (
		dropMu     sync.Mutex
		dropTarget string
		dropArmed  bool
	)
	armLoss := func(target string) {
		dropMu.Lock()
		dropTarget = target
		dropArmed = true
		dropMu.Unlock()
	}
	var zerosAtStart int64
	beforeHandle := func(event fsnotify.Event) {
		dropMu.Lock()
		armed := dropArmed && filepath.Clean(event.Name) == dropTarget
		if armed {
			dropArmed = false
		}
		dropMu.Unlock()
		if armed {
			if w := sharedWatcherForTest(dir); w != nil {
				_ = w.fsw.Remove(w.watchPath)
				w.watchPath = ""
			}
		}
		zerosAtStart = zeros.Load()
	}
	testWatchBeforeHandleEvent.Store(&beforeHandle)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	handled := make(chan failureSetEvent, 512)
	afterHandle := func(event fsnotify.Event) {
		var path string
		if w := sharedWatcherForTest(dir); w != nil {
			path = w.watchPath
		}
		handled <- failureSetEvent{
			name:      filepath.Clean(event.Name),
			watchPath: path,
			zeros:     int(zeros.Load() - zerosAtStart),
		}
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	setFail("injected watch failure one")
	const firstPID = 7881
	record := filepath.Join(sessions, strconv.Itoa(firstPID)+".json")
	armLoss(record)
	aWriteRecord(t, dir, firstPID, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-failure-set.sock",
	})
	got := aWaitFailureSetEvent(t, handled, record)
	if got.watchPath != root {
		t.Fatalf("watch path after both directories failed = %q, want the parent %q", got.watchPath, root)
	}
	if got.zeros != 1 {
		t.Fatalf("the changed failure set added %d callbacks with 0, want exactly one", got.zeros)
	}

	// The same failure set on later events is not reported again.
	for i := 0; i < 3; i++ {
		name := filepath.Join(root, "aaa-"+strconv.Itoa(i))
		if err := os.Mkdir(name, 0o700); err != nil {
			t.Fatalf("creating unrelated directory: %v", err)
		}
		got := aWaitFailureSetEvent(t, handled, name)
		if got.watchPath != root {
			t.Fatalf("event %d: watch path = %q, want %q", i+1, got.watchPath, root)
		}
		if got.zeros != 0 {
			t.Fatalf("event %d: an unchanged failure set added %d callbacks with 0, want none", i+1, got.zeros)
		}
	}

	// A changed error text is a changed failure set and is reported once.
	setFail("injected watch failure two")
	changed := filepath.Join(root, "bbb-changed")
	if err := os.Mkdir(changed, 0o700); err != nil {
		t.Fatalf("creating the changed-failure directory: %v", err)
	}
	got = aWaitFailureSetEvent(t, handled, changed)
	if got.zeros != 1 {
		t.Fatalf("a changed error text added %d callbacks with 0, want exactly one", got.zeros)
	}

	// A failure-free pass moves the watch down and clears the record.
	setFail("")
	moved := filepath.Join(root, "ccc-moved")
	if err := os.Mkdir(moved, 0o700); err != nil {
		t.Fatalf("creating the recovered directory: %v", err)
	}
	got = aWaitFailureSetEvent(t, handled, moved)
	if got.watchPath != sessions {
		t.Fatalf("watch path after Add succeeded again = %q, want %q", got.watchPath, sessions)
	}

	// The same failure as before is reported again because the failure-free
	// pass cleared the record.
	setFail("injected watch failure two")
	const secondPID = 7882
	record2 := filepath.Join(sessions, strconv.Itoa(secondPID)+".json")
	armLoss(record2)

	// An event the loss does not target must not consume it: the backend may
	// deliver events the test did not cause, and the loss belongs to the record
	// written below.
	noise := filepath.Join(sessions, "zzz-noise")
	aWriteFile(t, noise, []byte("x"))
	aWaitFailureSetEvent(t, handled, noise)

	aWriteRecord(t, dir, secondPID, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-failure-set.sock",
	})
	got = aWaitFailureSetEvent(t, handled, record2)
	if got.watchPath != root {
		t.Fatalf("watch path after the failure recurred = %q, want the parent %q", got.watchPath, root)
	}
	if got.zeros != 1 {
		t.Fatalf("the recurring failure added %d callbacks with 0, want exactly one", got.zeros)
	}
}

// TestWatch_FallbackReportsPathOnlyChange checks that a failure set whose paths
// changed while its error text and failure count did not is reported again, so
// the dedupe keys each failure by its path as well as its error.
func TestWatch_FallbackReportsPathOnlyChange(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	sessions := aSessionsDir(dir)
	superRoot := filepath.Dir(root)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	// The seam refuses the paths in failPaths with one fixed error text, so a
	// pass can fail a different pair of candidates with the same text.
	var (
		seamMu    sync.Mutex
		failPaths = make(map[string]bool)
	)
	const msg = "injected watch failure"
	fail := func(fsw *fsnotify.Watcher, path string) error {
		seamMu.Lock()
		failing := failPaths[path]
		seamMu.Unlock()
		if failing {
			return errors.New(msg)
		}
		return fsw.Add(path)
	}
	setFailPaths := func(paths ...string) {
		seamMu.Lock()
		failPaths = make(map[string]bool, len(paths))
		for _, path := range paths {
			failPaths[path] = true
		}
		seamMu.Unlock()
	}
	testWatchAdd.Store(&fail)
	t.Cleanup(func() { testWatchAdd.Store(nil) })

	var zeros atomic.Int64
	stop, err := Watch(dir, func(pid int) {
		if pid == 0 {
			zeros.Add(1)
		}
	})
	if err != nil {
		t.Fatalf("Watch on a watchable registry directory: %v", err)
	}
	defer stop()

	// The watcher goroutine runs beforeAction when the event for the path it
	// names is about to be handled, so the test moves the watch and changes the
	// failure set without racing the event loop.
	var (
		actionMu     sync.Mutex
		actionTarget string
		beforeAction func()
		zerosAtStart int64
	)
	setAction := func(target string, action func()) {
		actionMu.Lock()
		actionTarget = target
		beforeAction = action
		actionMu.Unlock()
	}
	beforeHandle := func(event fsnotify.Event) {
		actionMu.Lock()
		target := actionTarget
		action := beforeAction
		actionMu.Unlock()
		if action != nil && filepath.Clean(event.Name) == target {
			action()
		}
		zerosAtStart = zeros.Load()
	}
	testWatchBeforeHandleEvent.Store(&beforeHandle)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	handled := make(chan failureSetEvent, 128)
	afterHandle := func(event fsnotify.Event) {
		var path string
		if w := sharedWatcherForTest(dir); w != nil {
			path = w.watchPath
		}
		handled <- failureSetEvent{
			name:      filepath.Clean(event.Name),
			watchPath: path,
			zeros:     int(zeros.Load() - zerosAtStart),
		}
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	moveWatch := func(from, to string) func() {
		var once sync.Once
		return func() {
			once.Do(func() {
				w := sharedWatcherForTest(dir)
				if w == nil {
					return
				}
				_ = w.fsw.Remove(from)
				if to != "" {
					_ = w.fsw.Add(to)
				}
				w.watchPath = to
			})
		}
	}

	// The first pass fails the registry and configuration directories and moves
	// the watch to the parent: one 0 for the report and one for the event's own
	// non-record name.
	setFailPaths(sessions, dir)
	first := filepath.Join(sessions, "aaa-first")
	setAction(first, moveWatch(sessions, root))
	if err := os.Mkdir(first, 0o700); err != nil {
		t.Fatalf("creating the trigger in the registry directory: %v", err)
	}
	got := aWaitFailureSetEvent(t, handled, first)
	if got.watchPath != root {
		t.Fatalf("watch path after the registry and configuration directories failed = %q, want %q", got.watchPath, root)
	}
	if got.zeros != 2 {
		t.Fatalf("the first failure set added %d callbacks with 0, want the report and the event's own", got.zeros)
	}

	// The same paths and text add no 0.
	setAction("", nil)
	same := filepath.Join(root, "aaa-same")
	if err := os.Mkdir(same, 0o700); err != nil {
		t.Fatalf("creating the unchanged-set trigger: %v", err)
	}
	got = aWaitFailureSetEvent(t, handled, same)
	if got.zeros != 0 {
		t.Fatalf("the unchanged failure set added %d callbacks with 0, want none", got.zeros)
	}

	// The registry directory disappears, so the same text and failure count now
	// name the configuration directory and the parent. Only the changed path can
	// make this a new set, and the event is outside the configuration directory,
	// so the set change contributes exactly one 0.
	if err := os.RemoveAll(sessions); err != nil {
		t.Fatalf("removing the registry directory: %v", err)
	}
	setFailPaths(dir, root)
	changed := filepath.Join(root, "bbb-changed")
	setAction(changed, moveWatch(root, superRoot))
	if err := os.Mkdir(changed, 0o700); err != nil {
		t.Fatalf("creating the changed-set trigger: %v", err)
	}
	got = aWaitFailureSetEvent(t, handled, changed)
	if got.watchPath != superRoot {
		t.Fatalf("watch path after the parent pair failed = %q, want %q", got.watchPath, superRoot)
	}
	if got.zeros != 1 {
		t.Fatalf("a failure set whose paths changed but whose text and count did not added %d callbacks with 0, want exactly one", got.zeros)
	}
}

// TestWatch_FallbackReinstallDoesNotRereport checks that rebuilding a watch at
// the same level after it was lost does not report a failure set that was
// already reported: a successful Add does not clear the recorded set.
func TestWatch_FallbackReinstallDoesNotRereport(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	fail := func(fsw *fsnotify.Watcher, path string) error {
		if path == sessions {
			return errors.New("injected watch failure")
		}
		return fsw.Add(path)
	}
	testWatchAdd.Store(&fail)
	t.Cleanup(func() { testWatchAdd.Store(nil) })

	// The probe's own event is fed through the test hook, so the reinstall runs
	// whether or not the backend reports the directory's creation.
	probe := filepath.Join(dir, "probe")
	probeEvents := make(chan fsnotify.Event, 1)
	testWatchEventSource = func() <-chan fsnotify.Event { return probeEvents }
	t.Cleanup(func() { testWatchEventSource = nil })

	var zeros atomic.Int64
	pids := make(chan int, 128)
	stop, err := Watch(dir, func(pid int) {
		if pid == 0 {
			zeros.Add(1)
		}
		pids <- pid
	})
	if err != nil {
		t.Fatalf("Watch with an unwatchable registry directory: %v", err)
	}
	defer stop()

	aWaitPID(t, pids, 0)
	aDrain(pids)

	// The drop leaves the watch as a removal does; a successful re-add must not
	// clear the reported failure set, so the only 0 the probe adds is the
	// configuration directory's own.
	var zerosAtStart int64
	var dropOnce sync.Once
	beforeHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) == probe {
			dropOnce.Do(func() {
				if w := sharedWatcherForTest(dir); w != nil {
					_ = w.fsw.Remove(w.watchPath)
					w.watchPath = ""
				}
			})
		}
		zerosAtStart = zeros.Load()
	}
	testWatchBeforeHandleEvent.Store(&beforeHandle)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	handled := make(chan int, 16)
	afterHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) != probe {
			return
		}
		handled <- int(zeros.Load() - zerosAtStart)
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	if err := os.Mkdir(probe, 0o700); err != nil {
		t.Fatalf("creating a probe directory: %v", err)
	}
	probeEvents <- fsnotify.Event{Name: probe, Op: fsnotify.Create}
	select {
	case delta := <-handled:
		if delta != 1 {
			t.Fatalf("the probe event added %d callbacks with 0, want only the configuration directory's own; the successful Add re-reported the fallback", delta)
		}
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not handle the probe event")
	}
}

// TestWatch_FallbackTriesEachCandidateOnce checks that one reconciliation
// attempts each candidate level at most once, so the search is bounded by the
// number of levels rather than by the attempt bound.
func TestWatch_FallbackTriesEachCandidateOnce(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	var (
		attemptsMu sync.Mutex
		attempts   = make(map[string]int)
	)
	fail := func(fsw *fsnotify.Watcher, path string) error {
		attemptsMu.Lock()
		attempts[path]++
		attemptsMu.Unlock()
		if path == sessions || path == dir {
			return errors.New("injected watch failure")
		}
		return fsw.Add(path)
	}
	testWatchAdd.Store(&fail)
	t.Cleanup(func() { testWatchAdd.Store(nil) })

	stop, err := Watch(dir, func(int) {})
	if err != nil {
		t.Fatalf("Watch with two failing Add attempts: %v", err)
	}
	defer stop()

	attemptsMu.Lock()
	defer attemptsMu.Unlock()
	total := 0
	for path, n := range attempts {
		total += n
		if n > 1 {
			t.Fatalf("Add on %q was attempted %d times in one reconciliation, want at most once", path, n)
		}
	}
	if levels := aCandidateLevels(dir); total > levels {
		t.Fatalf("%d Add attempts in one reconciliation, more than the %d candidate levels", total, levels)
	}
}

// TestWatch_AllAddsFailNamesEveryFailure checks that Watch reports each failing
// candidate with its Add error instead of an empty "no directory to watch"
// message.
func TestWatch_AllAddsFailNamesEveryFailure(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}

	const msg = "injected watch failure"
	fail := func(*fsnotify.Watcher, string) error { return errors.New(msg) }
	testWatchAdd.Store(&fail)
	t.Cleanup(func() { testWatchAdd.Store(nil) })

	if _, err := Watch(dir, func(int) {}); err == nil {
		t.Fatal("Watch with every candidate failing returned no error")
	} else {
		got := err.Error()
		for _, path := range []string{sessions, dir, root} {
			if !strings.Contains(got, path) {
				t.Fatalf("Watch error %q does not name the failing path %q", got, path)
			}
		}
		if n := strings.Count(got, msg); n != aCandidateLevels(dir) {
			t.Fatalf("Watch error names %d failures, want one per candidate level (%d): %q", n, aCandidateLevels(dir), got)
		}
	}
}

// aCandidateLevels counts the directories one reconciliation considers: the
// registry directory, the configuration directory and every ancestor of the
// configuration directory.
func aCandidateLevels(configDir string) int {
	n := 2
	for p := filepath.Dir(configDir); ; p = filepath.Dir(p) {
		n++
		if filepath.Dir(p) == p {
			return n
		}
	}
}

// aWaitFailureSetEvent waits until the watcher has handled the event for want.
// Events for other names are ignored.
func aWaitFailureSetEvent(t *testing.T, handled <-chan failureSetEvent, want string) failureSetEvent {
	t.Helper()
	timer := time.NewTimer(aWaitTimeout)
	defer timer.Stop()
	for {
		select {
		case got := <-handled:
			if got.name == want {
				return got
			}
		case <-timer.C:
			t.Fatalf("the watcher did not handle the event for %s", want)
			return failureSetEvent{}
		}
	}
}

// TestWatch_SharesOneWatcher checks that every Watch call for one configuration
// directory reuses the same watcher.
func TestWatch_SharesOneWatcher(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	stopFirst, err := Watch(dir, func(int) {})
	if err != nil {
		t.Fatalf("first Watch: %v", err)
	}
	defer stopFirst()
	shared := sharedWatcherForTest(dir)
	if shared == nil {
		t.Fatal("no watcher is registered after the first Watch")
	}

	stopSecond, err := Watch(dir, func(int) {})
	if err != nil {
		t.Fatalf("second Watch: %v", err)
	}
	defer stopSecond()
	if got := sharedWatcherForTest(dir); got != shared {
		t.Fatal("the second Watch call built another watcher instead of sharing the first")
	}

	stopThird, err := Watch(dir, func(int) {})
	if err != nil {
		t.Fatalf("third Watch: %v", err)
	}
	if got := sharedWatcherForTest(dir); got != shared {
		t.Fatal("the third Watch call built another watcher instead of sharing the first")
	}

	stopSecond()
	if got := sharedWatcherForTest(dir); got != shared {
		t.Fatal("removing one registration replaced the shared watcher")
	}
	stopThird()
	stopFirst()
	if got := sharedWatcherForTest(dir); got != nil {
		t.Fatal("the watcher is still registered after the last registration was removed")
	}
}

// TestWatch_RegistryDirectoryAppearsThenRewrite checks that a record written
// and then rewritten after the registry directory appears is reported both
// times.
func TestWatch_RegistryDirectoryAppearsThenRewrite(t *testing.T) {
	dir := t.TempDir()

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}
	aWaitPID(t, pids, 0)

	aWriteRecord(t, dir, 6751, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-appears.sock",
	})
	aWaitPID(t, pids, 6751)

	aWriteRecord(t, dir, 6751, map[string]any{
		"name":                "renamed",
		"messagingSocketPath": "/tmp/watch-appears.sock",
	})
	aWaitPID(t, pids, 6751)
}

// TestWatch_FileWatcherErrorCallsBackWithZero checks that a file watcher error
// calls back with 0.
func TestWatch_FileWatcherErrorCallsBackWithZero(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	pids := make(chan int, 16)
	w, err := newWatcher(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("newWatcher: %v", err)
	}
	t.Cleanup(w.shutdown)

	w.handleWatchError()

	aWaitPID(t, pids, 0)
}

// TestWatch_RegistryDirectoryRemovedAndRecreated checks that a record written
// after the registry directory is removed and recreated is reported.
func TestWatch_RegistryDirectoryRemovedAndRecreated(t *testing.T) {
	dir := t.TempDir()
	const pid = 6901
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "before",
		"messagingSocketPath": "/tmp/watch-recreate.sock",
	})

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(p int) { pids <- p })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	var recreated sync.Once
	// Recreate only when the directory is really absent, and consume the Once
	// only after that check, or RemoveAll may delete it again. Any event will do:
	// the removal notification may never arrive, and the condition is the
	// directory's absence, not a particular event.
	beforeHandle := func(fsnotify.Event) {
		if info, err := os.Stat(aSessionsDir(dir)); err == nil && info.IsDir() {
			return
		}
		recreated.Do(func() {
			if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
				t.Errorf("recreating sessions directory: %v", err)
			}
		})
	}
	testWatchBeforeHandleEvent.Store(&beforeHandle)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	removalHandled := make(chan struct{})
	signalHandled := func() {
		select {
		case <-removalHandled:
		default:
			close(removalHandled)
		}
	}
	afterHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) == aSessionsDir(dir) &&
			event.Op&(fsnotify.Remove|fsnotify.Rename) != 0 {
			signalHandled()
			return
		}
		// A missing directory also counts as handled because the directory's own
		// removal notification may never arrive.
		if _, err := os.Stat(aSessionsDir(dir)); err != nil {
			signalHandled()
		}
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	if err := os.RemoveAll(aSessionsDir(dir)); err != nil {
		t.Fatalf("removing sessions directory: %v", err)
	}

	select {
	case <-removalHandled:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not handle the registry directory's removal")
	}

	aDrain(pids)

	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "after",
		"messagingSocketPath": "/tmp/watch-recreate.sock",
	})
	aWaitPID(t, pids, pid)
}

// TestWatch_RegistryDirectoryCreatedBetweenStatAndAdd checks that a registry
// directory created between the existence check and Add is still watched.
func TestWatch_RegistryDirectoryCreatedBetweenStatAndAdd(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	var created sync.Once
	statAddWindow := func() {
		created.Do(func() {
			if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
				t.Errorf("creating sessions directory in the Stat/Add window: %v", err)
			}
		})
	}
	testWatchAfterStatBeforeAdd.Store(&statAddWindow)
	t.Cleanup(func() { testWatchAfterStatBeforeAdd.Store(nil) })

	removalHandled := make(chan struct{})
	afterHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) != aSessionsDir(dir) {
			return
		}
		if event.Op&(fsnotify.Remove|fsnotify.Rename) == 0 {
			return
		}
		select {
		case <-removalHandled:
		default:
			close(removalHandled)
		}
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	if err := os.RemoveAll(aSessionsDir(dir)); err != nil {
		t.Fatalf("removing sessions directory: %v", err)
	}

	select {
	case <-removalHandled:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not handle the registry directory's removal")
	}
	aDrain(pids)

	const pid = 6851
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-stat-add.sock",
	})
	aWaitPID(t, pids, pid)
}

// TestWatch_ConfigDirectoryRemovedAndRecreated checks that losing the
// configuration directory calls back with 0 and that the watch recovers when it
// reappears.
func TestWatch_ConfigDirectoryRemovedAndRecreated(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	if err := os.MkdirAll(aSessionsDir(dir), 0o700); err != nil {
		t.Fatalf("creating sessions directory: %v", err)
	}

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stop()

	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("removing configuration directory: %v", err)
	}
	aWaitPID(t, pids, 0)
	aDrain(pids)

	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("recreating configuration directory: %v", err)
	}

	const pid = 7001
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-config-recreate.sock",
	})
	aWaitPID(t, pids, pid)
}

// TestWatch_UnwatchableTargetNotifiesZeroOnce checks that retrying an
// unwatchable configuration directory on later notifications does not report
// the fallback to the callbacks a second time.
func TestWatch_UnwatchableTargetNotifiesZeroOnce(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	root := t.TempDir()
	dir := filepath.Join(root, "config")
	if err := os.Mkdir(dir, 0o000); err != nil {
		t.Fatalf("creating the unwatchable configuration directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	pids := make(chan int, 128)
	w, err := newWatcher(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("newWatcher above an unwatchable configuration directory: %v", err)
	}
	t.Cleanup(w.shutdown)

	aWaitPID(t, pids, 0)
	aDrain(pids)

	// The event names must sort before "config" because the kqueue backend's
	// directory scan stops at the first entry it cannot watch.
	handled := make(chan string, 16)
	afterHandle := func(event fsnotify.Event) { handled <- filepath.Clean(event.Name) }
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	const events = 6
	for i := 0; i < events; i++ {
		name := filepath.Join(root, "aaa-"+strconv.Itoa(i))
		aWriteFile(t, name, []byte("x"))
		aWaitHandledEvent(t, handled, name)

		// The callback runs inside handleEvent and the hook runs after it
		// returns, so every report this event caused is already queued.
		for draining := true; draining; {
			select {
			case pid := <-pids:
				if pid != 0 {
					t.Fatalf("event %d reported process id %d, want only the fallback's 0", i+1, pid)
				}
				t.Fatalf("event %d reported the fallback again, want the single report sent before the events", i+1)
			default:
				draining = false
			}
		}
	}
}

func aWaitHandledEvent(t *testing.T, handled <-chan string, want string) {
	t.Helper()
	timer := time.NewTimer(aWaitTimeout)
	defer timer.Stop()
	for {
		select {
		case got := <-handled:
			if got == want {
				return
			}
		case <-timer.C:
			t.Fatalf("the watcher did not handle the event for %s", want)
		}
	}
}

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

// TestWatch_ConfigDirectoryAbsentAtStart checks that a configuration directory
// absent at startup is reported as 0 and that a record written after it appears
// is reported.
func TestWatch_ConfigDirectoryAbsentAtStart(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "config")

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch on a configuration directory that does not exist yet: %v", err)
	}
	defer stop()

	aWaitPID(t, pids, 0)

	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating configuration directory: %v", err)
	}

	const pid = 7601
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-startup-fallback.sock",
	})
	aWaitPID(t, pids, pid)
}

// TestWatch_SessionsDirectoryAppearsLater checks that a record written while
// the registry directory appears is reported.
func TestWatch_SessionsDirectoryAppearsLater(t *testing.T) {
	dir := t.TempDir()

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch on a configuration directory without a registry directory: %v", err)
	}
	defer stop()

	const pid = 7602
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-sessions-later.sock",
	})
	aWaitPID(t, pids, pid)
}

// TestWatch_UnwatchableRegistryMovesBackDownAfterEvent checks that a registry
// directory whose watch could not be installed at startup gets that watch
// installed when the configuration directory reports a change, so a record
// written afterwards is delivered.
func TestWatch_UnwatchableRegistryMovesBackDownAfterEvent(t *testing.T) {
	aSkipWithoutFilePermissions(t)
	dir := t.TempDir()
	sessions := aSessionsDir(dir)
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatalf("creating the registry directory: %v", err)
	}
	if err := os.Chmod(sessions, 0o000); err != nil {
		t.Fatalf("removing permissions from the registry directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(sessions, 0o700) })

	pids := make(chan int, 16)
	stop, err := Watch(dir, func(pid int) { pids <- pid })
	if err != nil {
		t.Fatalf("Watch on an unwatchable registry directory: %v", err)
	}
	defer stop()

	// The trigger name must sort before "sessions" because the kqueue rescan
	// stops at the first entry it cannot watch.
	trigger := filepath.Join(dir, "a-watch-trigger")
	t.Cleanup(func() { _ = os.Remove(trigger) })
	arrived := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHandling := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseHandling)
	var pauseOnce sync.Once
	beforeHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) != trigger {
			return
		}
		pauseOnce.Do(func() {
			close(arrived)
			<-release
		})
	}
	testWatchBeforeHandleEvent.Store(&beforeHandle)
	t.Cleanup(func() { testWatchBeforeHandleEvent.Store(nil) })

	// The hook runs on the run goroutine after the event has been handled,
	// including the reconciliation, so the watcher's recorded watch path is
	// read there rather than from this goroutine.
	handled := make(chan struct{})
	var handledOnce sync.Once
	var watchedPath string
	afterHandle := func(event fsnotify.Event) {
		if filepath.Clean(event.Name) != trigger {
			return
		}
		handledOnce.Do(func() {
			if w := sharedWatcherForTest(dir); w != nil {
				watchedPath = w.watchPath
			}
			close(handled)
		})
	}
	testWatchAfterHandleEvent.Store(&afterHandle)
	t.Cleanup(func() { testWatchAfterHandleEvent.Store(nil) })

	aWriteFile(t, trigger, []byte("trigger"))
	select {
	case <-arrived:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not receive the configuration directory's create event")
	}

	if err := os.Chmod(sessions, 0o700); err != nil {
		t.Fatalf("restoring registry directory permissions: %v", err)
	}
	releaseHandling()
	select {
	case <-handled:
	case <-time.After(aWaitTimeout):
		t.Fatal("the watcher did not handle the configuration directory's create event")
	}
	if watchedPath != sessions {
		t.Fatalf("watch path after the configuration directory's create event = %q, want %q", watchedPath, sessions)
	}

	const pid = 7851
	aWriteRecord(t, dir, pid, map[string]any{
		"name":                "agent",
		"messagingSocketPath": "/tmp/watch-moved-down.sock",
	})
	aWaitPID(t, pids, pid)
}
