package broker

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/wangzw/peers/internal/runlog"
)

func testWatchLogger() *slog.Logger {
	level := new(slog.LevelVar)
	level.Set(slog.LevelDebug)
	return runlog.NewLogger(io.Discard, level)
}

type fakeConfigDirSource struct {
	events chan fsnotify.Event
	errors chan error
}

func (s *fakeConfigDirSource) Events() <-chan fsnotify.Event { return s.events }
func (s *fakeConfigDirSource) Errors() <-chan error          { return s.errors }
func (s *fakeConfigDirSource) Close() error                  { return nil }

// TestConfigDirWatchReportsChanges checks that a write to the configuration
// file wakes the diagnostics-only retry.
func TestConfigDirWatchReportsChanges(t *testing.T) {
	dir := t.TempDir()
	configFile := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(configFile, []byte("broker: {}\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	w := startConfigDirWatch(configFile, filepath.Join(dir, "relays.yaml"), testWatchLogger())
	t.Cleanup(w.stopNow)

	if err := os.WriteFile(configFile, []byte("broker:\n  listen: ''\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	select {
	case <-w.events:
	case <-time.After(eventTimeout):
		t.Fatal("the configuration write did not wake the retry")
	}
}

// TestConfigDirWatchReportsRelaysChanges checks that a write to relays.yaml
// wakes the diagnostics-only retry.
func TestConfigDirWatchReportsRelaysChanges(t *testing.T) {
	dir := t.TempDir()
	configFile := filepath.Join(dir, "config.yaml")
	relaysFile := filepath.Join(dir, "relays.yaml")
	if err := os.WriteFile(configFile, []byte("broker: {}\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	w := startConfigDirWatch(configFile, relaysFile, testWatchLogger())
	t.Cleanup(w.stopNow)

	if err := os.WriteFile(relaysFile, []byte("relays:\n  home:\n    address: relay.example\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	select {
	case <-w.events:
	case <-time.After(eventTimeout):
		t.Fatal("the relays.yaml write did not wake the retry")
	}
}

// TestConfigDirWatchDebouncesBurst checks that changes inside one debounce
// window wake the retry once and a later change starts a new window.
func TestConfigDirWatchDebouncesBurst(t *testing.T) {
	const name = "config.yaml"
	names := map[string]bool{name: true}
	clock := newFakeClock(time.Now())
	source := &fakeConfigDirSource{
		events: make(chan fsnotify.Event),
		errors: make(chan error),
	}
	w := newConfigDirWatch(source, testWatchLogger(), clock)
	go w.run(names)
	t.Cleanup(w.stopNow)

	// noWake fails on a wake left in the buffer; call it after a send to the
	// unbuffered source.
	noWake := func() {
		t.Helper()
		select {
		case <-w.events:
			t.Fatal("an unexpected wake reached the retry")
		default:
		}
	}

	// change delivers one event and waits for the debounce to be armed.
	change := func() {
		t.Helper()
		want := clock.createdTimers() + 1
		source.events <- fsnotify.Event{Name: name, Op: fsnotify.Write}
		waitForTimers(t, clock, want)
		noWake()
	}

	waitWake := func() {
		t.Helper()
		select {
		case <-w.events:
		case <-time.After(eventTimeout):
			t.Fatal("a change did not wake the retry")
		}
	}

	before := clock.createdTimers()
	source.events <- fsnotify.Event{Name: "other.yaml", Op: fsnotify.Write}
	source.events <- fsnotify.Event{Name: name, Op: fsnotify.Chmod}
	change()
	if got := clock.createdTimers(); got != before+1 {
		t.Fatalf("ignored events armed the debounce: timers registered = %d, want %d", got, before+1)
	}

	clock.Advance(configDirWatchDebounce - 1)
	if got := clock.pendingTimers(); got != 1 {
		t.Fatalf("timers before the window ended = %d, want 1", got)
	}
	noWake()
	clock.Advance(1)
	waitWake()

	change()
	clock.Advance(configDirWatchDebounce / 2)
	change()
	clock.Advance(configDirWatchDebounce/2 + 1)
	if got := clock.pendingTimers(); got != 1 {
		t.Fatalf("timers a nanosecond past the first change's window = %d, want 1", got)
	}
	noWake()
	clock.Advance(configDirWatchDebounce/2 - 1)
	waitWake()

	change()
	change()
	change()
	if got := clock.pendingTimers(); got != 1 {
		t.Fatalf("timers while the burst is open = %d, want 1", got)
	}
	clock.Advance(configDirWatchDebounce)
	waitWake()
	if got := clock.pendingTimers(); got != 0 {
		t.Fatalf("the burst left %d timer(s) pending, want 0", got)
	}
	change()

	clock.Advance(configDirWatchDebounce)
	waitWake()
	noWake()
}

// waitForTimers waits until the clock has registered want timers.
func waitForTimers(t *testing.T, clock *fakeClock, want int) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for clock.createdTimers() < want {
		if !time.Now().Before(deadline) {
			t.Fatalf("timers registered = %d, want %d", clock.createdTimers(), want)
		}
		runtime.Gosched()
	}
}

// TestConfigDirWatchStopClosesCleanly checks that stopping closes the watcher
// and a later write neither wakes the retry nor blocks shutdown.
func TestConfigDirWatchStopClosesCleanly(t *testing.T) {
	dir := t.TempDir()
	configFile := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(configFile, []byte("broker: {}\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	w := startConfigDirWatch(configFile, filepath.Join(dir, "relays.yaml"), testWatchLogger())
	w.stopNow()
	select {
	case <-w.done:
	default:
		t.Fatal("stopNow returned before the watcher finished")
	}
	if err := os.WriteFile(configFile, []byte("broker:\n  listen: ''\n"), 0o600); err != nil {
		t.Fatalf("WriteFile after stop: %v", err)
	}
	// The window is the assertion: a wake after stop would be a violation.
	select {
	case <-w.events:
		t.Fatal("a write after stop woke the retry")
	case <-time.After(100 * time.Millisecond):
	}
	w.stopNow() // idempotent
}

// TestConfigDirWatchWithoutConfigFileIsInert checks that a Load failure with no
// configuration path leaves the watcher inert while the minute tick retries.
func TestConfigDirWatchWithoutConfigFileIsInert(t *testing.T) {
	w := startConfigDirWatch("", "", testWatchLogger())
	select {
	case <-w.done:
	default:
		t.Fatal("the inert watcher did not finish")
	}
	w.stopNow()
}
