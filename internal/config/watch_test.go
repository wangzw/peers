package config

import (
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

// eventTimeout bounds a wait on an event the test cannot force; it only decides
// how long a wait that will never complete takes to fail, since the success
// path selects on the event itself.
const eventTimeout = 30 * time.Second

// watchTestRoutes reports no default-route addresses, so a test not about routes
// never reads the host's routing table.
type watchTestRoutes struct{}

func (watchTestRoutes) DefaultRouteAddresses() ([]netip.Addr, error) { return nil, nil }

func newWatchCore(t *testing.T, body string, background bool, routes addressSource) (*core, string) {
	t.Helper()
	home := t.TempDir()
	c := newCore()
	c.skipDataCheck = true
	c.noBackground = !background
	c.checkRuntime = func() (string, error) { return filepath.Join(home, "run"), nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.now = func() time.Time { return time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC) }
	c.routesSrc = watchTestRoutes{}
	if routes != nil {
		c.routesSrc = routes
	}
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	writeRelaysSibling(t, path, body)
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c, path
}

func writeConfigBody(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func aliasOf(t *testing.T, c *core) string {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.values["broker.alias"].String
}

func countEvent(t *testing.T, c *core, kind EventKind, key string) int {
	t.Helper()
	events, err := c.readAudit(time.Time{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range events {
		if e.Event == kind && (key == "" || e.Key == key) {
			n++
		}
	}
	return n
}

// TestConfigWatchFallbackRescan checks that rescanOnce adopts a changed alias and
// records one config_file_changed event.
func TestConfigWatchFallbackRescan(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: old\n", false, nil)
	writeConfigBody(t, path, "broker:\n  alias: new\n")
	c.rescanOnce()
	if got := aliasOf(t, c); got != "new" {
		t.Fatalf("alias = %q, want new", got)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.alias"); n != 1 {
		t.Fatalf("config_file_changed records = %d, want 1", n)
	}
}

// TestConfigWatchRenameRecreate checks that a rename over the configuration file
// is adopted.
func TestConfigWatchRenameRecreate(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: old\n", false, nil)
	tmp := filepath.Join(filepath.Dir(path), "tmp-config")
	writeConfigBody(t, tmp, "broker:\n  alias: renamed\n")
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	c.rescanOnce()
	if got := aliasOf(t, c); got != "renamed" {
		t.Fatalf("alias = %q, want renamed", got)
	}
}

// TestConfigWatchHandleFSEvent checks that handleFSEvent reloads for the
// configuration file and ignores events for another file.
func TestConfigWatchHandleFSEvent(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: old\n", false, nil)
	writeConfigBody(t, path, "broker:\n  alias: event\n")
	w := &configWatcher{c: c}
	w.handleFSEvent(fsnotify.Event{Name: path, Op: fsnotify.Write})
	if got := aliasOf(t, c); got != "event" {
		t.Fatalf("alias = %q, want event", got)
	}
	writeConfigBody(t, path, "broker:\n  alias: ignored\n")
	w.handleFSEvent(fsnotify.Event{Name: filepath.Join(filepath.Dir(path), "other.yaml"), Op: fsnotify.Write})
	if got := aliasOf(t, c); got != "event" {
		t.Fatalf("alias = %q after unrelated event, want event", got)
	}
}

// TestConfigWatchSelfWriteIsNotReloaded checks that the file written by Set is
// not adopted again as an external change.
func TestConfigWatchSelfWriteIsNotReloaded(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  alias: old\n", false, nil)
	c.mu.Lock()
	_, err := c.setLocked(Actor{Account: "ana"}, "broker.alias", stringValue("self"))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	before := countEvent(t, c, EventConfigFileChanged, "")
	if before != 0 {
		t.Fatalf("unexpected config_file_changed records before rescan: %d", before)
	}
	c.rescanOnce()
	if after := countEvent(t, c, EventConfigFileChanged, ""); after != before {
		t.Fatalf("self-written file produced %d config_file_changed records", after-before)
	}
	if got := aliasOf(t, c); got != "self" {
		t.Fatalf("alias = %q, want self", got)
	}
}

// fakeWatchTimer is a debounce timer whose channel fires only when the test calls
// fire.
type fakeWatchTimer struct {
	c chan time.Time
}

func newFakeWatchTimer() *fakeWatchTimer {
	return &fakeWatchTimer{c: make(chan time.Time, 1)}
}

func (t *fakeWatchTimer) C() <-chan time.Time { return t.c }

func (t *fakeWatchTimer) Stop() bool { return true }

func (t *fakeWatchTimer) Reset(time.Duration) bool { return true }

func (t *fakeWatchTimer) fire() { t.c <- time.Now() }

// TestConfigWatchDebounceDelaysReload checks that a file event reloads only after
// the fake debounce timer fires.
func TestConfigWatchDebounceDelaysReload(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: old\n", false, nil)
	c.mu.Lock()
	c.noBackground = false
	c.mu.Unlock()

	const debounce = 37 * time.Millisecond
	fake := newFakeWatchTimer()
	armed := make(chan struct{})
	var once sync.Once
	var mu sync.Mutex
	var delays []time.Duration
	oldNewTimer := newWatchTimer
	newWatchTimer = func(d time.Duration) watchTimer {
		mu.Lock()
		delays = append(delays, d)
		mu.Unlock()
		once.Do(func() { close(armed) })
		return fake
	}
	defer func() { newWatchTimer = oldNewTimer }()

	w, err := startWatchWithDebounce(c, debounce)
	if err != nil {
		t.Fatal(err)
	}
	if w == nil || w.fsw == nil {
		if w != nil {
			w.stop()
		}
		t.Skip("fsnotify is unavailable on this host; there is no periodic rescan to fall back on, but Secret rereads the file before returning a value so the change is still observed")
	}
	defer w.stop()

	reloaded := make(chan struct{}, 1)
	c.mu.Lock()
	c.subs["broker.alias"] = append(c.subs["broker.alias"], func(old, new Value) {
		reloaded <- struct{}{}
	})
	c.mu.Unlock()

	writeConfigBody(t, path, "broker:\n  alias: watched\n")

	select {
	case <-armed:
	case <-time.After(eventTimeout):
		t.Fatal("the watcher did not arm the debounce after the file event")
	}

	mu.Lock()
	gotDelay := delays[0]
	mu.Unlock()
	if gotDelay != debounce {
		t.Fatalf("debounce = %v, want the injected %v", gotDelay, debounce)
	}
	if got := aliasOf(t, c); got != "old" {
		t.Fatalf("alias = %q while the debounce timer is armed, want old", got)
	}

	fake.fire()

	select {
	case <-reloaded:
	case <-time.After(eventTimeout):
		t.Fatal("the reload did not run after the debounce fired")
	}
	if got := aliasOf(t, c); got != "watched" {
		t.Fatalf("alias = %q after the debounce fired, want watched", got)
	}
}

// TestConfigWatchFSNotifySmoke checks that a real fsnotify event reloads the
// configuration.
func TestConfigWatchFSNotifySmoke(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  alias: old\n", true, watchTestRoutes{})
	if c.watch == nil {
		t.Skip("fsnotify is unavailable on this host; there is no periodic rescan to fall back on, but Secret rereads the file before returning a value so the change is still observed")
	}
	writeConfigBody(t, path, "broker:\n  alias: watched\n")
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if aliasOf(t, c) == "watched" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("alias = %q after waiting, want watched", aliasOf(t, c))
}

// TestRealWatchTimerResetAfterStop checks that resetting a stopped timer
// restarts it and that Stop and C delegate to time.Timer.
func TestRealWatchTimerResetAfterStop(t *testing.T) {
	timer := newRealWatchTimer(time.Hour)
	if !timer.Stop() {
		t.Fatal("Stop on a running timer = false, want true")
	}
	if timer.Reset(time.Hour) {
		t.Error("Reset after Stop = true, want false for an inactive timer")
	}
	if !timer.Stop() {
		t.Error("Stop after Reset = false, want true for the restarted timer")
	}
	if timer.C() == nil {
		t.Error("C() = nil, want the timer channel")
	}
}

// TestStartWatchWithDebounceWithoutBackground checks that startWatchWithDebounce
// returns a watcher only with background work.
func TestStartWatchWithDebounceWithoutBackground(t *testing.T) {
	c, _ := newWatchCore(t, "", false, nil)

	w, err := startWatchWithDebounce(c, time.Millisecond)
	if err != nil {
		t.Fatalf("startWatchWithDebounce error = %v, want nil", err)
	}
	if w != nil {
		t.Fatalf("startWatchWithDebounce = %v, want nil without background work", w)
	}

	c.mu.Lock()
	c.noBackground = false
	c.mu.Unlock()
	w, err = startWatchWithDebounce(c, time.Millisecond)
	if err != nil {
		t.Fatalf("startWatchWithDebounce error = %v, want nil", err)
	}
	if w == nil {
		t.Fatal("startWatchWithDebounce returned nil with background work enabled")
	}
	t.Cleanup(w.stop)
}

// TestStartWatchWithDebounceDefaultsNonPositive checks that a non-positive
// debounce falls back to the default.
func TestStartWatchWithDebounceDefaultsNonPositive(t *testing.T) {
	c, _ := newWatchCore(t, "", false, nil)
	c.mu.Lock()
	c.noBackground = false
	c.mu.Unlock()

	w, err := startWatchWithDebounce(c, 0)
	if err != nil {
		t.Fatalf("startWatchWithDebounce error = %v, want nil", err)
	}
	if w == nil {
		t.Fatal("startWatchWithDebounce returned nil with background work enabled")
	}
	defer w.stop()
	if w.debounce != defaultWatchDebounce {
		t.Fatalf("debounce = %v, want the default %v", w.debounce, defaultWatchDebounce)
	}
}

// TestStartWatchLogsUnwatchableDirectory checks that a watch on a missing
// config directory is logged and installs no filesystem watcher.
func TestStartWatchLogsUnwatchableDirectory(t *testing.T) {
	c, _ := newWatchCore(t, "", false, nil)
	logs := covLogger(c)
	missing := filepath.Join(t.TempDir(), "gone")
	c.mu.Lock()
	c.paths.ConfigFile = filepath.Join(missing, "config.yaml")
	c.noBackground = false
	c.mu.Unlock()

	w, err := startWatchWithDebounce(c, time.Millisecond)
	if err != nil {
		t.Fatalf("startWatchWithDebounce error = %v, want nil", err)
	}
	if w == nil {
		t.Fatal("startWatchWithDebounce returned nil with background work enabled")
	}
	defer w.stop()
	if w.fsw != nil {
		t.Fatal("the watcher was installed for a directory that does not exist")
	}
	if !strings.Contains(logs.String(), "cannot watch the config directory") {
		t.Fatalf("the unwatchable directory was not logged; log = %q", logs.String())
	}
}

// TestStartWatchLogsWatcherCreationFailure checks that a filesystem watcher
// creation failure is logged and installs no watcher.
func TestStartWatchLogsWatcherCreationFailure(t *testing.T) {
	c, _ := newWatchCore(t, "", false, nil)
	logs := covLogger(c)
	injected := errors.New("cannot create an inotify instance")
	old := newFSWatcher
	newFSWatcher = func() (*fsnotify.Watcher, error) { return nil, injected }
	t.Cleanup(func() { newFSWatcher = old })
	c.mu.Lock()
	c.noBackground = false
	c.mu.Unlock()

	w, err := startWatchWithDebounce(c, time.Millisecond)
	if err != nil {
		t.Fatalf("startWatchWithDebounce error = %v, want nil", err)
	}
	if w == nil {
		t.Fatal("startWatchWithDebounce returned nil with background work enabled")
	}
	defer w.stop()
	if w.fsw != nil {
		t.Fatal("the watcher was installed although its creation failed")
	}
	if !strings.Contains(logs.String(), "cannot create the file watcher") {
		t.Fatalf("the watcher creation failure was not logged; log = %q", logs.String())
	}
}

// TestConfigWatcherContinuesAfterChannelsClose checks that the watcher keeps
// running after its fsnotify channels close and stops only on request.
func TestConfigWatcherContinuesAfterChannelsClose(t *testing.T) {
	c, _ := newWatchCore(t, "", false, nil)
	c.mu.Lock()
	c.noBackground = false
	c.mu.Unlock()

	w, err := startWatchWithDebounce(c, time.Millisecond)
	if err != nil {
		t.Fatalf("startWatchWithDebounce error = %v, want nil", err)
	}
	stopped := false
	if w != nil {
		t.Cleanup(func() {
			if !stopped {
				w.stop()
			}
		})
	}
	if w == nil || w.fsw == nil {
		t.Skip("fsnotify is unavailable on this host; the closed-channel paths cannot be driven")
	}
	if err := w.fsw.Close(); err != nil {
		t.Fatalf("close the watcher: %v", err)
	}

	select {
	case <-w.done:
		t.Fatal("the watcher exited after its fsnotify channels closed instead of waiting for stop")
	case <-time.After(50 * time.Millisecond):
	}

	stopped = true
	go w.stop()
	select {
	case <-w.done:
	case <-time.After(eventTimeout):
		t.Fatal("the watcher did not close done after stop")
	}
}

// TestConfigWatcherStopOnNilIsNoop checks that stopping a nil watcher does
// nothing.
func TestConfigWatcherStopOnNilIsNoop(t *testing.T) {
	var w *configWatcher
	w.stop()
}

// TestConfigWatcherHasNoPeriodicRescan checks that starting the watcher creates
// no periodic rescan ticker.
func TestConfigWatcherHasNoPeriodicRescan(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  alias: old\n", false, nil)

	var mu sync.Mutex
	var durations []time.Duration
	c.mu.Lock()
	c.noBackground = false
	c.newTicker = func(d time.Duration) ticker {
		mu.Lock()
		durations = append(durations, d)
		mu.Unlock()
		return newExitRecordingTicker(d)
	}
	w, err := startWatch(c)
	c.mu.Unlock()
	if err != nil {
		t.Fatalf("startWatch: %v", err)
	}
	if w != nil {
		w.stop()
	}

	mu.Lock()
	got := append([]time.Duration(nil), durations...)
	mu.Unlock()
	if len(got) != 0 {
		t.Fatalf("the watcher created tickers %v; the periodic rescan must not exist", got)
	}
}

// TestWatchReloadsBothFiles checks that an event for either base name reloads and
// that an event for another file does not.
func TestWatchReloadsBothFiles(t *testing.T) {
	c, configPath, relaysPath := newRelaysFileCore(t)
	writeRelaysTestFile(t, configPath, "broker:\n  public: false\n")
	writeRelaysTestFile(t, relaysPath, relaysFileHomeBody())
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	w := &configWatcher{c: c}

	writeRelaysTestFile(t, relaysPath, "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: "+relayTestSecret+"\n    register: false\n")
	w.handleFSEvent(fsnotify.Event{Name: relaysPath, Op: fsnotify.Write})
	if got := relaysWithLock(c); len(got) != 1 || got[0].Register {
		t.Fatalf("entries = %+v after a relays event, want home not registering", got)
	}

	writeRelaysTestFile(t, configPath, "broker:\n  public: true\n")
	w.handleFSEvent(fsnotify.Event{Name: configPath, Op: fsnotify.Write})
	c.mu.Lock()
	public := c.values["broker.public"].Bool
	c.mu.Unlock()
	if !public {
		t.Fatal("broker.public was not adopted after a configuration event")
	}

	writeRelaysTestFile(t, relaysPath, "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: "+relayTestSecret+"\n    register: true\n")
	w.handleFSEvent(fsnotify.Event{Name: filepath.Join(filepath.Dir(relaysPath), "other.yaml"), Op: fsnotify.Write})
	if got := relaysWithLock(c); len(got) != 1 || got[0].Register {
		t.Fatalf("entries = %+v after an unrelated event, want the previous ones", got)
	}
}

// TestConfigWatchDebounceRelaysFile checks that the watcher's run loop, not only
// the handleFSEvent seam, arms the debounce for a relays.yaml event and adopts
// the new entries when it fires. It fails when run accepts only the configuration
// file's base name.
func TestConfigWatchDebounceRelaysFile(t *testing.T) {
	c, configPath, relaysPath := newRelaysFileCore(t)
	writeRelaysTestFile(t, configPath, "broker:\n  public: false\n")
	writeRelaysTestFile(t, relaysPath, "relays: {}\n")
	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}
	installCoreForTest(t, c)
	c.mu.Lock()
	c.noBackground = false
	c.mu.Unlock()

	const debounce = 37 * time.Millisecond
	fake := newFakeWatchTimer()
	armed := make(chan struct{})
	var once sync.Once
	oldNewTimer := newWatchTimer
	newWatchTimer = func(time.Duration) watchTimer {
		once.Do(func() { close(armed) })
		return fake
	}
	defer func() { newWatchTimer = oldNewTimer }()

	w, err := startWatchWithDebounce(c, debounce)
	if err != nil {
		t.Fatalf("startWatchWithDebounce error = %v", err)
	}
	if w == nil || w.fsw == nil {
		if w != nil {
			w.stop()
		}
		t.Skip("fsnotify is unavailable on this host; the run loop cannot receive a relays.yaml event")
	}
	defer w.stop()

	c.mu.Lock()
	subscribers := len(c.relaySubs)
	c.mu.Unlock()
	changes := make(chan []RelayEntry, 1)
	SubscribeRelays(func(old, next []RelayEntry) { changes <- next })
	t.Cleanup(func() {
		c.mu.Lock()
		c.relaySubs = c.relaySubs[:subscribers]
		c.mu.Unlock()
	})

	writeRelaysTestFile(t, relaysPath, relaysFileHomeBody())

	select {
	case <-armed:
	case <-time.After(eventTimeout):
		t.Fatal("the run loop did not arm the debounce for a relays.yaml event; it may accept only the configuration file's base name")
	}
	if got := relaysWithLock(c); len(got) != 0 {
		t.Fatalf("entries = %+v while the debounce timer is armed, want none", got)
	}

	fake.fire()

	select {
	case next := <-changes:
		if len(next) != 1 || next[0].Name != "home" {
			t.Fatalf("notification = %+v, want the home entry", next)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the reload did not run after the debounce fired")
	}
	if got := relaysWithLock(c); len(got) != 1 || got[0].Name != "home" {
		t.Fatalf("entries = %+v after the debounce fired, want the home entry", got)
	}
}
