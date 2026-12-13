package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"

	relayserver "github.com/wangzw/peers/pkg/relay"
)

// TestConnectionCapsChanged checks that only a change of one of the two caps
// covered by the memory check asks for a recomputation.
func TestConnectionCapsChanged(t *testing.T) {
	base := defaultConfig()

	t.Run("no change", func(t *testing.T) {
		if connectionCapsChanged(base, base) {
			t.Error("connectionCapsChanged = true, want false")
		}
	})
	t.Run("max connections", func(t *testing.T) {
		next := base
		next.maxConns = base.maxConns + 1
		if !connectionCapsChanged(base, next) {
			t.Error("connectionCapsChanged = false after a change of relay.max_connections")
		}
	})
	t.Run("max relayed connections", func(t *testing.T) {
		next := base
		next.maxRelayed = base.maxRelayed + 1
		if !connectionCapsChanged(base, next) {
			t.Error("connectionCapsChanged = false after a change of relay.max_relayed_connections")
		}
	})
	t.Run("another key", func(t *testing.T) {
		next := base
		next.limits.registrations++
		if connectionCapsChanged(base, next) {
			t.Error("connectionCapsChanged = true after a change of another key")
		}
	})
}

// TestChangedNextStartKeys checks that the next-start keys are reported only
// when their effective value changes.
func TestChangedNextStartKeys(t *testing.T) {
	base := defaultConfig()
	base.address = "relay.test:17444"
	base.addressSet = true
	base.listen = ":17444"
	base.listenSet = true

	t.Run("no change", func(t *testing.T) {
		if keys := changedNextStartKeys(base, base); len(keys) != 0 {
			t.Errorf("keys = %v, want none", keys)
		}
	})
	t.Run("address", func(t *testing.T) {
		next := base
		next.address = "relay2.test:17444"
		if keys := changedNextStartKeys(base, next); len(keys) != 1 || keys[0] != "relay.address" {
			t.Errorf("keys = %v, want [relay.address]", keys)
		}
	})
	t.Run("tls", func(t *testing.T) {
		next := base
		next.tls = relayserver.ModeOff
		if keys := changedNextStartKeys(base, next); len(keys) != 1 || keys[0] != "relay.tls" {
			t.Errorf("keys = %v, want [relay.tls]", keys)
		}
	})
	t.Run("listen", func(t *testing.T) {
		next := base
		next.listen = "127.0.0.1:23456"
		next.listenSet = true
		if keys := changedNextStartKeys(base, next); len(keys) != 1 || keys[0] != "relay.listen" {
			t.Errorf("keys = %v, want [relay.listen]", keys)
		}
	})
	t.Run("pending restart compares with the start", func(t *testing.T) {
		next := base
		next.tls = relayserver.ModeOff
		if keys := pendingRestartKeys(base, next); len(keys) != 1 || keys[0] != "relay.tls" {
			t.Errorf("keys = %v, want [relay.tls]", keys)
		}
	})
}

// TestProgramWarningsOrder checks the program warnings in the record's order
// with their texts.
func TestProgramWarningsOrder(t *testing.T) {
	cfg := defaultConfig()
	cfg.address = "relay.test:17444"
	cfg.addressSet = true
	cfg.obsolete = []string{"relay.tls_cert_file"}
	cfg.tls = relayserver.ModeOff
	cfg.listen = ":17444"
	cfg.listenSet = true

	p := &program{startCfg: cfg, configPath: "/p/relay.yaml", usersPath: "/p/users.yaml"}
	p.cfg.Store(&cfg)
	p.plainHTTPExposed = true
	p.setConfigState("relay.example at line 3: unknown key", nil, cfg.obsolete, "")
	p.setUsersError("/p/users.yaml: line 1: bad")
	p.setUsersWatchFailed("injected", testRevokedTime())

	warnings := p.warnings("")
	wantCodes := []string{"plain_http_exposed", "obsolete_keys", "config_not_adopted", "users_not_adopted", "users_watch_failed"}
	if len(warnings) != len(wantCodes) {
		t.Fatalf("warnings = %v, want %v", warnings, wantCodes)
	}
	for i, code := range wantCodes {
		if warnings[i].Code != code {
			t.Errorf("warning %d = %q, want %q", i, warnings[i].Code, code)
		}
	}
	if !strings.Contains(warnings[0].Message, "relay.tls is off and relay.listen :17444 is not a loopback address") {
		t.Errorf("plain_http_exposed message = %q", warnings[0].Message)
	}
	if !strings.Contains(warnings[1].Message, "no longer used and ignored: relay.tls_cert_file; remove them from /p/relay.yaml") {
		t.Errorf("obsolete_keys message = %q", warnings[1].Message)
	}
	if !strings.Contains(warnings[2].Message, "the relay keeps the configuration it adopted before") {
		t.Errorf("config_not_adopted message = %q", warnings[2].Message)
	}
	if !strings.Contains(warnings[3].Message, "the relay keeps the users and keys file it adopted before") {
		t.Errorf("users_not_adopted message = %q", warnings[3].Message)
	}
	if !strings.Contains(warnings[4].Message, "watching the users and keys file has failed since 2026-12-05T09:00:00Z: injected") {
		t.Errorf("users_watch_failed message = %q", warnings[4].Message)
	}
}

// TestSyncWarningLines checks that the program logs a warning line when a
// logged warning is raised and a cleared line when it no longer applies.
func TestSyncWarningLines(t *testing.T) {
	cfg := defaultConfig()
	p := &program{startCfg: cfg, configPath: "/p/relay.yaml", loggedWarnings: make(map[string]string)}
	var buf bytes.Buffer
	p.log = testRelayLog(&buf)

	p.plainHTTPExposed = true
	p.syncWarningLines()
	lines := decodedLines(buf.Bytes())
	if got := countLines(lines, "relay: warning", map[string]string{"code": "plain_http_exposed"}); got != 1 {
		t.Errorf("warning lines = %d, want 1:\n%s", got, buf.String())
	}

	buf.Reset()
	p.plainHTTPExposed = false
	p.syncWarningLines()
	if got := countLines(decodedLines(buf.Bytes()), "relay: warning cleared", map[string]string{"code": "plain_http_exposed"}); got != 1 {
		t.Errorf("cleared lines = %d, want 1:\n%s", got, buf.String())
	}

	// A second sync with nothing changed writes nothing.
	buf.Reset()
	p.syncWarningLines()
	if buf.Len() != 0 {
		t.Errorf("a second sync wrote %q, want nothing", buf.String())
	}
}

// TestPlainHTTPExposedMessage checks the warning text.
func TestPlainHTTPExposedMessage(t *testing.T) {
	got := plainHTTPExposedMessage(":17444")
	want := "relay.tls is off and relay.listen :17444 is not a loopback address: the hop from the gateway must be the loopback interface or a network that encrypts it"
	if got != want {
		t.Errorf("message = %q, want %q", got, want)
	}
}

// quietConfigWatcher is a configuration file watcher that reports setup success
// and never delivers an event or an error.
type quietConfigWatcher struct {
	events chan fsnotify.Event
	errs   chan error
}

func newQuietConfigWatcher() *quietConfigWatcher {
	return &quietConfigWatcher{events: make(chan fsnotify.Event), errs: make(chan error)}
}

func (w *quietConfigWatcher) Add(string) error              { return nil }
func (w *quietConfigWatcher) Close() error                  { return nil }
func (w *quietConfigWatcher) Events() <-chan fsnotify.Event { return w.events }
func (w *quietConfigWatcher) Errors() <-chan error          { return w.errs }

// configWatchSeams drives the configuration watch from a test: the digest, the
// fallback and the retry ticks fire on command, and watcher decides what each
// setup attempt returns.
type configWatchSeams struct {
	digest  chan time.Time
	failure chan time.Time
	retry   chan time.Time

	mu      sync.Mutex
	watcher func() (configFileWatcher, error)
}

// installConfigWatchSeams replaces the configuration watch's tickers and
// watcher for one test and restores them afterwards. The default watcher
// succeeds and delivers nothing.
func installConfigWatchSeams(t *testing.T) *configWatchSeams {
	t.Helper()
	s := &configWatchSeams{
		digest:  make(chan time.Time, 1),
		failure: make(chan time.Time, 1),
		retry:   make(chan time.Time, 1),
		watcher: func() (configFileWatcher, error) { return newQuietConfigWatcher(), nil },
	}
	oldTicker, oldWatcher := newConfigWatchTicker, newConfigFileWatcher
	// run creates the digest, failure and retry tickers in that order.
	tickers := []chan time.Time{s.digest, s.failure, s.retry}
	next := 0
	newConfigWatchTicker = func(time.Duration) relayTicker {
		ch := tickers[next]
		next++
		return fakeRelayTicker{ch: ch}
	}
	newConfigFileWatcher = func() (configFileWatcher, error) {
		s.mu.Lock()
		fn := s.watcher
		s.mu.Unlock()
		return fn()
	}
	t.Cleanup(func() {
		newConfigWatchTicker = oldTicker
		newConfigFileWatcher = oldWatcher
	})
	return s
}

// setWatcher replaces the watcher every setup attempt uses.
func (s *configWatchSeams) setWatcher(fn func() (configFileWatcher, error)) {
	s.mu.Lock()
	s.watcher = fn
	s.mu.Unlock()
}

// startConfigWatchRelay starts a relay whose configuration file the installed
// seams control and returns it with the configuration path, the paths and the
// run-log buffer.
func startConfigWatchRelay(t *testing.T, s *configWatchSeams) (*startedRun, string, Paths, *syncBuffer) {
	t.Helper()
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	var buf syncBuffer
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(&buf)})
	return run, configPath, paths, &buf
}

// TestConfigWatchDigestCheckFindsChange checks that a change no watch event
// reported is adopted at the next digest comparison, with the digest-check
// warning.
func TestConfigWatchDigestCheckFindsChange(t *testing.T) {
	seams := installConfigWatchSeams(t)
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)

	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()

	waitFor(t, 5*time.Second, "the digest check to adopt the change", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})
	if got := countLines(decodedLines([]byte(buf.String())), "relay: configuration file change found by the digest check", map[string]string{"file": configPath}); got != 1 {
		t.Errorf("digest-check warnings = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// TestConfigWatchFailureFallsBack checks that a watch that cannot be set up
// logs once, adopts a change through the 2-second read, and does not log the
// failure again.
func TestConfigWatchFailureFallsBack(t *testing.T) {
	seams := installConfigWatchSeams(t)
	seams.setWatcher(func() (configFileWatcher, error) {
		return nil, errors.New("injected setup failure")
	})
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)

	waitFor(t, 5*time.Second, "the failed watch warning", func() bool {
		return countLines(decodedLines([]byte(buf.String())), "relay: configuration file watch failed; reading the file every 2 seconds", nil) == 1
	})

	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.failure <- time.Now()

	waitFor(t, 5*time.Second, "the 2-second read to adopt the change", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})
	if got := countLines(decodedLines([]byte(buf.String())), "relay: configuration file watch failed; reading the file every 2 seconds", nil); got != 1 {
		t.Errorf("failure warnings = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// TestConfigWatchRuntimeErrorFallsBack checks that an error the watcher reports
// while running that is not a permission error fails the watch, and the next
// 2-second reading adopts a change.
func TestConfigWatchRuntimeErrorFallsBack(t *testing.T) {
	const failureLine = "relay: configuration file watch failed; reading the file every 2 seconds"

	seams := installConfigWatchSeams(t)
	watcher := newQuietConfigWatcher()
	seams.setWatcher(func() (configFileWatcher, error) { return watcher, nil })
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)

	go func() { watcher.errs <- errors.New("injected runtime failure") }()
	waitFor(t, 5*time.Second, "the failed watch warning", func() bool {
		return countLines(decodedLines([]byte(buf.String())), failureLine, nil) == 1
	})

	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.failure <- time.Now()

	waitFor(t, 5*time.Second, "the 2-second read to adopt the change", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})
	if got := countLines(decodedLines([]byte(buf.String())), failureLine, nil); got != 1 {
		t.Errorf("failure warnings = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// TestConfigWatchPermissionErrorKeepsWatch checks that a permission error the
// watcher reports does not fail the watch: the next event still adopts the
// change, no failure line is written, and the digest comparison keeps its role.
func TestConfigWatchPermissionErrorKeepsWatch(t *testing.T) {
	const (
		failureLine = "relay: configuration file watch failed; reading the file every 2 seconds"
		keptLine    = "relay: configuration file watch reported a permission error; keeping the watch"
	)

	seams := installConfigWatchSeams(t)
	watcher := newQuietConfigWatcher()
	seams.setWatcher(func() (configFileWatcher, error) { return watcher, nil })
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)

	// The error carries the backend's wrapping, the way a file in the watched
	// directory the account cannot open is reported.
	permissionErr := &os.PathError{Op: "open", Path: "/etc/peers/config.yaml", Err: os.ErrPermission}
	go func() { watcher.errs <- permissionErr }()
	waitFor(t, 5*time.Second, "the permission error to reach the watch", func() bool {
		lines := decodedLines([]byte(buf.String()))
		return countLines(lines, keptLine, map[string]string{"file": configPath}) == 1 ||
			countLines(lines, failureLine, nil) == 1
	})
	if got := countLines(decodedLines([]byte(buf.String())), failureLine, nil); got != 0 {
		t.Errorf("failure warnings = %d, want none while a permission error keeps the watch:\n%s", got, buf.String())
	}

	// The event still adopts the change.
	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	go func() {
		select {
		case watcher.events <- fsnotify.Event{Name: configPath, Op: fsnotify.Write}:
		case <-time.After(5 * time.Second):
		}
	}()
	waitFor(t, 2*time.Second, "the event to adopt the change", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})

	// The digest comparison keeps its role.
	if err := os.WriteFile(configPath, []byte(relayConfig("off", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()
	waitFor(t, 5*time.Second, "the digest comparison to adopt the change", func() bool {
		return !contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})
	if got := countLines(decodedLines([]byte(buf.String())), "relay: configuration file change found by the digest check", map[string]string{"file": configPath}); got != 1 {
		t.Errorf("digest-check warnings = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// TestConfigWatchPermissionErrorRereads checks that a permission error alone,
// with no event, schedules the debounced reread. kqueue stops tracking a file
// in the watched directory it could not open, so no event for it ever comes.
func TestConfigWatchPermissionErrorRereads(t *testing.T) {
	seams := installConfigWatchSeams(t)
	watcher := newQuietConfigWatcher()
	seams.setWatcher(func() (configFileWatcher, error) { return watcher, nil })
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)

	// The change is on disk before the error, and the watch reports no event
	// for it.
	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	permissionErr := &os.PathError{Op: "open", Path: "/etc/peers/config.yaml", Err: os.ErrPermission}
	go func() { watcher.errs <- permissionErr }()
	waitFor(t, 2*time.Second, "the permission error to schedule the reread", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})
	if got := countLines(decodedLines([]byte(buf.String())), "relay: configuration file change found by the digest check", map[string]string{"file": configPath}); got != 0 {
		t.Errorf("digest-check warnings = %d, want none: the reread comes from the permission error:\n%s", got, buf.String())
	}
	run.stop(t)
}

// recoveringConfigWatcher is a configuration file watcher that reports a
// permission error and then stops delivering the configuration file's events
// until the file is added again, the way the kqueue backend stops tracking a
// file it could not open and reports no event for it.
type recoveringConfigWatcher struct {
	events chan fsnotify.Event
	errs   chan error

	mu       sync.Mutex
	broken   bool
	adds     []string
	failPath string
	failErr  error
	dropped  int
}

func newRecoveringConfigWatcher() *recoveringConfigWatcher {
	return &recoveringConfigWatcher{events: make(chan fsnotify.Event), errs: make(chan error)}
}

func (w *recoveringConfigWatcher) Add(path string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.adds = append(w.adds, path)
	if path == w.failPath {
		return w.failErr
	}
	w.broken = false
	return nil
}

func (w *recoveringConfigWatcher) Close() error                  { return nil }
func (w *recoveringConfigWatcher) Events() <-chan fsnotify.Event { return w.events }
func (w *recoveringConfigWatcher) Errors() <-chan error          { return w.errs }

// addCount returns how many times Add was called with path.
func (w *recoveringConfigWatcher) addCount(path string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, p := range w.adds {
		if p == path {
			n++
		}
	}
	return n
}

// sendPermissionError reports a permission error and stops delivering the
// configuration file's events until the file is added again.
func (w *recoveringConfigWatcher) sendPermissionError(err error) {
	w.mu.Lock()
	w.broken = true
	w.mu.Unlock()
	w.errs <- err
}

// deliver sends an event for name. While the watcher is broken, an event
// naming the configuration file is dropped, as the backend would not report it.
func (w *recoveringConfigWatcher) deliver(name, configPath string, op fsnotify.Op) {
	w.mu.Lock()
	drop := w.broken && name == configPath
	if drop {
		w.dropped++
	}
	w.mu.Unlock()
	if drop {
		return
	}
	w.events <- fsnotify.Event{Name: name, Op: op}
}

// TestConfigWatchPermissionErrorRestoresFileWatch checks that a permission
// error for a file in the watched directory makes the debounced reread add the
// configuration file's own watch again: no failure line is written, events
// resume, and both a valid and an invalid change are handled afterwards.
func TestConfigWatchPermissionErrorRestoresFileWatch(t *testing.T) {
	const (
		failureLine = "relay: configuration file watch failed; reading the file every 2 seconds"
		keptLine    = "relay: configuration file watch reported a permission error; keeping the watch"
	)

	seams := installConfigWatchSeams(t)
	watcher := newRecoveringConfigWatcher()
	seams.setWatcher(func() (configFileWatcher, error) { return watcher, nil })
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)

	if got := watcher.addCount(configPath); got != 0 {
		t.Fatalf("Add(%q) before any error = %d, want 0", configPath, got)
	}

	permissionErr := &os.PathError{Op: "open", Path: "/etc/peers/config.yaml", Err: os.ErrPermission}
	go watcher.sendPermissionError(permissionErr)
	waitFor(t, 5*time.Second, "the permission error to keep the watch", func() bool {
		return countLines(decodedLines([]byte(buf.String())), keptLine, map[string]string{"file": configPath}) == 1
	})
	if got := countLines(decodedLines([]byte(buf.String())), failureLine, nil); got != 0 {
		t.Errorf("failure warnings = %d, want none while the watch is restored:\n%s", got, buf.String())
	}

	// An event the backend no longer delivers would arrive here; the file's
	// watch is added again at the debounced reread.
	watcher.deliver(configPath, configPath, fsnotify.Write)
	waitFor(t, 5*time.Second, "the configuration file watch to be added again", func() bool {
		return watcher.addCount(configPath) >= 1
	})

	// A valid change is adopted once events flow again.
	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	watcher.deliver(configPath, configPath, fsnotify.Write)
	waitFor(t, 2*time.Second, "the event to adopt the valid change", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})

	// An invalid change is logged after the same recovery.
	if err := os.WriteFile(configPath, []byte(relayConfig("off", "127.0.0.1:0", "")+"  unknown_648: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	watcher.deliver(configPath, configPath, fsnotify.Write)
	waitFor(t, 2*time.Second, "the invalid change to be logged", func() bool {
		return strings.Contains(buf.String(), "unknown_648")
	})
	run.stop(t)
}

// TestConfigWatchPermissionErrorAddFailureFallsBack checks that when adding the
// configuration file again fails, the watch fails and the 2-second reading
// adopts a change instead of staying silent.
func TestConfigWatchPermissionErrorAddFailureFallsBack(t *testing.T) {
	const failureLine = "relay: configuration file watch failed; reading the file every 2 seconds"

	seams := installConfigWatchSeams(t)
	watcher := newRecoveringConfigWatcher()
	seams.setWatcher(func() (configFileWatcher, error) { return watcher, nil })
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)
	watcher.mu.Lock()
	watcher.failPath = configPath
	watcher.failErr = errors.New("injected add failure")
	watcher.mu.Unlock()

	permissionErr := &os.PathError{Op: "open", Path: "/etc/peers/config.yaml", Err: os.ErrPermission}
	go watcher.sendPermissionError(permissionErr)
	waitFor(t, 5*time.Second, "the failed re-add to fail the watch", func() bool {
		return countLines(decodedLines([]byte(buf.String())), failureLine, nil) == 1
	})

	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.failure <- time.Now()
	waitFor(t, 5*time.Second, "the 2-second read to adopt the change", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})
	run.stop(t)
}

// configStatusAtLog is the configuration status read at the moment one run-log
// line was written.
type configStatusAtLog struct {
	configError string
	obsolete    []string
}

// statusLogHook is a run-log sink that records the configuration status each
// time a line containing marker is written. A test uses it to check that the
// line comes before the status change it reports, so a reader that sees the
// change finds its line.
type statusLogHook struct {
	marker string

	mu     sync.Mutex
	buf    bytes.Buffer
	prog   *program
	atLine []configStatusAtLog
}

// setProgram names the program the hook reads the status from. It is called
// once the program exists, before the watchers start.
func (h *statusLogHook) setProgram(p *program) {
	h.mu.Lock()
	h.prog = p
	h.mu.Unlock()
}

func (h *statusLogHook) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.prog != nil && bytes.Contains(p, []byte(h.marker)) {
		configError, _, obsolete, _ := h.prog.configStatus()
		h.atLine = append(h.atLine, configStatusAtLog{configError: configError, obsolete: obsolete})
	}
	return h.buf.Write(p)
}

func (h *statusLogHook) statuses() []configStatusAtLog {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]configStatusAtLog(nil), h.atLine...)
}

func (h *statusLogHook) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.buf.String()
}

// startConfigWatchHookRelay starts a relay whose run log feeds hook and returns
// it with the configuration path and the paths.
func startConfigWatchHookRelay(t *testing.T, s *configWatchSeams, hook *statusLogHook) (*startedRun, string, Paths) {
	t.Helper()
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{
		Paths:     paths,
		Logger:    testRelayLog(hook),
		onProgram: hook.setProgram,
	})
	return run, configPath, paths
}

// TestConfigWatchLogsNotAdoptedBeforeRecording checks that the not-adopted line
// is written before config_error records the same failure, so a reader that
// sees config_error set finds the line.
func TestConfigWatchLogsNotAdoptedBeforeRecording(t *testing.T) {
	seams := installConfigWatchSeams(t)
	watcher := newQuietConfigWatcher()
	seams.setWatcher(func() (configFileWatcher, error) { return watcher, nil })
	hook := &statusLogHook{marker: "relay: configuration file not adopted"}
	run, configPath, paths := startConfigWatchHookRelay(t, seams, hook)

	if err := os.WriteFile(configPath, []byte("relay:\n  address: \""+testCanonical+"\"\n  bogus: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	watcher.events <- fsnotify.Event{Name: configPath, Op: fsnotify.Write}

	waitFor(t, 5*time.Second, "config_error to be set", func() bool {
		return readStatusNoFail(paths.StatusFile).ConfigError != ""
	})
	statuses := hook.statuses()
	if len(statuses) == 0 {
		t.Fatalf("the not-adopted line was not written:\n%s", hook.String())
	}
	for _, st := range statuses {
		if st.configError != "" {
			t.Errorf("config_error was %q when the not-adopted line was written; the line must come first", st.configError)
		}
	}
	run.stop(t)
}

// TestConfigWatchLogsObsoleteKeysBeforeRecording checks that the obsolete-key
// lines are written before obsolete_keys records the same keys, so a reader
// that sees the keys in the status finds their lines.
func TestConfigWatchLogsObsoleteKeysBeforeRecording(t *testing.T) {
	seams := installConfigWatchSeams(t)
	hook := &statusLogHook{marker: "relay: configuration key no longer used and ignored"}
	run, configPath, paths := startConfigWatchHookRelay(t, seams, hook)

	body := "relay:\n"
	body += "  address: \"" + testCanonical + "\"\n"
	body += "  tls: off\n"
	body += "  listen: \"127.0.0.1:0\"\n"
	body += "  tls_cert_file: /etc/peers/relay.crt\n"
	body += "update:\n  check: false\n"
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()

	waitFor(t, 5*time.Second, "obsolete_keys in the status", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).ObsoleteKeys, "relay.tls_cert_file")
	})
	statuses := hook.statuses()
	if len(statuses) == 0 {
		t.Fatalf("the obsolete-key line was not written:\n%s", hook.String())
	}
	for _, st := range statuses {
		if contains(st.obsolete, "relay.tls_cert_file") {
			t.Errorf("obsolete_keys already held the key when its line was written; the line must come first")
		}
	}
	run.stop(t)
}

// TestStartupLogsObsoleteKeysBeforeRecording checks that the start writes the
// obsolete-key lines before the first status record carries obsolete_keys, so
// a reader that sees the keys finds their lines. The configuration watch's
// first adoption of the same content does not write them again.
func TestStartupLogsObsoleteKeysBeforeRecording(t *testing.T) {
	installConfigWatchSeams(t)
	hook := &statusLogHook{marker: "relay: configuration key no longer used and ignored"}
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	body := "relay:\n"
	body += "  address: \"" + testCanonical + "\"\n"
	body += "  tls: off\n"
	body += "  listen: \"127.0.0.1:0\"\n"
	body += "  tls_cert_file: /etc/peers/relay.crt\n"
	body += "update:\n  check: false\n"
	configPath := writeRelayFile(t, dir, "relay.yaml", body)
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(hook), onProgram: hook.setProgram})

	waitFor(t, 5*time.Second, "obsolete_keys in the status", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).ObsoleteKeys, "relay.tls_cert_file")
	})
	statuses := hook.statuses()
	if len(statuses) == 0 {
		t.Fatalf("the start's obsolete-key line was not written:\n%s", hook.String())
	}
	if contains(statuses[0].obsolete, "relay.tls_cert_file") {
		t.Errorf("obsolete_keys already held the key when the start's line was written; the line must come first")
	}
	run.stop(t)
}

// TestConfigWatchRestored checks that a later successful setup logs the restore
// and returns to the minute comparison.
func TestConfigWatchRestored(t *testing.T) {
	seams := installConfigWatchSeams(t)
	var attempts int
	seams.setWatcher(func() (configFileWatcher, error) {
		seams.mu.Lock()
		defer seams.mu.Unlock()
		attempts++
		if attempts == 1 {
			return nil, errors.New("injected setup failure")
		}
		return newQuietConfigWatcher(), nil
	})
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)

	waitFor(t, 5*time.Second, "the failed watch warning", func() bool {
		return countLines(decodedLines([]byte(buf.String())), "relay: configuration file watch failed; reading the file every 2 seconds", nil) == 1
	})
	seams.retry <- time.Now()
	waitFor(t, 5*time.Second, "the restored watch line", func() bool {
		return countLines(decodedLines([]byte(buf.String())), "relay: configuration file watch restored", nil) == 1
	})

	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()

	waitFor(t, 5*time.Second, "the digest comparison to adopt the change after the restore", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).PendingRestart, "relay.tls")
	})
	if got := countLines(decodedLines([]byte(buf.String())), "relay: configuration file change found by the digest check", map[string]string{"file": configPath}); got != 1 {
		t.Errorf("digest-check warnings = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// TestConfigWatchFirstAdoptionLogsChangedObsoleteKeys checks that the first
// adoption skips the obsolete-key lines only when it adopts the content the
// start read. A file changed before the watch starts is adopted with its lines.
func TestConfigWatchFirstAdoptionLogsChangedObsoleteKeys(t *testing.T) {
	installConfigWatchSeams(t)
	hook := &statusLogHook{marker: "relay: configuration key no longer used and ignored"}
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	changed := "relay:\n"
	changed += "  address: \"" + testCanonical + "\"\n"
	changed += "  tls: off\n"
	changed += "  listen: \"127.0.0.1:0\"\n"
	changed += "  tls_key_file: /etc/peers/relay.key\n"
	changed += "update:\n  check: false\n"
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{
		Paths:  paths,
		Logger: testRelayLog(hook),
		onProgram: func(p *program) {
			hook.setProgram(p)
			if err := os.WriteFile(configPath, []byte(changed), 0o600); err != nil {
				t.Fatalf("rewrite the configuration before the watch: %v", err)
			}
		},
	})

	waitFor(t, 5*time.Second, "obsolete_keys in the status", func() bool {
		return contains(readStatusNoFail(paths.StatusFile).ObsoleteKeys, "relay.tls_key_file")
	})
	statuses := hook.statuses()
	if len(statuses) == 0 {
		t.Fatalf("the changed content was adopted without its obsolete-key line:\n%s", hook.String())
	}
	for _, st := range statuses {
		if contains(st.obsolete, "relay.tls_key_file") {
			t.Errorf("obsolete_keys already held the key when its line was written; the line must come first")
		}
	}
	if got := countLines(decodedLines([]byte(hook.String())), "relay: configuration key no longer used and ignored", map[string]string{"key": "relay.tls_key_file"}); got != 1 {
		t.Errorf("obsolete-key lines for relay.tls_key_file = %d, want 1:\n%s", got, hook.String())
	}
	run.stop(t)
}

// TestConfigWatchCompareLogsNotAdoptedBeforeRecording checks that the digest
// comparison and the 2-second reading both write the not-adopted line once
// before config_error records the failure.
func TestConfigWatchCompareLogsNotAdoptedBeforeRecording(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failing bool
		fire    func(*configWatchSeams)
	}{
		{name: "digest comparison", fire: func(s *configWatchSeams) { s.digest <- time.Now() }},
		{name: "2-second reading", failing: true, fire: func(s *configWatchSeams) { s.failure <- time.Now() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seams := installConfigWatchSeams(t)
			if tc.failing {
				seams.setWatcher(func() (configFileWatcher, error) {
					return nil, errors.New("injected setup failure")
				})
			}
			hook := &statusLogHook{marker: "relay: configuration file not adopted"}
			run, configPath, paths := startConfigWatchHookRelay(t, seams, hook)

			if err := os.WriteFile(configPath, []byte("relay:\n  address: \""+testCanonical+"\"\n  bogus: 1\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			tc.fire(seams)
			waitFor(t, 5*time.Second, "config_error to be set", func() bool {
				return readStatusNoFail(paths.StatusFile).ConfigError != ""
			})
			statuses := hook.statuses()
			if len(statuses) == 0 {
				t.Fatalf("the not-adopted line was not written:\n%s", hook.String())
			}
			for _, st := range statuses {
				if st.configError != "" {
					t.Errorf("config_error was %q when the not-adopted line was written; the line must come first", st.configError)
				}
			}

			// The same failure on a later tick writes no second line.
			tc.fire(seams)
			time.Sleep(200 * time.Millisecond)
			if got := countLines(decodedLines([]byte(hook.String())), "relay: configuration file not adopted", map[string]string{"file": configPath}); got != 1 {
				t.Errorf("not-adopted lines = %d, want 1:\n%s", got, hook.String())
			}
			run.stop(t)
		})
	}
}

// TestConfigWatchEventThenComparisonLogsNotAdoptedOnce checks that a watch
// event that cannot adopt the file and the digest comparison that reads the
// same failure write the not-adopted line once, not once per path.
func TestConfigWatchEventThenComparisonLogsNotAdoptedOnce(t *testing.T) {
	seams := installConfigWatchSeams(t)
	watcher := newQuietConfigWatcher()
	seams.setWatcher(func() (configFileWatcher, error) { return watcher, nil })
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)

	if err := os.WriteFile(configPath, []byte("relay:\n  address: \""+testCanonical+"\"\n  bogus: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	watcher.events <- fsnotify.Event{Name: configPath, Op: fsnotify.Write}
	waitFor(t, 5*time.Second, "config_error to be set by the watch event", func() bool {
		return readStatusNoFail(paths.StatusFile).ConfigError != ""
	})

	seams.digest <- time.Now()
	time.Sleep(200 * time.Millisecond)
	if got := countLines(decodedLines([]byte(buf.String())), "relay: configuration file not adopted", map[string]string{"file": configPath}); got != 1 {
		t.Errorf("not-adopted lines = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// TestConfigWatchRejectsModeChange checks that a configuration file whose mode
// the full rule refuses is not adopted while the relay runs: the change stays
// out, config_error names the mode, and the not-adopted line is written.
func TestConfigWatchRejectsModeChange(t *testing.T) {
	seams := installConfigWatchSeams(t)
	run, configPath, paths, buf := startConfigWatchRelay(t, seams)
	initial := readStatus(t, paths.StatusFile).ConfigError
	if initial != "" {
		t.Fatalf("config_error at start = %q, want empty", initial)
	}

	if err := os.Chmod(configPath, 0o664); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, []byte(relayConfig("self_signed", "127.0.0.1:0", "")), 0o664); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()

	waitFor(t, 5*time.Second, "config_error naming the mode", func() bool {
		return strings.Contains(readStatusNoFail(paths.StatusFile).ConfigError, "0664")
	})
	st := readStatus(t, paths.StatusFile)
	if contains(st.PendingRestart, "relay.tls") {
		t.Error("the change was adopted through a file whose mode the rule refuses")
	}
	if !hasWarning(st.Warnings, "config_not_adopted") {
		t.Errorf("warnings = %v, want config_not_adopted", st.Warnings)
	}
	if got := countLines(decodedLines([]byte(buf.String())), "relay: configuration file not adopted", map[string]string{"file": configPath}); got != 1 {
		t.Errorf("not-adopted lines = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// TestMemoryCheckReload checks the recomputation when an adopted configuration
// changes a cap: the warning leaves the record, a reload changing no cap does
// not recompute, and a later cap change reads the memory again and warns with
// the new values.
func TestMemoryCheckReload(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	stub := &memoryStub{available: 320 * mib, source: "cgroup"}
	stubMemory(t, stub)
	stubSoftLimit(t, &softLimitRecorder{})

	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", memoryRelayConfig(512))
	paths := testPaths(dir, configPath, usersPath)
	logs := new(syncBuffer)
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(logs)})

	waitFor(t, 5*time.Second, "the memory check at start", func() bool {
		st := readStatusNoFail(paths.StatusFile)
		return st.Memory.Required == 184*mib && hasWarning(st.Warnings, "memory_caps")
	})
	if got := countLines(decodedLines([]byte(logs.String())), "relay: configured caps may exceed memory", nil); got != 1 {
		t.Fatalf("Warn lines = %d, want 1 at start:\n%s", got, logs.String())
	}

	// Lowering the cap to the suggested value clears the warning.
	if err := os.WriteFile(configPath, []byte(memoryRelayConfig(292)), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "memory_caps to be cleared", func() bool {
		st := readStatusNoFail(paths.StatusFile)
		return st.Memory.Required == 167706624 && !hasWarning(st.Warnings, "memory_caps")
	})
	if got := countLines(decodedLines([]byte(logs.String())), "relay: configured caps may exceed memory", nil); got != 1 {
		t.Errorf("Warn lines after lowering the cap = %d, want 1 (no line when the warning clears):\n%s", got, logs.String())
	}
	if got := countLines(decodedLines([]byte(logs.String())), "relay: warning", map[string]string{"code": "memory_caps"}); got != 0 {
		t.Errorf("relay: warning lines for memory_caps = %d, want none (a clearing writes no line):\n%s", got, logs.String())
	}
	if got := countLines(decodedLines([]byte(logs.String())), "relay: warning cleared", map[string]string{"code": "memory_caps"}); got != 0 {
		t.Errorf("relay: warning cleared lines for memory_caps = %d, want none:\n%s", got, logs.String())
	}

	// A reload that changes no cap does not recompute.
	body := memoryRelayConfig(292) + "limits:\n  registrations: 7\n"
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	client := newV2Client(t, run.addr, "self_signed")
	waitFor(t, 5*time.Second, "the limits reload", func() bool {
		status, me := client.me(aliceKey)
		return status == 200 && me.Limits.Registrations == 7
	})
	if got := stub.calls.Load(); got != 2 {
		t.Fatalf("memory readings = %d, want 2 (the start and the cap change)", got)
	}

	// A later cap change reads the memory again and warns with the new value.
	stub.set(300 * mib)
	if err := os.WriteFile(configPath, []byte(memoryRelayConfig(512)), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "memory_caps to return", func() bool {
		st := readStatusNoFail(paths.StatusFile)
		return st.Memory.Available == 300*mib && hasWarning(st.Warnings, "memory_caps")
	})
	if got := stub.calls.Load(); got != 3 {
		t.Fatalf("memory readings = %d, want 3 (the start, the cap change and the cap rising again)", got)
	}
	st := readStatus(t, paths.StatusFile)
	warning := usageWarning(st.Warnings, "memory_caps")
	if warning == nil || !strings.Contains(warning.Message, "the 300 MiB available to the relay") {
		t.Errorf("memory_caps = %+v, want it to name the 300 MiB read again", warning)
	}
	if got := countLines(decodedLines([]byte(logs.String())), "relay: configured caps may exceed memory", nil); got != 2 {
		t.Errorf("Warn lines after the cap rose again = %d, want 2:\n%s", got, logs.String())
	}
	run.stop(t)
}

// TestMemoryRecordCarriesConnectionCaps checks that the engine's connection_caps
// warning reaches the record.
func TestMemoryRecordCarriesConnectionCaps(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	stub := &memoryStub{available: 4 << 30, source: "system"}
	stubMemory(t, stub)
	stubSoftLimit(t, &softLimitRecorder{})

	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", memoryRelayConfig(1024))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})

	waitFor(t, 5*time.Second, "connection_caps in the record", func() bool {
		st := readStatusNoFail(paths.StatusFile)
		return hasWarning(st.Warnings, "connection_caps")
	})
	st := readStatus(t, paths.StatusFile)
	if hasWarning(st.Warnings, "memory_caps") {
		t.Errorf("memory_caps = %v, want none with 4 GiB available", st.Warnings)
	}
	run.stop(t)
}

// TestConfigChanges checks the changed keys a configuration adoption reports:
// a fixed key, a per-user limit, and a limits block change that leaves a
// user's override byte for byte the same.
func TestConfigChanges(t *testing.T) {
	t.Run("fixed key and per-user limit", func(t *testing.T) {
		old := defaultConfig()
		old.maxConns = 2048
		old.userLimits["alice"] = limitSet{registrations: 10}
		now := old
		now.maxConns = 4096
		now.userLimits = map[string]limitSet{"alice": {registrations: 20}}

		changes := configChanges(old, now)
		var got []string
		for _, change := range changes {
			got = append(got, configChangeText(change))
		}
		want := []string{
			"relay.max_connections: 2048 -> 4096",
			"user_limits.alice.registrations: 10 -> 20",
		}
		if !slices.Equal(got, want) {
			t.Errorf("changes = %v, want %v", got, want)
		}
	})
	t.Run("per-connection bandwidth keys", func(t *testing.T) {
		old := defaultConfig()
		old.userLimits["alice"] = limitSet{registrations: 10}
		now := old
		now.limits.fileConnectionBandwidth = 262144
		now.userLimits = map[string]limitSet{"alice": {registrations: 10, linkConnectionBandwidth: 4096}}

		var got []string
		for _, change := range configChanges(old, now) {
			got = append(got, configChangeText(change))
		}
		want := []string{
			"limits.file_connection_bandwidth: 524288 -> 262144",
			"user_limits.alice.link_connection_bandwidth: 1048576 -> 4096",
		}
		if !slices.Equal(got, want) {
			t.Errorf("changes = %v, want %v", got, want)
		}
	})
	t.Run("limits block change only", func(t *testing.T) {
		old := defaultConfig()
		old.userLimits["alice"] = limitSet{registrations: 10}
		now := old
		now.limits.registrations = 200

		var got []string
		for _, change := range configChanges(old, now) {
			got = append(got, configChangeText(change))
		}
		want := []string{
			"limits.control_connections: 256 -> 800",
			"limits.registrations: 64 -> 200",
		}
		if !slices.Equal(got, want) {
			t.Errorf("changes = %v, want %v", got, want)
		}
	})
	t.Run("unset values", func(t *testing.T) {
		old := defaultConfig()
		now := old
		now.listen, now.listenSet = "127.0.0.1:17444", true
		now.dataDir, now.dataDirSet = "/srv/relay", true

		var got []string
		for _, change := range configChanges(old, now) {
			got = append(got, configChangeText(change))
		}
		want := []string{
			"relay.data_dir: - -> /srv/relay",
			"relay.listen: - -> 127.0.0.1:17444",
		}
		if !slices.Equal(got, want) {
			t.Errorf("changes = %v, want %v", got, want)
		}
	})
	t.Run("nothing changed", func(t *testing.T) {
		cfg := defaultConfig()
		if changes := configChanges(cfg, cfg); len(changes) != 0 {
			t.Errorf("changes = %v, want none", changes)
		}
	})
}

// TestConfigChangeText checks the rendered change, including that a secret
// key's value never appears.
func TestConfigChangeText(t *testing.T) {
	cases := []struct {
		name   string
		change configChange
		want   string
	}{
		{
			name:   "integer",
			change: configChange{key: "relay.max_connections", old: int64(2048), new: int64(4096)},
			want:   "relay.max_connections: 2048 -> 4096",
		},
		{
			name:   "unset",
			change: configChange{key: "relay.listen", old: nil, new: "127.0.0.1:17444"},
			want:   "relay.listen: - -> 127.0.0.1:17444",
		},
		{
			name:   "secret",
			change: configChange{key: "relay.secret_test", old: "old-secret-4c1d", new: "new-secret-4c1d", secret: true},
			want:   "relay.secret_test: changed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := configChangeText(tc.change)
			if got != tc.want {
				t.Errorf("configChangeText = %q, want %q", got, tc.want)
			}
			if strings.Contains(got, "secret-4c1d") {
				t.Errorf("the rendered change contains a secret value: %q", got)
			}
		})
	}
}

// TestConfigWatchLogsConfigurationChange checks that an adopted configuration
// change writes one Info line naming each changed key with its old and new
// value, carrying the run log's time and no actor.
func TestConfigWatchLogsConfigurationChange(t *testing.T) {
	seams := installConfigWatchSeams(t)
	run, configPath, _, buf := startConfigWatchRelay(t, seams)

	body := "relay:\n"
	body += "  address: \"" + testCanonical + "\"\n"
	body += "  tls: off\n"
	body += "  listen: \"127.0.0.1:0\"\n"
	body += "  max_connections: 4096\n"
	body += "update:\n  check: false\n"
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()

	waitFor(t, 5*time.Second, "the configuration-changed line", func() bool {
		return findLine(decodedLines([]byte(buf.String())), "relay: configuration changed", map[string]string{"file": configPath}) != nil
	})
	lines := decodedLines([]byte(buf.String()))
	if got := countLines(lines, "relay: configuration changed", map[string]string{"file": configPath}); got != 1 {
		t.Fatalf("configuration-changed lines = %d, want 1:\n%s", got, buf.String())
	}
	line := findLine(lines, "relay: configuration changed", map[string]string{"file": configPath})
	if level, _ := line["level"].(string); level != "INFO" {
		t.Errorf("level = %q, want INFO", level)
	}
	if at, ok := line["time"].(string); !ok || at == "" {
		t.Errorf("time = %v, want the run log's time", line["time"])
	}
	if _, ok := line["actor"]; ok {
		t.Errorf("the line names an actor: %v", line["actor"])
	}
	want := []string{"relay.max_connections: 2048 -> 4096"}
	if got := lineChanges(line); !slices.Equal(got, want) {
		t.Errorf("changes = %v, want %v", got, want)
	}
	run.stop(t)
}

// findLine returns the first line whose msg is msg and whose fields match want.
func findLine(lines []map[string]any, msg string, want map[string]string) map[string]any {
	for _, line := range lines {
		if got, _ := line["msg"].(string); got != msg {
			continue
		}
		matched := true
		for key, value := range want {
			if got, _ := line[key].(string); got != value {
				matched = false
				break
			}
		}
		if matched {
			return line
		}
	}
	return nil
}

// lineChanges returns the changes array of a decoded run-log line.
func lineChanges(line map[string]any) []string {
	raw, _ := line["changes"].([]any)
	changes := make([]string, 0, len(raw))
	for _, value := range raw {
		if text, ok := value.(string); ok {
			changes = append(changes, text)
		}
	}
	return changes
}

// decodedLines decodes the JSON run-log lines in data.
func decodedLines(data []byte) []map[string]any {
	var lines []map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	for {
		var line map[string]any
		if err := dec.Decode(&line); err != nil {
			return lines
		}
		lines = append(lines, line)
	}
}

// countLines counts the lines whose msg is msg and whose fields match want.
func countLines(lines []map[string]any, msg string, want map[string]string) int {
	count := 0
	for _, line := range lines {
		if got, _ := line["msg"].(string); got != msg {
			continue
		}
		matched := true
		for key, value := range want {
			if got, _ := line[key].(string); got != value {
				matched = false
				break
			}
		}
		if matched {
			count++
		}
	}
	return count
}
