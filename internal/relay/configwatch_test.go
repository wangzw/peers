package relay

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/wangzw/peers/relayserver"
)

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
	p.setConfigState("relay.example at line 3: unknown key", nil, cfg.obsolete)
	p.setUsersError("/p/users.yaml: line 1: bad")
	p.setUsersWatchFailed("injected", testRevokedTime())

	warnings := p.warnings()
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
