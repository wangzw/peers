package relay

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// daveKeyID names the key of the user the change tests remove.
const daveKeyID = "am5q2b7t"

// usersFileWith writes a users and keys file with alice and bob and returns its
// path.
func usersFileWith(t *testing.T, dir string, includeBob bool) string {
	t.Helper()
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey))
	if includeBob {
		body += fmt.Sprintf(`  bob:
    keys:
      - id: %s
        hash: "%s"
`, bobKeyID, relayusers.HashKey(bobKey))
	}
	return writeRelayFile(t, dir, "relay-users.yaml", body)
}

// TestUsersWatchAdoptsChange checks that a users file edit is adopted and the
// new key authenticates.
func TestUsersWatchAdoptsChange(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	initial := readStatus(t, paths.StatusFile).UsersDigest
	if err := os.WriteFile(usersPath, []byte(fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  bob:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), bobKeyID, relayusers.HashKey(bobKey))), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the relay to adopt the added user", func() bool {
		status, _ := client.me(bobKey)
		return status == 200
	})
	waitFor(t, 6*time.Second, "the new digest in the status record", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersDigest != initial
	})
	run.stop(t)
}

// TestUsersChanges checks the users added, removed, disabled and enabled and
// the keys issued and revoked between two adopted users files.
func TestUsersChanges(t *testing.T) {
	revokedAt := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	old := &relayusers.File{Users: []relayusers.User{
		{Name: "alice", Keys: []relayusers.Key{{ID: aliceKeyID, Hash: relayusers.HashKey(aliceKey)}}},
		{Name: "carol", Disabled: true, Keys: []relayusers.Key{{ID: carolKeyID, Hash: relayusers.HashKey(carolKey)}}},
		{Name: "dave", Keys: []relayusers.Key{{ID: daveKeyID, Hash: relayusers.HashKey(strangerKey)}}},
	}}
	now := &relayusers.File{Users: []relayusers.User{
		{Name: "alice", Disabled: true, Keys: []relayusers.Key{{ID: aliceKeyID, Hash: relayusers.HashKey(aliceKey), Revoked: revokedAt}}},
		{Name: "bob", Keys: []relayusers.Key{{ID: bobKeyID, Hash: relayusers.HashKey(bobKey)}}},
		{Name: "carol", Keys: []relayusers.Key{{ID: carolKeyID, Hash: relayusers.HashKey(carolKey)}}},
	}}
	want := []string{
		"user disabled: alice",
		"key revoked: " + aliceKeyID + " (alice)",
		"user added: bob",
		"key issued: " + bobKeyID + " (bob)",
		"user enabled: carol",
		"user removed: dave",
	}
	changes := usersChanges(old, now)
	if !slices.Equal(changes, want) {
		t.Errorf("usersChanges = %v, want %v", changes, want)
	}
	for _, secret := range []string{
		relayusers.HashKey(aliceKey), relayusers.HashKey(bobKey),
		relayusers.HashKey(carolKey), relayusers.HashKey(strangerKey),
		aliceKey, bobKey, carolKey, strangerKey,
	} {
		if strings.Contains(strings.Join(changes, " "), secret) {
			t.Errorf("usersChanges contains the secret %q: %v", secret, changes)
		}
	}
}

// TestUsersWatchLogsUsersChange checks that adopting a changed users and keys
// file writes one Info line naming the users and key ids that changed, with no
// key, hash or actor.
func TestUsersWatchLogsUsersChange(t *testing.T) {
	dir := t.TempDir()
	initial := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  carol:
    disabled: true
    keys:
      - id: %s
        hash: "%s"
  dave:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), carolKeyID, relayusers.HashKey(carolKey),
		daveKeyID, relayusers.HashKey(strangerKey))
	usersPath := writeRelayFile(t, dir, "relay-users.yaml", initial)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	var buf syncBuffer
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(&buf)})
	initialDigest := readStatus(t, paths.StatusFile).UsersDigest

	updated := fmt.Sprintf(`users:
  alice:
    disabled: true
    keys:
      - id: %s
        hash: "%s"
        revoked: 2026-12-11T10:00:00Z
  bob:
    keys:
      - id: %s
        hash: "%s"
  carol:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), bobKeyID, relayusers.HashKey(bobKey),
		carolKeyID, relayusers.HashKey(carolKey))
	if err := os.WriteFile(usersPath, []byte(updated), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the users-changed line", func() bool {
		return findLine(decodedLines([]byte(buf.String())), "relay: users changed", map[string]string{"path": usersPath}) != nil
	})
	waitFor(t, 6*time.Second, "the new digest in the status record", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersDigest != initialDigest
	})
	if got := countLines(decodedLines([]byte(buf.String())), "relay: users changed", map[string]string{"path": usersPath}); got != 1 {
		t.Fatalf("users-changed lines = %d, want 1:\n%s", got, buf.String())
	}
	line := findLine(decodedLines([]byte(buf.String())), "relay: users changed", map[string]string{"path": usersPath})
	if level, _ := line["level"].(string); level != "INFO" {
		t.Errorf("level = %q, want INFO", level)
	}
	if at, ok := line["time"].(string); !ok || at == "" {
		t.Errorf("time = %v, want the run log's time", line["time"])
	}
	if _, ok := line["actor"]; ok {
		t.Errorf("the line names an actor: %v", line["actor"])
	}
	want := []string{
		"user disabled: alice",
		"key revoked: " + aliceKeyID + " (alice)",
		"user added: bob",
		"key issued: " + bobKeyID + " (bob)",
		"user enabled: carol",
		"user removed: dave",
	}
	if got := lineChanges(line); !slices.Equal(got, want) {
		t.Errorf("changes = %v, want %v", got, want)
	}
	for _, secret := range []string{
		relayusers.HashKey(aliceKey), relayusers.HashKey(bobKey),
		relayusers.HashKey(carolKey), relayusers.HashKey(strangerKey),
		aliceKey, bobKey, carolKey, strangerKey,
	} {
		if strings.Contains(buf.String(), secret) {
			t.Errorf("the run log contains the secret %q", secret)
		}
	}
	run.stop(t)
}

// TestUsersWatchRejectsInvalidFile checks that an invalid edit sets users_error
// and keeps the adopted content, and that restoring the file clears it.
func TestUsersWatchRejectsInvalidFile(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	initial := readStatus(t, paths.StatusFile).UsersDigest
	if err := os.WriteFile(usersPath, []byte("users: hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "users_error", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersError != ""
	})
	if got := readStatus(t, paths.StatusFile).UsersDigest; got != initial {
		t.Errorf("users_digest after an invalid file = %q, want the previous %q", got, initial)
	}
	if status, _ := client.me(aliceKey); status != 200 {
		t.Errorf("GET /v2/me = %d, want 200 while the previous file stays adopted", status)
	}

	if err := os.WriteFile(usersPath, []byte(fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey))), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "users_error to clear", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersError == ""
	})
	run.stop(t)
}

// TestUsersWatchRejectsModeChange checks that a users file whose mode the full
// rule refuses is not adopted and sets users_error and users_not_adopted.
func TestUsersWatchRejectsModeChange(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})

	initial := readStatus(t, paths.StatusFile).UsersDigest
	if err := os.Chmod(usersPath, 0o664); err != nil {
		t.Fatal(err)
	}
	// Touch the file so the watch reports it.
	if err := os.WriteFile(usersPath, []byte(fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey))), 0o664); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "users_error from the mode change", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersError != ""
	})
	st := readStatus(t, paths.StatusFile)
	if st.UsersDigest != initial {
		t.Errorf("users_digest = %q, want the previous %q", st.UsersDigest, initial)
	}
	if !hasWarning(st.Warnings, "users_not_adopted") {
		t.Errorf("warnings = %v, want users_not_adopted", st.Warnings)
	}
	run.stop(t)
}

// fakeUsersFileWatcher is a users file watcher a test drives directly.
type fakeUsersFileWatcher struct {
	events chan fsnotify.Event
	errs   chan error
	addErr error
}

func newFakeUsersFileWatcher() *fakeUsersFileWatcher {
	return &fakeUsersFileWatcher{events: make(chan fsnotify.Event), errs: make(chan error)}
}

func (f *fakeUsersFileWatcher) Add(string) error              { return f.addErr }
func (f *fakeUsersFileWatcher) Close() error                  { return nil }
func (f *fakeUsersFileWatcher) Events() <-chan fsnotify.Event { return f.events }
func (f *fakeUsersFileWatcher) Errors() <-chan error          { return f.errs }

// usersWatchSeams holds the tickers a users watch test fires on command.
type usersWatchSeams struct {
	digest  chan time.Time
	failure chan time.Time
	retry   chan time.Time
}

// installUsersWatchSeams installs the watcher factory, a fixed clock and fake
// tickers for one test and restores them afterwards.
func installUsersWatchSeams(t *testing.T, factory func() (usersFileWatcher, error)) *usersWatchSeams {
	t.Helper()
	oldFactory, oldTicker, oldNow := newUsersFileWatcher, newUsersWatchTicker, usersWatchNow
	s := &usersWatchSeams{
		digest:  make(chan time.Time, 8),
		failure: make(chan time.Time, 8),
		retry:   make(chan time.Time, 8),
	}
	digestTicker := fakeRelayTicker{ch: s.digest}
	failureTicker := fakeRelayTicker{ch: s.failure}
	retryTicker := fakeRelayTicker{ch: s.retry}
	minute := 0
	newUsersWatchTicker = func(d time.Duration) relayTicker {
		if d == usersWatchFailureInterval {
			return failureTicker
		}
		minute++
		if minute == 1 {
			return digestTicker
		}
		return retryTicker
	}
	newUsersFileWatcher = factory
	usersWatchNow = func() time.Time { return time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC) }
	t.Cleanup(func() {
		newUsersFileWatcher, newUsersWatchTicker, usersWatchNow = oldFactory, oldTicker, oldNow
	})
	return s
}

// TestUsersWatchReadsOnStart checks that a change made after Run's first load
// and before the watch is in place is adopted by the watch's first read.
func TestUsersWatchReadsOnStart(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{
		Paths: paths,
		onProgram: func(*program) {
			if err := os.WriteFile(usersPath, []byte("users: {}\n"), 0o600); err != nil {
				t.Fatalf("rewrite the users file before the watch: %v", err)
			}
		},
	})
	client := newV2Client(t, run.addr, "off")
	if status, _ := client.me(aliceKey); status != 401 {
		t.Errorf("GET /v2/me with a key the file no longer holds = %d, want 401: the watch's first read was not adopted", status)
	}
	run.stop(t)
}

// TestUsersWatchDigestCheckFindsChange checks that a change no event reports is
// adopted at the next digest comparison and logged.
func TestUsersWatchDigestCheckFindsChange(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	var buf syncBuffer
	fake := newFakeUsersFileWatcher()
	seams := installUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(&buf)})
	client := newV2Client(t, run.addr, "off")

	if err := os.WriteFile(usersPath, []byte("users: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()
	waitFor(t, 5*time.Second, "the digest check to adopt the revocation", func() bool {
		status, _ := client.me(aliceKey)
		return status == 401
	})
	if got := countLines(decodedLines([]byte(buf.String())), "relay: users file change found by the digest check", nil); got != 1 {
		t.Errorf("digest-check warnings = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// TestUsersWatchFailureFallsBack checks that a failed watch is reported, reads
// the file every 2 seconds, and is restored on a later retry.
func TestUsersWatchFailureFallsBack(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	var buf syncBuffer
	fake := newFakeUsersFileWatcher()
	var fail atomic.Bool
	fail.Store(true)
	seams := installUsersWatchSeams(t, func() (usersFileWatcher, error) {
		if fail.Load() {
			return nil, errors.New("injected setup failure")
		}
		return fake, nil
	})
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(&buf)})
	client := newV2Client(t, run.addr, "off")

	waitFor(t, 5*time.Second, "the failed watch to be recorded", func() bool {
		return strings.HasPrefix(readStatusNoFail(paths.StatusFile).UsersWatch, "failed: ")
	})
	if err := os.WriteFile(usersPath, []byte("users: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.failure <- time.Now()
	waitFor(t, 5*time.Second, "the fallback reading to adopt the revocation", func() bool {
		status, _ := client.me(aliceKey)
		return status == 401
	})

	fail.Store(false)
	seams.retry <- time.Now()
	waitFor(t, 5*time.Second, "the watch to be restored", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersWatch == "ok"
	})
	if got := countLines(decodedLines([]byte(buf.String())), "relay: users file watch restored", nil); got != 1 {
		t.Errorf("restored lines = %d, want 1:\n%s", got, buf.String())
	}
	run.stop(t)
}

// usersWatchAtLog is the users watch state read when a log line was written.
type usersWatchAtLog struct {
	marker string
	watch  string
}

// usersStatusLogHook is a run-log sink that records the users watch state each
// time a line containing one of its markers is written. A test uses it to check
// that the line comes before the state change it reports, so a reader that sees
// the state finds its line.
type usersStatusLogHook struct {
	markers []string

	mu     sync.Mutex
	buf    strings.Builder
	prog   *program
	atLine []usersWatchAtLog
}

// setProgram names the program the hook reads the users watch state from. It is
// called once the program exists, before the watchers start.
func (h *usersStatusLogHook) setProgram(p *program) {
	h.mu.Lock()
	h.prog = p
	h.mu.Unlock()
}

func (h *usersStatusLogHook) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.prog != nil {
		line := string(p)
		for _, marker := range h.markers {
			if strings.Contains(line, marker) {
				watch, _, _, _ := h.prog.usersWatchStatus()
				h.atLine = append(h.atLine, usersWatchAtLog{marker: marker, watch: watch})
			}
		}
	}
	return h.buf.Write(p)
}

func (h *usersStatusLogHook) states(marker string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var states []string
	for _, at := range h.atLine {
		if at.marker == marker {
			states = append(states, at.watch)
		}
	}
	return states
}

func (h *usersStatusLogHook) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.buf.String()
}

// TestUsersWatchLogsBeforeRecording checks that the failed and restored lines
// are written before the users watch state they report changes, so a reader
// that sees the state finds its line.
func TestUsersWatchLogsBeforeRecording(t *testing.T) {
	const (
		failedLine   = "relay: users file watch failed"
		restoredLine = "relay: users file watch restored"
	)
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	fake := newFakeUsersFileWatcher()
	var fail atomic.Bool
	fail.Store(true)
	seams := installUsersWatchSeams(t, func() (usersFileWatcher, error) {
		if fail.Load() {
			return nil, errors.New("injected setup failure")
		}
		return fake, nil
	})
	hook := &usersStatusLogHook{markers: []string{failedLine, restoredLine}}
	run := startTestRun(t, Options{
		Paths:     paths,
		Logger:    testRelayLog(hook),
		onProgram: hook.setProgram,
	})
	waitFor(t, 5*time.Second, "the failed watch to be recorded", func() bool {
		return strings.HasPrefix(readStatusNoFail(paths.StatusFile).UsersWatch, "failed: ")
	})
	if got := hook.states(failedLine); len(got) != 1 || strings.HasPrefix(got[0], "failed: ") {
		t.Errorf("users watch at the failed line = %q, want one state that has not failed yet", got)
	}

	fail.Store(false)
	seams.retry <- time.Now()
	waitFor(t, 5*time.Second, "the watch to be restored", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersWatch == "ok"
	})
	if got := hook.states(restoredLine); len(got) != 1 || !strings.HasPrefix(got[0], "failed: ") {
		t.Errorf("users watch at the restored line = %q, want one failed state", got)
	}
	run.stop(t)
}

// TestUsersWatchRuntimeErrorFallsBack checks that an error the watcher reports
// while running fails the watch, and the next 2-second reading adopts a change.
func TestUsersWatchRuntimeErrorFallsBack(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	fake := newFakeUsersFileWatcher()
	seams := installUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	go func() { fake.errs <- errors.New("injected runtime failure") }()
	waitFor(t, 5*time.Second, "the runtime error to fail the watch", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersWatch == "failed: injected runtime failure"
	})
	if err := os.WriteFile(usersPath, []byte("users: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.failure <- time.Now()
	waitFor(t, 5*time.Second, "the fallback reading to adopt the revocation", func() bool {
		status, _ := client.me(aliceKey)
		return status == 401
	})
	run.stop(t)
}

// TestUsersWatchPermissionErrorKeepsWatch checks that a permission error the
// watcher reports does not fail the watch: the next event still adopts the
// change, no failure line is written, and the watch stays ok.
func TestUsersWatchPermissionErrorKeepsWatch(t *testing.T) {
	const (
		failureLine = "relay: users file watch failed; reading the file every 2 seconds"
		keptLine    = "relay: users file watch reported a permission error; keeping the watch"
	)

	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	var buf syncBuffer
	fake := newFakeUsersFileWatcher()
	installUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(&buf)})
	client := newV2Client(t, run.addr, "off")

	// The error carries the backend's wrapping, the way a file in the watched
	// directory the account cannot open is reported.
	permissionErr := &os.PathError{Op: "open", Path: "/etc/peers/relay-users.yaml", Err: os.ErrPermission}
	go func() { fake.errs <- permissionErr }()
	waitFor(t, 5*time.Second, "the permission error to reach the watch", func() bool {
		lines := decodedLines([]byte(buf.String()))
		return countLines(lines, keptLine, map[string]string{"path": usersPath}) == 1 ||
			countLines(lines, failureLine, nil) == 1
	})
	if got := countLines(decodedLines([]byte(buf.String())), failureLine, nil); got != 0 {
		t.Errorf("failure warnings = %d, want none while a permission error keeps the watch:\n%s", got, buf.String())
	}
	if got := readStatusNoFail(paths.StatusFile).UsersWatch; strings.HasPrefix(got, "failed: ") {
		t.Errorf("users_watch = %q, want the watch kept", got)
	}

	// The event still adopts the change.
	if err := os.WriteFile(usersPath, []byte("users: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	go func() {
		select {
		case fake.events <- fsnotify.Event{Name: usersPath, Op: fsnotify.Write}:
		case <-time.After(5 * time.Second):
		}
	}()
	waitFor(t, 2*time.Second, "the event to adopt the revocation", func() bool {
		status, _ := client.me(aliceKey)
		return status == 401
	})
	run.stop(t)
}

// TestUsersWatchPermissionErrorRereads checks that a permission error alone,
// with no event, schedules the debounced reread.
func TestUsersWatchPermissionErrorRereads(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	fake := newFakeUsersFileWatcher()
	installUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	// The change is on disk before the error, and the watch reports no event
	// for it.
	if err := os.WriteFile(usersPath, []byte("users: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	permissionErr := &os.PathError{Op: "open", Path: "/etc/peers/relay-users.yaml", Err: os.ErrPermission}
	go func() { fake.errs <- permissionErr }()
	waitFor(t, 2*time.Second, "the permission error to schedule the reread", func() bool {
		status, _ := client.me(aliceKey)
		return status == 401
	})
	run.stop(t)
}

// recoveringUsersFileWatcher is a users file watcher that reports a permission
// error and then stops delivering the users file's events until the file is
// added again, the way the kqueue backend stops tracking a file it could not
// open and reports no event for it.
type recoveringUsersFileWatcher struct {
	events chan fsnotify.Event
	errs   chan error

	mu       sync.Mutex
	broken   bool
	adds     []string
	failPath string
	failErr  error
}

func newRecoveringUsersFileWatcher() *recoveringUsersFileWatcher {
	return &recoveringUsersFileWatcher{events: make(chan fsnotify.Event), errs: make(chan error)}
}

func (f *recoveringUsersFileWatcher) Add(path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.adds = append(f.adds, path)
	if path == f.failPath {
		return f.failErr
	}
	f.broken = false
	return nil
}

func (f *recoveringUsersFileWatcher) Close() error                  { return nil }
func (f *recoveringUsersFileWatcher) Events() <-chan fsnotify.Event { return f.events }
func (f *recoveringUsersFileWatcher) Errors() <-chan error          { return f.errs }

// addCount returns how many times Add was called with path.
func (f *recoveringUsersFileWatcher) addCount(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, p := range f.adds {
		if p == path {
			n++
		}
	}
	return n
}

// sendPermissionError reports a permission error and stops delivering the users
// file's events until the file is added again.
func (f *recoveringUsersFileWatcher) sendPermissionError(err error) {
	f.mu.Lock()
	f.broken = true
	f.mu.Unlock()
	f.errs <- err
}

// deliver sends an event for name. While the watcher is broken, an event
// naming the users file is dropped, as the backend would not report it.
func (f *recoveringUsersFileWatcher) deliver(name, usersPath string, op fsnotify.Op) {
	f.mu.Lock()
	drop := f.broken && name == usersPath
	f.mu.Unlock()
	if drop {
		return
	}
	f.events <- fsnotify.Event{Name: name, Op: op}
}

// TestUsersWatchPermissionErrorRestoresFileWatch checks that a permission error
// for a file in the watched directory makes the debounced reread add the users
// file's own watch again: no failure line is written, events resume, and both a
// valid and an invalid change are handled afterwards.
func TestUsersWatchPermissionErrorRestoresFileWatch(t *testing.T) {
	const (
		failureLine = "relay: users file watch failed; reading the file every 2 seconds"
		keptLine    = "relay: users file watch reported a permission error; keeping the watch"
	)

	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	fake := newRecoveringUsersFileWatcher()
	installUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	var buf syncBuffer
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(&buf)})
	client := newV2Client(t, run.addr, "off")

	if got := fake.addCount(usersPath); got != 0 {
		t.Fatalf("Add(%q) before any error = %d, want 0", usersPath, got)
	}

	permissionErr := &os.PathError{Op: "open", Path: "/etc/peers/relay-users.yaml", Err: os.ErrPermission}
	go fake.sendPermissionError(permissionErr)
	waitFor(t, 5*time.Second, "the permission error to keep the watch", func() bool {
		lines := decodedLines([]byte(buf.String()))
		return countLines(lines, keptLine, map[string]string{"path": usersPath}) == 1
	})
	if got := countLines(decodedLines([]byte(buf.String())), failureLine, nil); got != 0 {
		t.Errorf("failure warnings = %d, want none while the watch is restored:\n%s", got, buf.String())
	}

	fake.deliver(usersPath, usersPath, fsnotify.Write)
	waitFor(t, 5*time.Second, "the users file watch to be added again", func() bool {
		return fake.addCount(usersPath) >= 1
	})

	// A valid change is adopted once events flow again.
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  bob:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), bobKeyID, relayusers.HashKey(bobKey))
	if err := os.WriteFile(usersPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	fake.deliver(usersPath, usersPath, fsnotify.Write)
	waitFor(t, 2*time.Second, "the event to adopt the added user", func() bool {
		status, _ := client.me(bobKey)
		return status == 200
	})

	// An invalid change is logged after the same recovery.
	if err := os.WriteFile(usersPath, []byte("users: hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fake.deliver(usersPath, usersPath, fsnotify.Write)
	waitFor(t, 2*time.Second, "the invalid change to set users_error", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersError != ""
	})
	run.stop(t)
}

// TestUsersWatchPermissionErrorAddFailureFallsBack checks that when adding the
// users file again fails, the watch fails and the 2-second reading adopts a
// change instead of staying silent.
func TestUsersWatchPermissionErrorAddFailureFallsBack(t *testing.T) {
	const failureLine = "relay: users file watch failed; reading the file every 2 seconds"

	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	fake := newRecoveringUsersFileWatcher()
	fake.failPath = usersPath
	fake.failErr = errors.New("injected add failure")
	seams := installUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	var buf syncBuffer
	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(&buf)})
	client := newV2Client(t, run.addr, "off")

	permissionErr := &os.PathError{Op: "open", Path: "/etc/peers/relay-users.yaml", Err: os.ErrPermission}
	go fake.sendPermissionError(permissionErr)
	waitFor(t, 5*time.Second, "the failed re-add to fail the watch", func() bool {
		return countLines(decodedLines([]byte(buf.String())), failureLine, nil) == 1
	})

	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  bob:
    keys:
      - id: %s
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), bobKeyID, relayusers.HashKey(bobKey))
	if err := os.WriteFile(usersPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	// The failure ticker is the second ticker run creates for the users watch.
	seams.failure <- time.Now()
	waitFor(t, 5*time.Second, "the 2-second read to adopt the change", func() bool {
		status, _ := client.me(bobKey)
		return status == 200
	})
	run.stop(t)
}

// TestUsersWatchAddFailureFallsBack checks that failing to add the directory
// fails the watch with that reason.
func TestUsersWatchAddFailureFallsBack(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	fake := newFakeUsersFileWatcher()
	fake.addErr = errors.New("injected add failure")
	installUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	run := startTestRun(t, Options{Paths: paths})

	waitFor(t, 5*time.Second, "the add error to fail the watch", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersWatch == "failed: injected add failure"
	})
	run.stop(t)
}

// TestUsersWatchRevokeDuringRegistration checks that a registration stream
// authenticated with a revoked key closes when the change is adopted, while
// concurrent requests keep authenticating other keys.
func TestUsersWatchRevokeDuringRegistration(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, true)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	pub, priv := testBrokerIdentity(t)
	stream := client.register(aliceKey, pub, priv)
	expectRegistered(t, stream)

	// Each goroutine makes a bounded number of requests so the per-key rate
	// limit (64+10 a minute) is not reached; 48 requests paced over 240ms keep
	// bob's key authenticating while the revocation is adopted.
	var wg sync.WaitGroup
	var notOK atomic.Int64
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 12; j++ {
				if status := meStatusQuiet(run.addr, bobKey); status != http.StatusOK {
					notOK.Add(1)
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}

	without := fmt.Sprintf("users:\n  bob:\n    keys:\n      - id: %s\n        hash: \"%s\"\n", bobKeyID, relayusers.HashKey(bobKey))
	if err := os.WriteFile(usersPath, []byte(without), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the revocation to be adopted", func() bool {
		status, _ := client.me(aliceKey)
		return status == 401
	})

	closed := make(chan struct{})
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := stream.resp.Body.Read(buf); err != nil {
				close(closed)
				return
			}
		}
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Error("a registration authenticated with the revoked key stayed open")
	}
	wg.Wait()
	if n := notOK.Load(); n != 0 {
		t.Errorf("%d GET /v2/me requests with bob's key did not return 200 while alice's key was revoked: bob stays in the file", n)
	}
	run.stop(t)
}

// meStatusQuiet returns GET /v2/me's status for key without failing the test,
// so a goroutine under concurrent load can call it.
func meStatusQuiet(addr, key string) int {
	req, err := http.NewRequest(http.MethodGet, "http://"+addr+relayproto.PathMe, nil)
	if err != nil {
		return 0
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// TestUsersFileReloadNeverAdoptsPartialWrite checks that the relay's reload,
// which reads the users file with relayusers.Load, never adopts or rejects a
// half-written file while relayusers rewrites it in place.
func TestUsersFileReloadNeverAdoptsPartialWrite(t *testing.T) {
	const (
		name   = "probe-user"
		rounds = 50
	)
	note := strings.Repeat("n", 200)
	path := filepath.Join(t.TempDir(), "relay-users.yaml")
	if err := os.WriteFile(path, relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	var (
		reads, empty, withUser int
		notAdopted             []string
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			f, err := relayusers.Load(path)
			reads++
			switch {
			case err != nil:
				notAdopted = append(notAdopted, fmt.Sprintf("read %d was not adopted: %v", reads, err))
			case len(f.Users) == 0:
				empty++
			case len(f.Users) == 1 && f.Users[0].Name == name && f.Users[0].Note == note &&
				!f.Users[0].Disabled && len(f.Users[0].Keys) == 0:
				withUser++
			default:
				notAdopted = append(notAdopted, fmt.Sprintf("read %d adopted a half-written file: %+v", reads, f))
			}
			// Pace the reader so the writer's exclusive lock is not starved
			// while it truncates, writes and syncs.
			time.Sleep(25 * time.Microsecond)
		}
	}()

	for i := 0; i < rounds; i++ {
		if _, err := relayusers.AddUser(path, name, note, nil); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("round %d: AddUser: %v", i, err)
		}
		if _, _, err := relayusers.RemoveUser(path, name); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("round %d: RemoveUser: %v", i, err)
		}
	}
	close(done)
	wg.Wait()

	for _, failure := range notAdopted {
		t.Error(failure)
	}
	t.Logf("%d reads: %d empty, %d with the user, %d not adopted", reads, empty, withUser, len(notAdopted))
}
