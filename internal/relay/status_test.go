package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/runlog"
)

// statusTestClock installs a fake clock and ticker for a status test and
// returns the clock and the channel that fires the writer's ticks.
func statusTestClock(t *testing.T) (*atomic.Int64, chan time.Time) {
	t.Helper()
	oldNow, oldTicker := statusNow, newStatusTicker
	var nanos atomic.Int64
	nanos.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	statusNow = func() time.Time { return time.Unix(0, nanos.Load()).UTC() }
	ticks := make(chan time.Time, 16)
	ticker := fakeRelayTicker{ch: ticks}
	newStatusTicker = func(time.Duration) relayTicker { return ticker }
	t.Cleanup(func() {
		statusNow, newStatusTicker = oldNow, oldTicker
	})
	return &nanos, ticks
}

// readStatus waits until the record can be read and returns it.
func readStatus(t *testing.T, path string) Status {
	t.Helper()
	st, err := ReadStatus(path)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	return st
}

// readStatusNoFail returns the record, or an empty value when it cannot be
// read.
func readStatusNoFail(path string) Status {
	st, err := ReadStatus(path)
	if err != nil {
		return Status{}
	}
	return st
}

// statusRecordKeys are the design's JSON field names.
var statusRecordKeys = []string{
	"pid", "version", "available_version", "level", "started_at", "updated_at",
	"listen", "certificate_fingerprint", "certificate_not_after", "users", "keys",
	"registrations", "relayed_connections", "throttled_connections",
}

// TestStatusRecordFields checks the first record's fields, mode, JSON keys and
// that it holds no secret, and that an orderly stop removes it.
func TestStatusRecordFields(t *testing.T) {
	dir := t.TempDir()
	cert, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Version: "1.2.3-test"})

	info, err := os.Stat(paths.StatusFile)
	if err != nil {
		t.Fatalf("stat the status record: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("status record mode = %o, want 600", perm)
	}

	st := readStatus(t, paths.StatusFile)
	if st.PID != os.Getpid() {
		t.Errorf("pid = %d, want %d", st.PID, os.Getpid())
	}
	if st.Version != "1.2.3-test" {
		t.Errorf("version = %q, want 1.2.3-test", st.Version)
	}
	if st.Level != "user" {
		t.Errorf("level = %q, want user", st.Level)
	}
	if st.Listen != run.addr {
		t.Errorf("listen = %q, want %q", st.Listen, run.addr)
	}
	wantFingerprint, err := certificateFingerprint(cert.Leaf)
	if err != nil {
		t.Fatal(err)
	}
	if st.CertificateFingerprint != wantFingerprint {
		t.Errorf("certificate_fingerprint = %q, want %q", st.CertificateFingerprint, wantFingerprint)
	}
	if !st.CertificateNotAfter.Equal(cert.Leaf.NotAfter.UTC()) {
		t.Errorf("certificate_not_after = %v, want %v", st.CertificateNotAfter, cert.Leaf.NotAfter.UTC())
	}
	if st.Users != 2 || st.Keys != 2 {
		t.Errorf("users, keys = %d, %d; want 2, 2 (a disabled user and its key counted)", st.Users, st.Keys)
	}
	if st.StartedAt.IsZero() || st.UpdatedAt.IsZero() {
		t.Errorf("started_at or updated_at is zero: %+v", st)
	}

	data, err := os.ReadFile(paths.StatusFile)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	if len(raw) != len(statusRecordKeys) {
		t.Errorf("the record holds %d fields, want %d: %v", len(raw), len(statusRecordKeys), raw)
	}
	for _, key := range statusRecordKeys {
		if _, ok := raw[key]; !ok {
			t.Errorf("the record has no %q field", key)
		}
	}
	for _, secret := range []string{"alice", "carol", aliceKeyID, carolKeyID, relayusers.HashKey(aliceKey)} {
		if bytes.Contains(data, []byte(secret)) {
			t.Errorf("the status record contains %q", secret)
		}
	}

	run.stop(t)
	if _, err := os.Stat(paths.StatusFile); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the status record survived an orderly stop: %v", err)
	}
}

// TestStatusRecordCounters checks that a registration appears in the record at
// the next once-a-second check.
func TestStatusRecordCounters(t *testing.T) {
	nanos, ticks := statusTestClock(t)
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Logger: runlog.NewLogger(new(bytes.Buffer), new(slog.LevelVar))})
	if got := readStatus(t, paths.StatusFile).Registrations; got != 0 {
		t.Fatalf("registrations = %d, want 0", got)
	}
	pub, priv := testBrokerIdentity(t)
	registerWith(t, run.addr, aliceKey, pub, priv)

	nanos.Add(int64(time.Second))
	ticks <- time.Unix(0, nanos.Load())
	waitFor(t, 5*time.Second, "the registration to appear", func() bool {
		return readStatusNoFail(paths.StatusFile).Registrations == 1
	})
	run.stop(t)
}

// TestStatusRecordCadence checks that writes come at most once a second while
// counters change and at least every ten seconds when idle.
func TestStatusRecordCadence(t *testing.T) {
	nanos, ticks := statusTestClock(t)
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Logger: runlog.NewLogger(new(bytes.Buffer), new(slog.LevelVar))})
	first := readStatus(t, paths.StatusFile).UpdatedAt

	// A counter changes, but less than a second after the first write: no
	// write.
	pub, priv := testBrokerIdentity(t)
	registerWith(t, run.addr, aliceKey, pub, priv)
	nanos.Add(int64(500 * time.Millisecond))
	ticks <- time.Unix(0, nanos.Load())
	time.Sleep(50 * time.Millisecond)
	if got := readStatus(t, paths.StatusFile).UpdatedAt; !got.Equal(first) {
		t.Fatalf("updated_at = %v after 500ms, want %v (no write within one second)", got, first)
	}

	// A second after the first write the change is written.
	nanos.Add(int64(500 * time.Millisecond))
	ticks <- time.Unix(0, nanos.Load())
	waitFor(t, 5*time.Second, "the counters to be written", func() bool {
		return !readStatusNoFail(paths.StatusFile).UpdatedAt.Equal(first)
	})
	second := readStatus(t, paths.StatusFile).UpdatedAt
	if got := readStatus(t, paths.StatusFile).Registrations; got != 1 {
		t.Errorf("registrations = %d, want 1", got)
	}

	// Idle: nothing is written before ten seconds, and one is written at ten.
	nanos.Store(second.Add(9 * time.Second).UnixNano())
	ticks <- second.Add(9 * time.Second)
	time.Sleep(50 * time.Millisecond)
	if got := readStatus(t, paths.StatusFile).UpdatedAt; !got.Equal(second) {
		t.Fatalf("updated_at = %v after 9 idle seconds, want %v", got, second)
	}
	nanos.Store(second.Add(10 * time.Second).UnixNano())
	ticks <- second.Add(10 * time.Second)
	waitFor(t, 5*time.Second, "the idle rewrite", func() bool {
		return !readStatusNoFail(paths.StatusFile).UpdatedAt.Equal(second)
	})
	run.stop(t)
}

// TestStatusRecordAtomicRead checks that a reader racing the writer never sees
// a partial record.
func TestStatusRecordAtomicRead(t *testing.T) {
	nanos, ticks := statusTestClock(t)
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Logger: runlog.NewLogger(new(bytes.Buffer), new(slog.LevelVar))})
	done := make(chan struct{})
	var wg sync.WaitGroup
	var failures atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			if _, err := ReadStatus(paths.StatusFile); err != nil {
				failures.Add(1)
			}
		}
	}()
	for i := 0; i < 100; i++ {
		nanos.Add(int64(time.Second))
		ticks <- time.Unix(0, nanos.Load())
	}
	close(done)
	wg.Wait()
	if got := failures.Load(); got != 0 {
		t.Errorf("%d reads of the status record failed while it was rewritten", got)
	}
	run.stop(t)
}

// TestReadStatusErrors checks unknown fields, a missing file and a malformed
// file.
func TestReadStatusErrors(t *testing.T) {
	path := t.TempDir() + "/relay-status.json"
	if _, err := ReadStatus(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadStatus(missing) = %v, want fs.ErrNotExist", err)
	}
	if err := os.WriteFile(path, []byte(`{"pid":1,"version":"x","unknown":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := ReadStatus(path)
	if err != nil {
		t.Fatalf("ReadStatus(unknown field) = %v", err)
	}
	if st.PID != 1 || st.Version != "x" {
		t.Errorf("ReadStatus(unknown field) = %+v, want pid 1 version x", st)
	}
	if err := os.WriteFile(path, []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadStatus(path); err == nil {
		t.Error("ReadStatus(malformed) = nil, want an error")
	}
}
