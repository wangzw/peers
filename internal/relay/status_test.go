package relay

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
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

// statusRecordKeys are the JSON field names a serving record carries.
var statusRecordKeys = []string{
	"pid", "version", "level", "started_at", "updated_at", "listen", "address",
	"tls", "protocol_versions", "users", "keys", "registrations",
	"relayed_connections", "throttled_connections", "users_digest",
}

// TestStatusRecordFields checks the first record's fields, mode, JSON keys and
// that it holds no secret, and that an orderly stop removes it.
func TestStatusRecordFields(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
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
	if st.Address != testCanonical {
		t.Errorf("address = %q, want %q", st.Address, testCanonical)
	}
	if st.TLS != "off" {
		t.Errorf("tls = %q, want off", st.TLS)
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
	for _, key := range statusRecordKeys {
		if _, ok := raw[key]; !ok {
			t.Errorf("the record has no %q field", key)
		}
	}
	for _, key := range []string{"certificate_fingerprint", "certificate_not_after"} {
		if _, ok := raw[key]; ok {
			t.Errorf("the record holds %q, which version 2 does not write", key)
		}
	}
	usersData, err := os.ReadFile(usersPath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(usersData)
	wantDigest := "sha256:" + hex.EncodeToString(sum[:])
	if st.UsersDigest != wantDigest {
		t.Errorf("users_digest = %q, want %q", st.UsersDigest, wantDigest)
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

// TestUsersStatusExcludesRevokedKeys checks that the status record's key count
// leaves revoked keys out while counting disabled users and their keys.
func TestUsersStatusExcludesRevokedKeys(t *testing.T) {
	p := &program{}
	p.setUsers(&relayusers.File{Users: []relayusers.User{
		{Name: "alice", Keys: []relayusers.Key{
			{ID: aliceKeyID, Hash: relayusers.HashKey(aliceKey)},
			{ID: "6j1l8w3p", Hash: relayusers.HashKey(revokedKey), Revoked: testRevokedTime()},
		}},
		{Name: "carol", Disabled: true, Keys: []relayusers.Key{{ID: carolKeyID, Hash: relayusers.HashKey(carolKey)}}},
	}})
	users, keys, _ := p.usersStatus()
	if users != 2 || keys != 2 {
		t.Errorf("users, keys = %d, %d; want 2, 2 (a disabled user's key counts and a revoked key does not)", users, keys)
	}
}

// TestStatusRecordUsersWatchFields checks that the users watch fields survive a
// record write and that the conditional fields whose condition does not hold
// are absent from the JSON.
func TestStatusRecordUsersWatchFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay-status.json")
	failedSince := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	checkedAt := failedSince.Add(2 * time.Second)
	st := Status{
		PID:                   1,
		UsersWatch:            "failed: injected",
		UsersWatchFailedSince: &failedSince,
		UsersCheckedAt:        &checkedAt,
		UsersError:            "/p/users.yaml: line 1: bad",
	}
	if err := writeStatusFile(path, st); err != nil {
		t.Fatalf("writeStatusFile: %v", err)
	}
	got, err := ReadStatus(path)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if got.UsersWatch != st.UsersWatch || got.UsersError != st.UsersError {
		t.Errorf("watch, error = %q, %q; want %q, %q", got.UsersWatch, got.UsersError, st.UsersWatch, st.UsersError)
	}
	if got.UsersWatchFailedSince == nil || !got.UsersWatchFailedSince.Equal(failedSince) {
		t.Errorf("failed since = %v, want %v", got.UsersWatchFailedSince, failedSince)
	}
	if got.UsersCheckedAt == nil || !got.UsersCheckedAt.Equal(checkedAt) {
		t.Errorf("checked at = %v, want %v", got.UsersCheckedAt, checkedAt)
	}

	empty := filepath.Join(t.TempDir(), "empty.json")
	if err := writeStatusFile(empty, Status{PID: 1, UsersWatch: "ok"}); err != nil {
		t.Fatalf("writeStatusFile(ok): %v", err)
	}
	data, err := os.ReadFile(empty)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"users_watch_failed_since", "users_error"} {
		if bytes.Contains(data, []byte(`"`+field+`"`)) {
			t.Errorf("the record holds the conditional field %q although its condition does not hold: %s", field, data)
		}
	}
	if !bytes.Contains(data, []byte(`"users_checked_at"`)) {
		t.Errorf("the record lacks users_checked_at, which it writes even at zero: %s", data)
	}
}

// TestStatusRecordWritesZeroFields checks that a record writes every field even
// when its value is zero, so a reader never sees a missing key, that it leaves
// out only the conditional fields whose condition does not hold, and that a
// serving record sets users_checked_at when the users file is read at startup
// instead of writing null before the first comparison.
func TestStatusRecordWritesZeroFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay-status.json")
	if err := writeStatusFile(path, Status{PID: 1}); err != nil {
		t.Fatalf("writeStatusFile: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("the record is not a JSON object: %v", err)
	}
	for _, key := range []string{
		"pid", "version", "available_version", "level", "started_at", "updated_at",
		"listen", "address", "tls", "protocol_versions", "users", "keys",
		"users_digest", "users_watch", "users_checked_at", "pending_restart",
		"obsolete_keys", "connections", "unauthenticated", "evictions",
		"registrations", "pending_dials", "relayed_connections",
		"max_relayed_connections", "throttled_connections",
		"relay_throttled_connections", "bytes_forwarded", "warnings",
	} {
		if _, ok := raw[key]; !ok {
			t.Errorf("the record has no %q field although it writes every field at zero", key)
		}
	}
	for _, key := range []string{"self_signed_not_after", "users_watch_failed_since", "users_error", "config_error"} {
		if _, ok := raw[key]; ok {
			t.Errorf("the record holds the conditional field %q although its condition does not hold", key)
		}
	}
	for _, key := range []string{"protocol_versions", "pending_restart", "obsolete_keys", "warnings"} {
		if value, ok := raw[key]; ok && !bytes.HasPrefix(bytes.TrimSpace(value), []byte("[")) {
			t.Errorf("field %q = %s, want a JSON array", key, value)
		}
	}

	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	defer run.stop(t)

	serving, err := os.ReadFile(paths.StatusFile)
	if err != nil {
		t.Fatal(err)
	}
	var servingRaw map[string]json.RawMessage
	if err := json.Unmarshal(serving, &servingRaw); err != nil {
		t.Fatalf("the serving record is not a JSON object: %v", err)
	}
	value, ok := servingRaw["users_checked_at"]
	if !ok {
		t.Errorf("the serving record has no users_checked_at field")
	} else if string(bytes.TrimSpace(value)) == "null" {
		t.Errorf("the serving record writes users_checked_at as null; the startup read of the users file counts as a comparison")
	}
}

// TestStatusRecordCounters checks that a registration appears in the record at
// the next once-a-second check.
func TestStatusRecordCounters(t *testing.T) {
	nanos, ticks := statusTestClock(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(new(bytes.Buffer))})
	if got := readStatus(t, paths.StatusFile).Registrations; got != 0 {
		t.Fatalf("registrations = %d, want 0", got)
	}
	client := newV2Client(t, run.addr, "off")
	pub, priv := testBrokerIdentity(t)
	expectRegistered(t, client.register(aliceKey, pub, priv))

	// The relay sends the registered event before it counts the registration,
	// so a check that falls in that window finds nothing changed and writes
	// nothing. Check again at the next second until the record shows it.
	nanos.Add(int64(time.Second))
	waitFor(t, 5*time.Second, "the registration to appear", func() bool {
		ticks <- time.Unix(0, nanos.Load())
		if readStatusNoFail(paths.StatusFile).Registrations == 1 {
			return true
		}
		nanos.Add(int64(time.Second))
		return false
	})
	run.stop(t)
}

// TestStatusRecordUsersDigest checks that the record publishes the digest of
// the adopted users and keys file: a key issued while the relay runs appears at
// the next tick, and an invalid file leaves the previous digest.
func TestStatusRecordUsersDigest(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	logs := new(syncBuffer)

	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(logs)})
	client := newV2Client(t, run.addr, "off")
	if got := readStatus(t, paths.StatusFile).UsersDigest; got == "" {
		t.Fatal("the first record has no users_digest")
	}

	issued, err := relayusers.IssueKey(usersPath, "alice", "", "")
	if err != nil {
		t.Fatalf("IssueKey: %v", err)
	}
	waitFor(t, 5*time.Second, "the relay to adopt the issued key", func() bool {
		status, _ := client.me(issued.Key)
		return status == 200
	})
	waitFor(t, 6*time.Second, "the new digest to be written", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersDigest == issued.Digest
	})

	if err := os.WriteFile(usersPath, []byte("users: hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 6*time.Second, "the users error", func() bool {
		return readStatusNoFail(paths.StatusFile).UsersError != ""
	})
	if got := readStatus(t, paths.StatusFile).UsersDigest; got != issued.Digest {
		t.Errorf("users_digest after an invalid file = %q, want the previous %q", got, issued.Digest)
	}
	run.stop(t)
}

// TestStatusRecordCadence checks that writes come at most once a second while
// counters change and at least every ten seconds when idle.
func TestStatusRecordCadence(t *testing.T) {
	nanos, ticks := statusTestClock(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(new(bytes.Buffer))})
	client := newV2Client(t, run.addr, "off")
	first := readStatus(t, paths.StatusFile).UpdatedAt

	// A counter changes, but less than a second after the first write: no
	// write.
	pub, priv := testBrokerIdentity(t)
	expectRegistered(t, client.register(aliceKey, pub, priv))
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
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(new(bytes.Buffer))})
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

// TestReadStatusErrors checks unknown fields, a missing file and malformed
// files. A refusal names the path and at most the field, never the value that
// failed.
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

	const content = "prk-x-4c1d"
	for _, tc := range []struct {
		name  string
		body  string
		field string
	}{
		{"not JSON", "not json " + content, ""},
		{"a bad time", `{"started_at":"` + content + `"}`, "started_at"},
		{"a bad field type", `{"pid":"` + content + `"}`, "pid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := ReadStatus(path)
			if err == nil {
				t.Fatalf("ReadStatus(%s) = nil, want an error", tc.name)
			}
			msg := err.Error()
			if !strings.Contains(msg, path) {
				t.Errorf("the refusal does not name the path: %q", msg)
			}
			if strings.Contains(msg, content) {
				t.Errorf("the refusal quotes the record's content: %q", msg)
			}
			if tc.field != "" && !strings.Contains(msg, tc.field) {
				t.Errorf("the refusal does not name the field %q: %q", tc.field, msg)
			}
		})
	}
}

// writeStatusRecord writes body at a fresh 0600 file and returns its path.
func writeStatusRecord(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay-status.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// assertStatusRefused checks that ReadStatus refuses path, naming the path and
// condition and never quoting content.
func assertStatusRefused(t *testing.T, path, condition, content string) {
	t.Helper()
	_, err := ReadStatus(path)
	assertStatusErrorRefused(t, path, err, condition, content)
}

// assertStatusErrorRefused checks a refusal error names the path and condition
// and never quotes content.
func assertStatusErrorRefused(t *testing.T, path string, err error, condition, content string) {
	t.Helper()
	if err == nil {
		t.Fatalf("ReadStatus(%s) = nil error, want a refusal naming %q", path, condition)
	}
	msg := err.Error()
	if !strings.Contains(msg, path) {
		t.Errorf("the refusal does not name the path: %q", msg)
	}
	if !strings.Contains(msg, condition) {
		t.Errorf("the refusal does not name %q: %q", condition, msg)
	}
	if content != "" && strings.Contains(msg, content) {
		t.Errorf("the refusal quotes the record's content: %q", msg)
	}
}

// TestReadStatusRefusesUnsafeFiles checks that ReadStatus refuses a symbolic
// link, a FIFO, a record owned by another account, one writable by group or
// others, and one over 16 MiB.
func TestReadStatusRefusesUnsafeFiles(t *testing.T) {
	const secret = "status-secret-content-4c1d"

	t.Run("symbolic link", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "target.json")
		if err := os.WriteFile(target, []byte(`{"pid":1,"version":"`+secret+`"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, "relay-status.json")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		assertStatusRefused(t, link, "symbolic link", secret)
	})

	t.Run("fifo", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "relay-status.json")
		if err := syscall.Mkfifo(path, 0o600); err != nil {
			t.Skipf("cannot create a FIFO: %v", err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := ReadStatus(path)
			done <- err
		}()
		select {
		case err := <-done:
			assertStatusErrorRefused(t, path, err, "regular file", "")
		case <-time.After(2 * time.Second):
			t.Fatal("ReadStatus blocked on a FIFO instead of refusing it")
		}
	})

	t.Run("owned by another account", func(t *testing.T) {
		path := writeStatusRecord(t, `{"pid":1,"version":"`+secret+`"}`)
		previous := fileOwner
		fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
			uid, gid, mode, err := statOwner(info)
			if err != nil {
				return 0, 0, 0, err
			}
			return uid + 1, gid, mode, nil
		}
		t.Cleanup(func() { fileOwner = previous })
		assertStatusRefused(t, path, "owned by", secret)
	})

	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{"writable by group", 0o660},
		{"writable by others", 0o602},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeStatusRecord(t, `{"pid":1,"version":"`+secret+`"}`)
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			assertStatusRefused(t, path, "write permission", secret)
		})
	}

	t.Run("over 16 MiB", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "relay-status.json")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(16<<20 + 1); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0o600); err != nil {
			t.Fatal(err)
		}
		assertStatusRefused(t, path, "at most", "")
	})
}

// statusRelease080 is release 0.8.0's status record type, copied to check that
// a version 2 record still decodes into it.
type statusRelease080 struct {
	PID                    int       `json:"pid"`
	Version                string    `json:"version"`
	AvailableVersion       string    `json:"available_version"`
	Level                  string    `json:"level"`
	StartedAt              time.Time `json:"started_at"`
	UpdatedAt              time.Time `json:"updated_at"`
	Listen                 string    `json:"listen"`
	CertificateFingerprint string    `json:"certificate_fingerprint"`
	CertificateNotAfter    time.Time `json:"certificate_not_after"`
	Users                  int       `json:"users"`
	Keys                   int       `json:"keys"`
	UsersDigest            string    `json:"users_digest"`
	Registrations          int       `json:"registrations"`
	RelayedConnections     int       `json:"relayed_connections"`
	ThrottledConnections   int       `json:"throttled_connections"`
}

// TestReadStatusDecodesRelease080 checks that a version 2 record decodes into
// release 0.8.0's status record type with the shared fields equal.
func TestReadStatusDecodesRelease080(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay-status.json")
	notAfter := time.Date(2027, 3, 3, 0, 0, 0, 0, time.UTC)
	want := Status{
		PID:                  4242,
		Version:              "0.9.0",
		AvailableVersion:     "0.9.1",
		Level:                "user",
		StartedAt:            time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		UpdatedAt:            time.Date(2026, 12, 3, 10, 5, 0, 0, time.UTC),
		Listen:               ":17444",
		Address:              "relay.example.test:17444",
		TLS:                  "self_signed",
		SelfSignedNotAfter:   &notAfter,
		ProtocolVersions:     []int{2},
		Users:                2,
		Keys:                 3,
		UsersDigest:          "sha256:" + strings.Repeat("0", 64),
		Registrations:        4,
		RelayedConnections:   5,
		ThrottledConnections: 6,
	}
	if err := writeStatusFile(path, want); err != nil {
		t.Fatalf("writeStatusFile: %v", err)
	}
	got, err := ReadStatus(path)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var old statusRelease080
	if err := json.Unmarshal(data, &old); err != nil {
		t.Fatalf("a version 2 record does not decode into release 0.8.0's type: %v", err)
	}
	if old.PID != got.PID || old.Version != got.Version || old.Level != got.Level ||
		!old.StartedAt.Equal(got.StartedAt) || !old.UpdatedAt.Equal(got.UpdatedAt) ||
		old.AvailableVersion != got.AvailableVersion || old.Listen != got.Listen ||
		old.Users != got.Users || old.Keys != got.Keys || old.UsersDigest != got.UsersDigest ||
		old.Registrations != got.Registrations || old.RelayedConnections != got.RelayedConnections ||
		old.ThrottledConnections != got.ThrottledConnections {
		t.Errorf("release 0.8.0's type reads %+v, want the record's shared fields from %+v", old, got)
	}
}

// asOwner returns a fileOwner replacement that reports every file as owned by
// uid, keeping the group and mode the file really has.
func asOwner(uid uint32) func(os.FileInfo) (uint32, uint32, os.FileMode, error) {
	return func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
		_, gid, mode, err := statOwner(info)
		return uid, gid, mode, err
	}
}

// TestReadV1SystemStatus checks that the version 1 system reader accepts a
// root-owned record and refuses one owned by another account, a symbolic link
// and a file with group write, naming the path and the condition and never the
// content.
func TestReadV1SystemStatus(t *testing.T) {
	const secret = "v1-status-secret-4c1d"

	t.Run("root-owned", func(t *testing.T) {
		path := writeStatusRecord(t, `{"pid":7,"version":"0.8.0","level":"system"}`)
		previous := fileOwner
		fileOwner = asOwner(0)
		t.Cleanup(func() { fileOwner = previous })
		st, err := ReadV1SystemStatus(path)
		if err != nil {
			t.Fatalf("ReadV1SystemStatus(root-owned) = %v, want nil", err)
		}
		if st.PID != 7 || st.Level != "system" {
			t.Errorf("ReadV1SystemStatus = %+v, want pid 7 level system", st)
		}
	})

	t.Run("owned by another account", func(t *testing.T) {
		path := writeStatusRecord(t, `{"pid":1,"version":"`+secret+`"}`)
		previous := fileOwner
		fileOwner = asOwner(4242)
		t.Cleanup(func() { fileOwner = previous })
		_, err := ReadV1SystemStatus(path)
		assertStatusErrorRefused(t, path, err, "owned by", secret)
	})

	t.Run("symbolic link", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "target.json")
		if err := os.WriteFile(target, []byte(`{"pid":1,"version":"`+secret+`"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, "relay-status.json")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		previous := fileOwner
		fileOwner = asOwner(0)
		t.Cleanup(func() { fileOwner = previous })
		_, err := ReadV1SystemStatus(link)
		assertStatusErrorRefused(t, link, err, "symbolic link", secret)
	})

	t.Run("writable by group", func(t *testing.T) {
		path := writeStatusRecord(t, `{"pid":1,"version":"`+secret+`"}`)
		if err := os.Chmod(path, 0o660); err != nil {
			t.Fatal(err)
		}
		previous := fileOwner
		fileOwner = asOwner(0)
		t.Cleanup(func() { fileOwner = previous })
		_, err := ReadV1SystemStatus(path)
		assertStatusErrorRefused(t, path, err, "write permission", secret)
	})
}
