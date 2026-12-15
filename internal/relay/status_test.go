package relay

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	relayserver "github.com/wangzw/peers/pkg/relay"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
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
	"relayed_connections", "throttled_connections", "users_digest", "config_digest", "memory",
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
	configData, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	configSum := sha256.Sum256(configData)
	wantConfigDigest := "sha256:" + hex.EncodeToString(configSum[:])
	if st.ConfigDigest != wantConfigDigest {
		t.Errorf("config_digest = %q, want %q", st.ConfigDigest, wantConfigDigest)
	}
	for _, secret := range []string{aliceKeyID, carolKeyID, relayusers.HashKey(aliceKey)} {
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
		"users_digest", "config_digest", "users_watch", "users_checked_at", "pending_restart",
		"obsolete_keys", "connections", "unauthenticated", "evictions",
		"registrations", "pending_dials", "relayed_connections",
		"max_relayed_connections", "throttled_connections",
		"relay_throttled_connections", "bytes_forwarded", "memory", "warnings", "usage",
	} {
		if _, ok := raw[key]; !ok {
			t.Errorf("the record has no %q field although it writes every field at zero", key)
		}
	}
	var memory map[string]json.RawMessage
	if err := json.Unmarshal(raw["memory"], &memory); err != nil {
		t.Fatalf("the memory field is not a JSON object: %v", err)
	}
	for _, member := range []string{"available", "source", "required", "share", "per_relayed_connection"} {
		if _, ok := memory[member]; !ok {
			t.Errorf("the memory object has no %q member", member)
		}
	}
	for _, key := range []string{"self_signed_not_after", "users_watch_failed_since", "users_error", "config_error"} {
		if _, ok := raw[key]; ok {
			t.Errorf("the record holds the conditional field %q although its condition does not hold", key)
		}
	}
	for _, key := range []string{"protocol_versions", "pending_restart", "obsolete_keys", "warnings", "usage"} {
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

// writeUsersFileCarolFirst writes the test users file with carol before alice,
// so a record that kept the file's order would list them unsorted.
func writeUsersFileCarolFirst(t *testing.T, dir string) string {
	t.Helper()
	body := fmt.Sprintf(`users:
  carol:
    disabled: true
    keys:
      - id: %s
        hash: "%s"
  alice:
    keys:
      - id: %s
        hash: "%s"
`, carolKeyID, relayusers.HashKey(carolKey), aliceKeyID, relayusers.HashKey(aliceKey))
	return writeRelayFile(t, dir, "relay-users.yaml", body)
}

// assertUsageUsers checks that usage lists exactly the named users in order.
func assertUsageUsers(t *testing.T, usage []UserUsage, want ...string) {
	t.Helper()
	got := make([]string, 0, len(usage))
	for _, u := range usage {
		got = append(got, u.User)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("usage users = %v, want %v", got, want)
	}
}

// TestStatusRecordUsage checks that the record lists every adopted relay user
// sorted by name, with the engine's counters or zeros for a user without them.
func TestStatusRecordUsage(t *testing.T) {
	nanos, ticks := statusTestClock(t)
	dir := t.TempDir()
	usersPath := writeUsersFileCarolFirst(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Logger: testRelayLog(new(bytes.Buffer))})

	first := readStatus(t, paths.StatusFile)
	assertUsageUsers(t, first.Usage, "alice", "carol")
	for _, u := range first.Usage {
		if u.Registrations != 0 || u.RelayedConnections != 0 || u.ControlConnections != 0 ||
			u.BytesSent != 0 || u.RelayedConnectionsOpened != 0 || u.Throttled != 0 || !u.Since.IsZero() {
			t.Errorf("usage for %s = %+v before any traffic, want zeros", u.User, u)
		}
	}

	client := newV2Client(t, run.addr, "off")
	pub, priv := testBrokerIdentity(t)
	expectRegistered(t, client.register(aliceKey, pub, priv))

	nanos.Add(int64(time.Second))
	ticks <- time.Unix(0, nanos.Load())
	waitFor(t, 5*time.Second, "alice's registration in the usage", func() bool {
		for _, u := range readStatusNoFail(paths.StatusFile).Usage {
			if u.User == "alice" {
				return u.Registrations == 1
			}
		}
		return false
	})

	st := readStatus(t, paths.StatusFile)
	assertUsageUsers(t, st.Usage, "alice", "carol")
	for _, u := range st.Usage {
		switch u.User {
		case "alice":
			if u.Registrations != 1 {
				t.Errorf("alice usage = %+v, want one registration", u)
			}
		case "carol":
			if u.Registrations != 0 || !u.Since.IsZero() {
				t.Errorf("carol usage = %+v, want zeros", u)
			}
		}
	}

	data, err := os.ReadFile(paths.StatusFile)
	if err != nil {
		t.Fatal(err)
	}
	rendezvous, err := relayaddr.ID(testCanonical, relayproto.Fingerprint(pub))
	if err != nil {
		t.Fatalf("derive the rendezvous id: %v", err)
	}
	for _, secret := range []string{
		aliceKey, aliceKeyID, carolKeyID,
		relayusers.HashKey(aliceKey), relayusers.HashKey(carolKey), rendezvous,
	} {
		if bytes.Contains(data, []byte(secret)) {
			t.Errorf("the status record contains %q", secret)
		}
	}
	run.stop(t)
}

// TestStatusUsageRecordJSON checks the usage record's field names, JSON types
// and the conditional fields it leaves out.
func TestStatusUsageRecordJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay-status.json")
	since := time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC)
	st := Status{PID: 1, Usage: []UserUsage{
		{
			User:                     "alice",
			Registrations:            1,
			RelayedConnections:       2,
			ControlConnections:       3,
			BytesSent:                163840,
			RelayedConnectionsOpened: 4,
			Throttled:                1500 * time.Millisecond,
			Since:                    since,
		},
		{User: "carol"},
	}}
	if err := writeStatusFile(path, st); err != nil {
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
	var usage []map[string]json.RawMessage
	if err := json.Unmarshal(raw["usage"], &usage); err != nil {
		t.Fatalf("usage is not an array of objects: %v", err)
	}
	if len(usage) != 2 {
		t.Fatalf("usage holds %d records, want 2", len(usage))
	}

	alice := usage[0]
	for _, key := range []string{
		"user", "registrations", "relayed_connections", "control_connections",
		"bytes_sent", "relayed_connections_opened", "throttled_ms", "since",
	} {
		if _, ok := alice[key]; !ok {
			t.Errorf("the usage record has no %q field", key)
		}
	}
	for _, key := range []string{"quota_used", "quota_resets_at"} {
		if _, ok := alice[key]; ok {
			t.Errorf("the usage record holds %q, which this release never sets", key)
		}
	}

	var user string
	if err := json.Unmarshal(alice["user"], &user); err != nil || user != "alice" {
		t.Errorf("user = %q (%v), want alice", user, err)
	}
	for key, want := range map[string]int64{
		"registrations": 1, "relayed_connections": 2, "control_connections": 3,
		"bytes_sent": 163840, "relayed_connections_opened": 4, "throttled_ms": 1500,
	} {
		var got int64
		if err := json.Unmarshal(alice[key], &got); err != nil {
			t.Errorf("%s is not an integer: %v", key, err)
		}
		if got != want {
			t.Errorf("%s = %d, want %d", key, got, want)
		}
	}
	var sinceText string
	if err := json.Unmarshal(alice["since"], &sinceText); err != nil {
		t.Errorf("since is not a string: %v", err)
	}
	if sinceText != "2026-12-05T10:15:00Z" {
		t.Errorf("since = %q, want 2026-12-05T10:15:00Z", sinceText)
	}

	carol := usage[1]
	if _, ok := carol["since"]; ok {
		t.Errorf("carol's usage holds since although the relay has not counted her")
	}
	for _, key := range []string{"quota_used", "quota_resets_at"} {
		if _, ok := carol[key]; ok {
			t.Errorf("carol's usage holds %q, which this release never sets", key)
		}
	}
}

// TestWriteStatusUsageQuota checks that a relay user with a quota writes the
// quota, quota_used and quota_resets_at fields, that a user without a quota
// writes none of them even with leftover quota counters, and that ReadStatus
// reads the three fields back.
func TestWriteStatusUsageQuota(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay-status.json")
	resets := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	st := Status{PID: 1, Usage: []UserUsage{
		{
			User:          "alice",
			BytesSent:     8192,
			Quota:         10485760,
			QuotaUsed:     2048,
			QuotaResetsAt: resets,
		},
		{
			User:          "bob",
			QuotaUsed:     5,
			QuotaResetsAt: resets,
		},
	}}
	if err := writeStatusFile(path, st); err != nil {
		t.Fatalf("writeStatusFile: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var raw struct {
		Usage []map[string]json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("the record is not a JSON object: %v", err)
	}
	if len(raw.Usage) != 2 {
		t.Fatalf("usage holds %d records, want 2", len(raw.Usage))
	}
	alice := raw.Usage[0]
	for key, want := range map[string]int64{
		"quota": 10485760, "quota_used": 2048,
	} {
		rawValue, ok := alice[key]
		if !ok {
			t.Fatalf("alice's usage record has no %q field", key)
		}
		var got int64
		if err := json.Unmarshal(rawValue, &got); err != nil {
			t.Fatalf("%s is not an integer: %v", key, err)
		}
		if got != want {
			t.Errorf("%s = %d, want %d", key, got, want)
		}
	}
	var resetsText string
	if err := json.Unmarshal(alice["quota_resets_at"], &resetsText); err != nil {
		t.Fatalf("quota_resets_at is not a string: %v", err)
	}
	if resetsText != "2027-01-01T00:00:00Z" {
		t.Errorf("quota_resets_at = %q, want 2027-01-01T00:00:00Z", resetsText)
	}
	bob := raw.Usage[1]
	for _, key := range []string{"quota", "quota_used", "quota_resets_at"} {
		if _, ok := bob[key]; ok {
			t.Errorf("bob's usage record holds %q although he has no quota", key)
		}
	}

	read, err := ReadStatus(path)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if len(read.Usage) != 2 {
		t.Fatalf("read usage holds %d records, want 2", len(read.Usage))
	}
	got := read.Usage[0]
	if got.Quota != 10485760 || got.QuotaUsed != 2048 || !got.QuotaResetsAt.Equal(resets) {
		t.Errorf("read alice = quota %d used %d resets %v, want 10485760, 2048, %v",
			got.Quota, got.QuotaUsed, got.QuotaResetsAt, resets)
	}
	if read.Usage[1].Quota != 0 || read.Usage[1].QuotaUsed != 0 || !read.Usage[1].QuotaResetsAt.IsZero() {
		t.Errorf("read bob = %+v, want no quota fields", read.Usage[1])
	}
}

// statusFixedClock is a relayserver.Clock fixed at one time for the status
// record tests.
type statusFixedClock struct{ now time.Time }

func (c statusFixedClock) Now() time.Time { return c.now }
func (c statusFixedClock) NewTimer(d time.Duration) relayserver.Timer {
	return statusFixedTimer{timer: time.NewTimer(d)}
}

type statusFixedTimer struct{ timer *time.Timer }

func (t statusFixedTimer) C() <-chan time.Time { return t.timer.C }
func (t statusFixedTimer) Stop() bool          { return t.timer.Stop() }

// TestStatusWriterUsageQuota checks that the status writer carries the
// engine's quota limit and reset time for a user with a quota and none for a
// user without one, using the engine clock for an idle user even when the
// status record's own time is later.
func TestStatusWriterUsageQuota(t *testing.T) {
	file := &relayusers.File{Users: []relayusers.User{{Name: "alice"}, {Name: "bob"}, {Name: "carol"}}}
	cfg := loadRelayConfig(t, `limits:
  quota: 10485760
  quota_period: day
user_limits:
  bob:
    quota: 0
`)
	prog := &program{mode: relayserver.ModeOff, loggedWarnings: make(map[string]string)}
	prog.setUsers(file)
	prog.cfg.Store(&cfg)
	store := usageSnapshotStore{snapshot: relayserver.UsageSnapshot{Users: map[string]relayserver.UserUsage{
		"alice": {Since: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), BytesSent: 4096},
		"bob":   {Since: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), BytesSent: 7},
	}}}
	engineCfg := cfg.engineConfig(nil)
	engineCfg.Address = "relay.example.test:17444"
	engineCfg.Mode = relayserver.ModeOff
	engineNow := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	srv, err := relayserver.New(engineCfg, relayserver.Deps{
		Users:        newRelayUserSource(file),
		Limits:       configLimitSource{cfg: &prog.cfg},
		Usage:        store,
		DialerTagKey: [32]byte{1},
		Clock:        statusFixedClock{now: engineNow},
	})
	if err != nil {
		t.Fatalf("relayserver.New: %v", err)
	}
	w := &statusWriter{srv: srv, prog: prog, version: "test", level: "user", log: testRelayLog(new(bytes.Buffer))}
	// The status record's own time is a day later than the engine clock; the
	// quota reset time must still follow the engine clock.
	st := w.snapshot(time.Date(2026, 12, 6, 10, 15, 0, 0, time.UTC))
	if len(st.Usage) != 3 {
		t.Fatalf("usage holds %d records, want 3", len(st.Usage))
	}
	resets := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	alice := st.Usage[0]
	if alice.User != "alice" || alice.Quota != 10485760 || !alice.QuotaResetsAt.Equal(resets) {
		t.Errorf("alice's usage = %+v, want quota 10485760 resets %v", alice, resets)
	}
	bob := st.Usage[1]
	if bob.User != "bob" || bob.Quota != 0 || bob.QuotaUsed != 0 || !bob.QuotaResetsAt.IsZero() {
		t.Errorf("bob's usage = %+v, want no quota fields for an explicit zero override", bob)
	}
	// An idle user with the global quota carries its quota and reset time too.
	carol := st.Usage[2]
	if carol.User != "carol" || carol.Quota != 10485760 || carol.QuotaUsed != 0 ||
		!carol.QuotaResetsAt.Equal(resets) {
		t.Errorf("carol's usage = %+v, want quota 10485760 used 0 resets %v", carol, resets)
	}
}

// TestReadStatusUsage checks that ReadStatus reads the usage field and that a
// record without it reads as no usage.
func TestReadStatusUsage(t *testing.T) {
	body := `{"pid":1,"usage":[{"user":"alice","registrations":1,` +
		`"relayed_connections":2,"control_connections":3,"bytes_sent":163840,` +
		`"relayed_connections_opened":4,"throttled_ms":1500,` +
		`"since":"2026-12-05T10:15:00Z"}]}`
	st := readStatus(t, writeStatusRecord(t, body))
	if len(st.Usage) != 1 {
		t.Fatalf("usage holds %d records, want 1", len(st.Usage))
	}
	u := st.Usage[0]
	if u.User != "alice" || u.Registrations != 1 || u.RelayedConnections != 2 ||
		u.ControlConnections != 3 || u.BytesSent != 163840 ||
		u.RelayedConnectionsOpened != 4 || u.Throttled != 1500*time.Millisecond {
		t.Errorf("usage record = %+v, want alice's counters", u)
	}
	if want := time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC); !u.Since.Equal(want) {
		t.Errorf("since = %v, want %v", u.Since, want)
	}

	if got := readStatus(t, writeStatusRecord(t, `{"pid":1}`)).Usage; len(got) != 0 {
		t.Errorf("a record without usage reads %v, want no usage", got)
	}
}

// TestReadStatusMemory checks that ReadStatus reads the memory object and that
// a record without it reads as zero.
func TestReadStatusMemory(t *testing.T) {
	body := `{"pid":1,"memory":{"available":335544320,"source":"cgroup",` +
		`"required":192937984,"share":50,"per_relayed_connection":245760}}`
	st := readStatus(t, writeStatusRecord(t, body))
	want := Memory{Available: 335544320, Source: "cgroup", Required: 192937984, Share: 50, PerRelayedConnection: 245760}
	if st.Memory != want {
		t.Errorf("memory = %+v, want %+v", st.Memory, want)
	}

	if got := readStatus(t, writeStatusRecord(t, `{"pid":1}`)).Memory; got != (Memory{}) {
		t.Errorf("a record without memory reads %+v, want zero", got)
	}
}

// TestStatusUsageWriteCadence checks that only a held count of a usage record
// counts as a change, while its byte and time counters alone do not.
func TestStatusUsageWriteCadence(t *testing.T) {
	base := Status{PID: 1, Usage: []UserUsage{{User: "alice", Registrations: 1, BytesSent: 100}}}
	changedCounters := Status{PID: 1, Usage: []UserUsage{{
		User: "alice", Registrations: 1, BytesSent: 200,
		RelayedConnectionsOpened: 5, Throttled: time.Second,
	}}}
	if !base.sameExceptUpdated(changedCounters) {
		t.Errorf("a change of bytes and time counters alone counts as a change, want no write")
	}

	for name, mutate := range map[string]func(*UserUsage){
		"registrations":       func(u *UserUsage) { u.Registrations = 2 },
		"relayed connections": func(u *UserUsage) { u.RelayedConnections = 1 },
		"control connections": func(u *UserUsage) { u.ControlConnections = 1 },
	} {
		other := Status{PID: 1, Usage: []UserUsage{{User: "alice", Registrations: 1, BytesSent: 100}}}
		mutate(&other.Usage[0])
		if base.sameExceptUpdated(other) {
			t.Errorf("a change of %s counts as no change, want a write", name)
		}
	}

	added := Status{PID: 1, Usage: []UserUsage{
		{User: "alice", Registrations: 1, BytesSent: 100},
		{User: "carol"},
	}}
	if base.sameExceptUpdated(added) {
		t.Errorf("a change of the listed users counts as no change, want a write")
	}
}

// TestUsageRecordsScopeAndOrder checks that the usage listing holds every
// adopted user in name order, fills zeros for a user the engine does not hold
// and leaves out a user the adopted file does not name.
func TestUsageRecordsScopeAndOrder(t *testing.T) {
	file := &relayusers.File{Users: []relayusers.User{{Name: "carol"}, {Name: "alice"}}}
	engine := []relayserver.UsageRecord{
		{User: "alice", Registrations: 3, BytesSent: 163840},
		{User: "zoe", BytesSent: 7},
	}
	got := usageRecords(file, engine)
	if len(got) != 2 {
		t.Fatalf("usage holds %d records, want 2 (zoe is not in the adopted file)", len(got))
	}
	if got[0].User != "alice" || got[0].Registrations != 3 || got[0].BytesSent != 163840 {
		t.Errorf("usage[0] = %+v, want alice's engine counters", got[0])
	}
	if got[1].User != "carol" || got[1].Registrations != 0 || got[1].BytesSent != 0 {
		t.Errorf("usage[1] = %+v, want carol with zeros", got[1])
	}
}

// usageSnapshotStore is a UsageStore that loads one snapshot and drops saves.
type usageSnapshotStore struct{ snapshot relayserver.UsageSnapshot }

func (s usageSnapshotStore) Load() (relayserver.UsageSnapshot, error) { return s.snapshot, nil }
func (s usageSnapshotStore) Save(relayserver.UsageSnapshot) error     { return nil }

// TestStatusWriterUsageDropsUnadoptedUsers checks that the writer's record
// leaves out an engine usage record for a user the adopted users file does not
// name.
func TestStatusWriterUsageDropsUnadoptedUsers(t *testing.T) {
	file := &relayusers.File{Users: []relayusers.User{{Name: "carol"}, {Name: "alice"}}}
	prog := &program{loggedWarnings: make(map[string]string)}
	prog.setUsers(file)
	store := usageSnapshotStore{snapshot: relayserver.UsageSnapshot{Users: map[string]relayserver.UserUsage{
		"alice": {BytesSent: 163840},
		"zoe":   {BytesSent: 7},
	}}}
	cfg := relayserver.DefaultConfig()
	cfg.Address = testCanonical
	cfg.Mode = relayserver.ModeOff
	srv, err := relayserver.New(cfg, relayserver.Deps{
		Users:        newRelayUserSource(file),
		Limits:       configLimitSource{cfg: &prog.cfg},
		Usage:        store,
		DialerTagKey: [32]byte{1},
	})
	if err != nil {
		t.Fatalf("relayserver.New: %v", err)
	}
	w := &statusWriter{srv: srv, prog: prog, version: "test", level: "user", log: testRelayLog(new(bytes.Buffer))}

	st := w.snapshot(time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC))
	if len(st.Usage) != 2 {
		t.Fatalf("usage holds %d records, want 2 (zoe is not in the adopted file): %+v", len(st.Usage), st.Usage)
	}
	if st.Usage[0].User != "alice" || st.Usage[0].BytesSent != 163840 {
		t.Errorf("usage[0] = %+v, want alice's engine counters", st.Usage[0])
	}
	if st.Usage[1].User != "carol" || st.Usage[1].BytesSent != 0 {
		t.Errorf("usage[1] = %+v, want carol with zeros", st.Usage[1])
	}
}

// assertUsageRefused checks that ReadUsage refuses path, naming the path and
// condition and never quoting the file's content.
func assertUsageRefused(t *testing.T, path, condition, content string) {
	t.Helper()
	_, err := ReadUsage(LevelUser, path)
	assertUsageErrorRefused(t, path, err, condition, content)
}

// assertUsageErrorRefused checks a refusal error names the path and condition
// and never quotes the file's content.
func assertUsageErrorRefused(t *testing.T, path string, err error, condition, content string) {
	t.Helper()
	if err == nil {
		t.Fatalf("ReadUsage(%s) = nil error, want a refusal naming %q", path, condition)
	}
	msg := err.Error()
	if !strings.Contains(msg, path) {
		t.Errorf("the refusal does not name the path: %q", msg)
	}
	if !strings.Contains(msg, condition) {
		t.Errorf("the refusal does not name %q: %q", condition, msg)
	}
	if content != "" && strings.Contains(msg, content) {
		t.Errorf("the refusal quotes the file's content: %q", msg)
	}
}

// TestReadUsage checks the reader of the saved usage file: it returns the
// persisted counters and no held counts, reports a missing file as fs.ErrNotExist
// and refuses a file that does not decode with its reason.
func TestReadUsage(t *testing.T) {
	t.Run("reads a saved usage file", func(t *testing.T) {
		dir := t.TempDir()
		usageSaveSnapshot(t, dir, usageExpectedSample())
		got, err := ReadUsage(LevelUser, filepath.Join(dir, usageName))
		if err != nil {
			t.Fatalf("ReadUsage: %v", err)
		}
		if want := time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC); !got.SavedAt.Equal(want) {
			t.Errorf("SavedAt = %v, want %v", got.SavedAt, want)
		}
		alice, ok := got.Users["alice"]
		if !ok {
			t.Fatalf("Users = %+v, want an alice entry", got.Users)
		}
		since := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)
		if alice.User != "alice" || alice.BytesSent != 123456789 ||
			alice.RelayedConnectionsOpened != 37 || alice.Throttled != 5120*time.Millisecond ||
			!alice.Since.Equal(since) || alice.QuotaUsed != 2345678 {
			t.Errorf("alice = %+v, want the persisted counters", alice)
		}
		if alice.Registrations != 0 || alice.RelayedConnections != 0 || alice.ControlConnections != 0 {
			t.Errorf("alice holds %d/%d/%d, want the held counts zero",
				alice.Registrations, alice.RelayedConnections, alice.ControlConnections)
		}
	})

	t.Run("missing file", func(t *testing.T) {
		_, err := ReadUsage(LevelUser, filepath.Join(t.TempDir(), usageName))
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("ReadUsage(missing) = %v, want fs.ErrNotExist", err)
		}
	})

	t.Run("does not parse", func(t *testing.T) {
		dir := t.TempDir()
		const secret = "usage-secret-content-5a1d"
		usageWrite(t, dir, usageName, `{"format":1,"users":{"alice":{"bytes_sent":`+secret+`}}}`)
		assertUsageRefused(t, filepath.Join(dir, usageName), "does not parse", secret)
	})

	t.Run("format other than 1", func(t *testing.T) {
		dir := t.TempDir()
		usageWrite(t, dir, usageName, `{"format":2}`)
		assertUsageRefused(t, filepath.Join(dir, usageName), "format other than 1", "")
	})

	t.Run("negative counter", func(t *testing.T) {
		dir := t.TempDir()
		usageWrite(t, dir, usageName, `{"format":1,"users":{"alice":{"bytes_sent":-1}}}`)
		assertUsageRefused(t, filepath.Join(dir, usageName), "negative counter", "")
	})
}

// TestReadUsageRefusesUnsafeFiles checks that ReadUsage shares the status
// record reader's checked open: it refuses a symbolic link, a FIFO, a file
// owned by another account, one writable by group or others, and one over
// 16 MiB.
func TestReadUsageRefusesUnsafeFiles(t *testing.T) {
	const secret = "usage-secret-content-8e3b"
	good := `{"format":1,"saved_at":"2026-12-05T10:15:00Z","users":{"` + secret + `":{"bytes_sent":1}}}`

	t.Run("symbolic link", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "target.json")
		if err := os.WriteFile(target, []byte(good), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, usageName)
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		assertUsageRefused(t, link, "symbolic link", secret)
	})

	t.Run("fifo", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), usageName)
		if err := syscall.Mkfifo(path, 0o600); err != nil {
			t.Skipf("cannot create a FIFO: %v", err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := ReadUsage(LevelUser, path)
			done <- err
		}()
		select {
		case err := <-done:
			assertUsageErrorRefused(t, path, err, "regular file", "")
		case <-time.After(2 * time.Second):
			t.Fatal("ReadUsage blocked on a FIFO instead of refusing it")
		}
	})

	t.Run("owned by another account", func(t *testing.T) {
		dir := t.TempDir()
		usageWrite(t, dir, usageName, good)
		previous := fileOwner
		fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
			uid, gid, mode, err := statOwner(info)
			if err != nil {
				return 0, 0, 0, err
			}
			return uid + 1, gid, mode, nil
		}
		t.Cleanup(func() { fileOwner = previous })
		assertUsageRefused(t, filepath.Join(dir, usageName), "owned by", secret)
	})

	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{"writable by group", 0o660},
		{"writable by others", 0o602},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			usageWrite(t, dir, usageName, good)
			path := filepath.Join(dir, usageName)
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			assertUsageRefused(t, path, "write permission", secret)
		})
	}

	t.Run("over 16 MiB", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, usageName)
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
		assertUsageRefused(t, path, "at most", "")
	})
}

// TestUsageForListing checks where the user listing reads each relay user's
// usage from: the status record of a live relay, the usage file when no relay
// runs, and the reader's refusal when either cannot be read.
func TestUsageForListing(t *testing.T) {
	t.Run("live relay reads the status record", func(t *testing.T) {
		dir := t.TempDir()
		statusPath := filepath.Join(dir, "relay-status.json")
		if err := writeStatusFile(statusPath, Status{PID: os.Getpid(), Usage: []UserUsage{
			{User: "alice", Registrations: 2, RelayedConnections: 1, BytesSent: 4096},
		}}); err != nil {
			t.Fatalf("writeStatusFile: %v", err)
		}
		dataDir := filepath.Join(dir, "data")
		if err := os.MkdirAll(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		usageSaveSnapshot(t, dataDir, relayserver.UsageSnapshot{
			SavedAt: time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC),
			Users:   map[string]relayserver.UserUsage{"bob": {BytesSent: 7}},
		})

		got := UsageForListing(Paths{StatusFile: statusPath, DataDir: dataDir})
		if !got.Running || got.Unavailable != "" || !got.SavedAt.IsZero() || got.NoneSaved {
			t.Fatalf("listing = %+v, want a running relay", got)
		}
		alice, ok := got.Users["alice"]
		if !ok || alice.Registrations != 2 || alice.RelayedConnections != 1 || alice.BytesSent != 4096 {
			t.Errorf("alice = %+v (present %t), want the record's counters", alice, ok)
		}
		if _, ok := got.Users["bob"]; ok {
			t.Errorf("listing = %+v, want the usage file's bob left out while the relay runs", got.Users)
		}
	})

	t.Run("dead relay reads the usage file", func(t *testing.T) {
		dir := t.TempDir()
		statusPath := filepath.Join(dir, "relay-status.json")
		if err := writeStatusFile(statusPath, Status{PID: 0, Usage: []UserUsage{{User: "alice", Registrations: 9}}}); err != nil {
			t.Fatalf("writeStatusFile: %v", err)
		}
		dataDir := filepath.Join(dir, "data")
		if err := os.MkdirAll(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		savedAt := time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC)
		usageSaveSnapshot(t, dataDir, relayserver.UsageSnapshot{
			SavedAt: savedAt,
			Users:   map[string]relayserver.UserUsage{"alice": {BytesSent: 245760}},
		})

		got := UsageForListing(Paths{StatusFile: statusPath, DataDir: dataDir})
		if got.Running || got.Unavailable != "" || got.NoneSaved {
			t.Fatalf("listing = %+v, want the usage file of a stopped relay", got)
		}
		if !got.SavedAt.Equal(savedAt) {
			t.Errorf("SavedAt = %v, want %v", got.SavedAt, savedAt)
		}
		if alice := got.Users["alice"]; alice.BytesSent != 245760 {
			t.Errorf("alice = %+v, want the usage file's counters, not the record's", alice)
		}
	})

	t.Run("missing record reads the usage file", func(t *testing.T) {
		dir := t.TempDir()
		dataDir := filepath.Join(dir, "data")
		if err := os.MkdirAll(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		usageSaveSnapshot(t, dataDir, relayserver.UsageSnapshot{
			Users: map[string]relayserver.UserUsage{"alice": {BytesSent: 163840}},
		})

		got := UsageForListing(Paths{StatusFile: filepath.Join(dir, "absent.json"), DataDir: dataDir})
		if got.Running || got.NoneSaved || got.Unavailable != "" {
			t.Fatalf("listing = %+v, want the usage file", got)
		}
		if alice := got.Users["alice"]; alice.BytesSent != 163840 {
			t.Errorf("alice = %+v, want the usage file's counters", alice)
		}
	})

	t.Run("no usage saved", func(t *testing.T) {
		dir := t.TempDir()
		got := UsageForListing(Paths{StatusFile: filepath.Join(dir, "absent.json"), DataDir: filepath.Join(dir, "absent")})
		if got.Running || !got.NoneSaved || got.Unavailable != "" || len(got.Users) != 0 {
			t.Fatalf("listing = %+v, want NoneSaved", got)
		}
	})

	t.Run("unreadable record does not fall back", func(t *testing.T) {
		dir := t.TempDir()
		statusPath := filepath.Join(dir, "relay-status.json")
		if err := os.WriteFile(statusPath, []byte("not a record"), 0o600); err != nil {
			t.Fatal(err)
		}
		dataDir := filepath.Join(dir, "data")
		if err := os.MkdirAll(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		usageSaveSnapshot(t, dataDir, relayserver.UsageSnapshot{
			Users: map[string]relayserver.UserUsage{"alice": {BytesSent: 1}},
		})

		got := UsageForListing(Paths{StatusFile: statusPath, DataDir: dataDir})
		if got.Unavailable == "" || !strings.Contains(got.Unavailable, statusPath) ||
			!strings.Contains(got.Unavailable, "not a valid status record") {
			t.Fatalf("listing = %+v, want the record's refusal", got)
		}
		if got.Running || len(got.Users) != 0 {
			t.Errorf("listing = %+v, want no fallback to the usage file", got)
		}
	})

	t.Run("unreadable usage file", func(t *testing.T) {
		dir := t.TempDir()
		dataDir := filepath.Join(dir, "data")
		if err := os.MkdirAll(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		usageWrite(t, dataDir, usageName, "not JSON")

		got := UsageForListing(Paths{StatusFile: filepath.Join(dir, "absent.json"), DataDir: dataDir})
		path := filepath.Join(dataDir, usageName)
		if got.Unavailable == "" || !strings.Contains(got.Unavailable, path) ||
			!strings.Contains(got.Unavailable, "does not parse") {
			t.Fatalf("listing = %+v, want the usage file's refusal", got)
		}
		if got.Running || got.NoneSaved || len(got.Users) != 0 {
			t.Errorf("listing = %+v, want no users", got)
		}
	})
}

// TestUsageRecordOwner checks that a system-level relay's usage file must
// belong to the relay account wherever relay.data_dir places it, and a
// user-level one to the account reading it, even at the system path.
func TestUsageRecordOwner(t *testing.T) {
	previousLookup := lookupRelayAccountRule
	lookupRelayAccountRule = func() (uint32, uint32, error) { return 997, 998, nil }
	t.Cleanup(func() { lookupRelayAccountRule = previousLookup })

	user, _ := Account()
	uid, text, err := usageRecordOwner(LevelSystem, "/srv/relay-data/usage.json")
	if err != nil || uid != 997 || text != "the relay account "+user {
		t.Errorf("usageRecordOwner(system) = (%d, %q, %v), want the relay account %s", uid, text, err, user)
	}
	uid, _, err = usageRecordOwner(LevelUser, "/var/lib/peers-relay/usage.json")
	if err != nil || uid != uint32(os.Geteuid()) {
		t.Errorf("usageRecordOwner(user) = (%d, %v), want the reading account", uid, err)
	}

	t.Run("refuses a system record owned by another account", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "usage.json")
		if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		previousOwner := fileOwner
		fileOwner = asOwner(uint32(os.Geteuid()) + 1)
		t.Cleanup(func() { fileOwner = previousOwner })
		previous := usageRecordOwner
		usageRecordOwner = func(Level, string) (uint32, string, error) {
			return uint32(os.Geteuid()), "the relay account peers-relay", nil
		}
		t.Cleanup(func() { usageRecordOwner = previous })

		_, err := readCheckedFile(LevelSystem, path, "usage file", 1<<20)
		if err == nil || !strings.Contains(err.Error(), "the relay account peers-relay") {
			t.Fatalf("readCheckedFile = %v, want a refusal naming the relay account", err)
		}
	})

	t.Run("reads a record owned by another account through the owner rule", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "usage.json")
		if err := os.WriteFile(path, []byte("{\"format\":1}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		other := uint32(os.Geteuid()) + 1
		previousOwner := fileOwner
		fileOwner = asOwner(other)
		t.Cleanup(func() { fileOwner = previousOwner })
		previous := usageRecordOwner
		usageRecordOwner = func(Level, string) (uint32, string, error) {
			return other, "the relay account peers-relay", nil
		}
		t.Cleanup(func() { usageRecordOwner = previous })

		if _, err := ReadUsage(LevelSystem, path); err != nil {
			t.Fatalf("ReadUsage = %v, want the owner rule's account to read it", err)
		}
	})
}

// TestUsageForListingNamedDataDir checks that a stopped relay's usage is read
// from the directory relay.data_dir names, that an unreadable configuration is
// reported as Unavailable, and that a system-level usage file must belong to
// the relay account wherever the directory lies.
func TestUsageForListingNamedDataDir(t *testing.T) {
	savedAt := time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC)

	t.Run("reads the named directory", func(t *testing.T) {
		dir := t.TempDir()
		named := filepath.Join(dir, "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		usageSaveSnapshot(t, named, relayserver.UsageSnapshot{
			SavedAt: savedAt,
			Users:   map[string]relayserver.UserUsage{"alice": {BytesSent: 42}},
		})
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  data_dir: "+named+"\n")
		paths := Paths{
			Level:      LevelUser,
			StatusFile: filepath.Join(dir, "absent.json"),
			ConfigFile: configPath,
			DataDir:    filepath.Join(dir, "default"),
		}
		got := UsageForListing(paths)
		if got.Unavailable != "" || got.NoneSaved || !got.SavedAt.Equal(savedAt) {
			t.Fatalf("listing = %+v, want the named directory's usage", got)
		}
		if alice := got.Users["alice"]; alice.BytesSent != 42 {
			t.Errorf("alice = %+v, want the named directory's counters", alice)
		}
	})

	t.Run("reports an unreadable configuration", func(t *testing.T) {
		dir := t.TempDir()
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  data_dir: relative\n")
		got := UsageForListing(Paths{
			Level:      LevelUser,
			StatusFile: filepath.Join(dir, "absent.json"),
			ConfigFile: configPath,
			DataDir:    filepath.Join(dir, "default"),
		})
		if got.Unavailable == "" || !strings.Contains(got.Unavailable, "relay.data_dir") {
			t.Fatalf("listing = %+v, want Unavailable naming relay.data_dir", got)
		}
		if got.Running || got.NoneSaved || len(got.Users) != 0 {
			t.Errorf("listing = %+v, want no users and no fallback", got)
		}
	})

	t.Run("system level applies the relay account rule to a named directory", func(t *testing.T) {
		const relayUID = 997
		previousLookup := lookupRelayAccountRule
		lookupRelayAccountRule = func() (uint32, uint32, error) { return relayUID, 998, nil }
		t.Cleanup(func() { lookupRelayAccountRule = previousLookup })

		dir := t.TempDir()
		named := filepath.Join(dir, "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		usageSaveSnapshot(t, named, relayserver.UsageSnapshot{
			SavedAt: savedAt,
			Users:   map[string]relayserver.UserUsage{"alice": {BytesSent: 42}},
		})
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  data_dir: "+named+"\n")
		previousOwner := fileOwner
		fileOwner = asOwner(relayUID)
		t.Cleanup(func() { fileOwner = previousOwner })

		got := UsageForListing(Paths{
			Level:      LevelSystem,
			StatusFile: filepath.Join(dir, "absent.json"),
			ConfigFile: configPath,
			DataDir:    "/var/lib/peers-relay",
		})
		if got.Unavailable != "" || got.NoneSaved {
			t.Fatalf("listing = %+v, want the relay account's usage file read", got)
		}
		if alice := got.Users["alice"]; alice.BytesSent != 42 {
			t.Errorf("alice = %+v, want the named directory's counters", alice)
		}
	})
}
