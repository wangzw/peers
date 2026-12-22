package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/accountdb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

type nameOwnerTest struct {
	b     *Broker
	clock *fakeClock
	logs  *syncBuffer
	cfg   *fakeConfig
}

type nameOwnerConfig struct {
	*fakeConfig
	stateDir string
}

func (c nameOwnerConfig) Paths() config.PathSet {
	p := c.fakeConfig.Paths()
	p.StateDir = c.stateDir
	return p
}

func newNameOwnerTest(t *testing.T, dataDir string) *nameOwnerTest {
	t.Helper()
	return newNameOwnerTestAt(t, dataDir, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
}

func newNameOwnerTestAt(t *testing.T, dataDir string, now time.Time) *nameOwnerTest {
	t.Helper()
	clock := newFakeClock(now)
	logs := &syncBuffer{}
	level := new(slog.LevelVar)
	level.Set(slog.LevelDebug)
	cfg := newFakeConfig(t.TempDir())
	b, err := New(Deps{
		Config: nameOwnerConfig{fakeConfig: cfg, stateDir: dataDir},
		Topics: newFakeTopics(),
		Clock:  clock,
		Logger: runlog.NewLogger(logs, level),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(b.Stop)
	return &nameOwnerTest{b: b, clock: clock, logs: logs, cfg: cfg}
}

// addNameOwnerAgent adds an agent to b's table. Callers must hold Broker.mu.
func addNameOwnerAgent(b *Broker, name string, uid uint32, seq uint64) AgentID {
	id := AgentID(fmt.Sprintf("%064x", seq+1))
	b.agents[id] = &agent{
		id:         id,
		name:       name,
		caller:     Caller{UID: uid},
		accountKey: uid,
		seq:        seq,
		public:     make(map[string]string),
	}
	return id
}

func removeNameOwnerAgent(b *Broker, id AgentID) {
	b.mu.Lock()
	a := b.agents[id]
	if a == nil {
		b.mu.Unlock()
		return
	}
	stops := b.unregisterLocked(a)
	b.unlockAndNotify(stops)
}

func recordNameOwner(b *Broker, name string, uid uint32) {
	recordNameOwnerKey(b, name, uid, uid)
}

func recordNameOwnerKey(b *Broker, name string, uid, key uint32) {
	b.mu.Lock()
	b.recordNameOwnerLocked(name, uid, key, b.deps.Clock.Now())
	b.mu.Unlock()
}

func seedNameOwner(b *Broker, name string, uid uint32, at time.Time) {
	seedNameOwnerKey(b, name, uid, uid, at)
}

func seedNameOwnerKey(b *Broker, name string, uid, key uint32, at time.Time) {
	b.mu.Lock()
	b.nameOwners.records[name] = nameOwnerRecord{uid: uid, key: key, lastHeld: at}
	b.markNameOwnersDirtyLocked()
	b.mu.Unlock()
}

func nameOwnerEntry(b *Broker, name string) (uid uint32, lastHeld time.Time, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.nameOwners.records[name]
	return rec.uid, rec.lastHeld, ok
}

func nameOwnerKey(b *Broker, name string) (key uint32, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.nameOwners.records[name]
	return rec.key, ok
}

func (tb *testBroker) nameOwnerEntry(t *testing.T, name string) (uid uint32, lastHeld time.Time, ok bool) {
	t.Helper()
	return nameOwnerEntry(tb.b, name)
}

// TestNameOwnerKeepsFirstAccount checks that a second account registering a name
// after the owner left does not take it over.
func TestNameOwnerKeepsFirstAccount(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b
	start := nb.clock.Now()

	b.mu.Lock()
	first := addNameOwnerAgent(b, "worker", 1001, 1)
	b.mu.Unlock()
	recordNameOwner(b, "worker", 1001)

	removeNameOwnerAgent(b, first)

	b.mu.Lock()
	addNameOwnerAgent(b, "worker", 1002, 2)
	b.mu.Unlock()
	recordNameOwner(b, "worker", 1002)

	uid, lastHeld, ok := nameOwnerEntry(b, "worker")
	if !ok || uid != 1001 {
		t.Fatalf("owner = %d (present %v), want 1001", uid, ok)
	}
	if !lastHeld.Equal(start) {
		t.Fatalf("last_held = %s, want the moment the first owner left (%s)", lastHeld, start)
	}
}

// TestNameOwnerExpiresAfterSevenDays checks the exact boundary: one second
// short of seven days the first account still owns the name, and at seven days
// a query hands it to the account that holds it now.
func TestNameOwnerExpiresAfterSevenDays(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b

	b.mu.Lock()
	first := addNameOwnerAgent(b, "worker", 1001, 1)
	b.mu.Unlock()
	recordNameOwner(b, "worker", 1001)
	removeNameOwnerAgent(b, first)

	b.mu.Lock()
	addNameOwnerAgent(b, "worker", 1002, 2)
	b.mu.Unlock()
	recordNameOwner(b, "worker", 1002)

	// The boundary is spelled out rather than taken from the constant, so a
	// change to the retention itself fails this test.
	const sevenDays = 7 * 24 * time.Hour
	nb.clock.Advance(sevenDays - time.Second)
	b.mu.Lock()
	uid, ok := b.nameOwnerOfLocked("worker", nb.clock.Now())
	b.mu.Unlock()
	if !ok || uid != 1001 {
		t.Fatalf("owner one second before the retention ended = %d (present %v), want 1001", uid, ok)
	}

	nb.clock.Advance(time.Second)
	b.mu.Lock()
	uid, ok = b.nameOwnerOfLocked("worker", nb.clock.Now())
	b.mu.Unlock()
	if !ok || uid != 1002 {
		t.Fatalf("owner at the retention boundary = %d (present %v), want 1002", uid, ok)
	}
}

// TestNameOwnerScanExpiresIdleEntry checks the hourly sweep removes an entry
// nobody holds.
func TestNameOwnerScanExpiresIdleEntry(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b

	b.mu.Lock()
	first := addNameOwnerAgent(b, "worker", 1001, 1)
	b.mu.Unlock()
	recordNameOwner(b, "worker", 1001)
	removeNameOwnerAgent(b, first)

	nb.clock.Advance(nameOwnerRetention)

	if _, _, ok := nameOwnerEntry(b, "worker"); ok {
		t.Fatal("the sweep left an idle entry past the retention period")
	}
}

// TestNameOwnerScanExpiresEndedSessionEntries checks the hourly scan's exact
// seven-day boundary for ended session entries: one that ended exactly seven
// days before the scan is removed and one that ended a second later is kept.
func TestNameOwnerScanExpiresEndedSessionEntries(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b
	start := nb.clock.Now()
	scanAt := start.Add(time.Hour)
	expiredEndedAt := scanAt.Add(-sessionEntryLifetime)
	keptEndedAt := expiredEndedAt.Add(time.Second)

	expiredKey := sessionKey{pid: 10, startedAtMs: 100, sessionID: "expired"}
	keptKey := sessionKey{pid: 11, startedAtMs: 110, sessionID: "kept"}

	b.mu.Lock()
	b.sessions.insertMemoryLocked(1001, expiredKey, "expired", []sessionTopic{{name: "repo"}}, expiredEndedAt, expiredEndedAt)
	b.sessions.insertMemoryLocked(1001, keptKey, "kept", []sessionTopic{{name: "repo"}}, keptEndedAt, keptEndedAt)
	b.mu.Unlock()

	nb.clock.Advance(time.Hour)

	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.sessions.byKey[sessionTableKey{uid: 1001, key: expiredKey}]; ok {
		t.Fatal("the hourly scan left an ended session entry that ended exactly seven days before it")
	}
	if _, ok := b.sessions.byKey[sessionTableKey{uid: 1001, key: keptKey}]; !ok {
		t.Fatal("the hourly scan removed an ended session entry that ended a second after the seven-day boundary")
	}
}

// TestNameOwnerHeldEntryDoesNotExpire checks that an entry an account still
// holds survives the sweep no matter how long the account keeps it.
func TestNameOwnerHeldEntryDoesNotExpire(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b

	b.mu.Lock()
	addNameOwnerAgent(b, "worker", 1001, 1)
	b.mu.Unlock()
	recordNameOwner(b, "worker", 1001)

	nb.clock.Advance(2 * nameOwnerRetention)

	uid, _, ok := nameOwnerEntry(b, "worker")
	if !ok || uid != 1001 {
		t.Fatalf("owner of a held entry = %d (present %v), want 1001", uid, ok)
	}
}

// TestNameOwnerLimitEvictsOldestIdle covers the eviction order and the rule
// that a held entry is never evicted.
func TestNameOwnerLimitEvictsOldestIdle(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b
	start := nb.clock.Now()
	b.mu.Lock()
	b.nameOwners.limit = 3
	b.mu.Unlock()

	seedNameOwner(b, "e1", 1001, start)
	seedNameOwner(b, "e2", 1001, start.Add(time.Second))
	seedNameOwner(b, "e3", 1001, start.Add(2*time.Second))

	b.mu.Lock()
	addNameOwnerAgent(b, "new", 1001, 1)
	b.mu.Unlock()
	recordNameOwner(b, "new", 1001)

	if _, _, ok := nameOwnerEntry(b, "e1"); ok {
		t.Fatal("the oldest idle entry was not evicted")
	}
	for _, name := range []string{"e2", "e3", "new"} {
		if _, _, ok := nameOwnerEntry(b, name); !ok {
			t.Fatalf("entry %q disappeared; want it kept", name)
		}
	}

	b.mu.Lock()
	addNameOwnerAgent(b, "e2", 1001, 2)
	b.mu.Unlock()
	b.mu.Lock()
	addNameOwnerAgent(b, "new2", 1001, 3)
	b.mu.Unlock()
	recordNameOwner(b, "new2", 1001)

	if _, _, ok := nameOwnerEntry(b, "e3"); ok {
		t.Fatal("the oldest idle entry was not evicted after e2 became held")
	}
	if _, _, ok := nameOwnerEntry(b, "e2"); !ok {
		t.Fatal("a held entry was evicted")
	}
	if _, _, ok := nameOwnerEntry(b, "new2"); !ok {
		t.Fatal("the new entry was not recorded")
	}
}

// TestNameOwnerFullTableWarnsOnce covers the case where every entry of an
// account is held: the new name is not recorded and one warning is written.
func TestNameOwnerFullTableWarnsOnce(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b
	b.mu.Lock()
	b.nameOwners.limit = 2
	b.mu.Unlock()

	for i, name := range []string{"a", "b", "c", "d"} {
		b.mu.Lock()
		addNameOwnerAgent(b, name, 1001, uint64(i+1))
		b.mu.Unlock()
		recordNameOwner(b, name, 1001)
	}

	if _, _, ok := nameOwnerEntry(b, "a"); !ok {
		t.Fatal("held entry a was not recorded")
	}
	if _, _, ok := nameOwnerEntry(b, "b"); !ok {
		t.Fatal("held entry b was not recorded")
	}
	for _, name := range []string{"c", "d"} {
		if _, _, ok := nameOwnerEntry(b, name); ok {
			t.Fatalf("%q was recorded although every entry was held", name)
		}
	}

	var warnings int
	for _, line := range decodeLogLines(t, nb.logs.String()) {
		if line["event"] != EvNameOwnerTableFull {
			continue
		}
		warnings++
		if got := line["uid"]; got != float64(1001) {
			t.Fatalf("warning uid = %v, want 1001", got)
		}
		if got := line["limit"]; got != float64(2) {
			t.Fatalf("warning limit = %v, want 2", got)
		}
	}
	if warnings != 1 {
		t.Fatalf("table-full warnings = %d, want 1", warnings)
	}
}

// TestNameOwnerQuotaIsPerAccount checks one account cannot take another's
// share of the table.
func TestNameOwnerQuotaIsPerAccount(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b
	b.mu.Lock()
	b.nameOwners.limit = 1
	b.mu.Unlock()

	for i, tc := range []struct {
		name string
		uid  uint32
	}{{"mine", 1001}, {"theirs", 1002}} {
		b.mu.Lock()
		addNameOwnerAgent(b, tc.name, tc.uid, uint64(i+1))
		b.mu.Unlock()
		recordNameOwner(b, tc.name, tc.uid)
	}
	if _, _, ok := nameOwnerEntry(b, "theirs"); !ok {
		t.Fatal("the second account could not record a name at its own limit")
	}

	b.mu.Lock()
	addNameOwnerAgent(b, "extra", 1001, 3)
	b.mu.Unlock()
	recordNameOwner(b, "extra", 1001)

	if _, _, ok := nameOwnerEntry(b, "extra"); ok {
		t.Fatal("the first account exceeded its limit")
	}
	if _, _, ok := nameOwnerEntry(b, "theirs"); !ok {
		t.Fatal("the first account took the second account's entry")
	}
}

// TestNameOwnerUnknownUIDsShareLimit checks that uids with no account entry
// share one account's quota under the unknown-account bucket.
func TestNameOwnerUnknownUIDsShareLimit(t *testing.T) {
	resetUsernameCache(t)
	lookupUsername = func(uint32) (accountdb.User, error) {
		return accountdb.User{}, accountdb.ErrNotFound
	}
	usernameNow = func() time.Time { return time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC) }

	nb := newNameOwnerTest(t, "")
	b := nb.b
	const limit = 3
	b.mu.Lock()
	b.nameOwners.limit = limit
	b.nameOwners.tableLimit = 100
	b.mu.Unlock()

	var names []string
	for i := 0; i < 10; i++ {
		uid := uint32(500001 + i)
		key, err := accountKeyFor(uid)
		if err != nil {
			t.Fatalf("accountKeyFor(%d): %v", uid, err)
		}
		if key != unknownAccountKey {
			t.Fatalf("accountKeyFor(%d) = %d, want the shared unknown key %d", uid, key, unknownAccountKey)
		}
		name := fmt.Sprintf("n%06d", uid)
		recordNameOwnerKey(b, name, uid, key)
		names = append(names, name)
	}

	want := append([]string(nil), names[len(names)-limit:]...)

	b.mu.Lock()
	got := make([]string, 0, len(b.nameOwners.records))
	for name, rec := range b.nameOwners.records {
		if rec.key != unknownAccountKey {
			b.mu.Unlock()
			t.Fatalf("entry %q counts against key %d, want the shared unknown key %d", name, rec.key, unknownAccountKey)
		}
		got = append(got, name)
	}
	b.mu.Unlock()
	sort.Strings(got)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("records = %v, want the last %d names %v; the ten unknown uids did not share one account's share",
			got, limit, want)
	}
}

// TestNameOwnerPersistsUnknownAccountKey checks that an entry written for a uid
// with no account entry keeps the shared key across a restart, so its records
// still count against one share.
func TestNameOwnerPersistsUnknownAccountKey(t *testing.T) {
	dataDir := t.TempDir()
	nb := newNameOwnerTest(t, dataDir)
	seedNameOwnerKey(nb.b, "shared", 700001, unknownAccountKey, nb.clock.Now())
	nb.b.Stop()

	reloaded := newNameOwnerTest(t, dataDir)
	key, ok := nameOwnerKey(reloaded.b, "shared")
	if !ok {
		t.Fatal("the reloaded table lost the entry")
	}
	if key != unknownAccountKey {
		t.Fatalf("reloaded key = %d, want the shared unknown key %d", key, unknownAccountKey)
	}
}

// TestNameOwnerPersistsAndReloads covers the file format, its permissions, the
// stable order and reading the table back into a new Broker.
func TestNameOwnerPersistsAndReloads(t *testing.T) {
	dataDir := t.TempDir()
	nb := newNameOwnerTest(t, dataDir)
	b := nb.b
	start := nb.clock.Now()

	b.mu.Lock()
	addNameOwnerAgent(b, "alpha", 1001, 1)
	b.mu.Unlock()
	seedNameOwner(b, "alpha", 1001, start)
	seedNameOwner(b, "zulu", 1001, start)

	nb.clock.Advance(30 * time.Minute)
	writeAt := nb.clock.Now()

	seedNameOwner(b, "yankee", 1002, writeAt)
	nb.b.Stop()

	path := filepath.Join(dataDir, nameOwnersFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if got := fi.Mode().Perm(); got != 0o600 {
		t.Fatalf("mode = %#o, want 0600", got)
	}

	var f struct {
		Format  int `json:"format"`
		Records []struct {
			Name     string `json:"name"`
			UID      uint32 `json:"uid"`
			LastHeld string `json:"last_held"`
		} `json:"records"`
	}
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("decode %s: %v\n%s", path, err, data)
	}
	if f.Format != nameOwnersFileFormat {
		t.Fatalf("format = %d, want %d", f.Format, nameOwnersFileFormat)
	}
	var names []string
	for _, rec := range f.Records {
		names = append(names, rec.Name)
	}
	wantNames := []string{"alpha", "yankee", "zulu"}
	if fmt.Sprint(names) != fmt.Sprint(wantNames) {
		t.Fatalf("records = %v, want %v", names, wantNames)
	}
	byName := make(map[string]string, len(f.Records))
	for _, rec := range f.Records {
		byName[rec.Name] = rec.LastHeld
	}
	if got, want := byName["alpha"], writeAt.Format(time.RFC3339); got != want {
		t.Fatalf("held entry last_held = %q, want the write time %q", got, want)
	}
	if got, want := byName["zulu"], start.Format(time.RFC3339); got != want {
		t.Fatalf("idle entry last_held = %q, want %q", got, want)
	}
	if got, want := byName["yankee"], writeAt.Format(time.RFC3339); got != want {
		t.Fatalf("second account last_held = %q, want %q", got, want)
	}

	reloaded := newNameOwnerTest(t, dataDir)
	for _, tc := range []struct {
		name string
		uid  uint32
		at   time.Time
	}{
		{"alpha", 1001, writeAt},
		{"zulu", 1001, start},
		{"yankee", 1002, writeAt},
	} {
		uid, lastHeld, ok := nameOwnerEntry(reloaded.b, tc.name)
		if !ok || uid != tc.uid {
			t.Fatalf("reloaded owner of %q = %d (present %v), want %d", tc.name, uid, ok, tc.uid)
		}
		if !lastHeld.Equal(tc.at) {
			t.Fatalf("reloaded last_held of %q = %s, want %s", tc.name, lastHeld, tc.at)
		}
	}
}

// TestNameOwnerFileLivesInStateDirectory checks that name-owners.json is written
// in the state directory and not in the data directory.
func TestNameOwnerFileLivesInStateDirectory(t *testing.T) {
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	nb := newNameOwnerTest(t, stateDir)
	seedNameOwner(nb.b, "worker", 1001, nb.clock.Now())
	nb.b.Stop()

	checkNameOwnersFile(t, filepath.Join(stateDir, nameOwnersFileName))
	if _, err := os.Stat(filepath.Join(dataDir, nameOwnersFileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("data directory holds name-owners.json: %v", err)
	}
}

// TestNameOwnerDataDirectoryFileNotRead checks that a name-owners.json left in
// the data directory is not read and the table starts empty.
func TestNameOwnerDataDirectoryFileNotRead(t *testing.T) {
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	old := `{"format":1,"records":[{"name":"worker","uid":1001,"last_held":"2026-01-01T00:00:00Z"}]}`
	if err := os.WriteFile(filepath.Join(dataDir, nameOwnersFileName), []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	nb := newNameOwnerTest(t, stateDir)
	if n := len(nb.b.nameOwners.records); n != 0 {
		t.Fatalf("records = %d, want an empty table when the table is left only in the data directory", n)
	}
}

// TestNameOwnerSymlinkRefused checks that a symbolic link at the state path
// fails New as data unavailable wrapping ErrNotOwned.
func TestNameOwnerSymlinkRefused(t *testing.T) {
	stateDir := t.TempDir()
	target := filepath.Join(t.TempDir(), "target.json")
	if err := os.WriteFile(target, []byte(`{"format":1,"records":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(stateDir, nameOwnersFileName)); err != nil {
		t.Fatal(err)
	}
	cfg := nameOwnerConfig{fakeConfig: newFakeConfig(t.TempDir()), stateDir: stateDir}
	b, err := New(Deps{
		Config: cfg,
		Topics: newFakeTopics(),
		Clock:  newFakeClock(time.Now()),
		Logger: runlog.NewLogger(&syncBuffer{}, new(slog.LevelVar)),
	})
	if err == nil {
		b.Stop()
		t.Fatal("New accepted a symbolic link at the state path")
	}
	if !errors.Is(err, config.ErrDataUnavailable) {
		t.Fatalf("error = %v, want data unavailable", err)
	}
	if !errors.Is(err, config.ErrNotOwned) {
		t.Fatalf("error = %v, want ErrNotOwned", err)
	}
}

// TestNameOwnerRecreatesRemovedStateDirectory checks that a state directory
// removed while the Broker runs is recreated with mode 0700 at the next save.
func TestNameOwnerRecreatesRemovedStateDirectory(t *testing.T) {
	parent := t.TempDir()
	logger := runlog.NewLogger(&syncBuffer{}, new(slog.LevelVar))
	if err := config.LoadEmbedded(config.EmbeddedOptions{PersistDir: parent, Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded: %v", err)
	}
	t.Cleanup(config.Close)
	stateDir := filepath.Join(parent, "state")
	nb := newNameOwnerTest(t, stateDir)

	if err := os.Remove(filepath.Join(stateDir, "audit.log")); err != nil {
		t.Fatalf("removing the audit log: %v", err)
	}
	if err := os.Remove(stateDir); err != nil {
		t.Fatalf("removing the state directory: %v", err)
	}
	nb.b.mu.Lock()
	nb.b.nameOwners.records["worker"] = nameOwnerRecord{uid: 1001, key: 1001, lastHeld: nb.clock.Now()}
	nb.b.nameOwners.dirty = true
	nb.b.mu.Unlock()
	nb.b.flushNameOwners()

	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("state directory after save: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Errorf("recreated state directory mode = %04o, want 0700", got)
	}
	checkNameOwnersFile(t, filepath.Join(stateDir, nameOwnersFileName))
}

// TestNameOwnerUnreadableFileStartsEmpty covers a file that parses to nothing
// usable: the Broker logs a warning and starts with an empty table.
func TestNameOwnerUnreadableFileStartsEmpty(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"not JSON", "{not json"},
		{"unknown format", `{"format":2,"records":[]}`},
		{"bad timestamp", `{"format":1,"records":[{"name":"worker","uid":1001,"last_held":"yesterday"}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			path := filepath.Join(dataDir, nameOwnersFileName)
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("write %s: %v", path, err)
			}
			nb := newNameOwnerTest(t, dataDir)
			if n := len(nb.b.nameOwners.records); n != 0 {
				t.Fatalf("records = %d, want an empty table", n)
			}
			found := false
			for _, line := range decodeLogLines(t, nb.logs.String()) {
				if line["event"] == EvNameOwnersUnreadable {
					found = true
				}
			}
			if !found {
				t.Fatalf("the log has no %s event", EvNameOwnersUnreadable)
			}
		})
	}
}

// TestNameOwnerCorruptFileRenamedAside checks that an unreadable table is kept,
// renamed to name-owners.json.corrupt-<time> just before the next write, instead
// of being overwritten, and that the new file is valid.
func TestNameOwnerCorruptFileRenamedAside(t *testing.T) {
	dataDir := t.TempDir()
	path := filepath.Join(dataDir, nameOwnersFileName)
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}

	nb := newNameOwnerTest(t, dataDir)
	seedNameOwner(nb.b, "worker", 1001, nb.clock.Now())
	nb.b.Stop()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the rewritten %s: %v", path, err)
	}
	var f nameOwnersFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("the rewritten table is not valid JSON: %v\n%s", err, data)
	}

	entries, err := os.ReadDir(dataDir)
	if err != nil {
		t.Fatalf("read %s: %v", dataDir, err)
	}
	kept := ""
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), nameOwnersFileName+".corrupt-") {
			kept = e.Name()
		}
	}
	if kept == "" {
		t.Fatalf("the unreadable table was not kept under %s.corrupt-<time>: %v", nameOwnersFileName, entries)
	}
	old, err := os.ReadFile(filepath.Join(dataDir, kept))
	if err != nil {
		t.Fatalf("read %s: %v", kept, err)
	}
	if string(old) != "{not json" {
		t.Fatalf("the kept corrupt file = %q, want the original bytes", old)
	}
}

// TestNameOwnerReadFailureIsDataUnavailable checks that a read failure, as
// opposed to unparsable content, fails New with the data-unavailable class.
func TestNameOwnerReadFailureIsDataUnavailable(t *testing.T) {
	dataDir := t.TempDir()
	// A directory at the file path makes the read fail with something other
	// than fs.ErrNotExist.
	if err := os.Mkdir(filepath.Join(dataDir, nameOwnersFileName), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	cfg := nameOwnerConfig{fakeConfig: newFakeConfig(t.TempDir()), stateDir: dataDir}
	b, err := New(Deps{
		Config: cfg,
		Topics: newFakeTopics(),
		Clock:  newFakeClock(time.Now()),
		Logger: runlog.NewLogger(&syncBuffer{}, new(slog.LevelVar)),
	})
	if err == nil {
		b.Stop()
		t.Fatal("New succeeded with an unreadable name owner table")
	}
	if !errors.Is(err, config.ErrDataUnavailable) {
		t.Fatalf("error = %v, want the data-unavailable class", err)
	}
}

// TestNameOwnerRecordedOnRegistration checks the registration path records the
// caller's account.
func TestNameOwnerRecordedOnRegistration(t *testing.T) {
	tb := newTestBroker(t)
	registerAgentAs(t, tb, nil, "worker")

	uid, _, ok := tb.nameOwnerEntry(t, "worker")
	if !ok || uid != uint32(os.Geteuid()) {
		t.Fatalf("owner = %d (present %v), want the caller's account %d", uid, ok, os.Geteuid())
	}
}

// TestNameOwnerMovesOnRename checks a rename records the new name for the same
// account and stamps the old name with the moment it stopped being held.
func TestNameOwnerMovesOnRename(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "worker")

	a.rename("api-worker")
	a.changed(eventTimeout)

	euid := uint32(os.Geteuid())
	if uid, _, ok := tb.nameOwnerEntry(t, "api-worker"); !ok || uid != euid {
		t.Fatalf("owner of api-worker = %d (present %v), want %d", uid, ok, euid)
	}
	uid, lastHeld, ok := tb.nameOwnerEntry(t, "worker")
	if !ok || uid != euid {
		t.Fatalf("owner of worker = %d (present %v), want %d", uid, ok, euid)
	}
	if !lastHeld.Equal(tb.clock.Now()) {
		t.Fatalf("worker last_held = %s, want the rename time %s", lastHeld, tb.clock.Now())
	}
}

// TestNameOwnerLastHeldOnUnregister checks the last holder leaving stamps the
// entry with the moment it left.
func TestNameOwnerLastHeldOnUnregister(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "worker")

	a.close()
	waitForReg(t, "the agent to unregister", func() bool { return tb.lockedAgentCount() == 0 })

	uid, lastHeld, ok := tb.nameOwnerEntry(t, "worker")
	if !ok || uid != uint32(os.Geteuid()) {
		t.Fatalf("owner = %d (present %v), want %d", uid, ok, os.Geteuid())
	}
	if !lastHeld.Equal(tb.clock.Now()) {
		t.Fatalf("last_held = %s, want the unregistration time %s", lastHeld, tb.clock.Now())
	}
}

// TestNameOwnerHeldEntrySurvivesRestart checks that the hourly sweeps keep a
// held name's last-held time fresh so a restart does not release it.
func TestNameOwnerHeldEntrySurvivesRestart(t *testing.T) {
	dataDir := t.TempDir()
	nb := newNameOwnerTest(t, dataDir)
	b := nb.b

	b.mu.Lock()
	addNameOwnerAgent(b, "worker", 1001, 1)
	b.mu.Unlock()
	recordNameOwner(b, "worker", 1001)
	// Write the registration-time table synchronously, so the test does not pass
	// because a still-pending first write happens to carry a fresh timestamp.
	b.flushNameOwners()

	for i := 0; i < 8*24; i++ {
		nb.clock.Advance(time.Hour)
	}
	b.Stop()

	restarted := newNameOwnerTestAt(t, dataDir, nb.clock.Now())
	restarted.b.mu.Lock()
	addNameOwnerAgent(restarted.b, "worker", 1002, 5)
	restarted.b.mu.Unlock()
	recordNameOwner(restarted.b, "worker", 1002)

	uid, _, ok := nameOwnerEntry(restarted.b, "worker")
	if !ok || uid != 1001 {
		t.Fatalf("owner after the restart = %d (present %v), want the account that held it (%d)", uid, ok, 1001)
	}
}

// TestNameOwnerTableLimitEvictsOldestIdle checks the whole-table bound: with the
// table full, recording a new name evicts the globally oldest idle entry, not
// only the new account's own.
func TestNameOwnerTableLimitEvictsOldestIdle(t *testing.T) {
	nb := newNameOwnerTest(t, "")
	b := nb.b
	start := nb.clock.Now()
	b.mu.Lock()
	b.nameOwners.limit = 100
	b.nameOwners.tableLimit = 3
	b.mu.Unlock()

	seedNameOwner(b, "e1", 1001, start)
	seedNameOwner(b, "e2", 1002, start.Add(time.Second))
	seedNameOwner(b, "e3", 1001, start.Add(2*time.Second))

	b.mu.Lock()
	addNameOwnerAgent(b, "new", 1003, 1)
	b.mu.Unlock()
	recordNameOwner(b, "new", 1003)

	if _, _, ok := nameOwnerEntry(b, "e1"); ok {
		t.Fatal("the globally oldest idle entry was not evicted at the table limit")
	}
	for _, name := range []string{"e2", "e3", "new"} {
		if _, _, ok := nameOwnerEntry(b, name); !ok {
			t.Fatalf("entry %q disappeared; want it kept", name)
		}
	}
}

// TestNameOwnerExpiryOnListPushesAgentChanged checks that a listing that expires
// an idle name pushes the resulting address change instead of changing ownership
// silently.
func TestNameOwnerExpiryOnListPushesAgentChanged(t *testing.T) {
	tb := newTestBroker(t)
	registered := registerAgentAs(t, tb, nil, "worker")
	id := registered.id

	tb.b.mu.Lock()
	tb.b.nameOwners.records["worker"] = nameOwnerRecord{
		uid:      9999,
		lastHeld: tb.clock.Now().Add(-(nameOwnerRetention - time.Minute)),
	}
	tb.b.recomputeRefsLocked()
	tb.b.mu.Unlock()

	pinned := registered.changed(eventTimeout)
	if !strings.Contains(pinned.GetAgentAddress(), " [") {
		t.Fatalf("the address before expiry = %q, want a ref while the departed account owns the name", pinned.GetAgentAddress())
	}

	// Move past the retention without running the hourly sweep, so the listing
	// itself must expire the entry, hand the name to the holder and push the
	// ref-free address.
	tb.clock.Advance(2 * time.Minute)
	resp := mustListAgents(t, tb, &localpb.ListAgentsRequest{AgentId: string(id)})
	if got := resp.GetSelfAddress(); got != "worker@hostA" {
		t.Fatalf("self_address after expiry = %q, want worker@hostA", got)
	}
	after := registered.changed(eventTimeout)
	if got := after.GetAgentAddress(); got != "worker@hostA" {
		t.Fatalf("the pushed address after expiry = %q, want worker@hostA", got)
	}
}

// corruptSetAsides returns the set-aside names in dir, sorted.
func corruptSetAsides(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	var names []string
	for _, e := range entries {
		if nameOwnersCorruptPattern.MatchString(e.Name()) {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names
}

// checkNameOwnersFile fails unless path parses as a name-owner table.
func checkNameOwnersFile(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var f nameOwnersFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("the table at %s is not valid JSON: %v", path, err)
	}
}

// writeCorruptNameOwners plants an unreadable table and one older set-aside per
// stamp, returning their names.
func writeCorruptNameOwners(t *testing.T, dataDir string, stamps ...string) []string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dataDir, nameOwnersFileName), []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write the corrupt table: %v", err)
	}
	names := make([]string, len(stamps))
	for i, stamp := range stamps {
		names[i] = nameOwnersFileName + ".corrupt-" + stamp
		if err := os.WriteFile(filepath.Join(dataDir, names[i]), []byte("old"), 0o600); err != nil {
			t.Fatalf("write %s: %v", names[i], err)
		}
	}
	return names
}

// TestNameOwnerCorruptSetAsideKeepsThreeNewest checks that setting an unreadable
// table aside keeps the three newest set-asides and removes the older ones.
func TestNameOwnerCorruptSetAsideKeepsThreeNewest(t *testing.T) {
	dataDir := t.TempDir()
	older := writeCorruptNameOwners(t, dataDir,
		"20200101T000000.000000000Z",
		"20210101T000000.000000000Z",
		"20220101T000000.000000000Z",
		"20230101T000000.000000000Z",
	)

	nb := newNameOwnerTest(t, dataDir)
	seedNameOwner(nb.b, "worker", 1001, nb.clock.Now())
	nb.b.Stop()

	names := corruptSetAsides(t, dataDir)
	if len(names) != 3 {
		t.Fatalf("set-asides after the flush = %v, want exactly 3", names)
	}
	for _, gone := range older[:2] {
		if _, err := os.Stat(filepath.Join(dataDir, gone)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s after the flush = %v, want it removed", gone, err)
		}
	}
	for _, kept := range older[2:] {
		if _, err := os.Stat(filepath.Join(dataDir, kept)); err != nil {
			t.Fatalf("%s after the flush = %v, want it kept", kept, err)
		}
	}
	checkNameOwnersFile(t, filepath.Join(dataDir, nameOwnersFileName))

	removed := make(map[string]bool)
	for _, line := range decodeLogLines(t, nb.logs.String()) {
		if line["event"] != EvNameOwnersCorruptRemoved || line["level"] != "INFO" {
			continue
		}
		file, ok := line["file"].(string)
		if !ok {
			t.Fatalf("the %s line has no file: %v", EvNameOwnersCorruptRemoved, line)
		}
		removed[file] = true
	}
	for _, gone := range older[:2] {
		if !removed[filepath.Join(dataDir, gone)] {
			t.Fatalf("the log does not name the removed %s: %v", gone, removed)
		}
	}
}

// TestNameOwnerCorruptSetAsideKeepsTheNewOne checks that the set-aside a flush
// just made is kept even when it sorts oldest by name, as it does when the clock
// steps back between two set-asides.
func TestNameOwnerCorruptSetAsideKeepsTheNewOne(t *testing.T) {
	dataDir := t.TempDir()
	older := writeCorruptNameOwners(t, dataDir,
		"20990101T000000.000000000Z",
		"20990102T000000.000000000Z",
		"20990103T000000.000000000Z",
	)

	nb := newNameOwnerTest(t, dataDir)
	seedNameOwner(nb.b, "worker", 1001, nb.clock.Now())
	nb.b.Stop()

	names := corruptSetAsides(t, dataDir)
	if len(names) != 3 {
		t.Fatalf("set-asides after the flush = %v, want exactly 3", names)
	}
	planted := make(map[string]bool, len(older))
	for _, name := range older {
		planted[name] = true
	}
	fresh := 0
	for _, name := range names {
		if !planted[name] {
			fresh++
		}
	}
	if fresh != 1 {
		t.Fatalf("the set-asides %v do not include exactly one new file; the one just made was removed", names)
	}
	if _, err := os.Stat(filepath.Join(dataDir, older[0])); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("%s after the flush = %v, want the oldest planted set-aside removed", older[0], err)
	}
}

// TestNameOwnerCorruptSetAsideKeepsFewerThanThree checks that nothing is removed
// while three or fewer set-asides exist.
func TestNameOwnerCorruptSetAsideKeepsFewerThanThree(t *testing.T) {
	dataDir := t.TempDir()
	older := writeCorruptNameOwners(t, dataDir,
		"20200101T000000.000000000Z",
		"20210101T000000.000000000Z",
	)

	nb := newNameOwnerTest(t, dataDir)
	seedNameOwner(nb.b, "worker", 1001, nb.clock.Now())
	nb.b.Stop()

	names := corruptSetAsides(t, dataDir)
	if len(names) != 3 {
		t.Fatalf("set-asides after the flush = %v, want exactly 3", names)
	}
	for _, kept := range older {
		if _, err := os.Stat(filepath.Join(dataDir, kept)); err != nil {
			t.Fatalf("%s after the flush = %v, want it kept", kept, err)
		}
	}
}

// TestNameOwnerCorruptSetAsideLeavesNearMisses checks that a name that differs
// from the set-aside pattern by one character is neither counted nor removed.
func TestNameOwnerCorruptSetAsideLeavesNearMisses(t *testing.T) {
	dataDir := t.TempDir()
	writeCorruptNameOwners(t, dataDir,
		"20200101T000000.000000000Z",
		"20210101T000000.000000000Z",
		"20220101T000000.000000000Z",
		"20230101T000000.000000000Z",
	)
	nearMisses := []string{
		nameOwnersFileName + ".corrupt",
		nameOwnersFileName + ".corrupt-20200101T000000.000000000",
		nameOwnersFileName + ".corrupt-20200101T000000.000000000Z.x",
		"Name-ownersX.json.corrupt-20200101T000000.000000000Z",
		"other.json.corrupt-20200101T000000.000000000Z",
		nameOwnersFileName + ".tmp-1",
	}
	for _, name := range nearMisses {
		if err := os.WriteFile(filepath.Join(dataDir, name), []byte("keep"), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	dirAsSetAside := filepath.Join(dataDir, nameOwnersFileName+".corrupt-20190101T000000.000000000Z")
	if err := os.Mkdir(dirAsSetAside, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", dirAsSetAside, err)
	}
	if err := os.WriteFile(filepath.Join(dirAsSetAside, "keep"), []byte("keep"), 0o600); err != nil {
		t.Fatalf("write into %s: %v", dirAsSetAside, err)
	}

	nb := newNameOwnerTest(t, dataDir)
	seedNameOwner(nb.b, "worker", 1001, nb.clock.Now())
	nb.b.Stop()

	for _, name := range nearMisses {
		if _, err := os.Stat(filepath.Join(dataDir, name)); err != nil {
			t.Fatalf("near miss %s after the flush = %v, want it untouched", name, err)
		}
	}
	if _, err := os.Stat(dirAsSetAside); err != nil {
		t.Fatalf("the directory set aside after the flush = %v, want it untouched", err)
	}
	checkNameOwnersFile(t, filepath.Join(dataDir, nameOwnersFileName))
}

// TestNameOwnerCorruptSetAsideRemovalFailureWarns checks that a removal that
// fails is logged and does not fail the write.
func TestNameOwnerCorruptSetAsideRemovalFailureWarns(t *testing.T) {
	dataDir := t.TempDir()
	older := writeCorruptNameOwners(t, dataDir,
		"20200101T000000.000000000Z",
		"20210101T000000.000000000Z",
		"20220101T000000.000000000Z",
		"20230101T000000.000000000Z",
	)
	stuck := filepath.Join(dataDir, older[0])
	original := removeNameOwnerSetAside
	removeNameOwnerSetAside = func(path string) error {
		if path == stuck {
			return errors.New("removal refused")
		}
		return original(path)
	}
	t.Cleanup(func() { removeNameOwnerSetAside = original })

	nb := newNameOwnerTest(t, dataDir)
	seedNameOwner(nb.b, "worker", 1001, nb.clock.Now())
	nb.b.Stop()

	checkNameOwnersFile(t, filepath.Join(dataDir, nameOwnersFileName))
	if _, err := os.Stat(stuck); err != nil {
		t.Fatalf("%s after the flush = %v, want it kept", stuck, err)
	}

	warned := false
	for _, line := range decodeLogLines(t, nb.logs.String()) {
		if line["event"] != EvNameOwnersCorruptRemoved || line["level"] != "WARN" {
			continue
		}
		if file, _ := line["file"].(string); file == stuck {
			if _, ok := line["error"]; !ok {
				t.Fatalf("the warn line for %s has no error: %v", stuck, line)
			}
			warned = true
		}
	}
	if !warned {
		t.Fatalf("the log has no WARN %s line for %s", EvNameOwnersCorruptRemoved, stuck)
	}
	if n := len(corruptSetAsides(t, dataDir)); n != 4 {
		t.Fatalf("set-asides after the flush = %d, want the stuck file plus three", n)
	}
}

// TestNameOwnerCorruptSetAsideIgnoresNonRegular checks that a matching directory
// is neither counted among the kept set-asides nor removed, even when its name
// is newer than every regular file.
func TestNameOwnerCorruptSetAsideIgnoresNonRegular(t *testing.T) {
	dataDir := t.TempDir()
	older := writeCorruptNameOwners(t, dataDir,
		"20200101T000000.000000000Z",
		"20210101T000000.000000000Z",
		"20220101T000000.000000000Z",
	)
	dirAsSetAside := filepath.Join(dataDir, nameOwnersFileName+".corrupt-20290101T000000.000000000Z")
	if err := os.Mkdir(dirAsSetAside, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", dirAsSetAside, err)
	}
	if err := os.WriteFile(filepath.Join(dirAsSetAside, "keep"), []byte("keep"), 0o600); err != nil {
		t.Fatalf("write into %s: %v", dirAsSetAside, err)
	}

	nb := newNameOwnerTest(t, dataDir)
	seedNameOwner(nb.b, "worker", 1001, nb.clock.Now())
	nb.b.Stop()

	// Three planted files plus the new one is four regular files, so only the
	// oldest planted file is removed. Were the newer directory counted, the two
	// oldest files would be removed instead.
	if _, err := os.Stat(filepath.Join(dataDir, older[0])); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("%s after the flush = %v, want it removed", older[0], err)
	}
	for _, kept := range older[1:] {
		if _, err := os.Stat(filepath.Join(dataDir, kept)); err != nil {
			t.Fatalf("%s after the flush = %v, want it kept", kept, err)
		}
	}
	if _, err := os.Stat(dirAsSetAside); err != nil {
		t.Fatalf("the directory set aside after the flush = %v, want it untouched", err)
	}
	checkNameOwnersFile(t, filepath.Join(dataDir, nameOwnersFileName))
}

// TestRemoveStaleTemps checks that the sweep removes the temporary file the
// real writer's CreateTemp pattern produces and nothing else in dir.
func TestRemoveStaleTemps(t *testing.T) {
	dir := t.TempDir()
	f, err := os.CreateTemp(dir, nameOwnersTempPattern+"*")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	planted := f.Name()
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", planted, err)
	}

	keep := []string{
		nameOwnersFileName,
		"directory.json",
		"peers.json",
		"identity.key",
		"identity.crt",
		"config.yaml",
		".name-owners.json.tmp-",
		".name-owners.json.tmp-abc",
		".name-owners.json.tmp-1x",
		"x.name-owners.json.tmp-123",
		".peers.json.tmp-0123456789abcdef",
		".peers-config-1",
		".peers-install-1",
		".session-abc.json",
	}
	for _, name := range keep {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("keep"), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	dirAsTemp := filepath.Join(dir, ".name-owners.json.tmp-999")
	if err := os.Mkdir(dirAsTemp, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", dirAsTemp, err)
	}
	linkAsTemp := filepath.Join(dir, ".name-owners.json.tmp-111")
	if err := os.Symlink(dirAsTemp, linkAsTemp); err != nil {
		t.Fatalf("symlink %s: %v", linkAsTemp, err)
	}
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", sub, err)
	}
	subTemp := filepath.Join(sub, ".name-owners.json.tmp-222")
	if err := os.WriteFile(subTemp, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write %s: %v", subTemp, err)
	}

	if err := RemoveStaleTemps(dir); err != nil {
		t.Fatalf("RemoveStaleTemps = %v, want nil", err)
	}
	if _, err := os.Stat(planted); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("%s after the sweep = %v, want it removed", planted, err)
	}
	for _, name := range keep {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("%s after the sweep = %v, want it untouched", name, err)
		}
	}
	for _, path := range []string{dirAsTemp, linkAsTemp, subTemp} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s after the sweep = %v, want it untouched", path, err)
		}
	}

	if err := RemoveStaleTemps(filepath.Join(dir, "missing")); err != nil {
		t.Fatalf("RemoveStaleTemps on a missing dir = %v, want nil", err)
	}
}

// TestRemoveStaleTempsRemovesOthersAfterAFailure checks that a removal failure
// for one match is returned after every other match is still removed.
func TestRemoveStaleTempsRemovesOthersAfterAFailure(t *testing.T) {
	dir := t.TempDir()
	stuck := filepath.Join(dir, ".name-owners.json.tmp-1234567890123456789")
	other := filepath.Join(dir, ".name-owners.json.tmp-9876543210987654321")
	for _, path := range []string{stuck, other} {
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	original := removeStaleNameOwnerTemp
	removeStaleNameOwnerTemp = func(path string) error {
		if path == stuck {
			return errors.New("removal refused")
		}
		return original(path)
	}
	t.Cleanup(func() { removeStaleNameOwnerTemp = original })

	err := RemoveStaleTemps(dir)
	if err == nil || !strings.Contains(err.Error(), "removal refused") {
		t.Fatalf("RemoveStaleTemps = %v, want the injected removal error", err)
	}
	if _, err := os.Stat(stuck); err != nil {
		t.Fatalf("%s after the sweep = %v, want it kept", stuck, err)
	}
	if _, err := os.Stat(other); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("%s after the sweep = %v, want it removed", other, err)
	}
}

// TestRemoveStaleTempsUnremovable checks that a removal error is returned.
// Removing a file from a read-only directory only fails for an unprivileged
// account.
func TestRemoveStaleTempsUnremovable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("skip: a read-only directory does not stop removal as root")
	}
	dir := t.TempDir()
	stuck := filepath.Join(dir, ".name-owners.json.tmp-123")
	if err := os.WriteFile(stuck, []byte("x"), 0o600); err != nil {
		t.Fatalf("write %s: %v", stuck, err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	if err := RemoveStaleTemps(dir); err == nil {
		t.Fatalf("RemoveStaleTemps in a read-only dir = nil, want the removal error")
	}
}
