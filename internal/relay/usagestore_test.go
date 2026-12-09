package relay

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
	relayserver "github.com/wangzw/peers/pkg/relay"
)

// usageExpectedSample is usageSample's snapshot as the engine sees it.
func usageExpectedSample() relayserver.UsageSnapshot {
	return relayserver.UsageSnapshot{
		SavedAt: time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC),
		Relay: relayserver.RelayUsage{
			Since:                    time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC),
			BytesForwarded:           98765432100,
			RelayedConnectionsOpened: 4211,
		},
		Users: map[string]relayserver.UserUsage{
			"alice": {
				Since:                    time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC),
				BytesSent:                123456789,
				RelayedConnectionsOpened: 37,
				Throttled:                5120 * time.Millisecond,
				QuotaPeriodStart:         time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
				QuotaUsed:                2345678,
			},
		},
	}
}

// usageUsers returns a users and keys file naming users.
func usageUsers(users ...string) *relayusers.File {
	file := &relayusers.File{}
	for _, name := range users {
		file.Users = append(file.Users, relayusers.User{Name: name})
	}
	return file
}

// usageQuietStore returns a store over dir that keeps users.
func usageQuietStore(dir string, users ...string) *usageStore {
	return newUsageStore(dir, testRelayLog(io.Discard), func() *relayusers.File { return usageUsers(users...) })
}

// TestUsageStoreSaveLoad checks that a saved snapshot loads back unchanged.
func TestUsageStoreSaveLoad(t *testing.T) {
	dir := t.TempDir()
	store := usageQuietStore(dir, "alice")
	want := usageExpectedSample()
	if err := store.Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := store.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Load = %+v, want %+v", got, want)
	}
}

// TestUsageStoreFresh checks that an empty data directory loads zero counters
// without an error.
func TestUsageStoreFresh(t *testing.T) {
	store := usageQuietStore(t.TempDir(), "alice")
	got, err := store.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !got.SavedAt.IsZero() || !got.Relay.Since.IsZero() || got.Relay.BytesForwarded != 0 || len(got.Users) != 0 {
		t.Fatalf("Load = %+v, want zero counters", got)
	}
}

// TestUsageStoreRestored checks that a damaged usage.json loads the backup with
// an error matching ErrUsageRestored whose text names the path, the reason and
// the set-aside name and no content.
func TestUsageStoreRestored(t *testing.T) {
	dir := t.TempDir()
	store := usageQuietStore(dir, "alice")
	first := usageExpectedSample()
	second := usageExpectedSample()
	second.SavedAt = time.Date(2026, 12, 5, 11, 15, 0, 0, time.UTC)
	second.Relay.BytesForwarded = 1
	usageSaveSnapshot(t, dir, first)
	usageSaveSnapshot(t, dir, second)
	usageWrite(t, dir, usageName, "{SECRETVALUE}")

	got, err := store.Load()
	if err == nil || !errors.Is(err, relayserver.ErrUsageRestored) {
		t.Fatalf("Load error = %v, want one matching ErrUsageRestored", err)
	}
	if !reflect.DeepEqual(got, first) {
		t.Fatalf("Load = %+v, want the backup's %+v", got, first)
	}
	text := err.Error()
	for _, want := range []string{
		filepath.Join(dir, usageName),
		"does not parse",
		"set aside as " + usageName + ".unreadable-",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("error text %q does not hold %q", text, want)
		}
	}
	if strings.Contains(text, "SECRETVALUE") {
		t.Errorf("error text quotes the file's content: %q", text)
	}
}

// TestUsageStoreRestoredWithoutCurrent checks that a missing usage.json
// continues from a usable backup with an error matching ErrUsageRestored whose
// text names the missing file.
func TestUsageStoreRestoredWithoutCurrent(t *testing.T) {
	dir := t.TempDir()
	store := usageQuietStore(dir, "alice")
	usageSaveSnapshot(t, dir, usageExpectedSample())
	usageSaveSnapshot(t, dir, usageExpectedSample())
	if err := os.Remove(filepath.Join(dir, usageName)); err != nil {
		t.Fatalf("remove %s: %v", usageName, err)
	}

	got, err := store.Load()
	if err == nil || !errors.Is(err, relayserver.ErrUsageRestored) {
		t.Fatalf("Load error = %v, want one matching ErrUsageRestored", err)
	}
	if want := filepath.Join(dir, usageName) + " is missing"; err.Error() != want {
		t.Errorf("Load error = %q, want %q", err, want)
	}
	if !reflect.DeepEqual(got, usageExpectedSample()) {
		t.Fatalf("Load = %+v, want the backup's %+v", got, usageExpectedSample())
	}
}

// TestUsageStoreSetAsideFailure checks that a damaged file that cannot be set
// aside is reported. #297 fixes what the counters are in the usable-backup case
// and that the both-damaged case reports both files; until #243 rebases onto it
// only what both contracts share is asserted.
func TestUsageStoreSetAsideFailure(t *testing.T) {
	t.Run("backup usable", func(t *testing.T) {
		dir := t.TempDir()
		store := usageQuietStore(dir, "alice")
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageWrite(t, dir, usageName, "not JSON\n")
		usageMakeReadOnly(t, dir)

		// #297 returns the backup's counters with ErrUsageRestored and
		// reports the failed set-aside as an Error line; assert those after
		// rebasing onto it.
		if _, err := store.Load(); err == nil {
			t.Fatalf("Load error = nil, want the failed set-aside reported")
		}
	})
	t.Run("both damaged", func(t *testing.T) {
		dir := t.TempDir()
		store := usageQuietStore(dir, "alice")
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageWrite(t, dir, usageName, "not JSON\n")
		usageWrite(t, dir, usageBackupName, "not JSON\n")
		usageMakeReadOnly(t, dir)

		// #297 reports both files; assert that after rebasing onto it.
		got, err := store.Load()
		if err == nil {
			t.Fatalf("Load error = nil, want the reset reported")
		}
		if len(got.Users) != 0 || got.Relay.BytesForwarded != 0 {
			t.Fatalf("Load = %+v, want zero counters", got)
		}
	})
}

// usageMakeReadOnly makes dir read-only so that a rename inside it fails, and
// restores the mode before the test's directory is removed.
func usageMakeReadOnly(t *testing.T, dir string) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root can rename inside a directory without write permission")
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("make %s read-only: %v", dir, err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Errorf("restore the mode of %s: %v", dir, err)
		}
	})
}

// TestUsageStoreReset checks that two damaged files load zero counters with an
// error that does not match ErrUsageRestored.
func TestUsageStoreReset(t *testing.T) {
	dir := t.TempDir()
	store := usageQuietStore(dir, "alice")
	usageSaveSnapshot(t, dir, usageExpectedSample())
	usageSaveSnapshot(t, dir, usageExpectedSample())
	usageWrite(t, dir, usageName, "{SECRETVALUE}")
	usageWrite(t, dir, usageBackupName, "{SECRETVALUE}")

	got, err := store.Load()
	if err == nil || errors.Is(err, relayserver.ErrUsageRestored) {
		t.Fatalf("Load error = %v, want one not matching ErrUsageRestored", err)
	}
	if len(got.Users) != 0 || got.Relay.BytesForwarded != 0 {
		t.Fatalf("Load = %+v, want zero counters", got)
	}
	text := err.Error()
	first := filepath.Join(dir, usageName) + " does not parse, set aside as " + usageName + ".unreadable-"
	second := filepath.Join(dir, usageBackupName) + " does not parse, set aside as " + usageBackupName + ".unreadable-"
	firstAt := strings.Index(text, first)
	secondAt := strings.Index(text, second)
	if firstAt < 0 || secondAt < 0 {
		t.Fatalf("error text %q does not name both files with their reasons and set-aside names", text)
	}
	if secondAt < firstAt || !strings.Contains(text[firstAt:secondAt], "; ") {
		t.Errorf("error text %q does not join the two files with \"; \"", text)
	}
	if strings.Contains(text, "SECRETVALUE") {
		t.Errorf("error text quotes the file's content: %q", text)
	}
}

// TestUsageStoreDropsUnadoptedUsers checks that Load keeps the adopted users
// only.
func TestUsageStoreDropsUnadoptedUsers(t *testing.T) {
	dir := t.TempDir()
	store := usageQuietStore(dir, "alice")
	file := usageSample()
	file.Users["dave"] = usageUser{BytesSent: 5}
	if err := saveUsage(dir, file); err != nil {
		t.Fatalf("save usage: %v", err)
	}
	got, err := store.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, ok := got.Users["dave"]; ok {
		t.Fatalf("Load kept the user dave the adopted file does not hold: %+v", got.Users)
	}
	if _, ok := got.Users["alice"]; !ok {
		t.Fatalf("Load dropped the adopted user alice: %+v", got.Users)
	}
}

// TestUsageStoreSavesAdoptedUsers checks that Save writes the adopted users
// only.
func TestUsageStoreSavesAdoptedUsers(t *testing.T) {
	dir := t.TempDir()
	store := usageQuietStore(dir, "alice")
	snapshot := usageExpectedSample()
	snapshot.Users["dave"] = relayserver.UserUsage{BytesSent: 5}
	if err := store.Save(snapshot); err != nil {
		t.Fatalf("Save: %v", err)
	}
	file, _, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if _, ok := file.Users["dave"]; ok {
		t.Fatalf("Save wrote the user dave the adopted file does not hold: %+v", file.Users)
	}
	if _, ok := file.Users["alice"]; !ok {
		t.Fatalf("Save dropped the adopted user alice: %+v", file.Users)
	}
}

// TestUsageStoreUnreadableErrorLines checks that one error line is written per
// file set aside.
func TestUsageStoreUnreadableErrorLines(t *testing.T) {
	t.Run("restored from backup", func(t *testing.T) {
		dir := t.TempDir()
		logs := new(syncBuffer)
		store := newUsageStore(dir, testRelayLog(logs), nil)
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageWrite(t, dir, usageName, "not JSON\n")
		if _, err := store.Load(); err == nil {
			t.Fatal("Load = nil error, want a restored warning")
		}
		lines := decodedLines([]byte(logs.String()))
		if got := countLines(lines, "relay: usage file unreadable", nil); got != 1 {
			t.Fatalf("unreadable lines = %d, want 1: %s", got, logs.String())
		}
		line := usageFirstLine(lines, "relay: usage file unreadable")
		if line == nil {
			t.Fatalf("no unreadable line: %s", logs.String())
		}
		if got, _ := line["file"].(string); got != filepath.Join(dir, usageName) {
			t.Errorf("file = %q, want %q", got, filepath.Join(dir, usageName))
		}
		if got, _ := line["reason"].(string); got != "does not parse" {
			t.Errorf("reason = %q, want %q", got, "does not parse")
		}
		if got, _ := line["set_aside"].(string); !strings.HasPrefix(got, usageName+".unreadable-") {
			t.Errorf("set_aside = %q, want a set-aside name", got)
		}
	})
	t.Run("both damaged", func(t *testing.T) {
		dir := t.TempDir()
		logs := new(syncBuffer)
		store := newUsageStore(dir, testRelayLog(logs), nil)
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageWrite(t, dir, usageName, "not JSON\n")
		usageWrite(t, dir, usageBackupName, "not JSON\n")
		if _, err := store.Load(); err == nil {
			t.Fatal("Load = nil error, want a reset warning")
		}
		lines := decodedLines([]byte(logs.String()))
		if got := countLines(lines, "relay: usage file unreadable", nil); got != 2 {
			t.Fatalf("unreadable lines = %d, want 2: %s", got, logs.String())
		}
	})
}

// TestUsageStoreFailedSaveRecovers checks that a failed save writes its error
// line and the next save succeeds.
func TestUsageStoreFailedSaveRecovers(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	logs := new(syncBuffer)
	store := newUsageStore(dir, testRelayLog(logs), nil)
	snapshot := usageExpectedSample()
	if err := store.Save(snapshot); err == nil {
		t.Fatal("Save into a missing directory = nil, want an error")
	}
	lines := decodedLines([]byte(logs.String()))
	if got := countLines(lines, "relay: cannot save usage", nil); got != 1 {
		t.Fatalf("save error lines = %d, want 1: %s", got, logs.String())
	}
	line := usageFirstLine(lines, "relay: cannot save usage")
	if line == nil {
		t.Fatalf("no save error line: %s", logs.String())
	}
	if got, _ := line["file"].(string); got != filepath.Join(dir, usageName) {
		t.Errorf("file = %q, want %q", got, filepath.Join(dir, usageName))
	}

	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("create the data directory: %v", err)
	}
	if err := store.Save(snapshot); err != nil {
		t.Fatalf("Save after creating the directory: %v", err)
	}
	got, err := store.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !reflect.DeepEqual(got, snapshot) {
		t.Fatalf("Load = %+v, want %+v", got, snapshot)
	}
}

// usageSaveSnapshot writes snapshot through a store with no user filtering.
func usageSaveSnapshot(t *testing.T, dir string, snapshot relayserver.UsageSnapshot) {
	t.Helper()
	if err := newUsageStore(dir, testRelayLog(io.Discard), nil).Save(snapshot); err != nil {
		t.Fatalf("save the usage snapshot: %v", err)
	}
}

// usageFirstLine returns the first decoded line whose msg is msg.
func usageFirstLine(lines []map[string]any, msg string) map[string]any {
	for _, line := range lines {
		if got, _ := line["msg"].(string); got == msg {
			return line
		}
	}
	return nil
}

// usageLoadLog loads dir through a store that captures its log and returns the
// snapshot, the captured log and the error.
func usageLoadLog(t *testing.T, dir string) (relayserver.UsageSnapshot, string, error) {
	t.Helper()
	logs := new(syncBuffer)
	snapshot, err := newUsageStore(dir, testRelayLog(logs), nil).Load()
	return snapshot, logs.String(), err
}

// usageContains reports whether names holds want.
func usageContains(names []string, want string) bool {
	for _, name := range names {
		if name == want {
			return true
		}
	}
	return false
}

// TestUsageStorePrunesSetAsides checks that Load writes the unreadable line,
// then keeps the newest three set-asides of each name, counted separately, with
// the set-aside a line names among them.
func TestUsageStorePrunesSetAsides(t *testing.T) {
	t.Run("one name", func(t *testing.T) {
		dir := t.TempDir()
		logs := new(syncBuffer)
		store := newUsageStore(dir, testRelayLog(logs), nil)
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageSaveSnapshot(t, dir, usageExpectedSample())
		old := usagePlantSetAsides(t, dir, usageName, usageSetAsideStamps(4))
		usageWrite(t, dir, usageName, "not JSON\n")

		realRemove := removeSetAsideUsage
		removeSetAsideUsage = func(path string) error {
			if !strings.Contains(logs.String(), "relay: usage file unreadable") {
				t.Errorf("the removal of %s ran before the unreadable line: %s", path, logs.String())
			}
			return realRemove(path)
		}
		defer func() { removeSetAsideUsage = realRemove }()

		snapshot, err := store.Load()
		if err == nil || !errors.Is(err, relayserver.ErrUsageRestored) {
			t.Fatalf("Load error = %v, want one matching ErrUsageRestored", err)
		}
		if !reflect.DeepEqual(snapshot, usageExpectedSample()) {
			t.Fatalf("Load = %+v, want the backup's %+v", snapshot, usageExpectedSample())
		}
		kept := usageSetAsideNames(t, dir, usageName)
		if len(kept) != usageSetAsideKeep {
			t.Fatalf("usage.json set-asides are %v, want %d", kept, usageSetAsideKeep)
		}
		line := usageFirstLine(decodedLines([]byte(logs.String())), "relay: usage file unreadable")
		if line == nil {
			t.Fatalf("no unreadable line: %s", logs.String())
		}
		setAside, _ := line["set_aside"].(string)
		if !usageContains(kept, setAside) {
			t.Fatalf("the set-aside the line names, %q, is not among the kept %v", setAside, kept)
		}
		for _, name := range old[:len(old)-usageSetAsideKeep+1] {
			if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
				t.Fatalf("the old set-aside %s was not removed: %v", name, err)
			}
		}
	})

	t.Run("both names", func(t *testing.T) {
		dir := t.TempDir()
		stamps := usageSetAsideStamps(4)
		usagePlantSetAsides(t, dir, usageName, stamps)
		usagePlantSetAsides(t, dir, usageBackupName, stamps)
		usageWrite(t, dir, usageName, "not JSON\n")
		usageWrite(t, dir, usageBackupName, "also not JSON\n")

		if _, _, err := usageLoadLog(t, dir); err == nil || errors.Is(err, relayserver.ErrUsageRestored) {
			t.Fatalf("Load error = %v, want one not matching ErrUsageRestored", err)
		}
		if got := usageSetAsideNames(t, dir, usageName); len(got) != usageSetAsideKeep {
			t.Errorf("usage.json set-asides are %v, want %d", got, usageSetAsideKeep)
		}
		if got := usageSetAsideNames(t, dir, usageBackupName); len(got) != usageSetAsideKeep {
			t.Errorf("usage.json.bak set-asides are %v, want %d", got, usageSetAsideKeep)
		}
	})
}

// TestUsageStorePruneFailureLogged checks that a set-aside that cannot be
// removed is logged and does not change what Load returns.
func TestUsageStorePruneFailureLogged(t *testing.T) {
	baseline := func() (relayserver.UsageSnapshot, error) {
		dir := t.TempDir()
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usageSaveSnapshot(t, dir, usageExpectedSample())
		usagePlantSetAsides(t, dir, usageName, usageSetAsideStamps(4))
		usageWrite(t, dir, usageName, "not JSON\n")
		snapshot, _, err := usageLoadLog(t, dir)
		return snapshot, err
	}
	wantSnapshot, wantErr := baseline()
	if wantErr == nil || !errors.Is(wantErr, relayserver.ErrUsageRestored) {
		t.Fatalf("the baseline Load error = %v, want one matching ErrUsageRestored", wantErr)
	}

	dir := t.TempDir()
	usageSaveSnapshot(t, dir, usageExpectedSample())
	usageSaveSnapshot(t, dir, usageExpectedSample())
	usagePlantSetAsides(t, dir, usageName, usageSetAsideStamps(4))
	usageWrite(t, dir, usageName, "not JSON\n")

	logs := new(syncBuffer)
	store := newUsageStore(dir, testRelayLog(logs), nil)
	removeErr := errors.New("injected remove failure")
	realRemove := removeSetAsideUsage
	removeSetAsideUsage = func(string) error { return removeErr }
	defer func() { removeSetAsideUsage = realRemove }()
	snapshot, err := store.Load()
	removeSetAsideUsage = realRemove

	if err == nil || !errors.Is(err, relayserver.ErrUsageRestored) {
		t.Fatalf("Load with a failed removal error = %v, want one matching ErrUsageRestored", err)
	}
	if !reflect.DeepEqual(snapshot, wantSnapshot) {
		t.Errorf("Load = %+v, want the same as without the failed removal, %+v", snapshot, wantSnapshot)
	}
	line := usageFirstLine(decodedLines([]byte(logs.String())), "relay: cannot remove set-aside usage file")
	if line == nil {
		t.Fatalf("no removal failure line: %s", logs.String())
	}
	if got, _ := line["level"].(string); got != "WARN" {
		t.Errorf("level = %q, want WARN", got)
	}
	if _, ok := line["error"].(string); !ok {
		t.Errorf("the removal failure line has no error: %+v", line)
	}
	file, _ := line["file"].(string)
	if file == filepath.Join(dir, usageName) {
		t.Errorf("file = %q, want the set-aside that could not be removed", file)
	}
	if base := filepath.Base(file); !strings.HasPrefix(base, usageName+".unreadable-") {
		t.Errorf("file = %q, want a set-aside name", file)
	}
}

// TestUsageStorePruneListFailureLogged checks that a failure to list the data
// directory is logged as a listing failure, not as a removal failure.
func TestUsageStorePruneListFailureLogged(t *testing.T) {
	logs := new(syncBuffer)
	store := newUsageStore(filepath.Join(t.TempDir(), "missing"), testRelayLog(logs), nil)
	store.pruneSetAsides([]string{usageName}, nil)

	lines := decodedLines([]byte(logs.String()))
	if got := countLines(lines, "relay: cannot remove set-aside usage file", nil); got != 0 {
		t.Errorf("removal failure lines = %d, want none: %s", got, logs.String())
	}
	line := usageFirstLine(lines, "relay: cannot list usage directory")
	if line == nil {
		t.Fatalf("no listing failure line: %s", logs.String())
	}
	if got, _ := line["level"].(string); got != "WARN" {
		t.Errorf("level = %q, want WARN", got)
	}
	if got, _ := line["dir"].(string); got != store.dir {
		t.Errorf("dir = %q, want %q", got, store.dir)
	}
}

// TestUsageStoreKeepsSetAsideMadeByLoad checks that the set-aside a load makes
// is never pruned, even when other set-asides carry newer stamps that would
// otherwise push it out of the newest three.
func TestUsageStoreKeepsSetAsideMadeByLoad(t *testing.T) {
	dir := t.TempDir()
	logs := new(syncBuffer)
	store := newUsageStore(dir, testRelayLog(logs), nil)
	usageSaveSnapshot(t, dir, usageExpectedSample())
	usageSaveSnapshot(t, dir, usageExpectedSample())
	future := make([]string, 4)
	base := time.Now().UTC().Add(time.Hour)
	for i := range future {
		future[i] = base.Add(time.Duration(i) * time.Minute).Format(usageSetAsideLayout)
	}
	usagePlantSetAsides(t, dir, usageName, future)
	usageWrite(t, dir, usageName, "not JSON\n")

	if _, err := store.Load(); err == nil || !errors.Is(err, relayserver.ErrUsageRestored) {
		t.Fatalf("Load error = %v, want one matching ErrUsageRestored", err)
	}
	line := usageFirstLine(decodedLines([]byte(logs.String())), "relay: usage file unreadable")
	if line == nil {
		t.Fatalf("no unreadable line: %s", logs.String())
	}
	setAside, _ := line["set_aside"].(string)
	if setAside == "" {
		t.Fatalf("the unreadable line names no set-aside: %s", logs.String())
	}
	if _, err := os.Lstat(filepath.Join(dir, setAside)); err != nil {
		t.Errorf("the set-aside the load made, %s, was removed: %v", setAside, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, future[0])); !os.IsNotExist(err) {
		t.Errorf("the oldest planted set-aside %s was not removed: %v", future[0], err)
	}
}

// TestUsageStoreNoPruneWithoutSetAside checks that a load that sets nothing
// aside removes nothing even when more than three old set-asides exist.
func TestUsageStoreNoPruneWithoutSetAside(t *testing.T) {
	dir := t.TempDir()
	usageSaveSnapshot(t, dir, usageExpectedSample())
	old := usagePlantSetAsides(t, dir, usageName, usageSetAsideStamps(5))

	snapshot, logText, err := usageLoadLog(t, dir)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !reflect.DeepEqual(snapshot, usageExpectedSample()) {
		t.Fatalf("Load = %+v, want %+v", snapshot, usageExpectedSample())
	}
	if got := usageSetAsideNames(t, dir, usageName); len(got) != len(old) {
		t.Errorf("set-asides are %v, want all %d left in place", got, len(old))
	}
	if usageFirstLine(decodedLines([]byte(logText)), "relay: cannot remove set-aside usage file") != nil {
		t.Errorf("a load that set nothing aside wrote a removal line: %s", logText)
	}
}

// TestUsageStoreKeepsFewerThanThreeSetAsides checks that a set-aside that takes
// the count to three removes nothing.
func TestUsageStoreKeepsFewerThanThreeSetAsides(t *testing.T) {
	dir := t.TempDir()
	usageSaveSnapshot(t, dir, usageExpectedSample())
	usageSaveSnapshot(t, dir, usageExpectedSample())
	old := usagePlantSetAsides(t, dir, usageName, usageSetAsideStamps(2))
	usageWrite(t, dir, usageName, "not JSON\n")

	if _, _, err := usageLoadLog(t, dir); err == nil || !errors.Is(err, relayserver.ErrUsageRestored) {
		t.Fatalf("Load error = %v, want one matching ErrUsageRestored", err)
	}
	for _, name := range old {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("the set-aside %s was removed: %v", name, err)
		}
	}
	if got := usageSetAsideNames(t, dir, usageName); len(got) != usageSetAsideKeep {
		t.Errorf("set-asides are %v, want the two planted and the new one", got)
	}
}
