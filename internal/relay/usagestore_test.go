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
