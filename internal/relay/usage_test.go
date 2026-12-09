package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

// usageSample returns a usage file with every field set.
func usageSample() usageFile {
	return usageFile{
		Format:  1,
		SavedAt: time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC),
		Relay: usageRelay{
			Since:                    time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC),
			BytesForwarded:           98765432100,
			RelayedConnectionsOpened: 4211,
		},
		Users: map[string]usageUser{
			"alice": {
				Since:                    time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC),
				BytesSent:                123456789,
				RelayedConnectionsOpened: 37,
				ThrottledMS:              5120,
				QuotaPeriodStart:         time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
				QuotaUsed:                2345678,
			},
		},
	}
}

// usageWrite writes body to the named usage file in dir.
func usageWrite(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// usageSetAsideFiles returns the names of the files set aside in dir.
func usageSetAsideFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	var names []string
	for _, entry := range entries {
		if strings.Contains(entry.Name(), ".unreadable-") {
			names = append(names, entry.Name())
		}
	}
	return names
}

// TestUsageSaveLoad checks that a saved file loads with the same counters.
func TestUsageSaveLoad(t *testing.T) {
	dir := t.TempDir()
	want := usageSample()
	if err := saveUsage(dir, want); err != nil {
		t.Fatalf("save usage: %v", err)
	}
	info, err := os.Stat(filepath.Join(dir, "usage.json"))
	if err != nil {
		t.Fatalf("stat usage.json: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("usage.json mode is %04o, want 0600", perm)
	}
	got, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageCurrent {
		t.Fatalf("origin kind is %v, want current", origin.Kind)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("loaded %+v, want %+v", got, want)
	}
}

// TestUsageFileShape checks the JSON field names, the format and the time
// format.
func TestUsageFileShape(t *testing.T) {
	dir := t.TempDir()
	u := usageSample()
	u.SavedAt = u.SavedAt.Add(750 * time.Millisecond)
	if err := saveUsage(dir, u); err != nil {
		t.Fatalf("save usage: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "usage.json"))
	if err != nil {
		t.Fatalf("read usage.json: %v", err)
	}
	if strings.Contains(string(data), ".750") {
		t.Fatalf("saved_at holds a fractional second: %s", data)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parse usage.json: %v", err)
	}
	if doc["format"] != float64(1) {
		t.Fatalf("format is %v, want 1", doc["format"])
	}
	if doc["saved_at"] != "2026-12-05T10:15:00Z" {
		t.Fatalf("saved_at is %v, want 2026-12-05T10:15:00Z", doc["saved_at"])
	}
	relay, ok := doc["relay"].(map[string]any)
	if !ok {
		t.Fatalf("relay is %T, want an object", doc["relay"])
	}
	for _, key := range []string{"since", "bytes_forwarded", "relayed_connections_opened"} {
		if _, ok := relay[key]; !ok {
			t.Fatalf("relay has no %s", key)
		}
	}
	users, ok := doc["users"].(map[string]any)
	if !ok {
		t.Fatalf("users is %T, want an object", doc["users"])
	}
	alice, ok := users["alice"].(map[string]any)
	if !ok {
		t.Fatalf("users.alice is %T, want an object", users["alice"])
	}
	for _, key := range []string{"since", "bytes_sent", "relayed_connections_opened", "throttled_ms", "quota_period_start", "quota_used"} {
		if _, ok := alice[key]; !ok {
			t.Fatalf("alice has no %s", key)
		}
	}
}

// TestUsageSaveTimesUTC checks that saved times are converted to UTC.
func TestUsageSaveTimesUTC(t *testing.T) {
	dir := t.TempDir()
	zone := time.FixedZone("UTC+2", 2*60*60)
	u := usageSample()
	u.SavedAt = time.Date(2026, 12, 5, 12, 15, 0, 750_000_000, zone)
	u.Relay.Since = time.Date(2026, 11, 1, 10, 0, 0, 0, zone)
	user := u.Users["alice"]
	user.Since = u.Relay.Since
	user.QuotaPeriodStart = time.Date(2026, 12, 1, 2, 0, 0, 0, zone)
	u.Users["alice"] = user
	if err := saveUsage(dir, u); err != nil {
		t.Fatalf("save usage: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "usage.json"))
	if err != nil {
		t.Fatalf("read usage.json: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parse usage.json: %v", err)
	}
	relay, ok := doc["relay"].(map[string]any)
	if !ok {
		t.Fatalf("relay is %T, want an object", doc["relay"])
	}
	users, ok := doc["users"].(map[string]any)
	if !ok {
		t.Fatalf("users is %T, want an object", doc["users"])
	}
	alice, ok := users["alice"].(map[string]any)
	if !ok {
		t.Fatalf("users.alice is %T, want an object", users["alice"])
	}
	for _, field := range []struct {
		name string
		got  any
		want string
	}{
		{"saved_at", doc["saved_at"], "2026-12-05T10:15:00Z"},
		{"relay.since", relay["since"], "2026-11-01T08:00:00Z"},
		{"alice.since", alice["since"], "2026-11-01T08:00:00Z"},
		{"alice.quota_period_start", alice["quota_period_start"], "2026-12-01T00:00:00Z"},
	} {
		if field.got != field.want {
			t.Fatalf("%s is %v, want %s", field.name, field.got, field.want)
		}
	}
}

// TestUsageWritesFormatOne checks that a usage file set to another format is
// written as format 1.
func TestUsageWritesFormatOne(t *testing.T) {
	dir := t.TempDir()
	u := usageSample()
	u.Format = 2
	if err := saveUsage(dir, u); err != nil {
		t.Fatalf("save usage: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "usage.json"))
	if err != nil {
		t.Fatalf("read usage.json: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parse usage.json: %v", err)
	}
	if doc["format"] != float64(1) {
		t.Fatalf("format is %v, want 1", doc["format"])
	}
}

// TestUsageQuotaPeriodOmitted checks that a zero quota period start is left
// out and quota_used is kept.
func TestUsageQuotaPeriodOmitted(t *testing.T) {
	dir := t.TempDir()
	u := usageSample()
	user := u.Users["alice"]
	user.QuotaPeriodStart = time.Time{}
	u.Users["alice"] = user
	if err := saveUsage(dir, u); err != nil {
		t.Fatalf("save usage: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "usage.json"))
	if err != nil {
		t.Fatalf("read usage.json: %v", err)
	}
	if strings.Contains(string(data), "quota_period_start") {
		t.Fatalf("usage.json holds a zero quota_period_start: %s", data)
	}
	if !strings.Contains(string(data), "quota_used") {
		t.Fatalf("usage.json has no quota_used: %s", data)
	}
}

// TestUsageBackup checks that the second save keeps the first save as the
// backup.
func TestUsageBackup(t *testing.T) {
	dir := t.TempDir()
	first := usageSample()
	if err := saveUsage(dir, first); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	second := usageSample()
	second.Relay.BytesForwarded = 1
	second.SavedAt = first.SavedAt.Add(time.Minute)
	if err := saveUsage(dir, second); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "usage.json.bak"))
	if err != nil {
		t.Fatalf("read the backup: %v", err)
	}
	backup, err := decodeUsage(data)
	if err != nil {
		t.Fatalf("decode the backup: %v", err)
	}
	if !reflect.DeepEqual(backup, first) {
		t.Fatalf("backup is %+v, want %+v", backup, first)
	}
}

// TestUsageFresh checks that neither file gives zero counts without a
// warning.
func TestUsageFresh(t *testing.T) {
	got, origin, err := loadUsage(t.TempDir())
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageFresh {
		t.Fatalf("origin kind is %v, want fresh", origin.Kind)
	}
	if len(origin.Unusable) != 0 {
		t.Fatalf("origin reports %d unusable files, want none", len(origin.Unusable))
	}
	if !reflect.DeepEqual(got, usageFile{}) {
		t.Fatalf("loaded %+v, want zero counts", got)
	}
}

// TestUsageRestoredFromBadCurrent checks that a bad usage.json restores the
// backup and is set aside.
func TestUsageRestoredFromBadCurrent(t *testing.T) {
	dir := t.TempDir()
	first := usageSample()
	if err := saveUsage(dir, first); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	second := usageSample()
	second.Relay.BytesForwarded = 1
	if err := saveUsage(dir, second); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	usageWrite(t, dir, "usage.json", "not JSON\n")
	got, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageRestored {
		t.Fatalf("origin kind is %v, want restored", origin.Kind)
	}
	if !reflect.DeepEqual(got, first) {
		t.Fatalf("restored %+v, want %+v", got, first)
	}
	if len(origin.Unusable) != 1 || origin.Unusable[0].Reason != "does not parse" {
		t.Fatalf("origin is %+v, want one file that does not parse", origin)
	}
	if setAside := usageSetAsideFiles(t, dir); len(setAside) != 1 {
		t.Fatalf("set-aside files are %v, want one", setAside)
	}
}

// TestUsageSetAsideName checks that a set-aside file's name holds a parseable
// UTC time.
func TestUsageSetAsideName(t *testing.T) {
	dir := t.TempDir()
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	usageWrite(t, dir, "usage.json", "not JSON\n")
	_, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if len(origin.Unusable) != 1 {
		t.Fatalf("origin reports %d unusable files, want one", len(origin.Unusable))
	}
	setAside := origin.Unusable[0].SetAside
	name := filepath.Base(setAside)
	const prefix = "usage.json.unreadable-"
	if !strings.HasPrefix(name, prefix) {
		t.Fatalf("set-aside name %q does not begin with %q", name, prefix)
	}
	stamp := strings.TrimPrefix(name, prefix)
	if !regexp.MustCompile(`^\d{8}T\d{6}Z$`).MatchString(stamp) {
		t.Fatalf("set-aside name %q does not hold a UTC time", name)
	}
	if _, err := time.Parse("20060102T150405Z", stamp); err != nil {
		t.Fatalf("set-aside time %q does not parse: %v", stamp, err)
	}
	if _, err := os.Stat(setAside); err != nil {
		t.Fatalf("the set-aside file is missing: %v", err)
	}
}

// TestUsageRestoredFromBadContents checks that a format 2 or negative current
// file restores the backup with its reason.
func TestUsageRestoredFromBadContents(t *testing.T) {
	cases := []struct {
		name   string
		body   string
		reason string
	}{
		{"format two", `{"format":2}`, "has a format other than 1"},
		{"negative counter", `{"format":1,"relay":{"bytes_forwarded":-1}}`, "has a negative counter"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			first := usageSample()
			if err := saveUsage(dir, first); err != nil {
				t.Fatalf("save the first usage: %v", err)
			}
			if err := saveUsage(dir, usageSample()); err != nil {
				t.Fatalf("save the second usage: %v", err)
			}
			usageWrite(t, dir, "usage.json", tc.body)
			got, origin, err := loadUsage(dir)
			if err != nil {
				t.Fatalf("load usage: %v", err)
			}
			if origin.Kind != usageRestored {
				t.Fatalf("origin kind is %v, want restored", origin.Kind)
			}
			if !reflect.DeepEqual(got, first) {
				t.Fatalf("restored %+v, want %+v", got, first)
			}
			if len(origin.Unusable) != 1 || origin.Unusable[0].Reason != tc.reason {
				t.Fatalf("origin is %+v, want one file with reason %q", origin, tc.reason)
			}
		})
	}
}

// TestUsageMissingCurrentWithBackup checks that a missing usage.json restores
// the backup.
func TestUsageMissingCurrentWithBackup(t *testing.T) {
	dir := t.TempDir()
	first := usageSample()
	if err := saveUsage(dir, first); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, "usage.json")); err != nil {
		t.Fatalf("remove usage.json: %v", err)
	}
	got, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageRestored {
		t.Fatalf("origin kind is %v, want restored", origin.Kind)
	}
	if !reflect.DeepEqual(got, first) {
		t.Fatalf("restored %+v, want %+v", got, first)
	}
	if len(origin.Unusable) != 0 {
		t.Fatalf("origin reports %d unusable files, want none", len(origin.Unusable))
	}
}

// TestUsageBothUnusable checks that two bad files reset the counters and are
// both set aside.
func TestUsageBothUnusable(t *testing.T) {
	dir := t.TempDir()
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	usageWrite(t, dir, "usage.json", "not JSON\n")
	usageWrite(t, dir, "usage.json.bak", "also not JSON\n")
	got, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageReset {
		t.Fatalf("origin kind is %v, want reset", origin.Kind)
	}
	if !reflect.DeepEqual(got, usageFile{}) {
		t.Fatalf("loaded %+v, want zero counts", got)
	}
	if len(origin.Unusable) != 2 {
		t.Fatalf("origin reports %d unusable files, want two", len(origin.Unusable))
	}
	if first, second := origin.Unusable[0].SetAside, origin.Unusable[1].SetAside; strings.TrimPrefix(first, origin.Unusable[0].Path+".unreadable-") != strings.TrimPrefix(second, origin.Unusable[1].Path+".unreadable-") {
		t.Fatalf("set-aside names use different times: %s and %s", first, second)
	}
	if setAside := usageSetAsideFiles(t, dir); len(setAside) != 2 {
		t.Fatalf("set-aside files are %v, want two", setAside)
	}
}

// TestUsageReasonsNameNoContent checks that a returned reason never quotes the
// file's content.
func TestUsageReasonsNameNoContent(t *testing.T) {
	dir := t.TempDir()
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	usageWrite(t, dir, "usage.json", `{"format":1,"saved_at":"SECRETVALUE"}`+"\n")
	_, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if len(origin.Unusable) != 1 || origin.Unusable[0].Reason != "does not parse" {
		t.Fatalf("origin is %+v, want one file that does not parse", origin)
	}
	for _, unusable := range origin.Unusable {
		if strings.Contains(unusable.Reason, "SECRETVALUE") {
			t.Fatalf("the reason quotes the content: %q", unusable.Reason)
		}
	}
}

// TestUsageSymlinkUnusable checks that a symbolic link counts as unusable and
// is set aside without following it.
func TestUsageSymlinkUnusable(t *testing.T) {
	dir := t.TempDir()
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	target := filepath.Join(t.TempDir(), "target")
	data, err := os.ReadFile(filepath.Join(dir, "usage.json.bak"))
	if err != nil {
		t.Fatalf("read the backup: %v", err)
	}
	if err := os.WriteFile(target, data, 0o600); err != nil {
		t.Fatalf("write the target: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, "usage.json")); err != nil {
		t.Fatalf("remove usage.json: %v", err)
	}
	if err := os.Symlink(target, filepath.Join(dir, "usage.json")); err != nil {
		t.Fatalf("create the symbolic link: %v", err)
	}
	_, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageRestored {
		t.Fatalf("origin kind is %v, want restored", origin.Kind)
	}
	if len(origin.Unusable) != 1 || origin.Unusable[0].Reason != "not a regular file" {
		t.Fatalf("origin is %+v, want one file that is not a regular file", origin)
	}
	if _, err := os.Lstat(filepath.Join(dir, "usage.json")); !os.IsNotExist(err) {
		t.Fatalf("the symbolic link was not set aside: %v", err)
	}
	if _, err := os.ReadFile(target); err != nil {
		t.Fatalf("the target was changed: %v", err)
	}
}

// TestUsageTooLarge checks that a file larger than 16 MiB is unusable.
func TestUsageTooLarge(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "usage.json"))
	if err != nil {
		t.Fatalf("create usage.json: %v", err)
	}
	if err := f.Truncate(16<<20 + 1); err != nil {
		t.Fatalf("truncate usage.json: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close usage.json: %v", err)
	}
	_, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageReset {
		t.Fatalf("origin kind is %v, want reset", origin.Kind)
	}
	if len(origin.Unusable) != 1 || origin.Unusable[0].Reason != "larger than 16 MiB" {
		t.Fatalf("origin is %+v, want one file larger than 16 MiB", origin)
	}
}

// TestUsageDirectory checks that a directory at the file's path is unusable.
func TestUsageDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "usage.json"), 0o700); err != nil {
		t.Fatalf("create the directory: %v", err)
	}
	_, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if len(origin.Unusable) != 1 || origin.Unusable[0].Reason != "not a regular file" {
		t.Fatalf("origin is %+v, want one file that is not a regular file", origin)
	}
}

// TestUsageTempFilesRemoved checks that a load removes the writer's leftover
// temporary files.
func TestUsageTempFilesRemoved(t *testing.T) {
	dir := t.TempDir()
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save usage: %v", err)
	}
	leftovers := []string{".usage.json.0123abcd.tmp", ".usage.json.bak.0123abcd.tmp"}
	for _, name := range leftovers {
		usageWrite(t, dir, name, "x")
	}
	if _, _, err := loadUsage(dir); err != nil {
		t.Fatalf("load usage: %v", err)
	}
	for _, name := range leftovers {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("%s was not removed: %v", name, err)
		}
	}
}

// TestUsageRestoredWhenSetAsideFails checks that a current file that cannot be
// renamed aside still restores the usable backup and records the failure.
func TestUsageRestoredWhenSetAsideFails(t *testing.T) {
	dir := t.TempDir()
	first := usageSample()
	if err := saveUsage(dir, first); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	usageWrite(t, dir, "usage.json", "not JSON\n")
	backupBefore, err := os.ReadFile(filepath.Join(dir, "usage.json.bak"))
	if err != nil {
		t.Fatalf("read the backup: %v", err)
	}
	renameErr := errors.New("injected rename failure")
	realRename := renameUsageFile
	renameUsageFile = func(string, string) error { return renameErr }
	defer func() { renameUsageFile = realRename }()
	got, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageRestored {
		t.Fatalf("origin kind is %v, want restored", origin.Kind)
	}
	if !reflect.DeepEqual(got, first) {
		t.Fatalf("restored %+v, want %+v", got, first)
	}
	if len(origin.Unusable) != 1 {
		t.Fatalf("origin reports %d unusable files, want one", len(origin.Unusable))
	}
	entry := origin.Unusable[0]
	if entry.Reason != "does not parse" {
		t.Fatalf("unusable reason is %q, want %q", entry.Reason, "does not parse")
	}
	if entry.SetAside != "" {
		t.Fatalf("unusable SetAside is %q, want empty", entry.SetAside)
	}
	if entry.SetAsideErr != renameErr.Error() {
		t.Fatalf("unusable SetAsideErr is %q, want %q", entry.SetAsideErr, renameErr.Error())
	}
	if _, err := os.Lstat(filepath.Join(dir, "usage.json")); err != nil {
		t.Fatalf("the unusable current file was removed: %v", err)
	}
	renameUsageFile = realRename
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save usage: %v", err)
	}
	backupAfter, err := os.ReadFile(filepath.Join(dir, "usage.json.bak"))
	if err != nil {
		t.Fatalf("read the backup after a save: %v", err)
	}
	if !bytes.Equal(backupAfter, backupBefore) {
		t.Fatalf("the save replaced the usable backup with the unusable current file")
	}
}

// TestUsageBothUnusableWhenSecondSetAsideFails checks that a failed second
// set-aside keeps the first file's entry.
func TestUsageBothUnusableWhenSecondSetAsideFails(t *testing.T) {
	dir := t.TempDir()
	usageWrite(t, dir, "usage.json", "not JSON\n")
	usageWrite(t, dir, "usage.json.bak", "also not JSON\n")
	renameErr := errors.New("injected rename failure")
	realRename := renameUsageFile
	calls := 0
	renameUsageFile = func(oldpath, newpath string) error {
		calls++
		if calls == 2 {
			return renameErr
		}
		return realRename(oldpath, newpath)
	}
	defer func() { renameUsageFile = realRename }()
	got, origin, err := loadUsage(dir)
	if err != nil {
		t.Fatalf("load usage: %v", err)
	}
	if origin.Kind != usageReset {
		t.Fatalf("origin kind is %v, want reset", origin.Kind)
	}
	if !reflect.DeepEqual(got, usageFile{}) {
		t.Fatalf("loaded %+v, want zero counts", got)
	}
	if len(origin.Unusable) != 2 {
		t.Fatalf("origin reports %d unusable files, want two", len(origin.Unusable))
	}
	if first := origin.Unusable[0]; first.SetAside == "" || first.SetAsideErr != "" {
		t.Fatalf("first entry is %+v, want a set-aside name", first)
	}
	second := origin.Unusable[1]
	if second.SetAside != "" {
		t.Fatalf("second entry SetAside is %q, want empty", second.SetAside)
	}
	if second.SetAsideErr != renameErr.Error() {
		t.Fatalf("second entry SetAsideErr is %q, want %q", second.SetAsideErr, renameErr.Error())
	}
	if setAside := usageSetAsideFiles(t, dir); len(setAside) != 1 {
		t.Fatalf("set-aside files are %v, want one", setAside)
	}
}

// TestUsageSaveKeepsUsableBackupOverUnusableCurrent checks that a save never
// replaces a usable backup with an unusable current file.
func TestUsageSaveKeepsUsableBackupOverUnusableCurrent(t *testing.T) {
	dir := t.TempDir()
	first := usageSample()
	if err := saveUsage(dir, first); err != nil {
		t.Fatalf("save the first usage: %v", err)
	}
	if err := saveUsage(dir, usageSample()); err != nil {
		t.Fatalf("save the second usage: %v", err)
	}
	usageWrite(t, dir, "usage.json", "not JSON\n")
	backupBefore, err := os.ReadFile(filepath.Join(dir, "usage.json.bak"))
	if err != nil {
		t.Fatalf("read the backup: %v", err)
	}
	third := usageSample()
	third.Relay.BytesForwarded = 7
	if err := saveUsage(dir, third); err != nil {
		t.Fatalf("save the third usage: %v", err)
	}
	backupAfter, err := os.ReadFile(filepath.Join(dir, "usage.json.bak"))
	if err != nil {
		t.Fatalf("read the backup after the save: %v", err)
	}
	if !bytes.Equal(backupAfter, backupBefore) {
		t.Fatalf("the save replaced the usable backup with the unusable current file")
	}
	data, err := os.ReadFile(filepath.Join(dir, "usage.json"))
	if err != nil {
		t.Fatalf("read usage.json: %v", err)
	}
	got, err := decodeUsage(data)
	if err != nil {
		t.Fatalf("decode usage.json: %v", err)
	}
	if !reflect.DeepEqual(got, third) {
		t.Fatalf("usage.json holds %+v, want %+v", got, third)
	}
}

func TestUsageDecodeErrors(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{"garbage", "not JSON", "does not parse"},
		{"format two", `{"format":2}`, "has a format other than 1"},
		{"no format", `{}`, "has a format other than 1"},
		{"negative relay", `{"format":1,"relay":{"bytes_forwarded":-1}}`, "has a negative counter"},
		{"negative user", `{"format":1,"users":{"alice":{"quota_used":-1}}}`, "has a negative counter"},
		{"negative throttled", `{"format":1,"users":{"alice":{"throttled_ms":-1}}}`, "has a negative counter"},
		{"wrong type", `{"format":"1"}`, "does not parse"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decodeUsage([]byte(tc.body))
			if err == nil || err.Error() != tc.want {
				t.Fatalf("error is %v, want %q", err, tc.want)
			}
		})
	}
	data, err := json.Marshal(usageSample())
	if err != nil {
		t.Fatalf("marshal the sample: %v", err)
	}
	data = append(data[:len(data)-1], []byte(`,"unknown":true}`)...)
	if _, err := decodeUsage(data); err != nil {
		t.Fatalf("an unknown field was refused: %v", err)
	}
}

// usageSetAsideStamps returns n stamps in ascending time order, all older than
// any set-aside a load writes now, so a load's new set-aside is the newest.
func usageSetAsideStamps(n int) []string {
	stamps := make([]string, n)
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := range stamps {
		stamps[i] = base.Add(time.Duration(i) * time.Minute).Format(usageSetAsideLayout)
	}
	return stamps
}

// usagePlantSetAsides writes one set-aside file per stamp under
// <name>.unreadable-<stamp> and returns their names in sorted order.
func usagePlantSetAsides(t *testing.T, dir, name string, stamps []string) []string {
	t.Helper()
	names := make([]string, len(stamps))
	for i, stamp := range stamps {
		fileName := name + ".unreadable-" + stamp
		usageWrite(t, dir, fileName, "old contents")
		names[i] = fileName
	}
	sort.Strings(names)
	return names
}

// usagePlantSetAsideDir creates a directory named <name>.unreadable-<stamp>
// and returns its name.
func usagePlantSetAsideDir(t *testing.T, dir, name, stamp string) string {
	t.Helper()
	fileName := name + ".unreadable-" + stamp
	if err := os.Mkdir(filepath.Join(dir, fileName), 0o700); err != nil {
		t.Fatalf("create the set-aside directory %s: %v", fileName, err)
	}
	return fileName
}

// usageSetAsideNames returns the sorted names in dir of the regular files named
// exactly <name>.unreadable-<UTC time in usageSetAsideLayout>.
func usageSetAsideNames(t *testing.T, dir, name string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	prefix := name + ".unreadable-"
	var names []string
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		stamp, ok := strings.CutPrefix(entry.Name(), prefix)
		if !ok {
			continue
		}
		parsed, err := time.Parse(usageSetAsideLayout, stamp)
		if err != nil || parsed.Format(usageSetAsideLayout) != stamp {
			continue
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names
}

// TestUsagePruneSetAside checks that only the newest three regular set-aside
// files of a name are kept, and that a directory, a name with a fractional
// second, a look-alike name and the other usage file's set-asides are neither
// counted nor removed.
func TestUsagePruneSetAside(t *testing.T) {
	dir := t.TempDir()
	stamps := usageSetAsideStamps(4)
	old := usagePlantSetAsides(t, dir, usageName, stamps)
	dirName := usagePlantSetAsideDir(t, dir, usageName, "20190101T000000Z")
	fractional := usageName + ".unreadable-20190101T000000.5Z"
	usageWrite(t, dir, fractional, "x")
	usageWrite(t, dir, "usage.json.unreadable-", "x")
	usageWrite(t, dir, "usage.json.unreadable-bad", "x")
	usageWrite(t, dir, "usage.json.bak", "x")
	other := usagePlantSetAsides(t, dir, usageBackupName, usageSetAsideStamps(1))

	if removals, listErr := pruneSetAsideUsage(dir, usageName, nil); listErr != nil || len(removals) != 0 {
		t.Fatalf("prune returned %v, %v, want no failures", removals, listErr)
	}
	if got, want := usageSetAsideNames(t, dir, usageName), old[1:]; !reflect.DeepEqual(got, want) {
		t.Fatalf("set-aside files are %v, want the newest three %v", got, want)
	}
	if _, err := os.Lstat(filepath.Join(dir, old[0])); !os.IsNotExist(err) {
		t.Errorf("the oldest set-aside %s was not removed: %v", old[0], err)
	}
	for _, name := range []string{dirName, fractional, "usage.json.unreadable-", "usage.json.unreadable-bad", "usage.json.bak"} {
		if _, err := os.Lstat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s was removed: %v", name, err)
		}
	}
	if got := usageSetAsideNames(t, dir, usageBackupName); !reflect.DeepEqual(got, other) {
		t.Errorf("the backup's set-asides are %v, want them untouched at %v", got, other)
	}
}

// TestUsagePruneSetAsideCountsNamesSeparately checks that usage.json's and
// usage.json.bak's set-asides are counted apart.
func TestUsagePruneSetAsideCountsNamesSeparately(t *testing.T) {
	dir := t.TempDir()
	stamps := usageSetAsideStamps(4)
	usagePlantSetAsides(t, dir, usageName, stamps)
	usagePlantSetAsides(t, dir, usageBackupName, stamps)
	if removals, listErr := pruneSetAsideUsage(dir, usageName, nil); listErr != nil || len(removals) != 0 {
		t.Fatalf("prune returned %v, %v, want no failures", removals, listErr)
	}
	if got := usageSetAsideNames(t, dir, usageName); len(got) != usageSetAsideKeep {
		t.Errorf("usage.json set-asides are %v, want %d", got, usageSetAsideKeep)
	}
	if got := usageSetAsideNames(t, dir, usageBackupName); len(got) != len(stamps) {
		t.Errorf("usage.json.bak set-asides are %v, want all %d untouched", got, len(stamps))
	}
}

// TestUsagePruneSetAsideKeepsFewerThanThree checks that fewer than three
// set-asides are left in place.
func TestUsagePruneSetAsideKeepsFewerThanThree(t *testing.T) {
	dir := t.TempDir()
	names := usagePlantSetAsides(t, dir, usageName, usageSetAsideStamps(2))
	if removals, listErr := pruneSetAsideUsage(dir, usageName, nil); listErr != nil || len(removals) != 0 {
		t.Fatalf("prune returned %v, %v, want no failures", removals, listErr)
	}
	if got := usageSetAsideNames(t, dir, usageName); !reflect.DeepEqual(got, names) {
		t.Fatalf("set-asides are %v, want all of %v", got, names)
	}
}

// TestUsagePruneSetAsideMissingDir checks that a missing directory is reported
// as a listing failure rather than as a removal failure.
func TestUsagePruneSetAsideMissingDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	removals, listErr := pruneSetAsideUsage(dir, usageName, nil)
	if listErr == nil {
		t.Fatalf("prune returned %v, nil, want a listing failure", removals)
	}
	if len(removals) != 0 {
		t.Errorf("prune returned %v, want no removal failures", removals)
	}
}

// TestUsagePruneSetAsideRemovalFailure checks that a failed removal is returned
// while the other removals still happen.
func TestUsagePruneSetAsideRemovalFailure(t *testing.T) {
	dir := t.TempDir()
	names := usagePlantSetAsides(t, dir, usageName, usageSetAsideStamps(5))
	blocked, removed := names[0], names[1]
	removeErr := errors.New("injected remove failure")
	realRemove := removeSetAsideUsage
	removeSetAsideUsage = func(path string) error {
		if filepath.Base(path) == blocked {
			return removeErr
		}
		return realRemove(path)
	}
	defer func() { removeSetAsideUsage = realRemove }()

	removals, listErr := pruneSetAsideUsage(dir, usageName, nil)
	if listErr != nil {
		t.Fatalf("prune listed %v: %v", dir, listErr)
	}
	if len(removals) != 1 || !errors.Is(removals[0].Err, removeErr) {
		t.Fatalf("prune returned %v, want the injected error", removals)
	}
	if got := filepath.Base(removals[0].Path); got != blocked {
		t.Errorf("the failure names %q, want the blocked set-aside %q", got, blocked)
	}
	if _, err := os.Lstat(filepath.Join(dir, blocked)); err != nil {
		t.Errorf("the blocked set-aside %s was removed: %v", blocked, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, removed)); !os.IsNotExist(err) {
		t.Errorf("the set-aside %s was not removed: %v", removed, err)
	}
	if got := usageSetAsideNames(t, dir, usageName); len(got) != 4 {
		t.Errorf("set-asides are %v, want four (five less the one removed)", got)
	}
}

// TestUsagePruneSetAsideKeepsJustMade checks that the set-aside the caller keeps
// survives even when newer stamps push it out of the newest three.
func TestUsagePruneSetAsideKeepsJustMade(t *testing.T) {
	dir := t.TempDir()
	newer := usagePlantSetAsides(t, dir, usageName, usageSetAsideStamps(4))
	justMade := usageName + ".unreadable-20190101T000000Z"
	usageWrite(t, dir, justMade, "x")

	removals, listErr := pruneSetAsideUsage(dir, usageName, map[string]struct{}{justMade: {}})
	if listErr != nil || len(removals) != 0 {
		t.Fatalf("prune returned %v, %v, want no failures", removals, listErr)
	}
	if _, err := os.Lstat(filepath.Join(dir, justMade)); err != nil {
		t.Errorf("the set-aside the caller keeps, %s, was removed: %v", justMade, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, newer[0])); !os.IsNotExist(err) {
		t.Errorf("the oldest unkept set-aside %s was not removed: %v", newer[0], err)
	}
	if got := usageSetAsideNames(t, dir, usageName); len(got) != usageSetAsideKeep+1 {
		t.Errorf("set-asides are %v, want the kept one and three newer", got)
	}
}
