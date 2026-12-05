package service

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/accountdb"
)

// relayPurgeState is the account and group database a purge reads and changes.
type relayPurgeState struct {
	user                accountdb.User
	userExists          bool
	groupGID            int
	groupExists         bool
	groupErr            error
	userdelRemovesGroup bool
	commands            []string
	runErr              map[string]error
}

func (s *relayPurgeState) options(t *testing.T) Options {
	t.Helper()
	opts := baseOptions(t)
	opts.Kind = KindRelay
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	opts.LookupAccount = func(name string) (accountdb.User, error) {
		if s.userExists && name == "peers-relay" {
			return s.user, nil
		}
		return accountdb.User{}, accountdb.ErrNotFound
	}
	opts.GroupGID = func(name string) (int, bool, error) {
		if s.groupErr != nil && name == "peers-relay" {
			return 0, false, s.groupErr
		}
		if name == "peers-relay" && s.groupExists {
			return s.groupGID, true, nil
		}
		return 0, false, nil
	}
	opts.GroupMembers = func(string) ([]string, error) { return nil, nil }
	opts.PrimaryGroupAccounts = func(int) ([]string, error) { return nil, nil }
	opts.Run = func(name string, args ...string) ([]byte, error) {
		s.commands = append(s.commands, strings.Join(append([]string{name}, args...), " "))
		if err, ok := s.runErr[name]; ok {
			return nil, err
		}
		switch name {
		case "userdel":
			s.userExists = false
			if s.userdelRemovesGroup {
				s.groupExists = false
			}
		case "groupdel":
			s.groupExists = false
		}
		return nil, nil
	}
	return opts
}

func writeRelayPurgeRecord(t *testing.T, opts Options, lines ...string) {
	t.Helper()
	if err := os.MkdirAll(rooted(opts, systemDataDir), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rooted(opts, relayAccountRecordPath), []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func makeRelayPurgeDirs(t *testing.T, opts Options) {
	t.Helper()
	for _, dir := range []string{"/var/lib/peers-relay", "/run/peers-relay"} {
		if err := os.MkdirAll(rooted(opts, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
}

// assertEntryOrder checks that want appears in entries in this order.
func assertEntryOrder(t *testing.T, entries []string, want ...string) {
	t.Helper()
	next := 0
	for _, entry := range entries {
		if next < len(want) && entry == want[next] {
			next++
		}
	}
	if next != len(want) {
		t.Errorf("entries %q do not hold %q in order", entries, want)
	}
}

func TestPurgeRelayRemovesDirectoriesThenAccountThenGroup(t *testing.T) {
	state := &relayPurgeState{
		user:                accountdb.User{Name: "peers-relay", UID: 997, GID: 998},
		userExists:          true,
		groupGID:            998,
		groupExists:         true,
		userdelRemovesGroup: true,
	}
	opts := state.options(t)
	writeRelayPurgeRecord(t, opts, "account peers-relay", "group peers-relay")
	makeRelayPurgeDirs(t, opts)

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	assertEntryOrder(t, removed, "/var/lib/peers-relay", "/run/peers-relay", "account peers-relay", "group peers-relay")
	for _, cmd := range state.commands {
		if strings.HasPrefix(cmd, "groupdel ") {
			t.Errorf("groupdel ran although userdel removed the group: %q", state.commands)
		}
	}
	if countCommands(state.commands, "userdel") != 1 {
		t.Errorf("commands = %q, want one userdel", state.commands)
	}
	for _, dir := range []string{"/var/lib/peers-relay", "/run/peers-relay"} {
		if _, statErr := os.Stat(rooted(opts, dir)); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("%s exists after the purge: %v", dir, statErr)
		}
	}
}

func TestPurgeRelayKeepsAnAccountWhoseGroupItDidNotCreate(t *testing.T) {
	state := &relayPurgeState{
		user:        accountdb.User{Name: "peers-relay", UID: 997, GID: 998},
		userExists:  true,
		groupGID:    998,
		groupExists: true,
	}
	opts := state.options(t)
	writeRelayPurgeRecord(t, opts, "account peers-relay")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := "kept account peers-relay: its primary group peers-relay existed before the installation and userdel would remove it; remove it manually with: userdel peers-relay"
	if !containsEntry(removed, want) {
		t.Errorf("entries %q do not contain %q", removed, want)
	}
	for _, cmd := range state.commands {
		if strings.HasPrefix(cmd, "userdel ") || strings.HasPrefix(cmd, "groupdel ") {
			t.Errorf("a deletion ran although the account is kept: %q", state.commands)
		}
	}
	if !state.userExists || !state.groupExists {
		t.Error("the account or its group was removed")
	}
}

// TestPurgeRelayKeepsAnAccountWhoseGroupStateIsUnknown checks that when the
// record names only the account and the account's primary group cannot be
// looked up, the purge runs no userdel, which could remove a group the
// installation did not create, and says so in its kept entry.
func TestPurgeRelayKeepsAnAccountWhoseGroupStateIsUnknown(t *testing.T) {
	state := &relayPurgeState{
		user:        accountdb.User{Name: "peers-relay", UID: 997, GID: 998},
		userExists:  true,
		groupGID:    998,
		groupExists: true,
		groupErr:    errors.New("group lookup failed"),
	}
	opts := state.options(t)
	writeRelayPurgeRecord(t, opts, "account peers-relay")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := "kept account peers-relay: its primary group peers-relay could not be looked up (group lookup failed) and userdel might remove it; remove it manually with: userdel peers-relay"
	if !containsEntry(removed, want) {
		t.Errorf("entries %q do not contain %q", removed, want)
	}
	for _, cmd := range state.commands {
		if strings.HasPrefix(cmd, "userdel ") {
			t.Errorf("userdel ran while the group state was unknown: %q", state.commands)
		}
	}
	if !state.userExists {
		t.Error("the account was removed")
	}
}

func TestPurgeRelayRemovesAnAccountWhosePrimaryGroupHasAnotherName(t *testing.T) {
	state := &relayPurgeState{
		user:        accountdb.User{Name: "peers-relay", UID: 997, GID: 999},
		userExists:  true,
		groupGID:    998,
		groupExists: true,
	}
	opts := state.options(t)
	writeRelayPurgeRecord(t, opts, "account peers-relay")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if !containsEntry(removed, "account peers-relay") {
		t.Errorf("entries %q do not contain the removed account", removed)
	}
	if !state.groupExists {
		t.Error("the group the record did not name was removed")
	}
}

func TestPurgeRelayRemovesOnlyTheGroupRecorded(t *testing.T) {
	state := &relayPurgeState{groupGID: 998, groupExists: true}
	opts := state.options(t)
	writeRelayPurgeRecord(t, opts, "group peers-relay")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if !containsEntry(removed, "group peers-relay") {
		t.Errorf("entries %q do not contain the removed group", removed)
	}
	if countCommands(state.commands, "userdel") != 0 {
		t.Errorf("userdel ran without a recorded account: %q", state.commands)
	}
}

func TestPurgeRelayWithNoRecordTouchesNoAccount(t *testing.T) {
	state := &relayPurgeState{groupGID: 998, groupExists: true}
	opts := state.options(t)

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	for _, entry := range removed {
		if strings.HasPrefix(entry, "account ") || strings.HasPrefix(entry, "group peers-relay") || strings.HasPrefix(entry, "kept account") {
			t.Errorf("entry %q names an account or group without a record", entry)
		}
	}
	if len(state.commands) != 0 {
		t.Errorf("commands = %q, want none", state.commands)
	}
}

func TestPurgeRelayReportsAFailedDeletionAndContinues(t *testing.T) {
	state := &relayPurgeState{
		user:        accountdb.User{Name: "peers-relay", UID: 997, GID: 998},
		userExists:  true,
		groupGID:    998,
		groupExists: true,
		runErr:      map[string]error{"userdel": errors.New("the account is in use")},
	}
	opts := state.options(t)
	writeRelayPurgeRecord(t, opts, "account peers-relay", "group peers-relay")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	found := false
	for _, entry := range removed {
		if strings.HasPrefix(entry, "kept account peers-relay: ") &&
			strings.HasSuffix(entry, "; remove it manually with: userdel peers-relay") {
			found = true
		}
	}
	if !found {
		t.Errorf("entries %q have no kept account entry", removed)
	}
	if !containsEntry(removed, "group peers-relay") {
		t.Errorf("entries %q do not continue to remove the group", removed)
	}
}

func TestPurgeRelayDarwinDeletesTheAccountAndGroupWithDscl(t *testing.T) {
	state := &relayPurgeState{
		user:        accountdb.User{Name: "_peers-relay", UID: 202, GID: 202},
		userExists:  true,
		groupGID:    202,
		groupExists: true,
	}
	opts := state.options(t)
	opts.GOOS = "darwin"
	opts.Relay.Account = func() (string, string) { return "_peers-relay", "_peers-relay" }
	state.user.Name = "_peers-relay"
	// The record names the same account; the fake looks up whatever the record
	// names, so it answers for _peers-relay.
	opts.LookupAccount = func(name string) (accountdb.User, error) {
		if state.userExists && name == "_peers-relay" {
			return state.user, nil
		}
		return accountdb.User{}, accountdb.ErrNotFound
	}
	opts.GroupGID = func(name string) (int, bool, error) {
		if name == "_peers-relay" && state.groupExists {
			return state.groupGID, true, nil
		}
		return 0, false, nil
	}
	writeRelayPurgeRecord(t, opts, "account _peers-relay", "group _peers-relay")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	assertEntryOrder(t, removed, "account _peers-relay", "group _peers-relay")
	if !containsEntry(state.commands, "dscl . -delete /Users/_peers-relay") ||
		!containsEntry(state.commands, "dscl . -delete /Groups/_peers-relay") {
		t.Errorf("commands = %q, want the two dscl deletions", state.commands)
	}
}

func countCommands(commands []string, name string) int {
	count := 0
	for _, cmd := range commands {
		if cmd == name || strings.HasPrefix(cmd, name+" ") {
			count++
		}
	}
	return count
}

func containsEntry(entries []string, want string) bool {
	for _, entry := range entries {
		if entry == want {
			return true
		}
	}
	return false
}
