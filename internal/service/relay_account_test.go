package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/accountdb"
)

// fakeSystemAccounts is the account and group database of a host, with the
// commands that change it replayed in memory.
type fakeSystemAccounts struct {
	users            map[string]accountdb.User
	groups           map[string]int
	members          map[string][]string
	primary          map[int][]string
	commands         [][]string
	nextGID, nextUID int
	listUsers        string
	listGroups       string
}

func newFakeSystemAccounts() *fakeSystemAccounts {
	return &fakeSystemAccounts{
		users:   map[string]accountdb.User{},
		groups:  map[string]int{},
		members: map[string][]string{},
		primary: map[int][]string{},
		nextGID: 300,
		nextUID: 301,
	}
}

func (f *fakeSystemAccounts) lookup(name string) (accountdb.User, error) {
	user, ok := f.users[name]
	if !ok {
		return accountdb.User{}, accountdb.ErrNotFound
	}
	return user, nil
}

func (f *fakeSystemAccounts) groupGID(name string) (int, bool, error) {
	gid, ok := f.groups[name]
	return gid, ok, nil
}

func (f *fakeSystemAccounts) groupMembers(name string) ([]string, error) { return f.members[name], nil }

func (f *fakeSystemAccounts) primaryGroupAccounts(gid int) ([]string, error) {
	return f.primary[gid], nil
}

func (f *fakeSystemAccounts) run(name string, args ...string) ([]byte, error) {
	f.commands = append(f.commands, append([]string{name}, args...))
	switch name {
	case "groupadd":
		group := args[len(args)-1]
		f.groups[group] = f.nextGID
		f.nextGID++
	case "useradd":
		group := ""
		for i := 0; i+1 < len(args); i++ {
			if args[i] == "--gid" {
				group = args[i+1]
			}
		}
		user := args[len(args)-1]
		f.users[user] = accountdb.User{Name: user, UID: uint32(f.nextUID), GID: uint32(f.groups[group])}
		f.nextUID++
	case "dscl":
		return f.dscl(args)
	}
	return nil, nil
}

func (f *fakeSystemAccounts) dscl(args []string) ([]byte, error) {
	const users = "/Users/"
	const groups = "/Groups/"
	switch {
	case len(args) >= 4 && args[1] == "-list" && args[2] == "/Users":
		return []byte(f.listUsers), nil
	case len(args) >= 4 && args[1] == "-list" && args[2] == "/Groups":
		return []byte(f.listGroups), nil
	case len(args) >= 3 && args[1] == "-create":
		path := args[2]
		switch {
		case strings.HasPrefix(path, users):
			name := strings.TrimPrefix(path, users)
			user, ok := f.users[name]
			if !ok {
				user = accountdb.User{Name: name}
			}
			if len(args) >= 5 {
				value, _ := strconv.Atoi(args[4])
				switch args[3] {
				case "UniqueID":
					user.UID = uint32(value)
				case "PrimaryGroupID":
					user.GID = uint32(value)
				}
			}
			f.users[name] = user
		case strings.HasPrefix(path, groups):
			name := strings.TrimPrefix(path, groups)
			if len(args) >= 5 && args[3] == "PrimaryGroupID" {
				value, _ := strconv.Atoi(args[4])
				f.groups[name] = value
			}
		}
	}
	return nil, nil
}

// relayAccountOptions is a system-level relay account installation over a fake
// account database rooted in a temporary directory.
func relayAccountOptions(t *testing.T, goos string) (Options, *fakeSystemAccounts) {
	t.Helper()
	opts := baseOptions(t)
	opts.Kind = KindRelay
	opts.Level = LevelSystem
	opts.GOOS = goos
	opts.EUID = 0
	opts.UID = 0
	user := "peers-relay"
	if goos == "darwin" {
		user = "_peers-relay"
	}
	opts.Relay = RelayHooks{Account: func() (string, string) { return user, user }}
	fake := newFakeSystemAccounts()
	opts.LookupAccount = fake.lookup
	opts.GroupGID = fake.groupGID
	opts.GroupMembers = fake.groupMembers
	opts.PrimaryGroupAccounts = fake.primaryGroupAccounts
	opts.Run = fake.run
	opts.LookPath = func(file string) (string, error) { return filepath.Join("/usr/sbin", file), nil }
	return opts, fake
}

func relayAccountRecordContents(t *testing.T, opts Options) string {
	t.Helper()
	data, err := os.ReadFile(rooted(opts, relayAccountRecordPath))
	if err != nil {
		t.Fatalf("reading the relay account record: %v", err)
	}
	return string(data)
}

func TestEnsureRelayAccountLinuxCreatesGroupThenAccount(t *testing.T) {
	opts, fake := relayAccountOptions(t, "linux")

	got, err := EnsureRelayAccount(context.Background(), opts)
	if err != nil {
		t.Fatalf("EnsureRelayAccount: %v", err)
	}
	want := RelayAccount{User: "peers-relay", Group: "peers-relay", UID: 301, GID: 300, Created: true}
	if got != want {
		t.Errorf("EnsureRelayAccount = %+v, want %+v", got, want)
	}
	wantCommands := [][]string{
		{"groupadd", "--system", "peers-relay"},
		{"useradd", "--system", "--gid", "peers-relay", "--home-dir", "/var/lib/peers-relay", "--no-create-home", "--shell", "/usr/sbin/nologin", "--comment", "peers relay", "peers-relay"},
	}
	if !reflect.DeepEqual(fake.commands, wantCommands) {
		t.Errorf("commands = %v, want %v", fake.commands, wantCommands)
	}
	if want := "group peers-relay\naccount peers-relay\n"; relayAccountRecordContents(t, opts) != want {
		t.Errorf("record = %q, want %q", relayAccountRecordContents(t, opts), want)
	}
}

func TestEnsureRelayAccountLinuxReusesAnExistingGroup(t *testing.T) {
	opts, fake := relayAccountOptions(t, "linux")
	fake.groups["peers-relay"] = 250

	got, err := EnsureRelayAccount(context.Background(), opts)
	if err != nil {
		t.Fatalf("EnsureRelayAccount: %v", err)
	}
	want := RelayAccount{User: "peers-relay", Group: "peers-relay", UID: 301, GID: 250, Created: true}
	if got != want {
		t.Errorf("EnsureRelayAccount = %+v, want %+v", got, want)
	}
	wantCommands := [][]string{
		{"useradd", "--system", "--gid", "peers-relay", "--home-dir", "/var/lib/peers-relay", "--no-create-home", "--shell", "/usr/sbin/nologin", "--comment", "peers relay", "peers-relay"},
	}
	if !reflect.DeepEqual(fake.commands, wantCommands) {
		t.Errorf("commands = %v, want %v", fake.commands, wantCommands)
	}
	if want := "account peers-relay\n"; relayAccountRecordContents(t, opts) != want {
		t.Errorf("record = %q, want %q", relayAccountRecordContents(t, opts), want)
	}
}

func TestEnsureRelayAccountRefusesAnAccountWithUserIDZero(t *testing.T) {
	opts, fake := relayAccountOptions(t, "linux")
	fake.users["peers-relay"] = accountdb.User{Name: "peers-relay", UID: 0, GID: 0}

	_, err := EnsureRelayAccount(context.Background(), opts)
	want := "cannot use the existing account peers-relay as the relay account: its user id is 0"
	if err == nil || err.Error() != want {
		t.Fatalf("EnsureRelayAccount error = %v, want %q", err, want)
	}
	if len(fake.commands) != 0 {
		t.Errorf("commands = %v, want none", fake.commands)
	}
	if _, statErr := os.Stat(rooted(opts, relayAccountRecordPath)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the record exists after a refusal: %v", statErr)
	}
}

func TestEnsureRelayAccountRefusesAGroupWithAnotherMember(t *testing.T) {
	cases := []struct {
		name    string
		members []string
		primary []string
		want    string
	}{
		{
			name:    "listed member",
			members: []string{"bob", "alice"},
			want:    "cannot use the existing group peers-relay as the relay group: it has members other than peers-relay: alice and bob; a member of the relay group reads the relay's configuration and key hashes",
		},
		{
			name:    "primary group account",
			primary: []string{"carol"},
			want:    "cannot use the existing group peers-relay as the relay group: it has members other than peers-relay: carol; a member of the relay group reads the relay's configuration and key hashes",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts, fake := relayAccountOptions(t, "linux")
			fake.groups["peers-relay"] = 250
			fake.members["peers-relay"] = tc.members
			fake.primary[250] = tc.primary

			_, err := EnsureRelayAccount(context.Background(), opts)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("EnsureRelayAccount error = %v, want %q", err, tc.want)
			}
			if len(fake.commands) != 0 {
				t.Errorf("commands = %v, want none", fake.commands)
			}
		})
	}
}

// TestEnsureRelayAccountRefusesAnAccountWhosePrimaryGroupIsNotTheRelayGroup
// checks that an existing account is reused only when its primary group is the
// relay group: another primary group, or a missing relay group, is refused
// before any command runs.
func TestEnsureRelayAccountRefusesAnAccountWhosePrimaryGroupIsNotTheRelayGroup(t *testing.T) {
	cases := []struct {
		name        string
		accountGID  uint32
		groupExists bool
		want        string
	}{
		{
			name:        "another primary group",
			accountGID:  500,
			groupExists: true,
			want:        "cannot use the existing account peers-relay as the relay account: its primary group id is 500, not the relay group peers-relay (999)",
		},
		{
			name:        "no relay group",
			accountGID:  999,
			groupExists: false,
			want:        "cannot use the existing account peers-relay as the relay account: its primary group peers-relay does not exist",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts, fake := relayAccountOptions(t, "linux")
			fake.users["peers-relay"] = accountdb.User{Name: "peers-relay", UID: 997, GID: tc.accountGID}
			if tc.groupExists {
				fake.groups["peers-relay"] = 999
			}

			_, err := EnsureRelayAccount(context.Background(), opts)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("EnsureRelayAccount error = %v, want %q", err, tc.want)
			}
			if len(fake.commands) != 0 {
				t.Errorf("commands = %v, want none", fake.commands)
			}
			if _, statErr := os.Stat(rooted(opts, relayAccountRecordPath)); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("the record exists after a refusal: %v", statErr)
			}
		})
	}
}

func TestEnsureRelayAccountRefusesMissingTools(t *testing.T) {
	for _, missing := range []string{"groupadd", "useradd"} {
		t.Run(missing, func(t *testing.T) {
			opts, fake := relayAccountOptions(t, "linux")
			opts.LookPath = func(file string) (string, error) {
				if file == missing {
					return "", errors.New("not found")
				}
				return filepath.Join("/usr/sbin", file), nil
			}

			_, err := EnsureRelayAccount(context.Background(), opts)
			want := "cannot create the relay account: groupadd and useradd were not found; create the group peers-relay and the account peers-relay with peers-relay as its primary group and a user id other than 0, then run sudo peers service install --relay again"
			if err == nil || err.Error() != want {
				t.Fatalf("EnsureRelayAccount error = %v, want %q", err, want)
			}
			if len(fake.commands) != 0 {
				t.Errorf("commands = %v, want none", fake.commands)
			}
		})
	}
}

func TestEnsureRelayAccountIsIdempotent(t *testing.T) {
	opts, fake := relayAccountOptions(t, "linux")

	first, err := EnsureRelayAccount(context.Background(), opts)
	if err != nil {
		t.Fatalf("first EnsureRelayAccount: %v", err)
	}
	if !first.Created {
		t.Error("first call did not report creating the account")
	}
	commands := len(fake.commands)
	record := relayAccountRecordContents(t, opts)

	second, err := EnsureRelayAccount(context.Background(), opts)
	if err != nil {
		t.Fatalf("second EnsureRelayAccount: %v", err)
	}
	wantSecond := first
	wantSecond.Created = false
	if second != wantSecond {
		t.Errorf("second call = %+v, want %+v", second, wantSecond)
	}
	if len(fake.commands) != commands {
		t.Errorf("second call ran %d commands, want none", len(fake.commands)-commands)
	}
	if got := relayAccountRecordContents(t, opts); got != record {
		t.Errorf("record changed to %q, want %q", got, record)
	}
}

func TestEnsureRelayAccountDarwinCreatesWithTheFirstFreeID(t *testing.T) {
	opts, fake := relayAccountOptions(t, "darwin")
	fake.listUsers = "root 0\nalice 200\nbob 201\n"
	fake.listGroups = "root 0\nstaff 20\nwheel 201\n"

	got, err := EnsureRelayAccount(context.Background(), opts)
	if err != nil {
		t.Fatalf("EnsureRelayAccount: %v", err)
	}
	want := RelayAccount{User: "_peers-relay", Group: "_peers-relay", UID: 202, GID: 202, Created: true}
	if got != want {
		t.Errorf("EnsureRelayAccount = %+v, want %+v", got, want)
	}
	wantCommands := [][]string{
		{"dscl", ".", "-list", "/Users", "UniqueID"},
		{"dscl", ".", "-list", "/Groups", "PrimaryGroupID"},
		{"dscl", ".", "-create", "/Groups/_peers-relay"},
		{"dscl", ".", "-create", "/Groups/_peers-relay", "PrimaryGroupID", "202"},
		{"dscl", ".", "-create", "/Groups/_peers-relay", "RealName", "peers relay"},
		{"dscl", ".", "-list", "/Users", "UniqueID"},
		{"dscl", ".", "-create", "/Users/_peers-relay"},
		{"dscl", ".", "-create", "/Users/_peers-relay", "UniqueID", "202"},
		{"dscl", ".", "-create", "/Users/_peers-relay", "PrimaryGroupID", "202"},
		{"dscl", ".", "-create", "/Users/_peers-relay", "NFSHomeDirectory", "/var/lib/peers-relay"},
		{"dscl", ".", "-create", "/Users/_peers-relay", "UserShell", "/usr/bin/false"},
		{"dscl", ".", "-create", "/Users/_peers-relay", "RealName", "peers relay"},
		{"dscl", ".", "-create", "/Users/_peers-relay", "IsHidden", "1"},
	}
	if !reflect.DeepEqual(fake.commands, wantCommands) {
		t.Errorf("commands = %v, want %v", fake.commands, wantCommands)
	}
	if want := "group _peers-relay\naccount _peers-relay\n"; relayAccountRecordContents(t, opts) != want {
		t.Errorf("record = %q, want %q", relayAccountRecordContents(t, opts), want)
	}
}

// TestEnsureRelayAccountDarwinAvoidsAGroupIDThatIsAnotherAccountsUserID checks
// that when an existing relay group's id is already another account's user id,
// the new account takes the first free id in the range instead of the group's
// id, while the group keeps its id.
func TestEnsureRelayAccountDarwinAvoidsAGroupIDThatIsAnotherAccountsUserID(t *testing.T) {
	opts, fake := relayAccountOptions(t, "darwin")
	fake.groups["_peers-relay"] = 250
	fake.listUsers = "root 0\nalice 250\n"
	fake.listGroups = "root 0\nstaff 20\n_peers-relay 250\n"

	got, err := EnsureRelayAccount(context.Background(), opts)
	if err != nil {
		t.Fatalf("EnsureRelayAccount: %v", err)
	}
	want := RelayAccount{User: "_peers-relay", Group: "_peers-relay", UID: 200, GID: 250, Created: true}
	if got != want {
		t.Errorf("EnsureRelayAccount = %+v, want %+v", got, want)
	}
	for _, cmd := range fake.commands {
		if len(cmd) >= 5 && cmd[3] == "/Groups/_peers-relay" && cmd[4] == "PrimaryGroupID" {
			t.Errorf("the existing group was given a new id: %v", cmd)
		}
	}
	var uniqueID, primaryGroupID string
	for _, cmd := range fake.commands {
		if len(cmd) >= 6 && cmd[3] == "/Users/_peers-relay" {
			switch cmd[4] {
			case "UniqueID":
				uniqueID = cmd[5]
			case "PrimaryGroupID":
				primaryGroupID = cmd[5]
			}
		}
	}
	if uniqueID != "200" {
		t.Errorf("UniqueID = %q, want 200", uniqueID)
	}
	if primaryGroupID != "250" {
		t.Errorf("PrimaryGroupID = %q, want the group's 250", primaryGroupID)
	}
}

// TestEnsureRelayAccountDarwinNeedsNoLinuxTools checks that a macOS host with
// no groupadd or useradd still creates the account through dscl.
func TestEnsureRelayAccountDarwinNeedsNoLinuxTools(t *testing.T) {
	opts, _ := relayAccountOptions(t, "darwin")
	opts.LookPath = func(string) (string, error) { return "", errors.New("not found") }

	got, err := EnsureRelayAccount(context.Background(), opts)
	if err != nil {
		t.Fatalf("EnsureRelayAccount: %v", err)
	}
	if !got.Created || got.UID == 0 {
		t.Errorf("EnsureRelayAccount = %+v, want a created account with a non-zero user id", got)
	}
}

func TestEnsureRelayAccountRefusesAnotherLevelOrEffectiveUser(t *testing.T) {
	t.Run("user level", func(t *testing.T) {
		opts, _ := relayAccountOptions(t, "linux")
		opts.Level = LevelUser
		if _, err := EnsureRelayAccount(context.Background(), opts); err == nil {
			t.Error("EnsureRelayAccount at the user level = nil error, want a refusal")
		}
	})
	t.Run("not root", func(t *testing.T) {
		opts, _ := relayAccountOptions(t, "linux")
		opts.EUID = 1000
		if _, err := EnsureRelayAccount(context.Background(), opts); err == nil {
			t.Error("EnsureRelayAccount as an ordinary account = nil error, want a refusal")
		}
	})
}
