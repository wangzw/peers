package service

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// TestValidAdminGroupName checks that only a name starting with a lowercase
// letter or underscore, followed by lowercase letters, digits, underscores and
// hyphens, is accepted.
func TestValidAdminGroupName(t *testing.T) {
	cases := []struct {
		name string
		want bool
	}{
		{"peers", true},
		{"broker_ops-1", true},
		{"_ops", true},
		{"a", true},
		{"", false},
		{"-ops", false},
		{"Ops", false},
		{"1ops", false},
		{"op s", false},
		{"ops/1", false},
		{"ops.1", false},
	}
	for _, tc := range cases {
		if got := ValidAdminGroupName(tc.name); got != tc.want {
			t.Errorf("ValidAdminGroupName(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestInstallSystemRejectsInvalidAdminGroup checks that a system install rejects
// an invalid group name before running any command.
func TestInstallSystemRejectsInvalidAdminGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.AdminGroup = "-bad"
	opts.GroupGID = nil
	opts.Run = func(name string, args ...string) ([]byte, error) {
		t.Errorf("ran %s %s before rejecting the group name", name, strings.Join(args, " "))
		return nil, nil
	}

	if _, err := Install(opts); err == nil || !strings.Contains(err.Error(), "the name is invalid") {
		t.Fatalf("Install error = %v, want the invalid name error", err)
	}
	assertNoEntries(t, opts.Root)
}

// TestAdminGroupName checks that the default group is used when none is named
// and the named group otherwise.
func TestAdminGroupName(t *testing.T) {
	cases := []struct {
		name string
		want string
	}{
		{"", DefaultAdminGroup},
		{"broker-ops", "broker-ops"},
	}
	for _, tc := range cases {
		if got := adminGroupName(Options{AdminGroup: tc.name}); got != tc.want {
			t.Errorf("adminGroupName(%q) = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestEnsureAdminGroupDarwinCreatesTheGroup checks that a missing group is
// created and read back on macOS.
func TestEnsureAdminGroupDarwinCreatesTheGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Level = LevelSystem
	opts.GroupGID = nil
	var cmds []string
	created := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch name {
		case "dscl":
			if !created {
				return []byte("<dscl_cmd> DS Error: -14136 (eDSRecordNotFound)\n"), exitError(t, 1)
			}
			return []byte("PrimaryGroupID: 999\n"), nil
		case "dseditgroup":
			created = true
			return nil, nil
		}
		return nil, nil
	}

	var res Result
	gid, err := ensureAdminGroup(opts, &res)
	if err != nil {
		t.Fatalf("ensureAdminGroup: %v", err)
	}
	if gid != 999 {
		t.Errorf("group id = %d, want 999", gid)
	}
	wantCmds := []string{
		"dscl . -read /Groups/peers",
		"dseditgroup -o create -r peers administrators peers",
		"dscl . -read /Groups/peers",
	}
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	if want := []string{"dseditgroup -o create -r peers administrators peers"}; !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestEnsureAdminGroupDarwinUsesAnExistingGroup checks that an existing group is
// reused without creating anything.
func TestEnsureAdminGroupDarwinUsesAnExistingGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Level = LevelSystem
	opts.GroupGID = nil
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		return []byte("PrimaryGroupID: 20\n"), nil
	}

	var res Result
	gid, err := ensureAdminGroup(opts, &res)
	if err != nil {
		t.Fatalf("ensureAdminGroup: %v", err)
	}
	if gid != 20 {
		t.Errorf("group id = %d, want 20", gid)
	}
	if want := []string{"dscl . -read /Groups/peers"}; !slices.Equal(cmds, want) {
		t.Errorf("commands = %q, want %q", cmds, want)
	}
	if len(res.Commands) != 0 {
		t.Errorf("Result.Commands = %q, want no state change", res.Commands)
	}
}

// TestEnsureAdminGroupDarwinNamesTheRequestedGroup checks that a named group is
// looked up and created under that name.
func TestEnsureAdminGroupDarwinNamesTheRequestedGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Level = LevelSystem
	opts.AdminGroup = "broker-ops"
	opts.GroupGID = nil
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch name {
		case "dscl":
			return []byte("<dscl_cmd> DS Error: -14136 (eDSRecordNotFound)\n"), exitError(t, 1)
		case "dseditgroup":
			return nil, nil
		}
		return nil, nil
	}

	var res Result
	if _, err := ensureAdminGroup(opts, &res); err == nil {
		t.Fatal("ensureAdminGroup succeeded although the group was not found after creation")
	}
	want := []string{
		"dscl . -read /Groups/broker-ops",
		"dseditgroup -o create -r peers administrators broker-ops",
	}
	if !slices.Equal(cmds[:2], want) {
		t.Errorf("commands = %q, want the first two to be %q", cmds, want)
	}
}

// TestLookupGroupLinux checks group lookup through getent, including an absent
// group and a query failure.
func TestLookupGroupLinux(t *testing.T) {
	t.Run("found", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GroupGID = nil
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if name != "getent" || !slices.Equal(args, []string{"group", "staff"}) {
				t.Errorf("ran %s %q, want getent group staff", name, args)
			}
			return []byte("staff:x:50:\n"), nil
		}
		gid, exists, err := lookupGroup(opts, "staff")
		if err != nil || !exists || gid != 50 {
			t.Errorf("lookupGroup = (%d, %v, %v), want (50, true, nil)", gid, exists, err)
		}
	})

	t.Run("absent", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GroupGID = nil
		opts.Run = func(string, ...string) ([]byte, error) { return []byte(""), exitError(t, 2) }
		gid, exists, err := lookupGroup(opts, "nobody")
		if err != nil || exists || gid != 0 {
			t.Errorf("lookupGroup = (%d, %v, %v), want (0, false, nil)", gid, exists, err)
		}
	})

	t.Run("failure", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GroupGID = nil
		opts.Run = func(string, ...string) ([]byte, error) { return []byte("nsswitch broken"), errors.New("exit status 1") }
		if _, _, err := lookupGroup(opts, "staff"); err == nil || !strings.Contains(err.Error(), "nsswitch broken") {
			t.Errorf("lookupGroup error = %v, want the command output", err)
		}
	})

	t.Run("unexpected output", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GroupGID = nil
		opts.Run = func(string, ...string) ([]byte, error) { return []byte("staff\n"), nil }
		if _, _, err := lookupGroup(opts, "staff"); err == nil || !strings.Contains(err.Error(), "unexpected getent output") {
			t.Errorf("lookupGroup error = %v, want the unexpected output", err)
		}
	})
}

// TestLookupGroupDarwin checks group lookup through dscl, including a missing
// record and a query failure.
func TestLookupGroupDarwin(t *testing.T) {
	t.Run("found", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupGID = nil
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if name != "dscl" || !slices.Equal(args, []string{".", "-read", "/Groups/staff"}) {
				t.Errorf("ran %s %q, want the dscl read", name, args)
			}
			return []byte("PrimaryGroupID: 20\n"), nil
		}
		gid, exists, err := lookupGroup(opts, "staff")
		if err != nil || !exists || gid != 20 {
			t.Errorf("lookupGroup = (%d, %v, %v), want (20, true, nil)", gid, exists, err)
		}
	})

	t.Run("absent", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupGID = nil
		opts.Run = func(string, ...string) ([]byte, error) {
			return []byte("<dscl_cmd> DS Error: -14136 (eDSRecordNotFound)\n"), exitError(t, 1)
		}
		gid, exists, err := lookupGroup(opts, "nobody")
		if err != nil || exists || gid != 0 {
			t.Errorf("lookupGroup = (%d, %v, %v), want (0, false, nil)", gid, exists, err)
		}
	})

	t.Run("query failure", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupGID = nil
		opts.Run = func(string, ...string) ([]byte, error) {
			return []byte("<dscl_cmd> DS Error: -14162 (eDSPermissionError)\n"), exitError(t, 1)
		}
		_, _, err := lookupGroup(opts, "staff")
		want := `cannot look up group "staff": exit status 1: <dscl_cmd> DS Error: -14162 (eDSPermissionError)`
		if err == nil || err.Error() != want {
			t.Errorf("lookupGroup error = %v, want %q", err, want)
		}
	})

	t.Run("missing attribute", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupGID = nil
		opts.Run = func(string, ...string) ([]byte, error) { return []byte("RecordName: staff\n"), nil }
		if _, _, err := lookupGroup(opts, "staff"); err == nil || !strings.Contains(err.Error(), "no PrimaryGroupID") {
			t.Errorf("lookupGroup error = %v, want the missing attribute", err)
		}
	})
}

// TestLookupGroupDarwinUsesRealDscl checks lookupGroupDarwin against the host's
// directory service for an existing and a missing group.
func TestLookupGroupDarwinUsesRealDscl(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("dscl runs only on macOS")
	}
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.GroupGID = nil
	opts.Run = func(name string, args ...string) ([]byte, error) {
		return exec.Command(name, args...).CombinedOutput()
	}

	// staff exists on every macOS installation.
	gid, exists, err := lookupGroup(opts, "staff")
	if err != nil || !exists || gid <= 0 {
		t.Fatalf("lookupGroup(staff) = (%d, %v, %v), want an existing group with a positive id", gid, exists, err)
	}

	const missing = "peers-lookup-probe-nonexistent"
	if _, exists, err := lookupGroup(opts, missing); err != nil || exists {
		t.Fatalf("lookupGroup(%s) = (_, %v, %v), want an absent group and no error", missing, exists, err)
	}
}

// TestInstallSystemDarwinFailsWhenTheGroupLookupFails checks that a dscl failure
// other than a missing record fails the installation without creating the group.
func TestInstallSystemDarwinFailsWhenTheGroupLookupFails(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = nil
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if name != "dscl" {
			t.Errorf("ran %s, want nothing after the failed lookup", strings.Join(append([]string{name}, args...), " "))
			return nil, nil
		}
		return []byte("<dscl_cmd> DS Error: -14162 (eDSPermissionError)\n"), exitError(t, 1)
	}

	res, err := Install(opts)
	want := `cannot look up group "peers": exit status 1: <dscl_cmd> DS Error: -14162 (eDSPermissionError)`
	if err == nil || err.Error() != want {
		t.Fatalf("Install error = %v, want %q", err, want)
	}
	if wantCmds := []string{"dscl . -read /Groups/peers"}; !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	if res.AdminGroupCreated {
		t.Error("AdminGroupCreated = true for a group the lookup never found")
	}
	if _, statErr := os.Stat(filepath.Join(opts.Root, adminGroupRecordPath)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the failed installation recorded the group: %v", statErr)
	}
	assertNoEntries(t, opts.Root)
}

// TestInstallSystemRefusesAnUnexplainedGroupWithMembers checks that an unnamed
// existing group with members is refused before any file is written.
func TestInstallSystemRefusesAnUnexplainedGroupWithMembers(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = func(string) (int, bool, error) { return 998, true, nil }
	opts.GroupMembers = func(string) ([]string, error) { return []string{"bob", "alice"}, nil }
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although an unexplained group with members would administer the system Broker")
	}
	want := `cannot use the existing group "peers" as the administration group: its members alice and bob would be able to manage the system Broker; pass --admin-group peers to accept them, or pass --admin-group with another name`
	if err.Error() != want {
		t.Errorf("Install error = %q, want %q", err, want)
	}
	if len(cmds) != 0 {
		t.Errorf("Install ran %q before refusing the group", cmds)
	}
	if _, statErr := os.Stat(filepath.Join(opts.Root, "etc/peers/config.yaml")); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("a refused installation wrote the configuration file: %v", statErr)
	}
	assertNoEntries(t, opts.Root)
}

// TestInstallSystemRefusesAnAdminGroupWithGIDZero checks that a group with gid 0
// cannot be the administration group.
func TestInstallSystemRefusesAnAdminGroupWithGIDZero(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.AdminGroup = "wheel"
	opts.GroupGID = func(string) (int, bool, error) { return 0, true, nil }
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although the administration group id is 0")
	}
	want := `cannot use group "wheel" as the administration group: its group id is 0`
	if err.Error() != want {
		t.Errorf("Install error = %q, want %q", err, want)
	}
	assertNoEntries(t, opts.Root)
}

func systemInstallWithExistingGroup(t *testing.T, gid int, members []string) Options {
	t.Helper()
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = func(string) (int, bool, error) { return gid, true, nil }
	opts.GroupMembers = func(string) ([]string, error) { return members, nil }
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)
	return opts
}

// TestInstallSystemReusesAnExistingGroup checks the cases where an existing
// group is reused without confirmation.
func TestInstallSystemReusesAnExistingGroup(t *testing.T) {
	const gid = 998
	cases := []struct {
		name        string
		members     []string
		named       bool
		record      bool
		config      bool
		wantMembers []string
		wantQueried bool
	}{
		{
			name:    "named on the command line",
			members: []string{"bob", "alice"},
			named:   true,
		},
		{
			name:        "recorded by an earlier installation",
			members:     []string{"alice"},
			record:      true,
			wantMembers: []string{"alice"},
			wantQueried: true,
		},
		{
			name:    "configuration file already exists",
			members: []string{"alice"},
			config:  true,
		},
		{
			name:        "group lists no members",
			members:     nil,
			wantQueried: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := systemInstallWithExistingGroup(t, gid, tc.members)
			if tc.named {
				opts.AdminGroup = DefaultAdminGroup
			}
			if tc.record {
				writeAdminGroupRecord(t, opts.Root, DefaultAdminGroup)
			}
			if tc.config {
				writeExistingSystemConfig(t, opts.Root)
			}

			res, err := Install(opts)
			if err != nil {
				t.Fatalf("Install: %v", err)
			}
			if res.AdminGroupCreated {
				t.Error("AdminGroupCreated = true for a group that already existed")
			}
			if !slices.Equal(res.AdminGroupMembers, tc.wantMembers) {
				t.Errorf("AdminGroupMembers = %q, want %q", res.AdminGroupMembers, tc.wantMembers)
			}
			if res.AdminGroupMembersQueried != tc.wantQueried {
				t.Errorf("AdminGroupMembersQueried = %v, want %v", res.AdminGroupMembersQueried, tc.wantQueried)
			}
			if res.AdminGroup != DefaultAdminGroup {
				t.Errorf("AdminGroup = %q, want %q", res.AdminGroup, DefaultAdminGroup)
			}
		})
	}
}

func writeAdminGroupRecord(t *testing.T, root, name string) {
	t.Helper()
	path := filepath.Join(root, adminGroupRecordPath)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("creating the record directory: %v", err)
	}
	if err := os.WriteFile(path, []byte(name+"\n"), 0o600); err != nil {
		t.Fatalf("writing the group record: %v", err)
	}
}

func writeExistingSystemConfig(t *testing.T, root string) {
	t.Helper()
	path := filepath.Join(root, "etc/peers/config.yaml")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating the configuration directory: %v", err)
	}
	if err := os.WriteFile(path, []byte("broker:\n  alias: kept\n"), 0o660); err != nil {
		t.Fatalf("writing the configuration file: %v", err)
	}
}

// TestGroupMembersLinux checks that the member list is read from getent's
// fourth field.
func TestGroupMembersLinux(t *testing.T) {
	cases := []struct {
		name   string
		output string
		want   []string
	}{
		{"members", "peers:x:999:bob,alice\n", []string{"alice", "bob"}},
		{"no members", "peers:x:999:\n", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.GroupMembers = nil
			var ran []string
			opts.Run = func(name string, args ...string) ([]byte, error) {
				ran = append(ran, strings.Join(append([]string{name}, args...), " "))
				return []byte(tc.output), nil
			}
			members, err := groupMembers(opts, "peers")
			if err != nil {
				t.Fatalf("groupMembers: %v", err)
			}
			if !slices.Equal(members, tc.want) {
				t.Errorf("members = %q, want %q", members, tc.want)
			}
			if want := []string{"getent group peers"}; !slices.Equal(ran, want) {
				t.Errorf("commands = %q, want %q", ran, want)
			}
		})
	}
}

func darwinGroupRecordStub(t *testing.T, read string, readErr error, names map[string]string) (func(string, ...string) ([]byte, error), *[]string) {
	t.Helper()
	var ran []string
	return func(name string, args ...string) ([]byte, error) {
		ran = append(ran, strings.Join(append([]string{name}, args...), " "))
		if name != "dscl" {
			t.Errorf("ran %s %q, want dscl", name, args)
			return nil, nil
		}
		switch {
		case len(args) == 5 && args[1] == "-read":
			return []byte(read), readErr
		case len(args) == 6 && args[1] == "-search":
			if resolved, ok := names[args[4]]; ok {
				return []byte(resolved + "\n"), nil
			}
			return nil, exitError(t, 1)
		}
		t.Errorf("unexpected dscl arguments %q", args)
		return nil, nil
	}, &ran
}

// TestGroupMembersDarwin checks that GroupMembership and NestedGroups are read
// from dscl, with a missing key treated as no members and a missing record as a
// query failure.
func TestGroupMembersDarwin(t *testing.T) {
	const readCommand = "dscl . -read /Groups/peers GroupMembership NestedGroups"

	t.Run("members and nested groups", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, ran := darwinGroupRecordStub(t,
			"GroupMembership: bob alice\nNestedGroups: A1B2C3\n", nil,
			map[string]string{"A1B2C3": "team-a"})
		opts.Run = run
		members, err := groupMembers(opts, "peers")
		if err != nil {
			t.Fatalf("groupMembers: %v", err)
		}
		if want := []string{"alice", "bob", "team-a"}; !slices.Equal(members, want) {
			t.Errorf("members = %q, want %q", members, want)
		}
		wantRan := []string{readCommand, "dscl . -search /Groups GeneratedUID A1B2C3 RecordName"}
		if !slices.Equal(*ran, wantRan) {
			t.Errorf("commands = %q, want %q", *ran, wantRan)
		}
	})

	t.Run("continuation lines", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, _ := darwinGroupRecordStub(t,
			"GroupMembership: bob\n alice\nNestedGroups:\n A1B2C3\n", nil,
			map[string]string{"A1B2C3": "team-a"})
		opts.Run = run
		members, err := groupMembers(opts, "peers")
		if err != nil {
			t.Fatalf("groupMembers: %v", err)
		}
		if want := []string{"alice", "bob", "team-a"}; !slices.Equal(members, want) {
			t.Errorf("members = %q, want %q", members, want)
		}
	})

	t.Run("nested groups only", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, _ := darwinGroupRecordStub(t,
			"NestedGroups: A1B2C3\n", nil,
			map[string]string{"A1B2C3": "team-a"})
		opts.Run = run
		members, err := groupMembers(opts, "peers")
		if err != nil {
			t.Fatalf("groupMembers: %v", err)
		}
		if want := []string{"team-a"}; !slices.Equal(members, want) {
			t.Errorf("members = %q, want %q", members, want)
		}
	})

	t.Run("unresolved nested group keeps its guid", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, _ := darwinGroupRecordStub(t,
			"NestedGroups: A1B2C3\n", nil, nil)
		opts.Run = run
		members, err := groupMembers(opts, "peers")
		if err != nil {
			t.Fatalf("groupMembers: %v", err)
		}
		if want := []string{"A1B2C3"}; !slices.Equal(members, want) {
			t.Errorf("members = %q, want the unresolved GUID %q", members, want)
		}
	})

	t.Run("missing nested groups key", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, _ := darwinGroupRecordStub(t,
			"GroupMembership: bob\nNo such key: NestedGroups\n", exitError(t, 1), nil)
		opts.Run = run
		members, err := groupMembers(opts, "peers")
		if err != nil {
			t.Fatalf("groupMembers: %v", err)
		}
		if want := []string{"bob"}; !slices.Equal(members, want) {
			t.Errorf("members = %q, want %q", members, want)
		}
	})

	t.Run("missing nested groups key with a continuation member", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, _ := darwinGroupRecordStub(t,
			"GroupMembership: bob\n alice\nNo such key: NestedGroups\n", exitError(t, 1), nil)
		opts.Run = run
		members, err := groupMembers(opts, "peers")
		if err != nil {
			t.Fatalf("groupMembers: %v", err)
		}
		if want := []string{"alice", "bob"}; !slices.Equal(members, want) {
			t.Errorf("members = %q, want %q", members, want)
		}
	})

	t.Run("no members", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, _ := darwinGroupRecordStub(t,
			"No such key: GroupMembership\nNo such key: NestedGroups\n", exitError(t, 1), nil)
		opts.Run = run
		members, err := groupMembers(opts, "peers")
		if err != nil {
			t.Fatalf("groupMembers: %v", err)
		}
		if len(members) != 0 {
			t.Errorf("members = %q, want none", members)
		}
	})

	t.Run("record missing", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, _ := darwinGroupRecordStub(t,
			"eDSRecordNotFound\n", exitError(t, 1), nil)
		opts.Run = run
		if _, err := groupMembers(opts, "peers"); err == nil || !strings.Contains(err.Error(), "cannot read the members") {
			t.Errorf("groupMembers error = %v, want a query failure", err)
		}
	})

	t.Run("unexplained failure", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.GroupMembers = nil
		run, _ := darwinGroupRecordStub(t,
			"GroupMembership: bob\n", exitError(t, 1), nil)
		opts.Run = run
		if _, err := groupMembers(opts, "peers"); err == nil || !strings.Contains(err.Error(), "cannot read the members") {
			t.Errorf("groupMembers error = %v, want a query failure", err)
		}
	})
}

// TestGroupMembersDarwinUsesRealDscl checks group member reading against the
// host's directory service.
func TestGroupMembersDarwinUsesRealDscl(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("dscl runs only on macOS")
	}
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.GroupMembers = nil
	opts.Run = func(name string, args ...string) ([]byte, error) {
		return exec.Command(name, args...).CombinedOutput()
	}

	// staff exists on every macOS installation.
	members, err := groupMembers(opts, "staff")
	if err != nil {
		t.Fatalf("groupMembers(staff): %v", err)
	}
	for _, member := range members {
		if member == "" || strings.ContainsAny(member, " \t:") {
			t.Errorf("member %q is neither an account nor a group name", member)
		}
	}
}

// TestPrimaryGroupAccountsLinux checks that accounts whose primary group is the
// target are read from getent passwd.
func TestPrimaryGroupAccountsLinux(t *testing.T) {
	opts := baseOptions(t)
	opts.PrimaryGroupAccounts = nil
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name != "getent" || !slices.Equal(args, []string{"passwd"}) {
			t.Errorf("ran %s %q, want getent passwd", name, args)
		}
		return []byte("alice:x:1000:998:Alice:/home/alice:/bin/sh\nroot:x:0:0:root:/root:/bin/sh\n"), nil
	}
	accounts, err := primaryGroupAccounts(opts, 998)
	if err != nil {
		t.Fatalf("primaryGroupAccounts: %v", err)
	}
	if want := []string{"alice"}; !slices.Equal(accounts, want) {
		t.Errorf("accounts = %q, want %q", accounts, want)
	}
}

// TestPrimaryGroupAccountsDarwin checks that accounts whose primary group is the
// target are read from dscl.
func TestPrimaryGroupAccountsDarwin(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.PrimaryGroupAccounts = nil
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name != "dscl" || !slices.Equal(args, []string{".", "-list", "/Users", "PrimaryGroupID"}) {
			t.Errorf("ran %s %q, want the dscl account list", name, args)
		}
		return []byte("alice 998\nroot 0\n"), nil
	}
	accounts, err := primaryGroupAccounts(opts, 998)
	if err != nil {
		t.Fatalf("primaryGroupAccounts: %v", err)
	}
	if want := []string{"alice"}; !slices.Equal(accounts, want) {
		t.Errorf("accounts = %q, want %q", accounts, want)
	}
}

// TestInstallSystemCountsAPrimaryGroupAccountAsAMember checks that an account
// with the administration group as its primary group makes the installation
// refuse an unexplained group.
func TestInstallSystemCountsAPrimaryGroupAccountAsAMember(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = func(string) (int, bool, error) { return 998, true, nil }
	opts.GroupMembers = func(string) ([]string, error) { return nil, nil }
	opts.PrimaryGroupAccounts = func(int) ([]string, error) { return []string{"alice"}, nil }
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although an account's primary group would administer the system Broker")
	}
	want := `cannot use the existing group "peers" as the administration group: its member alice would be able to manage the system Broker; pass --admin-group peers to accept them, or pass --admin-group with another name`
	if err.Error() != want {
		t.Errorf("Install error = %q, want %q", err, want)
	}
	assertNoEntries(t, opts.Root)
}

// TestInstallSystemSkipsTheMemberLookupWhenTheDecisionIsSettled checks that
// naming the group or keeping an existing configuration file skips the member
// lookup.
func TestInstallSystemSkipsTheMemberLookupWhenTheDecisionIsSettled(t *testing.T) {
	cases := []struct {
		name   string
		named  bool
		config bool
	}{
		{name: "administrator named the group", named: true},
		{name: "configuration file already exists", config: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Level = LevelSystem
			opts.EUID = 0
			opts.GroupGID = func(string) (int, bool, error) { return 998, true, nil }
			calls := 0
			opts.GroupMembers = func(string) ([]string, error) {
				calls++
				return []string{"alice"}, nil
			}
			if tc.named {
				opts.AdminGroup = DefaultAdminGroup
			}
			if tc.config {
				writeExistingSystemConfig(t, opts.Root)
			}
			var cmds []string
			started := false
			opts.Run = recordCommandsUntil(&cmds, &started, "restart")
			opts.Ready = readyAfterStart(&started)

			res, err := Install(opts)
			if err != nil {
				t.Fatalf("Install: %v", err)
			}
			if calls != 0 {
				t.Errorf("groupMembers was called %d times, want 0", calls)
			}
			if res.AdminGroupMembersQueried {
				t.Error("AdminGroupMembersQueried = true, want false")
			}
			if len(res.AdminGroupMembers) != 0 {
				t.Errorf("AdminGroupMembers = %q, want none", res.AdminGroupMembers)
			}
		})
	}
}

// TestInstallSystemRefusesAGroupRecordedUnderAnotherName checks that only a
// record naming this group explains its members.
func TestInstallSystemRefusesAGroupRecordedUnderAnotherName(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = func(string) (int, bool, error) { return 998, true, nil }
	opts.GroupMembers = func(string) ([]string, error) { return []string{"alice"}, nil }
	writeAdminGroupRecord(t, opts.Root, "another-group")
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err == nil {
		t.Fatal("Install accepted a record naming another group")
	}
	if _, statErr := os.Stat(filepath.Join(opts.Root, "etc/peers/config.yaml")); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("a refused installation wrote the configuration file: %v", statErr)
	}
}

// staticRun returns a Run that answers every command with one output and error.
func staticRun(out []byte, err error) func(string, ...string) ([]byte, error) {
	return func(string, ...string) ([]byte, error) { return out, err }
}

// TestEnsureAdminGroupReportsDatabaseFailures checks that an unreadable group
// or account database fails the installation.
func TestEnsureAdminGroupReportsDatabaseFailures(t *testing.T) {
	membersErr := errors.New("group database unavailable")
	accountsErr := errors.New("account database unavailable")
	lookupErr := errors.New("group lookup failed")

	t.Run("member list", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		opts.GroupMembers = func(string) ([]string, error) { return nil, membersErr }

		var res Result
		if _, err := ensureAdminGroup(opts, &res); !errors.Is(err, membersErr) {
			t.Fatalf("ensureAdminGroup error = %v, want %v", err, membersErr)
		}
	})

	t.Run("primary group accounts", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		opts.PrimaryGroupAccounts = func(int) ([]string, error) { return nil, accountsErr }

		var res Result
		if _, err := ensureAdminGroup(opts, &res); !errors.Is(err, accountsErr) {
			t.Fatalf("ensureAdminGroup error = %v, want %v", err, accountsErr)
		}
	})

	t.Run("second lookup after creation", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		created := false
		opts.GroupGID = func(string) (int, bool, error) {
			if created {
				return 0, false, lookupErr
			}
			return 0, false, nil
		}
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if name == "groupadd" {
				created = true
			}
			return nil, nil
		}

		var res Result
		if _, err := ensureAdminGroup(opts, &res); !errors.Is(err, lookupErr) {
			t.Fatalf("ensureAdminGroup error = %v, want %v", err, lookupErr)
		}
		if want := []string{"groupadd --system peers"}; !slices.Equal(res.Commands, want) {
			t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
		}
	})
}

// TestGroupMembersReportsQueryFailures checks the lookup errors and the
// platform check of groupMembers, none of which may be read as an empty group.
func TestGroupMembersReportsQueryFailures(t *testing.T) {
	injected := errors.New("member lookup failed")
	cases := []struct {
		name    string
		opts    func(*testing.T) Options
		want    string
		wantErr error
	}{
		{
			name: "injected lookup",
			opts: func(t *testing.T) Options {
				o := baseOptions(t)
				o.GroupMembers = func(string) ([]string, error) { return nil, injected }
				return o
			},
			wantErr: injected,
		},
		{
			name: "unsupported platform",
			opts: func(t *testing.T) Options {
				o := baseOptions(t)
				o.GOOS = "freebsd"
				o.GroupMembers = nil
				return o
			},
			want: `cannot read the members of group "peers" on platform "freebsd"`,
		},
		{
			name: "linux query failure",
			opts: func(t *testing.T) Options {
				o := baseOptions(t)
				o.GroupMembers = nil
				o.Run = staticRun([]byte("nsswitch broken"), errors.New("exit status 1"))
				return o
			},
			want: `cannot read the members of group "peers": exit status 1: nsswitch broken`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			members, err := groupMembers(tc.opts(t), "peers")
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("groupMembers error = %v, want %v", err, tc.wantErr)
				}
			} else if err == nil || err.Error() != tc.want {
				t.Fatalf("groupMembers error = %v, want %q", err, tc.want)
			}
			if members != nil {
				t.Errorf("members = %q, want none on failure", members)
			}
		})
	}
}

// TestGroupMembersLinuxTreatsAShortRecordAsNoMembers covers a getent line with
// no member field: the group has no supplementary members.
func TestGroupMembersLinuxTreatsAShortRecordAsNoMembers(t *testing.T) {
	opts := baseOptions(t)
	opts.GroupMembers = nil
	opts.Run = staticRun([]byte("peers:x\n"), nil)

	members, err := groupMembers(opts, "peers")
	if err != nil {
		t.Fatalf("groupMembers: %v", err)
	}
	if len(members) != 0 {
		t.Errorf("members = %q, want none", members)
	}
}

// TestOnlyMissingKeysRejectsAContinuationWithoutAKey covers a dscl line that
// continues an attribute that was never named, while a missing-key note on its
// own is accepted.
func TestOnlyMissingKeysRejectsAContinuationWithoutAKey(t *testing.T) {
	if onlyMissingKeys("No such key: NestedGroups\n  orphan value\n") {
		t.Error("onlyMissingKeys accepted a continuation line with no attribute above it")
	}
	if !onlyMissingKeys("No such key: NestedGroups\n") {
		t.Error("onlyMissingKeys rejected output that is only a missing-key note")
	}
}

// TestLookupGroupByGUIDReturnsEmptyWithoutAName covers a search that answers
// with no record name.
func TestLookupGroupByGUIDReturnsEmptyWithoutAName(t *testing.T) {
	opts := baseOptions(t)
	opts.Run = staticRun([]byte("\n\n"), nil)

	if got := lookupGroupByGUID(opts, "A1B2C3"); got != "" {
		t.Errorf("lookupGroupByGUID = %q, want an empty name", got)
	}
}

// TestLookupGroupReportsLookupFailures pins the error of each failed group
// lookup: an unsupported platform, an unreadable id, a dscl failure without
// output, and a non-numeric id.
func TestLookupGroupReportsLookupFailures(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		want string
	}{
		{
			name: "unsupported platform",
			opts: Options{GOOS: "freebsd"},
			want: `cannot look up the group on platform "freebsd"`,
		},
		{
			name: "linux non-numeric id",
			opts: Options{GOOS: "linux", Run: staticRun([]byte("staff:x:nope:\n"), nil)},
			want: `cannot read group staff: group id "nope" is not a number`,
		},
		{
			name: "darwin failure without output",
			opts: Options{GOOS: "darwin", Run: staticRun(nil, errors.New("boom"))},
			want: `cannot look up group "staff": boom`,
		},
		{
			name: "darwin non-numeric id",
			opts: Options{GOOS: "darwin", Run: staticRun([]byte("PrimaryGroupID: nope\n"), nil)},
			want: `cannot read group staff: group id "nope" is not a number`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gid, exists, err := lookupGroup(tc.opts, "staff")
			if err == nil || err.Error() != tc.want {
				t.Fatalf("lookupGroup error = %v, want %q", err, tc.want)
			}
			if gid != 0 || exists {
				t.Errorf("lookupGroup = (%d, %v), want (0, false) on failure", gid, exists)
			}
		})
	}
}

// TestCreateAdminGroupRejectsAnUnsupportedPlatform checks that the group is not
// created with a guessed command on a platform without one.
func TestCreateAdminGroupRejectsAnUnsupportedPlatform(t *testing.T) {
	opts := Options{GOOS: "freebsd", Run: func(name string, args ...string) ([]byte, error) {
		t.Errorf("createAdminGroup ran %s", name)
		return nil, nil
	}}
	var res Result

	err := createAdminGroup(opts, &res, "peers")
	const want = `cannot create the group on platform "freebsd"`
	if err == nil || err.Error() != want {
		t.Fatalf("createAdminGroup error = %v, want %q", err, want)
	}
	if len(res.Commands) != 0 {
		t.Errorf("Result.Commands = %q, want none", res.Commands)
	}
}
