package service

import (
	"errors"
	"github.com/wangzw/peers/internal/accountdb"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

func writeFileUnder(t *testing.T, root, path, content string) string {
	t.Helper()
	rootedPath := filepath.Join(root, path)
	if err := os.MkdirAll(filepath.Dir(rootedPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rootedPath, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return rootedPath
}

// TestServiceBinaryReadsSystemdUnits checks that ServiceBinary returns the
// ExecStart binary of user and system units, the program-name link the
// definition starts, including unescaped systemd sigils.
func TestServiceBinaryReadsSystemdUnits(t *testing.T) {
	cases := []struct {
		name   string
		opts   func(t *testing.T) Options
		exe    string
		unit   func(string) (string, error)
		expect string
	}{
		{
			name:   "user unit",
			opts:   func(t *testing.T) Options { return baseOptions(t) },
			exe:    "/opt/peer tools/bin/peers",
			unit:   SystemdUserUnit,
			expect: "/opt/peer tools/bin/peers-broker",
		},
		{
			name: "system unit",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.Level = LevelSystem
				return opts
			},
			exe:    "/usr/local/bin/peers",
			unit:   SystemdSystemUnit,
			expect: "/usr/local/bin/peers-broker",
		},
		{
			name:   "systemd sigils are unescaped",
			opts:   func(t *testing.T) Options { return baseOptions(t) },
			exe:    "/opt/100%/a$b/peers",
			unit:   SystemdUserUnit,
			expect: "/opt/100%/a$b/peers-broker",
		},
		{
			name: "relay user unit",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.Kind = KindRelay
				return opts
			},
			exe:    "/usr/local/bin/peers",
			unit:   RelaySystemdUserUnit,
			expect: "/usr/local/bin/peers-relay",
		},
		{
			name: "relay system unit",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.Kind = KindRelay
				opts.Level = LevelSystem
				return opts
			},
			exe:    "/usr/local/bin/peers",
			unit:   RelaySystemdSystemUnit,
			expect: "/usr/local/bin/peers-relay",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts(t)
			path, err := unitPath(opts)
			if err != nil {
				t.Fatal(err)
			}
			content, err := tc.unit(tc.exe)
			if err != nil {
				t.Fatal(err)
			}
			writeFileUnder(t, opts.Root, path, content)

			got, ok, err := ServiceBinary(opts)
			if err != nil {
				t.Fatalf("ServiceBinary: %v", err)
			}
			if !ok {
				t.Fatal("ServiceBinary reported no definition")
			}
			if got != tc.expect {
				t.Errorf("ServiceBinary = %q, want %q", got, tc.expect)
			}
		})
	}
}

// TestServiceBinaryReadsLaunchdPlists checks that ServiceBinary returns the
// first ProgramArguments item of user and system plists, the program-name link
// the definition starts.
func TestServiceBinaryReadsLaunchdPlists(t *testing.T) {
	cases := []struct {
		name   string
		opts   func(t *testing.T) Options
		exe    string
		unit   func(string) (string, error)
		expect string
	}{
		{
			name: "user plist",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.GOOS = "darwin"
				opts.Home = "/Users/alice"
				return opts
			},
			exe: "/Users/alice/bin/peers",
			unit: func(exe string) (string, error) {
				return LaunchAgentPlist(exe, "/Users/alice/Library/Logs/peers/broker.log")
			},
			expect: "/Users/alice/bin/peers-broker",
		},
		{
			name: "system plist",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.GOOS = "darwin"
				opts.Home = "/Users/alice"
				opts.Level = LevelSystem
				return opts
			},
			exe:    "/usr/local/bin/peers",
			unit:   LaunchDaemonPlist,
			expect: "/usr/local/bin/peers-broker",
		},
		{
			name: "relay user plist",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.GOOS = "darwin"
				opts.Home = "/Users/alice"
				opts.Kind = KindRelay
				return opts
			},
			exe: "/Users/alice/bin/peers",
			unit: func(exe string) (string, error) {
				return RelayLaunchAgentPlist(exe, "/Users/alice/Library/Logs/peers/relay.log")
			},
			expect: "/Users/alice/bin/peers-relay",
		},
		{
			name: "relay system plist",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.GOOS = "darwin"
				opts.Home = "/Users/alice"
				opts.Kind = KindRelay
				opts.Level = LevelSystem
				return opts
			},
			exe:    "/usr/local/bin/peers",
			unit:   RelayLaunchDaemonPlist,
			expect: "/usr/local/bin/peers-relay",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts(t)
			path, err := unitPath(opts)
			if err != nil {
				t.Fatal(err)
			}
			content, err := tc.unit(tc.exe)
			if err != nil {
				t.Fatal(err)
			}
			writeFileUnder(t, opts.Root, path, content)

			got, ok, err := ServiceBinary(opts)
			if err != nil {
				t.Fatalf("ServiceBinary: %v", err)
			}
			if !ok {
				t.Fatal("ServiceBinary reported no definition")
			}
			if got != tc.expect {
				t.Errorf("ServiceBinary = %q, want %q", got, tc.expect)
			}
		})
	}
}

// TestServiceBinaryWithoutDefinition checks that ServiceBinary reports no
// definition when no unit file exists.
func TestServiceBinaryWithoutDefinition(t *testing.T) {
	opts := baseOptions(t)
	got, ok, err := ServiceBinary(opts)
	if err != nil {
		t.Fatalf("ServiceBinary: %v", err)
	}
	if ok || got != "" {
		t.Errorf("ServiceBinary = %q, %v, want no definition", got, ok)
	}
}

// TestServiceBinaryReadsOnlyItsKindsSlot checks that an installed Broker
// definition does not answer for the relay slot.
func TestServiceBinaryReadsOnlyItsKindsSlot(t *testing.T) {
	opts := baseOptions(t)
	path, err := unitPath(opts)
	if err != nil {
		t.Fatal(err)
	}
	content, err := SystemdUserUnit(opts.Exe)
	if err != nil {
		t.Fatal(err)
	}
	writeFileUnder(t, opts.Root, path, content)

	relayOpts := opts
	relayOpts.Kind = KindRelay
	got, ok, err := ServiceBinary(relayOpts)
	if err != nil {
		t.Fatalf("ServiceBinary(relay): %v", err)
	}
	if ok || got != "" {
		t.Errorf("ServiceBinary(relay) = %q, %v, want no relay definition", got, ok)
	}
}

// TestServiceBinaryRejectsDefinitionWithoutProgram checks that ServiceBinary
// rejects a unit without ExecStart.
func TestServiceBinaryRejectsDefinitionWithoutProgram(t *testing.T) {
	opts := baseOptions(t)
	path, err := unitPath(opts)
	if err != nil {
		t.Fatal(err)
	}
	writeFileUnder(t, opts.Root, path, "[Service]\nRestart=always\n")
	if _, _, err := ServiceBinary(opts); err == nil {
		t.Fatal("ServiceBinary accepted a definition without ExecStart")
	}
}

// TestRemoveRuntimeDir checks that RemoveRuntimeDir removes the runtime
// directory at each level and platform and reports nothing the second time.
func TestRemoveRuntimeDir(t *testing.T) {
	cases := []struct {
		name    string
		opts    func(t *testing.T) Options
		runtime string
	}{
		{
			name:    "linux user",
			opts:    func(t *testing.T) Options { return baseOptions(t) },
			runtime: "/tmp/peers-1000",
		},
		{
			name: "linux system",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.Level = LevelSystem
				opts.EUID = 0
				return opts
			},
			runtime: "/run/peers",
		},
		{
			name: "darwin user",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.GOOS = "darwin"
				opts.Home = "/Users/alice"
				return opts
			},
			runtime: "/tmp/peers-1000",
		},
		{
			name: "darwin system",
			opts: func(t *testing.T) Options {
				opts := baseOptions(t)
				opts.GOOS = "darwin"
				opts.Home = "/Users/alice"
				opts.Level = LevelSystem
				opts.EUID = 0
				return opts
			},
			runtime: "/var/run/peers",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts(t)
			writeFileUnder(t, opts.Root, filepath.Join(tc.runtime, "broker.sock"), "socket")

			removed, err := RemoveRuntimeDir(opts)
			if err != nil {
				t.Fatalf("RemoveRuntimeDir: %v", err)
			}
			if !slices.Equal(removed, []string{tc.runtime}) {
				t.Errorf("removed = %q, want %q", removed, tc.runtime)
			}
			if _, err := os.Stat(filepath.Join(opts.Root, tc.runtime)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("runtime directory still exists: %v", err)
			}

			again, err := RemoveRuntimeDir(opts)
			if err != nil {
				t.Fatalf("second RemoveRuntimeDir: %v", err)
			}
			if len(again) != 0 {
				t.Errorf("second RemoveRuntimeDir removed %q, want nothing", again)
			}
		})
	}
}

// TestPurgeDataLinuxUser checks that a Linux user purge removes the data
// directory, the relay's files inside it, and both systemd drop-ins.
func TestPurgeDataLinuxUser(t *testing.T) {
	opts := baseOptions(t)
	writeFileUnder(t, opts.Root, "/home/alice/.peers/config.yaml", "broker: {}\n")
	writeFileUnder(t, opts.Root, "/home/alice/.peers/relays.yaml", "relays: {}\n")
	writeFileUnder(t, opts.Root, "/home/alice/.peers/identity.key", "key")
	writeFileUnder(t, opts.Root, "/home/alice/.peers/relay.yaml", "relay: {}\n")
	writeFileUnder(t, opts.Root, "/home/alice/.peers/relay-users.yaml", "users: []\n")
	writeFileUnder(t, opts.Root, "/home/alice/.peers/relay/relay-status.json", "{}\n")
	writeFileUnder(t, opts.Root, "/home/alice/.config/systemd/user/peers.service.d/proxy.conf", "[Service]\n")
	writeFileUnder(t, opts.Root, "/home/alice/.config/systemd/user/peers-relay.service.d/proxy.conf", "[Service]\n")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := []string{
		"/home/alice/.config/systemd/user/peers.service.d",
		"/home/alice/.config/systemd/user/peers-relay.service.d",
		"/home/alice/.peers",
	}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	for _, path := range want {
		if _, err := os.Stat(filepath.Join(opts.Root, path)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still exists: %v", path, err)
		}
	}
	if _, err := os.Stat(filepath.Join(opts.Root, "/home/alice/.peers/relays.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("relays.yaml still exists: %v", err)
	}
}

// TestPurgeDataLinuxSystem checks that a Linux system purge removes the
// configuration, data, audit log, drop-in and empty log directory, and deletes
// the recorded admin group.
func TestPurgeDataLinuxSystem(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0

	writeFileUnder(t, opts.Root, "/etc/peers/config.yaml", "broker: {}\n")
	writeFileUnder(t, opts.Root, "/etc/peers/relays.yaml", "relays: {}\n")
	writeFileUnder(t, opts.Root, "/etc/peers/relay.yaml", "relay: {}\n")
	writeFileUnder(t, opts.Root, "/etc/peers/relay-users.yaml", "users: []\n")
	writeFileUnder(t, opts.Root, "/var/lib/peers/identity.key", "key")
	writeFileUnder(t, opts.Root, "/var/lib/peers/relay/relay-status.json", "{}\n")
	writeFileUnder(t, opts.Root, "/var/log/peers/audit.log", "audit\n")
	writeFileUnder(t, opts.Root, "/etc/systemd/system/peers.service.d/proxy.conf", "[Service]\n")
	writeFileUnder(t, opts.Root, "/etc/systemd/system/peers-relay.service.d/proxy.conf", "[Service]\n")

	gid := configGID(t, opts, "/etc/peers/config.yaml")
	writeFileUnder(t, opts.Root, adminGroupRecord, "ops\n")
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if name == "getent" && slices.Equal(args, []string{"passwd"}) {
			return []byte("root:x:0:0:root:/root:/bin/sh\n"), nil
		}
		if name == "getent" && len(args) == 2 && args[0] == "group" {
			switch args[1] {
			case strconv.Itoa(gid):
				return []byte("ops:x:" + strconv.Itoa(gid) + ":\n"), nil
			case "ops":
				return []byte("ops:x:" + strconv.Itoa(gid) + ":\n"), nil
			}
		}
		return nil, nil
	}

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := []string{
		"/etc/peers",
		"/var/lib/peers",
		"/var/log/peers/audit.log",
		"/etc/systemd/system/peers.service.d",
		"/etc/systemd/system/peers-relay.service.d",
		"/var/log/peers",
		"group ops",
	}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	if !slices.Contains(cmds, "groupdel ops") {
		t.Errorf("commands = %q, want groupdel ops", cmds)
	}
	for _, path := range want {
		if !strings.HasPrefix(path, "/") {
			continue
		}
		if _, err := os.Stat(filepath.Join(opts.Root, path)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still exists: %v", path, err)
		}
	}
	if _, err := os.Stat(filepath.Join(opts.Root, "/etc/peers/relays.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("relays.yaml still exists: %v", err)
	}
}

// TestPurgeDataLinuxSystemRemovesRotatedAuditGenerations checks that the Linux
// system purge removes each rotated audit file by name, leaves near-miss names,
// and prunes the log directory only when nothing remains.
func TestPurgeDataLinuxSystemRemovesRotatedAuditGenerations(t *testing.T) {
	const logDir = "/var/log/peers"

	t.Run("keeps the directory while a near-miss file remains", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		opts.EUID = 0
		writeFileUnder(t, opts.Root, logDir+"/audit.log", "audit\n")
		for _, name := range []string{"audit.log.1", "audit.log.2", "audit.log.3"} {
			writeFileUnder(t, opts.Root, logDir+"/"+name, name+"\n")
		}
		nearMisses := []string{"audit.log.0", "audit.log.01", "audit.log.1x", "audit.log.bak"}
		for _, name := range nearMisses {
			writeFileUnder(t, opts.Root, logDir+"/"+name, "keep\n")
		}
		target := writeFileUnder(t, opts.Root, "/srv/kept.log", "target\n")
		link := filepath.Join(opts.Root, logDir, "audit.log.4")
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("create the generation link: %v", err)
		}

		removed, err := PurgeData(opts)
		if err != nil {
			t.Fatalf("PurgeData: %v", err)
		}
		for _, name := range []string{"audit.log", "audit.log.1", "audit.log.2", "audit.log.3"} {
			if !slices.Contains(removed, logDir+"/"+name) {
				t.Errorf("removed = %q, want %s", removed, logDir+"/"+name)
			}
			if _, err := os.Lstat(filepath.Join(opts.Root, logDir, name)); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s still exists: %v", name, err)
			}
		}
		linkRemoved := false
		for _, entry := range removed {
			if strings.HasPrefix(entry, "link "+logDir+"/audit.log.4") {
				linkRemoved = true
			}
		}
		if !linkRemoved {
			t.Errorf("removed = %q, want the audit.log.4 link", removed)
		}
		if _, err := os.Lstat(link); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the generation link still exists: %v", err)
		}
		if _, err := os.Stat(target); err != nil {
			t.Errorf("the link target was removed: %v", err)
		}
		for _, name := range nearMisses {
			if _, err := os.Lstat(filepath.Join(opts.Root, logDir, name)); err != nil {
				t.Errorf("near-miss %s was removed: %v", name, err)
			}
		}
		if _, err := os.Stat(filepath.Join(opts.Root, logDir)); err != nil {
			t.Errorf("%s was pruned while a near-miss file remains: %v", logDir, err)
		}
	})

	t.Run("prunes the directory when only generations were there", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		opts.EUID = 0
		writeFileUnder(t, opts.Root, logDir+"/audit.log", "audit\n")
		writeFileUnder(t, opts.Root, logDir+"/audit.log.1", "gen\n")

		removed, err := PurgeData(opts)
		if err != nil {
			t.Fatalf("PurgeData: %v", err)
		}
		for _, want := range []string{logDir + "/audit.log", logDir + "/audit.log.1", logDir} {
			if !slices.Contains(removed, want) {
				t.Errorf("removed = %q, want %s", removed, want)
			}
		}
		if _, err := os.Stat(filepath.Join(opts.Root, logDir)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s was not pruned: %v", logDir, err)
		}
	})
}

// TestPurgeDataDarwinUser checks that a darwin user purge removes the data
// directory and the log directory, including the relay's files in each.
func TestPurgeDataDarwinUser(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Home = "/Users/alice"
	writeFileUnder(t, opts.Root, "/Users/alice/.peers/config.yaml", "broker: {}\n")
	writeFileUnder(t, opts.Root, "/Users/alice/.peers/relays.yaml", "relays: {}\n")
	writeFileUnder(t, opts.Root, "/Users/alice/.peers/relay.yaml", "relay: {}\n")
	writeFileUnder(t, opts.Root, "/Users/alice/Library/Logs/peers/broker.log", "log\n")
	writeFileUnder(t, opts.Root, "/Users/alice/Library/Logs/peers/relay.log", "log\n")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := []string{"/Users/alice/Library/Logs/peers", "/Users/alice/.peers"}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	for _, path := range []string{
		"/Users/alice/.peers/relays.yaml",
		"/Users/alice/.peers/relay.yaml",
		"/Users/alice/Library/Logs/peers/relay.log",
	} {
		if _, err := os.Stat(filepath.Join(opts.Root, path)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still exists: %v", path, err)
		}
	}
}

// TestPurgeDataDarwinSystem checks that a darwin system purge removes the
// configuration, data and log directories, including the relay's files, and
// deletes the recorded admin group.
func TestPurgeDataDarwinSystem(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Home = "/Users/alice"
	opts.Level = LevelSystem
	opts.EUID = 0

	writeFileUnder(t, opts.Root, "/etc/peers/config.yaml", "broker: {}\n")
	writeFileUnder(t, opts.Root, "/etc/peers/relays.yaml", "relays: {}\n")
	writeFileUnder(t, opts.Root, "/etc/peers/relay.yaml", "relay: {}\n")
	writeFileUnder(t, opts.Root, "/var/lib/peers/identity.key", "key")
	writeFileUnder(t, opts.Root, "/var/lib/peers/relay/relay-status.json", "{}\n")
	writeFileUnder(t, opts.Root, "/var/log/peers/audit.log", "audit\n")
	writeFileUnder(t, opts.Root, "/var/log/peers/broker.log", "log\n")
	writeFileUnder(t, opts.Root, "/var/log/peers-relay/relay.log", "log\n")

	gid := configGID(t, opts, "/etc/peers/config.yaml")
	writeFileUnder(t, opts.Root, adminGroupRecord, "ops\n")
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case name == "dscl" && slices.Equal(args, []string{".", "-list", "/Groups", "PrimaryGroupID"}):
			// A second group must not share the configuration file's gid, or the
			// lookup resolves the owner to that group.
			return []byte("staff 1\nops " + strconv.Itoa(gid) + "\n"), nil
		case name == "dscl" && slices.Equal(args, []string{".", "-list", "/Users", "PrimaryGroupID"}):
			return []byte("root 0\n"), nil
		case name == "dscl" && len(args) == 3 && args[0] == "." && args[1] == "-read" && args[2] == "/Groups/ops":
			return []byte("PrimaryGroupID: " + strconv.Itoa(gid) + "\n"), nil
		}
		return nil, nil
	}

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := []string{"/etc/peers", "/var/lib/peers", "/var/log/peers-relay", "/var/log/peers", "group ops"}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	if _, err := os.Stat(filepath.Join(opts.Root, "/etc/peers/relays.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("relays.yaml still exists: %v", err)
	}
	if !slices.Contains(cmds, "dseditgroup -o delete ops") {
		t.Errorf("commands = %q, want dseditgroup -o delete ops", cmds)
	}
}

// TestPurgeDataKeepsUnknownGroup checks that a system purge removes no group the
// group database does not know.
func TestPurgeDataKeepsUnknownGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = func(string) (int, bool, error) { return 0, false, nil }
	opts.Run = func(string, ...string) ([]byte, error) { return nil, nil }

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	for _, path := range removed {
		if strings.HasPrefix(path, "group ") {
			t.Errorf("removed %q although the group does not exist", path)
		}
	}
}

// TestPurgeDataKeepsAnUnrecordedGroupWhenConfigIsGone checks that a purge
// without a record keeps the default group and reports why.
func TestPurgeDataKeepsAnUnrecordedGroupWhenConfigIsGone(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		return nil, nil
	}

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if slices.Contains(removed, "group "+DefaultAdminGroup) {
		t.Errorf("removed = %q, want the unrecorded group kept", removed)
	}
	if slices.Contains(cmds, "groupdel "+DefaultAdminGroup) {
		t.Errorf("commands = %q, want no group deletion", cmds)
	}
	if !groupKept(removed, DefaultAdminGroup) {
		t.Errorf("removed = %q, want a kept-group message naming %s", removed, DefaultAdminGroup)
	}
}

// TestOtherAccountBrokers checks that OtherAccountBrokers skips this account and
// the accounts that do not answer and lists the rest's account names sorted by
// uid.
func TestOtherAccountBrokers(t *testing.T) {
	opts := baseOptions(t)
	for _, uid := range []int{1000, 2000, 3000, 4000} {
		writeFileUnder(t, opts.Root, "/tmp/peers-"+strconv.Itoa(uid)+"/broker.sock", "socket")
	}
	opts.Probe = func(path string) (int, bool) {
		switch path {
		case "/tmp/peers-1000/broker.sock", "/tmp/peers-2000/broker.sock", "/tmp/peers-4000/broker.sock":
			return 4242, true
		}
		return 0, false
	}
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name == "getent" && slices.Equal(args, []string{"passwd", "2000"}) {
			return []byte("bob:x:2000:2000:Bob:/home/bob:/bin/sh\n"), nil
		}
		if name == "getent" && slices.Equal(args, []string{"passwd", "4000"}) {
			return []byte("carol:x:4000:4000:Carol:/home/carol:/bin/sh\n"), nil
		}
		return nil, errors.New("no entry")
	}

	accounts, err := OtherAccountBrokers(opts)
	if err != nil {
		t.Fatalf("OtherAccountBrokers: %v", err)
	}
	if want := []string{"bob", "carol"}; !slices.Equal(accounts, want) {
		t.Errorf("accounts = %q, want %q", accounts, want)
	}
}

// TestOtherAccountBrokersWithoutTemporaryDir checks that OtherAccountBrokers
// returns an empty list and no error when /tmp does not exist.
func TestOtherAccountBrokersWithoutTemporaryDir(t *testing.T) {
	opts := baseOptions(t)
	accounts, err := OtherAccountBrokers(opts)
	if err != nil {
		t.Fatalf("OtherAccountBrokers: %v", err)
	}
	if len(accounts) != 0 {
		t.Errorf("accounts = %q, want none", accounts)
	}
}

func configGID(t *testing.T, opts Options, path string) int {
	t.Helper()
	info, err := os.Lstat(filepath.Join(opts.Root, path))
	if err != nil {
		t.Fatal(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("no owner information")
	}
	return int(st.Gid)
}

const adminGroupRecord = "/var/lib/peers/admin-group"

func purgeGroupOptions(t *testing.T) (Options, int) {
	t.Helper()
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.PrimaryGroupAccounts = nil
	writeFileUnder(t, opts.Root, "/etc/peers/config.yaml", "broker: {}\n")
	return opts, configGID(t, opts, "/etc/peers/config.yaml")
}

func purgeGroupRun(cmds *[]string, gid int, name, passwd string) func(string, ...string) ([]byte, error) {
	return func(command string, args ...string) ([]byte, error) {
		*cmds = append(*cmds, strings.Join(append([]string{command}, args...), " "))
		switch {
		case command == "getent" && slices.Equal(args, []string{"group", strconv.Itoa(gid)}):
			return []byte(name + ":x:" + strconv.Itoa(gid) + ":\n"), nil
		case command == "getent" && slices.Equal(args, []string{"group", name}):
			return []byte(name + ":x:" + strconv.Itoa(gid) + ":\n"), nil
		case command == "getent" && slices.Equal(args, []string{"passwd"}):
			return []byte(passwd), nil
		}
		return nil, nil
	}
}

func groupKept(removed []string, name string) bool {
	for _, entry := range removed {
		if strings.HasPrefix(entry, "kept group "+name+":") {
			return true
		}
	}
	return false
}

// TestPurgeDataKeepsGroupWithoutInstallRecord checks that a purge without a
// record keeps every candidate group, including the default.
func TestPurgeDataKeepsGroupWithoutInstallRecord(t *testing.T) {
	for _, name := range []string{"root", "wheel", "staff", "sudo", "broker-ops"} {
		t.Run(name, func(t *testing.T) {
			opts, gid := purgeGroupOptions(t)
			var cmds []string
			opts.Run = purgeGroupRun(&cmds, gid, name, "root:x:0:0:root:/root:/bin/sh\n")

			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			if slices.Contains(cmds, "groupdel "+name) {
				t.Errorf("removed a group the installation did not record; commands = %q", cmds)
			}
			if !groupKept(removed, name) {
				t.Errorf("removed = %q, want a kept-group message", removed)
			}
		})
	}
}

// TestPurgeDataSkipsAnUnrecordedAbsentGroup checks that a purge without a record
// says nothing about a group that does not exist.
func TestPurgeDataSkipsAnUnrecordedAbsentGroup(t *testing.T) {
	cases := []struct {
		name       string
		withConfig bool
	}{
		{name: "configuration file's group", withConfig: true},
		{name: "default group"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Level = LevelSystem
			opts.EUID = 0
			opts.GroupGID = nil
			if tc.withConfig {
				writeFileUnder(t, opts.Root, "/etc/peers/config.yaml", "broker: {}\n")
			}
			var cmds []string
			opts.Run = func(command string, args ...string) ([]byte, error) {
				cmds = append(cmds, strings.Join(append([]string{command}, args...), " "))
				if command == "getent" && len(args) == 2 && args[0] == "group" {
					return nil, exitError(t, 2)
				}
				return nil, nil
			}

			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			for _, entry := range removed {
				if strings.HasPrefix(entry, "kept group") {
					t.Errorf("removed = %q, want no kept-group message for an absent group", removed)
				}
			}
			if slices.Contains(cmds, "groupdel "+DefaultAdminGroup) {
				t.Errorf("commands = %q, want no group deletion", cmds)
			}
		})
	}
}

// TestPurgeDataKeepsUnrecordedDefaultGroup checks that a purge without a record
// keeps the default group and gives the missing-record reason.
func TestPurgeDataKeepsUnrecordedDefaultGroup(t *testing.T) {
	opts, gid := purgeGroupOptions(t)
	var cmds []string
	opts.Run = purgeGroupRun(&cmds, gid, DefaultAdminGroup, "root:x:0:0:root:/root:/bin/sh\n")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if slices.Contains(cmds, "groupdel "+DefaultAdminGroup) {
		t.Errorf("commands = %q, want no group deletion without a record", cmds)
	}
	if !groupKept(removed, DefaultAdminGroup) {
		t.Errorf("removed = %q, want a kept-group message naming %s", removed, DefaultAdminGroup)
	}
	var kept string
	for _, entry := range removed {
		if strings.HasPrefix(entry, "kept group "+DefaultAdminGroup+":") {
			kept = entry
		}
	}
	if !strings.Contains(kept, "did not record creating it") {
		t.Errorf("kept = %q, want the reason that the installation did not record creating the group", kept)
	}
}

// TestPurgeDataKeepsGroupWhenRecordDiffers checks that a purge keeps the recorded
// group when the configuration file belongs to another group.
func TestPurgeDataKeepsGroupWhenRecordDiffers(t *testing.T) {
	opts, gid := purgeGroupOptions(t)
	writeFileUnder(t, opts.Root, adminGroupRecord, "peers\n")
	var cmds []string
	opts.Run = purgeGroupRun(&cmds, gid, "wheel", "root:x:0:0:root:/root:/bin/sh\n")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if slices.Contains(cmds, "groupdel wheel") || slices.Contains(cmds, "groupdel peers") {
		t.Errorf("removed a group that does not match the record; commands = %q", cmds)
	}
	if !groupKept(removed, "peers") {
		t.Errorf("removed = %q, want a kept-group message", removed)
	}
}

// TestPurgeDataKeepsRootGroup checks that a purge keeps the recorded group when
// its gid is 0.
func TestPurgeDataKeepsRootGroup(t *testing.T) {
	opts, gid := purgeGroupOptions(t)
	writeFileUnder(t, opts.Root, adminGroupRecord, "wheel\n")
	var cmds []string
	opts.Run = purgeGroupRun(&cmds, gid, "wheel", "root:x:0:0:root:/root:/bin/sh\n")
	opts.GroupGID = func(name string) (int, bool, error) {
		if name == "wheel" {
			return 0, true, nil
		}
		return 999, true, nil
	}

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if slices.Contains(cmds, "groupdel wheel") {
		t.Errorf("removed the root group; commands = %q", cmds)
	}
	if !groupKept(removed, "wheel") {
		t.Errorf("removed = %q, want a kept-group message", removed)
	}
}

// TestPurgeDataKeepsPrimaryGroup checks that a purge keeps the recorded group
// when it is an account's primary group.
func TestPurgeDataKeepsPrimaryGroup(t *testing.T) {
	opts, gid := purgeGroupOptions(t)
	writeFileUnder(t, opts.Root, adminGroupRecord, "peers\n")
	var cmds []string
	opts.Run = purgeGroupRun(&cmds, gid, "peers", "alice:x:1000:"+strconv.Itoa(gid)+":Alice:/home/alice:/bin/sh\n")
	opts.GroupGID = func(string) (int, bool, error) { return gid, true, nil }

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if slices.Contains(cmds, "groupdel peers") {
		t.Errorf("removed an account's primary group; commands = %q", cmds)
	}
	if !groupKept(removed, "peers") {
		t.Errorf("removed = %q, want a kept-group message", removed)
	}
}

// TestPurgeDataDeletesRecordedGroup checks that a purge deletes the recorded
// group when every condition holds.
func TestPurgeDataDeletesRecordedGroup(t *testing.T) {
	opts, gid := purgeGroupOptions(t)
	writeFileUnder(t, opts.Root, adminGroupRecord, "peers\n")
	var cmds []string
	opts.Run = purgeGroupRun(&cmds, gid, "peers", "root:x:0:0:root:/root:/bin/sh\n")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if !slices.Contains(cmds, "groupdel peers") {
		t.Errorf("commands = %q, want groupdel peers", cmds)
	}
	if !slices.Contains(removed, "group peers") {
		t.Errorf("removed = %q, want the group reported as removed", removed)
	}
}

// TestPurgeDataRejectsRelativeHome checks that PurgeData rejects a relative home
// directory before running a command.
func TestPurgeDataRejectsRelativeHome(t *testing.T) {
	opts := baseOptions(t)
	opts.Home = "alice"
	opts.Run = func(command string, args ...string) ([]byte, error) {
		t.Errorf("ran %s %s before rejecting the home directory", command, strings.Join(args, " "))
		return nil, nil
	}
	if _, err := PurgeData(opts); err == nil {
		t.Fatal("PurgeData accepted a relative home directory")
	}
}

// TestServiceBinaryStripsSystemdPrefixes checks that ServiceBinary strips the
// systemd prefix characters from ExecStart.
func TestServiceBinaryStripsSystemdPrefixes(t *testing.T) {
	opts := baseOptions(t)
	path, err := unitPath(opts)
	if err != nil {
		t.Fatal(err)
	}
	writeFileUnder(t, opts.Root, path, "[Service]\nExecStart=-@+/opt/peers service run\n")
	got, ok, err := ServiceBinary(opts)
	if err != nil {
		t.Fatalf("ServiceBinary: %v", err)
	}
	if !ok || got != "/opt/peers" {
		t.Errorf("ServiceBinary = %q, %v, want /opt/peers", got, ok)
	}
}

// TestServiceBinaryReadsOnlyTheRelaySlot checks that only a relay definition
// answers for the relay slot, not the Broker's.
func TestServiceBinaryReadsOnlyTheRelaySlot(t *testing.T) {
	opts := baseOptions(t)
	relayOpts := opts
	relayOpts.Kind = KindRelay
	path, err := unitPath(relayOpts)
	if err != nil {
		t.Fatal(err)
	}
	content, err := RelaySystemdUserUnit(opts.Exe)
	if err != nil {
		t.Fatal(err)
	}
	writeFileUnder(t, opts.Root, path, content)

	got, ok, err := ServiceBinary(opts)
	if err != nil {
		t.Fatalf("ServiceBinary(Broker): %v", err)
	}
	if ok || got != "" {
		t.Errorf("ServiceBinary(Broker) = %q, %v, want no Broker definition", got, ok)
	}
	got, ok, err = ServiceBinary(relayOpts)
	if err != nil {
		t.Fatalf("ServiceBinary(relay): %v", err)
	}
	if want := "/usr/local/bin/peers-relay"; !ok || got != want {
		t.Errorf("ServiceBinary(relay) = %q, %v, want %q", got, ok, want)
	}
}

// isKeptRelayDataDir reports whether entry is a kept relay data directory
// result.
func isKeptRelayDataDir(entry string) bool {
	return strings.HasPrefix(entry, "kept the relay data directory ") ||
		strings.HasPrefix(entry, "kept any relay data directory ")
}

// TestPurgeDataKeepsANamedRelayDataDirectory checks that the purge reads
// relay.data_dir before removing anything: a directory the purge does not
// remove is kept and named, the default directory or one under a removed path
// adds nothing, and a hook error keeps whatever the key could name while the
// purge still removes its paths.
func TestPurgeDataKeepsANamedRelayDataDirectory(t *testing.T) {
	t.Run("user level", func(t *testing.T) {
		const configPath = "/home/alice/.peers/relay.yaml"

		t.Run("keeps a named directory", func(t *testing.T) {
			opts := baseOptions(t)
			writeFileUnder(t, opts.Root, configPath, "relay:\n  data_dir: /srv/relay-data\n")
			writeFileUnder(t, opts.Root, "/home/alice/.peers/identity.key", "key")
			named := filepath.Join(t.TempDir(), "named-data")
			if err := os.Mkdir(named, 0o700); err != nil {
				t.Fatal(err)
			}
			var seen string
			opts.Relay.DataDir = func(configFile string) (string, bool, error) {
				seen = configFile
				if _, err := os.Stat(configFile); err != nil {
					t.Errorf("the configuration file is gone before the purge reads it: %v", err)
				}
				return named, true, nil
			}

			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			if want := filepath.Join(opts.Root, configPath); seen != want {
				t.Errorf("DataDir read %q, want %q", seen, want)
			}
			want := "kept the relay data directory " + named + ": relay.data_dir in " + configPath + " names it, and --purge removes only /home/alice/.peers/relay"
			if !slices.Contains(removed, want) {
				t.Errorf("removed = %q, want the kept entry %q", removed, want)
			}
			if _, err := os.Stat(named); err != nil {
				t.Errorf("the kept directory is gone: %v", err)
			}
			if _, err := os.Stat(filepath.Join(opts.Root, "/home/alice/.peers")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the purge did not remove the data directory: %v", err)
			}
		})

		t.Run("the default directory adds nothing", func(t *testing.T) {
			opts := baseOptions(t)
			writeFileUnder(t, opts.Root, configPath, "relay: {}\n")
			opts.Relay.DataDir = func(string) (string, bool, error) {
				return "/home/alice/.peers/relay", true, nil
			}
			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			if slices.ContainsFunc(removed, isKeptRelayDataDir) {
				t.Errorf("removed = %q, want no kept relay data directory", removed)
			}
			if _, err := os.Stat(filepath.Join(opts.Root, "/home/alice/.peers")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the purge did not remove the data directory: %v", err)
			}
		})

		t.Run("a directory under a removed path adds nothing", func(t *testing.T) {
			opts := baseOptions(t)
			writeFileUnder(t, opts.Root, configPath, "relay: {}\n")
			writeFileUnder(t, opts.Root, "/home/alice/.peers/relay-data/usage.json", "{}\n")
			opts.Relay.DataDir = func(string) (string, bool, error) {
				return "/home/alice/.peers/relay-data", true, nil
			}
			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			if slices.ContainsFunc(removed, isKeptRelayDataDir) {
				t.Errorf("removed = %q, want no kept relay data directory", removed)
			}
			if _, err := os.Stat(filepath.Join(opts.Root, "/home/alice/.peers/relay-data")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the purge did not remove the directory under the data directory: %v", err)
			}
		})

		t.Run("a hook error still purges", func(t *testing.T) {
			opts := baseOptions(t)
			writeFileUnder(t, opts.Root, configPath, "relay: {}\n")
			writeFileUnder(t, opts.Root, "/home/alice/.peers/identity.key", "key")
			opts.Relay.DataDir = func(string) (string, bool, error) {
				return "", false, errors.New("cannot read relay.yaml")
			}
			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			want := "kept any relay data directory relay.data_dir names: cannot read relay.yaml"
			if !slices.Contains(removed, want) {
				t.Errorf("removed = %q, want the kept entry %q", removed, want)
			}
			if _, err := os.Stat(filepath.Join(opts.Root, "/home/alice/.peers")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the purge did not remove the data directory: %v", err)
			}
		})
	})

	t.Run("system level", func(t *testing.T) {
		const configPath = "/etc/peers/relay.yaml"

		newSystemOptions := func(t *testing.T) Options {
			t.Helper()
			opts := baseOptions(t)
			opts.Level = LevelSystem
			opts.EUID = 0
			writeFileUnder(t, opts.Root, configPath, "relay: {}\n")
			return opts
		}

		t.Run("keeps a named directory", func(t *testing.T) {
			opts := newSystemOptions(t)
			named := filepath.Join(t.TempDir(), "named-data")
			if err := os.Mkdir(named, 0o700); err != nil {
				t.Fatal(err)
			}
			opts.Relay.DataDir = func(string) (string, bool, error) {
				return named, true, nil
			}
			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			want := "kept the relay data directory " + named + ": relay.data_dir in " + configPath + " names it, and --purge removes only /var/lib/peers-relay"
			if !slices.Contains(removed, want) {
				t.Errorf("removed = %q, want the kept entry %q", removed, want)
			}
			if _, err := os.Stat(named); err != nil {
				t.Errorf("the kept directory is gone: %v", err)
			}
			if _, err := os.Stat(filepath.Join(opts.Root, "/etc/peers")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the purge did not remove the configuration directory: %v", err)
			}
		})

		t.Run("the default directory adds nothing", func(t *testing.T) {
			opts := newSystemOptions(t)
			opts.Relay.DataDir = func(string) (string, bool, error) {
				return "/var/lib/peers-relay", true, nil
			}
			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			if slices.ContainsFunc(removed, isKeptRelayDataDir) {
				t.Errorf("removed = %q, want no kept relay data directory", removed)
			}
		})

		t.Run("a directory under a removed path adds nothing", func(t *testing.T) {
			opts := newSystemOptions(t)
			opts.Relay.DataDir = func(string) (string, bool, error) {
				return "/var/lib/peers-relay/relay-data", true, nil
			}
			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			if slices.ContainsFunc(removed, isKeptRelayDataDir) {
				t.Errorf("removed = %q, want no kept relay data directory", removed)
			}
		})

		t.Run("a hook error still purges", func(t *testing.T) {
			opts := newSystemOptions(t)
			opts.Relay.DataDir = func(string) (string, bool, error) {
				return "", false, errors.New("cannot read relay.yaml")
			}
			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			want := "kept any relay data directory relay.data_dir names: cannot read relay.yaml"
			if !slices.Contains(removed, want) {
				t.Errorf("removed = %q, want the kept entry %q", removed, want)
			}
			if _, err := os.Stat(filepath.Join(opts.Root, "/etc/peers")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the purge did not remove the configuration directory: %v", err)
			}
		})
	})
}

const (
	chatSessionOne = "5f0c1f7e-9a1b-4c2d-8e3f-1a2b3c4d5e6f"
	chatSessionTwo = "7a1d2e3f-4b5c-6d7e-8f90-a1b2c3d4e5f6"
)

// writeChatTree lays out the chat storage of design-chat "Storage Layout"
// under home: the index lock, two sessions with their files, and a session
// left being created and one left being deleted. It returns every path it
// created below home.
func writeChatTree(t *testing.T, root, home string) []string {
	t.Helper()
	chatDir := filepath.Join(home, ".peers", "chat")
	sessionOne := filepath.Join(chatDir, chatSessionOne)
	sessionTwo := filepath.Join(chatDir, chatSessionTwo)
	creating := filepath.Join(chatDir, ".creating-"+chatSessionOne)
	deleting := filepath.Join(chatDir, ".deleting-"+chatSessionTwo)

	dirs := []string{
		filepath.Join(home, ".peers"),
		chatDir,
		sessionOne,
		sessionTwo,
		creating,
		deleting,
	}
	files := map[string]string{
		filepath.Join(chatDir, "index.lock"):      "",
		filepath.Join(sessionOne, "session.json"): `{"format":1,"id":"` + chatSessionOne + `","name":"one"}`,
		filepath.Join(sessionOne, "messages.jsonl"): `{"at":"2026-12-03T00:00:00.000Z","dir":"in","peer":"a@b","text":"hello"}` + "\n" +
			`{"at":"2026-12-03T00:00:01.000Z","dir":"out","peer":"b@a","text":"world","result":"sent"}` + "\n",
		filepath.Join(sessionOne, "run.lock"):       "",
		filepath.Join(sessionTwo, "session.json"):   `{"format":1,"id":"` + chatSessionTwo + `","name":"two"}`,
		filepath.Join(sessionTwo, "messages.jsonl"): `{"at":"2026-12-03T00:00:02.000Z","dir":"in","peer":"b@a","text":"hello"}` + "\n",
		filepath.Join(sessionTwo, "run.lock"):       "",
		filepath.Join(creating, "session.json"):     `{"format":1`,
		filepath.Join(deleting, "messages.jsonl"):   "",
	}
	for path, content := range files {
		writeFileUnder(t, root, path, content)
	}
	for _, dir := range dirs {
		if err := os.Chmod(filepath.Join(root, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	paths := append([]string{}, dirs[1:]...)
	for path := range files {
		if err := os.Chmod(filepath.Join(root, path), 0o600); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	return paths
}

// TestPurgeDataUserRemovesChatTree checks that a user-level purge, on Linux
// and macOS, removes the whole data directory including every chat session
// and returns it in removed.
func TestPurgeDataUserRemovesChatTree(t *testing.T) {
	cases := []struct {
		name string
		goos string
		home string
	}{
		{name: "linux", goos: "linux", home: "/home/alice"},
		{name: "darwin", goos: "darwin", home: "/Users/alice"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.GOOS = tc.goos
			opts.Home = tc.home

			paths := writeChatTree(t, opts.Root, tc.home)

			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}
			dataDir := filepath.Join(tc.home, ".peers")
			if want := []string{dataDir}; !slices.Equal(removed, want) {
				t.Errorf("removed = %q, want %q", removed, want)
			}
			requireGone(t, opts, append([]string{dataDir}, paths...))
		})
	}
}

// TestPurgeDataRemovesTheLinkWhenTheDataDirectoryIsASymlink checks that a
// symbolic link at the data directory is removed by itself and the target is
// kept and named.
func TestPurgeDataRemovesTheLinkWhenTheDataDirectoryIsASymlink(t *testing.T) {
	opts := baseOptions(t)
	target := filepath.Join(opts.Root, "/srv/data/.peers")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	kept := filepath.Join(target, "config.yaml")
	if err := os.WriteFile(kept, []byte("broker: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(opts.Root, "/home/alice/.peers")
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := []string{"link /home/alice/.peers (its target " + target + " is kept)"}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	if _, err := os.Lstat(link); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the link still exists: %v", err)
	}
	if data, err := os.ReadFile(kept); err != nil {
		t.Errorf("the target was changed: %v", err)
	} else if string(data) != "broker: {}\n" {
		t.Errorf("the target content changed to %q", data)
	}
}

// TestPurgeDataLeavesTheDataDirectoryForARerunAfterAnEarlierFailure checks
// that the data directory is removed last: the first purge fails on an earlier
// path and leaves it, and the second purge removes what is left.
func TestPurgeDataLeavesTheDataDirectoryForARerunAfterAnEarlierFailure(t *testing.T) {
	skipUnlessPermissionDenied(t)
	opts := baseOptions(t)
	writeFileUnder(t, opts.Root, "/home/alice/.peers/config.yaml", "broker: {}\n")
	writeFileUnder(t, opts.Root, "/home/alice/.config/systemd/user/peers.service.d/proxy.conf", "[Service]\n")
	parent := filepath.Join(opts.Root, "/home/alice/.config/systemd/user")
	if err := os.Chmod(parent, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(parent, 0o755) })

	removed, err := PurgeData(opts)
	if err == nil {
		t.Fatal("the first purge succeeded although the drop-in directory could not be removed")
	}
	if len(removed) != 0 {
		t.Errorf("removed = %q, want nothing before the failure", removed)
	}
	if _, err := os.Stat(filepath.Join(opts.Root, "/home/alice/.peers/config.yaml")); err != nil {
		t.Fatalf("the data directory was removed before the failure: %v", err)
	}

	if err := os.Chmod(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	removed, err = PurgeData(opts)
	if err != nil {
		t.Fatalf("the second purge: %v", err)
	}
	want := []string{"/home/alice/.config/systemd/user/peers.service.d", "/home/alice/.peers"}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	requireGone(t, opts, want)
}

// TestPurgeDataSystemLeavesAccountChatTrees checks that a system-level purge
// leaves every file and directory of the accounts' homes, their chat trees
// included, in place with its mode and content, and removes no path below
// /home or /root.
func TestPurgeDataSystemLeavesAccountChatTrees(t *testing.T) {
	homes := []string{"/home/u", "/root"}
	for _, goos := range []string{"linux", "darwin"} {
		t.Run(goos, func(t *testing.T) {
			opts := baseOptions(t)
			opts.GOOS = goos
			opts.Level = LevelSystem
			opts.EUID = 0

			writeFileUnder(t, opts.Root, "/etc/peers/config.yaml", "broker: {}\n")
			writeFileUnder(t, opts.Root, "/var/lib/peers/identity.key", "key")
			writeFileUnder(t, opts.Root, "/var/log/peers/audit.log", "audit\n")
			switch goos {
			case "linux":
				writeFileUnder(t, opts.Root, "/etc/systemd/system/peers.service.d/proxy.conf", "[Service]\n")
			case "darwin":
				writeFileUnder(t, opts.Root, "/var/log/peers/broker.log", "log\n")
			}

			gid := configGID(t, opts, "/etc/peers/config.yaml")
			opts.Run = systemGroupCommands(goos, gid)

			for _, home := range homes {
				writeChatTree(t, opts.Root, home)
			}
			before := snapshotHomes(t, opts.Root, homes)

			removed, err := PurgeData(opts)
			if err != nil {
				t.Fatalf("PurgeData: %v", err)
			}

			after := snapshotHomes(t, opts.Root, homes)
			if !reflect.DeepEqual(before, after) {
				t.Errorf("the account homes changed:\nbefore = %#v\nafter = %#v", before, after)
			}
			for _, path := range removed {
				if path == "/home" || strings.HasPrefix(path, "/home/") ||
					path == "/root" || strings.HasPrefix(path, "/root/") {
					t.Errorf("removed names the account path %q", path)
				}
			}
			for _, path := range []string{"/etc/peers", "/var/lib/peers"} {
				if _, err := os.Lstat(filepath.Join(opts.Root, path)); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("%s still exists after the purge: %v", path, err)
				}
			}
		})
	}
}

// systemGroupCommands answers the group lookups a system purge makes, as
// TestPurgeDataLinuxSystem and TestPurgeDataDarwinSystem stub Options.Run.
func systemGroupCommands(goos string, gid int) func(string, ...string) ([]byte, error) {
	return func(name string, args ...string) ([]byte, error) {
		switch goos {
		case "linux":
			if name == "getent" && slices.Equal(args, []string{"passwd"}) {
				return []byte("root:x:0:0:root:/root:/bin/sh\n"), nil
			}
			if name == "getent" && slices.Equal(args, []string{"group", strconv.Itoa(gid)}) {
				return []byte("ops:x:" + strconv.Itoa(gid) + ":\n"), nil
			}
		case "darwin":
			if name == "dscl" && slices.Equal(args, []string{".", "-list", "/Groups", "PrimaryGroupID"}) {
				return []byte("staff 1\nops " + strconv.Itoa(gid) + "\n"), nil
			}
		}
		return nil, nil
	}
}

// requireGone checks that none of the given paths exists below opts.Root.
func requireGone(t *testing.T, opts Options, paths []string) {
	t.Helper()
	for _, path := range paths {
		if _, err := os.Lstat(rooted(opts, path)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s still exists: %v", path, err)
		}
	}
}

type treeEntry struct {
	mode    fs.FileMode
	content string
}

// snapshotHomes records the mode of every entry below the given homes and
// the content of every regular file, keyed by its path below root.
func snapshotHomes(t *testing.T, root string, homes []string) map[string]treeEntry {
	t.Helper()
	snapshot := make(map[string]treeEntry)
	for _, home := range homes {
		err := filepath.WalkDir(filepath.Join(root, home), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			got := treeEntry{mode: info.Mode()}
			if info.Mode().IsRegular() {
				data, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				got.content = string(data)
			}
			snapshot[rel] = got
			return nil
		})
		if err != nil {
			t.Fatalf("snapshot %s: %v", home, err)
		}
	}
	return snapshot
}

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

// TestSystemdUnescape checks the C-style escapes a hand-edited unit may use.
func TestSystemdUnescape(t *testing.T) {
	cases := []struct {
		name string
		in   byte
		want byte
	}{
		{"newline", 'n', '\n'},
		{"tab", 't', '\t'},
		{"carriage return", 'r', '\r'},
		{"space", 's', ' '},
		{"other", 'x', 'x'},
		{"backslash", '\\', '\\'},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := systemdUnescape(tc.in); got != tc.want {
				t.Errorf("systemdUnescape(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestSystemdFirstField checks which word of a systemd command line is the
// program the unit starts.
func TestSystemdFirstField(t *testing.T) {
	cases := []struct {
		name    string
		line    string
		want    string
		started bool
	}{
		{"plain", "/usr/local/bin/peers run", "/usr/local/bin/peers", true},
		{"leading whitespace", " \t/usr/local/bin/peers", "/usr/local/bin/peers", true},
		{"quoted", `"/opt/peer tools/bin/peers" --flag`, "/opt/peer tools/bin/peers", true},
		{"escaped space", `/opt/peer\ tools/bin/peers`, "/opt/peer tools/bin/peers", true},
		{"escaped newline", `/opt/a\nb`, "/opt/a\nb", true},
		{"escaped tab", `/opt/a\tb`, "/opt/a\tb", true},
		{"escaped carriage return", `/opt/a\rb`, "/opt/a\rb", true},
		{"escaped space code", `/opt/a\sb`, "/opt/a b", true},
		{"empty", "", "", false},
		{"whitespace only", "   \t", "", false},
		{"empty quotes", `""`, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, started := systemdFirstField(tc.line)
			if got != tc.want || started != tc.started {
				t.Errorf("systemdFirstField(%q) = %q, %v; want %q, %v", tc.line, got, started, tc.want, tc.started)
			}
		})
	}
}

// TestServiceBinaryReportsDefinitionErrors checks the failures ServiceBinary
// reports for a unit path it cannot use and a definition it cannot parse.
func TestServiceBinaryReportsDefinitionErrors(t *testing.T) {
	t.Run("unsupported platform", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "plan9"
		_, ok, err := ServiceBinary(opts)
		if err == nil || !strings.Contains(err.Error(), `cannot find the unit path on platform "plan9"`) {
			t.Fatalf("ServiceBinary error = %v, want an unsupported platform error", err)
		}
		if ok {
			t.Error("ServiceBinary reported a definition on an unsupported platform")
		}
	})

	t.Run("unit path cannot be inspected", func(t *testing.T) {
		opts := baseOptions(t)
		path, pathErr := unitPath(opts)
		if pathErr != nil {
			t.Fatal(pathErr)
		}
		writeFileUnder(t, opts.Root, "/home/alice/.config", "not a directory")
		_, ok, err := ServiceBinary(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot inspect "+path) {
			t.Fatalf("ServiceBinary error = %v, want an inspection error naming %s", err, path)
		}
		if ok {
			t.Error("ServiceBinary reported a definition it could not inspect")
		}
	})

	t.Run("definition cannot be read", func(t *testing.T) {
		opts := baseOptions(t)
		path, err := unitPath(opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(opts.Root, path), 0o755); err != nil {
			t.Fatal(err)
		}
		_, ok, err := ServiceBinary(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot read "+path) {
			t.Fatalf("ServiceBinary error = %v, want a read error naming %s", err, path)
		}
		if ok {
			t.Error("ServiceBinary reported a definition it could not read")
		}
	})

	t.Run("empty ExecStart", func(t *testing.T) {
		opts := baseOptions(t)
		path, err := unitPath(opts)
		if err != nil {
			t.Fatal(err)
		}
		writeFileUnder(t, opts.Root, path, "[Service]\nExecStart=-@+!:\n")
		_, ok, err := ServiceBinary(opts)
		if err == nil || !strings.Contains(err.Error(), "the ExecStart line is empty") {
			t.Fatalf("ServiceBinary error = %v, want the empty ExecStart error", err)
		}
		if ok {
			t.Error("ServiceBinary accepted an empty ExecStart line")
		}
	})

	t.Run("malformed plist", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.Home = "/Users/alice"
		path, err := unitPath(opts)
		if err != nil {
			t.Fatal(err)
		}
		writeFileUnder(t, opts.Root, path, "<plist><key>")
		_, ok, err := ServiceBinary(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot parse "+path) {
			t.Fatalf("ServiceBinary error = %v, want a parse error naming %s", err, path)
		}
		if ok {
			t.Error("ServiceBinary accepted a malformed plist")
		}
	})
}

// TestLaunchdProgramBinaryParsesProgramArguments checks that only the string
// inside the ProgramArguments array is read as the program.
func TestLaunchdProgramBinaryParsesProgramArguments(t *testing.T) {
	const defPath = "/Library/LaunchDaemons/io.github.wangzw.peers.plist"
	cases := []struct {
		name    string
		content string
		want    string
	}{
		{
			name:    "first argument",
			content: `<plist><dict><key>ProgramArguments</key><array><string>/usr/local/bin/peers</string><string>run</string></array></dict></plist>`,
			want:    "/usr/local/bin/peers",
		},
		{
			name:    "string outside the arguments array",
			content: `<plist><array><string>/early</string></array><key>ProgramArguments</key><array><string>/late</string></array></plist>`,
			want:    "/late",
		},
		{
			name:    "empty arguments array before the populated one",
			content: `<plist><key>ProgramArguments</key><array></array><key>ProgramArguments</key><array><string>/bin/peers</string></array></plist>`,
			want:    "/bin/peers",
		},
		{
			name:    "no ProgramArguments",
			content: `<plist><dict><key>Label</key><string>io.github.wangzw.peers</string></dict></plist>`,
			want:    "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := launchdProgramBinary(tc.content, defPath)
			if err != nil {
				t.Fatalf("launchdProgramBinary: %v", err)
			}
			if got != tc.want {
				t.Errorf("launchdProgramBinary = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestLaunchdProgramBinaryReportsParseErrors checks that a plist whose values
// are not text is rejected rather than read as an empty program.
func TestLaunchdProgramBinaryReportsParseErrors(t *testing.T) {
	const defPath = "/Library/LaunchDaemons/io.github.wangzw.peers.plist"
	cases := []struct {
		name    string
		content string
	}{
		{"malformed XML", "<plist><key>"},
		{"invalid entity outside a key", "<plist>&bad</plist>"},
		{"key with mismatched child", "<plist><dict><key><nested></key></dict></plist>"},
		{"argument with mismatched child", "<plist><key>ProgramArguments</key><array><string><nested></string></array></plist>"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := launchdProgramBinary(tc.content, defPath)
			if err == nil || !strings.Contains(err.Error(), "cannot parse "+defPath) {
				t.Fatalf("launchdProgramBinary error = %v, want a parse error naming %s", err, defPath)
			}
		})
	}
}

// skipUnlessPermissionDenied skips a case that relies on a write or read
// permission the root account does not need.
func skipUnlessPermissionDenied(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("the root account bypasses the permission checked here")
	}
}

// TestRemovePath checks removal of an existing tree, a missing path, and the
// failures removePath reports.
func TestRemovePath(t *testing.T) {
	t.Run("removes a tree", func(t *testing.T) {
		opts := baseOptions(t)
		writeFileUnder(t, opts.Root, "/home/alice/.peers/config.yaml", "broker: {}\n")
		ok, err := removePath(opts, "/home/alice/.peers")
		if err != nil {
			t.Fatalf("removePath: %v", err)
		}
		if !ok {
			t.Error("removePath reported nothing removed")
		}
		if _, err := os.Stat(filepath.Join(opts.Root, "/home/alice/.peers")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("path still exists: %v", err)
		}
	})

	t.Run("missing path", func(t *testing.T) {
		opts := baseOptions(t)
		ok, err := removePath(opts, "/home/alice/.peers")
		if err != nil {
			t.Fatalf("removePath: %v", err)
		}
		if ok {
			t.Error("removePath reported a missing path as removed")
		}
	})

	t.Run("inspection failure", func(t *testing.T) {
		opts := baseOptions(t)
		writeFileUnder(t, opts.Root, "/home/alice/.peers", "not a directory")
		ok, err := removePath(opts, "/home/alice/.peers/config.yaml")
		if err == nil || !strings.Contains(err.Error(), "cannot inspect /home/alice/.peers/config.yaml") {
			t.Fatalf("removePath error = %v, want the inspection failure", err)
		}
		if ok {
			t.Error("removePath reported a path it could not inspect as removed")
		}
	})

	t.Run("removal failure", func(t *testing.T) {
		skipUnlessPermissionDenied(t)
		opts := baseOptions(t)
		dir := filepath.Join(opts.Root, "/home/alice/.peers")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

		ok, err := removePath(opts, "/home/alice/.peers")
		if err == nil || !strings.Contains(err.Error(), "cannot remove /home/alice/.peers") {
			t.Fatalf("removePath error = %v, want the removal failure", err)
		}
		if ok {
			t.Error("removePath reported a failed removal")
		}
	})
}

// TestPruneEmptyDir checks that a missing directory and a non-empty one are
// left alone, an empty one is removed, and failures are reported.
func TestPruneEmptyDir(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		opts := baseOptions(t)
		pruned, err := pruneEmptyDir(opts, "/var/log/peers")
		if err != nil {
			t.Fatalf("pruneEmptyDir: %v", err)
		}
		if pruned {
			t.Error("pruneEmptyDir reported a missing directory pruned")
		}
	})

	t.Run("empty", func(t *testing.T) {
		opts := baseOptions(t)
		dir := filepath.Join(opts.Root, "/var/log/peers")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		pruned, err := pruneEmptyDir(opts, "/var/log/peers")
		if err != nil {
			t.Fatalf("pruneEmptyDir: %v", err)
		}
		if !pruned {
			t.Error("pruneEmptyDir reported an empty directory kept")
		}
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("directory still exists: %v", err)
		}
	})

	t.Run("non-empty", func(t *testing.T) {
		opts := baseOptions(t)
		dir := filepath.Join(opts.Root, "/var/log/peers")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "broker.log"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		pruned, err := pruneEmptyDir(opts, "/var/log/peers")
		if err != nil {
			t.Fatalf("pruneEmptyDir: %v", err)
		}
		if pruned {
			t.Error("pruneEmptyDir removed a non-empty directory")
		}
		if _, err := os.Stat(dir); err != nil {
			t.Errorf("directory was removed: %v", err)
		}
	})

	t.Run("inspection failure", func(t *testing.T) {
		opts := baseOptions(t)
		writeFileUnder(t, opts.Root, "/var/log/peers", "not a directory")
		pruned, err := pruneEmptyDir(opts, "/var/log/peers")
		if err == nil || !strings.Contains(err.Error(), "cannot inspect /var/log/peers") {
			t.Fatalf("pruneEmptyDir error = %v, want the inspection failure", err)
		}
		if pruned {
			t.Error("pruneEmptyDir reported a directory it could not inspect as pruned")
		}
	})

	t.Run("removal failure", func(t *testing.T) {
		skipUnlessPermissionDenied(t)
		opts := baseOptions(t)
		dir := filepath.Join(opts.Root, "/var/log/peers")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		logDir := filepath.Join(opts.Root, "/var/log")
		if err := os.Chmod(logDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(logDir, 0o755) })

		pruned, err := pruneEmptyDir(opts, "/var/log/peers")
		if err == nil || !strings.Contains(err.Error(), "cannot remove /var/log/peers") {
			t.Fatalf("pruneEmptyDir error = %v, want the removal failure", err)
		}
		if pruned {
			t.Error("pruneEmptyDir reported a failed removal")
		}
	})
}

// TestReadAdminGroupRecord checks reading the created-group record, its
// absence, and an unreadable record.
func TestReadAdminGroupRecord(t *testing.T) {
	t.Run("reads and trims the name", func(t *testing.T) {
		opts := baseOptions(t)
		writeFileUnder(t, opts.Root, adminGroupRecordPath, " ops \n")
		name, err := readAdminGroupRecord(opts)
		if err != nil {
			t.Fatalf("readAdminGroupRecord: %v", err)
		}
		if name != "ops" {
			t.Errorf("name = %q, want ops", name)
		}
	})

	t.Run("missing record", func(t *testing.T) {
		opts := baseOptions(t)
		name, err := readAdminGroupRecord(opts)
		if err != nil {
			t.Fatalf("readAdminGroupRecord: %v", err)
		}
		if name != "" {
			t.Errorf("name = %q, want empty", name)
		}
	})

	t.Run("inspection failure", func(t *testing.T) {
		opts := baseOptions(t)
		writeFileUnder(t, opts.Root, "/var/lib/peers", "not a directory")
		name, err := readAdminGroupRecord(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot read "+adminGroupRecordPath) {
			t.Fatalf("readAdminGroupRecord error = %v, want the read failure", err)
		}
		if name != "" {
			t.Errorf("name = %q, want empty on failure", name)
		}
	})
}

// TestCurrentAdminGroupName checks the group owning the configuration file and
// the failures the lookup reports.
func TestCurrentAdminGroupName(t *testing.T) {
	t.Run("missing file", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		name, gid, exists, err := currentAdminGroupName(opts)
		if err != nil {
			t.Fatalf("currentAdminGroupName: %v", err)
		}
		if name != "" || gid != -1 || exists {
			t.Errorf("currentAdminGroupName = %q, %d, %v; want empty, -1, false", name, gid, exists)
		}
	})

	t.Run("resolves the owning group", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		writeFileUnder(t, opts.Root, systemConfigPath, "broker: {}\n")
		gid := configGID(t, opts, systemConfigPath)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if name == "getent" && len(args) == 2 && args[0] == "group" && args[1] == strconv.Itoa(gid) {
				return []byte("ops:x:" + strconv.Itoa(gid) + ":\n"), nil
			}
			return nil, errors.New("unexpected command")
		}

		name, gotGID, exists, err := currentAdminGroupName(opts)
		if err != nil {
			t.Fatalf("currentAdminGroupName: %v", err)
		}
		if name != "ops" || gotGID != gid || !exists {
			t.Errorf("currentAdminGroupName = %q, %d, %v; want ops, %d, true", name, gotGID, exists, gid)
		}
	})

	t.Run("group id has no name", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		writeFileUnder(t, opts.Root, systemConfigPath, "broker: {}\n")
		gid := configGID(t, opts, systemConfigPath)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			return nil, exitError(t, 2)
		}

		name, gotGID, exists, err := currentAdminGroupName(opts)
		if err != nil {
			t.Fatalf("currentAdminGroupName: %v", err)
		}
		if name != "" || gotGID != gid || !exists {
			t.Errorf("currentAdminGroupName = %q, %d, %v; want empty, %d, true", name, gotGID, exists, gid)
		}
	})

	t.Run("lookup failure", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		writeFileUnder(t, opts.Root, systemConfigPath, "broker: {}\n")
		opts.Run = func(string, ...string) ([]byte, error) {
			return nil, errors.New("group database unavailable")
		}
		if _, _, _, err := currentAdminGroupName(opts); err == nil || !strings.Contains(err.Error(), "group database unavailable") {
			t.Fatalf("currentAdminGroupName error = %v, want the lookup failure", err)
		}
	})

	t.Run("inspection failure", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		writeFileUnder(t, opts.Root, "/etc/peers", "not a directory")
		if _, _, _, err := currentAdminGroupName(opts); err == nil || !strings.Contains(err.Error(), "cannot inspect "+systemConfigPath) {
			t.Fatalf("currentAdminGroupName error = %v, want the inspection failure", err)
		}
	})
}

// TestPurgeDataRejectsUnsupportedPlatform checks the platform check.
func TestPurgeDataRejectsUnsupportedPlatform(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "plan9"
	if _, err := PurgeData(opts); err == nil || !strings.Contains(err.Error(), "cannot purge data on platform") {
		t.Fatalf("PurgeData error = %v, want the platform check", err)
	}
}

// TestPurgeDataReportsUnreadableGroupRecord checks that a record the purge
// cannot read aborts it before anything is removed.
func TestPurgeDataReportsUnreadableGroupRecord(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	writeFileUnder(t, opts.Root, "/var/lib/peers", "not a directory")

	removed, err := PurgeData(opts)
	if err == nil || !strings.Contains(err.Error(), "cannot read "+adminGroupRecordPath) {
		t.Fatalf("PurgeData error = %v, want the record read failure", err)
	}
	if len(removed) != 0 {
		t.Errorf("removed = %q, want nothing removed", removed)
	}
}

// TestPurgeDataReportsConfigInspectionFailure checks that a configuration
// path the purge cannot inspect aborts it.
func TestPurgeDataReportsConfigInspectionFailure(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	writeFileUnder(t, opts.Root, "/etc/peers", "not a directory")

	removed, err := PurgeData(opts)
	if err == nil || !strings.Contains(err.Error(), "cannot inspect "+systemConfigPath) {
		t.Fatalf("PurgeData error = %v, want the inspection failure", err)
	}
	if len(removed) != 0 {
		t.Errorf("removed = %q, want nothing removed", removed)
	}
}

// TestPurgeDataReportsRecordedGroupLookupError checks that a failing lookup of
// the recorded group aborts the purge.
func TestPurgeDataReportsRecordedGroupLookupError(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	writeFileUnder(t, opts.Root, adminGroupRecordPath, "peers\n")
	opts.GroupGID = func(string) (int, bool, error) {
		return 0, false, errors.New("group database unavailable")
	}

	if _, err := PurgeData(opts); err == nil || !strings.Contains(err.Error(), "group database unavailable") {
		t.Fatalf("PurgeData error = %v, want the group lookup failure", err)
	}
}

// TestPurgeDataKeepsAnInvalidRecordedGroup checks that a record naming an
// unusable group is reported and the group is left alone.
func TestPurgeDataKeepsAnInvalidRecordedGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	writeFileUnder(t, opts.Root, adminGroupRecordPath, "bad name\n")
	var cmds []string
	opts.Run = recordCommands(&cmds)

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if !groupKept(removed, "bad name") {
		t.Errorf("removed = %q, want a kept-group message for the invalid record", removed)
	}
	for _, entry := range removed {
		if strings.Contains(entry, "the recorded name is not a valid group name") {
			return
		}
	}
	t.Errorf("removed = %q, want the invalid-name reason", removed)
}

// TestPurgeDataKeepsGroupWhoseConfigGroupCannotBeRead checks that an
// unresolvable configuration-file group keeps the recorded group.
func TestPurgeDataKeepsGroupWhoseConfigGroupCannotBeRead(t *testing.T) {
	opts, gid := purgeGroupOptions(t)
	writeFileUnder(t, opts.Root, adminGroupRecordPath, "peers\n")
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if name == "getent" && len(args) == 2 && args[0] == "group" && args[1] == strconv.Itoa(gid) {
			return nil, exitError(t, 2)
		}
		return nil, nil
	}

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if slices.Contains(cmds, "groupdel peers") {
		t.Errorf("commands = %q, want no group deletion", cmds)
	}
	var kept string
	for _, entry := range removed {
		if strings.HasPrefix(entry, "kept group peers:") {
			kept = entry
		}
	}
	if !strings.Contains(kept, "could not be read") {
		t.Errorf("kept = %q, want the unreadable-group reason", kept)
	}
}

// TestPurgeDataReportsGroupLookupError checks that a failing group lookup
// aborts the purge.
func TestPurgeDataReportsGroupLookupError(t *testing.T) {
	opts, gid := purgeGroupOptions(t)
	var cmds []string
	opts.Run = purgeGroupRun(&cmds, gid, "ops", "root:x:0:0:root:/root:/bin/sh\n")
	opts.GroupGID = func(string) (int, bool, error) {
		return 0, false, errors.New("group database unavailable")
	}

	removed, err := PurgeData(opts)
	if err == nil || !strings.Contains(err.Error(), "group database unavailable") {
		t.Fatalf("PurgeData error = %v, want the group lookup failure", err)
	}
	for _, entry := range removed {
		if strings.HasPrefix(entry, "group ") || strings.HasPrefix(entry, "kept group ") {
			t.Errorf("removed = %q, want no group outcome after a failed lookup", removed)
			break
		}
	}
}

// TestPurgeDataSkipsARecordedAbsentGroup checks that a recorded group missing
// from the group database leaves no trace in the result.
func TestPurgeDataSkipsARecordedAbsentGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	writeFileUnder(t, opts.Root, adminGroupRecordPath, "peers\n")
	opts.GroupGID = func(string) (int, bool, error) { return 0, false, nil }

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	for _, entry := range removed {
		if strings.HasPrefix(entry, "group ") || strings.HasPrefix(entry, "kept group ") {
			t.Errorf("removed = %q, want no group outcome for an absent group", removed)
			break
		}
	}
}

// TestPurgeDataKeepsGroupWhenPrimaryGroupLookupFails checks that an
// inconclusive primary-group check keeps the group with the reason.
func TestPurgeDataKeepsGroupWhenPrimaryGroupLookupFails(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	writeFileUnder(t, opts.Root, adminGroupRecordPath, "peers\n")
	opts.GroupGID = func(string) (int, bool, error) { return 4242, true, nil }
	opts.PrimaryGroupAccounts = func(int) ([]string, error) {
		return nil, errors.New("directory unavailable")
	}

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	var kept string
	for _, entry := range removed {
		if strings.HasPrefix(entry, "kept group peers:") {
			kept = entry
		}
	}
	if !strings.Contains(kept, "could not be checked") {
		t.Errorf("removed = %q, want the inconclusive primary-group reason", removed)
	}
}

// TestPurgeDataReportsGroupDeletionFailure checks that a failing groupdel
// aborts the purge.
func TestPurgeDataReportsGroupDeletionFailure(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	writeFileUnder(t, opts.Root, adminGroupRecordPath, "peers\n")
	opts.GroupGID = func(string) (int, bool, error) { return 4242, true, nil }
	opts.PrimaryGroupAccounts = nil
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name == "groupdel" {
			return nil, errors.New("groupdel failed")
		}
		return nil, nil
	}

	if _, err := PurgeData(opts); err == nil || !strings.Contains(err.Error(), "cannot run groupdel peers") {
		t.Fatalf("PurgeData error = %v, want the group deletion failure", err)
	}
}

// TestPurgeDataReportsRemovePathError checks that a path the purge cannot
// inspect aborts it.
func TestPurgeDataReportsRemovePathError(t *testing.T) {
	opts := baseOptions(t)
	writeFileUnder(t, opts.Root, "/home/alice", "not a directory")

	removed, err := PurgeData(opts)
	if err == nil || !strings.Contains(err.Error(), "cannot inspect /home/alice/.config/systemd/user/peers.service.d") {
		t.Fatalf("PurgeData error = %v, want the inspection failure", err)
	}
	if len(removed) != 0 {
		t.Errorf("removed = %q, want nothing removed", removed)
	}
}

// TestPurgeDataReportsPruneError checks that a service log directory the purge
// cannot inspect aborts it.
func TestPurgeDataReportsPruneError(t *testing.T) {
	skipUnlessPermissionDenied(t)
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	dir := filepath.Join(opts.Root, systemLogDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o111); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	if _, err := PurgeData(opts); err == nil || !strings.Contains(err.Error(), "cannot inspect "+systemLogDir) {
		t.Fatalf("PurgeData error = %v, want the prune inspection failure", err)
	}
}

// TestPurgeDataRemovesOnlyTheRelayDropIn checks that a user-level purge with
// no data directory still removes and lists the relay drop-in.
func TestPurgeDataRemovesOnlyTheRelayDropIn(t *testing.T) {
	opts := baseOptions(t)
	writeFileUnder(t, opts.Root, "/home/alice/.config/systemd/user/peers-relay.service.d/proxy.conf", "[Service]\n")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	want := []string{"/home/alice/.config/systemd/user/peers-relay.service.d"}
	if !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
	if _, err := os.Stat(filepath.Join(opts.Root, want[0])); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s still exists: %v", want[0], err)
	}
}

// TestPurgeDataSkipsMissingRelayDropIn checks that a purge without a relay
// drop-in directory is not an error and does not list it.
func TestPurgeDataSkipsMissingRelayDropIn(t *testing.T) {
	opts := baseOptions(t)
	writeFileUnder(t, opts.Root, "/home/alice/.peers/config.yaml", "broker: {}\n")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	if want := []string{"/home/alice/.peers"}; !slices.Equal(removed, want) {
		t.Errorf("removed = %q, want %q", removed, want)
	}
}

// TestPurgeDataSystemLeavesAccountHomes checks that a system-level purge
// touches no path under an account's home directory.
func TestPurgeDataSystemLeavesAccountHomes(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	writeFileUnder(t, opts.Root, "/home/alice/.peers/relay.yaml", "relay: {}\n")
	writeFileUnder(t, opts.Root, "/root/.peers/relay.yaml", "relay: {}\n")

	removed, err := PurgeData(opts)
	if err != nil {
		t.Fatalf("PurgeData: %v", err)
	}
	for _, path := range []string{"/home/alice/.peers/relay.yaml", "/root/.peers/relay.yaml"} {
		if _, err := os.Stat(filepath.Join(opts.Root, path)); err != nil {
			t.Errorf("%s was touched: %v", path, err)
		}
	}
	for _, entry := range removed {
		if strings.HasPrefix(entry, "/home") || strings.HasPrefix(entry, "/root") {
			t.Errorf("removed = %q, want no path under an account home", removed)
			break
		}
	}
}

// TestRemoveRuntimeDirErrors checks the platform check and an unreadable
// runtime path.
func TestRemoveRuntimeDirErrors(t *testing.T) {
	t.Run("unsupported platform", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "plan9"
		if _, err := RemoveRuntimeDir(opts); err == nil || !strings.Contains(err.Error(), "cannot remove the runtime directory on platform") {
			t.Fatalf("RemoveRuntimeDir error = %v, want the platform check", err)
		}
	})

	t.Run("inspection failure", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		opts.EUID = 0
		writeFileUnder(t, opts.Root, "/run", "not a directory")
		if _, err := RemoveRuntimeDir(opts); err == nil || !strings.Contains(err.Error(), "cannot inspect /run/peers") {
			t.Fatalf("RemoveRuntimeDir error = %v, want the inspection failure", err)
		}
	})
}

// TestOtherAccountBrokersBranches checks an unreadable temporary directory,
// a missing probe, and entries that name no account broker.
func TestOtherAccountBrokersBranches(t *testing.T) {
	t.Run("temporary directory cannot be read", func(t *testing.T) {
		opts := baseOptions(t)
		tmp := rooted(opts, "/tmp")
		writeFileUnder(t, opts.Root, "/tmp", "not a directory")
		if _, err := OtherAccountBrokers(opts); err == nil || !strings.Contains(err.Error(), "cannot read "+tmp) {
			t.Fatalf("OtherAccountBrokers error = %v, want the read failure naming %s", err, tmp)
		}
	})

	t.Run("no probe", func(t *testing.T) {
		opts := baseOptions(t)
		if err := os.MkdirAll(filepath.Join(opts.Root, "/tmp", "peers-1001"), 0o755); err != nil {
			t.Fatal(err)
		}
		opts.Run = getentPasswd(map[string]string{"1001": "bob"})
		opts.Probe = nil
		accounts, err := OtherAccountBrokers(opts)
		if err != nil {
			t.Fatalf("OtherAccountBrokers: %v", err)
		}
		if len(accounts) != 0 {
			t.Errorf("accounts = %q, want none", accounts)
		}

		opts.Probe = func(string) (int, bool) { return 4242, true }
		accounts, err = OtherAccountBrokers(opts)
		if err != nil {
			t.Fatalf("OtherAccountBrokers: %v", err)
		}
		if !slices.Equal(accounts, []string{"bob"}) {
			t.Errorf("accounts = %q, want bob from the listening socket", accounts)
		}
	})

	t.Run("entries that name no broker", func(t *testing.T) {
		opts := baseOptions(t)
		tmp := filepath.Join(opts.Root, "/tmp")
		if err := os.MkdirAll(tmp, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"other", "peers-notanumber", "1001"} {
			if err := os.WriteFile(filepath.Join(tmp, name), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		opts.Run = getentPasswd(map[string]string{"1001": "bob", "1002": "carol"})
		opts.Probe = func(string) (int, bool) { return 4242, true }
		accounts, err := OtherAccountBrokers(opts)
		if err != nil {
			t.Fatalf("OtherAccountBrokers: %v", err)
		}
		if len(accounts) != 0 {
			t.Errorf("accounts = %q, want none", accounts)
		}

		if err := os.MkdirAll(filepath.Join(tmp, "peers-1002"), 0o755); err != nil {
			t.Fatal(err)
		}
		accounts, err = OtherAccountBrokers(opts)
		if err != nil {
			t.Fatalf("OtherAccountBrokers: %v", err)
		}
		if !slices.Equal(accounts, []string{"carol"}) {
			t.Errorf("accounts = %q, want carol from the listening socket", accounts)
		}
	})
}

// getentPasswd answers the Linux account lookup with the given uid-to-name
// entries and no one else.
func getentPasswd(names map[string]string) func(string, ...string) ([]byte, error) {
	return func(name string, args ...string) ([]byte, error) {
		if name == "getent" && len(args) == 2 && args[0] == "passwd" {
			if account, ok := names[args[1]]; ok {
				return []byte(account + ":x:" + args[1] + ":0::/home/" + account + ":/bin/sh\n"), nil
			}
		}
		return nil, nil
	}
}

// TestAccountName checks the account database lookups and the numeric
// fallback.
func TestAccountName(t *testing.T) {
	t.Run("darwin account list", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if name == "dscl" && len(args) == 4 && args[0] == "." && args[1] == "-list" && args[2] == "/Users" && args[3] == "UniqueID" {
				return []byte("alice 501\nbob 600\n"), nil
			}
			return nil, errors.New("unexpected command")
		}
		if got := accountName(opts, 600); got != "bob" {
			t.Errorf("accountName(600) = %q, want bob", got)
		}
		const uid = 999999998
		if _, err := user.LookupId(strconv.Itoa(uid)); err == nil {
			t.Skipf("uid %d has an account entry", uid)
		}
		if got := accountName(opts, uid); got != strconv.Itoa(uid) {
			t.Errorf("accountName(%d) = %q, want the numeric id", uid, got)
		}
	})

	t.Run("account database fallback", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "plan9"
		opts.Run = func(string, ...string) ([]byte, error) {
			t.Fatal("ran a command on a platform without a command lookup")
			return nil, nil
		}
		uid := os.Getuid()
		want, err := user.LookupId(strconv.Itoa(uid))
		if err != nil {
			t.Skipf("the account database does not resolve uid %d: %v", uid, err)
		}
		if got := accountName(opts, uid); got != want.Username {
			t.Errorf("accountName(%d) = %q, want %q", uid, got, want.Username)
		}
	})

	t.Run("unknown account", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "plan9"
		opts.Run = func(string, ...string) ([]byte, error) {
			t.Fatal("ran a command on a platform without a command lookup")
			return nil, nil
		}
		const uid = 999999999
		if _, err := user.LookupId(strconv.Itoa(uid)); err == nil {
			t.Skipf("uid %d has an account entry", uid)
		}
		if got := accountName(opts, uid); got != strconv.Itoa(uid) {
			t.Errorf("accountName(%d) = %q, want the numeric id", uid, got)
		}
	})
}

// TestGroupNameByGID checks the Linux and macOS group lookups and their
// failures.
func TestGroupNameByGID(t *testing.T) {
	const gid = 4242
	id := strconv.Itoa(gid)
	cases := []struct {
		name    string
		goos    string
		run     func(*testing.T) func(string, ...string) ([]byte, error)
		want    string
		wantErr string
	}{
		{
			name: "linux name",
			goos: "linux",
			run: func(*testing.T) func(string, ...string) ([]byte, error) {
				return func(name string, args ...string) ([]byte, error) {
					if name == "getent" && len(args) == 2 && args[0] == "group" && args[1] == id {
						return []byte("ops:x:" + id + ":\n"), nil
					}
					return nil, errors.New("unexpected command")
				}
			},
			want: "ops",
		},
		{
			name: "linux absent",
			goos: "linux",
			run: func(t *testing.T) func(string, ...string) ([]byte, error) {
				return func(string, ...string) ([]byte, error) { return nil, exitError(t, 2) }
			},
		},
		{
			name: "linux unexpected output",
			goos: "linux",
			run: func(*testing.T) func(string, ...string) ([]byte, error) {
				return func(string, ...string) ([]byte, error) { return []byte("\n"), nil }
			},
			wantErr: "unexpected getent output",
		},
		{
			name: "linux lookup failure",
			goos: "linux",
			run: func(*testing.T) func(string, ...string) ([]byte, error) {
				return func(string, ...string) ([]byte, error) { return nil, errors.New("getent failed") }
			},
			wantErr: "cannot look up group",
		},
		{
			name: "darwin name",
			goos: "darwin",
			run: func(*testing.T) func(string, ...string) ([]byte, error) {
				return func(name string, args ...string) ([]byte, error) {
					if name == "dscl" && len(args) == 4 && args[2] == "/Groups" {
						return []byte("staff 1\nops " + id + "\n"), nil
					}
					return nil, errors.New("unexpected command")
				}
			},
			want: "ops",
		},
		{
			name: "darwin absent",
			goos: "darwin",
			run: func(*testing.T) func(string, ...string) ([]byte, error) {
				return func(string, ...string) ([]byte, error) { return []byte("staff 1\n"), nil }
			},
		},
		{
			name: "darwin lookup failure",
			goos: "darwin",
			run: func(*testing.T) func(string, ...string) ([]byte, error) {
				return func(string, ...string) ([]byte, error) { return nil, errors.New("dscl failed") }
			},
			wantErr: "cannot list groups",
		},
		{
			name: "unsupported platform",
			goos: "plan9",
			run: func(*testing.T) func(string, ...string) ([]byte, error) {
				return func(string, ...string) ([]byte, error) { return nil, nil }
			},
			wantErr: "cannot look up the group on platform",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.GOOS = tc.goos
			opts.Run = tc.run(t)
			got, err := groupNameByGID(opts, gid)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("groupNameByGID error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("groupNameByGID: %v", err)
			}
			if got != tc.want {
				t.Errorf("groupNameByGID = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDeleteAdminGroup checks the platform table and the command failure.
func TestDeleteAdminGroup(t *testing.T) {
	t.Run("command failure reports output", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			return []byte("groupdel: cannot remove the primary group of user 'alice'"), errors.New("exit status 8")
		}
		err := deleteAdminGroup(opts, "ops")
		if err == nil || !strings.Contains(err.Error(), "cannot run groupdel ops") {
			t.Fatalf("deleteAdminGroup error = %v, want the command failure", err)
		}
		if !strings.Contains(err.Error(), "primary group of user 'alice'") {
			t.Errorf("deleteAdminGroup error = %v, want the command output", err)
		}
	})

	t.Run("unsupported platform", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "plan9"
		if err := deleteAdminGroup(opts, "ops"); err == nil || !strings.Contains(err.Error(), "cannot delete the group on platform") {
			t.Fatalf("deleteAdminGroup error = %v, want the platform failure", err)
		}
	})
}

// TestAdminGroupDeleteCommandNamesThePlatformTool checks the command a kept
// group message names.
func TestAdminGroupDeleteCommandNamesThePlatformTool(t *testing.T) {
	cases := []struct {
		goos string
		want string
	}{
		{"linux", "groupdel ops"},
		{"darwin", "dseditgroup -o delete ops"},
	}
	for _, tc := range cases {
		opts := baseOptions(t)
		opts.GOOS = tc.goos
		if got := adminGroupDeleteCommand(opts, "ops"); got != tc.want {
			t.Errorf("adminGroupDeleteCommand(%s) = %q, want %q", tc.goos, got, tc.want)
		}
	}
}

// TestPrimaryGroupAccountsErrors checks the command failures and the platform
// check.
func TestPrimaryGroupAccountsErrors(t *testing.T) {
	cases := []struct {
		name    string
		goos    string
		wantErr string
	}{
		{"linux command failure", "linux", "cannot list accounts"},
		{"darwin command failure", "darwin", "cannot list accounts"},
		{"unsupported platform", "plan9", "cannot check the primary group on platform"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.GOOS = tc.goos
			opts.PrimaryGroupAccounts = nil
			opts.Run = func(string, ...string) ([]byte, error) {
				return nil, errors.New("directory lookup failed")
			}
			if _, err := primaryGroupAccounts(opts, 4242); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("primaryGroupAccounts error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

// TestPrimaryGroupOfAnyAccountPropagatesError checks that an account lookup
// failure is reported rather than read as no account.
func TestPrimaryGroupOfAnyAccountPropagatesError(t *testing.T) {
	opts := baseOptions(t)
	opts.PrimaryGroupAccounts = func(int) ([]string, error) {
		return nil, errors.New("directory unavailable")
	}
	primary, err := primaryGroupOfAnyAccount(opts, 4242)
	if err == nil || !strings.Contains(err.Error(), "directory unavailable") {
		t.Fatalf("primaryGroupOfAnyAccount error = %v, want the lookup failure", err)
	}
	if primary {
		t.Error("primaryGroupOfAnyAccount reported a primary group after a failed lookup")
	}
}
