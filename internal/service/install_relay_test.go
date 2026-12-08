package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/accountdb"
)

const (
	relayConfigTemplate = "relay:\n  listen: \"\"\n"
	relayUsersTemplate  = "users: {}\n"
)

func assertRelayDefinition(t *testing.T, opts Options, res Result) {
	t.Helper()
	path, err := unitPath(opts)
	if err != nil {
		t.Fatalf("unitPath: %v", err)
	}
	if res.UnitPath != path {
		t.Errorf("UnitPath = %q, want %q", res.UnitPath, path)
	}
	var want string
	switch {
	case opts.GOOS == "linux" && opts.Level == LevelSystem:
		want, err = RelaySystemdSystemUnit(opts.Exe)
	case opts.GOOS == "linux":
		want, err = RelaySystemdUserUnit(opts.Exe)
	case opts.Level == LevelSystem:
		want, err = RelayLaunchDaemonPlist(opts.Exe)
	default:
		want, err = RelayLaunchAgentPlist(opts.Exe, filepath.Join(opts.Home, "Library", "Logs", "peers", "relay.log"))
	}
	if err != nil {
		t.Fatal(err)
	}
	if got := mustReadFile(t, rooted(opts, path)); got != want {
		t.Errorf("definition content mismatch:\n got %q\nwant %q", got, want)
	}
}

func relayPathsAt(level Level, home, goos string) RelayPaths {
	if level == LevelSystem {
		runtimeDir := "/run/peers-relay"
		if goos == "darwin" {
			runtimeDir = "/var/lib/peers-relay/run"
		}
		return RelayPaths{
			ConfigFile: "/etc/peers/relay.yaml",
			UsersFile:  "/etc/peers/relay-users.yaml",
			DataDir:    "/var/lib/peers-relay",
			LockFile:   filepath.Join(runtimeDir, "relay.lock"),
			StatusFile: filepath.Join(runtimeDir, "relay-status.json"),
		}
	}
	return RelayPaths{
		ConfigFile: filepath.Join(home, ".peers", "relay.yaml"),
		UsersFile:  filepath.Join(home, ".peers", "relay-users.yaml"),
		DataDir:    filepath.Join(home, ".peers", "relay"),
		LockFile:   "/run/user/1000/peers/relay.lock",
		StatusFile: "/run/user/1000/peers/relay-status.json",
	}
}

func relayOptions(t *testing.T, level Level, goos string) Options {
	t.Helper()
	opts := baseOptions(t)
	opts.Kind = KindRelay
	opts.Level = level
	opts.GOOS = goos
	if goos == "darwin" {
		if level == LevelSystem {
			opts.Home = "/var/root"
		} else {
			opts.Home = "/Users/alice"
			opts.EUID = 501
			opts.UID = 501
		}
	}
	if level == LevelSystem {
		opts.EUID = 0
		opts.UID = 0
	}
	paths := relayPathsAt(level, opts.Home, opts.GOOS)
	opts.Relay = RelayHooks{
		Paths: func(int) RelayPaths { return paths },
		Account: func() (string, string) {
			if goos == "darwin" {
				return "_peers-relay", "_peers-relay"
			}
			return "peers-relay", "peers-relay"
		},
		ConfigTemplate: func() []byte { return []byte(relayConfigTemplate) },
		UsersTemplate:  func() []byte { return []byte(relayUsersTemplate) },
		AddressSet:     func(string) (bool, error) { return true, nil },
		Listen:         func(string) (string, error) { return ":17444", nil },
		ReadStatus:     func(string) (RelayStatus, error) { return RelayStatus{}, errors.New("not used") },
	}
	// A system installation reuses an existing relay account whose primary
	// group is the relay group (999), so these tests run no account command.
	opts.LookupAccount = func(string) (accountdb.User, error) {
		return accountdb.User{Name: "peers-relay", UID: 997, GID: 999}, nil
	}
	return opts
}

func assertRelayFiles(t *testing.T, opts Options, paths RelayPaths) {
	t.Helper()
	fileMode := fs.FileMode(0o600)
	if opts.Level == LevelSystem {
		fileMode = 0o640
	}
	configPath := rooted(opts, paths.ConfigFile)
	if got := mustReadFile(t, configPath); got != relayConfigTemplate {
		t.Errorf("relay configuration = %q, want the template %q", got, relayConfigTemplate)
	}
	assertMode(t, configPath, fileMode)
	usersPath := rooted(opts, paths.UsersFile)
	if got := mustReadFile(t, usersPath); got != relayUsersTemplate {
		t.Errorf("relay users file = %q, want the template %q", got, relayUsersTemplate)
	}
	assertMode(t, usersPath, fileMode)
	dataDir := rooted(opts, paths.DataDir)
	fi, err := os.Stat(dataDir)
	if err != nil || !fi.IsDir() {
		t.Fatalf("relay data directory %s: %v", dataDir, err)
	}
	assertMode(t, dataDir, 0o700)
}

func readyCounter(t *testing.T, calls *int) func(context.Context, int) (ReadyState, error) {
	t.Helper()
	return func(context.Context, int) (ReadyState, error) {
		*calls = *calls + 1
		return ReadyState{Ready: true}, nil
	}
}

// TestInstallRelayLinux checks that a user and a system relay installation
// generate the relay files, write the relay unit and wait through Ready.
func TestInstallRelayLinux(t *testing.T) {
	for _, level := range []Level{LevelUser, LevelSystem} {
		t.Run(level.String(), func(t *testing.T) {
			opts := relayOptions(t, level, "linux")
			var cmds []string
			started := false
			opts.Run = recordCommandsUntil(&cmds, &started, "restart")
			opts.Ready = readyAfterStart(&started)

			res, err := Install(opts)
			if err != nil {
				t.Fatalf("Install: %v", err)
			}

			paths := relayPathsAt(level, opts.Home, opts.GOOS)
			assertRelayFiles(t, opts, paths)
			assertOwner(t, rooted(opts, paths.ConfigFile), uint32(os.Geteuid()))

			configDirMode := fs.FileMode(0o700)
			if level == LevelSystem {
				configDirMode = 0o755
			}
			assertMode(t, rooted(opts, filepath.Dir(paths.ConfigFile)), configDirMode)
			assertMode(t, rooted(opts, filepath.Dir(paths.DataDir)), 0o700)

			var unitFile, want string
			if level == LevelSystem {
				unitFile = filepath.Join(opts.Root, "etc/systemd/system/peers-relay.service")
				want, err = RelaySystemdSystemUnit(opts.Exe)
			} else {
				unitFile = filepath.Join(opts.Root, "home/alice/.config/systemd/user/peers-relay.service")
				want, err = RelaySystemdUserUnit(opts.Exe)
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := mustReadFile(t, unitFile); got != want {
				t.Errorf("unit content mismatch:\n got %q\nwant %q", got, want)
			}

			args := "--user "
			if level == LevelSystem {
				args = ""
			}
			wantCmds := []string{
				"systemctl " + args + "daemon-reload",
				"systemctl " + args + "enable peers-relay.service",
				"systemctl " + args + "restart peers-relay.service",
				"systemctl " + args + "show --property MainPID --value peers-relay.service",
			}
			if !slices.Equal(cmds, wantCmds) {
				t.Errorf("commands = %q, want %q", cmds, wantCmds)
			}
			if res.UnitPath != "/"+strings.TrimPrefix(unitFile, opts.Root+"/") {
				t.Errorf("UnitPath = %q", res.UnitPath)
			}
			if res.ConfigPath != paths.ConfigFile || !res.ConfigNew {
				t.Errorf("ConfigPath = %q, ConfigNew = %v", res.ConfigPath, res.ConfigNew)
			}
			if res.UsersPath != paths.UsersFile || !res.UsersNew {
				t.Errorf("UsersPath = %q, UsersNew = %v", res.UsersPath, res.UsersNew)
			}
			if res.Disabled {
				t.Error("Disabled = true, want false when relay.address is set")
			}
			if res.Binary != opts.Exe {
				t.Errorf("Binary = %q, want %q", res.Binary, opts.Exe)
			}
			wantRunLog := "journalctl -u peers-relay.service"
			if level == LevelUser {
				wantRunLog = "journalctl --user -u peers-relay.service"
			}
			if res.RunLog != wantRunLog {
				t.Errorf("RunLog = %q, want %q", res.RunLog, wantRunLog)
			}
		})
	}
}

// TestInstallRelayDarwin checks that a user and a system relay installation
// write the relay plist and run the launchd sequence.
func TestInstallRelayDarwin(t *testing.T) {
	for _, level := range []Level{LevelUser, LevelSystem} {
		t.Run(level.String(), func(t *testing.T) {
			opts := relayOptions(t, level, "darwin")
			domain := "gui/501"
			if level == LevelSystem {
				domain = "system"
			}
			target := domain + "/" + RelayLabel
			var cmds []string
			started := false
			opts.Run = func(name string, args ...string) ([]byte, error) {
				cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
				switch {
				case len(args) == 2 && args[0] == "print" && args[1] == domain:
					return []byte("com.apple.launchd\n"), nil
				case len(args) == 2 && args[0] == "print" && args[1] == target:
					if started {
						return []byte("state = running\n\tpid = 4242\n"), nil
					}
					return []byte("Could not find service"), exitError(t, 113)
				case len(args) > 0 && args[0] == "bootout":
					return nil, exitError(t, 3)
				case len(args) > 0 && args[0] == "bootstrap":
					started = true
				}
				return nil, nil
			}
			opts.Ready = readyAfterStart(&started)

			res, err := Install(opts)
			if err != nil {
				t.Fatalf("Install: %v", err)
			}

			paths := relayPathsAt(level, opts.Home, opts.GOOS)
			assertRelayFiles(t, opts, paths)

			var plistPath, want string
			if level == LevelSystem {
				plistPath = filepath.Join(opts.Root, "Library/LaunchDaemons/"+RelayLabel+".plist")
				want, err = RelayLaunchDaemonPlist(opts.Exe)
			} else {
				plistPath = filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/"+RelayLabel+".plist")
				want, err = RelayLaunchAgentPlist(opts.Exe, "/Users/alice/Library/Logs/peers/relay.log")
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := mustReadFile(t, plistPath); got != want {
				t.Errorf("plist content mismatch:\n got %q\nwant %q", got, want)
			}

			wantCmds := []string{
				"launchctl print " + target,
				"launchctl bootout " + target,
				"launchctl print " + target,
				"launchctl enable " + target,
				"launchctl bootstrap " + domain + " " + strings.TrimPrefix(plistPath, opts.Root),
				"launchctl print " + target,
			}
			if level == LevelUser {
				wantCmds = append([]string{"launchctl print gui/501"}, wantCmds...)
			}
			if !slices.Equal(cmds, wantCmds) {
				t.Errorf("commands = %q, want %q", cmds, wantCmds)
			}
			if res.Disabled {
				t.Error("Disabled = true, want false when relay.address is set")
			}
			if !res.ConfigNew || !res.UsersNew {
				t.Errorf("ConfigNew = %v, UsersNew = %v, want both true", res.ConfigNew, res.UsersNew)
			}
		})
	}
}

// TestInstallRelayKeepsExistingFiles checks that an existing relay file and an
// existing user-level data directory are left byte for byte with their modes.
func TestInstallRelayKeepsExistingFiles(t *testing.T) {
	opts := relayOptions(t, LevelUser, "linux")
	paths := relayPathsAt(LevelUser, opts.Home, opts.GOOS)
	if err := os.MkdirAll(rooted(opts, filepath.Dir(paths.ConfigFile)), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rooted(opts, paths.ConfigFile), []byte("custom configuration\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rooted(opts, paths.UsersFile), []byte("custom users\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(rooted(opts, paths.DataDir), 0o755); err != nil {
		t.Fatal(err)
	}
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := mustReadFile(t, rooted(opts, paths.ConfigFile)); got != "custom configuration\n" {
		t.Errorf("relay configuration = %q, want the existing bytes", got)
	}
	assertMode(t, rooted(opts, paths.ConfigFile), 0o640)
	if got := mustReadFile(t, rooted(opts, paths.UsersFile)); got != "custom users\n" {
		t.Errorf("relay users file = %q, want the existing bytes", got)
	}
	assertMode(t, rooted(opts, paths.UsersFile), 0o644)
	// A user-level installation leaves an existing data directory as it is.
	assertMode(t, rooted(opts, paths.DataDir), 0o755)
	if res.ConfigNew || res.UsersNew {
		t.Errorf("ConfigNew = %v, UsersNew = %v, want both false", res.ConfigNew, res.UsersNew)
	}
}

// TestInstallRelayWithoutAddress checks that the relay is installed and left
// disabled, with no readiness wait, when the configuration does not set
// relay.address.
func TestInstallRelayWithoutAddress(t *testing.T) {
	t.Run("linux enabled", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "linux")
		opts.Relay.AddressSet = func(string) (bool, error) { return false, nil }
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			return nil, nil
		}
		readyCalls := 0
		opts.Ready = readyCounter(t, &readyCalls)

		res, err := Install(opts)
		if err != nil {
			t.Fatalf("Install: %v", err)
		}
		wantCmds := []string{
			"systemctl --user daemon-reload",
			"systemctl --user is-enabled peers-relay.service",
			"systemctl --user disable --now peers-relay.service",
		}
		if !slices.Equal(cmds, wantCmds) {
			t.Errorf("commands = %q, want %q", cmds, wantCmds)
		}
		if !res.Disabled {
			t.Error("Disabled = false, want true")
		}
		if readyCalls != 0 {
			t.Errorf("Ready calls = %d, want 0", readyCalls)
		}
		assertRelayDefinition(t, opts, res)
	})

	t.Run("linux stopped", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "linux")
		opts.Relay.AddressSet = func(string) (bool, error) { return false, nil }
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			if slices.Contains(args, "is-enabled") || slices.Contains(args, "is-active") {
				return []byte("inactive"), errors.New("exit status 1")
			}
			return nil, nil
		}

		res, err := Install(opts)
		if err != nil {
			t.Fatalf("Install: %v", err)
		}
		wantCmds := []string{
			"systemctl --user daemon-reload",
			"systemctl --user is-enabled peers-relay.service",
			"systemctl --user is-active --quiet peers-relay.service",
		}
		if !slices.Equal(cmds, wantCmds) {
			t.Errorf("commands = %q, want %q", cmds, wantCmds)
		}
		if !res.Disabled {
			t.Error("Disabled = false, want true")
		}
		assertRelayDefinition(t, opts, res)
	})

	t.Run("darwin loaded", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "darwin")
		opts.Relay.AddressSet = func(string) (bool, error) { return false, nil }
		labelTarget := "gui/501/" + RelayLabel
		loaded := true
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			switch {
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
				return []byte("com.apple.launchd\n"), nil
			case len(args) == 2 && args[0] == "print" && args[1] == labelTarget:
				if loaded {
					return []byte("state = running\n"), nil
				}
				return []byte("Could not find service"), exitError(t, 113)
			case len(args) > 0 && args[0] == "bootout":
				loaded = false
			}
			return nil, nil
		}
		readyCalls := 0
		opts.Ready = readyCounter(t, &readyCalls)

		res, err := Install(opts)
		if err != nil {
			t.Fatalf("Install: %v", err)
		}
		wantCmds := []string{
			"launchctl print gui/501",
			"launchctl print " + labelTarget,
			"launchctl bootout " + labelTarget,
			"launchctl print " + labelTarget,
			"launchctl disable " + labelTarget,
		}
		if !slices.Equal(cmds, wantCmds) {
			t.Errorf("commands = %q, want %q", cmds, wantCmds)
		}
		for _, cmd := range cmds {
			if strings.Contains(cmd, "bootstrap") {
				t.Errorf("commands = %q, want no bootstrap without relay.address", cmds)
			}
		}
		if !res.Disabled || readyCalls != 0 {
			t.Errorf("Disabled = %v, Ready calls = %d, want true and 0", res.Disabled, readyCalls)
		}
		assertRelayDefinition(t, opts, res)
	})

	t.Run("darwin not loaded", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "darwin")
		opts.Relay.AddressSet = func(string) (bool, error) { return false, nil }
		labelTarget := "gui/501/" + RelayLabel
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			switch {
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
				return []byte("com.apple.launchd\n"), nil
			case len(args) == 2 && args[0] == "print":
				return []byte("Could not find service"), exitError(t, 113)
			}
			return nil, nil
		}

		res, err := Install(opts)
		if err != nil {
			t.Fatalf("Install: %v", err)
		}
		wantCmds := []string{
			"launchctl print gui/501",
			"launchctl print " + labelTarget,
			"launchctl disable " + labelTarget,
		}
		if !slices.Equal(cmds, wantCmds) {
			t.Errorf("commands = %q, want %q", cmds, wantCmds)
		}
		if !res.Disabled {
			t.Error("Disabled = false, want true")
		}
		assertRelayDefinition(t, opts, res)
	})

	t.Run("linux system", func(t *testing.T) {
		opts := relayOptions(t, LevelSystem, "linux")
		opts.Relay.AddressSet = func(string) (bool, error) { return false, nil }
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			return nil, nil
		}
		readyCalls := 0
		opts.Ready = readyCounter(t, &readyCalls)

		res, err := Install(opts)
		if err != nil {
			t.Fatalf("Install: %v", err)
		}
		wantCmds := []string{
			"systemctl daemon-reload",
			"systemctl is-enabled peers-relay.service",
			"systemctl disable --now peers-relay.service",
		}
		if !slices.Equal(cmds, wantCmds) {
			t.Errorf("commands = %q, want %q", cmds, wantCmds)
		}
		if !res.Disabled || readyCalls != 0 {
			t.Errorf("Disabled = %v, Ready calls = %d, want true and 0", res.Disabled, readyCalls)
		}
		assertRelayDefinition(t, opts, res)
	})
}

// TestInstallRelayWithoutAddressSkipsTheListenCheck checks that an
// installation that will not start neither reads relay.listen nor probes its
// address, so a reinstall over a file the version 2 rules refuse still
// registers the relay disabled.
func TestInstallRelayWithoutAddressSkipsTheListenCheck(t *testing.T) {
	opts := relayOptions(t, LevelUser, "linux")
	opts.Relay.AddressSet = func(string) (bool, error) { return false, nil }
	opts.Relay.Listen = func(string) (string, error) { return "", errors.New("relay.listen is invalid") }
	opts.ListenProbe = func(string) error {
		t.Error("the listen address was probed although the relay will not start")
		return nil
	}
	opts.Run = func(string, ...string) ([]byte, error) { return nil, nil }
	readyCalls := 0
	opts.Ready = readyCounter(t, &readyCalls)

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if !res.Disabled || readyCalls != 0 {
		t.Errorf("Disabled = %v, Ready calls = %d, want true and 0", res.Disabled, readyCalls)
	}
	assertRelayDefinition(t, opts, res)
}

// TestInstallRelayAddressOrListenError checks that a failing address or listen
// hook fails the installation before any definition is written.
func TestInstallRelayAddressOrListenError(t *testing.T) {
	cases := []struct {
		name string
		hook func(*Options)
		want string
	}{
		{
			name: "address",
			hook: func(opts *Options) {
				opts.Relay.AddressSet = func(string) (bool, error) {
					return false, errors.New("bad relay.address section")
				}
			},
			want: "bad relay.address section",
		},
		{
			name: "listen",
			hook: func(opts *Options) {
				opts.Relay.Listen = func(string) (string, error) {
					return "", errors.New("bad relay.listen")
				}
			},
			want: "bad relay.listen",
		},
	}
	for _, goos := range []string{"linux", "darwin"} {
		for _, tc := range cases {
			t.Run(goos+"/"+tc.name, func(t *testing.T) {
				opts := relayOptions(t, LevelUser, goos)
				tc.hook(&opts)
				var cmds []string
				opts.Run = func(name string, args ...string) ([]byte, error) {
					cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
					return nil, nil
				}

				_, err := Install(opts)
				if err == nil {
					t.Fatal("Install succeeded although the relay hook failed")
				}
				paths := relayPathsAt(LevelUser, opts.Home, opts.GOOS)
				for _, want := range []string{paths.ConfigFile, tc.want} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error %q does not contain %q", err, want)
					}
				}
				unit, unitErr := unitPath(opts)
				if unitErr != nil {
					t.Fatal(unitErr)
				}
				if _, statErr := os.Stat(rooted(opts, unit)); !errors.Is(statErr, fs.ErrNotExist) {
					t.Errorf("definition %s exists after the hook failed: %v", unit, statErr)
				}
				for _, cmd := range cmds {
					for _, verb := range []string{"daemon-reload", "enable", "restart", "bootstrap", "bootout", "disable"} {
						if strings.Contains(cmd, verb) {
							t.Errorf("commands = %q, want no %s before the hook succeeded", cmds, verb)
						}
					}
				}
			})
		}
	}
}

// TestInstallRelayMissingAddressHook checks that an installation without the
// AddressSet hook names it and writes no definition.
func TestInstallRelayMissingAddressHook(t *testing.T) {
	opts := relayOptions(t, LevelUser, "linux")
	opts.Relay.AddressSet = nil
	opts.Run = func(string, ...string) ([]byte, error) { return nil, nil }

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although the AddressSet hook is missing")
	}
	if want := "cannot read relay.address: the AddressSet relay hook is not set"; err.Error() != want {
		t.Errorf("error = %q, want %q", err, want)
	}
	unit, unitErr := unitPath(opts)
	if unitErr != nil {
		t.Fatal(unitErr)
	}
	if _, statErr := os.Stat(rooted(opts, unit)); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("definition %s exists after the hook was missing: %v", unit, statErr)
	}
}

// TestInstallRelayRefusesOccupiedListenAddress checks that an address held by
// another process fails the installation and leaves the Broker slot untouched.
func TestInstallRelayRefusesOccupiedListenAddress(t *testing.T) {
	opts := relayOptions(t, LevelUser, "linux")
	addr := "127.0.0.1:17443"
	opts.Relay.Listen = func(string) (string, error) { return addr, nil }
	procRoot := t.TempDir()
	writeProcListener(t, procRoot, "tcp", "0100007F", 17443, 9999, "424242", "/opt/other/peers")
	opts.ProcRoot = procRoot
	opts.ListenProbe = func(string) error { return fmt.Errorf("bind: %w", syscall.EADDRINUSE) }
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	brokerUnit := rooted(opts, "/home/alice/.config/systemd/user/peers.service")
	if err := os.MkdirAll(filepath.Dir(brokerUnit), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(brokerUnit, []byte("broker unit\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while relay.listen was held by another process")
	}
	paths := relayPathsAt(LevelUser, opts.Home, opts.GOOS)
	for _, want := range []string{addr, "already in use", paths.ConfigFile, "relay.listen"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if _, statErr := os.Stat(rooted(opts, "/home/alice/.config/systemd/user/peers-relay.service")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("relay unit exists after the precheck failed: %v", statErr)
	}
	if got := mustReadFile(t, brokerUnit); got != "broker unit\n" {
		t.Errorf("Broker unit = %q, want it untouched", got)
	}
	if cmd := "systemctl --user show --property MainPID --value peers-relay.service"; !slices.Contains(cmds, cmd) {
		t.Errorf("commands = %q, want %q to identify the slot", cmds, cmd)
	}
	for _, cmd := range cmds {
		for _, verb := range []string{"stop", "disable", "enable", "restart"} {
			if strings.Contains(cmd, verb) {
				t.Errorf("commands = %q, want no %s before the precheck passed", cmds, verb)
			}
		}
	}
}

// TestInstallRelayLowPortRemedy checks that a user-level relay whose listen
// port below 1024 cannot be bound for lack of privilege gets the low-port
// remedy, while the system level and an address in use keep today's texts.
func TestInstallRelayLowPortRemedy(t *testing.T) {
	bindErr := func(err error) func(string) error {
		return func(string) error { return fmt.Errorf("bind: %w", err) }
	}
	t.Run("user level EACCES", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "linux")
		opts.Relay.Listen = func(string) (string, error) { return ":443", nil }
		opts.ListenProbe = bindErr(syscall.EACCES)
		_, err := Install(opts)
		if err == nil {
			t.Fatal("Install succeeded although the listen port cannot be bound")
		}
		for _, want := range []string{lowPortRemedy, ", and run service install --relay again"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not contain %q", err, want)
			}
		}
		if strings.Contains(err.Error(), "change relay.listen to another port") {
			t.Errorf("error keeps the advice to change the port: %v", err)
		}
	})
	t.Run("user level EPERM", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "linux")
		opts.Relay.Listen = func(string) (string, error) { return "0.0.0.0:80", nil }
		opts.ListenProbe = bindErr(syscall.EPERM)
		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), lowPortRemedy) {
			t.Fatalf("Install = %v, want the low-port remedy", err)
		}
	})
	t.Run("system level keeps today's text", func(t *testing.T) {
		opts := relayOptions(t, LevelSystem, "linux")
		opts.Relay.Listen = func(string) (string, error) { return ":443", nil }
		opts.ListenProbe = bindErr(syscall.EACCES)
		_, err := Install(opts)
		if err == nil {
			t.Fatal("Install succeeded although the listen port cannot be bound")
		}
		if strings.Contains(err.Error(), lowPortRemedy) {
			t.Errorf("system-level error has the user-level remedy: %v", err)
		}
		if !strings.Contains(err.Error(), "change relay.listen to another port and run service install --relay again") {
			t.Errorf("error = %v, want today's advice", err)
		}
	})
	t.Run("address in use keeps today's text", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "linux")
		opts.Relay.Listen = func(string) (string, error) { return ":443", nil }
		opts.ListenProbe = bindErr(syscall.EADDRINUSE)
		_, err := Install(opts)
		if err == nil {
			t.Fatal("Install succeeded although the listen port cannot be bound")
		}
		if strings.Contains(err.Error(), lowPortRemedy) {
			t.Errorf("address-in-use error has the low-port remedy: %v", err)
		}
		if !strings.Contains(err.Error(), "already in use") {
			t.Errorf("error = %v, want the address-in-use text", err)
		}
	})
}

// TestInstallRelayDarwinPrecheckFailureRemovesTheNewPlist checks that a failed
// precheck deletes only the plist this run wrote and bootstraps nothing.
func TestInstallRelayDarwinPrecheckFailureRemovesTheNewPlist(t *testing.T) {
	opts := relayOptions(t, LevelUser, "darwin")
	addr := "127.0.0.1:17443"
	opts.Relay.Listen = func(string) (string, error) { return addr, nil }
	opts.ListenProbe = func(string) error { return fmt.Errorf("bind: %w", syscall.EADDRINUSE) }
	opts.RunOutput = func(name string, args ...string) ([]byte, error) {
		if name != lsofPath {
			return nil, nil
		}
		if slices.Contains(args, "-iTCP:17443") {
			return []byte("COMMAND   PID USER\npeers   9999 alice\n"), nil
		}
		return []byte("n/opt/other/peers\n"), nil
	}
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			return []byte("Could not find service"), exitError(t, 113)
		}
		return nil, nil
	}

	res, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while relay.listen was held by another process")
	}
	for _, want := range []string{addr, "already in use", "/Users/alice/.peers/relay.yaml", "relay.listen"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	plist := rooted(opts, "/Users/alice/Library/LaunchAgents/"+RelayLabel+".plist")
	if _, statErr := os.Stat(plist); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("plist %s exists after the precheck failed: %v", plist, statErr)
	}
	if res.UnitPath != "" {
		t.Errorf("UnitPath = %q, want empty after the plist was removed", res.UnitPath)
	}
	for _, cmd := range cmds {
		if strings.Contains(cmd, "bootout") || strings.Contains(cmd, "bootstrap") || strings.Contains(cmd, "disable") {
			t.Errorf("commands = %q, want no launchd state change after the precheck failed", cmds)
		}
	}
}

// TestInstallRelayDarwinReportsABusyAddressAfterTheStop checks that an address
// the relay keeps holding after launchd unloads it names relay.listen.
func TestInstallRelayDarwinReportsABusyAddressAfterTheStop(t *testing.T) {
	opts := relayOptions(t, LevelUser, "darwin")
	addr := "127.0.0.1:17443"
	opts.Relay.Listen = func(string) (string, error) { return addr, nil }
	opts.ListenProbe = func(string) error { return fmt.Errorf("bind: %w", syscall.EADDRINUSE) }
	opts.StopTimeout = 20 * time.Millisecond
	opts.RunOutput = func(name string, args ...string) ([]byte, error) {
		if name != lsofPath {
			return nil, nil
		}
		if slices.Contains(args, "-iTCP:17443") {
			return []byte("COMMAND   PID USER\npeers   4242 alice\n"), nil
		}
		return []byte("n/usr/local/bin/peers\n"), nil
	}
	loaded := true
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			if loaded {
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			loaded = false
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although the relay kept holding relay.listen")
	}
	for _, want := range []string{addr, "already in use", "/Users/alice/.peers/relay.yaml", "relay.listen"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "broker.listen") {
		t.Errorf("error %q names the Broker's key", err)
	}
}

// TestInstallRelayStopsItsOwnRunningService checks that a reinstall over the
// relay's own process stops it and continues.
func TestInstallRelayStopsItsOwnRunningService(t *testing.T) {
	opts := relayOptions(t, LevelUser, "linux")
	addr := "127.0.0.1:17443"
	opts.Relay.Listen = func(string) (string, error) { return addr, nil }
	procRoot := t.TempDir()
	writeProcListener(t, procRoot, "tcp", "0100007F", 17443, os.Getpid(), "424242", "/usr/local/bin/peers")
	opts.ProcRoot = procRoot
	held := true
	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case slices.Contains(args, "show"):
			return []byte(strconv.Itoa(os.Getpid()) + "\n"), nil
		case slices.Contains(args, "stop"):
			held = false
		case slices.Contains(args, "restart"):
			started = true
		}
		return nil, nil
	}
	opts.ListenProbe = func(string) error {
		if held {
			return fmt.Errorf("bind: %w", syscall.EADDRINUSE)
		}
		return nil
	}
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("reinstall over the running relay: %v", err)
	}
	stop := commandIndex(cmds, "systemctl --user stop peers-relay.service")
	if stop < 0 {
		t.Fatalf("commands = %q, want the running relay stopped before the precheck", cmds)
	}
	if cmd := "systemctl --user show --property MainPID --value peers-relay.service"; !slices.Contains(cmds[:stop], cmd) {
		t.Errorf("commands = %q, want %q before the stop to identify the slot", cmds[:stop], cmd)
	}
	if enable := commandIndex(cmds, "systemctl --user enable peers-relay.service"); enable >= 0 && stop > enable {
		t.Errorf("commands = %q, want stop before enable", cmds)
	}
	if held {
		t.Error("the occupying listener was not stopped")
	}
}

// TestInstallRelayReadinessTimeout checks that a relay that never becomes ready
// leaves the slot disabled and names the relay's run log.
func TestInstallRelayReadinessTimeout(t *testing.T) {
	t.Run("linux", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "linux")
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			if slices.Contains(args, "show") {
				return []byte("4242\n"), nil
			}
			return nil, nil
		}
		opts.Ready = neverReady
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil {
			t.Fatal("Install succeeded although the relay never became ready")
		}
		for _, want := range []string{
			"the relay service did not report itself ready within",
			"journalctl --user -u peers-relay.service",
			"stopped and disabled",
			"peers service install --relay again",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not contain %q", err, want)
			}
		}
		if cmd := "systemctl --user disable --now peers-relay.service"; !slices.Contains(cmds, cmd) {
			t.Errorf("commands = %q, want %q after the readiness failure", cmds, cmd)
		}
		paths := relayPathsAt(LevelUser, opts.Home, opts.GOOS)
		if _, statErr := os.Stat(rooted(opts, paths.ConfigFile)); statErr != nil {
			t.Errorf("relay configuration was not kept after the failure: %v", statErr)
		}
	})

	t.Run("darwin", func(t *testing.T) {
		opts := relayOptions(t, LevelUser, "darwin")
		loaded := true
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			switch {
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
				return []byte("com.apple.launchd\n"), nil
			case len(args) == 2 && args[0] == "print":
				if !loaded {
					return []byte("Could not find service"), exitError(t, 113)
				}
				return []byte("state = running\n\tpid = 4242\n"), nil
			case len(args) > 0 && args[0] == "bootout":
				loaded = false
				return nil, exitError(t, 3)
			case len(args) > 0 && args[0] == "bootstrap":
				loaded = true
			}
			return nil, nil
		}
		opts.Ready = neverReady
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil {
			t.Fatal("Install succeeded although the relay never became ready")
		}
		if !strings.Contains(err.Error(), "/Users/alice/Library/Logs/peers/relay.log") {
			t.Errorf("error %q does not name the relay log", err)
		}
		if cmd := "launchctl disable gui/501/" + RelayLabel; !slices.Contains(cmds, cmd) {
			t.Errorf("commands = %q, want %q so the slot does not start at login", cmds, cmd)
		}
		if loaded {
			t.Error("the relay label is still loaded after the readiness failure")
		}
	})
}

// TestInstallRelayDoesNotUseAdminGroup checks that a system relay installation
// resolves only the relay group and creates no group, and that it touches no
// administration group.
func TestInstallRelayDoesNotUseAdminGroup(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "linux")
	opts.AdminGroup = "wheel"
	opts.GroupGID = func(name string) (int, bool, error) {
		if name != "peers-relay" {
			t.Fatalf("GroupGID(%q) called for the relay service", name)
		}
		return 999, true, nil
	}
	opts.GroupMembers = func(name string) ([]string, error) {
		if name != "peers-relay" {
			t.Fatalf("GroupMembers(%q) called for the relay service", name)
		}
		return nil, nil
	}
	opts.PrimaryGroupAccounts = func(int) ([]string, error) {
		return nil, nil
	}
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if res.AdminGroup != "" || res.AdminGroupCreated {
		t.Errorf("AdminGroup = %q, AdminGroupCreated = %v, want none", res.AdminGroup, res.AdminGroupCreated)
	}
	for _, cmd := range cmds {
		for _, word := range []string{"groupadd", "dseditgroup", "chgrp", "dscl"} {
			if strings.Contains(cmd, word) {
				t.Errorf("commands = %q, want no %s for the relay service", cmds, word)
			}
		}
	}
}

// TestInstallRelayDarwinRemovesTheNewPlistWhenDisablingFails checks that an
// installation without relay.address that fails to disable the relay deletes
// the plist this run created.
func TestInstallRelayDarwinRemovesTheNewPlistWhenDisablingFails(t *testing.T) {
	cases := []struct {
		name    string
		bootout error
		disable error
	}{
		{name: "disable fails", disable: errors.New("exit status 1")},
		{name: "bootout fails", bootout: errors.New("exit status 5")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := relayOptions(t, LevelUser, "darwin")
			opts.Relay.AddressSet = func(string) (bool, error) { return false, nil }
			loaded := true
			opts.Run = func(name string, args ...string) ([]byte, error) {
				switch {
				case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
					return []byte("com.apple.launchd\n"), nil
				case len(args) == 2 && args[0] == "print":
					if loaded {
						return []byte("state = running\n"), nil
					}
					return []byte("Could not find service"), exitError(t, 113)
				case len(args) > 0 && args[0] == "bootout":
					if tc.bootout != nil {
						return []byte("Boot-out failed"), tc.bootout
					}
					loaded = false
					return nil, nil
				case len(args) > 0 && args[0] == "disable":
					if tc.disable != nil {
						return []byte("disable failed"), tc.disable
					}
				}
				return nil, nil
			}
			plist := rooted(opts, "/Users/alice/Library/LaunchAgents/"+RelayLabel+".plist")
			if _, statErr := os.Stat(plist); !errors.Is(statErr, fs.ErrNotExist) {
				t.Fatalf("plist exists before the install: %v", statErr)
			}

			_, err := Install(opts)
			if err == nil {
				t.Fatal("Install succeeded although disabling the relay failed")
			}
			if _, statErr := os.Stat(plist); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("plist %s left behind after the failure: %v", plist, statErr)
			}
		})
	}
}

// ownershipCall is one Chown seam call.
type ownershipCall struct {
	path string
	uid  int
	gid  int
}

// recordOwnership replaces the Chown and Chmod seams with recorders.
func recordOwnership(t *testing.T, opts *Options) (*[]ownershipCall, map[string]fs.FileMode) {
	t.Helper()
	var chowns []ownershipCall
	modes := map[string]fs.FileMode{}
	opts.Chown = func(path string, uid, gid int) error {
		chowns = append(chowns, ownershipCall{path: path, uid: uid, gid: gid})
		return nil
	}
	opts.Chmod = func(path string, mode fs.FileMode) error {
		modes[path] = mode
		return nil
	}
	return &chowns, modes
}

func assertChown(t *testing.T, chowns []ownershipCall, path string, uid, gid int) {
	t.Helper()
	for _, call := range chowns {
		if call.path == path {
			if call.uid != uid || call.gid != gid {
				t.Errorf("Chown(%s) = %d:%d, want %d:%d", path, call.uid, call.gid, uid, gid)
			}
			return
		}
	}
	t.Errorf("no Chown for %s, want %d:%d", path, uid, gid)
}

func assertChmod(t *testing.T, modes map[string]fs.FileMode, path string, mode fs.FileMode) {
	t.Helper()
	got, ok := modes[path]
	if !ok {
		t.Errorf("no Chmod for %s, want %v", path, mode)
		return
	}
	if got != mode {
		t.Errorf("Chmod(%s) = %v, want %v", path, got, mode)
	}
}

// TestInstallRelaySystemOwnersAndModes checks that a system-level installation
// gives the relay's two files root and the relay group with mode 0640, and its
// data and runtime directories to the relay account with mode 0700.
func TestInstallRelaySystemOwnersAndModes(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "linux")
	chowns, modes := recordOwnership(t, &opts)
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	paths := relayPathsAt(LevelSystem, opts.Home, opts.GOOS)
	assertChown(t, *chowns, rooted(opts, paths.ConfigFile), 0, 999)
	assertChmod(t, modes, rooted(opts, paths.ConfigFile), 0o640)
	assertChown(t, *chowns, rooted(opts, paths.UsersFile), 0, 999)
	assertChmod(t, modes, rooted(opts, paths.UsersFile), 0o640)
	assertChown(t, *chowns, rooted(opts, paths.DataDir), 997, 999)
	assertChmod(t, modes, rooted(opts, paths.DataDir), 0o700)
	assertChown(t, *chowns, rooted(opts, "/run/peers-relay"), 997, 999)
	assertChmod(t, modes, rooted(opts, "/run/peers-relay"), 0o700)
}

// TestInstallRelayAdoptsRootOwnedFilesOnly checks that an existing root-owned
// 0600 relay file gets the relay group and mode 0640, and a file in any other
// state is left to the relay's own check.
func TestInstallRelayAdoptsRootOwnedFilesOnly(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "linux")
	paths := relayPathsAt(LevelSystem, opts.Home, opts.GOOS)
	if err := os.MkdirAll(rooted(opts, filepath.Dir(paths.ConfigFile)), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, file := range []struct {
		path    string
		content string
	}{
		{paths.ConfigFile, relayConfigTemplate},
		{paths.UsersFile, relayUsersTemplate},
	} {
		if err := os.WriteFile(rooted(opts, file.path), []byte(file.content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	opts.Owner = fakeOwner(map[string]fakeOwnerEntry{
		rooted(opts, paths.ConfigFile): {uid: 0, mode: 0o600},
		rooted(opts, paths.UsersFile):  {uid: 0, mode: 0o644},
	})
	chowns, modes := recordOwnership(t, &opts)
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	assertChown(t, *chowns, rooted(opts, paths.ConfigFile), 0, 999)
	assertChmod(t, modes, rooted(opts, paths.ConfigFile), 0o640)
	for _, call := range *chowns {
		if call.path == rooted(opts, paths.UsersFile) {
			t.Errorf("the users file in another state was chowned to %d:%d", call.uid, call.gid)
		}
	}
	if mode, ok := modes[rooted(opts, paths.UsersFile)]; ok {
		t.Errorf("the users file in another state was chmodded to %v", mode)
	}
}

// TestInstallRelayDarwinSystemDirectories checks the data, runtime and log
// ownership of a system-level macOS relay installation.
func TestInstallRelayDarwinSystemDirectories(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "darwin")
	domain := "system"
	target := domain + "/" + RelayLabel
	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == domain:
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print" && args[1] == target:
			if started {
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)
	chowns, modes := recordOwnership(t, &opts)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	paths := relayPathsAt(LevelSystem, opts.Home, opts.GOOS)
	assertChown(t, *chowns, rooted(opts, paths.DataDir), 997, 999)
	assertChmod(t, modes, rooted(opts, paths.DataDir), 0o700)
	runtimeDir := rooted(opts, "/var/lib/peers-relay/run")
	assertChown(t, *chowns, runtimeDir, 997, 999)
	assertChmod(t, modes, runtimeDir, 0o700)
	logDir := rooted(opts, "/var/log/peers-relay")
	assertChown(t, *chowns, logDir, 997, 999)
	assertChmod(t, modes, logDir, 0o700)
	logFile := rooted(opts, "/var/log/peers-relay/relay.log")
	assertChown(t, *chowns, logFile, 997, 999)
	assertChmod(t, modes, logFile, 0o600)
}

// TestInstallRelayDarwinSystemLogDirectory checks that the system-level
// installation creates /var/log/peers-relay as the relay account's directory
// with mode 0700 and relay.log in it with mode 0600, and that it creates no
// relay run log under /var/log/peers, which holds the Broker's log only.
func TestInstallRelayDarwinSystemLogDirectory(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "darwin")
	domain := "system"
	target := domain + "/" + RelayLabel
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == domain:
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print" && args[1] == target:
			if started {
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)
	chowns, modes := recordOwnership(t, &opts)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	logDir := rooted(opts, "/var/log/peers-relay")
	assertChown(t, *chowns, logDir, 997, 999)
	assertChmod(t, modes, logDir, 0o700)
	logFile := rooted(opts, "/var/log/peers-relay/relay.log")
	assertChown(t, *chowns, logFile, 997, 999)
	assertChmod(t, modes, logFile, 0o600)
	if mode, ok := modes[rooted(opts, "/var/log/peers/relay.log")]; ok {
		t.Errorf("the installation set the mode of /var/log/peers/relay.log to %v; the relay run log is /var/log/peers-relay/relay.log", mode)
	}
}

// TestRelayFileModesIgnoreTheUmask checks that the relay files and data
// directory get exactly their modes even when the process umask would clear
// them.
func TestRelayFileModesIgnoreTheUmask(t *testing.T) {
	opts := baseOptions(t)
	paths := relayPathsAt(LevelUser, opts.Home, opts.GOOS)
	if err := os.MkdirAll(rooted(opts, filepath.Dir(paths.ConfigFile)), 0o700); err != nil {
		t.Fatal(err)
	}
	old := syscall.Umask(0o777)
	t.Cleanup(func() { syscall.Umask(old) })

	if _, err := createRelayFile(opts, paths.ConfigFile, []byte("config\n")); err != nil {
		t.Fatalf("createRelayFile(config): %v", err)
	}
	if _, err := createRelayFile(opts, paths.UsersFile, []byte("users\n")); err != nil {
		t.Fatalf("createRelayFile(users): %v", err)
	}
	if err := createRelayDataDir(opts, paths.DataDir, nil); err != nil {
		t.Fatalf("createRelayDataDir: %v", err)
	}

	assertMode(t, rooted(opts, paths.ConfigFile), 0o600)
	assertMode(t, rooted(opts, paths.UsersFile), 0o600)
	assertMode(t, rooted(opts, paths.DataDir), 0o700)
}

// TestCreateRelayDataDirAdoptsAnExistingDirectory checks that a data directory
// that already exists, for example one created before the relay account, still
// gets the relay account's ownership and mode 0700.
func TestCreateRelayDataDirAdoptsAnExistingDirectory(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "linux")
	paths := relayPathsAt(LevelSystem, opts.Home, opts.GOOS)
	if err := os.MkdirAll(rooted(opts, paths.DataDir), 0o755); err != nil {
		t.Fatal(err)
	}
	chowns, modes := recordOwnership(t, &opts)
	account := &RelayAccount{User: "peers-relay", Group: "peers-relay", UID: 997, GID: 999}

	if err := createRelayDataDir(opts, paths.DataDir, account); err != nil {
		t.Fatalf("createRelayDataDir: %v", err)
	}
	assertChown(t, *chowns, rooted(opts, paths.DataDir), 997, 999)
	assertChmod(t, modes, rooted(opts, paths.DataDir), 0o700)
}

// TestCreateRelayRuntimeDirRefusesASymlink checks that a runtime directory that
// is a symbolic link is refused rather than followed, and neither the link nor
// its target is chowned or chmodded.
func TestCreateRelayRuntimeDirRefusesASymlink(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "darwin")
	path := relayRuntimeDirPath(opts)
	fsPath := rooted(opts, path)
	target := rooted(opts, "/var/lib/relay-run-target")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(fsPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, fsPath); err != nil {
		t.Fatal(err)
	}
	chowns, modes := recordOwnership(t, &opts)
	account := &RelayAccount{User: "_peers-relay", Group: "_peers-relay", UID: 997, GID: 999}

	if err := createRelayRuntimeDir(opts, account); err == nil {
		t.Fatal("createRelayRuntimeDir accepted a symbolic link")
	}
	for _, call := range *chowns {
		if call.path == fsPath || call.path == target {
			t.Errorf("Chown named %s, want neither the link nor its target", call.path)
		}
	}
	if mode, ok := modes[fsPath]; ok {
		t.Errorf("Chmod named the link with %v", mode)
	}
	if mode, ok := modes[target]; ok {
		t.Errorf("Chmod named the link target with %v", mode)
	}
}

// TestCreateRelayDataDirRefusesASymlink checks that an existing data path that
// is a symbolic link is refused instead of followed, so its target keeps its
// owner and mode.
func TestCreateRelayDataDirRefusesASymlink(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "linux")
	paths := relayPathsAt(LevelSystem, opts.Home, opts.GOOS)
	target := rooted(opts, "/var/lib/relay-target")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(rooted(opts, filepath.Dir(paths.DataDir)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, rooted(opts, paths.DataDir)); err != nil {
		t.Fatal(err)
	}
	account := &RelayAccount{User: "peers-relay", Group: "peers-relay", UID: 997, GID: 999}

	if err := createRelayDataDir(opts, paths.DataDir, account); err == nil {
		t.Fatal("createRelayDataDir accepted a symbolic link")
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o755 {
		t.Errorf("the symlink target mode = %v, want 0755 unchanged", mode)
	}
}

// TestCreateRelayRunLogRefusesASymlink checks that a relay run log that is a
// symbolic link is refused instead of followed, so its target keeps its owner
// and mode.
func TestCreateRelayRunLogRefusesASymlink(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "darwin")
	fsPath := rooted(opts, filepath.Join(relayLogDir, "relay.log"))
	target := rooted(opts, "/var/log/relay-log-target")
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(rooted(opts, relayLogDir), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("root log\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, fsPath); err != nil {
		t.Fatal(err)
	}
	chowns, modes := recordOwnership(t, &opts)
	account := &RelayAccount{User: "_peers-relay", Group: "_peers-relay", UID: 997, GID: 999}

	if err := createRelayRunLog(opts, account); err == nil {
		t.Fatal("createRelayRunLog accepted a symbolic link")
	}
	for _, call := range *chowns {
		if call.path == fsPath || call.path == target {
			t.Errorf("Chown named %s, want neither the link nor its target", call.path)
		}
	}
	if mode, ok := modes[fsPath]; ok {
		t.Errorf("Chmod named the link with %v", mode)
	}
	if mode, ok := modes[target]; ok {
		t.Errorf("Chmod named the link target with %v", mode)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("the symlink target mode = %v, want 0600 unchanged", mode)
	}
}

// TestInstallRelayRefusesTheAccountBeforeWriting checks that a system-level
// installation whose relay account cannot be used writes no file and runs no
// command.
func TestInstallRelayRefusesTheAccountBeforeWriting(t *testing.T) {
	opts := relayOptions(t, LevelSystem, "linux")
	opts.LookupAccount = func(string) (accountdb.User, error) {
		return accountdb.User{Name: "peers-relay", UID: 0, GID: 0}, nil
	}
	var cmds []string
	opts.Run = recordCommands(&cmds)

	_, err := Install(opts)
	want := "cannot install the relay service: cannot use the existing account peers-relay as the relay account: its user id is 0"
	if err == nil || err.Error() != want {
		t.Fatalf("Install error = %v, want %q", err, want)
	}
	if len(cmds) != 0 {
		t.Errorf("commands = %v, want none", cmds)
	}
	paths := opts.Relay.Paths(opts.EUID)
	for _, path := range []string{paths.ConfigFile, paths.UsersFile, paths.DataDir, relayAccountRecordPath} {
		if _, statErr := os.Lstat(rooted(opts, path)); !errors.Is(statErr, fs.ErrNotExist) {
			t.Errorf("%s exists after the refusal: %v", path, statErr)
		}
	}
}
