package service

import (
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func baseOptions(t *testing.T) Options {
	t.Helper()
	return Options{
		GOOS:                 "linux",
		EUID:                 1000,
		UID:                  1000,
		Exe:                  "/usr/local/bin/peers",
		Home:                 "/home/alice",
		TempDir:              "/tmp",
		Root:                 t.TempDir(),
		LookPath:             func(file string) (string, error) { return filepath.Join("/bin", file), nil },
		Run:                  func(string, ...string) ([]byte, error) { return nil, nil },
		GroupGID:             func(string) (int, bool, error) { return 999, true, nil },
		GroupMembers:         func(string) ([]string, error) { return nil, nil },
		PrimaryGroupAccounts: func(int) ([]string, error) { return nil, nil },
		Probe:                func(string) (int, bool) { return 0, false },
		Ready:                neverReady,
		ListenProbe:          func(string) error { return nil },
		Owner:                fakeOwner(nil),
		EvalSymlinks: func(path string) (string, error) {
			return path, nil
		},
		EnsureLinks:  func(string) error { return nil },
		ReadyTimeout: 20 * time.Millisecond,
	}
}

type fakeOwnerEntry struct {
	uid  uint32
	mode fs.FileMode
}

func fakeOwner(overrides map[string]fakeOwnerEntry) func(string) (uint32, fs.FileMode, error) {
	return func(path string) (uint32, fs.FileMode, error) {
		if entry, ok := overrides[path]; ok {
			return entry.uid, entry.mode, nil
		}
		return 0, 0o755, nil
	}
}

func recordCommands(cmds *[]string) func(string, ...string) ([]byte, error) {
	return func(name string, args ...string) ([]byte, error) {
		*cmds = append(*cmds, strings.Join(append([]string{name}, args...), " "))
		return nil, nil
	}
}

func recordCommandsUntil(cmds *[]string, started *bool, trigger string) func(string, ...string) ([]byte, error) {
	return func(name string, args ...string) ([]byte, error) {
		*cmds = append(*cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		if slices.Contains(args, trigger) {
			*started = true
		}
		return nil, nil
	}
}

func probeAfterStart(started *bool, pid int) func(string) (int, bool) {
	return func(string) (int, bool) {
		if *started {
			return pid, true
		}
		return 0, false
	}
}

// neverReady is a readiness probe that never reports the service ready.
func neverReady(context.Context, int) (ReadyState, error) {
	return ReadyState{}, nil
}

// readyAfterStart is a readiness probe that reports ready once started is true.
func readyAfterStart(started *bool) func(context.Context, int) (ReadyState, error) {
	return func(context.Context, int) (ReadyState, error) {
		if *started {
			return ReadyState{Ready: true}, nil
		}
		return ReadyState{}, nil
	}
}

// brokerReady builds the Broker's readiness probe with a status that reports no
// degradation.
func brokerReady(opts Options) func(context.Context, int) (ReadyState, error) {
	return BrokerReady(opts, func(string) (DegradedState, bool, error) { return DegradedState{}, false, nil })
}

func exitError(t *testing.T, code int) error {
	t.Helper()
	err := exec.Command("sh", "-c", fmt.Sprintf("exit %d", code)).Run()
	if err == nil {
		t.Fatalf("sh -c 'exit %d' succeeded", code)
	}
	return err
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

func assertMode(t *testing.T, path string, want fs.FileMode) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if got := fi.Mode().Perm(); got != want {
		t.Errorf("%s mode = %#o, want %#o", path, got, want)
	}
}

func assertOwner(t *testing.T, path string, want uint32) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s has no owner information", path)
	}
	if got := st.Uid; got != want {
		t.Errorf("%s owner = %d, want %d", path, got, want)
	}
}

func assertNoEntries(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	if len(entries) != 0 {
		names := make([]string, len(entries))
		for i, entry := range entries {
			names[i] = entry.Name()
		}
		t.Errorf("%s is not empty: %v", dir, names)
	}
}

// TestInstallLinuxUser checks that a user installation writes the unit and
// configuration file, runs daemon-reload, enable and restart, and reports the
// paths.
func TestInstallLinuxUser(t *testing.T) {
	opts := baseOptions(t)
	opts.XDGConfigHome = ""
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}

	path := filepath.Join(opts.Root, "home/alice/.config/systemd/user/peers.service")
	want, err := SystemdUserUnit(opts.Exe)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustReadFile(t, path); got != want {
		t.Errorf("unit content mismatch:\n got %q\nwant %q", got, want)
	}
	assertMode(t, path, 0o644)

	wantCmds := []string{
		"systemctl --user daemon-reload",
		"systemctl --user enable peers.service",
		"systemctl --user restart peers.service",
		"systemctl --user show --property MainPID --value peers.service",
	}
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	if !slices.Equal(res.Commands, wantCmds[:3]) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, wantCmds[:3])
	}
	if res.UnitPath != "/home/alice/.config/systemd/user/peers.service" {
		t.Errorf("UnitPath = %q", res.UnitPath)
	}
	if res.Domain != "" {
		t.Errorf("Domain = %q, want empty on Linux", res.Domain)
	}
	configPath := filepath.Join(opts.Root, "home/alice/.peers/config.yaml")
	if got, want := mustReadFile(t, configPath), string(config.Template(config.ModeUser)); got != want {
		t.Errorf("config content = %q, want the user template", got)
	}
	assertMode(t, configPath, 0o600)
	assertOwner(t, configPath, uint32(os.Geteuid()))
	assertMode(t, filepath.Dir(configPath), 0o700)
	if !res.ConfigNew {
		t.Error("ConfigNew = false, want true")
	}
	if res.ConfigPath != "/home/alice/.peers/config.yaml" {
		t.Errorf("ConfigPath = %q", res.ConfigPath)
	}
	if want := "/home/alice/.peers/audit.log"; res.AuditLog != want {
		t.Errorf("AuditLog = %q, want %q", res.AuditLog, want)
	}
}

// TestInstallLinuxUserHonoursXDGConfigHome checks that an absolute
// XDG_CONFIG_HOME is honoured and a relative one falls back to ~/.config.
func TestInstallLinuxUserHonoursXDGConfigHome(t *testing.T) {
	install := func(t *testing.T, opts Options) {
		t.Helper()
		var cmds []string
		started := false
		opts.Run = recordCommandsUntil(&cmds, &started, "restart")
		opts.Ready = readyAfterStart(&started)
		if _, err := Install(opts); err != nil {
			t.Fatalf("Install: %v", err)
		}
	}

	t.Run("absolute", func(t *testing.T) {
		opts := baseOptions(t)
		opts.XDGConfigHome = "/x/cfg"
		install(t, opts)
		path := filepath.Join(opts.Root, "x/cfg/systemd/user/peers.service")
		if _, err := os.Stat(path); err != nil {
			t.Errorf("unit not written under XDG_CONFIG_HOME: %v", err)
		}
	})

	t.Run("relative falls back", func(t *testing.T) {
		opts := baseOptions(t)
		opts.XDGConfigHome = "rel"
		install(t, opts)
		path := filepath.Join(opts.Root, "home/alice/.config/systemd/user/peers.service")
		if _, err := os.Stat(path); err != nil {
			t.Errorf("unit not written under Home/.config: %v", err)
		}
	})
}

// TestInstallLinuxSystem checks that a system installation writes the system
// unit and the 0660 configuration and runs the systemctl commands without the
// user flag.
func TestInstallLinuxSystem(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}

	unitPath := filepath.Join(opts.Root, "etc/systemd/system/peers.service")
	want, err := SystemdSystemUnit(opts.Exe)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustReadFile(t, unitPath); got != want {
		t.Errorf("unit content mismatch:\n got %q\nwant %q", got, want)
	}

	configPath := filepath.Join(opts.Root, "etc/peers/config.yaml")
	if got := mustReadFile(t, configPath); got != string(config.Template(config.ModeSystem)) {
		t.Errorf("config content = %q, want the system template", got)
	}
	assertMode(t, configPath, 0o660)
	if !res.ConfigNew {
		t.Error("ConfigNew = false, want true")
	}
	if res.ConfigPath != "/etc/peers/config.yaml" {
		t.Errorf("ConfigPath = %q", res.ConfigPath)
	}
	if want := "/var/log/peers/audit.log"; res.AuditLog != want {
		t.Errorf("AuditLog = %q, want %q", res.AuditLog, want)
	}
	if res.AdminGroup != DefaultAdminGroup {
		t.Errorf("AdminGroup = %q, want %q", res.AdminGroup, DefaultAdminGroup)
	}

	wantCmds := []string{
		"systemctl daemon-reload",
		"systemctl enable peers.service",
		"systemctl restart peers.service",
		"systemctl show --property MainPID --value peers.service",
	}
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
}

// TestInstallLinuxStepFailures checks that a failed daemon-reload, enable or
// restart names the step and disables the unit.
func TestInstallLinuxStepFailures(t *testing.T) {
	cases := []struct {
		name    string
		trigger string
		failing string
		want    []string
	}{
		{
			name:    "daemon-reload",
			trigger: "daemon-reload",
			failing: "systemctl --user daemon-reload",
			want: []string{
				"systemctl --user daemon-reload",
				"systemctl --user disable --now peers.service",
			},
		},
		{
			name:    "enable",
			trigger: "enable",
			failing: "systemctl --user enable peers.service",
			want: []string{
				"systemctl --user daemon-reload",
				"systemctl --user enable peers.service",
				"systemctl --user disable --now peers.service",
			},
		},
		{
			name:    "restart",
			trigger: "restart",
			failing: "systemctl --user restart peers.service",
			want: []string{
				"systemctl --user daemon-reload",
				"systemctl --user enable peers.service",
				"systemctl --user restart peers.service",
				"systemctl --user disable --now peers.service",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			var cmds []string
			opts.Run = func(name string, args ...string) ([]byte, error) {
				cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
				if slices.Contains(args, tc.trigger) {
					return []byte("failed step"), errors.New("exit status 1")
				}
				return nil, nil
			}

			res, err := Install(opts)
			if err == nil {
				t.Fatalf("Install error = nil, want the %s failure", tc.trigger)
			}
			for _, want := range []string{tc.failing, "exit status 1", "failed step"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("Install error = %q, want it to contain %q", err, want)
				}
			}
			if !slices.Equal(cmds, tc.want) {
				t.Errorf("commands = %q, want %q", cmds, tc.want)
			}
			if res.UnitPath == "" {
				t.Error("Result.UnitPath is empty after a failed start")
			}
		})
	}
}

// TestInstallKeepsExistingSystemConfig checks that an existing system
// configuration file keeps its content, group and mode.
func TestInstallKeepsExistingSystemConfig(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)
	configPath := filepath.Join(opts.Root, "etc/peers/config.yaml")
	if err := os.MkdirAll(filepath.Dir(configPath), 0o755); err != nil {
		t.Fatal(err)
	}
	const existing = "broker:\n  alias: x\n"
	if err := os.WriteFile(configPath, []byte(existing), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(configPath, 0o640); err != nil {
		t.Fatal(err)
	}
	opts.Chown = func(string, int, int) error {
		t.Error("Install changed the owner of an existing configuration file")
		return nil
	}
	opts.Chmod = func(string, fs.FileMode) error {
		t.Error("Install changed the mode of an existing configuration file")
		return nil
	}

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := mustReadFile(t, configPath); got != existing {
		t.Errorf("config was overwritten: %q", got)
	}
	assertMode(t, configPath, 0o640)
	if res.ConfigNew {
		t.Error("ConfigNew = true, want false")
	}
	if res.ConfigPath != "/etc/peers/config.yaml" {
		t.Errorf("ConfigPath = %q", res.ConfigPath)
	}
	if res.AdminGroup != DefaultAdminGroup {
		t.Errorf("AdminGroup = %q, want %q", res.AdminGroup, DefaultAdminGroup)
	}
}

// TestInstallKeepsProxyEnvironment checks that a Linux systemd drop-in and a
// macOS plist's EnvironmentVariables that name a proxy survive Install over an
// existing installation and the post-update RewriteDefinitions, for both the
// Broker and the relay: the drop-in byte for byte, the plist's HTTPS_PROXY and
// NO_PROXY beside a PEERS_RUN_LOG set to the generated value.
func TestInstallKeepsProxyEnvironment(t *testing.T) {
	const (
		proxyValue = "http://proxy.example:3128"
		noProxy    = "localhost,127.0.0.1,.internal"
		dropInBody = "[Service]\nEnvironment=HTTPS_PROXY=" + proxyValue + " NO_PROXY=" + noProxy + "\n"
	)
	cases := []struct {
		name   string
		darwin bool
		system bool
		unit   string
	}{
		{name: "linux user", unit: "home/alice/.config/systemd/user/peers.service"},
		{name: "linux system", system: true, unit: "etc/systemd/system/peers.service"},
		{name: "darwin user", darwin: true, unit: "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist"},
		{name: "darwin system", darwin: true, system: true, unit: "Library/LaunchDaemons/io.github.wangzw.peers.plist"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			if tc.darwin {
				opts.GOOS = "darwin"
				opts.Home = "/Users/alice"
				opts.UID = 501
				opts.EUID = 501
			}
			if tc.system {
				opts.Level = LevelSystem
				opts.EUID = 0
				if tc.darwin {
					opts.UID = 0
				}
			}
			var cmds []string
			started := false
			if tc.darwin {
				opts.Run = launchctlRun(t, &cmds, &started)
			} else {
				opts.Run = recordCommandsUntil(&cmds, &started, "restart")
			}
			opts.Ready = readyAfterStart(&started)

			if tc.darwin {
				var rendered, expected string
				if tc.system {
					r, err := LaunchDaemonPlist(opts.Exe)
					if err != nil {
						t.Fatalf("render the plist: %v", err)
					}
					rendered = r
				} else {
					r, err := LaunchAgentPlist(opts.Exe, filepath.Join(opts.Home, "Library", "Logs", "peers", "broker.log"))
					if err != nil {
						t.Fatalf("render the plist: %v", err)
					}
					rendered = r
				}
				old := plistWithEnvironment(rendered, []plistEnvironmentEntry{
					{Name: "HTTPS_PROXY", Value: proxyValue},
					{Name: "NO_PROXY", Value: noProxy},
					{Name: "PEERS_RUN_LOG", Value: "/old/run.log"},
				})
				expected = withPlistEnvironment(rendered, []plistEnvironmentEntry{
					{Name: "HTTPS_PROXY", Value: proxyValue},
					{Name: "NO_PROXY", Value: noProxy},
				})
				fsPath := writeRootedFile(t, opts, tc.unit, old, 0o644)
				if _, err := Install(opts); err != nil {
					t.Fatalf("Install: %v", err)
				}
				if got := mustReadFile(t, fsPath); got != expected {
					t.Errorf("after Install plist = %q, want %q", got, expected)
				}
				if err := RewriteDefinitions(opts); err != nil {
					t.Fatalf("RewriteDefinitions: %v", err)
				}
				if got := mustReadFile(t, fsPath); got != expected {
					t.Errorf("after RewriteDefinitions plist = %q, want %q", got, expected)
				}
				return
			}

			unitPath := writeRootedFile(t, opts, tc.unit, "stale definition\n", 0o644)
			dropIn := filepath.Join(filepath.Dir(unitPath), UnitName+".d", "proxy.conf")
			if err := os.MkdirAll(filepath.Dir(dropIn), 0o755); err != nil {
				t.Fatalf("create the drop-in directory: %v", err)
			}
			if err := os.WriteFile(dropIn, []byte(dropInBody), 0o644); err != nil {
				t.Fatalf("write the drop-in: %v", err)
			}
			if _, err := Install(opts); err != nil {
				t.Fatalf("Install: %v", err)
			}
			if got := mustReadFile(t, dropIn); got != dropInBody {
				t.Errorf("after Install drop-in = %q, want it untouched as %q", got, dropInBody)
			}
			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}
			if got := mustReadFile(t, dropIn); got != dropInBody {
				t.Errorf("after RewriteDefinitions drop-in = %q, want it untouched as %q", got, dropInBody)
			}
		})
	}

	relayCases := []struct {
		name  string
		level Level
		goos  string
		unit  string
	}{
		{name: "relay linux user", level: LevelUser, goos: "linux", unit: "home/alice/.config/systemd/user/" + RelayUnitName},
		{name: "relay linux system", level: LevelSystem, goos: "linux", unit: "etc/systemd/system/" + RelayUnitName},
		{name: "relay darwin user", level: LevelUser, goos: "darwin", unit: "Users/alice/Library/LaunchAgents/" + RelayLabel + ".plist"},
		{name: "relay darwin system", level: LevelSystem, goos: "darwin", unit: "Library/LaunchDaemons/" + RelayLabel + ".plist"},
	}
	for _, tc := range relayCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := relayOptions(t, tc.level, tc.goos)
			var cmds []string
			started := false
			if tc.goos == "darwin" {
				domain := "gui/501"
				if tc.level == LevelSystem {
					domain = "system"
				}
				target := domain + "/" + RelayLabel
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
			} else {
				opts.Run = recordCommandsUntil(&cmds, &started, "restart")
			}
			opts.Ready = readyAfterStart(&started)

			if tc.goos == "darwin" {
				var rendered string
				var err error
				if tc.level == LevelSystem {
					rendered, err = RelayLaunchDaemonPlist(opts.Exe)
				} else {
					rendered, err = RelayLaunchAgentPlist(opts.Exe, filepath.Join(opts.Home, "Library", "Logs", "peers", "relay.log"))
				}
				if err != nil {
					t.Fatalf("render the plist: %v", err)
				}
				old := plistWithEnvironment(rendered, []plistEnvironmentEntry{
					{Name: "HTTPS_PROXY", Value: proxyValue},
					{Name: "NO_PROXY", Value: noProxy},
					{Name: "PEERS_RUN_LOG", Value: "/old/run.log"},
				})
				expected := withPlistEnvironment(rendered, []plistEnvironmentEntry{
					{Name: "HTTPS_PROXY", Value: proxyValue},
					{Name: "NO_PROXY", Value: noProxy},
				})
				fsPath := writeRootedFile(t, opts, tc.unit, old, 0o644)
				if _, err := Install(opts); err != nil {
					t.Fatalf("Install: %v", err)
				}
				if got := mustReadFile(t, fsPath); got != expected {
					t.Errorf("after Install plist = %q, want %q", got, expected)
				}
				if err := RewriteDefinitions(opts); err != nil {
					t.Fatalf("RewriteDefinitions: %v", err)
				}
				if got := mustReadFile(t, fsPath); got != expected {
					t.Errorf("after RewriteDefinitions plist = %q, want %q", got, expected)
				}
				return
			}

			unitFS := writeRootedFile(t, opts, tc.unit, "stale definition\n", 0o644)
			dropIn := filepath.Join(filepath.Dir(unitFS), RelayUnitName+".d", "proxy.conf")
			if err := os.MkdirAll(filepath.Dir(dropIn), 0o755); err != nil {
				t.Fatalf("create the drop-in directory: %v", err)
			}
			if err := os.WriteFile(dropIn, []byte(dropInBody), 0o644); err != nil {
				t.Fatalf("write the drop-in: %v", err)
			}
			if _, err := Install(opts); err != nil {
				t.Fatalf("Install: %v", err)
			}
			if got := mustReadFile(t, dropIn); got != dropInBody {
				t.Errorf("after Install drop-in = %q, want it untouched as %q", got, dropInBody)
			}
			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}
			if got := mustReadFile(t, dropIn); got != dropInBody {
				t.Errorf("after RewriteDefinitions drop-in = %q, want it untouched as %q", got, dropInBody)
			}
		})
	}
}

// TestInstallDropsUnitEnvironment checks that an Environment= line written into
// the generated systemd unit is not kept by a reinstall or the post-update
// rewrite: both write the template again, so a proxy variable belongs in a
// drop-in or an EnvironmentFile=.
func TestInstallDropsUnitEnvironment(t *testing.T) {
	opts := baseOptions(t)
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	const unit = "home/alice/.config/systemd/user/peers.service"
	path := filepath.Join(opts.Root, unit)
	want, err := SystemdUserUnit(opts.Exe)
	if err != nil {
		t.Fatal(err)
	}
	const envLine = "Environment=HTTPS_PROXY=http://user:password@proxy.example:3128\n"
	edited := strings.Replace(want, "[Service]\n", "[Service]\n"+envLine, 1)
	writeRootedFile(t, opts, unit, edited, 0o644)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install over the edited unit: %v", err)
	}
	if got := mustReadFile(t, path); got != want {
		t.Errorf("after a reinstall the unit = %q, want the template without the Environment= line %q", got, want)
	}

	writeRootedFile(t, opts, unit, edited, 0o644)
	if err := RewriteDefinitions(opts); err != nil {
		t.Fatalf("RewriteDefinitions: %v", err)
	}
	if got := mustReadFile(t, path); got != want {
		t.Errorf("after the rewrite the unit = %q, want the template without the Environment= line %q", got, want)
	}
}

// launchctlRun returns a fake launchctl runner that records its commands and
// reports whether it was bootstrapped, for both a user and a system
// installation.
func launchctlRun(t *testing.T, cmds *[]string, started *bool) func(string, ...string) ([]byte, error) {
	t.Helper()
	return func(name string, args ...string) ([]byte, error) {
		*cmds = append(*cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			if *started {
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			*started = true
		}
		return nil, nil
	}
}

func systemInstallWithGroupRun(t *testing.T, opts *Options, gid int) (cmds *[]string, created *bool) {
	t.Helper()
	cmds = &[]string{}
	created = new(bool)
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		*cmds = append(*cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case name == "getent" && !*created:
			return []byte(""), exitError(t, 2)
		case name == "getent":
			return []byte(fmt.Sprintf("%s:x:%d:\n", args[1], gid)), nil
		case name == "groupadd":
			*created = true
			return nil, nil
		case slices.Contains(args, "show"):
			return []byte("4242\n"), nil
		case slices.Contains(args, "restart"):
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)
	return cmds, created
}

// TestInstallSystemCreatesAdminGroup checks that a missing administration group
// is created and given to the configuration file.
func TestInstallSystemCreatesAdminGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = nil // exercise the platform lookup through the command runner
	const gid = 999
	cmds, created := systemInstallWithGroupRun(t, &opts, gid)
	var chowns []string
	var chmods []string
	opts.Chown = func(path string, uid, gid int) error {
		chowns = append(chowns, fmt.Sprintf("%s %d:%d", path, uid, gid))
		return nil
	}
	opts.Chmod = func(path string, mode fs.FileMode) error {
		chmods = append(chmods, fmt.Sprintf("%s %#o", path, mode))
		return os.Chmod(path, mode)
	}

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if !*created {
		t.Error("the administration group was not created")
	}
	wantCmds := []string{
		"getent group peers",
		"groupadd --system peers",
		"getent group peers",
		"systemctl daemon-reload",
		"systemctl enable peers.service",
		"systemctl restart peers.service",
		"systemctl show --property MainPID --value peers.service",
	}
	if !slices.Equal(*cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", *cmds, wantCmds)
	}
	if want := "groupadd --system peers"; !slices.Contains(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	if res.AdminGroup != DefaultAdminGroup {
		t.Errorf("AdminGroup = %q, want %q", res.AdminGroup, DefaultAdminGroup)
	}

	configPath := filepath.Join(opts.Root, "etc/peers/config.yaml")
	want := fmt.Sprintf("%s 0:%d", configPath, gid)
	if !slices.Equal(chowns, []string{want}) {
		t.Errorf("chown calls = %q, want %q", chowns, want)
	}
	wantChmod := fmt.Sprintf("%s %#o", configPath, 0o660)
	if !slices.Equal(chmods, []string{wantChmod}) {
		t.Errorf("chmod calls = %q, want %q", chmods, wantChmod)
	}
	assertMode(t, configPath, 0o660)
}

// TestInstallSystemRecordsACreatedGroup checks that a group created by the run
// is recorded for uninstallation.
func TestInstallSystemRecordsACreatedGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = nil
	systemInstallWithGroupRun(t, &opts, 999)

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if !res.AdminGroupCreated {
		t.Error("AdminGroupCreated = false, want true")
	}
	record := filepath.Join(opts.Root, adminGroupRecordPath)
	data, err := os.ReadFile(record)
	if err != nil {
		t.Fatalf("reading the group record %s: %v", record, err)
	}
	if got := strings.TrimSpace(string(data)); got != DefaultAdminGroup {
		t.Errorf("record = %q, want %q", got, DefaultAdminGroup)
	}
}

// TestInstallSystemDoesNotRecordAnExistingGroup checks that an existing
// administration group is not recorded.
func TestInstallSystemDoesNotRecordAnExistingGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = func(string) (int, bool, error) { return 777, true, nil }
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if res.AdminGroupCreated {
		t.Error("AdminGroupCreated = true for a group that already existed")
	}
	if _, err := os.Stat(filepath.Join(opts.Root, adminGroupRecordPath)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a group that already existed was recorded: %v", err)
	}
}

// TestInstallSystemUsesAnExistingGroup checks that an existing group is reused
// without group commands and its id is given to the configuration file.
func TestInstallSystemUsesAnExistingGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	const gid = 777
	opts.GroupGID = func(name string) (int, bool, error) {
		if name != DefaultAdminGroup {
			t.Errorf("looked up group %q, want %q", name, DefaultAdminGroup)
		}
		return gid, true, nil
	}
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)
	var gotGID int
	opts.Chown = func(_ string, uid, gid int) error {
		if uid != 0 {
			t.Errorf("chown uid = %d, want 0", uid)
		}
		gotGID = gid
		return nil
	}

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	for _, cmd := range cmds {
		if strings.HasPrefix(cmd, "groupadd") || strings.HasPrefix(cmd, "getent") {
			t.Errorf("an existing group still ran %q", cmd)
		}
	}
	if gotGID != gid {
		t.Errorf("configuration group = %d, want %d", gotGID, gid)
	}
	if got, want := mustReadFile(t, filepath.Join(opts.Root, "etc/peers/config.yaml")), string(config.Template(config.ModeSystem)); got != want {
		t.Errorf("config content = %q, want the system template", got)
	}
	if res.AdminGroup != DefaultAdminGroup {
		t.Errorf("AdminGroup = %q, want %q", res.AdminGroup, DefaultAdminGroup)
	}
}

// TestInstallSystemFailsWhenTheAdminGroupCannotBeCreated checks that a groupadd
// failure fails the installation before any file is written.
func TestInstallSystemFailsWhenTheAdminGroupCannotBeCreated(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = nil
	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case name == "getent":
			return []byte(""), exitError(t, 2)
		case name == "groupadd":
			return []byte("groupadd: cannot create group"), errors.New("exit status 9")
		case slices.Contains(args, "restart"):
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)
	opts.Chown = func(string, int, int) error {
		t.Error("chown ran after a failed group creation")
		return nil
	}
	opts.Chmod = func(string, fs.FileMode) error {
		t.Error("chmod ran after a failed group creation")
		return nil
	}

	_, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "cannot create group") {
		t.Fatalf("Install error = %v, want the groupadd failure", err)
	}
	if want := []string{"getent group peers", "groupadd --system peers"}; !slices.Equal(cmds, want) {
		t.Errorf("commands = %q, want %q", cmds, want)
	}
	assertNoEntries(t, opts.Root)
}

// TestInstallSystemHonoursAdminGroup checks that --admin-group selects the
// group that is looked up and given to the configuration file.
func TestInstallSystemHonoursAdminGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.AdminGroup = "broker-ops"
	const gid = 555
	var lookedUp []string
	opts.GroupGID = func(name string) (int, bool, error) {
		lookedUp = append(lookedUp, name)
		return gid, true, nil
	}
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)
	var gotGID int
	opts.Chown = func(_ string, _, gid int) error {
		gotGID = gid
		return nil
	}

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if !slices.Equal(lookedUp, []string{"broker-ops"}) {
		t.Errorf("group lookups = %q, want [broker-ops]", lookedUp)
	}
	if gotGID != gid {
		t.Errorf("configuration group = %d, want %d", gotGID, gid)
	}
	if res.AdminGroup != "broker-ops" {
		t.Errorf("AdminGroup = %q, want broker-ops", res.AdminGroup)
	}
}

// TestInstallSystemCreatesTheNamedAdminGroup checks that a missing named
// administration group is created with that name.
func TestInstallSystemCreatesTheNamedAdminGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.AdminGroup = "broker-ops"
	opts.GroupGID = nil
	const gid = 556
	cmds, _ := systemInstallWithGroupRun(t, &opts, gid)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if want := "groupadd --system broker-ops"; !slices.Contains(*cmds, want) {
		t.Errorf("commands = %q, want %q", *cmds, want)
	}
}

// TestInstallKeepsExistingUserConfig checks that an existing user configuration
// file is left unchanged.
func TestInstallKeepsExistingUserConfig(t *testing.T) {
	opts := baseOptions(t)
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)
	configPath := filepath.Join(opts.Root, "home/alice/.peers/config.yaml")
	if err := os.MkdirAll(filepath.Dir(configPath), 0o700); err != nil {
		t.Fatal(err)
	}
	const existing = "broker:\n  alias: x\n"
	if err := os.WriteFile(configPath, []byte(existing), 0o600); err != nil {
		t.Fatal(err)
	}

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := mustReadFile(t, configPath); got != existing {
		t.Errorf("config was overwritten: %q", got)
	}
	if res.ConfigNew {
		t.Error("ConfigNew = true, want false")
	}
	if res.ConfigPath != "/home/alice/.peers/config.yaml" {
		t.Errorf("ConfigPath = %q", res.ConfigPath)
	}
}

// TestCreateConfigRemovesPartialFileOnWriteFailure checks that a file this run
// created is removed when writing the template fails.
func TestCreateConfigRemovesPartialFileOnWriteFailure(t *testing.T) {
	opts := baseOptions(t)
	res := Result{}
	open := func(path string) (*os.File, error) {
		if err := os.WriteFile(path, []byte("partial"), 0o600); err != nil {
			return nil, err
		}
		return os.Open(path) // read-only, so Write fails
	}
	err := createConfigWith(opts, &res, -1, 0o600, open)
	if err == nil {
		t.Fatal("createConfigWith error = nil, want the write failure")
	}
	path := filepath.Join(opts.Root, "home/alice/.peers/config.yaml")
	for _, want := range []string{"cannot write the configuration file", path, "bad file descriptor"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("createConfigWith error = %q, want it to contain %q", err, want)
		}
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the partial configuration file survived the write failure: %v", statErr)
	}
}

// TestInstallSystemRequiresRoot checks that a system installation as a non-root
// account is refused before any command runs.
func TestInstallSystemRequiresRoot(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 1000
	called := false
	opts.Run = func(string, ...string) ([]byte, error) {
		called = true
		return nil, nil
	}

	_, err := Install(opts)
	const want = "service install at the system level must run as root; the effective user id is 1000"
	if err == nil || err.Error() != want {
		t.Fatalf("Install error = %v, want %q", err, want)
	}
	assertNoEntries(t, opts.Root)
	if called {
		t.Error("Install ran a command before the root check")
	}
}

// TestInstallUserRejectsRoot checks that a user installation as root is refused
// before any command runs.
func TestInstallUserRejectsRoot(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelUser
	opts.EUID = 0
	called := false
	opts.Run = func(string, ...string) ([]byte, error) {
		called = true
		return nil, nil
	}

	_, err := Install(opts)
	const want = "service install at the user level must not run as root; the effective user id is 0"
	if err == nil || err.Error() != want {
		t.Fatalf("Install error = %v, want %q", err, want)
	}
	assertNoEntries(t, opts.Root)
	if called {
		t.Error("Install ran a command before the root check")
	}
}

// TestInstallSystemIgnoresDirectoryOwnership checks that a system installation
// accepts a binary whose directory another account owns or can write and writes
// the unit naming the binary.
func TestInstallSystemIgnoresDirectoryOwnership(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.Owner = fakeOwner(map[string]fakeOwnerEntry{
		"/usr/local/bin": {uid: 1000, mode: 0o775},
		"/usr/local":     {uid: 0, mode: 0o777},
	})
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	res, err := Install(opts)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if res.Binary != opts.Exe {
		t.Errorf("Result.Binary = %q, want %q", res.Binary, opts.Exe)
	}
	want, err := SystemdSystemUnit(opts.Exe)
	if err != nil {
		t.Fatal(err)
	}
	unit := filepath.Join(opts.Root, "etc/systemd/system/peers.service")
	if got := mustReadFile(t, unit); got != want {
		t.Errorf("unit content mismatch:\n got %q\nwant %q", got, want)
	}
}

// TestInstallSystemIgnoresBinaryOwnership checks that a system installation
// accepts a binary another account owns and can write, and a binary other
// accounts cannot execute, and writes the unit naming it.
func TestInstallSystemIgnoresBinaryOwnership(t *testing.T) {
	for _, tc := range []struct {
		name string
		uid  uint32
		mode fs.FileMode
	}{
		{"owned by another account and group writable", 1000, 0o775},
		{"not executable by other accounts", 0, 0o644},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Level = LevelSystem
			opts.EUID = 0
			opts.Owner = fakeOwner(map[string]fakeOwnerEntry{
				opts.Exe: {uid: tc.uid, mode: tc.mode},
			})
			var cmds []string
			started := false
			opts.Run = recordCommandsUntil(&cmds, &started, "restart")
			opts.Ready = readyAfterStart(&started)

			res, err := Install(opts)
			if err != nil {
				t.Fatalf("Install: %v", err)
			}
			if res.Binary != opts.Exe {
				t.Errorf("Result.Binary = %q, want %q", res.Binary, opts.Exe)
			}
			want, err := SystemdSystemUnit(opts.Exe)
			if err != nil {
				t.Fatal(err)
			}
			unit := filepath.Join(opts.Root, "etc/systemd/system/peers.service")
			if got := mustReadFile(t, unit); got != want {
				t.Errorf("unit content mismatch:\n got %q\nwant %q", got, want)
			}
		})
	}
}

// TestInstallSystemWritesResolvedPath checks that the Linux system unit names
// the executable with its symbolic links resolved, not the link.
func TestInstallSystemWritesResolvedPath(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	const resolved = "/opt/peers/peers"
	opts.Exe = "/usr/local/bin/peers"
	opts.EvalSymlinks = func(string) (string, error) { return resolved, nil }
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	unitPath := filepath.Join(opts.Root, "etc/systemd/system/peers.service")
	unit := mustReadFile(t, unitPath)
	want, err := SystemdSystemUnit(resolved)
	if err != nil {
		t.Fatal(err)
	}
	if unit != want {
		t.Errorf("unit content mismatch:\n got %q\nwant %q", unit, want)
	}
	if !strings.Contains(unit, "ExecStart=/opt/peers/peers-broker run --allow-degraded") {
		t.Errorf("unit does not start the peers-broker link beside the resolved executable:\n%s", unit)
	}
	if strings.Contains(unit, opts.Exe) {
		t.Errorf("unit names the unresolved link %q:\n%s", opts.Exe, unit)
	}
}

// TestInstallDarwinSystemWritesResolvedExecutable checks that the plist names
// the resolved executable.
func TestInstallDarwinSystemWritesResolvedExecutable(t *testing.T) {
	const (
		link     = "/Users/alice/bin/peers"
		resolved = "/opt/peers/peers"
	)
	darwinSystem := func(t *testing.T) Options {
		t.Helper()
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.Level = LevelSystem
		opts.EUID = 0
		opts.UID = 0
		opts.Exe = link
		opts.EvalSymlinks = func(string) (string, error) { return resolved, nil }
		var cmds []string
		started := false
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			switch {
			case len(args) == 2 && args[0] == "print":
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
		return opts
	}

	t.Run("plist names the resolved path", func(t *testing.T) {
		opts := darwinSystem(t)
		if _, err := Install(opts); err != nil {
			t.Fatalf("Install: %v", err)
		}
		plist := filepath.Join(opts.Root, "Library/LaunchDaemons/io.github.wangzw.peers.plist")
		want, err := LaunchDaemonPlist(resolved)
		if err != nil {
			t.Fatal(err)
		}
		if got := mustReadFile(t, plist); got != want {
			t.Errorf("plist content mismatch:\n got %q\nwant %q", got, want)
		}
		got := mustReadFile(t, plist)
		if !strings.Contains(got, "<string>/opt/peers/peers-broker</string>") {
			t.Errorf("plist does not start the peers-broker link beside the resolved executable:\n%s", got)
		}
		if strings.Contains(got, link) {
			t.Errorf("plist names the unresolved link %q:\n%s", link, got)
		}
	})
}

// TestInstallRejectsTempBinary checks that both levels refuse a binary under the
// temporary directory.
func TestInstallRejectsTempBinary(t *testing.T) {
	for _, system := range []struct {
		name string
		set  bool
	}{{"user", false}, {"system", true}} {
		t.Run(system.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Exe = "/tmp/go-build123/exe/peers"
			opts.TempDir = "/tmp"
			opts.Level = levelFor(system.set)
			if system.set {
				opts.EUID = 0
			}
			_, err := Install(opts)
			if err == nil || !strings.Contains(err.Error(), "temporary") {
				t.Fatalf("Install error = %v, want a temporary-directory rejection", err)
			}
		})
	}
}

// TestInstallLinuxWithoutSystemctl checks that a missing systemctl fails the
// installation with a hint.
func TestInstallLinuxWithoutSystemctl(t *testing.T) {
	opts := baseOptions(t)
	opts.LookPath = func(string) (string, error) { return "", errors.New("not found") }

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded without systemctl")
	}
	if !strings.Contains(err.Error(), "cannot find systemctl (is systemd installed?)") {
		t.Errorf("error %q does not carry the parenthesized hint", err)
	}
	assertNoEntries(t, opts.Root)
}

// TestInstallDarwinUser checks that a user installation writes the plist and log
// directory and runs print, bootout, enable and bootstrap.
func TestInstallDarwinUser(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Level = LevelUser
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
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

	plist := filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist")
	want, err := LaunchAgentPlist(opts.Exe, "/Users/alice/Library/Logs/peers/broker.log")
	if err != nil {
		t.Fatal(err)
	}
	if got := mustReadFile(t, plist); got != want {
		t.Errorf("plist content mismatch:\n got %q\nwant %q", got, want)
	}

	logDir := filepath.Join(opts.Root, "Users/alice/Library/Logs/peers")
	fi, err := os.Stat(logDir)
	if err != nil {
		t.Fatalf("log directory missing: %v", err)
	}
	if !fi.IsDir() {
		t.Errorf("%s is not a directory", logDir)
	}
	assertMode(t, logDir, 0o700)

	wantCmds := []string{
		"launchctl print gui/501",
		"launchctl print gui/501/io.github.wangzw.peers",
		"launchctl bootout gui/501/io.github.wangzw.peers",
		"launchctl print gui/501/io.github.wangzw.peers",
		"launchctl enable gui/501/io.github.wangzw.peers",
		"launchctl bootstrap gui/501 /Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
		"launchctl print gui/501/io.github.wangzw.peers",
	}
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	if !slices.Equal(res.Commands, []string{
		"launchctl bootout gui/501/io.github.wangzw.peers",
		"launchctl enable gui/501/io.github.wangzw.peers",
		"launchctl bootstrap gui/501 /Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
	}) {
		t.Errorf("Result.Commands = %q, want the bootout, enable and bootstrap", res.Commands)
	}
	if res.Domain != "gui/501" {
		t.Errorf("Domain = %q, want gui/501", res.Domain)
	}
}

// TestInstallDarwinWithoutGUIDomain checks that a missing gui domain fails
// before writing anything and suggests installing the system service with sudo.
func TestInstallDarwinWithoutGUIDomain(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	opts.Run = func(string, ...string) ([]byte, error) {
		return []byte("Could not find domain"), exitError(t, 113)
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded without a gui domain")
	}
	for _, want := range []string{"graphical login session", "sudo"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	assertNoEntries(t, opts.Root)
}

// TestInstallDarwinBootoutFailure checks that a failed bootout keeps the
// existing plist and disables its label.
func TestInstallDarwinBootoutFailure(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	plist := filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist")
	if err := os.MkdirAll(filepath.Dir(plist), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(plist, []byte("old plist"), 0o644); err != nil {
		t.Fatal(err)
	}
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			return []byte("state = running\n\tpid = 4242\n"), nil
		case len(args) > 0 && args[0] == "bootout":
			return []byte("Boot-out failed: 5: Input/output error"), exitError(t, 5)
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "bootout") {
		t.Fatalf("Install error = %v, want the bootout failure", err)
	}
	for _, want := range []string{"could not be unloaded", "label was disabled", "run service install again"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	wantCmds := []string{
		"launchctl print gui/501",
		"launchctl print gui/501/io.github.wangzw.peers",
		"launchctl bootout gui/501/io.github.wangzw.peers",
		"launchctl disable gui/501/io.github.wangzw.peers",
	}
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	if _, err := os.Stat(plist); err != nil {
		t.Errorf("plist after a failed bootout: %v", err)
	}
}

// TestInstallDarwinReportsADisableFailure checks that a failing disable is
// reported instead of claiming the label was disabled.
func TestInstallDarwinReportsADisableFailure(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			return []byte("state = running\n\tpid = 4242\n"), nil
		case len(args) > 0 && args[0] == "bootout":
			return []byte("Boot-out failed: 5: Input/output error"), exitError(t, 5)
		case len(args) > 0 && args[0] == "disable":
			return []byte("disable failed"), errors.New("exit status 1")
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although bootout failed")
	}
	for _, want := range []string{"could not be disabled", "may start automatically", "disable failed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "label was disabled") {
		t.Errorf("error %q claims the label was disabled although disable failed", err)
	}
}

// TestInstallDarwinBootstrapFailureRollsBackThePlist checks that a failed
// bootstrap removes a plist this run wrote.
func TestInstallDarwinBootstrapFailureRollsBackThePlist(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	opts.BootstrapTimeout = time.Nanosecond
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "Bootstrap failed") {
		t.Fatalf("Install error = %v, want the bootstrap failure", err)
	}
	wantCmds := []string{
		"launchctl print gui/501",
		"launchctl print gui/501/io.github.wangzw.peers",
		"launchctl bootout gui/501/io.github.wangzw.peers",
		"launchctl print gui/501/io.github.wangzw.peers",
		"launchctl enable gui/501/io.github.wangzw.peers",
		"launchctl bootstrap gui/501 /Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
	}
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	plist := filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist")
	if _, err := os.Stat(plist); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("plist was not rolled back: %v", err)
	}
}

// TestInstallDarwinBootstrapFailureReportsTheOutput checks that a bootstrap
// failure reports the command and its output.
func TestInstallDarwinBootstrapFailureReportsTheOutput(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	opts.BootstrapTimeout = time.Nanosecond
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded after a failed bootstrap")
	}
	for _, want := range []string{"Bootstrap failed: 5: Input/output error", "launchctl bootstrap"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

// TestInstallDarwinBootstrapFailureReportsTheOutputWhenRollbackFails checks that
// a failed rollback is added to the bootstrap error.
func TestInstallDarwinBootstrapFailureReportsTheOutputWhenRollbackFails(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	opts.BootstrapTimeout = time.Nanosecond
	plist := filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist")
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			_ = os.Remove(plist)
			if err := os.Mkdir(plist, 0o755); err != nil {
				t.Fatalf("creating %s: %v", plist, err)
			}
			if err := os.WriteFile(filepath.Join(plist, "keep"), []byte("x"), 0o644); err != nil {
				t.Fatalf("writing marker: %v", err)
			}
			return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded after a failed bootstrap")
	}
	for _, want := range []string{"Bootstrap failed", "could not be cleaned up", plist} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

// TestInstallDarwinSystem checks that a system installation writes the daemon
// plist, log directory and configuration in the system domain.
func TestInstallDarwinSystem(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	opts.Home = "/var/root"
	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print":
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

	plist := filepath.Join(opts.Root, "Library/LaunchDaemons/io.github.wangzw.peers.plist")
	want, err := LaunchDaemonPlist(opts.Exe)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustReadFile(t, plist); got != want {
		t.Errorf("plist content mismatch:\n got %q\nwant %q", got, want)
	}

	logDir := filepath.Join(opts.Root, "var/log/peers")
	if fi, err := os.Stat(logDir); err != nil || !fi.IsDir() {
		t.Errorf("log directory %s: %v", logDir, err)
	}
	assertMode(t, logDir, 0o750)

	configPath := filepath.Join(opts.Root, "etc/peers/config.yaml")
	if got := mustReadFile(t, configPath); got != string(config.Template(config.ModeSystem)) {
		t.Errorf("config content = %q, want the system template", got)
	}
	assertMode(t, configPath, 0o660)

	wantCmds := []string{
		"launchctl print system/io.github.wangzw.peers",
		"launchctl bootout system/io.github.wangzw.peers",
		"launchctl print system/io.github.wangzw.peers",
		"launchctl enable system/io.github.wangzw.peers",
		"launchctl bootstrap system /Library/LaunchDaemons/io.github.wangzw.peers.plist",
		"launchctl print system/io.github.wangzw.peers",
	}
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	if !slices.Equal(res.Commands, []string{
		"launchctl bootout system/io.github.wangzw.peers",
		"launchctl enable system/io.github.wangzw.peers",
		"launchctl bootstrap system /Library/LaunchDaemons/io.github.wangzw.peers.plist",
	}) {
		t.Errorf("Result.Commands = %q, want the bootout, enable and bootstrap", res.Commands)
	}
	if res.Domain != "system" {
		t.Errorf("Domain = %q, want system", res.Domain)
	}
}

// TestInstallRejectsForeignBroker checks that a Broker the service manager does
// not own is refused at each level while a service-managed one is replaced.
func TestInstallRejectsForeignBroker(t *testing.T) {
	t.Run("linux service-managed Broker is replaced", func(t *testing.T) {
		opts := baseOptions(t)
		const pid = 4242
		opts.Probe = func(string) (int, bool) { return pid, true }
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			if slices.Contains(args, "show") {
				return []byte(fmt.Sprintf("%d\n", pid)), nil
			}
			return nil, nil
		}
		opts.Ready = brokerReady(opts)

		res, err := Install(opts)
		if err != nil {
			t.Fatalf("Install: %v", err)
		}
		wantCmds := []string{
			"systemctl --user show --property MainPID --value peers.service",
			"systemctl --user daemon-reload",
			"systemctl --user enable peers.service",
			"systemctl --user restart peers.service",
			"systemctl --user show --property MainPID --value peers.service",
		}
		if !slices.Equal(cmds, wantCmds) {
			t.Errorf("commands = %q, want %q", cmds, wantCmds)
		}
		if res.UnitPath == "" {
			t.Error("UnitPath is empty")
		}
	})

	t.Run("linux service pid differs from the socket peer", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Probe = func(string) (int, bool) { return 4242, true }
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if slices.Contains(args, "show") {
				return []byte("9999\n"), nil
			}
			return nil, nil
		}

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "not started by the peers service") {
			t.Fatalf("Install error = %v, want the foreign-Broker rejection", err)
		}
		for _, want := range []string{"service pid 9999", "socket peer pid 4242", "stop it before installing"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not contain %q", err, want)
			}
		}
		assertNoEntries(t, opts.Root)
	})

	t.Run("linux unit not running", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Probe = func(string) (int, bool) { return 4242, true }
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if slices.Contains(args, "show") {
				return []byte("0\n"), nil
			}
			return nil, nil
		}

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "not started by the peers service") {
			t.Fatalf("Install error = %v, want the foreign-Broker rejection", err)
		}
		assertNoEntries(t, opts.Root)
	})

	t.Run("linux system pid differs", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		opts.EUID = 0
		opts.Probe = func(path string) (int, bool) {
			if path != "/run/peers/broker.sock" {
				t.Errorf("probe path = %q", path)
			}
			return 4242, true
		}
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if slices.Contains(args, "show") {
				return []byte("9999\n"), nil
			}
			return nil, nil
		}

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "system Broker") {
			t.Fatalf("Install error = %v, want the foreign system Broker rejection", err)
		}
	})

	t.Run("macOS service-managed Broker is replaced", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.EUID = 501
		opts.UID = 501
		opts.Home = "/Users/alice"
		const pid = 4242
		opts.Probe = func(string) (int, bool) { return pid, true }
		var cmds []string
		bootedOut := false
		started := false
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			switch {
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
				return []byte("com.apple.launchd\n"), nil
			case len(args) == 2 && args[0] == "print":
				if bootedOut && !started {
					return []byte("Could not find service"), exitError(t, 113)
				}
				return []byte(fmt.Sprintf("state = running\n\tpid = %d\n", pid)), nil
			case len(args) > 0 && args[0] == "bootout":
				bootedOut = true
				return nil, exitError(t, 3)
			case len(args) > 0 && args[0] == "bootstrap":
				started = true
			}
			return nil, nil
		}
		opts.Ready = brokerReady(opts)

		if _, err := Install(opts); err != nil {
			t.Fatalf("Install: %v", err)
		}
		wantCmds := []string{
			"launchctl print gui/501",
			"launchctl print gui/501/io.github.wangzw.peers",
			"launchctl print gui/501/io.github.wangzw.peers",
			"launchctl bootout gui/501/io.github.wangzw.peers",
			"launchctl print gui/501/io.github.wangzw.peers",
			"launchctl enable gui/501/io.github.wangzw.peers",
			"launchctl bootstrap gui/501 /Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
			"launchctl print gui/501/io.github.wangzw.peers",
		}
		if !slices.Equal(cmds, wantCmds) {
			t.Errorf("commands = %q, want %q", cmds, wantCmds)
		}
	})

	t.Run("macOS service pid differs", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.EUID = 501
		opts.UID = 501
		opts.Home = "/Users/alice"
		opts.Probe = func(string) (int, bool) { return 4242, true }
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if len(args) == 2 && args[1] == "gui/501/io.github.wangzw.peers" {
				return []byte("state = running\n\tpid = 9999\n"), nil
			}
			return nil, nil
		}

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "not started by the peers service") {
			t.Fatalf("Install error = %v, want the foreign-Broker rejection", err)
		}
		for _, want := range []string{"service pid 9999", "socket peer pid 4242"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not contain %q", err, want)
			}
		}
	})

	t.Run("macOS unit not loaded but the socket answers", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.EUID = 501
		opts.UID = 501
		opts.Home = "/Users/alice"
		opts.Probe = func(string) (int, bool) { return 4242, true }
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if len(args) == 2 && args[1] == "gui/501/io.github.wangzw.peers" {
				return []byte("Could not find service"), exitError(t, 113)
			}
			return nil, nil
		}

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "not started by the peers service") {
			t.Fatalf("Install error = %v, want the foreign-Broker rejection", err)
		}
		if !strings.Contains(err.Error(), "service pid 0") {
			t.Errorf("error %q does not name the missing service pid", err)
		}
	})

	t.Run("peer pid unknown", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Probe = func(string) (int, bool) { return 0, true }
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if slices.Contains(args, "show") {
				return []byte("4242\n"), nil
			}
			return nil, nil
		}

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "not started by the peers service") {
			t.Fatalf("Install error = %v, want the foreign-Broker rejection", err)
		}
		if !strings.Contains(err.Error(), "socket peer pid 0") {
			t.Errorf("error %q does not name the unknown peer pid", err)
		}
	})
}

// TestInstallRejectsAnAnsweringForeignBrokerAtReady checks that a foreign Broker
// answering after the start fails the readiness wait.
func TestInstallRejectsAnAnsweringForeignBrokerAtReady(t *testing.T) {
	opts := baseOptions(t)
	probes := 0
	opts.Probe = func(string) (int, bool) {
		probes++
		if probes == 1 {
			return 0, false
		}
		return 6666, true
	}
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "show") {
			return []byte("9999\n"), nil
		}
		return nil, nil
	}
	opts.Ready = brokerReady(opts)
	opts.ReadyTimeout = 30 * time.Millisecond

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while a foreign Broker answered on the socket")
	}
	for _, want := range []string{"not the service's process", "socket peer pid 6666", "journalctl --user -u peers.service"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

// TestInstallWaitsUntilTheServiceOwnsTheSocket checks that the readiness wait
// retries until the socket peer is the service's process.
func TestInstallWaitsUntilTheServiceOwnsTheSocket(t *testing.T) {
	opts := baseOptions(t)
	probes := 0
	opts.Probe = func(string) (int, bool) {
		probes++
		if probes <= 3 {
			return 0, false
		}
		return 4242, true
	}
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Ready = brokerReady(opts)
	opts.ReadyTimeout = time.Second

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if probes < 4 {
		t.Errorf("probe calls = %d, want the readiness loop to retry", probes)
	}
}

// TestInstallWaitsForTheBroker checks that a readiness timeout names the level's
// service log.
func TestInstallWaitsForTheBroker(t *testing.T) {
	t.Run("linux user", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		started := false
		opts.Run = recordCommandsUntil(&cmds, &started, "restart")
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 30 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		for _, want := range []string{
			"within 1 second",
			"check the service log: journalctl --user -u peers.service",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not contain %q", err, want)
			}
		}
		if !slices.Contains(cmds, "systemctl --user restart peers.service") {
			t.Errorf("commands = %q, want the restart", cmds)
		}
	})

	t.Run("darwin system", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.Level = LevelSystem
		opts.EUID = 0
		opts.UID = 0
		opts.Home = "/var/root"
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 30 * time.Millisecond
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if len(args) == 2 && args[0] == "print" {
				return []byte("Could not find service"), exitError(t, 113)
			}
			if len(args) > 0 && args[0] == "bootout" {
				return nil, exitError(t, 3)
			}
			return nil, nil
		}

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		if !strings.Contains(err.Error(), "/var/log/peers/broker.log") {
			t.Errorf("error %q does not name the system log", err)
		}
	})

	t.Run("linux system", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		opts.EUID = 0
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 30 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		if !strings.Contains(err.Error(), "journalctl -u peers.service") {
			t.Errorf("error %q does not name the system service log", err)
		}
	})

	t.Run("darwin user", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.EUID = 501
		opts.UID = 501
		opts.Home = "/Users/alice"
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 30 * time.Millisecond
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if len(args) == 2 && args[0] == "print" && args[1] == "gui/501" {
				return []byte("com.apple.launchd\n"), nil
			}
			if len(args) == 2 && args[0] == "print" {
				return []byte("Could not find service"), exitError(t, 113)
			}
			if len(args) > 0 && args[0] == "bootout" {
				return nil, exitError(t, 3)
			}
			return nil, nil
		}

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		if !strings.Contains(err.Error(), "/Users/alice/Library/Logs/peers/broker.log") {
			t.Errorf("error %q does not name the user log", err)
		}
	})
}

func writeListenConfig(t *testing.T, opts Options, addr string) {
	t.Helper()
	path := rooted(opts, configFilePath(opts))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	body := "broker:\n  listen: \"" + addr + "\"\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func commandIndex(cmds []string, want string) int {
	return slices.Index(cmds, want)
}

func commandCount(cmds []string, want string) int {
	count := 0
	for _, cmd := range cmds {
		if cmd == want {
			count++
		}
	}
	return count
}

// TestInstallRefusesAnOccupiedListenAddress checks that an address held by
// another process fails before any systemctl change and leaves no unit file.
func TestInstallRefusesAnOccupiedListenAddress(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()

	opts := baseOptions(t)
	writeListenConfig(t, opts, addr)
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 0, false }
	opts.ListenProbe = config.ProbeListen
	opts.ReadyTimeout = 20 * time.Millisecond

	_, err = Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while broker.listen was held by another process")
	}
	for _, want := range []string{addr, "already in use", "/home/alice/.peers/config.yaml", "broker.listen"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if !strings.Contains(err.Error(), "leave it empty") {
		t.Errorf("error %q does not suggest an empty broker.listen", err)
	}
	for _, verb := range []string{"stop", "disable", "enable", "restart"} {
		if cmd := "systemctl --user " + verb + " " + UnitName; slices.Contains(cmds, cmd) {
			t.Errorf("commands = %q, want no %q before the listen precheck passes", cmds, cmd)
		}
	}
	unit := rooted(opts, "/home/alice/.config/systemd/user/"+UnitName)
	if _, statErr := os.Stat(unit); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("unit file %s exists after the precheck failed: %v", unit, statErr)
	}
}

// TestInstallDarwinLeavesNoAutostartServiceAfterAPrecheckFailure checks that a
// failed macOS precheck writes no plist and makes no launchd state change.
func TestInstallDarwinLeavesNoAutostartServiceAfterAPrecheckFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()

	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	writeListenConfig(t, opts, addr)
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501/"+Label:
			return []byte("Could not find service"), exitError(t, 113)
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 0, false }
	opts.ListenProbe = config.ProbeListen

	_, err = Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while broker.listen was held by another process")
	}
	plist := rooted(opts, "/Users/alice/Library/LaunchAgents/"+Label+".plist")
	if _, statErr := os.Stat(plist); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("plist %s exists after the precheck failed: %v", plist, statErr)
	}
	for _, cmd := range cmds {
		if strings.Contains(cmd, "bootstrap") || strings.Contains(cmd, "bootout") {
			t.Errorf("commands = %q, want no launchd state change after the precheck failed", cmds)
		}
	}
}

// TestInstallDisablesTheServiceWhenThePrecheckStopFails checks that a failed
// precheck stop still disables the service and gives the recovery command.
func TestInstallDisablesTheServiceWhenThePrecheckStopFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()

	opts := baseOptions(t)
	writeListenConfig(t, opts, addr)
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case slices.Contains(args, "show"):
			return []byte("4242\n"), nil
		case slices.Contains(args, "stop"):
			return []byte("Job for peers.service failed"), errors.New("exit status 1")
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, true }
	opts.ListenProbe = config.ProbeListen

	_, err = Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although the service holding broker.listen could not be stopped")
	}
	for _, want := range []string{
		"cannot stop the existing service",
		"will not start automatically",
		"systemctl --user enable --now " + UnitName,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if got := commandCount(cmds, "systemctl --user disable --now "+UnitName); got != 1 {
		t.Errorf("disable commands = %d, want 1 in %q", got, cmds)
	}
}

// TestInstallRefusesAnExternalOccupantWithoutStoppingTheService checks that an
// address held by another process is refused without touching the running
// service.
func TestInstallRefusesAnExternalOccupantWithoutStoppingTheService(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()

	opts := baseOptions(t)
	writeListenConfig(t, opts, addr)
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 0, false }
	opts.ListenProbe = config.ProbeListen

	_, err = Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while an external process held broker.listen")
	}
	if !strings.Contains(err.Error(), "already in use") {
		t.Errorf("error %q does not say the address is already in use", err)
	}
	for _, cmd := range cmds {
		for _, verb := range []string{"stop", "disable", "enable", "restart", "bootout"} {
			if strings.Contains(cmd, " "+verb+" ") || strings.HasSuffix(cmd, " "+verb) {
				t.Errorf("commands = %q, want no %q while the occupant is not this service", cmds, cmd)
			}
		}
	}
}

// TestListenErrorReportsTheOccupant checks that an address in use is reported
// with the pid and executable from a stand-in /proc tree.
func TestListenErrorReportsTheOccupant(t *testing.T) {
	procRoot := t.TempDir()
	var table strings.Builder
	table.WriteString("  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n")
	table.WriteString("   0: 0100007F:4423 0100007F:9999 01 00000000:00000000 00:00000000 00000000  1000        0 111111 1\n")
	table.WriteString("   1: 0100007F:4423 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 424242 1\n")
	writeProcFile(t, procRoot, "net/tcp", table.String())
	writeProcFile(t, procRoot, "net/tcp6", "")

	fdDir := filepath.Join(procRoot, "1234", "fd")
	if err := os.MkdirAll(fdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("socket:[424242]", filepath.Join(fdDir, "3")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/usr/local/bin/agent-peer", filepath.Join(procRoot, "1234", "exe")); err != nil {
		t.Fatal(err)
	}

	opts := baseOptions(t)
	opts.ProcRoot = procRoot
	err := listenError(opts, "/etc/peers/config.yaml", "127.0.0.1:17443", syscall.EADDRINUSE)
	for _, want := range []string{
		`already in use by "/usr/local/bin/agent-peer" (pid 1234)`,
		"127.0.0.1:17443",
		"/etc/peers/config.yaml",
		"broker.listen",
		"leave it empty",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

// TestListenErrorFallsBackWithoutAnOccupant checks that an unidentifiable
// occupant still gets the plain address-in-use message.
func TestListenErrorFallsBackWithoutAnOccupant(t *testing.T) {
	opts := baseOptions(t)
	opts.ProcRoot = t.TempDir()
	err := listenError(opts, "/etc/peers/config.yaml", "127.0.0.1:17443", syscall.EADDRINUSE)
	if err == nil {
		t.Fatal("listenError returned nil for an address in use")
	}
	for _, want := range []string{"already in use", "127.0.0.1:17443", "/etc/peers/config.yaml", "broker.listen"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	for _, unwanted := range []string{"(pid", " by "} {
		if strings.Contains(err.Error(), unwanted) {
			t.Errorf("error %q names an occupant although none was found", err)
		}
	}
}

// TestListenErrorQuotesTheOccupantPath checks that the occupant path is quoted
// and the kernel's deleted mark stays outside the quotes.
func TestListenErrorQuotesTheOccupantPath(t *testing.T) {
	procRoot := t.TempDir()
	writeProcListener(t, procRoot, "tcp", "0100007F", 17443, 1234, "424242", "/usr/local/bin/agent-peer (deleted)")

	opts := baseOptions(t)
	opts.ProcRoot = procRoot
	err := listenError(opts, "/etc/peers/config.yaml", "127.0.0.1:17443", syscall.EADDRINUSE)
	want := `already in use by "/usr/local/bin/agent-peer" (deleted) (pid 1234)`
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %v, want it to contain %q", err, want)
	}
}

// TestOccupantFromProcFindsTCP6Listener checks that a tcp6 listener is matched
// by its address, not only by its port.
func TestOccupantFromProcFindsTCP6Listener(t *testing.T) {
	const wildcard = "00000000000000000000000000000000"      // ::
	const documentation = "b80d0120000000000000000001000000" // 2001:db8::1
	cases := []struct {
		name    string
		listen  string
		want    net.IP
		matches bool
	}{
		{name: "wildcard holds the specific address", listen: wildcard, want: net.ParseIP("::1"), matches: true},
		{name: "another specific address does not", listen: documentation, want: net.ParseIP("::1"), matches: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			procRoot := t.TempDir()
			writeProcListener(t, procRoot, "tcp6", tc.listen, 17443, 4321, "515151", "/opt/peers/bin/peers")
			got := occupantFromProc(procRoot, tc.want, 17443)
			if tc.matches != (len(got) == 1) {
				t.Fatalf("occupantFromProc = %+v, want matched=%v", got, tc.matches)
			}
			if tc.matches && (got[0].pid != 4321 || got[0].path != "/opt/peers/bin/peers") {
				t.Fatalf("occupantFromProc = %+v, want pid 4321 at /opt/peers/bin/peers", got)
			}
		})
	}
}

// TestOccupantFromProcMatchesListenAddress checks that specific and wildcard
// listeners conflict as the address rules say.
func TestOccupantFromProcMatchesListenAddress(t *testing.T) {
	cases := []struct {
		name    string
		table   string
		local   string
		want    net.IP
		matches bool
	}{
		{name: "wildcard listener holds the specific address", table: "tcp", local: "00000000", want: net.ParseIP("127.0.0.1"), matches: true},
		{name: "another specific address does not", table: "tcp", local: "0200007F", want: net.ParseIP("127.0.0.1"), matches: false},
		{name: "a wildcard request matches a specific listener", table: "tcp", local: "0100007F", want: nil, matches: true},
		{name: "a wildcard IPv4 request matches an IPv6 listener", table: "tcp6", local: "00000000000000000000000001000000", want: net.ParseIP("0.0.0.0"), matches: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			procRoot := t.TempDir()
			writeProcListener(t, procRoot, tc.table, tc.local, 17443, 1234, "424242", "/usr/local/bin/peers")
			got := occupantFromProc(procRoot, tc.want, 17443)
			if tc.matches != (len(got) == 1) {
				t.Fatalf("occupantFromProc = %+v, want matched=%v", got, tc.matches)
			}
		})
	}
}

// TestOccupantFromProcSkipsUnreadableDescriptors checks that an unreadable fd
// directory does not hide another process holding the socket.
func TestOccupantFromProcSkipsUnreadableDescriptors(t *testing.T) {
	procRoot := t.TempDir()
	const header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
	line := "   0: 0100007F:4423 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 424242 1\n"
	writeProcFile(t, procRoot, "net/tcp", header+line)
	writeProcFile(t, procRoot, "net/tcp6", header)
	if err := os.MkdirAll(filepath.Join(procRoot, "1234"), 0o755); err != nil {
		t.Fatal(err)
	}
	fdDir := filepath.Join(procRoot, "5678", "fd")
	if err := os.MkdirAll(fdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("socket:[424242]", filepath.Join(fdDir, "3")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/usr/local/bin/peers", filepath.Join(procRoot, "5678", "exe")); err != nil {
		t.Fatal(err)
	}

	got := occupantFromProc(procRoot, net.ParseIP("127.0.0.1"), 17443)
	if len(got) != 1 || got[0].pid != 5678 || got[0].path != "/usr/local/bin/peers" {
		t.Fatalf("occupantFromProc = %+v, want the readable process 5678 at /usr/local/bin/peers", got)
	}
}

// TestOccupantFromProcReportsEveryOccupant checks that every holder of the
// socket is reported in pid order.
func TestOccupantFromProcReportsEveryOccupant(t *testing.T) {
	procRoot := t.TempDir()
	const header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
	line := "   0: 0100007F:4423 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 424242 1\n"
	writeProcFile(t, procRoot, "net/tcp", header+line)
	writeProcFile(t, procRoot, "net/tcp6", header)
	for _, holder := range []struct {
		pid string
		exe string
	}{
		{"5678", "/usr/local/bin/peers"},
		{"1234", "/opt/old/bin/agent-peer"},
	} {
		fdDir := filepath.Join(procRoot, holder.pid, "fd")
		if err := os.MkdirAll(fdDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("socket:[424242]", filepath.Join(fdDir, "3")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(holder.exe, filepath.Join(procRoot, holder.pid, "exe")); err != nil {
			t.Fatal(err)
		}
	}

	got := occupantFromProc(procRoot, net.ParseIP("127.0.0.1"), 17443)
	want := []listenOccupant{
		{pid: 1234, path: "/opt/old/bin/agent-peer"},
		{pid: 5678, path: "/usr/local/bin/peers"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("occupantFromProc = %+v, want every holder in pid order %+v", got, want)
	}
	if desc := describeOccupants(got); desc != ` by "/opt/old/bin/agent-peer" (pid 1234) and "/usr/local/bin/peers" (pid 5678)` {
		t.Errorf("description = %q, want both holders joined without an Oxford comma", desc)
	}
}

// TestJoinAnd checks that the user-facing list join uses no Oxford comma.
func TestJoinAnd(t *testing.T) {
	cases := []struct {
		in   []string
		want string
	}{
		{[]string{"a"}, "a"},
		{[]string{"a", "b"}, "a and b"},
		{[]string{"a", "b", "c"}, "a, b and c"},
	}
	for _, tc := range cases {
		if got := joinAnd(tc.in); got != tc.want {
			t.Errorf("joinAnd(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestLsofPID checks that lsof's pid column is read in order without duplicates.
func TestLsofPID(t *testing.T) {
	out := "COMMAND  PID USER   FD   TYPE             DEVICE SIZE/OFF NODE NAME\n" +
		"peers   4321 alice  5u  IPv4 0x1234567890abcdef      0t0  TCP *:17443 (LISTEN)\n" +
		"peers   8765 bob    6u  IPv4 0x1234567890abcdef      0t0  TCP *:17443 (LISTEN)\n" +
		"peers   4321 alice  7u  IPv6 0x1234567890abcdef      0t0  TCP *:17443 (LISTEN)\n"
	if pids := lsofPID(out); !slices.Equal(pids, []int{4321, 8765}) {
		t.Fatalf("lsofPID = %v, want [4321 8765]", pids)
	}
}

// TestLsofTextPath checks the executable path parsed from lsof field output.
func TestLsofTextPath(t *testing.T) {
	cases := []struct {
		name string
		out  string
		want string
	}{
		{"executable", "p4321\nf7\nn/usr/local/bin/peers\n", "/usr/local/bin/peers"},
		{"no executable", "p4321\nf7\n", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := lsofTextPath(tc.out); got != tc.want {
				t.Errorf("lsofTextPath = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestOccupantFromLsofParsesExecutablePath checks that the macOS lookup uses the
// absolute lsof path and reads the executable from its field output.
func TestOccupantFromLsofParsesExecutablePath(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	var calls [][]string
	opts.RunOutput = func(name string, args ...string) ([]byte, error) {
		calls = append(calls, append([]string{name}, args...))
		if len(args) > 0 && args[0] == "-nP" {
			return []byte("COMMAND  PID USER   FD   TYPE             DEVICE SIZE/OFF NODE NAME\n" +
				"peers   4321 alice  5u  IPv4 0x1234567890abcdef      0t0  TCP *:17443 (LISTEN)\n"), nil
		}
		return []byte("p4321\nf7\nn/usr/local/bin/peers\n"), nil
	}

	got := findListenOccupant(opts, "127.0.0.1:17443")
	if len(got) != 1 || got[0].pid != 4321 || got[0].path != "/usr/local/bin/peers" {
		t.Fatalf("findListenOccupant = %+v, want pid 4321 at /usr/local/bin/peers", got)
	}
	if len(calls) != 2 {
		t.Fatalf("commands = %v, want two lsof runs", calls)
	}
	for _, call := range calls {
		if call[0] != "/usr/sbin/lsof" {
			t.Errorf("command = %q, want the absolute lsof path", call[0])
		}
	}
	wantArgs := []string{"-a", "-p", "4321", "-d", "txt", "-Fn"}
	if !slices.Equal(calls[1][1:], wantArgs) {
		t.Errorf("second lsof args = %v, want %v", calls[1][1:], wantArgs)
	}
}

// TestOccupantFromLsofFallsBackWithoutTheExecutable checks that a failed
// executable lookup still reports the pid.
func TestOccupantFromLsofFallsBackWithoutTheExecutable(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.RunOutput = func(_ string, args ...string) ([]byte, error) {
		if len(args) > 0 && args[0] == "-nP" {
			return []byte("COMMAND  PID USER   FD   TYPE             DEVICE SIZE/OFF NODE NAME\n" +
				"peers   4321 alice  5u  IPv4 0x1234567890abcdef      0t0  TCP *:17443 (LISTEN)\n"), nil
		}
		return nil, errors.New("lsof failed")
	}

	got := findListenOccupant(opts, "127.0.0.1:17443")
	if len(got) != 1 || got[0].pid != 4321 || got[0].path != "" {
		t.Fatalf("findListenOccupant = %+v, want pid 4321 without a path", got)
	}
	if desc := describeOccupants(got); desc != " by the process with pid 4321" {
		t.Errorf("description = %q, want the pid without a path", desc)
	}
}

// TestOccupantFromLsofReportsEveryListener checks that every pid lsof lists is
// reported with its executable.
func TestOccupantFromLsofReportsEveryListener(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.RunOutput = func(_ string, args ...string) ([]byte, error) {
		if len(args) > 0 && args[0] == "-nP" {
			return []byte("COMMAND  PID USER   FD   TYPE             DEVICE SIZE/OFF NODE NAME\n" +
				"peers   4321 alice  5u  IPv4 0x1234567890abcdef      0t0  TCP *:17443 (LISTEN)\n" +
				"old     8765 bob    6u  IPv4 0x1234567890abcdef      0t0  TCP *:17443 (LISTEN)\n"), nil
		}
		for i, arg := range args {
			if arg != "-p" || i+1 >= len(args) {
				continue
			}
			switch args[i+1] {
			case "4321":
				return []byte("p4321\nf7\nn/usr/local/bin/peers\n"), nil
			case "8765":
				return []byte("p8765\nf7\nn/opt/old/bin/agent-peer\n"), nil
			}
		}
		return nil, errors.New("unexpected lsof call")
	}

	got := findListenOccupant(opts, "127.0.0.1:17443")
	want := []listenOccupant{
		{pid: 4321, path: "/usr/local/bin/peers"},
		{pid: 8765, path: "/opt/old/bin/agent-peer"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("findListenOccupant = %+v, want every listener %+v", got, want)
	}
}

// TestHumanDuration checks that timeouts render as whole seconds with any part
// of a second rounded up.
func TestHumanDuration(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want string
	}{
		{20 * time.Millisecond, "1 second"},
		{time.Second, "1 second"},
		{1500 * time.Millisecond, "2 seconds"},
		{20 * time.Second, "20 seconds"},
	}
	for _, tc := range cases {
		if got := humanDuration(tc.d); got != tc.want {
			t.Errorf("humanDuration(%v) = %q, want %q", tc.d, got, tc.want)
		}
	}
}

func writeProcListener(t *testing.T, procRoot, table, localHex string, port, pid int, inode, exe string) {
	t.Helper()
	const header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
	line := fmt.Sprintf("   0: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 %s 1\n", localHex, port, inode)
	writeProcFile(t, procRoot, "net/"+table, header+line)
	other := "tcp6"
	if table == "tcp6" {
		other = "tcp"
	}
	writeProcFile(t, procRoot, "net/"+other, header)
	fdDir := filepath.Join(procRoot, strconv.Itoa(pid), "fd")
	if err := os.MkdirAll(fdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("socket:["+inode+"]", filepath.Join(fdDir, "3")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(exe, filepath.Join(procRoot, strconv.Itoa(pid), "exe")); err != nil {
		t.Fatal(err)
	}
}

func writeProcFile(t *testing.T, procRoot, name, content string) {
	t.Helper()
	path := filepath.Join(procRoot, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestInstallReinstallsOverItsOwnRunningService checks that a reinstall stops
// its own service before the listen precheck and enables it afterwards.
func TestInstallReinstallsOverItsOwnRunningService(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()

	opts := baseOptions(t)
	writeListenConfig(t, opts, addr)
	var cmds []string
	held := true
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case slices.Contains(args, "stop"):
			if held {
				_ = ln.Close()
				held = false
			}
		case slices.Contains(args, "show"):
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, true }
	opts.ListenProbe = config.ProbeListen
	opts.Ready = brokerReady(opts)

	if _, err := Install(opts); err != nil {
		t.Fatalf("reinstall over a running service: %v", err)
	}
	stop := commandIndex(cmds, "systemctl --user stop "+UnitName)
	if stop < 0 {
		t.Fatalf("commands = %q, want the running service stopped before the listen precheck", cmds)
	}
	if enable := commandIndex(cmds, "systemctl --user enable "+UnitName); enable >= 0 && stop > enable {
		t.Errorf("commands = %q, want stop before enable", cmds)
	}
	if held {
		t.Error("the occupying listener was not stopped")
	}
}

// TestInstallDarwinReinstallWaitsForTheOldServiceToExit checks that a reinstall
// waits for its own Broker to release broker.listen after launchd unloads the
// job.
func TestInstallDarwinReinstallWaitsForTheOldServiceToExit(t *testing.T) {
	opts := darwinUserReinstall(t)
	writeListenConfig(t, opts, "127.0.0.1:17448")
	// The stop budget must outlast the release delay, so a loaded runner cannot
	// let the budget expire first.
	const releaseDelay = 1500 * time.Millisecond
	opts.StopTimeout = releaseDelay + processExitWait

	var cmds []string
	var bootedOut time.Time
	held := true
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			switch {
			case started:
				return []byte("state = running\n\tpid = 5252\n"), nil
			case bootedOut.IsZero():
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			if bootedOut.IsZero() {
				bootedOut = time.Now()
			}
		case len(args) > 0 && args[0] == "bootstrap":
			started = true
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) {
		if started {
			return 5252, true
		}
		return 4242, true
	}
	opts.ListenProbe = func(addr string) error {
		if held && !bootedOut.IsZero() && time.Since(bootedOut) >= releaseDelay {
			held = false
		}
		if held {
			return fmt.Errorf("cannot bind %q: %w", addr, syscall.EADDRINUSE)
		}
		return nil
	}
	opts.Ready = brokerReady(opts)

	if _, err := Install(opts); err != nil {
		t.Fatalf("reinstall after the old Broker needed 1.5s to release the address: %v", err)
	}
	if bootedOut.IsZero() {
		t.Fatalf("commands = %q, want the reinstall to boot out the running service", cmds)
	}
	if got := countCommandBefore(cmds, darwinBootoutCmd, darwinBootstrapCmd); got != 1 {
		t.Errorf("bootout calls before the bootstrap = %d, want 1; commands = %q", got, cmds)
	}
	if held {
		t.Error("the reinstall did not wait for the old Broker to release broker.listen")
	}
}

// TestInstallReportsAStoppedServiceWhenTheAddressStaysBusy checks that a stopped
// service whose address stays busy is reported with the recovery command and
// disabled.
func TestInstallReportsAStoppedServiceWhenTheAddressStaysBusy(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()

	opts := baseOptions(t)
	writeListenConfig(t, opts, addr)
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, true }
	opts.ListenProbe = config.ProbeListen
	opts.StopTimeout = 30 * time.Millisecond

	_, err = Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while broker.listen stayed occupied")
	}
	for _, want := range []string{
		"already in use",
		"the existing service was stopped",
		"systemctl --user enable --now peers.service",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if cmd := "systemctl --user disable --now " + UnitName; !slices.Contains(cmds, cmd) {
		t.Errorf("commands = %q, want %q so the stopped service does not start at boot", cmds, cmd)
	}
}

// TestInstallReportsTheStartupFailureOnTimeout checks that a readiness timeout
// carries the last startup_failed record from the log.
func TestInstallReportsTheStartupFailureOnTimeout(t *testing.T) {
	const reason = "listen tcp :17443: bind: address already in use"
	fakeRun := func(name string, args ...string) ([]byte, error) {
		switch {
		case name == "journalctl":
			return []byte(fmt.Sprintf("{\"time\":%q,\"event\":\"startup_failed\",\"error\":%q}\n", time.Now().UTC().Format(time.RFC3339Nano), reason)), nil
		case slices.Contains(args, "show"):
			return []byte("4242\n"), nil
		}
		return nil, nil
	}

	t.Run("linux user", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Run = fakeRun
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		if !strings.Contains(err.Error(), reason) {
			t.Errorf("error %q does not carry the last startup_failed reason %q", err, reason)
		}
	})

	t.Run("darwin user log file", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.EUID = 501
		opts.UID = 501
		opts.Home = "/Users/alice"
		logPath := filepath.Join(opts.Root, "Users/alice/Library/Logs/peers/broker.log")
		if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
			t.Fatal(err)
		}
		opts.Run = func(name string, args ...string) ([]byte, error) {
			switch {
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
				return []byte("com.apple.launchd\n"), nil
			case len(args) == 2 && args[0] == "print":
				return []byte("Could not find service"), exitError(t, 113)
			case len(args) > 0 && args[0] == "bootout":
				return nil, exitError(t, 3)
			case len(args) > 0 && args[0] == "bootstrap":
				now := time.Now().UTC().Format(time.RFC3339Nano)
				line := fmt.Sprintf("{\"time\":%q,\"event\":\"broker_started\"}\n{\"time\":%q,\"event\":\"startup_failed\",\"error\":%q}\n", now, now, reason)
				if err := os.WriteFile(logPath, []byte(line), 0o600); err != nil {
					t.Fatalf("writing %s: %v", logPath, err)
				}
			}
			return nil, nil
		}
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("Install error = %v, want the readiness failure with %q", err, reason)
		}
	})
}

// TestInstallIgnoresStartupFailuresBeforeTheInstallStarted checks that records
// written before this installation began are not reported.
func TestInstallIgnoresStartupFailuresBeforeTheInstallStarted(t *testing.T) {
	const oldReason = "listen tcp :17443: bind: address already in use (earlier run)"
	old := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)

	t.Run("linux user", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			switch {
			case name == "journalctl":
				if !slices.Contains(args, "--since") {
					t.Errorf("journalctl arguments = %q, want a --since bound", args)
				}
				return []byte(fmt.Sprintf("{\"time\":%q,\"event\":\"startup_failed\",\"error\":%q}\n", old, oldReason)), nil
			case slices.Contains(args, "show"):
				return []byte("4242\n"), nil
			}
			return nil, nil
		}
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		if strings.Contains(err.Error(), oldReason) {
			t.Errorf("error %q carries a startup_failed record from before the install", err)
		}
	})

	t.Run("darwin user log file", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.EUID = 501
		opts.UID = 501
		opts.Home = "/Users/alice"
		logPath := filepath.Join(opts.Root, "Users/alice/Library/Logs/peers/broker.log")
		if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
			t.Fatal(err)
		}
		line := fmt.Sprintf("{\"time\":%q,\"event\":\"startup_failed\",\"error\":%q}\n", old, oldReason)
		if err := os.WriteFile(logPath, []byte(line), 0o600); err != nil {
			t.Fatal(err)
		}
		opts.Run = func(name string, args ...string) ([]byte, error) {
			switch {
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
				return []byte("com.apple.launchd\n"), nil
			case len(args) == 2 && args[0] == "print":
				return []byte("Could not find service"), exitError(t, 113)
			case len(args) > 0 && args[0] == "bootout":
				return nil, exitError(t, 3)
			}
			return nil, nil
		}
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		if strings.Contains(err.Error(), oldReason) {
			t.Errorf("error %q carries a startup_failed record from before the install", err)
		}
	})
}

// TestInstallDisablesAfterAReadinessFailure checks that a readiness failure
// disables the service and keeps the unit and configuration file.
func TestInstallDisablesAfterAReadinessFailure(t *testing.T) {
	t.Run("linux user", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			if slices.Contains(args, "show") {
				return []byte("4242\n"), nil
			}
			return nil, nil
		}
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		for _, want := range []string{"stopped and disabled", "run peers service install again"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not contain %q", err, want)
			}
		}
		if cmd := "systemctl --user disable --now " + UnitName; !slices.Contains(cmds, cmd) {
			t.Errorf("commands = %q, want %q after the readiness failure", cmds, cmd)
		}
		unit := rooted(opts, "/home/alice/.config/systemd/user/"+UnitName)
		if _, statErr := os.Stat(unit); statErr != nil {
			t.Errorf("unit file was not kept after the failure: %v", statErr)
		}
		configPath := rooted(opts, configFilePath(opts))
		if _, statErr := os.Stat(configPath); statErr != nil {
			t.Errorf("configuration file was not kept after the failure: %v", statErr)
		}
	})

	t.Run("darwin user", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.EUID = 501
		opts.UID = 501
		opts.Home = "/Users/alice"
		bootouts := 0
		disables := 0
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			switch {
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
				return []byte("com.apple.launchd\n"), nil
			case len(args) == 2 && args[0] == "print":
				return []byte("Could not find service"), exitError(t, 113)
			case len(args) > 0 && args[0] == "bootout":
				bootouts++
				return nil, exitError(t, 3)
			case len(args) > 0 && args[0] == "disable":
				disables++
			}
			return nil, nil
		}
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "stopped and disabled") {
			t.Fatalf("Install error = %v, want the readiness failure with the disabled note", err)
		}
		bootstrapIndex := slices.Index(cmds, darwinBootstrapCmd)
		if bootstrapIndex < 0 {
			t.Fatalf("commands = %q, want the replacement bootstrap", cmds)
		}
		if got := countCommand(cmds[:bootstrapIndex], darwinBootoutCmd); got != 1 {
			t.Errorf("bootout calls before the bootstrap = %d, want 1; commands = %q", got, cmds)
		}
		if bootouts != 2 {
			t.Errorf("bootout calls = %d, want one before the start and one after the failure; commands = %q", bootouts, cmds)
		}
		if disables != 1 {
			t.Errorf("launchctl disable calls = %d, want 1 after the failure", disables)
		}
		cleanup := cmds[bootstrapIndex+1:]
		bootoutRel := slices.Index(cleanup, darwinBootoutCmd)
		disableRel := slices.Index(cleanup, darwinDisableCmd)
		if bootoutRel < 0 || disableRel < 0 || bootoutRel > disableRel {
			t.Errorf("commands = %q, want the failure cleanup to boot out and then disable", cmds)
		}
		plist := rooted(opts, "/Users/alice/Library/LaunchAgents/"+Label+".plist")
		if _, statErr := os.Stat(plist); statErr != nil {
			t.Errorf("plist was not kept after the failure: %v", statErr)
		}
	})
}

// TestInstallReportsACleanupFailure checks that a failing disable is reported as
// a service that may start automatically.
func TestInstallReportsACleanupFailure(t *testing.T) {
	opts := baseOptions(t)
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case slices.Contains(args, "show"):
			return []byte("4242\n"), nil
		case slices.Contains(args, "disable"):
			return []byte("disable failed"), errors.New("exit status 1")
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 0, false }
	opts.ReadyTimeout = 20 * time.Millisecond

	_, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
		t.Fatalf("Install error = %v, want the readiness timeout", err)
	}
	for _, want := range []string{"could not be disabled", "may start automatically", "disable failed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

// TestInstallReportsANonAddressInUseProbeError checks that a bind failure that is
// not an occupied address names the failure and touches no service.
func TestInstallReportsANonAddressInUseProbeError(t *testing.T) {
	opts := baseOptions(t)
	writeListenConfig(t, opts, "127.0.0.1:17448")
	opts.ListenProbe = func(string) error { return errors.New("permission denied") }
	opts.Probe = func(string) (int, bool) { return 0, false }
	var cmds []string
	opts.Run = recordCommands(&cmds)

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although broker.listen could not be bound")
	}
	for _, want := range []string{
		"cannot bind broker.listen",
		"permission denied",
		"change broker.listen to another port",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if len(cmds) != 0 {
		t.Errorf("commands = %q, want none after a non-conflict bind failure", cmds)
	}
}

// TestInstallOverwritesUnit checks that an existing unit file is replaced.
func TestInstallOverwritesUnit(t *testing.T) {
	opts := baseOptions(t)
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)
	path := filepath.Join(opts.Root, "home/alice/.config/systemd/user/peers.service")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("stale unit"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	want, err := SystemdUserUnit(opts.Exe)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustReadFile(t, path); got != want {
		t.Errorf("stale unit was not replaced: %q", got)
	}
}

// TestInstallReportsDegradedAfterReady checks that a degraded answer leaves the
// service running, returns *DegradedError and fills the Result.
func TestInstallReportsDegradedAfterReady(t *testing.T) {
	cases := []struct {
		name  string
		state DegradedState
	}{
		{
			name: "local only",
			state: DegradedState{
				Level:  DegradedLocalOnly,
				Step:   "listen",
				Reason: "listen tcp :17443: bind: address already in use",
				Fix:    "change broker.listen to another port",
			},
		},
		{
			name: "diagnostics only",
			state: DegradedState{
				Level:  DegradedDiagnosticsOnly,
				Step:   "audit",
				Reason: "the audit log is not writable",
				Fix:    "fix the permissions of ~/.peers/audit.log",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			var cmds []string
			started := false
			opts.Run = recordCommandsUntil(&cmds, &started, "restart")
			opts.Probe = probeAfterStart(&started, 4242)
			opts.Ready = BrokerReady(opts, func(string) (DegradedState, bool, error) {
				return tc.state, true, nil
			})

			res, err := Install(opts)
			var degraded *DegradedError
			if !errors.As(err, &degraded) {
				t.Fatalf("Install error = %v, want *DegradedError", err)
			}
			if degraded.State != tc.state {
				t.Errorf("DegradedError.State = %+v, want %+v", degraded.State, tc.state)
			}
			if res.UnitPath != "/home/alice/.config/systemd/user/peers.service" {
				t.Errorf("UnitPath = %q", res.UnitPath)
			}
			if res.ConfigPath != "/home/alice/.peers/config.yaml" {
				t.Errorf("ConfigPath = %q", res.ConfigPath)
			}
			if res.Binary != opts.Exe {
				t.Errorf("Binary = %q, want %q", res.Binary, opts.Exe)
			}
			if want := "journalctl --user -u peers.service"; res.RunLog != want {
				t.Errorf("RunLog = %q, want %q", res.RunLog, want)
			}
			if want := "/home/alice/.peers/audit.log"; res.AuditLog != want {
				t.Errorf("AuditLog = %q, want %q", res.AuditLog, want)
			}
			for _, cmd := range cmds {
				for _, verb := range []string{"disable", "stop"} {
					if slices.Contains(strings.Fields(cmd), verb) {
						t.Errorf("commands = %q, want the running service left alone after the degraded answer", cmds)
					}
				}
			}
		})
	}
}

// TestInstallDarwinReportsDegradedAfterReady checks that a degraded answer on
// macOS fills the domain and paths and runs no cleanup.
func TestInstallDarwinReportsDegradedAfterReady(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	var cmds []string
	started := false
	bootedOut := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501/"+Label:
			if bootedOut && !started {
				return []byte("Could not find service \"" + Label + "\" in domain for user"), exitError(t, 113)
			}
			return []byte("state = running\n\tpid = 4242\n"), nil
		case len(args) > 0 && args[0] == "bootout":
			bootedOut = true
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			started = true
		}
		return nil, nil
	}
	opts.Probe = probeAfterStart(&started, 4242)
	state := DegradedState{Level: DegradedLocalOnly, Reason: "listener unavailable", Fix: "fix broker.listen"}
	opts.Ready = BrokerReady(opts, func(string) (DegradedState, bool, error) { return state, true, nil })

	res, err := Install(opts)
	var degraded *DegradedError
	if !errors.As(err, &degraded) {
		t.Fatalf("Install error = %v, want *DegradedError", err)
	}
	if res.Domain != "gui/501" {
		t.Errorf("Domain = %q, want gui/501", res.Domain)
	}
	if res.Binary != opts.Exe {
		t.Errorf("Binary = %q, want %q", res.Binary, opts.Exe)
	}
	if want := "/Users/alice/Library/Logs/peers/broker.log"; res.RunLog != want {
		t.Errorf("RunLog = %q, want %q", res.RunLog, want)
	}
	if want := "/Users/alice/.peers/audit.log"; res.AuditLog != want {
		t.Errorf("AuditLog = %q, want %q", res.AuditLog, want)
	}
	if cmd := "launchctl disable gui/501/" + Label; slices.Contains(cmds, cmd) {
		t.Errorf("commands = %q, want no %q after the degraded answer", cmds, cmd)
	}
}

// TestInstallRetriesTheStatusProbe checks that a status read failing before
// readiness is retried within the readiness bound.
func TestInstallRetriesTheStatusProbe(t *testing.T) {
	opts := baseOptions(t)
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Probe = probeAfterStart(&started, 4242)
	opts.ReadyTimeout = time.Second
	calls := 0
	opts.Ready = BrokerReady(opts, func(string) (DegradedState, bool, error) {
		calls++
		if calls < 3 {
			return DegradedState{}, false, errors.New("the status is not available yet")
		}
		return DegradedState{}, false, nil
	})

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if calls < 3 {
		t.Errorf("status probes = %d, want the check to retry", calls)
	}
}

// TestInstallFailsWhenTheStatusCannotBeRead checks that an unreadable status
// keeps the readiness wait polling and a timeout disables the service.
func TestInstallFailsWhenTheStatusCannotBeRead(t *testing.T) {
	opts := baseOptions(t)
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Probe = probeAfterStart(&started, 4242)
	opts.ReadyTimeout = 20 * time.Millisecond
	opts.Ready = BrokerReady(opts, func(string) (DegradedState, bool, error) {
		return DegradedState{}, false, errors.New("connection reset")
	})

	res, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although the status could not be read")
	}
	var degraded *DegradedError
	if errors.As(err, &degraded) {
		t.Fatalf("Install error = %v, want a plain error, not *DegradedError", err)
	}
	for _, want := range []string{"running service", "cannot read the status", "journalctl --user -u peers.service", "connection reset"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if res.UnitPath == "" || res.ConfigPath == "" {
		t.Errorf("Result after a status failure = %+v, want the definition and configuration recorded", res)
	}
	if cmd := "systemctl --user disable --now " + UnitName; !slices.Contains(cmds, cmd) {
		t.Errorf("commands = %q, want %q after the readiness failure", cmds, cmd)
	}
}

// TestInstallReportsTheServiceManagerStateOnTimeout checks that a readiness
// timeout with no startup_failed record reports the service manager state.
func TestInstallReportsTheServiceManagerStateOnTimeout(t *testing.T) {
	t.Run("linux user", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			switch {
			case slices.Contains(args, "ActiveState"):
				return []byte("ActiveState=failed\nSubState=failed\nExecMainStatus=1\n"), nil
			case slices.Contains(args, "show"):
				return []byte("4242\n"), nil
			case name == "journalctl":
				return nil, nil
			}
			return nil, nil
		}
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		for _, want := range []string{"ActiveState=failed", "SubState=failed", "ExecMainStatus=1"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not carry %q", err, want)
			}
		}
	})

	t.Run("darwin user", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "darwin"
		opts.EUID = 501
		opts.UID = 501
		opts.Home = "/Users/alice"
		bootedOut := false
		started := false
		opts.Run = func(name string, args ...string) ([]byte, error) {
			switch {
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
				return []byte("com.apple.launchd\n"), nil
			case len(args) == 2 && args[0] == "print" && args[1] == "gui/501/"+Label:
				if bootedOut && !started {
					return []byte("Could not find service \"" + Label + "\" in domain for user"), exitError(t, 113)
				}
				return []byte("state = exited\n\tlast exit code = 1\n"), nil
			case len(args) > 0 && args[0] == "bootout":
				bootedOut = true
				return nil, exitError(t, 3)
			case len(args) > 0 && args[0] == "bootstrap":
				started = true
			}
			return nil, nil
		}
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		for _, want := range []string{"state = exited", "last exit code = 1"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not carry %q", err, want)
			}
		}
	})

	t.Run("query failure", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			switch {
			case slices.Contains(args, "ActiveState"):
				return []byte("Failed to connect to bus: No such file or directory"), errors.New("exit status 1")
			case slices.Contains(args, "show"):
				return []byte("4242\n"), nil
			case name == "journalctl":
				return nil, nil
			}
			return nil, nil
		}
		opts.Probe = func(string) (int, bool) { return 0, false }
		opts.ReadyTimeout = 20 * time.Millisecond

		_, err := Install(opts)
		if err == nil || !strings.Contains(err.Error(), "cannot reach the Broker") {
			t.Fatalf("Install error = %v, want the readiness timeout", err)
		}
		for _, want := range []string{"service manager state could not be read", "ActiveState", "Failed to connect to bus"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not carry %q", err, want)
			}
		}
	})
}

// TestServiceManagerStateQueryArguments checks that the state query passes the
// user flag only for the user installation.
func TestServiceManagerStateQueryArguments(t *testing.T) {
	cases := []struct {
		name     string
		system   bool
		wantUser bool
	}{
		{name: "user installation", system: false, wantUser: true},
		{name: "system installation", system: true, wantUser: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Level = levelFor(tc.system)
			if tc.system {
				opts.EUID = 0
			}
			var activeArgs []string
			opts.Run = func(name string, args ...string) ([]byte, error) {
				switch {
				case slices.Contains(args, "ActiveState"):
					activeArgs = append([]string(nil), args...)
					return []byte("ActiveState=failed\nSubState=failed\nExecMainStatus=1\n"), nil
				case slices.Contains(args, "show"):
					return []byte("4242\n"), nil
				case name == "journalctl":
					return nil, nil
				}
				return nil, nil
			}
			opts.Probe = func(string) (int, bool) { return 0, false }
			opts.ReadyTimeout = 20 * time.Millisecond

			_, err := Install(opts)
			if err == nil || !strings.Contains(err.Error(), "the service manager reports") {
				t.Fatalf("Install error = %v, want the readiness timeout with the service manager state", err)
			}
			if activeArgs == nil {
				t.Fatal("the readiness timeout did not query the service manager state")
			}
			if got := slices.Contains(activeArgs, "--"+"user"); got != tc.wantUser {
				t.Errorf("systemctl state query arguments = %q, user flag present = %v, want %v", activeArgs, got, tc.wantUser)
			}
		})
	}
}

// TestInstallUnsupportedOS checks that an unsupported platform returns the
// expected error.
func TestInstallUnsupportedOS(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "freebsd"
	_, err := Install(opts)
	const want = `cannot install the service on platform "freebsd"`
	if err == nil || err.Error() != want {
		t.Fatalf("Install error = %v, want %q", err, want)
	}
}

func darwinUserReinstall(t *testing.T) Options {
	t.Helper()
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	plist := filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist")
	if err := os.MkdirAll(filepath.Dir(plist), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(plist, []byte("previous plist"), 0o644); err != nil {
		t.Fatal(err)
	}
	return opts
}

const (
	darwinPrintOldCmd  = "launchctl print gui/501/io.github.wangzw.peers"
	darwinBootoutCmd   = "launchctl bootout gui/501/io.github.wangzw.peers"
	darwinDisableCmd   = "launchctl disable gui/501/io.github.wangzw.peers"
	darwinBootstrapCmd = "launchctl bootstrap gui/501 /Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist"
)

func countCommand(cmds []string, want string) int {
	n := 0
	for _, cmd := range cmds {
		if cmd == want {
			n++
		}
	}
	return n
}

func countCommandBefore(cmds []string, want, stop string) int {
	limit := slices.Index(cmds, stop)
	if limit < 0 {
		limit = len(cmds)
	}
	return countCommand(cmds[:limit], want)
}

// TestInstallDarwinWaitsForTheOldServiceToUnload checks that a reinstall waits
// for launchd to unload the old job before bootstrapping and boots it out once.
func TestInstallDarwinWaitsForTheOldServiceToUnload(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.StopTimeout = processExitWait

	const loadedPolls = 3
	bootedOut := false
	var unloadPolls int
	bootstrapped := false
	started := false
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			switch {
			case started:
				return []byte("state = running\n\tpid = 5252\n"), nil
			case !bootedOut:
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			unloadPolls++
			if unloadPolls <= loadedPolls {
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			bootedOut = true
		case len(args) > 0 && args[0] == "bootstrap":
			if !bootedOut || unloadPolls <= loadedPolls {
				return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
			}
			bootstrapped = true
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if !bootstrapped {
		t.Fatalf("the service was never bootstrapped; commands = %q", cmds)
	}
	if unloadPolls <= loadedPolls {
		t.Errorf("bootstrap ran after %d unload polls, want more than the %d that still reported the old service", unloadPolls, loadedPolls)
	}
	if got := countCommandBefore(cmds, darwinBootoutCmd, darwinBootstrapCmd); got != 1 {
		t.Errorf("bootout calls before the bootstrap = %d, want 1; commands = %q", got, cmds)
	}
	bootoutIndex := slices.Index(cmds, darwinBootoutCmd)
	bootstrapIndex := slices.Index(cmds, darwinBootstrapCmd)
	if bootoutIndex < 0 || bootstrapIndex < 0 || bootoutIndex > bootstrapIndex {
		t.Errorf("commands = %q, want bootout before bootstrap", cmds)
	}
	polled := false
	for _, cmd := range cmds[bootoutIndex+1 : bootstrapIndex] {
		if cmd == darwinPrintOldCmd {
			polled = true
			break
		}
	}
	if !polled {
		t.Errorf("commands = %q, want a launchctl print between bootout and bootstrap", cmds)
	}
}

// TestInstallDarwinWaitsForUnloadAfterBootoutExit3 checks that the unload wait
// does not depend on bootout's exit status and a racing bootstrap is retried.
func TestInstallDarwinWaitsForUnloadAfterBootoutExit3(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.StopTimeout = processExitWait

	const loadedPolls = 2
	bootedOut := false
	var unloadPolls int
	bootstraps := 0
	earlyBootstrap := false
	started := false
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			switch {
			case started:
				return []byte("state = running\n\tpid = 5252\n"), nil
			case !bootedOut:
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			unloadPolls++
			if unloadPolls <= loadedPolls {
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			bootedOut = true
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			bootstraps++
			if !bootedOut || unloadPolls <= loadedPolls {
				earlyBootstrap = true
				return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
			}
			if bootstraps == 1 {
				return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
			}
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install after a bootout that reported exit 3: %v", err)
	}
	if earlyBootstrap {
		t.Errorf("bootstrap ran before launchd unloaded the old service; commands = %q", cmds)
	}
	if unloadPolls <= loadedPolls {
		t.Errorf("unload polls = %d, want more than %d", unloadPolls, loadedPolls)
	}
	if bootstraps != 2 {
		t.Errorf("bootstrap calls = %d, want exit 5 then success", bootstraps)
	}
	if got := countCommandBefore(cmds, darwinBootoutCmd, darwinBootstrapCmd); got != 1 {
		t.Errorf("bootout calls before the bootstrap = %d, want 1; commands = %q", got, cmds)
	}
}

// TestInstallDarwinRetriesAPrintErrorThatDoesNotProveUnloaded checks that a
// print failure other than exit 113 or the missing-service message is retried.
func TestInstallDarwinRetriesAPrintErrorThatDoesNotProveUnloaded(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.StopTimeout = processExitWait

	bootedOut := false
	var otherPolls int
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			switch {
			case started:
				return []byte("state = running\n\tpid = 5252\n"), nil
			case !bootedOut:
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			if otherPolls < 2 {
				otherPolls++
				return []byte("launchctl: Resource temporarily unavailable"), errors.New("exit status 70")
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			bootedOut = true
		case len(args) > 0 && args[0] == "bootstrap":
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if otherPolls != 2 {
		t.Errorf("print errors retried = %d, want 2 before the missing-service report", otherPolls)
	}
}

// TestInstallDarwinDoesNotTreatAPrintErrorAsUnloaded checks that a print failure
// that does not prove the job gone ends in an error that keeps and disables the
// plist.
func TestInstallDarwinDoesNotTreatAPrintErrorAsUnloaded(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.StopTimeout = 30 * time.Millisecond

	bootstrapped := false
	bootedOut := false
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			if bootedOut {
				return []byte("launchctl: Resource temporarily unavailable"), errors.New("exit status 70")
			}
			return []byte("state = running\n\tpid = 4242\n"), nil
		case len(args) > 0 && args[0] == "bootout":
			bootedOut = true
		case len(args) > 0 && args[0] == "bootstrap":
			bootstrapped = true
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while launchctl print kept failing")
	}
	for _, want := range []string{
		"cannot unload the old service in",
		"within 1 second",
		"Resource temporarily unavailable",
		"run the install again",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if bootstrapped {
		t.Error("Install bootstrapped while launchctl print did not report the service gone")
	}
	if !slices.Contains(cmds, darwinDisableCmd) {
		t.Errorf("commands = %q, want %q so the kept plist does not start at login", cmds, darwinDisableCmd)
	}
	plist := filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist")
	if _, statErr := os.Stat(plist); statErr != nil {
		t.Errorf("plist was removed while the old service may still be loaded: %v", statErr)
	}
}

// TestInstallDarwinRetriesBootstrapExit5 checks that a bootstrap failing with
// exit 5 after the old service is gone is retried.
func TestInstallDarwinRetriesBootstrapExit5(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.BootstrapTimeout = processExitWait

	const failedBootstraps = 2
	var bootstraps int
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			if started {
				return []byte("state = running\n\tpid = 5252\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, nil
		case len(args) > 0 && args[0] == "bootstrap":
			bootstraps++
			if bootstraps <= failedBootstraps {
				return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
			}
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if want := failedBootstraps + 1; bootstraps != want {
		t.Errorf("bootstrap calls = %d, want %d", bootstraps, want)
	}
}

// TestInstallDarwinFailsAtOnceOnAnotherBootstrapExit checks that any bootstrap
// exit other than 5 fails on the first attempt.
func TestInstallDarwinFailsAtOnceOnAnotherBootstrapExit(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.BootstrapTimeout = processExitWait

	bootstraps := 0
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, nil
		case len(args) > 0 && args[0] == "bootstrap":
			bootstraps++
			return []byte("Bootstrap failed: 37: Operation already in progress"), exitError(t, 37)
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "Operation already in progress") {
		t.Fatalf("Install error = %v, want the exit 37 failure", err)
	}
	if bootstraps != 1 {
		t.Errorf("bootstrap calls = %d, want 1", bootstraps)
	}
}

// TestInstallDarwinReinstallBootstrapFailureKeepsThePlist checks that a reinstall
// whose bootstrap never succeeds keeps the plist disabled and gives the recovery
// command.
func TestInstallDarwinReinstallBootstrapFailureKeepsThePlist(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.BootstrapTimeout = 30 * time.Millisecond

	bootedOut := false
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			if bootedOut {
				return []byte("Could not find service"), exitError(t, 113)
			}
			return []byte("state = running\n\tpid = 4242\n"), nil
		case len(args) > 0 && args[0] == "bootout":
			bootedOut = true
		case len(args) > 0 && args[0] == "bootstrap":
			return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded after a bootstrap that always fails")
	}
	for _, want := range []string{
		"the old service was unloaded",
		"no Broker is running",
		"peers service install",
		"launchctl enable gui/501/io.github.wangzw.peers && launchctl bootstrap gui/501 /Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if !slices.Contains(cmds, darwinDisableCmd) {
		t.Errorf("commands = %q, want %q so the kept plist does not start at login", cmds, darwinDisableCmd)
	}
	if got := countCommandBefore(cmds, darwinBootoutCmd, darwinBootstrapCmd); got != 1 {
		t.Errorf("bootout calls before the bootstrap = %d, want 1; commands = %q", got, cmds)
	}
	plist := filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist")
	if _, statErr := os.Stat(plist); statErr != nil {
		t.Errorf("reinstall failure removed the plist: %v", statErr)
	}
}

// TestInstallDarwinBootstrapFailureKeepsAnUnloadedPlist checks that a
// pre-existing plist is kept and disabled even when its service was not loaded.
func TestInstallDarwinBootstrapFailureKeepsAnUnloadedPlist(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.BootstrapTimeout = 30 * time.Millisecond

	plist := filepath.Join(opts.Root, "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist")
	if err := os.MkdirAll(filepath.Dir(plist), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(plist, []byte("old plist"), 0o644); err != nil {
		t.Fatal(err)
	}

	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
		}
		return nil, nil
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded after a bootstrap that always fails")
	}
	if got := countCommand(cmds, darwinDisableCmd); got != 1 {
		t.Errorf("disable calls = %d, want 1 for a kept plist; commands = %q", got, cmds)
	}
	if _, statErr := os.Stat(plist); statErr != nil {
		t.Errorf("a pre-existing plist was removed by a failed install: %v", statErr)
	}
}

// TestInstallDarwinPrecheckBootsOutOnce checks that the precheck identifies the
// occupant and the replacement boots the old job out exactly once.
func TestInstallDarwinPrecheckBootsOutOnce(t *testing.T) {
	opts := darwinUserReinstall(t)
	writeListenConfig(t, opts, "127.0.0.1:17448")

	var cmds []string
	held := true
	bootedOut := false
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			switch {
			case started:
				return []byte("state = running\n\tpid = 5252\n"), nil
			case !bootedOut:
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			bootedOut = true
			held = false
		case len(args) > 0 && args[0] == "bootstrap":
			started = true
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) {
		if started {
			return 5252, true
		}
		return 4242, true
	}
	opts.ListenProbe = func(addr string) error {
		if held {
			return fmt.Errorf("cannot bind %q: %w", addr, syscall.EADDRINUSE)
		}
		return nil
	}
	opts.Ready = brokerReady(opts)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install over a running service: %v", err)
	}
	if got := countCommandBefore(cmds, darwinBootoutCmd, darwinBootstrapCmd); got != 1 {
		t.Fatalf("bootout calls before the bootstrap = %d, want 1; commands = %q", got, cmds)
	}
	bootoutIndex := slices.Index(cmds, darwinBootoutCmd)
	bootstrapIndex := slices.Index(cmds, darwinBootstrapCmd)
	if bootoutIndex > bootstrapIndex {
		t.Errorf("commands = %q, want bootout before bootstrap", cmds)
	}
}

// TestInstallDarwinSharesOneStopBudget checks that the unload wait and the
// address wait take the same deadline and probe once after it has passed.
func TestInstallDarwinSharesOneStopBudget(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.Run = func(string, ...string) ([]byte, error) {
		return []byte("state = running\n\tpid = 4242\n"), nil
	}

	deadline := time.Now()
	if err := waitServiceUnloaded(opts, "gui/501", deadline, time.Millisecond, unloadAdvice(opts, "gui/501", "the install")); err == nil {
		t.Fatal("waitServiceUnloaded succeeded with a past deadline")
	}

	probes := 0
	probe := func(string) error {
		probes++
		return errors.New("still busy")
	}
	if err := waitListenReleased(probe, "127.0.0.1:17448", deadline); err == nil {
		t.Fatal("waitListenReleased succeeded with a past deadline")
	}
	if probes != 1 {
		t.Errorf("waitListenReleased probes = %d, want 1 with the caller's deadline", probes)
	}
}

// TestInstallDarwinBootstrapsAfterTheUnloadWaitUsesTheStopBudget checks that the
// exit-5 retry has its own bound after the unload wait spends the stop budget.
func TestInstallDarwinBootstrapsAfterTheUnloadWaitUsesTheStopBudget(t *testing.T) {
	opts := darwinUserReinstall(t)
	opts.StopTimeout = 190 * time.Millisecond
	opts.BootstrapTimeout = processExitWait

	const loadedPolls = 2
	bootedOut := false
	unloadPolls := 0
	bootstraps := 0
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print":
			switch {
			case started:
				return []byte("state = running\n\tpid = 5252\n"), nil
			case !bootedOut:
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			unloadPolls++
			if unloadPolls <= loadedPolls {
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			bootedOut = true
		case len(args) > 0 && args[0] == "bootstrap":
			bootstraps++
			if bootstraps == 1 {
				return []byte("Bootstrap failed: 5: Input/output error"), exitError(t, 5)
			}
			started = true
		}
		return nil, nil
	}
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install after the unload wait used the stop budget: %v", err)
	}
	if unloadPolls <= loadedPolls {
		t.Fatalf("unload polls = %d, want more than %d", unloadPolls, loadedPolls)
	}
	if bootstraps != 2 {
		t.Errorf("bootstrap calls = %d, want the exit 5 attempt and the retry", bootstraps)
	}
}

// TestCreateConfigModes checks the modes, content and result of CreateConfig
// at both levels, under a umask that would narrow them and under none.
//
// os.MkdirAll with 0700 yields 0700 under every umask, so the user-level
// directory cannot show that its mode is set explicitly; the system cases under
// umask 077 and 0 do, and the existing-directory cases show the explicit mode
// is not applied to a directory that was already there.
func TestCreateConfigModes(t *testing.T) {
	for _, umask := range []int{0o077, 0} {
		t.Run(fmt.Sprintf("umask %03o", umask), func(t *testing.T) {
			old := syscall.Umask(umask)
			t.Cleanup(func() { syscall.Umask(old) })

			t.Run("user", func(t *testing.T) {
				opts := baseOptions(t)
				opts.EUID = 1000

				res, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig: %v", err)
				}
				dir := filepath.Join(opts.Root, "home/alice/.peers")
				assertMode(t, dir, 0o700)
				path := filepath.Join(dir, "config.yaml")
				assertMode(t, path, 0o600)
				if got, want := mustReadFile(t, path), string(config.Template(config.ModeUser)); got != want {
					t.Errorf("config content = %q, want the user template", got)
				}
				if !res.ConfigNew {
					t.Error("ConfigNew = false, want true")
				}
				if res.ConfigPath != "/home/alice/.peers/config.yaml" {
					t.Errorf("ConfigPath = %q", res.ConfigPath)
				}

				again, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig again: %v", err)
				}
				if again.ConfigNew {
					t.Error("second call ConfigNew = true, want false")
				}
				if got := mustReadFile(t, path); got != string(config.Template(config.ModeUser)) {
					t.Error("the second call changed the configuration file")
				}
			})

			t.Run("system", func(t *testing.T) {
				opts := baseOptions(t)
				opts.Level = LevelSystem
				opts.EUID = 0
				opts.GroupGID = func(string) (int, bool, error) {
					t.Fatal("CreateConfig looked up the admin group")
					return 0, false, nil
				}
				opts.GroupMembers = func(string) ([]string, error) {
					t.Fatal("CreateConfig read the admin group members")
					return nil, nil
				}
				opts.PrimaryGroupAccounts = func(int) ([]string, error) {
					t.Fatal("CreateConfig read the admin group's primary accounts")
					return nil, nil
				}
				opts.Run = func(string, ...string) ([]byte, error) {
					t.Fatal("CreateConfig ran a command")
					return nil, nil
				}
				type chownCall struct {
					path     string
					uid, gid int
				}
				var chowns []chownCall
				opts.Chown = func(path string, uid, gid int) error {
					chowns = append(chowns, chownCall{path, uid, gid})
					return nil
				}
				var chmods []struct {
					path string
					mode fs.FileMode
				}
				opts.Chmod = func(path string, mode fs.FileMode) error {
					chmods = append(chmods, struct {
						path string
						mode fs.FileMode
					}{path, mode})
					return nil
				}

				res, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig: %v", err)
				}
				dir := filepath.Join(opts.Root, "etc/peers")
				assertMode(t, dir, 0o755)
				path := filepath.Join(dir, "config.yaml")
				if got, want := mustReadFile(t, path), string(config.Template(config.ModeSystem)); got != want {
					t.Errorf("config content = %q, want the system template", got)
				}
				if !res.ConfigNew {
					t.Error("ConfigNew = false, want true")
				}
				if res.ConfigPath != "/etc/peers/config.yaml" {
					t.Errorf("ConfigPath = %q", res.ConfigPath)
				}
				if res.AdminGroup != "" || res.AdminGroupCreated {
					t.Errorf("admin group = %q, created = %v, want none", res.AdminGroup, res.AdminGroupCreated)
				}
				if len(chowns) != 1 {
					t.Fatalf("chown calls = %d, want 1", len(chowns))
				}
				if got := chowns[0]; got.uid != 0 || got.gid != -1 {
					t.Errorf("chown(%q, %d, %d), want uid 0 and gid -1", got.path, got.uid, got.gid)
				}
				if len(chmods) != 1 {
					t.Fatalf("chmod calls = %d, want 1", len(chmods))
				}
				if got := chmods[0]; got.mode != 0o600 {
					t.Errorf("chmod(%q, %o), want %o", got.path, got.mode, 0o600)
				}
				if _, err := os.Lstat(filepath.Join(opts.Root, "var/lib/peers/admin-group")); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("CreateConfig wrote the admin group record: %v", err)
				}
			})

			t.Run("existing directory user", func(t *testing.T) {
				opts := baseOptions(t)
				opts.EUID = 1000
				dir := filepath.Join(opts.Root, "home/alice/.peers")
				createExistingDir(t, dir)
				uid, gid := ownerIDs(t, dir)
				var chmods, chowns []string
				recordModeChanges(&opts, &chmods, &chowns)

				res, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig: %v", err)
				}
				if !res.ConfigNew {
					t.Error("ConfigNew = false, want true")
				}
				assertMode(t, dir, 0o750)
				assertMode(t, filepath.Join(dir, "config.yaml"), 0o600)
				assertOwnerIDs(t, dir, uid, gid)
				assertUntouched(t, dir, chmods, chowns)
			})

			t.Run("existing directory system", func(t *testing.T) {
				opts := baseOptions(t)
				opts.Level = LevelSystem
				opts.EUID = 0
				opts.GroupGID = func(string) (int, bool, error) {
					t.Fatal("CreateConfig looked up the admin group")
					return 0, false, nil
				}
				opts.GroupMembers = func(string) ([]string, error) {
					t.Fatal("CreateConfig read the admin group members")
					return nil, nil
				}
				opts.PrimaryGroupAccounts = func(int) ([]string, error) {
					t.Fatal("CreateConfig read the admin group's primary accounts")
					return nil, nil
				}
				opts.Run = func(string, ...string) ([]byte, error) {
					t.Fatal("CreateConfig ran a command")
					return nil, nil
				}
				dir := filepath.Join(opts.Root, "etc/peers")
				createExistingDir(t, dir)
				uid, gid := ownerIDs(t, dir)
				var chmods, chowns []string
				recordModeChanges(&opts, &chmods, &chowns)

				res, err := CreateConfig(opts)
				if err != nil {
					t.Fatalf("CreateConfig: %v", err)
				}
				if !res.ConfigNew {
					t.Error("ConfigNew = false, want true")
				}
				assertMode(t, dir, 0o750)
				assertMode(t, filepath.Join(dir, "config.yaml"), 0o600)
				assertOwnerIDs(t, dir, uid, gid)
				assertUntouched(t, dir, chmods, chowns)
			})
		})
	}
}

// TestCreateConfigNamesItsOwnCommandInTheRootError checks that the root error
// names the helper command rather than a service subcommand that does not
// exist.
func TestCreateConfigNamesItsOwnCommandInTheRootError(t *testing.T) {
	cases := []struct {
		name  string
		level Level
		euid  int
		want  string
	}{
		{
			name:  "system",
			level: LevelSystem,
			euid:  1000,
			want:  "peers internal write-config at the system level must run as root; the effective user id is 1000",
		},
		{
			name:  "user",
			level: LevelUser,
			euid:  0,
			want:  "peers internal write-config at the user level must not run as root; the effective user id is 0",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Level = tc.level
			opts.EUID = tc.euid

			_, err := CreateConfig(opts)
			if err == nil {
				t.Fatal("CreateConfig succeeded, want the root error")
			}
			if got := err.Error(); got != tc.want {
				t.Errorf("error = %q, want %q", got, tc.want)
			}
			path := rooted(opts, configFilePath(opts))
			if _, statErr := os.Stat(path); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("CreateConfig wrote %s before the root check", path)
			}
		})
	}
}

func createExistingDir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("create %s: %v", dir, err)
	}
	if err := os.Chmod(dir, 0o750); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
}

func ownerIDs(t *testing.T, path string) (uint32, uint32) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("no owner information for %s", path)
	}
	return st.Uid, st.Gid
}

func assertOwnerIDs(t *testing.T, path string, uid, gid uint32) {
	t.Helper()
	gotUID, gotGID := ownerIDs(t, path)
	if gotUID != uid || gotGID != gid {
		t.Errorf("%s owner = %d:%d, want %d:%d", path, gotUID, gotGID, uid, gid)
	}
}

func recordModeChanges(opts *Options, chmods, chowns *[]string) {
	opts.Chmod = func(path string, mode fs.FileMode) error {
		*chmods = append(*chmods, path)
		return os.Chmod(path, mode)
	}
	opts.Chown = func(path string, uid, gid int) error {
		*chowns = append(*chowns, path)
		return nil
	}
}

func assertUntouched(t *testing.T, dir string, chmods, chowns []string) {
	t.Helper()
	for _, path := range append(chmods, chowns...) {
		if path == dir {
			t.Errorf("CreateConfig changed the mode or owner of the existing directory %s", dir)
		}
	}
}

// shortProbeSocket keeps the Unix socket path under the sun_path limit, which
// t.TempDir plus the test name can exceed on macOS.
func shortProbeSocket(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "broker.sock")
	if len(path) <= 103 {
		return path
	}
	dir, err := os.MkdirTemp("/tmp", "ap-svc-sock-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "broker.sock")
}

// TestDefaultOptionsFromTheRunningProcess checks that DefaultOptions fills the
// fields and callbacks Install needs from the running process: the executable
// path, the account directories, and the command, owner, and socket helpers.
func TestDefaultOptionsFromTheRunningProcess(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", "/xdg-default-options")

	home, err := config.HomeDir()
	if err != nil {
		t.Fatalf("config.HomeDir: %v", err)
	}
	opts, err := DefaultOptions(LevelUser)
	if err != nil {
		t.Fatalf("DefaultOptions: %v", err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	wantExe, err := filepath.Abs(exe)
	if err != nil {
		t.Fatalf("filepath.Abs: %v", err)
	}
	if opts.Level != LevelUser {
		t.Error("DefaultOptions(LevelUser) set another level")
	}
	if opts.GOOS != runtime.GOOS {
		t.Errorf("GOOS = %q, want %q", opts.GOOS, runtime.GOOS)
	}
	if opts.EUID != os.Geteuid() || opts.UID != os.Getuid() {
		t.Errorf("EUID/UID = %d/%d, want %d/%d", opts.EUID, opts.UID, os.Geteuid(), os.Getuid())
	}
	if opts.Exe != wantExe {
		t.Errorf("Exe = %q, want %q", opts.Exe, wantExe)
	}
	if opts.Home != home {
		t.Errorf("Home = %q, want %q", opts.Home, home)
	}
	if opts.XDGConfigHome != "/xdg-default-options" {
		t.Errorf("XDGConfigHome = %q, want the environment value", opts.XDGConfigHome)
	}
	if opts.TempDir != os.TempDir() {
		t.Errorf("TempDir = %q, want %q", opts.TempDir, os.TempDir())
	}
	if opts.LookPath == nil || opts.Run == nil || opts.RunOutput == nil || opts.Owner == nil ||
		opts.EvalSymlinks == nil || opts.Probe == nil {
		t.Fatal("DefaultOptions left a required callback nil")
	}

	if out, err := opts.Run("sh", "-c", "printf hi"); err != nil || string(out) != "hi" {
		t.Errorf("Run(printf hi) = %q, %v, want \"hi\", nil", out, err)
	}
	if _, err := opts.Run("sh", "-c", "exit 3"); err == nil {
		t.Error("Run(exit 3) succeeded, want the command failure")
	}

	file := filepath.Join(t.TempDir(), "owned")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	uid, mode, err := opts.Owner(file)
	if err != nil {
		t.Fatalf("Owner: %v", err)
	}
	if uid != uint32(os.Getuid()) {
		t.Errorf("Owner uid = %d, want %d", uid, os.Getuid())
	}
	if mode.Perm() != 0o600 {
		t.Errorf("Owner mode = %#o, want 0600", mode.Perm())
	}
	if _, _, err := opts.Owner(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Error("Owner of a missing file succeeded, want an error")
	}

	sock := shortProbeSocket(t)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	pid, answering := opts.Probe(sock)
	if !answering || pid != os.Getpid() {
		t.Errorf("Probe(live socket) = %d, %v, want %d, true", pid, answering, os.Getpid())
	}
	if pid, answering := opts.Probe(socktest.Path(t, "absent.sock")); answering || pid != 0 {
		t.Errorf("Probe(absent socket) = %d, %v, want 0, false", pid, answering)
	}
}

// TestInstallRejectsRelativeExecutable checks that a relative executable path is
// refused before anything is written.
func TestInstallRejectsRelativeExecutable(t *testing.T) {
	opts := baseOptions(t)
	opts.Exe = "relative/peers"
	_, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "is not an absolute path") {
		t.Fatalf("Install error = %v, want the relative executable rejection", err)
	}
}

// TestInstallReportsAnUnresolvedExecutable checks that a symlink resolution
// failure is reported.
func TestInstallReportsAnUnresolvedExecutable(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	linkErr := errors.New("symbolic link loop")
	opts.EvalSymlinks = func(string) (string, error) { return "", linkErr }
	_, err := Install(opts)
	if err == nil || !errors.Is(err, linkErr) || !strings.Contains(err.Error(), "cannot resolve the executable") {
		t.Fatalf("Install error = %v, want the symlink resolution failure", err)
	}
}

// TestInstallSystemFailsWhenTheAdminGroupRecordCannotBeWritten checks that a
// recorded group creation that cannot be written stops the installation before
// any configuration file exists.
func TestInstallSystemFailsWhenTheAdminGroupRecordCannotBeWritten(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	groupExists := false
	opts.GroupGID = func(string) (int, bool, error) {
		if groupExists {
			return 4242, true, nil
		}
		return 0, false, nil
	}
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name == "groupadd" {
			groupExists = true
		}
		return nil, nil
	}
	if err := os.MkdirAll(filepath.Join(opts.Root, "var"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(opts.Root, "var", "lib"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "cannot create directory "+systemDataDir) {
		t.Fatalf("Install error = %v, want the group record directory failure", err)
	}
	if !res.AdminGroupCreated {
		t.Error("Result.AdminGroupCreated = false, want true for the created group")
	}
	if _, statErr := os.Stat(rooted(opts, configFilePath(opts))); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("configuration file exists after the group record failed: %v", statErr)
	}
}

// TestInstallFailsWhenTheConfigDirectoryCannotBeCreated checks that a
// configuration directory that cannot be created fails the installation.
func TestInstallFailsWhenTheConfigDirectoryCannotBeCreated(t *testing.T) {
	opts := baseOptions(t)
	alice := filepath.Join(opts.Root, "home", "alice")
	if err := os.MkdirAll(alice, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(alice, ".peers"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "cannot create the configuration directory") {
		t.Fatalf("Install error = %v, want the configuration directory failure", err)
	}
}

// TestInstallDarwinReportsAnUnreadablePlistPath checks that a plist path whose
// parent cannot be inspected fails the installation instead of being written
// over.
func TestInstallDarwinReportsAnUnreadablePlistPath(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name == "launchctl" && len(args) == 2 && args[0] == "print" && args[1] == "gui/501" {
			return []byte("domain\n"), nil
		}
		return nil, nil
	}
	alice := filepath.Join(opts.Root, "Users", "alice")
	if err := os.MkdirAll(alice, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(alice, "Library"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Install(opts)
	plist := filepath.Join(opts.Home, "Library", "LaunchAgents", Label+".plist")
	if err == nil || !strings.Contains(err.Error(), "cannot inspect "+plist) {
		t.Fatalf("Install error = %v, want the plist inspection failure naming %s", err, plist)
	}
}

// TestInstallDarwinFailsWhenTheLogDirectoryCannotBeCreated checks that a log
// directory that cannot be created fails the darwin installation naming its
// path.
func TestInstallDarwinFailsWhenTheLogDirectoryCannotBeCreated(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name == "launchctl" && len(args) == 2 && args[0] == "print" && args[1] == "gui/501" {
			return []byte("domain\n"), nil
		}
		return nil, nil
	}
	library := filepath.Join(opts.Root, "Users", "alice", "Library")
	if err := os.MkdirAll(library, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(library, "Logs"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Install(opts)
	logDir := filepath.Join(opts.Home, "Library", "Logs", "peers")
	if err == nil || !strings.Contains(err.Error(), "cannot create directory "+logDir) {
		t.Fatalf("Install error = %v, want the log directory failure naming %s", err, logDir)
	}
}

// TestInstallLinuxFailsWhenTheUnitDirectoryCannotBeCreated checks that a unit
// directory that cannot be created fails the installation before systemctl runs.
func TestInstallLinuxFailsWhenTheUnitDirectoryCannotBeCreated(t *testing.T) {
	opts := baseOptions(t)
	alice := filepath.Join(opts.Root, "home", "alice")
	if err := os.MkdirAll(alice, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(alice, ".config"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	var cmds []string
	opts.Run = recordCommands(&cmds)

	_, err := Install(opts)
	unitDir := filepath.Join(opts.Home, ".config", "systemd", "user")
	if err == nil || !strings.Contains(err.Error(), "cannot create directory "+unitDir) {
		t.Fatalf("Install error = %v, want the unit directory failure naming %s", err, unitDir)
	}
	if slices.ContainsFunc(cmds, func(cmd string) bool { return strings.Contains(cmd, "systemctl") }) {
		t.Errorf("commands = %q, want no systemctl call after the unit write failed", cmds)
	}
}

// TestInstallLinuxAbandonsAfterAStopWhenTheUnitCannotBeWritten checks that an
// installation which stopped the running service to free broker.listen and then
// failed to write the unit still disables the service and tells the operator
// how to restore it.
func TestInstallLinuxAbandonsAfterAStopWhenTheUnitCannotBeWritten(t *testing.T) {
	opts := baseOptions(t)
	writeListenConfig(t, opts, "127.0.0.1:17443")
	alice := filepath.Join(opts.Root, "home", "alice")
	if err := os.MkdirAll(alice, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(alice, ".config"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	stopped := false
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case slices.Contains(args, "show"):
			return []byte("4242\n"), nil
		case slices.Contains(args, "stop"):
			stopped = true
			return nil, nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, true }
	opts.ListenProbe = func(string) error {
		if stopped {
			return nil
		}
		return syscall.EADDRINUSE
	}

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although the unit directory could not be created")
	}
	for _, want := range []string{"the existing service was stopped", "will not start automatically", "systemctl --user enable --now " + UnitName} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if got := commandCount(cmds, "systemctl --user disable --now "+UnitName); got != 1 {
		t.Errorf("disable commands = %d, want 1 in %q", got, cmds)
	}
}

// TestUnitPathRejectsAnUnknownPlatform checks that a platform without a unit
// location is refused.
func TestUnitPathRejectsAnUnknownPlatform(t *testing.T) {
	_, err := unitPath(Options{GOOS: "freebsd"})
	if err == nil || !strings.Contains(err.Error(), `cannot find the unit path on platform "freebsd"`) {
		t.Fatalf("unitPath error = %v, want the platform rejection", err)
	}
}

// TestPrecheckListenReportsAnInvalidConfig checks that an unreadable
// broker.listen fails the precheck without probing.
func TestPrecheckListenReportsAnInvalidConfig(t *testing.T) {
	opts := baseOptions(t)
	writeListenConfig(t, opts, "not an address")
	probed := false
	opts.ListenProbe = func(string) error {
		probed = true
		return nil
	}
	res := Result{}
	check, err := precheckListen(opts, "", &res)
	if err == nil || !strings.Contains(err.Error(), "cannot read broker.listen from") {
		t.Fatalf("precheckListen error = %v, want the configuration read failure", err)
	}
	if check != (listenCheck{}) {
		t.Errorf("listenCheck = %+v, want the zero value", check)
	}
	if probed {
		t.Error("the listen precheck probed an address that could not be read")
	}
}

// TestPrecheckListenSkipsAnEmptyAddress checks that an empty broker.listen
// skips the probe.
func TestPrecheckListenSkipsAnEmptyAddress(t *testing.T) {
	opts := baseOptions(t)
	writeListenConfig(t, opts, "")
	probed := false
	opts.ListenProbe = func(string) error {
		probed = true
		return nil
	}
	res := Result{}
	check, err := precheckListen(opts, "", &res)
	if err != nil {
		t.Fatalf("precheckListen: %v", err)
	}
	if check != (listenCheck{}) {
		t.Errorf("listenCheck = %+v, want the zero value", check)
	}
	if probed {
		t.Error("the listen precheck probed an empty broker.listen")
	}
}

// TestInstallReportsWhenTheStoppedServiceCannotBeDisabled checks that a
// precheck stop that fails together with its disable reports both: the service
// may start again automatically and the operator must be told.
func TestInstallReportsWhenTheStoppedServiceCannotBeDisabled(t *testing.T) {
	opts := baseOptions(t)
	writeListenConfig(t, opts, "127.0.0.1:17443")
	opts.Run = func(name string, args ...string) ([]byte, error) {
		switch {
		case slices.Contains(args, "show"):
			return []byte("4242\n"), nil
		case slices.Contains(args, "stop"):
			return []byte("stop failed"), errors.New("exit status 1")
		case slices.Contains(args, "disable"):
			return []byte("disable failed"), errors.New("exit status 1")
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, true }
	opts.ListenProbe = func(string) error { return syscall.EADDRINUSE }

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although the service could not be stopped")
	}
	if !strings.Contains(err.Error(), "could not be disabled either and may start automatically") {
		t.Errorf("error %q does not report the failed disable", err)
	}
	if strings.Contains(err.Error(), "restore it with") {
		t.Errorf("error %q tells the operator to restore a service that could not be disabled", err)
	}
}

// TestServiceOwnsOccupiedAddressWithoutAProbe checks that an address is not
// treated as this service's without a probe.
func TestServiceOwnsOccupiedAddressWithoutAProbe(t *testing.T) {
	if serviceOwnsOccupiedAddress(Options{GOOS: "linux"}, "") {
		t.Error("serviceOwnsOccupiedAddress = true without a probe")
	}
}

// TestListenOccupantDescribe checks the description of each listen occupant
// shape.
func TestListenOccupantDescribe(t *testing.T) {
	cases := []struct {
		name string
		in   listenOccupant
		want string
	}{
		{"nothing to name", listenOccupant{}, ""},
		{"path", listenOccupant{pid: 4321, path: "/usr/local/bin/peers"}, `"/usr/local/bin/peers" (pid 4321)`},
		{"deleted path", listenOccupant{pid: 4321, path: "/usr/local/bin/peers (deleted)"}, `"/usr/local/bin/peers" (deleted) (pid 4321)`},
		{"pid only", listenOccupant{pid: 42}, "the process with pid 42"},
		{"non-positive pid", listenOccupant{pid: -1}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.in.describe(); got != tc.want {
				t.Errorf("describe() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDescribeOccupantsWithoutDescribableParts checks that occupants with
// nothing to name produce an empty description.
func TestDescribeOccupantsWithoutDescribableParts(t *testing.T) {
	occupants := []listenOccupant{{}, {pid: 0}}
	if got := describeOccupants(occupants); got != "" {
		t.Errorf("describeOccupants = %q, want an empty description", got)
	}
}

// TestFindListenOccupantIgnoresMalformedAddresses checks that malformed
// addresses and an unknown platform yield no occupant while a matching listener
// is found.
func TestFindListenOccupantIgnoresMalformedAddresses(t *testing.T) {
	const header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
	procRoot := t.TempDir()
	writeProcFile(t, procRoot, "net/tcp", header+
		"   0: 0100007F:4423 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 424242 1\n")
	writeProcFile(t, procRoot, "net/tcp6", header)
	for _, holder := range []struct{ pid, inode string }{
		{"4101", "424242"},
	} {
		fdDir := filepath.Join(procRoot, holder.pid, "fd")
		if err := os.MkdirAll(fdDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("socket:["+holder.inode+"]", filepath.Join(fdDir, "3")); err != nil {
			t.Fatal(err)
		}
	}
	opts := Options{GOOS: "linux", ProcRoot: procRoot}

	got := findListenOccupant(opts, "127.0.0.1:17443")
	if len(got) != 1 || got[0].pid != 4101 {
		t.Fatalf("findListenOccupant(127.0.0.1:17443) = %+v, want the listener with pid 4101", got)
	}
	for _, addr := range []string{"nocolon", "127.0.0.1:notaport", "127.0.0.1:70000", ":0"} {
		if got := findListenOccupant(opts, addr); got != nil {
			t.Errorf("findListenOccupant(%q) = %+v, want nil", addr, got)
		}
	}
	unknown := Options{GOOS: "freebsd"}
	if got := findListenOccupant(unknown, "127.0.0.1:17443"); got != nil {
		t.Errorf("findListenOccupant on an unknown platform = %+v, want nil", got)
	}
}

// TestOccupantFromProcWithoutAProcess checks that a listening socket with no
// matching process yields no occupant.
func TestOccupantFromProcWithoutAProcess(t *testing.T) {
	procRoot := t.TempDir()
	const header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
	writeProcFile(t, procRoot, "net/tcp", header+
		"   0: 0100007F:4423 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 424242 1\n")
	writeProcFile(t, procRoot, "net/tcp6", header)
	if got := occupantFromProc(procRoot, net.ParseIP("127.0.0.1"), 17443); got != nil {
		t.Errorf("occupantFromProc = %+v, want nil without a matching process", got)
	}
}

// TestListeningInodesSkipsAForeignLine checks that a malformed table line is
// skipped while the matching inode is returned.
func TestListeningInodesSkipsAForeignLine(t *testing.T) {
	procRoot := t.TempDir()
	const header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
	table := header +
		"   0: nonsense 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 111111 1\n" +
		"   1: 0100007F:4423 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 424242 1\n"
	writeProcFile(t, procRoot, "net/tcp", table)
	got := listeningInodes(filepath.Join(procRoot, "net", "tcp"), net.ParseIP("127.0.0.1"), 17443)
	if !slices.Equal(got, []string{"424242"}) {
		t.Errorf("listeningInodes = %v, want [424242]", got)
	}
}

// TestProcAddressRejectsMalformedFields checks that malformed kernel address
// fields are rejected.
func TestProcAddressRejectsMalformedFields(t *testing.T) {
	if ip, ok := procAddress("zz"); ok || ip != nil {
		t.Errorf("procAddress(zz) = %v, %v, want nil, false", ip, ok)
	}
	if ip, ok := procAddress("0000"); ok || ip != nil {
		t.Errorf("procAddress(0000) = %v, %v, want nil, false", ip, ok)
	}
	if ip, ok := procAddress("0100007F"); !ok || ip.String() != "127.0.0.1" {
		t.Errorf("procAddress(0100007F) = %v, %v, want 127.0.0.1, true", ip, ok)
	}
}

// TestListenAddressConflictsBetweenFamilies checks which addresses conflict
// across the IPv4 and IPv6 families.
func TestListenAddressConflictsBetweenFamilies(t *testing.T) {
	cases := []struct {
		name  string
		local net.IP
		want  net.IP
		wantR bool
	}{
		{"IPv4 request, IPv6 listener", net.ParseIP("::"), net.ParseIP("127.0.0.1"), true},
		{"IPv4 request, specific IPv6 listener", net.ParseIP("::1"), net.ParseIP("127.0.0.1"), false},
		{"IPv6 request, IPv4 listener", net.ParseIP("127.0.0.1"), net.ParseIP("::1"), false},
		{"IPv6 request, wildcard IPv6 listener", net.ParseIP("::"), net.ParseIP("::1"), true},
		{"IPv6 request, another IPv6 listener", net.ParseIP("2001:db8::1"), net.ParseIP("::1"), false},
		{"wildcard request", net.ParseIP("10.0.0.1"), nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := listenAddressConflicts(tc.local, tc.want); got != tc.wantR {
				t.Errorf("listenAddressConflicts(%v, %v) = %v, want %v", tc.local, tc.want, got, tc.wantR)
			}
		})
	}
}

// TestOccupantFromLsofWithoutARunner checks that occupantFromLsof returns
// nothing without a command runner.
func TestOccupantFromLsofWithoutARunner(t *testing.T) {
	if got := occupantFromLsof(Options{GOOS: "darwin"}, 17443); got != nil {
		t.Errorf("occupantFromLsof = %+v, want nil without a command runner", got)
	}
}

// TestOccupantFromLsofSkipsWithoutLsof checks that occupantFromLsof runs
// nothing when lsof is not installed.
func TestOccupantFromLsofSkipsWithoutLsof(t *testing.T) {
	ran := false
	opts := Options{
		GOOS:      "darwin",
		LookPath:  func(string) (string, error) { return "", errors.New("not found") },
		RunOutput: func(string, ...string) ([]byte, error) { ran = true; return nil, nil },
	}
	if got := occupantFromLsof(opts, 17443); got != nil {
		t.Errorf("occupantFromLsof = %+v, want nil without lsof", got)
	}
	if ran {
		t.Error("occupantFromLsof ran lsof although it could not be found")
	}
}

// TestOccupantFromLsofIgnoresAFailedQuery checks that a failed lsof query
// yields nothing while a successful one returns the listener.
func TestOccupantFromLsofIgnoresAFailedQuery(t *testing.T) {
	const table = "COMMAND   PID USER   FD   TYPE DEVICE SIZE/OFF NODE NAME\n" +
		"peers    4242 alice  5u  IPv4 0x1234      0t0  TCP 127.0.0.1:17443 (LISTEN)\n"
	query := func(err error) func(string, ...string) ([]byte, error) {
		return func(_ string, args ...string) ([]byte, error) {
			if slices.Contains(args, "-iTCP:17443") {
				return []byte(table), err
			}
			return []byte("f3\nn/usr/local/bin/peers\n"), nil
		}
	}
	opts := Options{GOOS: "darwin", RunOutput: query(errors.New("lsof failed"))}
	if got := occupantFromLsof(opts, 17443); got != nil {
		t.Errorf("occupantFromLsof = %+v, want nil for a failed query", got)
	}

	opts.RunOutput = query(nil)
	got := occupantFromLsof(opts, 17443)
	if len(got) != 1 || got[0].pid != 4242 || got[0].path != "/usr/local/bin/peers" {
		t.Fatalf("occupantFromLsof = %+v, want pid 4242 with its executable from the same output", got)
	}
}

// TestRunOccupantCommandReturnsStandardOutput checks that runOccupantCommand
// returns standard output and the command failure.
func TestRunOccupantCommandReturnsStandardOutput(t *testing.T) {
	out, err := runOccupantCommand("sh", "-c", "printf hi")
	if err != nil || string(out) != "hi" {
		t.Errorf("runOccupantCommand = %q, %v, want \"hi\", nil", out, err)
	}
	if out, err := runOccupantCommand("sh", "-c", "exit 3"); err == nil || len(out) != 0 {
		t.Errorf("runOccupantCommand(exit 3) = %q, %v, want the failure with no output", out, err)
	}
}

// TestLsofPIDWithoutAPIDColumn checks that lsof output without a PID column
// yields no pids.
func TestLsofPIDWithoutAPIDColumn(t *testing.T) {
	out := "COMMAND USER FD\nalice 5u IPv4\n"
	if pids := lsofPID(out); pids != nil {
		t.Errorf("lsofPID = %v, want nil without a PID column", pids)
	}
}

// TestAbandonInstallReportsAStopFailureWithoutADisableFailure checks that a
// failed stop and a successful disable are both reported.
func TestAbandonInstallReportsAStopFailureWithoutADisableFailure(t *testing.T) {
	opts := Options{
		GOOS:  "darwin",
		UID:   501,
		Home:  "/Users/alice",
		Level: LevelUser,
		EUID:  501,
		Run: func(name string, args ...string) ([]byte, error) {
			if slices.Contains(args, "bootout") {
				return []byte("bootout failed"), errors.New("exit status 1")
			}
			return nil, nil
		},
	}
	res := Result{}
	err := abandonInstall(opts, "gui/501", &res, false, errors.New("startup failed"))
	if err == nil {
		t.Fatal("abandonInstall returned nil")
	}
	for _, want := range []string{"the service could not be stopped", "it is disabled and will not start automatically"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if !slices.Contains(res.Commands, "launchctl disable gui/501/"+Label) {
		t.Errorf("Commands = %q, want the disable command", res.Commands)
	}
}

// TestStopAndDisableOnAnUnknownPlatform checks that stopAndDisable does nothing
// on an unsupported platform.
func TestStopAndDisableOnAnUnknownPlatform(t *testing.T) {
	stopErr, disableErr := stopAndDisable(Options{GOOS: "freebsd"}, "", &Result{})
	if stopErr != nil || disableErr != nil {
		t.Errorf("stopAndDisable = %v, %v, want nil, nil", stopErr, disableErr)
	}
}

// TestRecoveryCommandCoversPlatformsAndLevels checks the recovery command for
// each platform and service level.
func TestRecoveryCommandCoversPlatformsAndLevels(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		want string
	}{
		{
			"linux system",
			Options{GOOS: "linux", Level: LevelSystem},
			"sudo systemctl enable --now " + UnitName,
		},
		{
			"linux user",
			Options{GOOS: "linux", Level: LevelUser},
			"systemctl --user enable --now " + UnitName,
		},
		{
			"darwin system",
			Options{GOOS: "darwin", Level: LevelSystem},
			"sudo launchctl enable system/" + Label + " && sudo launchctl bootstrap system /Library/LaunchDaemons/" + Label + ".plist",
		},
		{
			"darwin user",
			Options{GOOS: "darwin", UID: 501, Home: "/Users/alice"},
			"launchctl enable gui/501/" + Label + " && launchctl bootstrap gui/501 /Users/alice/Library/LaunchAgents/" + Label + ".plist",
		},
		{"unknown platform", Options{GOOS: "freebsd"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := recoveryCommand(tc.opts, serviceDomain(tc.opts.Level == LevelSystem, tc.opts.UID)); got != tc.want {
				t.Errorf("recoveryCommand = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestServiceMainPIDFailures checks that a failed query, a missing pid and a
// zero pid each report no main pid.
func TestServiceMainPIDFailures(t *testing.T) {
	linuxErr := Options{GOOS: "linux", Run: func(string, ...string) ([]byte, error) {
		return []byte("4242\n"), errors.New("systemctl failed")
	}}
	if pid, ok := serviceMainPID(linuxErr, ""); ok || pid != 0 {
		t.Errorf("serviceMainPID(linux failure) = %d, %v, want 0, false", pid, ok)
	}

	noPID := Options{GOOS: "darwin", Run: func(string, ...string) ([]byte, error) {
		return []byte("state = running\n"), nil
	}}
	if pid, ok := serviceMainPID(noPID, "gui/501"); ok || pid != 0 {
		t.Errorf("serviceMainPID(no pid line) = %d, %v, want 0, false", pid, ok)
	}

	zeroPID := Options{GOOS: "darwin", Run: func(string, ...string) ([]byte, error) {
		return []byte("pid = 0\n"), nil
	}}
	if pid, ok := serviceMainPID(zeroPID, "gui/501"); ok || pid != 0 {
		t.Errorf("serviceMainPID(pid 0) = %d, %v, want 0, false", pid, ok)
	}

	if pid, ok := serviceMainPID(Options{GOOS: "freebsd"}, ""); ok || pid != 0 {
		t.Errorf("serviceMainPID(unknown platform) = %d, %v, want 0, false", pid, ok)
	}
}

// TestInstallDarwinReportsAnAddressThatStaysOccupied checks that when the old
// job unloads but broker.listen is still held, the installation reports the
// occupied address and removes the plist it wrote.
func TestInstallDarwinReportsAnAddressThatStaysOccupied(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	opts.StopTimeout = 5 * time.Millisecond
	writeListenConfig(t, opts, "127.0.0.1:17443")
	bootedOut := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name != "launchctl" {
			return nil, nil
		}
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("domain\n"), nil
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501/"+Label:
			if bootedOut {
				return []byte("Could not find service"), exitError(t, 113)
			}
			return []byte("pid = 4242\n"), nil
		case slices.Contains(args, "bootout"):
			bootedOut = true
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, true }
	opts.ListenProbe = func(string) error { return syscall.EADDRINUSE }

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded while broker.listen stayed occupied")
	}
	for _, want := range []string{"already in use", "the old service was unloaded and no Broker is running now", "the plist was removed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	plist := rooted(opts, "/Users/alice/Library/LaunchAgents/"+Label+".plist")
	if _, statErr := os.Stat(plist); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("plist %s exists after the failure: %v", plist, statErr)
	}
}

// TestInstallDarwinReportsAnEnableFailure checks that a failed launchctl enable
// is reported and the plist is removed.
func TestInstallDarwinReportsAnEnableFailure(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.EUID = 501
	opts.UID = 501
	opts.Home = "/Users/alice"
	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if name != "launchctl" {
			return nil, nil
		}
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501":
			return []byte("domain\n"), nil
		case len(args) == 2 && args[0] == "print" && args[1] == "gui/501/"+Label:
			return []byte("Could not find service"), exitError(t, 113)
		case slices.Contains(args, "enable"):
			return []byte("enable failed"), errors.New("exit status 1")
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 0, false }

	_, err := Install(opts)
	if err == nil {
		t.Fatal("Install succeeded although launchctl enable failed")
	}
	for _, want := range []string{"cannot run launchctl enable", "no Broker is running now", "the plist was removed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if slices.ContainsFunc(cmds, func(cmd string) bool { return strings.Contains(cmd, "bootstrap") }) {
		t.Errorf("commands = %q, want no bootstrap after enable failed", cmds)
	}
}

// TestLaunchctlDetail checks the detail launchctlDetail extracts from output
// and errors.
func TestLaunchctlDetail(t *testing.T) {
	cases := []struct {
		name string
		err  error
		out  []byte
		want string
	}{
		{"error without output", errors.New("boom"), nil, "boom"},
		{"error with blank output", errors.New("boom"), []byte("  \n"), "boom"},
		{"first output line", nil, []byte("first line\nsecond line\n"), "first line"},
		{"no detail", nil, []byte("   "), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := launchctlDetail(tc.err, tc.out); got != tc.want {
				t.Errorf("launchctlDetail = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestInstallHintForTheSystemLevel checks the install hint for the system and
// user levels.
func TestInstallHintForTheSystemLevel(t *testing.T) {
	if got, want := installHint(Options{Level: LevelSystem}), "sudo peers service install"; got != want {
		t.Errorf("installHint(system) = %q, want %q", got, want)
	}
	if got, want := installHint(Options{}), "peers service install"; got != want {
		t.Errorf("installHint(user) = %q, want %q", got, want)
	}
}

// TestListenProbeDefaultsToConfigProbeListen checks that listenProbe falls back
// to config.ProbeListen.
func TestListenProbeDefaultsToConfigProbeListen(t *testing.T) {
	got := listenProbe(Options{})
	if reflect.ValueOf(got).Pointer() != reflect.ValueOf(config.ProbeListen).Pointer() {
		t.Error("listenProbe without a callback did not return config.ProbeListen")
	}
}

// TestReadinessTimeoutUsesTheDefaultBound checks that the readiness wait uses
// the default bound without an override and honours a positive one.
func TestReadinessTimeoutUsesTheDefaultBound(t *testing.T) {
	opts := baseOptions(t)
	opts.ReadyTimeout = 0
	if got := readinessTimeout(opts); got != readyBound {
		t.Errorf("readinessTimeout without an override = %v, want %v", got, readyBound)
	}
	opts.ReadyTimeout = time.Second
	if got := readinessTimeout(opts); got != time.Second {
		t.Errorf("readinessTimeout with a one-second override = %v, want 1s", got)
	}
}

// TestWaitReadyWithoutAProbeFails checks that the readiness wait reports a
// missing probe instead of falling back to one of its own.
func TestWaitReadyWithoutAProbeFails(t *testing.T) {
	opts := baseOptions(t)
	opts.Ready = nil
	state, err := waitReady(opts, "", time.Now())
	if err == nil || !strings.Contains(err.Error(), "no readiness probe was given") {
		t.Fatalf("waitReady = %+v, %v, want the missing-probe error", state, err)
	}
	if state != (ReadyState{}) {
		t.Errorf("state = %+v, want the zero value after a missing probe", state)
	}
}

// TestServiceManagerStateReportsMissingFields checks that a state output
// without fields and an unsupported platform are each reported.
func TestServiceManagerStateReportsMissingFields(t *testing.T) {
	darwin := Options{GOOS: "darwin", Run: func(string, ...string) ([]byte, error) {
		return []byte("nothing useful\n"), nil
	}}
	if _, err := serviceManagerState(darwin, "gui/501"); err == nil || !strings.Contains(err.Error(), "printed no state or last exit code") {
		t.Errorf("serviceManagerState(darwin) error = %v, want the missing-fields failure", err)
	}
	if _, err := serviceManagerState(Options{GOOS: "freebsd"}, ""); err == nil || !strings.Contains(err.Error(), "cannot read the service manager state") {
		t.Errorf("serviceManagerState(unknown) error = %v, want the platform failure", err)
	}
}

// TestStartupFailureReasonIgnoresAJournalFailure checks that a journal query
// that fails yields no reason, while the same output without the error yields
// the record's cause.
func TestStartupFailureReasonIgnoresAJournalFailure(t *testing.T) {
	since := time.Now().Add(-time.Minute)
	record := `{"time":"` + time.Now().Format(time.RFC3339Nano) + `","event":"startup_failed","error":"the real cause"}`
	var called bool
	opts := Options{GOOS: "linux", Run: func(name string, args ...string) ([]byte, error) {
		if name != "journalctl" {
			t.Errorf("Run(%q), want journalctl", name)
		}
		called = true
		return []byte(record), errors.New("journalctl failed")
	}}
	if got := startupFailureReason(opts, since); got != "" {
		t.Errorf("startupFailureReason = %q, want an empty reason when the query fails", got)
	}
	if !called {
		t.Error("startupFailureReason did not query the journal")
	}

	opts.Run = func(string, ...string) ([]byte, error) {
		return []byte(record), nil
	}
	if got := startupFailureReason(opts, since); got != "the real cause" {
		t.Errorf("startupFailureReason = %q, want the record's cause", got)
	}
}

// TestLastStartupFailureSkipsUnusableRecords checks that unusable records are
// skipped and the most recent usable cause is returned.
func TestLastStartupFailureSkipsUnusableRecords(t *testing.T) {
	since := time.Now()
	at := func(offset time.Duration) string {
		return since.Add(offset).Format(time.RFC3339Nano)
	}
	log := strings.Join([]string{
		`{"time":"` + at(3*time.Second) + `","event":"startup_failed","error":"the real cause"}`,
		`{"startup_failed"`,
		`{"time":"` + at(2*time.Second) + `","event":"startup_ok","error":"wrong event"}`,
		`{"time":"` + at(time.Second) + `","event":"startup_failed"}`,
	}, "\n")
	if got := lastStartupFailure(log, since); got != "the real cause" {
		t.Errorf("lastStartupFailure = %q, want the most recent usable record", got)
	}
}

// TestRootedWithoutARoot checks that rooted prefixes a path only when a root is
// set.
func TestRootedWithoutARoot(t *testing.T) {
	if got := rooted(Options{}, "/etc/peers/config.yaml"); got != "/etc/peers/config.yaml" {
		t.Errorf("rooted without a root = %q, want the path unchanged", got)
	}
	if got := rooted(Options{Root: "/tmp/root"}, "/etc/peers/config.yaml"); got != "/tmp/root/etc/peers/config.yaml" {
		t.Errorf("rooted with a root = %q, want the path under the root", got)
	}
}

// TestWriteUnitRejectsAnUnsupportedPlatform checks that writeUnit refuses a
// platform without a unit path.
func TestWriteUnitRejectsAnUnsupportedPlatform(t *testing.T) {
	if _, err := writeUnit(Options{GOOS: "freebsd"}); err == nil || !strings.Contains(err.Error(), `cannot find the unit path on platform "freebsd"`) {
		t.Fatalf("writeUnit error = %v, want the unit path failure", err)
	}
}

// TestWriteUnitReportsAnInvalidExecutable checks that an executable with a
// control character is refused.
func TestWriteUnitReportsAnInvalidExecutable(t *testing.T) {
	opts := baseOptions(t)
	opts.Exe = "/usr/local/bin/bad\x01dir/peers"
	if _, err := writeUnit(opts); err == nil || !strings.Contains(err.Error(), "control character") {
		t.Fatalf("writeUnit error = %v, want the control character rejection", err)
	}
}

// TestWriteUnitReportsAnUnreadablePlist checks that an unreadable existing
// plist is reported.
func TestWriteUnitReportsAnUnreadablePlist(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Home = "/Users/alice"
	opts.Exe = "/usr/local/bin/peers"
	plist := rooted(opts, filepath.Join(opts.Home, "Library", "LaunchAgents", Label+".plist"))
	if err := os.MkdirAll(plist, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := writeUnit(opts); err == nil || !strings.Contains(err.Error(), "cannot read the environment variables") {
		t.Fatalf("writeUnit error = %v, want the plist read failure", err)
	}
}

// TestWriteUnitReportsAnUnwritableDefinition checks that a unit path that
// cannot be written is reported.
func TestWriteUnitReportsAnUnwritableDefinition(t *testing.T) {
	opts := baseOptions(t)
	path, err := unitPath(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(rooted(opts, path), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := writeUnit(opts); err == nil || !strings.Contains(err.Error(), "cannot install") {
		t.Fatalf("writeUnit error = %v, want the atomic write failure", err)
	}
}

// TestCreateConfigWithFailures checks the directory and open failures of
// createConfigWith.
func TestCreateConfigWithFailures(t *testing.T) {
	t.Run("directory", func(t *testing.T) {
		opts := baseOptions(t)
		alice := filepath.Join(opts.Root, "home", "alice")
		if err := os.MkdirAll(alice, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(alice, ".peers"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		opened := false
		open := func(path string) (*os.File, error) {
			opened = true
			return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		}
		res := Result{}
		err := createConfigWith(opts, &res, -1, 0o600, open)
		if err == nil || !strings.Contains(err.Error(), "cannot create the configuration directory") {
			t.Fatalf("createConfigWith error = %v, want the directory failure", err)
		}
		if opened {
			t.Error("createConfigWith opened the file after the directory failed")
		}
	})

	t.Run("open", func(t *testing.T) {
		opts := baseOptions(t)
		openErr := errors.New("open exploded")
		open := func(string) (*os.File, error) { return nil, openErr }
		res := Result{}
		err := createConfigWith(opts, &res, -1, 0o600, open)
		if err == nil || !errors.Is(err, openErr) || !strings.Contains(err.Error(), "cannot create the configuration file") {
			t.Fatalf("createConfigWith error = %v, want the open failure", err)
		}
		if got, want := res.ConfigPath, configFilePath(opts); got != want {
			t.Errorf("ConfigPath = %q, want %q", got, want)
		}
	})
}

// TestCreateConfigRemovesTheFileWhenOwnershipFails checks that a failed
// ownership change removes the new configuration file.
func TestCreateConfigRemovesTheFileWhenOwnershipFails(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.Chown = func(string, int, int) error { return errors.New("chown refused") }
	open := func(path string) (*os.File, error) {
		return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o660)
	}
	res := Result{}
	err := createConfigWith(opts, &res, 4242, 0o660, open)
	if err == nil || !strings.Contains(err.Error(), "cannot set the owner of the configuration file") {
		t.Fatalf("createConfigWith error = %v, want the ownership failure", err)
	}
	if _, statErr := os.Stat(rooted(opts, configFilePath(opts))); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("configuration file exists after the ownership failure: %v", statErr)
	}
}

// TestCreateConfigRemovesTheFileWhenTheModeFails checks that a failed mode
// change removes the new configuration file.
func TestCreateConfigRemovesTheFileWhenTheModeFails(t *testing.T) {
	opts := baseOptions(t)
	opts.Chmod = func(string, fs.FileMode) error { return errors.New("chmod refused") }
	open := func(path string) (*os.File, error) {
		return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	}
	res := Result{}
	err := createConfigWith(opts, &res, -1, 0o600, open)
	if err == nil || !strings.Contains(err.Error(), "cannot set the mode of the configuration file") {
		t.Fatalf("createConfigWith error = %v, want the mode failure", err)
	}
	if _, statErr := os.Stat(rooted(opts, configFilePath(opts))); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("configuration file exists after the mode failure: %v", statErr)
	}
}

// TestSetConfigOwnerUsesTheRealChown checks that the default owner change goes
// through os.Chown, which a process without root is refused.
func TestSetConfigOwnerUsesTheRealChown(t *testing.T) {
	skipUnlessPermissionDenied(t)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := setConfigOwner(Options{}, path, os.Getgid())
	if !errors.Is(err, fs.ErrPermission) {
		t.Errorf("setConfigOwner error = %v, want a permission failure", err)
	}
}

// TestCheckTempBinaryWithoutComparablePaths checks that checkTempBinary passes
// without a temp dir or with incomparable paths.
func TestCheckTempBinaryWithoutComparablePaths(t *testing.T) {
	if err := checkTempBinary(Options{}); err != nil {
		t.Errorf("checkTempBinary without a temp dir = %v, want nil", err)
	}
	if err := checkTempBinary(Options{TempDir: "/tmp", Exe: "relative/peers"}); err != nil {
		t.Errorf("checkTempBinary with incomparable paths = %v, want nil", err)
	}
}

// TestWriteFileAtomicReportsAnUnusableDirectory checks that writeFileAtomic
// reports a directory it cannot write in.
func TestWriteFileAtomicReportsAnUnusableDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "file")
	err := writeFileAtomic(path, "content", 0o644)
	if err == nil || !strings.Contains(err.Error(), "cannot create a temporary file") {
		t.Fatalf("writeFileAtomic error = %v, want the temporary file failure", err)
	}
}

// TestLocalSocketPathFollowsTheResolvedRuntimeDir checks that the user socket
// follows the resolved runtime directory, including the fallback location, and
// that the system sockets use the fixed system paths.
func TestLocalSocketPathFollowsTheResolvedRuntimeDir(t *testing.T) {
	old := runtimeDirFor
	runtimeDirFor = func(euid int) string {
		if euid == 4321 {
			return "/run/user/4321/peers"
		}
		return "/tmp/peers-" + strconv.Itoa(euid)
	}
	t.Cleanup(func() { runtimeDirFor = old })

	fallback := baseOptions(t)
	fallback.EUID = 4321
	if got, want := localSocketPath(fallback), "/run/user/4321/peers/broker.sock"; got != want {
		t.Errorf("localSocketPath(fallback) = %q, want %q", got, want)
	}

	preferred := baseOptions(t)
	preferred.EUID = 1000
	if got, want := localSocketPath(preferred), "/tmp/peers-1000/broker.sock"; got != want {
		t.Errorf("localSocketPath(preferred) = %q, want %q", got, want)
	}

	system := baseOptions(t)
	system.Level = LevelSystem
	system.EUID = 0
	if got, want := localSocketPath(system), "/run/peers/broker.sock"; got != want {
		t.Errorf("localSocketPath(system linux) = %q, want %q", got, want)
	}
	system.GOOS = "darwin"
	if got, want := localSocketPath(system), "/var/run/peers/broker.sock"; got != want {
		t.Errorf("localSocketPath(system darwin) = %q, want %q", got, want)
	}
}

// TestRuntimeDirForFollowsConfig checks that the runtime directory resolves
// through config.RuntimeDir.
func TestRuntimeDirForFollowsConfig(t *testing.T) {
	for _, euid := range []int{0, 1000, 4321} {
		if got, want := runtimeDirFor(euid), config.RuntimeDir(euid); got != want {
			t.Errorf("runtimeDirFor(%d) = %q, want config.RuntimeDir %q", euid, got, want)
		}
	}
}

// connectedUnixPeer returns one end of a connected Unix stream socket pair. The
// other end stays open so the peer credentials the kernel reports exist.
func connectedUnixPeer(t *testing.T) *net.UnixConn {
	t.Helper()
	sock := shortProbeSocket(t)
	lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatalf("listen on %s: %v", sock, err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	client, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatalf("dial %s: %v", sock, err)
	}
	t.Cleanup(func() { _ = client.Close() })

	peer, err := lis.AcceptUnix()
	if err != nil {
		t.Fatalf("accept on %s: %v", sock, err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	return peer
}

// TestSocketPeerPIDReportsThePeerProcess pins the pid the kernel reports for
// the other end of a connected socket.
func TestSocketPeerPIDReportsThePeerProcess(t *testing.T) {
	conn := connectedUnixPeer(t)

	pid, err := socketPeerPID(conn)
	if err != nil {
		t.Fatalf("socketPeerPID: %v", err)
	}
	if want := os.Getpid(); pid != want {
		t.Errorf("socketPeerPID = %d, want the peer process's pid %d", pid, want)
	}
	if pid <= 1 {
		t.Errorf("socketPeerPID = %d, want a pid above 1", pid)
	}
}

// TestSocketPeerPIDReportsAClosedSocket checks that a socket whose descriptor
// is gone yields the raw connection error, not a pid.
func TestSocketPeerPIDReportsAClosedSocket(t *testing.T) {
	sock := shortProbeSocket(t)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen on %s: %v", sock, err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial %s: %v", sock, err)
	}
	uc := conn.(*net.UnixConn)
	if err := uc.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	pid, err := socketPeerPID(uc)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("socketPeerPID error = %v, want net.ErrClosed", err)
	}
	if pid != 0 {
		t.Errorf("socketPeerPID = %d, want 0 when the socket is closed", pid)
	}
}

// withExecutable makes defaultOptions see path as the process's executable.
func withExecutable(t *testing.T, path string) {
	t.Helper()
	orig := executablePath
	executablePath = func() (string, error) { return path, nil }
	t.Cleanup(func() { executablePath = orig })
}

// TestDefaultOptionsResolvesAProgramNameLink checks that a process started
// through a peers-broker link records the client binary the link points at.
func TestDefaultOptionsResolvesAProgramNameLink(t *testing.T) {
	dir := t.TempDir()
	client := filepath.Join(dir, "peers")
	if err := os.WriteFile(client, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "peers-broker")
	if err := os.Symlink("peers", link); err != nil {
		t.Fatal(err)
	}
	withExecutable(t, link)

	opts, err := defaultOptions(LevelUser, "/home/alice")
	if err != nil {
		t.Fatalf("defaultOptions: %v", err)
	}
	want, err := filepath.EvalSymlinks(client)
	if err != nil {
		t.Fatal(err)
	}
	if opts.Exe != want {
		t.Errorf("Exe = %q, want the client binary %q", opts.Exe, want)
	}
}

// TestDefaultOptionsKeepsAnOrdinaryExecutable checks that an executable whose
// name is not a program name stays as it is.
func TestDefaultOptionsKeepsAnOrdinaryExecutable(t *testing.T) {
	dir := t.TempDir()
	exe := filepath.Join(dir, "peers")
	if err := os.WriteFile(exe, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	withExecutable(t, exe)

	opts, err := defaultOptions(LevelUser, "/home/alice")
	if err != nil {
		t.Fatalf("defaultOptions: %v", err)
	}
	if opts.Exe != exe {
		t.Errorf("Exe = %q, want %q", opts.Exe, exe)
	}
}

// TestDefaultOptionsReportsAnUnlocatableExecutable checks that a failing
// executable lookup names itself.
func TestDefaultOptionsReportsAnUnlocatableExecutable(t *testing.T) {
	orig := executablePath
	executablePath = func() (string, error) { return "", errors.New("no such process") }
	t.Cleanup(func() { executablePath = orig })

	_, err := defaultOptions(LevelUser, "/home/alice")
	if err == nil || !strings.Contains(err.Error(), "cannot locate the executable") {
		t.Fatalf("defaultOptions error = %v, want the executable lookup failure", err)
	}
}

// clientUnderRoot writes an executable client binary at path under opts' test
// root and makes it the options' client binary.
func clientUnderRoot(t *testing.T, opts *Options, path string) string {
	t.Helper()
	fsPath := rooted(*opts, path)
	if err := os.MkdirAll(filepath.Dir(fsPath), 0o755); err != nil {
		t.Fatalf("create the client directory: %v", err)
	}
	if err := os.WriteFile(fsPath, []byte("binary"), 0o755); err != nil {
		t.Fatalf("write the client: %v", err)
	}
	opts.Exe = path
	return fsPath
}

// assertProgramNameLinks checks that peers-broker and peers-relay beside client
// are relative symbolic links to peers.
func assertProgramNameLinks(t *testing.T, client string) {
	t.Helper()
	for _, name := range []string{"peers-broker", "peers-relay"} {
		link := filepath.Join(filepath.Dir(client), name)
		target, err := os.Readlink(link)
		if err != nil {
			t.Fatalf("readlink %s: %v", link, err)
		}
		if target != "peers" {
			t.Errorf("%s -> %q, want %q", link, target, "peers")
		}
	}
}

// inode returns the inode of path without following a symbolic link.
func inode(t *testing.T, path string) uint64 {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("no stat information for %s", path)
	}
	return st.Ino
}

// darwinUserRun is the launchctl stand-in of a user-level install or upgrade:
// the service starts on bootstrap and is unknown until then.
func darwinUserRun(t *testing.T, started *bool, domain string, label func() string) func(string, ...string) ([]byte, error) {
	t.Helper()
	return func(name string, args ...string) ([]byte, error) {
		target := domain + "/" + label()
		switch {
		case len(args) == 2 && args[0] == "print" && args[1] == domain:
			return []byte("com.apple.launchd\n"), nil
		case len(args) == 2 && args[0] == "print" && args[1] == target:
			if *started {
				return []byte("state = running\n\tpid = 4242\n"), nil
			}
			return []byte("Could not find service"), exitError(t, 113)
		case len(args) > 0 && args[0] == "bootout":
			return nil, exitError(t, 3)
		case len(args) > 0 && args[0] == "bootstrap":
			*started = true
		}
		return nil, nil
	}
}

// TestInstallCreatesProgramNameLinks checks that a Broker and a relay
// installation, on Linux and macOS at the user level, leave peers-broker and
// peers-relay beside the client binary as relative links to peers.
func TestInstallCreatesProgramNameLinks(t *testing.T) {
	cases := []struct {
		name   string
		kind   Kind
		darwin bool
	}{
		{"linux broker", KindBroker, false},
		{"darwin broker", KindBroker, true},
		{"linux relay", KindRelay, false},
		{"darwin relay", KindRelay, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			goos := "linux"
			if tc.darwin {
				goos = "darwin"
			}
			var opts Options
			if tc.kind == KindRelay {
				opts = relayOptions(t, LevelUser, goos)
			} else {
				opts = baseOptions(t)
				if tc.darwin {
					opts.GOOS = "darwin"
					opts.EUID = 501
					opts.UID = 501
					opts.Home = "/Users/alice"
				}
			}
			opts.Kind = tc.kind
			opts.EnsureLinks = nil
			clientPath := "/opt/peers/peers"
			if tc.darwin {
				clientPath = "/Users/alice/.local/bin/peers"
			}
			client := clientUnderRoot(t, &opts, clientPath)

			started := false
			if tc.darwin {
				kindOpts := opts
				opts.Run = darwinUserRun(t, &started, "gui/501", func() string { return DefinitionName(kindOpts) })
			} else {
				var cmds []string
				opts.Run = recordCommandsUntil(&cmds, &started, "restart")
			}
			opts.Ready = readyAfterStart(&started)

			if _, err := Install(opts); err != nil {
				t.Fatalf("Install: %v", err)
			}
			assertProgramNameLinks(t, client)
		})
	}
}

// TestInstallSystemCreatesProgramNameLinksBesideTheResolvedBinary checks that a
// system installation creates the links in the directory of the resolved
// binary, not in the directory it was started from.
func TestInstallSystemCreatesProgramNameLinksBesideTheResolvedBinary(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	const (
		started  = "/usr/local/bin/peers"
		resolved = "/opt/peers/peers"
	)
	opts.Exe = started
	opts.EnsureLinks = nil
	opts.EvalSymlinks = func(string) (string, error) { return resolved, nil }
	resolvedFS := rooted(opts, resolved)
	if err := os.MkdirAll(filepath.Dir(resolvedFS), 0o755); err != nil {
		t.Fatalf("create the resolved directory: %v", err)
	}
	if err := os.WriteFile(resolvedFS, []byte("binary"), 0o755); err != nil {
		t.Fatalf("write the resolved binary: %v", err)
	}
	var cmds []string
	isStarted := false
	opts.Run = recordCommandsUntil(&cmds, &isStarted, "restart")
	opts.Ready = readyAfterStart(&isStarted)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	assertProgramNameLinks(t, resolvedFS)
	if _, err := os.Lstat(rooted(opts, "/usr/local/bin/peers-broker")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a link was created beside the started path: %v", err)
	}
}

// TestInstallCallsEnsureLinksWithTheClientBinary checks that Install asks the
// seam about the client binary it finally records, after a system-level
// resolution.
func TestInstallCallsEnsureLinksWithTheClientBinary(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.Exe = "/usr/local/bin/peers"
	opts.EvalSymlinks = func(string) (string, error) { return "/opt/peers/peers", nil }
	var got string
	opts.EnsureLinks = func(client string) error { got = client; return nil }
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got != "/opt/peers/peers" {
		t.Errorf("EnsureLinks was called with %q, want the resolved client binary %q", got, "/opt/peers/peers")
	}
}

// TestInstallRefusesARegularFileAtAProgramNameLink checks that a regular file
// where a link belongs fails a Broker and a relay installation before any
// state changes, leaving the file and the filesystem as they were.
func TestInstallRefusesARegularFileAtAProgramNameLink(t *testing.T) {
	cases := []struct {
		name string
		kind Kind
	}{
		{"broker", KindBroker},
		{"relay", KindRelay},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var opts Options
			if tc.kind == KindRelay {
				opts = relayOptions(t, LevelUser, "linux")
			} else {
				opts = baseOptions(t)
			}
			opts.Kind = tc.kind
			opts.EnsureLinks = nil
			client := clientUnderRoot(t, &opts, "/opt/peers/peers")
			const original = "not a link\n"
			blocked := filepath.Join(filepath.Dir(client), "peers-relay")
			if err := os.WriteFile(blocked, []byte(original), 0o644); err != nil {
				t.Fatalf("write the blocking file: %v", err)
			}
			var cmds []string
			opts.Run = recordCommands(&cmds)

			_, err := Install(opts)
			if err == nil || !strings.Contains(err.Error(), "cannot install the service") || !strings.Contains(err.Error(), "peers-relay") {
				t.Fatalf("Install error = %v, want a refusal naming peers-relay", err)
			}
			if got := mustReadFile(t, blocked); got != original {
				t.Errorf("blocking file = %q, want it left as %q", got, original)
			}
			if len(cmds) != 0 {
				t.Errorf("commands = %q, want none before the links exist", cmds)
			}
			configPath, unit, err := installPaths(opts)
			if err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{configPath, unit} {
				if _, statErr := os.Lstat(rooted(opts, path)); !errors.Is(statErr, fs.ErrNotExist) {
					t.Errorf("%s exists after the refusal: %v", path, statErr)
				}
			}
		})
	}
}

// TestInstallSystemRefusesALinkConflictBeforeCreatingTheGroup checks that a
// system installation refused for a regular file at a program-name link creates
// no administration group, configuration file or definition and runs no command.
func TestInstallSystemRefusesALinkConflictBeforeCreatingTheGroup(t *testing.T) {
	opts := baseOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.GroupGID = nil // exercise the platform lookup; it must not be reached
	opts.EnsureLinks = nil
	client := clientUnderRoot(t, &opts, "/opt/peers/peers")
	const original = "not a link\n"
	blocked := filepath.Join(filepath.Dir(client), "peers-broker")
	if err := os.WriteFile(blocked, []byte(original), 0o644); err != nil {
		t.Fatalf("write the blocking file: %v", err)
	}
	var cmds []string
	opts.Run = recordCommands(&cmds)

	res, err := Install(opts)
	if err == nil || !strings.Contains(err.Error(), "peers-broker") {
		t.Fatalf("Install error = %v, want a refusal naming peers-broker", err)
	}
	if res.AdminGroupCreated || res.AdminGroup != "" {
		t.Errorf("AdminGroup = %q, created = %v, want no group", res.AdminGroup, res.AdminGroupCreated)
	}
	if _, statErr := os.Lstat(rooted(opts, adminGroupRecordPath)); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the administration group was recorded after the refusal: %v", statErr)
	}
	for _, cmd := range cmds {
		if strings.HasPrefix(cmd, "getent") || strings.HasPrefix(cmd, "groupadd") {
			t.Errorf("commands = %q, want no group command before the links exist", cmds)
		}
	}
	if len(cmds) != 0 {
		t.Errorf("commands = %q, want none before the links exist", cmds)
	}
}

// installPaths returns the configuration file and definition path Install
// would write for opts' level and kind.
func installPaths(opts Options) (configPath, unit string, err error) {
	if opts.Kind == KindRelay {
		if opts.Relay.Paths == nil {
			return "", "", errors.New("no relay paths")
		}
		configPath = opts.Relay.Paths(opts.EUID).ConfigFile
	} else {
		configPath = configFilePath(opts)
	}
	unit, err = unitPath(opts)
	return configPath, unit, err
}

// TestInstallReplacesAnotherLinkAndKeepsAnIdenticalOne checks that an existing
// link to another file is replaced while a link already naming the client is
// left with the same inode.
func TestInstallReplacesAnotherLinkAndKeepsAnIdenticalOne(t *testing.T) {
	opts := baseOptions(t)
	opts.EnsureLinks = nil
	client := clientUnderRoot(t, &opts, "/opt/peers/peers")
	brokerLink := filepath.Join(filepath.Dir(client), "peers-broker")
	if err := os.Symlink("other", brokerLink); err != nil {
		t.Fatalf("pre-create the wrong link: %v", err)
	}
	var cmds []string
	started := false
	opts.Run = recordCommandsUntil(&cmds, &started, "restart")
	opts.Ready = readyAfterStart(&started)

	if _, err := Install(opts); err != nil {
		t.Fatalf("first Install: %v", err)
	}
	if target, err := os.Readlink(brokerLink); err != nil || target != "peers" {
		t.Fatalf("%s -> %q, %v; want the replaced link to %q", brokerLink, target, err, "peers")
	}
	relayLink := filepath.Join(filepath.Dir(client), "peers-relay")
	brokerIno, relayIno := inode(t, brokerLink), inode(t, relayLink)

	if _, err := Install(opts); err != nil {
		t.Fatalf("second Install: %v", err)
	}
	if got := inode(t, brokerLink); got != brokerIno {
		t.Errorf("peers-broker inode changed from %d to %d; a correct link was rewritten", brokerIno, got)
	}
	if got := inode(t, relayLink); got != relayIno {
		t.Errorf("peers-relay inode changed from %d to %d; a correct link was rewritten", relayIno, got)
	}
}
