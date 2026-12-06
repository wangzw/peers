package service

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// processExitWait only decides how long a wait that will never complete takes
// to fail; the success path never spends this time.
const processExitWait = 30 * time.Second

// TestRewriteDefinitions checks that each installed definition is replaced with
// this binary's format in its own mode, that a drop-in and a plist's
// EnvironmentVariables survive, and that only Linux reloads the unit database.
func TestRewriteDefinitions(t *testing.T) {
	cases := []struct {
		name    string
		darwin  bool
		system  bool
		path    string
		unit    func(Options) (string, error)
		wantCmd string
	}{
		{
			name:    "linux user",
			path:    "home/alice/.config/systemd/user/peers.service",
			unit:    func(opts Options) (string, error) { return SystemdUserUnit(opts.Exe) },
			wantCmd: "systemctl --user daemon-reload",
		},
		{
			name:    "linux system",
			system:  true,
			path:    "etc/systemd/system/peers.service",
			unit:    func(opts Options) (string, error) { return SystemdSystemUnit(opts.Exe) },
			wantCmd: "systemctl daemon-reload",
		},
		{
			name:   "darwin user",
			darwin: true,
			path:   "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
			unit: func(opts Options) (string, error) {
				return LaunchAgentPlist(opts.Exe, "/Users/alice/Library/Logs/peers/broker.log")
			},
		},
		{
			name:   "darwin system",
			darwin: true,
			system: true,
			path:   "Library/LaunchDaemons/io.github.wangzw.peers.plist",
			unit:   func(opts Options) (string, error) { return LaunchDaemonPlist(opts.Exe) },
		},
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
			}
			var cmds []string
			opts.Run = recordCommands(&cmds)

			rendered, err := tc.unit(opts)
			if err != nil {
				t.Fatalf("render the definition: %v", err)
			}
			old := "stale definition\n"
			if tc.darwin {
				const env = "\t<key>EnvironmentVariables</key>\n\t<dict>\n" +
					"\t\t<key>HTTPS_PROXY</key>\n\t\t<string>http://proxy.example:8080</string>\n" +
					"\t</dict>\n"
				old = strings.Replace(rendered, "</dict>\n</plist>", env+"</dict>\n</plist>", 1)
			}
			fsPath := writeRootedFile(t, opts, tc.path, old, 0o640)

			dropIn := filepath.Join(filepath.Dir(fsPath), UnitName+".d", "proxy.conf")
			if !tc.darwin {
				if err := os.MkdirAll(filepath.Dir(dropIn), 0o755); err != nil {
					t.Fatalf("create the drop-in directory: %v", err)
				}
				if err := os.WriteFile(dropIn, []byte("drop in\n"), 0o644); err != nil {
					t.Fatalf("write the drop-in: %v", err)
				}
			}

			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}

			want := rendered
			if tc.darwin {
				want = withPlistEnvironment(rendered, []plistEnvironmentEntry{
					{Name: "HTTPS_PROXY", Value: "http://proxy.example:8080"},
				})
			}
			if got := mustReadFile(t, fsPath); got != want {
				t.Errorf("definition = %q, want %q", got, want)
			}
			assertMode(t, fsPath, 0o640)
			if !tc.darwin {
				if got := mustReadFile(t, dropIn); got != "drop in\n" {
					t.Errorf("drop-in = %q, want it left untouched as %q", got, "drop in\n")
				}
			}
			if tc.darwin {
				if len(cmds) != 0 {
					t.Errorf("commands = %q, want none on macOS", cmds)
				}
			} else if wantCmds := []string{tc.wantCmd}; !slices.Equal(cmds, wantCmds) {
				t.Errorf("commands = %q, want %q", cmds, wantCmds)
			}
			assertNoInstallTempFiles(t, filepath.Dir(fsPath))
		})
	}
}

// TestRewriteDefinitionsCoversBothKinds checks that a level's Broker and relay
// definitions are each rewritten in their own kind's format, keep their mode,
// leave a drop-in beside either unit untouched, and that only Linux reloads the
// unit database.
func TestRewriteDefinitionsCoversBothKinds(t *testing.T) {
	cases := []struct {
		name       string
		darwin     bool
		system     bool
		brokerPath string
		relayPath  string
		broker     func(Options) (string, error)
		relay      func(Options) (string, error)
		wantCmd    string
	}{
		{
			name:       "linux user",
			brokerPath: "home/alice/.config/systemd/user/peers.service",
			relayPath:  "home/alice/.config/systemd/user/peers-relay.service",
			broker:     func(opts Options) (string, error) { return SystemdUserUnit(opts.Exe) },
			relay:      func(opts Options) (string, error) { return RelaySystemdUserUnit(opts.Exe) },
			wantCmd:    "systemctl --user daemon-reload",
		},
		{
			name:       "linux system",
			system:     true,
			brokerPath: "etc/systemd/system/peers.service",
			relayPath:  "etc/systemd/system/peers-relay.service",
			broker:     func(opts Options) (string, error) { return SystemdSystemUnit(opts.Exe) },
			relay:      func(opts Options) (string, error) { return RelaySystemdSystemUnit(opts.Exe) },
			wantCmd:    "systemctl daemon-reload",
		},
		{
			name:       "darwin user",
			darwin:     true,
			brokerPath: "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
			relayPath:  "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.relay.plist",
			broker: func(opts Options) (string, error) {
				return LaunchAgentPlist(opts.Exe, "/Users/alice/Library/Logs/peers/broker.log")
			},
			relay: func(opts Options) (string, error) {
				return RelayLaunchAgentPlist(opts.Exe, "/Users/alice/Library/Logs/peers/relay.log")
			},
		},
		{
			name:       "darwin system",
			darwin:     true,
			system:     true,
			brokerPath: "Library/LaunchDaemons/io.github.wangzw.peers.plist",
			relayPath:  "Library/LaunchDaemons/io.github.wangzw.peers.relay.plist",
			broker:     func(opts Options) (string, error) { return LaunchDaemonPlist(opts.Exe) },
			relay:      func(opts Options) (string, error) { return RelayLaunchDaemonPlist(opts.Exe) },
		},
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
			}
			var cmds []string
			opts.Run = recordCommands(&cmds)
			opts.Relay = relayRewriteHooks(opts.Level, opts.Home, opts.GOOS, func(string) (bool, error) { return true, nil }, nil)

			brokerRendered, err := tc.broker(opts)
			if err != nil {
				t.Fatalf("render the Broker definition: %v", err)
			}
			relayRendered, err := tc.relay(opts)
			if err != nil {
				t.Fatalf("render the relay definition: %v", err)
			}
			brokerWant, relayWant := brokerRendered, relayRendered
			brokerOld, relayOld := "stale broker\n", "stale relay\n"
			if tc.darwin {
				brokerEnv := []plistEnvironmentEntry{{Name: "HTTPS_PROXY", Value: "http://proxy.example:8080"}}
				relayEnv := []plistEnvironmentEntry{{Name: "NO_PROXY", Value: "localhost"}}
				brokerOld = plistWithEnvironment(brokerRendered, brokerEnv)
				relayOld = plistWithEnvironment(relayRendered, relayEnv)
				brokerWant = withPlistEnvironment(brokerRendered, brokerEnv)
				relayWant = withPlistEnvironment(relayRendered, relayEnv)
			}
			brokerFS := writeRootedFile(t, opts, tc.brokerPath, brokerOld, 0o640)
			relayFS := writeRootedFile(t, opts, tc.relayPath, relayOld, 0o600)

			dropIns := map[string]string{}
			if !tc.darwin {
				for _, path := range []string{tc.brokerPath, tc.relayPath} {
					name := filepath.Base(path) + ".d"
					dropInPath := filepath.Join(filepath.Dir(rooted(opts, path)), name, "proxy.conf")
					if err := os.MkdirAll(filepath.Dir(dropInPath), 0o755); err != nil {
						t.Fatalf("create the drop-in directory: %v", err)
					}
					if err := os.WriteFile(dropInPath, []byte("drop in\n"), 0o644); err != nil {
						t.Fatalf("write the drop-in: %v", err)
					}
					dropIns[dropInPath] = "drop in\n"
				}
			}

			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}

			if got := mustReadFile(t, brokerFS); got != brokerWant {
				t.Errorf("Broker definition = %q, want %q", got, brokerWant)
			}
			if got := mustReadFile(t, relayFS); got != relayWant {
				t.Errorf("relay definition = %q, want %q", got, relayWant)
			}
			assertMode(t, brokerFS, 0o640)
			assertMode(t, relayFS, 0o600)
			for path, want := range dropIns {
				if got := mustReadFile(t, path); got != want {
					t.Errorf("drop-in %s = %q, want it left untouched as %q", path, got, want)
				}
			}
			if tc.darwin {
				if len(cmds) != 0 {
					t.Errorf("commands = %q, want none on macOS", cmds)
				}
			} else if want := []string{tc.wantCmd}; !slices.Equal(cmds, want) {
				t.Errorf("commands = %q, want %q once", cmds, want)
			}
			assertNoInstallTempFiles(t, filepath.Dir(brokerFS))
		})
	}
}

// TestRewriteDefinitionsRewritesOnlyTheRelayDefinition checks that a level with
// only a relay definition rewrites it and creates no Broker file.
func TestRewriteDefinitionsRewritesOnlyTheRelayDefinition(t *testing.T) {
	cases := []struct {
		name      string
		darwin    bool
		relayPath string
		relay     func(Options) (string, error)
		wantCmds  []string
	}{
		{
			name:      "linux user",
			relayPath: "home/alice/.config/systemd/user/peers-relay.service",
			relay:     func(opts Options) (string, error) { return RelaySystemdUserUnit(opts.Exe) },
			wantCmds:  []string{"systemctl --user daemon-reload"},
		},
		{
			name:      "darwin user",
			darwin:    true,
			relayPath: "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.relay.plist",
			relay: func(opts Options) (string, error) {
				return RelayLaunchAgentPlist(opts.Exe, "/Users/alice/Library/Logs/peers/relay.log")
			},
		},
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
			var cmds []string
			opts.Run = recordCommands(&cmds)
			opts.Relay = relayRewriteHooks(opts.Level, opts.Home, opts.GOOS, func(string) (bool, error) { return true, nil }, nil)
			relayFS := writeRootedFile(t, opts, tc.relayPath, "stale relay\n", 0o600)

			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}
			want, err := tc.relay(opts)
			if err != nil {
				t.Fatalf("render the relay definition: %v", err)
			}
			if got := mustReadFile(t, relayFS); got != want {
				t.Errorf("relay definition = %q, want %q", got, want)
			}
			assertMode(t, relayFS, 0o600)
			brokerOpts := opts
			brokerOpts.Kind = KindBroker
			brokerPath, err := unitPath(brokerOpts)
			if err != nil {
				t.Fatalf("Broker unitPath: %v", err)
			}
			if _, statErr := os.Stat(rooted(opts, brokerPath)); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("RewriteDefinitions created a Broker definition: %v", statErr)
			}
			if !slices.Equal(cmds, tc.wantCmds) {
				t.Errorf("commands = %q, want %q", cmds, tc.wantCmds)
			}
		})
	}
}

// plistWithEnvironment inserts an EnvironmentVariables dictionary before the
// closing dictionary of a rendered plist.
func plistWithEnvironment(rendered string, entries []plistEnvironmentEntry) string {
	var block strings.Builder
	block.WriteString("\t<key>EnvironmentVariables</key>\n\t<dict>\n")
	for _, entry := range entries {
		fmt.Fprintf(&block, "\t\t<key>%s</key>\n\t\t<string>%s</string>\n", entry.Name, entry.Value)
	}
	block.WriteString("\t</dict>\n")
	return strings.Replace(rendered, "</dict>\n</plist>", block.String()+"</dict>\n</plist>", 1)
}

// TestSaveDefinitionsAndRestoreCoversBothKinds checks that saving and restoring
// a level brings back the Broker and relay definitions byte for byte with their
// modes, and that Linux reloads the unit database once.
func TestSaveDefinitionsAndRestoreCoversBothKinds(t *testing.T) {
	cases := []struct {
		name       string
		darwin     bool
		wantCmds   []string
		brokerPath string
		relayPath  string
	}{
		{
			name:       "linux user",
			brokerPath: "home/alice/.config/systemd/user/peers.service",
			relayPath:  "home/alice/.config/systemd/user/peers-relay.service",
			wantCmds:   []string{"systemctl --user daemon-reload", "systemctl --user daemon-reload"},
		},
		{
			name:       "darwin user",
			darwin:     true,
			brokerPath: "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
			relayPath:  "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.relay.plist",
		},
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
			var cmds []string
			opts.Run = recordCommands(&cmds)
			opts.Relay = relayRewriteHooks(opts.Level, opts.Home, opts.GOOS, func(string) (bool, error) { return true, nil }, nil)
			brokerFS := writeRootedFile(t, opts, tc.brokerPath, "old broker\n", 0o640)
			relayFS := writeRootedFile(t, opts, tc.relayPath, "old relay\n", 0o600)

			saved, err := SaveDefinitions(opts)
			if err != nil {
				t.Fatalf("SaveDefinitions: %v", err)
			}
			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}
			if err := saved.Restore(); err != nil {
				t.Fatalf("Restore: %v", err)
			}
			if got := mustReadFile(t, brokerFS); got != "old broker\n" {
				t.Errorf("restored Broker definition = %q, want %q", got, "old broker\n")
			}
			if got := mustReadFile(t, relayFS); got != "old relay\n" {
				t.Errorf("restored relay definition = %q, want %q", got, "old relay\n")
			}
			assertMode(t, brokerFS, 0o640)
			assertMode(t, relayFS, 0o600)
			if !slices.Equal(cmds, tc.wantCmds) {
				t.Errorf("commands = %q, want %q", cmds, tc.wantCmds)
			}
		})
	}
}

// TestDefinitionsLoadedCoversBothKinds checks that the loaded check queries each
// installed unit by its own name, reads the Broker's drop-in directory without
// applying it to the relay, and fails naming the relay unit when its loaded
// command or environment differs.
func TestDefinitionsLoadedCoversBothKinds(t *testing.T) {
	brokerPath := "/home/alice/.config/systemd/user/" + UnitName
	relayPath := "/home/alice/.config/systemd/user/" + RelayUnitName
	brokerCmd := "systemctl --user show " + UnitName + " -p ExecStart -p Environment"
	relayCmd := "systemctl --user show " + RelayUnitName + " -p ExecStart -p Environment"

	cases := []struct {
		name        string
		relayLoaded string
		wantCmds    []string
		wantErr     []string
	}{
		{
			name:     "both loaded",
			wantCmds: []string{brokerCmd, relayCmd},
		},
		{
			name:        "relay exec start differs",
			relayLoaded: "ExecStart={ path=/usr/local/bin/other ; argv[]=/usr/local/bin/other service run --relay ; }\n",
			wantErr:     []string{RelayUnitName, "ExecStart"},
		},
		{
			name:        "relay environment differs",
			relayLoaded: "Environment=PEERS_E2E=next\n",
			wantErr:     []string{RelayUnitName, "Environment"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			writeRootedFile(t, opts, brokerPath, "unit\n", 0o644)
			writeRootedFile(t, opts, relayPath, "unit\n", 0o644)
			// Only the Broker has a drop-in that declares an environment
			// variable. The relay's own directory is absent, so the relay's
			// declared environment stays empty and must be compared with an
			// empty loaded one.
			brokerDropIn := filepath.Join(filepath.Dir(brokerPath), UnitName+".d", "10-extra.conf")
			writeRootedFile(t, opts, brokerDropIn, "[Service]\nEnvironment=ONLY_BROKER=one\n", 0o644)
			var cmds []string
			opts.Run = func(name string, args ...string) ([]byte, error) {
				cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
				unit := ""
				for i, arg := range args {
					if arg == "show" && i+1 < len(args) {
						unit = args[i+1]
					}
				}
				switch unit {
				case UnitName:
					return []byte("Environment=ONLY_BROKER=one\n"), nil
				case RelayUnitName:
					return []byte(tc.relayLoaded), nil
				}
				return nil, nil
			}

			err := DefinitionsLoaded(opts)
			if len(tc.wantErr) == 0 {
				if err != nil {
					t.Fatalf("DefinitionsLoaded: %v", err)
				}
				if !slices.Equal(cmds, tc.wantCmds) {
					t.Errorf("commands = %q, want %q", cmds, tc.wantCmds)
				}
				return
			}
			if err == nil {
				t.Fatal("DefinitionsLoaded succeeded although the relay unit is not loaded as on disk")
			}
			for _, want := range tc.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want it to name %q", err, want)
				}
			}
		})
	}
}

// TestRewriteDefinitionsCreatesNothingWithoutADefinition checks that a level
// with no definition is left without one.
func TestRewriteDefinitionsCreatesNothingWithoutADefinition(t *testing.T) {
	cases := []struct {
		name     string
		darwin   bool
		wantCmds []string
	}{
		{name: "linux user", wantCmds: []string{"systemctl --user daemon-reload"}},
		{name: "darwin user", darwin: true},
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
			var cmds []string
			opts.Run = recordCommands(&cmds)

			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}
			path, err := unitPath(opts)
			if err != nil {
				t.Fatalf("unitPath: %v", err)
			}
			if _, statErr := os.Stat(rooted(opts, path)); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("RewriteDefinitions created a definition: %v", statErr)
			}
			if !slices.Equal(cmds, tc.wantCmds) {
				t.Errorf("commands = %q, want %q", cmds, tc.wantCmds)
			}
		})
	}
}

// TestRewriteDefinitionsRestoresAfterAFailedReload checks that a failing
// daemon-reload puts the bytes and mode back and reloads again.
func TestRewriteDefinitionsRestoresAfterAFailedReload(t *testing.T) {
	opts := baseOptions(t)
	path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
	fsPath := writeRootedFile(t, opts, path, "old unit\n", 0o640)
	reloads := 0
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "daemon-reload") {
			reloads++
			if reloads == 1 {
				return []byte("reload failed"), exitError(t, 1)
			}
		}
		return nil, nil
	}

	err := RewriteDefinitions(opts)
	if err == nil {
		t.Fatal("RewriteDefinitions succeeded although daemon-reload failed")
	}
	if !strings.Contains(err.Error(), "daemon-reload") {
		t.Errorf("error = %q, want it to name the failed daemon-reload", err)
	}
	if reloads != 2 {
		t.Errorf("daemon-reload calls = %d, want the restoring reload", reloads)
	}
	if got := mustReadFile(t, fsPath); got != "old unit\n" {
		t.Errorf("definition = %q, want the previous bytes", got)
	}
	assertMode(t, fsPath, 0o640)
}

// TestRewriteDefinitionsReportsAFailedRestore checks that the error names both
// the failed reload and the definition that could not be restored.
func TestRewriteDefinitionsReportsAFailedRestore(t *testing.T) {
	opts := baseOptions(t)
	path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
	fsPath := writeRootedFile(t, opts, path, "old unit\n", 0o640)
	reloads := 0
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "daemon-reload") {
			reloads++
			if reloads == 1 {
				if err := os.Remove(fsPath); err != nil {
					t.Fatalf("remove the definition: %v", err)
				}
				if err := os.Mkdir(fsPath, 0o755); err != nil {
					t.Fatalf("put a directory at the definition path: %v", err)
				}
				return []byte("reload failed"), exitError(t, 1)
			}
		}
		return nil, nil
	}

	err := RewriteDefinitions(opts)
	if err == nil {
		t.Fatal("RewriteDefinitions succeeded although the restore failed")
	}
	for _, want := range []string{"daemon-reload", path} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to name %q", err, want)
		}
	}
	if reloads != 2 {
		t.Errorf("daemon-reload calls = %d, want the restoring reload", reloads)
	}
}

// TestDefinitionsLoaded checks the Linux loaded check against each case of the
// loaded-definition table and its macOS no-op. The check compares the loaded
// ExecStart and Environment with the files.
func TestDefinitionsLoaded(t *testing.T) {
	userDir := "/home/alice/.config/systemd/user"
	userPath := userDir + "/" + UnitName
	dropinPath := userDir + "/" + UnitName + ".d/10-extra.conf"

	const (
		declaredExec = "ExecStart=/usr/local/bin/peers service run --allow-degraded\n"
		loadedExec   = "{ path=/usr/local/bin/peers ; argv[]=/usr/local/bin/peers service run --allow-degraded ; ignore_errors=no ; start_time=[n/a] ; stop_time=[n/a] ; pid=0 ; code=(null) ; status=0/0 }"
	)
	unit := func(execStart, environment string) string {
		return "[Unit]\nDescription=peers Broker for this account\n\n[Service]\nType=simple\n" +
			execStart + environment + "Restart=always\n\n[Install]\nWantedBy=default.target\n"
	}
	show := func(execStart, environment string) string {
		return "ExecStart=" + execStart + "\nEnvironment=" + environment + "\n"
	}

	const dropin = "[Service]\nEnvironment=PROBE_DROP=two\n"
	cases := []struct {
		name    string
		unit    string
		dropin  string
		show    string
		wantErr string // a substring the error must carry; empty for success
	}{
		{
			name: "never-started baseline",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=one\n"),
			show: show(loadedExec, "PROBE_MAIN=one"),
		},
		{
			name: "never-started environment change without a reload",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=two\n"),
			show: show(loadedExec, "PROBE_MAIN=two"),
		},
		{
			name: "never-started environment change after a reload",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=two\n"),
			show: show(loadedExec, "PROBE_MAIN=two"),
		},
		{
			name: "running baseline",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=one\n"),
			show: show(loadedExec, "PROBE_MAIN=one"),
		},
		{
			name: "running identical bytes without a reload",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=one\n"),
			show: show(loadedExec, "PROBE_MAIN=one"),
		},
		{
			name:    "running environment change without a reload fails",
			unit:    unit(declaredExec, "Environment=PROBE_MAIN=two\n"),
			show:    show(loadedExec, "PROBE_MAIN=one"),
			wantErr: "Environment",
		},
		{
			name: "running environment change after a reload",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=two\n"),
			show: show(loadedExec, "PROBE_MAIN=two"),
		},
		{
			name:    "running drop-in change without a reload fails",
			unit:    unit(declaredExec, "Environment=PROBE_MAIN=one\n"),
			dropin:  dropin,
			show:    show(loadedExec, "PROBE_MAIN=one PROBE_DROP=one"),
			wantErr: "Environment",
		},
		{
			name:   "running drop-in change after a reload",
			unit:   unit(declaredExec, "Environment=PROBE_MAIN=one\n"),
			dropin: dropin,
			show:   show(loadedExec, "PROBE_MAIN=one PROBE_DROP=two"),
		},
		{
			name: "running unknown key after a reload",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=one\nBogusKey=1\n"),
			show: show(loadedExec, "PROBE_MAIN=one"),
		},
		{
			name:    "running invalid ExecStart after a reload fails",
			unit:    unit("ExecStart=./sleep 600\n", "Environment=PROBE_MAIN=one\n"),
			show:    show("", "PROBE_MAIN=one"),
			wantErr: "ExecStart",
		},
		{
			name: "stopped baseline",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=one\n"),
			show: show(loadedExec, "PROBE_MAIN=one"),
		},
		{
			name: "stopped environment change without a reload",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=two\n"),
			show: show(loadedExec, "PROBE_MAIN=two"),
		},
		{
			name: "stopped environment change after a reload",
			unit: unit(declaredExec, "Environment=PROBE_MAIN=two\n"),
			show: show(loadedExec, "PROBE_MAIN=two"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			writeRootedFile(t, opts, userPath, tc.unit, 0o644)
			if tc.dropin != "" {
				writeRootedFile(t, opts, dropinPath, tc.dropin, 0o644)
			}
			var cmds []string
			opts.Run = func(name string, args ...string) ([]byte, error) {
				cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
				return []byte(tc.show), nil
			}
			err := DefinitionsLoaded(opts)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("DefinitionsLoaded: %v", err)
				}
			} else {
				if err == nil {
					t.Fatalf("DefinitionsLoaded succeeded, want an error naming %s", tc.wantErr)
				}
				for _, want := range []string{UnitName, tc.wantErr} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error = %q, want it to name %q", err, want)
					}
				}
			}
			want := []string{"systemctl --user show peers.service -p ExecStart -p Environment"}
			if !slices.Equal(cmds, want) {
				t.Errorf("commands = %q, want %q", cmds, want)
			}
		})
	}

	t.Run("system level asks systemctl without --user", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Level = LevelSystem
		opts.EUID = 0
		systemPath := "/etc/systemd/system/" + UnitName
		writeRootedFile(t, opts, systemPath, unit(declaredExec, "Environment=PROBE_MAIN=one\n"), 0o644)
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			return []byte(show(loadedExec, "PROBE_MAIN=one")), nil
		}
		if err := DefinitionsLoaded(opts); err != nil {
			t.Fatalf("DefinitionsLoaded: %v", err)
		}
		want := []string{"systemctl show peers.service -p ExecStart -p Environment"}
		if !slices.Equal(cmds, want) {
			t.Errorf("commands = %q, want %q", cmds, want)
		}
	})

	t.Run("a systemctl failure returns the command error", func(t *testing.T) {
		opts := baseOptions(t)
		writeRootedFile(t, opts, userPath, unit(declaredExec, "Environment=PROBE_MAIN=one\n"), 0o644)
		opts.Run = func(string, ...string) ([]byte, error) {
			return []byte("Failed to connect to bus"), errors.New("exit status 1")
		}
		err := DefinitionsLoaded(opts)
		if err == nil {
			t.Fatal("DefinitionsLoaded succeeded after a systemctl failure")
		}
		if !strings.Contains(err.Error(), "systemctl") {
			t.Errorf("error = %q, want it to name systemctl", err)
		}
	})

	t.Run("darwin runs no command", func(t *testing.T) {
		opts, _ := darwinControlOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		if err := DefinitionsLoaded(opts); err != nil {
			t.Fatalf("DefinitionsLoaded: %v", err)
		}
		if len(cmds) != 0 {
			t.Errorf("commands = %q, want none on macOS", cmds)
		}
	})
}

// TestPostUpdateOptionsSystemNeedsNoHome checks that the system level reads no
// home directory.
func TestPostUpdateOptionsSystemNeedsNoHome(t *testing.T) {
	t.Setenv("HOME", "")
	opts, err := PostUpdateOptions(LevelSystem)
	if err != nil {
		t.Fatalf("PostUpdateOptions(LevelSystem): %v", err)
	}
	if opts.Level != LevelSystem {
		t.Error("Level = user, want the system level")
	}
	if opts.Home != "" {
		t.Errorf("Home = %q, want empty: the system level must not read the account home", opts.Home)
	}
	if opts.Exe == "" {
		t.Error("Exe is empty, so the rewritten definition would not name a binary")
	}
	if opts.Run == nil {
		t.Error("Run is nil, so the rewrite could not reload the unit database")
	}
}

// TestWithPlistEnvironmentMergesGeneratedAndKeptEntries checks that the rewrite
// writes one dictionary in which a generated entry wins over a kept one.
func TestWithPlistEnvironmentMergesGeneratedAndKeptEntries(t *testing.T) {
	rendered, err := LaunchDaemonPlist("/usr/local/bin/peers")
	if err != nil {
		t.Fatalf("render the plist: %v", err)
	}
	const generated = "\t<key>EnvironmentVariables</key>\n\t<dict>\n" +
		"\t\t<key>BOTH</key>\n\t\t<string>new</string>\n" +
		"\t\t<key>GENERATED</key>\n\t\t<string>only-new</string>\n" +
		"\t</dict>\n"
	content := strings.Replace(rendered, "</dict>\n</plist>", generated+"</dict>\n</plist>", 1)

	got := withPlistEnvironment(content, []plistEnvironmentEntry{
		{Name: "BOTH", Value: "old"},
		{Name: "KEPT", Value: "only-old"},
	})
	if n := strings.Count(got, "<key>EnvironmentVariables</key>"); n != 1 {
		t.Fatalf("the merged plist has %d EnvironmentVariables keys, want 1:\n%s", n, got)
	}
	for _, want := range []string{
		"<key>BOTH</key>\n\t\t<string>new</string>",
		"<key>GENERATED</key>\n\t\t<string>only-new</string>",
		"<key>KEPT</key>\n\t\t<string>only-old</string>",
		"<key>ProgramArguments</key>",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the merged plist lost %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "<string>old</string>") {
		t.Errorf("a generated entry did not win over the kept entry of the same name:\n%s", got)
	}
}

func writeRootedFile(t *testing.T, opts Options, path, content string, mode fs.FileMode) string {
	t.Helper()
	fsPath := rooted(opts, path)
	if err := os.MkdirAll(filepath.Dir(fsPath), 0o755); err != nil {
		t.Fatalf("create the directory of %s: %v", path, err)
	}
	if err := os.WriteFile(fsPath, []byte(content), mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return fsPath
}

func assertNoInstallTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".peers-install-") {
			t.Errorf("temporary file %s survived the rewrite", entry.Name())
		}
	}
}
