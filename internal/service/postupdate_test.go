package service

import (
	"encoding/xml"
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
				// The installed definition predates PEERS_RUN_LOG: it carries
				// only the entry the rewrite has to keep.
				const env = "\t<key>EnvironmentVariables</key>\n\t<dict>\n" +
					"\t\t<key>HTTPS_PROXY</key>\n\t\t<string>http://proxy.example:8080</string>\n" +
					"\t</dict>\n"
				old = removePlistEnvironment(rendered)
				old = strings.Replace(old, "</dict>\n</plist>", env+"</dict>\n</plist>", 1)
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
			if tc.darwin {
				if n := strings.Count(want, "<key>EnvironmentVariables</key>"); n != 1 {
					t.Errorf("the rewritten plist has %d EnvironmentVariables keys, want 1:\n%s", n, want)
				}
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

// TestRewriteDefinitionsKeepsProxyEnvironment checks that the post-update
// rewrite keeps a Linux drop-in's proxy variables byte for byte and a macOS
// plist's HTTPS_PROXY and NO_PROXY, adding PEERS_RUN_LOG beside them.
func TestRewriteDefinitionsKeepsProxyEnvironment(t *testing.T) {
	const (
		proxyValue = "http://proxy.example:3128"
		noProxy    = "localhost,127.0.0.1,.internal"
		dropInBody = "[Service]\nEnvironment=HTTPS_PROXY=" + proxyValue + " NO_PROXY=" + noProxy + "\n"
	)
	cases := []struct {
		name   string
		darwin bool
		system bool
		path   string
	}{
		{name: "linux user", path: "home/alice/.config/systemd/user/peers.service"},
		{name: "linux system", system: true, path: "etc/systemd/system/peers.service"},
		{name: "darwin user", darwin: true, path: "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist"},
		{name: "darwin system", darwin: true, system: true, path: "Library/LaunchDaemons/io.github.wangzw.peers.plist"},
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
			opts.Run = recordCommands(&cmds)

			if tc.darwin {
				var rendered string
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
				})
				expected := withPlistEnvironment(rendered, []plistEnvironmentEntry{
					{Name: "HTTPS_PROXY", Value: proxyValue},
					{Name: "NO_PROXY", Value: noProxy},
				})
				fsPath := writeRootedFile(t, opts, tc.path, old, 0o640)
				if err := RewriteDefinitions(opts); err != nil {
					t.Fatalf("RewriteDefinitions: %v", err)
				}
				if got := mustReadFile(t, fsPath); got != expected {
					t.Errorf("plist = %q, want %q", got, expected)
				}
				return
			}

			unitPath := writeRootedFile(t, opts, tc.path, "stale definition\n", 0o644)
			dropIn := filepath.Join(filepath.Dir(unitPath), UnitName+".d", "proxy.conf")
			if err := os.MkdirAll(filepath.Dir(dropIn), 0o755); err != nil {
				t.Fatalf("create the drop-in directory: %v", err)
			}
			if err := os.WriteFile(dropIn, []byte(dropInBody), 0o644); err != nil {
				t.Fatalf("write the drop-in: %v", err)
			}
			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}
			if got := mustReadFile(t, dropIn); got != dropInBody {
				t.Errorf("drop-in = %q, want it untouched as %q", got, dropInBody)
			}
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

// TestRewriteDefinitionsStartsTheProgramNameLinks checks that the rewritten
// Broker definition starts peers-broker and, with relay.address set, the relay
// definition starts peers-relay, through the links beside the client binary.
func TestRewriteDefinitionsStartsTheProgramNameLinks(t *testing.T) {
	const exe = "/opt/peers/bin/peers"
	cases := []struct {
		name       string
		darwin     bool
		system     bool
		brokerPath string
		relayPath  string
	}{
		{
			name:       "linux user",
			brokerPath: "home/alice/.config/systemd/user/peers.service",
			relayPath:  "home/alice/.config/systemd/user/peers-relay.service",
		},
		{
			name:       "linux system",
			system:     true,
			brokerPath: "etc/systemd/system/peers.service",
			relayPath:  "etc/systemd/system/peers-relay.service",
		},
		{
			name:       "darwin user",
			darwin:     true,
			brokerPath: "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
			relayPath:  "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.relay.plist",
		},
		{
			name:       "darwin system",
			darwin:     true,
			system:     true,
			brokerPath: "Library/LaunchDaemons/io.github.wangzw.peers.plist",
			relayPath:  "Library/LaunchDaemons/io.github.wangzw.peers.relay.plist",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.Exe = exe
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

			brokerFS := writeRootedFile(t, opts, tc.brokerPath, "stale broker\n", 0o644)
			relayFS := writeRootedFile(t, opts, tc.relayPath, "stale relay\n", 0o644)
			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}

			broker, relay := mustReadFile(t, brokerFS), mustReadFile(t, relayFS)
			if tc.darwin {
				brokerWant := []string{exe + "-broker", "run", "--allow-degraded"}
				if got := plistProgramArguments(t, broker); !slices.Equal(got, brokerWant) {
					t.Errorf("Broker definition ProgramArguments = %q, want %q", got, brokerWant)
				}
				relayWant := []string{exe + "-relay", "run"}
				if got := plistProgramArguments(t, relay); !slices.Equal(got, relayWant) {
					t.Errorf("relay definition ProgramArguments = %q, want %q", got, relayWant)
				}
				return
			}
			if want := "ExecStart=" + exe + "-broker run --allow-degraded"; execStartLine(t, broker) != want {
				t.Errorf("Broker definition start = %q, want %q", execStartLine(t, broker), want)
			}
			if want := "ExecStart=" + exe + "-relay run"; execStartLine(t, relay) != want {
				t.Errorf("relay definition start = %q, want %q", execStartLine(t, relay), want)
			}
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

// plistWithEnvironment is a plist an older version installed: it carries the
// entries and no PEERS_RUN_LOG, which the render's EnvironmentVariables block
// would add.
func plistWithEnvironment(rendered string, entries []plistEnvironmentEntry) string {
	var block strings.Builder
	block.WriteString("\t<key>EnvironmentVariables</key>\n\t<dict>\n")
	for _, entry := range entries {
		fmt.Fprintf(&block, "\t\t<key>%s</key>\n\t\t<string>%s</string>\n", entry.Name, entry.Value)
	}
	block.WriteString("\t</dict>\n")
	content := removePlistEnvironment(rendered)
	return strings.Replace(content, "</dict>\n</plist>", block.String()+"</dict>\n</plist>", 1)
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

	got := withPlistEnvironment(rendered, []plistEnvironmentEntry{
		{Name: "PEERS_RUN_LOG", Value: "/elsewhere/broker.log"},
		{Name: "KEPT", Value: "only-old"},
	})
	if n := strings.Count(got, "<key>EnvironmentVariables</key>"); n != 1 {
		t.Fatalf("the merged plist has %d EnvironmentVariables keys, want 1:\n%s", n, got)
	}
	for _, want := range []string{
		"<key>PEERS_RUN_LOG</key>\n\t\t<string>/var/log/peers/broker.log</string>",
		"<key>KEPT</key>\n\t\t<string>only-old</string>",
		"<key>ProgramArguments</key>",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the merged plist lost %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "/elsewhere/broker.log") {
		t.Errorf("a generated entry did not win over the kept entry of the same name:\n%s", got)
	}
}

// TestRewriteDefinitionsFreshPlistIsUnchanged checks that rewriting a plist this
// binary rendered, with no kept entries, leaves it byte for byte the same, so a
// repeated update writes nothing new.
func TestRewriteDefinitionsFreshPlistIsUnchanged(t *testing.T) {
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Home = "/Users/alice"
	opts.UID = 501
	opts.EUID = 501
	var cmds []string
	opts.Run = recordCommands(&cmds)

	rendered, err := LaunchAgentPlist(opts.Exe, "/Users/alice/Library/Logs/peers/broker.log")
	if err != nil {
		t.Fatalf("render the definition: %v", err)
	}
	path := "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist"
	fsPath := writeRootedFile(t, opts, path, rendered, 0o644)

	if err := RewriteDefinitions(opts); err != nil {
		t.Fatalf("RewriteDefinitions: %v", err)
	}
	if got := mustReadFile(t, fsPath); got != rendered {
		t.Errorf("definition = %q, want the untouched render %q", got, rendered)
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

// TestSaveUnitReportsAnInspectFailure checks that a unit path under a
// non-directory is reported as an inspection failure.
func TestSaveUnitReportsAnInspectFailure(t *testing.T) {
	opts := baseOptions(t)
	parent := rooted(opts, "/home/alice/.config")
	if err := os.MkdirAll(filepath.Dir(parent), 0o755); err != nil {
		t.Fatalf("create the home directory: %v", err)
	}
	if err := os.WriteFile(parent, []byte("not a directory"), 0o644); err != nil {
		t.Fatalf("write a file where a directory is expected: %v", err)
	}
	path := filepath.Join("/home/alice/.config/systemd/user", UnitName)

	_, err := saveUnit(opts, path)
	if err == nil {
		t.Fatal("saveUnit succeeded although the unit path cannot be inspected")
	}
	for _, want := range []string{"cannot inspect " + path, "not a directory"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to mention %q", err, want)
		}
	}
}

// TestSaveDefinitionsAndRestore checks that the definitions of a level come
// back byte for byte with their mode, that a definition missing when saved is
// left as it is, and that Linux reloads while macOS runs no command.
func TestSaveDefinitionsAndRestore(t *testing.T) {
	t.Run("linux keeps content and mode", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
		fsPath := writeRootedFile(t, opts, path, "old unit\n", 0o640)

		saved, err := SaveDefinitions(opts)
		if err != nil {
			t.Fatalf("SaveDefinitions: %v", err)
		}
		if err := os.WriteFile(fsPath, []byte("next unit\n"), 0o600); err != nil {
			t.Fatalf("write the next definition: %v", err)
		}
		if err := saved.Restore(); err != nil {
			t.Fatalf("Restore: %v", err)
		}
		if got := mustReadFile(t, fsPath); got != "old unit\n" {
			t.Errorf("restored content = %q, want %q", got, "old unit\n")
		}
		assertMode(t, fsPath, 0o640)
		if want := []string{"systemctl --user daemon-reload"}; !slices.Equal(cmds, want) {
			t.Errorf("commands = %q, want %q", cmds, want)
		}
	})

	t.Run("missing definition is left as it is", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		path := filepath.Join("/home/alice/.config/systemd/user", UnitName)

		saved, err := SaveDefinitions(opts)
		if err != nil {
			t.Fatalf("SaveDefinitions: %v", err)
		}
		fsPath := writeRootedFile(t, opts, path, "written later\n", 0o644)
		if err := saved.Restore(); err != nil {
			t.Fatalf("Restore: %v", err)
		}
		if got := mustReadFile(t, fsPath); got != "written later\n" {
			t.Errorf("restored content = %q, want the definition saved without one left alone", got)
		}
		if len(cmds) != 0 {
			t.Errorf("commands = %q, want none when nothing was saved", cmds)
		}
	})

	t.Run("darwin runs no command", func(t *testing.T) {
		opts, _ := darwinControlOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		path := filepath.Join("/Users/alice/Library/LaunchAgents", Label+".plist")
		fsPath := writeRootedFile(t, opts, path, "old plist\n", 0o644)

		saved, err := SaveDefinitions(opts)
		if err != nil {
			t.Fatalf("SaveDefinitions: %v", err)
		}
		if err := os.WriteFile(fsPath, []byte("next plist\n"), 0o600); err != nil {
			t.Fatalf("write the next plist: %v", err)
		}
		if err := saved.Restore(); err != nil {
			t.Fatalf("Restore: %v", err)
		}
		if got := mustReadFile(t, fsPath); got != "old plist\n" {
			t.Errorf("restored content = %q, want %q", got, "old plist\n")
		}
		if len(cmds) != 0 {
			t.Errorf("commands = %q, want none on macOS", cmds)
		}
	})
}

// TestSaveDefinitionsReportsErrors checks the errors SaveDefinitions surfaces:
// an unsupported platform and a unit that cannot be read.
func TestSaveDefinitionsReportsErrors(t *testing.T) {
	t.Run("unknown platform", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "windows"

		if _, err := SaveDefinitions(opts); err == nil {
			t.Fatal("SaveDefinitions succeeded on an unsupported platform")
		} else if !strings.Contains(err.Error(), `cannot save the service definitions on platform "windows"`) {
			t.Errorf("error = %q, want it to name the unsupported platform", err)
		}
	})

	t.Run("unreadable unit", func(t *testing.T) {
		opts := baseOptions(t)
		path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
		if err := os.MkdirAll(rooted(opts, path), 0o755); err != nil {
			t.Fatalf("create a directory at the unit path: %v", err)
		}

		if _, err := SaveDefinitions(opts); err == nil {
			t.Fatal("SaveDefinitions succeeded although the unit cannot be read")
		} else if !strings.Contains(err.Error(), "cannot read "+path) {
			t.Errorf("error = %q, want it to name the unreadable unit", err)
		}
	})
}

// TestSavedRestoreReportsWriteAndReloadFailures checks both failure shapes of
// Saved.Restore: a write failure names the path and still writes the other
// file, and a reload failure sets Reload with no failed paths.
func TestSavedRestoreReportsWriteAndReloadFailures(t *testing.T) {
	t.Run("write failure writes the other file", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		badPath := filepath.Join("/home/alice/.config/systemd/user", UnitName)
		goodPath := filepath.Join("/home/alice/.config/systemd/user", "peers-other.service")
		badFS := rooted(opts, badPath)
		if err := os.MkdirAll(badFS, 0o755); err != nil {
			t.Fatalf("create a directory at the failing path: %v", err)
		}
		goodFS := writeRootedFile(t, opts, goodPath, "next\n", 0o600)

		saved := Saved{opts: opts, files: []savedDefinition{
			{path: badPath, content: []byte("old bad\n"), mode: 0o640},
			{path: goodPath, content: []byte("old good\n"), mode: 0o644},
		}}
		err := saved.Restore()
		var restoreErr *RestoreError
		if !errors.As(err, &restoreErr) {
			t.Fatalf("Restore() = %v, want a *RestoreError", err)
		}
		if !slices.Contains(restoreErr.Paths, badPath) {
			t.Errorf("RestoreError.Paths = %q, want it to name %s", restoreErr.Paths, badPath)
		}
		if restoreErr.Err == nil {
			t.Error("RestoreError.Err = nil, want the write error")
		}
		if restoreErr.Reload != nil {
			t.Errorf("RestoreError.Reload = %v, want nil", restoreErr.Reload)
		}
		if got := mustReadFile(t, goodFS); got != "old good\n" {
			t.Errorf("the other definition = %q, want %q", got, "old good\n")
		}
		if !strings.Contains(err.Error(), badPath) {
			t.Errorf("error = %q, want it to name %s", err, badPath)
		}
		if want := []string{"systemctl --user daemon-reload"}; !slices.Equal(cmds, want) {
			t.Errorf("commands = %q, want %q", cmds, want)
		}
	})

	t.Run("reload failure has no failed paths", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if slices.Contains(args, "daemon-reload") {
				return []byte("reload failed"), exitError(t, 1)
			}
			return nil, nil
		}
		path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
		fsPath := writeRootedFile(t, opts, path, "old unit\n", 0o640)

		saved := Saved{opts: opts, files: []savedDefinition{
			{path: path, content: []byte("old unit\n"), mode: 0o640},
		}}
		err := saved.Restore()
		var restoreErr *RestoreError
		if !errors.As(err, &restoreErr) {
			t.Fatalf("Restore() = %v, want a *RestoreError", err)
		}
		if restoreErr.Reload == nil {
			t.Error("RestoreError.Reload = nil, want the reload error")
		}
		if len(restoreErr.Paths) != 0 {
			t.Errorf("RestoreError.Paths = %q, want none", restoreErr.Paths)
		}
		if restoreErr.Err != nil {
			t.Errorf("RestoreError.Err = %v, want nil", restoreErr.Err)
		}
		if got := mustReadFile(t, fsPath); got != "old unit\n" {
			t.Errorf("restored content = %q, want %q", got, "old unit\n")
		}
	})
}

// TestRewriteDefinitionsReportsARewriteThatCannotRender checks that a
// definition that cannot be rendered stops the rewrite and leaves the file as
// it was.
func TestRewriteDefinitionsReportsARewriteThatCannotRender(t *testing.T) {
	opts := baseOptions(t)
	opts.Exe = "relative/peers"
	path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
	fsPath := writeRootedFile(t, opts, path, "old unit\n", 0o644)

	err := RewriteDefinitions(opts)
	if err == nil {
		t.Fatal("RewriteDefinitions succeeded with a relative executable path")
	}
	if !strings.Contains(err.Error(), "must be absolute") {
		t.Errorf("error = %q, want it to name the relative path", err)
	}
	if got := mustReadFile(t, fsPath); got != "old unit\n" {
		t.Errorf("definition = %q, want the previous bytes", got)
	}
}

// TestNextStartElement checks the token scan: it skips character data, returns
// the next start element, and fails on a decoder error or an end element.
func TestNextStartElement(t *testing.T) {
	t.Run("skips text", func(t *testing.T) {
		dec := xmlDecoder(t, "  text <foo>")
		got, err := nextStartElement(dec)
		if err != nil {
			t.Fatalf("nextStartElement: %v", err)
		}
		if got.Name.Local != "foo" {
			t.Errorf("element = %q, want foo", got.Name.Local)
		}
	})

	t.Run("decoder error", func(t *testing.T) {
		dec := xmlDecoder(t, "<")
		if _, err := nextStartElement(dec); err == nil {
			t.Fatal("nextStartElement accepted a malformed document")
		}
	})

	t.Run("end element before start", func(t *testing.T) {
		dec := xmlDecoder(t, "<foo></foo>")
		if _, err := dec.Token(); err != nil {
			t.Fatalf("read the opening element: %v", err)
		}
		_, err := nextStartElement(dec)
		if err == nil {
			t.Fatal("nextStartElement accepted an end element")
		}
		if !strings.Contains(err.Error(), "unexpected closing element </foo>") {
			t.Errorf("error = %q, want it to name the closing element", err)
		}
	})
}

// xmlDecoder returns a decoder over data.
func xmlDecoder(t *testing.T, data string) *xml.Decoder {
	t.Helper()
	return xml.NewDecoder(strings.NewReader(data))
}

// TestParsePlistEnvironment checks the EnvironmentVariables parser: the sorted
// string entries it returns, the value types it skips, and every malformed
// shape it rejects.
func TestParsePlistEnvironment(t *testing.T) {
	cases := []struct {
		name    string
		data    string
		want    []plistEnvironmentEntry
		wantErr string
	}{
		{
			name: "sorted strings, other types skipped",
			data: `<dict><key>EnvironmentVariables</key><dict>` +
				`<key>B</key><string>2</string>` +
				`<key>C</key><integer>1</integer>` +
				`<key>A</key><string>1</string>` +
				`</dict></dict>`,
			want: []plistEnvironmentEntry{{Name: "A", Value: "1"}, {Name: "B", Value: "2"}},
		},
		{
			name: "no EnvironmentVariables key",
			data: `<dict><key>Label</key><string>x</string></dict>`,
		},
		{
			name:    "token error",
			data:    "<",
			wantErr: "unexpected EOF",
		},
		{
			name:    "key does not decode",
			data:    "<key>",
			wantErr: "unexpected EOF",
		},
		{
			name:    "dictionary ends instead",
			data:    "<key>EnvironmentVariables</key></dict>",
			wantErr: "EnvironmentVariables is not a dictionary",
		},
		{
			name:    "value is not a dictionary",
			data:    "<key>EnvironmentVariables</key><array></array>",
			wantErr: "EnvironmentVariables is not a dictionary",
		},
		{
			name:    "dictionary does not close",
			data:    "<key>EnvironmentVariables</key><dict>",
			wantErr: "unexpected EOF",
		},
		{
			name:    "entry key does not decode",
			data:    "<key>EnvironmentVariables</key><dict><key>",
			wantErr: "unexpected EOF",
		},
		{
			name:    "entry string does not decode",
			data:    "<key>EnvironmentVariables</key><dict><key>A</key><string>",
			wantErr: "unexpected EOF",
		},
		{
			name:    "skipped entry does not close",
			data:    "<key>EnvironmentVariables</key><dict><array>",
			wantErr: "unexpected EOF",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parsePlistEnvironment([]byte(tc.data))
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("parsePlistEnvironment = %v, want an error", got)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("error = %q, want it to mention %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parsePlistEnvironment: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("entries = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPlistEnvironmentIgnoresAnUnparseableFile checks that a file this package
// cannot parse contributes no entries and no error.
func TestPlistEnvironmentIgnoresAnUnparseableFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "peers.plist")
	if err := os.WriteFile(path, []byte("<"), 0o644); err != nil {
		t.Fatalf("write the unparseable plist: %v", err)
	}

	got, err := plistEnvironment(path)
	if err != nil {
		t.Fatalf("plistEnvironment: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("entries = %v, want none from an unparseable file", got)
	}

	if err := os.WriteFile(path, []byte(`<dict><key>EnvironmentVariables</key><dict><key>A</key><string>1</string></dict></dict>`), 0o644); err != nil {
		t.Fatalf("write the parseable plist: %v", err)
	}
	got, err = plistEnvironment(path)
	if err != nil {
		t.Fatalf("plistEnvironment: %v", err)
	}
	want := []plistEnvironmentEntry{{Name: "A", Value: "1"}}
	if !slices.Equal(got, want) {
		t.Errorf("entries = %v, want %v", got, want)
	}
}

// TestWithPlistEnvironment checks how kept entries are written: unparseable
// content that still has the document end receives them, while content without
// that end or without entries is returned as it is.
func TestWithPlistEnvironment(t *testing.T) {
	t.Run("unparseable content still receives kept entries", func(t *testing.T) {
		const content = "<plist><dict><key>&bogus;</key></dict>\n</plist>"
		got := withPlistEnvironment(content, []plistEnvironmentEntry{{Name: "KEPT", Value: "v"}})
		for _, want := range []string{"&bogus;", "<key>KEPT</key>\n\t\t<string>v</string>"} {
			if !strings.Contains(got, want) {
				t.Errorf("content lost %q:\n%s", want, got)
			}
		}
	})

	t.Run("no document end", func(t *testing.T) {
		const content = "not a plist"
		got := withPlistEnvironment(content, []plistEnvironmentEntry{{Name: "KEPT", Value: "v"}})
		if got != content {
			t.Errorf("content = %q, want it unchanged as %q", got, content)
		}
	})

	t.Run("no entries", func(t *testing.T) {
		const content = "<plist><dict></dict>\n</plist>"
		if got := withPlistEnvironment(content, nil); got != content {
			t.Errorf("content = %q, want it unchanged as %q", got, content)
		}
	})
}

// TestRemovePlistEnvironmentLeavesUnreadableContentAlone checks that a document
// whose EnvironmentVariables cannot be located is returned unchanged.
func TestRemovePlistEnvironmentLeavesUnreadableContentAlone(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{name: "token error", content: "&bogus;"},
		{name: "key does not decode", content: "<key>"},
		{name: "dictionary does not start", content: "<key>EnvironmentVariables</key></plist>"},
		{name: "dictionary does not close", content: "<key>EnvironmentVariables</key><dict>"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := removePlistEnvironment(tc.content); got != tc.content {
				t.Errorf("content = %q, want it unchanged as %q", got, tc.content)
			}
		})
	}

	t.Run("removes the dictionary", func(t *testing.T) {
		const content = "<dict>\n\t<key>EnvironmentVariables</key>\n\t<dict>\n\t\t<key>A</key>\n\t\t<string>1</string>\n\t</dict>\n\t<key>Label</key>\n\t<string>x</string>\n</dict>\n</plist>"
		got := removePlistEnvironment(content)
		if strings.Contains(got, "EnvironmentVariables") || strings.Contains(got, "<string>1</string>") {
			t.Errorf("the dictionary survived:\n%s", got)
		}
		for _, want := range []string{"<key>Label</key>", "<string>x</string>"} {
			if !strings.Contains(got, want) {
				t.Errorf("content lost %q:\n%s", want, got)
			}
		}
	})
}

// TestRewriteDefinitionsRestoresTheFirstDefinitionWhenTheSecondFails checks
// that a failure on the second definition of the set puts the first back with
// its saved bytes and mode and reloads the unit database again.
func TestRewriteDefinitionsRestoresTheFirstDefinitionWhenTheSecondFails(t *testing.T) {
	opts := baseOptions(t)
	reloads := 0
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "daemon-reload") {
			reloads++
		}
		return nil, nil
	}
	opts.Relay = relayRewriteHooks(opts.Level, opts.Home, opts.GOOS, func(string) (bool, error) { return true, nil }, nil)
	brokerPath := filepath.Join("/home/alice/.config/systemd/user", UnitName)
	relayPath := filepath.Join("/home/alice/.config/systemd/user", RelayUnitName)
	brokerFS := writeRootedFile(t, opts, brokerPath, "old broker\n", 0o640)
	if err := os.MkdirAll(rooted(opts, relayPath), 0o755); err != nil {
		t.Fatalf("create a directory at the relay definition path: %v", err)
	}

	err := RewriteDefinitions(opts)
	if err == nil {
		t.Fatal("RewriteDefinitions succeeded although the relay definition cannot be rewritten")
	}
	for _, want := range []string{"previous service definition was restored"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to say %q", err, want)
		}
	}
	if got := mustReadFile(t, brokerFS); got != "old broker\n" {
		t.Errorf("Broker definition = %q, want the previous bytes %q", got, "old broker\n")
	}
	assertMode(t, brokerFS, 0o640)
	// The set's reload runs only after both files, so a failure inside the
	// loop has not reloaded yet; the restore reloads once.
	if reloads != 1 {
		t.Errorf("daemon-reload calls = %d, want the restore's single reload", reloads)
	}
}

// relayRewriteHooks builds the relay hooks RewriteDefinitions reads to decide
// whether a relay definition may be rewritten. It resolves the level's paths
// from level and home and answers AddressSet with addressSet, recording the
// configuration file it was asked about in asked when asked is not nil.
func relayRewriteHooks(level Level, home, goos string, addressSet func(string) (bool, error), asked *string) RelayHooks {
	return RelayHooks{
		Paths: func(int) RelayPaths { return relayPathsAt(level, home, goos) },
		AddressSet: func(configFile string) (bool, error) {
			if asked != nil {
				*asked = configFile
			}
			return addressSet(configFile)
		},
	}
}

// TestRewriteDefinitionsKeepsRelayDefinitionWhileAddressIsNotSet checks that,
// while the relay configuration does not set relay.address, the step rewrites
// the Broker's definition, leaves the relay's byte for byte with its mode, asks
// AddressSet about the level's relay configuration file, and still reloads the
// unit database on Linux and runs no command on macOS.
func TestRewriteDefinitionsKeepsRelayDefinitionWhileAddressIsNotSet(t *testing.T) {
	cases := []struct {
		name       string
		darwin     bool
		system     bool
		brokerPath string
		relayPath  string
		broker     func(Options) (string, error)
		wantCmds   []string
	}{
		{
			name:       "linux user",
			brokerPath: "home/alice/.config/systemd/user/peers.service",
			relayPath:  "home/alice/.config/systemd/user/peers-relay.service",
			broker:     func(opts Options) (string, error) { return SystemdUserUnit(opts.Exe) },
			wantCmds:   []string{"systemctl --user daemon-reload"},
		},
		{
			name:       "linux system",
			system:     true,
			brokerPath: "etc/systemd/system/peers.service",
			relayPath:  "etc/systemd/system/peers-relay.service",
			broker:     func(opts Options) (string, error) { return SystemdSystemUnit(opts.Exe) },
			wantCmds:   []string{"systemctl daemon-reload"},
		},
		{
			name:       "darwin user",
			darwin:     true,
			brokerPath: "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.plist",
			relayPath:  "Users/alice/Library/LaunchAgents/io.github.wangzw.peers.relay.plist",
			broker: func(opts Options) (string, error) {
				return LaunchAgentPlist(opts.Exe, "/Users/alice/Library/Logs/peers/broker.log")
			},
		},
		{
			name:       "darwin system",
			darwin:     true,
			system:     true,
			brokerPath: "Library/LaunchDaemons/io.github.wangzw.peers.plist",
			relayPath:  "Library/LaunchDaemons/io.github.wangzw.peers.relay.plist",
			broker:     func(opts Options) (string, error) { return LaunchDaemonPlist(opts.Exe) },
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
			var asked string
			opts.Relay = relayRewriteHooks(opts.Level, opts.Home, opts.GOOS, func(string) (bool, error) { return false, nil }, &asked)

			brokerFS := writeRootedFile(t, opts, tc.brokerPath, "stale broker\n", 0o640)
			relayFS := writeRootedFile(t, opts, tc.relayPath, "stale relay\n", 0o600)
			relayBefore := mustReadFile(t, relayFS)

			if err := RewriteDefinitions(opts); err != nil {
				t.Fatalf("RewriteDefinitions: %v", err)
			}

			brokerWant, err := tc.broker(opts)
			if err != nil {
				t.Fatalf("render the Broker definition: %v", err)
			}
			if got := mustReadFile(t, brokerFS); got != brokerWant {
				t.Errorf("Broker definition = %q, want %q", got, brokerWant)
			}
			assertMode(t, brokerFS, 0o640)
			if got := mustReadFile(t, relayFS); got != relayBefore {
				t.Errorf("relay definition = %q, want it left byte for byte as %q", got, relayBefore)
			}
			assertMode(t, relayFS, 0o600)
			wantConfig := rooted(opts, relayPathsAt(opts.Level, opts.Home, opts.GOOS).ConfigFile)
			if asked != wantConfig {
				t.Errorf("AddressSet was asked about %q, want the level's relay configuration %q", asked, wantConfig)
			}
			if !slices.Equal(cmds, tc.wantCmds) {
				t.Errorf("commands = %q, want %q", cmds, tc.wantCmds)
			}
		})
	}
}

// TestRewriteDefinitionsKeepsRelayDefinitionWhenAddressSetErrors checks that a
// configuration AddressSet cannot read or parse is treated as "address is not
// set": the step succeeds, rewrites the Broker, leaves the relay byte for byte,
// and reloads the unit database once on Linux.
func TestRewriteDefinitionsKeepsRelayDefinitionWhenAddressSetErrors(t *testing.T) {
	opts := baseOptions(t)
	var cmds []string
	opts.Run = recordCommands(&cmds)
	opts.Relay = relayRewriteHooks(opts.Level, opts.Home, opts.GOOS, func(string) (bool, error) {
		return false, errors.New("the configuration does not parse")
	}, nil)

	brokerPath := "home/alice/.config/systemd/user/peers.service"
	relayPath := "home/alice/.config/systemd/user/peers-relay.service"
	brokerFS := writeRootedFile(t, opts, brokerPath, "stale broker\n", 0o640)
	relayFS := writeRootedFile(t, opts, relayPath, "stale relay\n", 0o600)
	relayBefore := mustReadFile(t, relayFS)

	if err := RewriteDefinitions(opts); err != nil {
		t.Fatalf("RewriteDefinitions: %v; want the AddressSet error treated as false", err)
	}
	brokerWant, err := SystemdUserUnit(opts.Exe)
	if err != nil {
		t.Fatalf("render the Broker definition: %v", err)
	}
	if got := mustReadFile(t, brokerFS); got != brokerWant {
		t.Errorf("Broker definition = %q, want %q", got, brokerWant)
	}
	if got := mustReadFile(t, relayFS); got != relayBefore {
		t.Errorf("relay definition = %q, want it left byte for byte as %q", got, relayBefore)
	}
	assertMode(t, relayFS, 0o600)
	if want := []string{"systemctl --user daemon-reload"}; !slices.Equal(cmds, want) {
		t.Errorf("commands = %q, want %q", cmds, want)
	}
}

// TestRewriteDefinitionsRewritesRelayDefinitionWhenAddressIsSet checks that,
// once the relay configuration sets relay.address, the step rewrites both
// definitions and asks AddressSet about the level's relay configuration file.
func TestRewriteDefinitionsRewritesRelayDefinitionWhenAddressIsSet(t *testing.T) {
	opts := baseOptions(t)
	var cmds []string
	opts.Run = recordCommands(&cmds)
	var asked string
	opts.Relay = relayRewriteHooks(opts.Level, opts.Home, opts.GOOS, func(string) (bool, error) { return true, nil }, &asked)

	brokerPath := "home/alice/.config/systemd/user/peers.service"
	relayPath := "home/alice/.config/systemd/user/peers-relay.service"
	brokerFS := writeRootedFile(t, opts, brokerPath, "stale broker\n", 0o640)
	relayFS := writeRootedFile(t, opts, relayPath, "stale relay\n", 0o600)

	if err := RewriteDefinitions(opts); err != nil {
		t.Fatalf("RewriteDefinitions: %v", err)
	}
	brokerWant, err := SystemdUserUnit(opts.Exe)
	if err != nil {
		t.Fatalf("render the Broker definition: %v", err)
	}
	relayWant, err := RelaySystemdUserUnit(opts.Exe)
	if err != nil {
		t.Fatalf("render the relay definition: %v", err)
	}
	if got := mustReadFile(t, brokerFS); got != brokerWant {
		t.Errorf("Broker definition = %q, want %q", got, brokerWant)
	}
	if got := mustReadFile(t, relayFS); got != relayWant {
		t.Errorf("relay definition = %q, want %q", got, relayWant)
	}
	wantConfig := rooted(opts, relayPathsAt(opts.Level, opts.Home, opts.GOOS).ConfigFile)
	if asked != wantConfig {
		t.Errorf("AddressSet was asked about %q, want %q", asked, wantConfig)
	}
	if want := []string{"systemctl --user daemon-reload"}; !slices.Equal(cmds, want) {
		t.Errorf("commands = %q, want %q", cmds, want)
	}
}

// TestRewriteDefinitionsDoesNotAskRelayHooksWithoutARelayDefinition checks that
// a level with no relay definition neither fails for missing relay hooks nor
// asks AddressSet.
func TestRewriteDefinitionsDoesNotAskRelayHooksWithoutARelayDefinition(t *testing.T) {
	t.Run("missing relay hooks do not fail", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		writeRootedFile(t, opts, "home/alice/.config/systemd/user/peers.service", "stale broker\n", 0o640)

		if err := RewriteDefinitions(opts); err != nil {
			t.Fatalf("RewriteDefinitions: %v; want no relay hook needed without a relay definition", err)
		}
	})

	t.Run("AddressSet is not asked", func(t *testing.T) {
		opts := baseOptions(t)
		asked := false
		opts.Relay = RelayHooks{
			Paths: func(int) RelayPaths { return relayPathsAt(opts.Level, opts.Home, opts.GOOS) },
			AddressSet: func(string) (bool, error) {
				asked = true
				return true, nil
			},
		}
		writeRootedFile(t, opts, "home/alice/.config/systemd/user/peers.service", "stale broker\n", 0o640)

		if err := RewriteDefinitions(opts); err != nil {
			t.Fatalf("RewriteDefinitions: %v", err)
		}
		if asked {
			t.Error("AddressSet was asked although no relay definition exists")
		}
	})
}

// TestRewriteDefinitionsFailsNamingAMissingRelayHook checks that a relay
// definition with a missing Paths or AddressSet hook fails the step naming the
// hook and restores the Broker definition it already rewrote.
func TestRewriteDefinitionsFailsNamingAMissingRelayHook(t *testing.T) {
	paths := func(int) RelayPaths { return relayPathsAt(LevelUser, "/home/alice", "linux") }
	cases := []struct {
		name  string
		hooks RelayHooks
		want  string
	}{
		{name: "missing Paths", hooks: RelayHooks{AddressSet: func(string) (bool, error) { return true, nil }}, want: "Paths"},
		{name: "missing AddressSet", hooks: RelayHooks{Paths: paths}, want: "AddressSet"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			var cmds []string
			opts.Run = recordCommands(&cmds)
			opts.Relay = tc.hooks

			brokerFS := writeRootedFile(t, opts, "home/alice/.config/systemd/user/peers.service", "old broker\n", 0o640)
			writeRootedFile(t, opts, "home/alice/.config/systemd/user/peers-relay.service", "old relay\n", 0o600)

			err := RewriteDefinitions(opts)
			if err == nil {
				t.Fatal("RewriteDefinitions succeeded although a relay hook is missing")
			}
			for _, want := range []string{tc.want, "relay hook is not set"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want it to name %q", err, want)
				}
			}
			if got := mustReadFile(t, brokerFS); got != "old broker\n" {
				t.Errorf("Broker definition = %q, want the previous bytes %q", got, "old broker\n")
			}
			assertMode(t, brokerFS, 0o640)
			if want := []string{"systemctl --user daemon-reload"}; !slices.Equal(cmds, want) {
				t.Errorf("commands = %q, want the restore's single reload %q", cmds, want)
			}
		})
	}
}
