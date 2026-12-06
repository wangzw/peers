package service

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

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
