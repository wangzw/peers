package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/relay"
)

const (
	relayConfigTestFile       = "/etc/peers/relay.yaml"
	relayConfigTestDataDir    = "/var/lib/peers-relay"
	relayConfigTestStatusFile = "/run/peers-relay/relay-status.json"
)

// relayConfigTestEntries holds one entry of every value kind the document
// names, deliberately out of key order.
func relayConfigTestEntries() []relay.ConfigEntry {
	return []relay.ConfigEntry{
		{Key: "update.check", Type: relay.ConfigTypeBool, Value: true, Doc: "Whether to check for updates."},
		{Key: "relay.trusted_gateways", Type: relay.ConfigTypeStringList, Value: []string{"127.0.0.1", "10.0.0.0/8"}, Doc: "Gateways whose forwarding headers are trusted."},
		{Key: "relay.max_connections", Type: relay.ConfigTypeInt, Value: int64(2048), Doc: "Largest number of open connections."},
		{Key: "relay.address", Type: relay.ConfigTypeString, Value: "", Doc: "The address Brokers use to reach this relay."},
		{Key: "relay.handshake_timeout", Type: relay.ConfigTypeDuration, Value: "10s", Doc: "Time allowed to send a complete request."},
		{Key: "log.level", Type: relay.ConfigTypeString, Value: "debug", Doc: "Log level."},
	}
}

// relayConfigTestPaths is the paths seam of the config tests: it records the
// euid it saw and returns the system-level paths.
func relayConfigTestPaths(gotEUID *int) func(int) (relay.Paths, error) {
	return func(euid int) (relay.Paths, error) {
		*gotEUID = euid
		return relay.Paths{Level: relay.LevelSystem, ConfigFile: relayConfigTestFile, DataDir: relayConfigTestDataDir}, nil
	}
}

// TestRelayConfigList checks the text lines of peers-relay config list: every
// entry sorted by key, its value line and its description indented four spaces,
// with the value spellings the Broker's list uses, reached through the seams
// with the level's file and data directory.
func TestRelayConfigList(t *testing.T) {
	var gotEUID int
	var gotFile, gotDataDir string
	a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
		d.relayConfigPaths = func(euid int) (relay.Paths, error) {
			gotEUID = euid
			return relay.Paths{Level: relay.LevelSystem, ConfigFile: relayConfigTestFile, DataDir: relayConfigTestDataDir}, nil
		}
		d.relayConfigList = func(path, defaultDataDir string) ([]relay.ConfigEntry, error) {
			gotFile, gotDataDir = path, defaultDataDir
			return relayConfigTestEntries(), nil
		}
	})

	if code := a.runRelay(context.Background(), []string{"config", "list"}); code != exitOK {
		t.Fatalf("run(relay config list) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
	want := "" +
		"log.level = debug\n" +
		"    Log level.\n" +
		"relay.address = -\n" +
		"    The address Brokers use to reach this relay.\n" +
		"relay.handshake_timeout = 10s\n" +
		"    Time allowed to send a complete request.\n" +
		"relay.max_connections = 2048\n" +
		"    Largest number of open connections.\n" +
		"relay.trusted_gateways = [127.0.0.1, 10.0.0.0/8]\n" +
		"    Gateways whose forwarding headers are trusted.\n" +
		"update.check = true\n" +
		"    Whether to check for updates.\n"
	if got := stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
	if gotEUID != 1000 {
		t.Errorf("relayConfigPaths received euid %d, want 1000", gotEUID)
	}
	if gotFile != relayConfigTestFile || gotDataDir != relayConfigTestDataDir {
		t.Errorf("relayConfigList received (%q, %q), want (%q, %q)",
			gotFile, gotDataDir, relayConfigTestFile, relayConfigTestDataDir)
	}
}

// TestRelayConfigListJSON checks the JSON document of peers-relay config list:
// format first, entries sorted by key, values as JSON types.
func TestRelayConfigListJSON(t *testing.T) {
	a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
		d.relayConfigPaths = relayConfigTestPaths(new(int))
		d.relayConfigList = func(string, string) ([]relay.ConfigEntry, error) {
			return relayConfigTestEntries(), nil
		}
	})

	if code := a.runRelay(context.Background(), []string{"config", "list", "--json"}); code != exitOK {
		t.Fatalf("run(relay config list --json) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
	want := `{"format":1,"entries":[` +
		`{"key":"log.level","type":"string","value":"debug"},` +
		`{"key":"relay.address","type":"string","value":""},` +
		`{"key":"relay.handshake_timeout","type":"duration","value":"10s"},` +
		`{"key":"relay.max_connections","type":"int","value":2048},` +
		`{"key":"relay.trusted_gateways","type":"string_list","value":["127.0.0.1","10.0.0.0/8"]},` +
		`{"key":"update.check","type":"bool","value":true}]}` + "\n"
	if got := stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
}

// TestRelayConfigGet checks the value line and the description line of
// peers-relay config get and that the seam receives the key.
func TestRelayConfigGet(t *testing.T) {
	var gotKey string
	a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
		d.relayConfigPaths = relayConfigTestPaths(new(int))
		d.relayConfigGet = func(path, defaultDataDir, key string) (relay.ConfigEntry, error) {
			if path != relayConfigTestFile || defaultDataDir != relayConfigTestDataDir {
				t.Errorf("relayConfigGet path = (%q, %q), want (%q, %q)",
					path, defaultDataDir, relayConfigTestFile, relayConfigTestDataDir)
			}
			gotKey = key
			return relay.ConfigEntry{
				Key: key, Type: relay.ConfigTypeString, Value: "relay.example.test:17444",
				Doc: "The address Brokers use to reach this relay.",
			}, nil
		}
	})

	if code := a.runRelay(context.Background(), []string{"config", "get", "relay.address"}); code != exitOK {
		t.Fatalf("run(relay config get) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
	if gotKey != "relay.address" {
		t.Errorf("relayConfigGet received key %q, want %q", gotKey, "relay.address")
	}
	want := "relay.address = relay.example.test:17444\n" +
		"    The address Brokers use to reach this relay.\n"
	if stdout.String() != want {
		t.Errorf("stdout = %q, want %q", stdout.String(), want)
	}
}

// TestRelayConfigGetJSON checks the one-entry JSON document of config get.
func TestRelayConfigGetJSON(t *testing.T) {
	a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
		d.relayConfigPaths = relayConfigTestPaths(new(int))
		d.relayConfigGet = func(_, _, key string) (relay.ConfigEntry, error) {
			return relay.ConfigEntry{
				Key: key, Type: relay.ConfigTypeString, Value: "relay.example.test:17444",
				Doc: "The address Brokers use to reach this relay.",
			}, nil
		}
	})

	if code := a.runRelay(context.Background(), []string{"config", "get", "relay.address", "--json"}); code != exitOK {
		t.Fatalf("run(relay config get --json) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
	want := `{"format":1,"entries":[{"key":"relay.address","type":"string","value":"relay.example.test:17444"}]}` + "\n"
	if got := stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
}

// TestRelayConfigSet checks the change line, the adoption line for a key that
// applies at once, the next-start line for a next-start key whose value
// changes, the absence of either when the value is already in force, and the
// seam arguments.
func TestRelayConfigSet(t *testing.T) {
	tests := []struct {
		name     string
		key      string
		value    string
		change   relay.ConfigChange
		adoption relay.AdoptionResult
		wantWait bool
		want     string
	}{
		{
			name:  "next-start key",
			key:   "relay.listen",
			value: ":17444",
			change: relay.ConfigChange{
				Path: relayConfigTestFile, Key: "relay.listen", Old: "", New: ":17444", NextStart: true,
			},
			want: "Changed relay.listen in the system-level relay configuration file /etc/peers/relay.yaml: - -> :17444\n" +
				"The change applies at the next start of the relay service; restart it with peers-relay restart.\n",
		},
		{
			name:  "next-start key already in force",
			key:   "relay.listen",
			value: ":17444",
			change: relay.ConfigChange{
				Path: relayConfigTestFile, Key: "relay.listen", Old: ":17444", New: ":17444", NextStart: true,
			},
			want: "Changed relay.listen in the system-level relay configuration file /etc/peers/relay.yaml: :17444 -> :17444\n",
		},
		{
			name:  "key applied at once with no relay running",
			key:   "log.level",
			value: "debug",
			change: relay.ConfigChange{
				Path: relayConfigTestFile, Key: "log.level", Old: "info", New: "debug",
			},
			adoption: relay.AdoptionResult{Adoption: relay.NotRunning},
			wantWait: true,
			want:     "Changed log.level in the system-level relay configuration file /etc/peers/relay.yaml: info -> debug\n",
		},
		{
			name:  "key applied at once and adopted",
			key:   "log.level",
			value: "debug",
			change: relay.ConfigChange{
				Path: relayConfigTestFile, Key: "log.level", Old: "info", New: "debug", Digest: "sha256:0123456789abcdef",
			},
			adoption: relay.AdoptionResult{Adoption: relay.Adopted, PID: 4242},
			wantWait: true,
			want: "Changed log.level in the system-level relay configuration file /etc/peers/relay.yaml: info -> debug\n" +
				"The running system-level relay (pid 4242) has adopted the change.\n",
		},
		{
			name:  "key applied at once already in force",
			key:   "log.level",
			value: "debug",
			change: relay.ConfigChange{
				Path: relayConfigTestFile, Key: "log.level", Old: "debug", New: "debug",
			},
			want: "Changed log.level in the system-level relay configuration file /etc/peers/relay.yaml: debug -> debug\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotKey, gotValue string
			var waited bool
			a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
				d.relayConfigPaths = relayConfigTestPaths(new(int))
				d.relayStatusFile = func(int) (string, error) { return relayConfigTestStatusFile, nil }
				d.relayConfigSet = func(path, defaultDataDir, key, value string) (relay.ConfigChange, error) {
					if path != relayConfigTestFile || defaultDataDir != relayConfigTestDataDir {
						t.Errorf("relayConfigSet path = (%q, %q), want (%q, %q)",
							path, defaultDataDir, relayConfigTestFile, relayConfigTestDataDir)
					}
					gotKey, gotValue = key, value
					return tc.change, nil
				}
				d.relayWaitAdopted = func(_ context.Context, req relay.AdoptionRequest) (relay.AdoptionResult, error) {
					waited = true
					if !req.Config || req.StatusFile != relayConfigTestStatusFile || req.Digest != tc.change.Digest {
						t.Errorf("relayWaitAdopted request = %+v, want the config digest %q from %q",
							req, tc.change.Digest, relayConfigTestStatusFile)
					}
					return tc.adoption, nil
				}
			})

			if code := a.runRelay(context.Background(), []string{"config", "set", tc.key, tc.value}); code != exitOK {
				t.Fatalf("run(relay config set) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			if gotKey != tc.key || gotValue != tc.value {
				t.Errorf("relayConfigSet received (%q, %q), want (%q, %q)", gotKey, gotValue, tc.key, tc.value)
			}
			if waited != tc.wantWait {
				t.Errorf("relayWaitAdopted called = %v, want %v", waited, tc.wantWait)
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestRelayConfigSetUnadoptedTimeout checks that a set of a key applied at once
// exits 1 with the wording the user and key commands use when the relay does not
// report adopting the change.
func TestRelayConfigSetUnadoptedTimeout(t *testing.T) {
	a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
		d.relayConfigPaths = relayConfigTestPaths(new(int))
		d.relayStatusFile = func(int) (string, error) { return relayConfigTestStatusFile, nil }
		d.relayConfigSet = func(string, string, string, string) (relay.ConfigChange, error) {
			return relay.ConfigChange{
				Path: relayConfigTestFile, Key: "log.level", Old: "info", New: "debug", Digest: "sha256:0123456789abcdef",
			}, nil
		}
		d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
			return relay.AdoptionResult{}, &relay.NotAdoptedError{
				PID:    4242,
				Reason: "it did not report adopting it within 10s; check the relay's log",
			}
		}
	})

	code := a.runRelay(context.Background(), []string{"config", "set", "log.level", "debug"})
	if code == exitOK {
		t.Fatalf("run(relay config set) = %d, want a failure", code)
	}
	if got, want := stdout.String(), "Changed log.level in the system-level relay configuration file /etc/peers/relay.yaml: info -> debug\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	want := "cannot confirm that the running system-level relay (pid 4242) adopted the change: it did not report adopting it within 10s; check the relay's log"
	if !strings.Contains(stderr.String(), want) {
		t.Errorf("stderr = %q, want it to contain %q", stderr.String(), want)
	}
}

// TestRelayConfigQuotaCommandsWire runs the real peers-relay config list, get
// and set over a temporary configuration file for the four traffic quota keys,
// including an explicit zero per-user override.
func TestRelayConfigQuotaCommandsWire(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "relay.yaml")
	if err := os.WriteFile(configPath, relay.ConfigTemplate(), 0o600); err != nil {
		t.Fatal(err)
	}
	statusPath := filepath.Join(dir, "relay-status.json")
	d := realDeps("dev")
	d.relayConfigPaths = func(int) (relay.Paths, error) {
		return relay.Paths{Level: relay.LevelUser, ConfigFile: configPath, DataDir: dir, StatusFile: statusPath}, nil
	}
	d.relayStatusFile = func(int) (string, error) { return statusPath, nil }
	run := func(args ...string) (string, string, int) {
		stdout := new(bytes.Buffer)
		stderr := new(bytes.Buffer)
		a := &app{stdin: strings.NewReader(""), stdout: stdout, stderr: stderr, version: "dev", deps: d}
		code := a.runRelay(context.Background(), args)
		return stdout.String(), stderr.String(), code
	}

	out, stderr, code := run("config", "get", "limits.quota")
	if code != exitOK {
		t.Fatalf("config get limits.quota = %d (stderr %q)", code, stderr)
	}
	if want := "limits.quota = 0\n"; !strings.HasPrefix(out, want) {
		t.Errorf("config get limits.quota = %q, want it to begin with %q", out, want)
	}
	out, stderr, code = run("config", "get", "limits.quota_period")
	if code != exitOK {
		t.Fatalf("config get limits.quota_period = %d (stderr %q)", code, stderr)
	}
	if want := "limits.quota_period = month\n"; !strings.HasPrefix(out, want) {
		t.Errorf("config get limits.quota_period = %q, want it to begin with %q", out, want)
	}

	for _, set := range [][2]string{
		{"limits.quota", "10485760"},
		{"limits.quota_period", "day"},
		{"user_limits.alice.quota", "0"},
		{"user_limits.alice.quota_period", "week"},
	} {
		out, stderr, code = run("config", "set", set[0], set[1])
		if code != exitOK {
			t.Fatalf("config set %s %s = %d (stderr %q, stdout %q)", set[0], set[1], code, stderr, out)
		}
		if !strings.Contains(out, "Changed "+set[0]) {
			t.Errorf("config set %s output = %q, want the change line", set[0], out)
		}
	}
	out, stderr, code = run("config", "list")
	if code != exitOK {
		t.Fatalf("config list = %d (stderr %q)", code, stderr)
	}
	for _, want := range []string{
		"limits.quota = 10485760\n",
		"limits.quota_period = day\n",
		"user_limits.alice.quota = 0\n",
		"user_limits.alice.quota_period = week\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("config list does not contain %q:\n%s", want, out)
		}
	}
	if _, stderr, code := run("config", "get", "limits.quota_period"); code != exitOK || stderr != "" {
		t.Errorf("final config get = %d (stderr %q)", code, stderr)
	}
}

// TestRelayConfigUsageErrors checks that the two argument-count errors exit 2
// without reaching a seam.
func TestRelayConfigUsageErrors(t *testing.T) {
	for _, args := range [][]string{
		{"config", "get"},
		{"config", "set", "log.level"},
		{"config", "list", "extra"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			reached := false
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayConfigPaths = func(int) (relay.Paths, error) {
					reached = true
					return relay.Paths{}, nil
				}
			})

			if code := a.runRelay(context.Background(), args); code != exitUsage {
				t.Fatalf("run(%v) = %d, want %d (stderr %q)", args, code, exitUsage, stderr.String())
			}
			if reached {
				t.Error("a seam was reached for a usage error")
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if !strings.Contains(stderr.String(), "Run 'peers-relay") {
				t.Errorf("stderr = %q, want the usage hint", stderr.String())
			}
		})
	}
}

// TestRelayConfigSeamErrors checks that a seam error exits 1 with empty standard
// output and the error on standard error.
func TestRelayConfigSeamErrors(t *testing.T) {
	seamErr := errors.New("cannot read /etc/peers/relay.yaml: permission denied")
	tests := []struct {
		name string
		args []string
		bind func(*deps)
	}{
		{
			name: "list",
			args: []string{"config", "list"},
			bind: func(d *deps) {
				d.relayConfigList = func(string, string) ([]relay.ConfigEntry, error) { return nil, seamErr }
			},
		},
		{
			name: "get",
			args: []string{"config", "get", "relay.address"},
			bind: func(d *deps) {
				d.relayConfigGet = func(string, string, string) (relay.ConfigEntry, error) {
					return relay.ConfigEntry{}, seamErr
				}
			},
		},
		{
			name: "set",
			args: []string{"config", "set", "log.level", "debug"},
			bind: func(d *deps) {
				d.relayConfigSet = func(string, string, string, string) (relay.ConfigChange, error) {
					return relay.ConfigChange{}, seamErr
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayConfigPaths = relayConfigTestPaths(new(int))
				tc.bind(d)
			})

			if code := a.runRelay(context.Background(), tc.args); code != exitFailure {
				t.Fatalf("run(%v) = %d, want %d", tc.args, code, exitFailure)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if !strings.Contains(stderr.String(), seamErr.Error()) {
				t.Errorf("stderr = %q, want it to name %q", stderr.String(), seamErr.Error())
			}
		})
	}
}

// TestRelayConfigKeyCompletion checks that get and set offer the fixed relay
// keys, filtered by the typed word and only for the first positional argument.
func TestRelayConfigKeyCompletion(t *testing.T) {
	keys := relay.ConfigKeyNames()
	if len(keys) == 0 {
		t.Fatal("relay.ConfigKeyNames returned no keys")
	}
	if !slices.Contains(keys, "relay.listen") {
		t.Fatalf("relay.ConfigKeyNames does not contain relay.listen: %v", keys)
	}
	a, _, _ := newRelayTestApp(1000, nil)
	root := newRelayRoot(a)

	getCmd, _, err := root.Find([]string{"config", "get"})
	if err != nil {
		t.Fatalf("find config get: %v", err)
	}
	setCmd, _, err := root.Find([]string{"config", "set"})
	if err != nil {
		t.Fatalf("find config set: %v", err)
	}

	cases := []struct {
		name     string
		complete func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective)
		args     []string
		prefix   string
		want     []string
	}{
		{"get offers every key", getCmd.ValidArgsFunction, nil, "", keys},
		{"get offers a typed prefix", getCmd.ValidArgsFunction, nil, "log.", []string{"log.level"}},
		{"get offers no key after one", getCmd.ValidArgsFunction, []string{"log.level"}, "", nil},
		{"set offers every key", setCmd.ValidArgsFunction, nil, "", keys},
		{"set offers a typed prefix", setCmd.ValidArgsFunction, nil, "relay.listen", []string{"relay.listen"}},
		{"set offers no key after one", setCmd.ValidArgsFunction, []string{"log.level"}, "", nil},
		{"set offers no key after a value", setCmd.ValidArgsFunction, []string{"log.level", "debug"}, "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, directive := tc.complete(nil, tc.args, tc.prefix)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("completion(%q, %q) = %v, want %v", tc.args, tc.prefix, got, tc.want)
			}
			if directive != cobra.ShellCompDirectiveNoFileComp {
				t.Fatalf("directive = %v, want %v", directive, cobra.ShellCompDirectiveNoFileComp)
			}
		})
	}
}

// TestRelayConfigCommandsAreWired checks that config sits in the Configuration
// group of peers-relay with its three verbs.
func TestRelayConfigCommandsAreWired(t *testing.T) {
	a, _, _ := newRelayTestApp(1000, nil)
	root := newRelayRoot(a)

	configCmd, _, err := root.Find([]string{"config"})
	if err != nil {
		t.Fatalf("find config: %v", err)
	}
	if configCmd.GroupID != groupConfig {
		t.Errorf("config group = %q, want %q", configCmd.GroupID, groupConfig)
	}
	var names []string
	for _, child := range configCmd.Commands() {
		names = append(names, child.Name())
	}
	slices.Sort(names)
	if want := []string{"get", "list", "set"}; !slices.Equal(names, want) {
		t.Errorf("config subcommands = %v, want %v", names, want)
	}
}

// TestRelayConfigAbsentFromOtherTrees checks that the relay config keys stay
// out of peers-broker config and the client tree keeps its own config relay.
func TestRelayConfigAbsentFromOtherTrees(t *testing.T) {
	a, _, _ := newRelayTestApp(1000, nil)

	brokerRoot := newBrokerRoot(a)
	getCmd, _, err := brokerRoot.Find([]string{"config", "get"})
	if err != nil {
		t.Fatalf("find peers-broker config get: %v", err)
	}
	if got, _ := getCmd.ValidArgsFunction(nil, nil, "relay.listen"); len(got) != 0 {
		t.Errorf("peers-broker config get offered %v, want no relay key", got)
	}

	clientRoot := newClientRoot(a)
	for _, child := range clientRoot.Commands() {
		if child.Name() == "config" {
			t.Error("the client tree has a bare config command, want none")
		}
	}
	found, _, err := clientRoot.Find([]string{"relay", "list"})
	if err != nil || found.CommandPath() != "peers relay list" {
		t.Errorf("find peers relay list = (%q, %v), want the client's relay entries command", found.CommandPath(), err)
	}
}
