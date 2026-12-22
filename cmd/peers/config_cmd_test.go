package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/progname"
)

func configCalls(s *termcmdStub) int {
	return len(s.configGetCalls) + len(s.configSetCalls)
}

// TestAcceptFromRendersAsParsableYAML checks that config get and get_config
// render every accepted files.accept_from form as text that config.ParseValue
// turns back into the same list, so a value read from either tool can be set
// again without change.
func TestAcceptFromRendersAsParsableYAML(t *testing.T) {
	hex := func(n int) string { return strings.Repeat("a", n) }
	forms := []string{
		"*",
		"*@" + hex(12),
		"*@" + hex(64),
		"name@" + hex(12),
		"name [" + hex(6) + "]@" + hex(12),
		"name [" + hex(64) + "]@" + hex(64),
		"a[1] [abcdef]@" + hex(12),
	}
	for _, form := range forms {
		list := []string{form}
		rendered := map[string]string{
			"config get": termcmd.FormatStringList(list),
			"get_config": mcpserver.RenderStringList(list),
		}
		for tool, text := range rendered {
			parsed, err := config.ParseValue("files.accept_from", text)
			if err != nil {
				t.Errorf("%s rendered %q for %q, which does not parse: %v", tool, text, form, err)
				continue
			}
			if len(parsed.Strings) != 1 || parsed.Strings[0] != form {
				t.Errorf("%s rendered %q for %q, which parses as %v", tool, text, form, parsed.Strings)
			}
		}
	}
}

// TestStringListRendersAsParsableYAML checks that a path list holding a double
// quote or a backslash renders, from both config get and get_config, as text
// that config.ParseValue turns back into the same list.
func TestStringListRendersAsParsableYAML(t *testing.T) {
	lists := [][]string{
		{`/data/a "quoted" dir`},
		{`/data/a back\slash dir`},
		{`/data/a literal \n sequence`},
		{`/data/comma,"quote\`, `/data/other\entry`},
	}
	for _, list := range lists {
		rendered := map[string]string{
			"config get": termcmd.FormatStringList(list),
			"get_config": mcpserver.RenderStringList(list),
		}
		for tool, text := range rendered {
			parsed, err := config.ParseValue("files.no_write_dirs", text)
			if err != nil {
				t.Errorf("%s rendered %q for %q, which does not parse: %v", tool, text, list, err)
				continue
			}
			if !slices.Equal(parsed.Strings, list) {
				t.Errorf("%s rendered %q for %q, which parses as %q", tool, text, list, parsed.Strings)
			}
		}
	}
}

// TestConfigKeyCompletion checks that key completion offers the configuration
// keys, filtered by the typed word, only for the first positional argument.
func TestConfigKeyCompletion(t *testing.T) {
	all := broker.ConfigKeys()
	if len(all) == 0 {
		t.Fatal("broker.ConfigKeys returned no keys")
	}
	if !slices.Contains(all, "log.level") {
		t.Fatalf("broker.ConfigKeys does not contain log.level: %v", all)
	}
	prefix := all[0][:strings.IndexByte(all[0], '.')+1]
	var prefixed []string
	for _, name := range all {
		if strings.HasPrefix(name, prefix) {
			prefixed = append(prefixed, name)
		}
	}

	a, _, _ := newTermcmdApp(&termcmdStub{})
	root := newBrokerRoot(a)
	getCmd, _, err := root.Find([]string{"config", "get"})
	if err != nil {
		t.Fatalf("find config get: %v", err)
	}
	setCmd, _, err := root.Find([]string{"config", "set"})
	if err != nil {
		t.Fatalf("find config set: %v", err)
	}

	cases := []struct {
		name       string
		complete   func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective)
		args       []string
		toComplete string
		want       []string
	}{
		{"get offers every key", getCmd.ValidArgsFunction, nil, "", all},
		{"get offers a typed prefix", getCmd.ValidArgsFunction, nil, prefix, prefixed},
		{"get offers no relay pattern", getCmd.ValidArgsFunction, nil, "relays.", nil},
		{"get offers a known key", getCmd.ValidArgsFunction, nil, "log.level", []string{"log.level"}},
		{"get after the key", getCmd.ValidArgsFunction, []string{all[0]}, "", nil},
		{"set offers every fixed key", setCmd.ValidArgsFunction, nil, "", all},
		{"set offers a typed prefix", setCmd.ValidArgsFunction, nil, prefix, prefixed},
		{"set offers no relay pattern", setCmd.ValidArgsFunction, nil, "relays.", nil},
		{"set offers a known key", setCmd.ValidArgsFunction, nil, "log.level", []string{"log.level"}},
		{"set after the key", setCmd.ValidArgsFunction, []string{all[0]}, "", nil},
		{"set after a key and a value", setCmd.ValidArgsFunction, []string{all[0], "x"}, "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, directive := tc.complete(nil, tc.args, tc.toComplete)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("completion(%q, %q) = %v, want %v", tc.args, tc.toComplete, got, tc.want)
			}
			if directive != cobra.ShellCompDirectiveNoFileComp {
				t.Fatalf("directive = %v, want %v", directive, cobra.ShellCompDirectiveNoFileComp)
			}
		})
	}
}

// TestConfigCompletionEndToEnd checks that the hidden __complete command offers
// log.level for config get.
func TestConfigCompletionEndToEnd(t *testing.T) {
	a, stdout, _ := newTermcmdApp(&termcmdStub{})

	if got := a.runBroker(context.Background(), []string{"__complete", "config", "get", ""}); got != exitOK {
		t.Fatalf("run(__complete config get) = %d, want %d", got, exitOK)
	}
	if !strings.Contains(stdout.String(), "log.level") {
		t.Fatalf("stdout = %q, want it to offer log.level", stdout.String())
	}
}

// TestConfigCommandsAreWired checks that config is under the configuration
// group of peers-broker with its three verbs and key completion on the two
// key-taking verbs.
func TestConfigCommandsAreWired(t *testing.T) {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	root := newBrokerRoot(a)

	configCmd, _, err := root.Find([]string{"config"})
	if err != nil {
		t.Fatalf("find config: %v", err)
	}
	if configCmd.Name() != "config" {
		t.Fatalf("root command reached %q, want config", configCmd.CommandPath())
	}
	if configCmd.GroupID != groupConfig {
		t.Errorf("config group = %q, want %q", configCmd.GroupID, groupConfig)
	}
	for _, name := range []string{"list", "get", "set"} {
		if _, _, err := configCmd.Find([]string{name}); err != nil {
			t.Errorf("config %s: %v", name, err)
		}
	}
	for _, name := range []string{"get", "set"} {
		cmd, _, err := configCmd.Find([]string{name})
		if err != nil {
			t.Fatalf("config %s: %v", name, err)
		}
		if cmd.ValidArgsFunction == nil {
			t.Errorf("config %s has no key completion", name)
		}
	}
}

// TestConfigGetCallsRunner checks that config list and config get reach the
// runner with the expected key.
func TestConfigGetCallsRunner(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		wantKey string
	}{
		{"all items", []string{"config", "list"}, ""},
		{"one item", []string{"config", "get", "log.level"}, "log.level"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runBroker(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if len(stub.configGetCalls) != 1 {
				t.Fatalf("runConfigGet called %d times, want 1", len(stub.configGetCalls))
			}
			call := stub.configGetCalls[0]
			if call.key != tc.wantKey {
				t.Fatalf("runConfigGet key = %q, want %q", call.key, tc.wantKey)
			}
			if call.out != stdout {
				t.Fatalf("runConfigGet got writer %T, want app.stdout", call.out)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestConfigJSONFlag checks that --json reaches the runner on config list and
// config get.
func TestConfigJSONFlag(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		wantKey string
	}{
		{"list", []string{"config", "list", "--json"}, ""},
		{"get", []string{"config", "get", "log.level", "--json"}, "log.level"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runBroker(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if len(stub.configGetCalls) != 1 {
				t.Fatalf("runConfigGet called %d times, want 1", len(stub.configGetCalls))
			}
			call := stub.configGetCalls[0]
			if call.key != tc.wantKey || !call.asJSON {
				t.Fatalf("runConfigGet got (%q, json=%v), want (%q, json=true)", call.key, call.asJSON, tc.wantKey)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestConfigJSONFlagScope checks that --json is local to the commands that take
// it and that they carry the shared help text.
func TestConfigJSONFlagScope(t *testing.T) {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	root := a.newRootCommandFor(progname.Broker)

	for _, path := range [][]string{{"config", "list"}, {"config", "get"}, {"status"}} {
		cmd, _, err := root.Find(path)
		if err != nil {
			t.Fatalf("find %v: %v", path, err)
		}
		flag := cmd.Flags().Lookup("json")
		if flag == nil {
			t.Fatalf("%v has no --json flag", path)
		}
		if flag.Usage != jsonFlagHelp {
			t.Errorf("%v --json help = %q, want %q", path, flag.Usage, jsonFlagHelp)
		}
	}
	for _, path := range [][]string{{"config", "set"}, {"online"}} {
		cmd, _, err := root.Find(path)
		if err != nil {
			t.Fatalf("find %v: %v", path, err)
		}
		if cmd.Flags().Lookup("json") != nil {
			t.Errorf("%v has a --json flag, want it local to the commands that take it", path)
		}
	}
}

// TestConfigSetCallsRunner checks that config set passes the key and value to
// the runner.
func TestConfigSetCallsRunner(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := a.runBroker(context.Background(), []string{"config", "set", "log.level", "debug"}); got != exitOK {
		t.Fatalf("run(config set) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.configSetCalls) != 1 {
		t.Fatalf("runConfigSet called %d times, want 1", len(stub.configSetCalls))
	}
	call := stub.configSetCalls[0]
	if call.key != "log.level" || call.value != "debug" {
		t.Fatalf("runConfigSet got (%q, %q), want (log.level, debug)", call.key, call.value)
	}
	if call.out != stdout {
		t.Fatalf("runConfigSet got writer %T, want app.stdout", call.out)
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
}

// TestConfigCommandErrorsExitOne checks that a runtime error on a config command
// writes one line and exits 1.
func TestConfigCommandErrorsExitOne(t *testing.T) {
	errDenied := errors.New("permission_denied: not allowed")
	cases := []struct {
		name    string
		args    []string
		command string
		prepare func(*termcmdStub)
	}{
		{
			name: "config list", args: []string{"config", "list"}, command: "config list",
			prepare: func(s *termcmdStub) { s.configGetErr = errDenied },
		},
		{
			name: "config get", args: []string{"config", "get", "broker.alias"}, command: "config get",
			prepare: func(s *termcmdStub) { s.configGetErr = errDenied },
		},
		{
			name: "config list json", args: []string{"config", "list", "--json"}, command: "config list",
			prepare: func(s *termcmdStub) { s.configGetErr = errDenied },
		},
		{
			name: "config get json", args: []string{"config", "get", "broker.alias", "--json"}, command: "config get",
			prepare: func(s *termcmdStub) { s.configGetErr = errDenied },
		},
		{
			name: "config set", args: []string{"config", "set", "k", "v"}, command: "config set",
			prepare: func(s *termcmdStub) { s.configSetErr = errDenied },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			tc.prepare(stub)
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runBroker(context.Background(), tc.args); got != exitFailure {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitFailure)
			}
			if want := "peers-broker " + tc.command + ": permission_denied: not allowed\n"; stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

// TestConfigUsageErrors checks the usage diagnostic for each malformed config
// invocation.
func TestConfigUsageErrors(t *testing.T) {
	cases := []struct {
		name       string
		args       []string
		wantStderr string
	}{
		{name: "config without verb", args: []string{"config"}},
		{
			name:       "config unknown verb",
			args:       []string{"config", "bogus"},
			wantStderr: usageDiagnostic("peers-broker config", `unknown command "bogus" for "peers-broker config"`),
		},
		{
			name:       "config list extra argument",
			args:       []string{"config", "list", "x"},
			wantStderr: usageDiagnostic("peers-broker config list", `unexpected argument "x"`),
		},
		{
			name:       "config get unknown flag",
			args:       []string{"config", "get", "--bogus"},
			wantStderr: usageDiagnostic("peers-broker config get", "unknown flag: --bogus"),
		},
		{
			name:       "config set has no json flag",
			args:       []string{"config", "set", "--json"},
			wantStderr: usageDiagnostic("peers-broker config set", "unknown flag: --json"),
		},
		{
			name:       "config get without key",
			args:       []string{"config", "get"},
			wantStderr: usageDiagnostic("peers-broker config get", "accepts 1 arg(s), received 0"),
		},
		{
			name:       "config get extra argument",
			args:       []string{"config", "get", "a", "b"},
			wantStderr: usageDiagnostic("peers-broker config get", "accepts 1 arg(s), received 2"),
		},
		{
			name:       "config set missing value",
			args:       []string{"config", "set", "key"},
			wantStderr: usageDiagnostic("peers-broker config set", "accepts 2 arg(s), received 1"),
		},
		{
			name:       "config set extra argument",
			args:       []string{"config", "set", "k", "v", "x"},
			wantStderr: usageDiagnostic("peers-broker config set", "accepts 2 arg(s), received 3"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runBroker(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			if calls := configCalls(stub); calls != 0 {
				t.Fatalf("dependencies called %d times, want 0", calls)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if tc.wantStderr != "" {
				if got := stderr.String(); got != tc.wantStderr {
					t.Fatalf("stderr = %q, want %q", got, tc.wantStderr)
				}
				return
			}
			if !strings.Contains(stderr.String(), "Usage:") || !strings.Contains(stderr.String(), "peers-broker config") {
				t.Fatalf("stderr = %q, want the config usage", stderr.String())
			}
		})
	}
}

// TestRelayEntriesNotUnderConfig checks that no program's config command
// carries a relay subcommand and that the old relay entry paths fail as
// unknown commands everywhere: relay entries are managed by peers relay.
func TestRelayEntriesNotUnderConfig(t *testing.T) {
	for _, prog := range []string{progname.Client, progname.Broker, progname.Relay} {
		a, _, _ := newTermcmdApp(&termcmdStub{})
		root := a.newRootCommandFor(prog)
		configCmd, _, err := root.Find([]string{"config"})
		if err != nil || configCmd.Name() != "config" {
			continue
		}
		for _, sub := range configCmd.Commands() {
			if sub.Name() == "relay" {
				t.Errorf("%s config carries a relay subcommand, want none", prog)
			}
		}
	}

	cases := [][]string{
		{progname.Client, "config", "relay", "list"},
		{progname.Client, "config", "relay", "add"},
		{progname.Broker, "config", "relay", "add"},
	}
	for _, tc := range cases {
		prog, args := tc[0], tc[1:]
		a, stdout, stderr, stub := newDispatchApp("dev")
		if got := a.run(context.Background(), prog, args); got != exitUsage {
			t.Errorf("%s %s exit = %d, want %d (stderr %q)", prog, strings.Join(args, " "), got, exitUsage, stderr.String())
		}
		if stdout.Len() != 0 {
			t.Errorf("%s %s stdout = %q, want empty", prog, strings.Join(args, " "), stdout.String())
		}
		stub.assertNoCalls(t)
	}
}

// TestConfigHelp checks that each config command prints its usage on -h or
// --help.
func TestConfigHelp(t *testing.T) {
	cases := []struct {
		name      string
		args      []string
		wantUsage string
	}{
		{"config -h", []string{"config", "-h"}, "peers-broker config"},
		{"config --help", []string{"config", "--help"}, "peers-broker config"},
		{"config list -h", []string{"config", "list", "-h"}, "peers-broker config list"},
		{"config list --help", []string{"config", "list", "--help"}, "peers-broker config list"},
		{"config get -h", []string{"config", "get", "-h"}, "peers-broker config get <key>"},
		{"config get after key", []string{"config", "get", "broker.alias", "--help"}, "peers-broker config get <key>"},
		{"config set --help", []string{"config", "set", "--help"}, "peers-broker config set <key> <value>"},
		{"config set after value", []string{"config", "set", "k", "v", "-h"}, "peers-broker config set <key> <value>"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := a.runBroker(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if calls := configCalls(stub); calls != 0 {
				t.Fatalf("dependencies called %d times, want 0", calls)
			}
			if !strings.Contains(stdout.String(), tc.wantUsage) {
				t.Fatalf("stdout = %q, want it to contain %q", stdout.String(), tc.wantUsage)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestConfigDirFlagShared checks that config list, get and set carry the shared
// --dir flag help text.
func TestConfigDirFlagShared(t *testing.T) {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	root := a.newRootCommandFor(progname.Broker)
	for _, path := range [][]string{{"config", "list"}, {"config", "get"}, {"config", "set"}} {
		cmd, _, err := root.Find(path)
		if err != nil {
			t.Fatalf("find %v: %v", path, err)
		}
		flag := cmd.Flags().Lookup("dir")
		if flag == nil {
			t.Fatalf("%v has no --dir flag", path)
		}
		if flag.Usage != dirFlagHelp {
			t.Errorf("%v --dir help = %q, want %q", path, flag.Usage, dirFlagHelp)
		}
	}
}

// TestConfigCommandsPassDirSelector checks that --dir opens the directory and
// passes the resulting selector to the runner, and calls done afterwards.
func TestConfigCommandsPassDirSelector(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")
	cases := []struct {
		name string
		args []string
	}{
		{"list", []string{"config", "list", "--dir", dir}},
		{"get", []string{"config", "get", "broker.alias", "--dir", dir}},
		{"set", []string{"config", "set", "broker.alias", "ci-2", "--dir", dir}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sentinel := termcmd.Selector(func(context.Context) (string, termcmd.Dialer, error) {
				return dir, nil, nil
			})
			opened := 0
			doneCalls := 0
			var gotDir string
			var gotStderr io.Writer
			stub := &termcmdStub{}
			stub.openDir = func(_ context.Context, d string, w io.Writer) (termcmd.Selector, func(), error) {
				opened++
				gotDir, gotStderr = d, w
				return sentinel, func() { doneCalls++ }, nil
			}
			a, stdout, stderr := newTermcmdApp(stub)
			if got := a.runBroker(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run %v = %d, want 0 (stderr %q)", tc.args, got, stderr.String())
			}
			if opened != 1 {
				t.Fatalf("openDir called %d times, want 1", opened)
			}
			if gotDir != dir || gotStderr != a.stderr {
				t.Errorf("openDir got (%q, %T), want (%q, a.stderr)", gotDir, gotStderr, dir)
			}
			if doneCalls != 1 {
				t.Errorf("openDir done called %d times, want 1", doneCalls)
			}
			var sel termcmd.Selector
			if tc.name == "set" {
				sel = stub.configSetCalls[0].sel
			} else {
				sel = stub.configGetCalls[0].sel
			}
			path, _, err := sel(context.Background())
			if err != nil || path != dir {
				t.Errorf("passes selector with path %q, err %v, want %q", path, err, dir)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Errorf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestConfigCommandsWithDir runs config set, get and list against a real
// persistence directory: the change persists in config.yaml, the change line
// names the directory, and held and uninitialised directories fail as stated.
func TestConfigCommandsWithDir(t *testing.T) {
	p := filepath.Join(t.TempDir(), "persist")
	if _, err := broker.InitDir(p, "dir-alias"); err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	run := func(args ...string) (int, string, string) {
		stdout, stderr := new(bytes.Buffer), new(bytes.Buffer)
		a := &app{stdout: stdout, stderr: stderr, deps: realDeps("test")}
		return a.runBroker(context.Background(), args), stdout.String(), stderr.String()
	}

	code, stdout, stderr := run("config", "set", "broker.alias", "ci-2", "--dir", p)
	if code != exitOK {
		t.Fatalf("config set --dir exit = %d, stderr %q", code, stderr)
	}
	wantChange := "Changed broker.alias on the Broker of persistence directory " + p + ": dir-alias -> ci-2\n"
	if stdout != wantChange {
		t.Errorf("config set stdout = %q, want %q", stdout, wantChange)
	}
	if stderr != "" {
		t.Errorf("config set stderr = %q, want empty", stderr)
	}

	code, stdout, stderr = run("config", "get", "broker.alias", "--dir", p)
	if code != exitOK {
		t.Fatalf("config get --dir exit = %d, stderr %q", code, stderr)
	}
	if !strings.HasPrefix(stdout, "broker.alias = ci-2\n") {
		t.Errorf("config get stdout = %q, want it to start with broker.alias = ci-2", stdout)
	}
	if stderr != "" {
		t.Errorf("config get stderr = %q, want empty", stderr)
	}

	code, stdout, stderr = run("config", "list", "--dir", p)
	if code != exitOK {
		t.Fatalf("config list --dir exit = %d, stderr %q", code, stderr)
	}
	for _, want := range []string{"broker.alias = ci-2\n", "log.level ="} {
		if !strings.Contains(stdout, want) {
			t.Errorf("config list stdout does not contain %q:\n%s", want, stdout)
		}
	}
	if stderr != "" {
		t.Errorf("config list stderr = %q, want empty", stderr)
	}

	held, err := broker.OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("holding P: %v", err)
	}
	code, stdout, stderr = run("config", "get", "broker.alias", "--dir", p)
	held.Close()
	if code != exitFailure {
		t.Fatalf("config get on a held P exit = %d, want %d (stderr %q)", code, exitFailure, stderr)
	}
	if stdout != "" {
		t.Errorf("config get on a held P wrote %q to stdout, want empty", stdout)
	}
	if !strings.Contains(stderr, "is in use by a peers command given --dir") || !strings.Contains(stderr, p) {
		t.Errorf("config get on a held P stderr = %q, want the holder text naming P", stderr)
	}

	uninit := t.TempDir()
	if err := os.Chmod(uninit, 0o755); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = run("config", "get", "broker.alias", "--dir", uninit)
	if code != exitFailure {
		t.Fatalf("config get on an uninitialised directory exit = %d, want %d (stderr %q)", code, exitFailure, stderr)
	}
	if stdout != "" {
		t.Errorf("config get on an uninitialised directory wrote %q to stdout, want empty", stdout)
	}
	if want := "peers-broker init --dir " + uninit; !strings.Contains(stderr, want) {
		t.Errorf("config get on an uninitialised directory stderr = %q, want %q", stderr, want)
	}
	if entries, err := os.ReadDir(uninit); err != nil || len(entries) != 0 {
		t.Errorf("the uninitialised directory changed: %v, %v", entries, err)
	}
}
