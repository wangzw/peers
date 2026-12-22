package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/spf13/cobra"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/testkit/refpage"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"
)

// The release contract: version keeps its package path, name and type so
// -ldflags "-X main.version=<version>" keeps working.
var _ string = version

// TestRunGuardedTurnsAPanicIntoExitFailure checks that a panic becomes
// exitFailure rather than the Go runtime's status 2.
func TestRunGuardedTurnsAPanicIntoExitFailure(t *testing.T) {
	var stderr bytes.Buffer
	code := runGuarded(&stderr, progname.Broker, func() int { panic("boom") })
	if code != exitFailure {
		t.Fatalf("runGuarded(panic) = %d, want %d", code, exitFailure)
	}
	if got, want := stderr.String(), "peers-broker: internal error: boom\n"; got != want {
		t.Errorf("stderr = %q, want %q", got, want)
	}
}

func newDispatchApp(ver string) (*app, *bytes.Buffer, *bytes.Buffer, *stubDeps) {
	stub := &stubDeps{}
	stdout := new(bytes.Buffer)
	stderr := new(bytes.Buffer)
	a := &app{
		stdin:   strings.NewReader(""),
		stdout:  stdout,
		stderr:  stderr,
		version: ver,
		deps:    stub.deps(),
	}
	return a, stdout, stderr, stub
}

// TestVersionPrintsInjectedVersion checks that --version writes the injected
// version to stdout and exits 0.
func TestVersionPrintsInjectedVersion(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("v1.2.3")

	if got := a.runClient(context.Background(), []string{"--version"}); got != exitOK {
		t.Fatalf("run(--version) = %d, want %d", got, exitOK)
	}
	if want := "peers v1.2.3\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestMainVersionContract checks that the default version is dev and --version
// reports it.
func TestMainVersionContract(t *testing.T) {
	if version != "dev" {
		t.Fatalf("version = %q, want the default %q", version, "dev")
	}

	a, stdout, stderr, _ := newDispatchApp(version)
	if got := a.runClient(context.Background(), []string{"--version"}); got != exitOK {
		t.Fatalf("run(--version) = %d, want %d", got, exitOK)
	}
	if want := "peers dev\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestVersionRejectsExtraArguments checks that --version with an argument is a
// usage error.
func TestVersionRejectsExtraArguments(t *testing.T) {
	a, _, _, _ := newDispatchApp("v1.2.3")

	if got := a.runClient(context.Background(), []string{"--version", "x"}); got != exitUsage {
		t.Fatalf("run(--version x) = %d, want %d", got, exitUsage)
	}
}

// TestNoArgumentsPrintsUsageToStderr checks that a bare invocation prints the
// usage to standard error and exits with the usage code.
func TestNoArgumentsPrintsUsageToStderr(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("dev")

	if got := a.runClient(context.Background(), nil); got != exitUsage {
		t.Fatalf("run() = %d, want %d", got, exitUsage)
	}
	if !strings.Contains(stderr.String(), "Usage:") {
		t.Fatalf("stderr = %q, want the usage text", stderr.String())
	}
	if !strings.Contains(stderr.String(), "peers [command]") {
		t.Fatalf("stderr = %q, want the command tree in the usage text", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

// TestHelpPrintsUsageToStdout checks that -h, --help and help print the usage
// to stdout without revealing hidden commands.
func TestHelpPrintsUsageToStdout(t *testing.T) {
	for _, arg := range []string{"-h", "--help", "help"} {
		t.Run(arg, func(t *testing.T) {
			a, stdout, stderr, _ := newDispatchApp("dev")

			if got := a.runClient(context.Background(), []string{arg}); got != exitOK {
				t.Fatalf("run(%s) = %d, want %d", arg, got, exitOK)
			}
			out := stdout.String()
			if !strings.Contains(out, "Usage:") {
				t.Fatalf("stdout = %q, want the usage text", out)
			}
			for _, want := range []string{"--agent-type", "Claude Code, Codex or opencode"} {
				if !strings.Contains(out, want) {
					t.Errorf("help does not name %q: %q", want, out)
				}
			}
			if strings.Contains(out, "internal") {
				t.Fatalf("stdout leaks the hidden internal commands: %q", out)
			}
			if strings.Contains(out, "mcp") {
				t.Fatalf("stdout leaks the hidden mcp command: %q", out)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestProgramTrees checks each program's root path, its visible top-level
// commands and its help groups in order.
func TestProgramTrees(t *testing.T) {
	cases := []struct {
		prog     string
		build    func(*app) *cobra.Command
		commands []string
		groups   []string
	}{
		{
			prog:     "peers",
			build:    newClientRoot,
			commands: []string{"broker", "key", "relay", "address", "chat", "update", "uninstall", "completion"},
			groups:   []string{"Pairing:", "Messaging:", "Relays:", "Installation:"},
		},
		{
			prog:     "peers-broker",
			build:    newBrokerRoot,
			commands: []string{"run", "install", "remove", "start", "stop", "restart", "status", "online", "offline", "audit", "config", "init"},
			groups:   []string{"Service:", "Broker:", "Configuration:"},
		},
		{
			prog:     "peers-relay",
			build:    newRelayRoot,
			commands: []string{"run", "install", "remove", "start", "stop", "restart", "status", "user", "key", "config"},
			groups:   []string{"Service:", "Users and keys:", "Configuration:"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.prog, func(t *testing.T) {
			a, _, _, _ := newDispatchApp("dev")
			root := tc.build(a)
			if got := root.CommandPath(); got != tc.prog {
				t.Fatalf("root path = %q, want %q", got, tc.prog)
			}

			var commands []string
			for _, child := range root.Commands() {
				if !child.Hidden {
					commands = append(commands, child.Name())
				}
			}
			sort.Strings(commands)
			wantCommands := append([]string(nil), tc.commands...)
			sort.Strings(wantCommands)
			if strings.Join(commands, " ") != strings.Join(wantCommands, " ") {
				t.Errorf("visible top-level commands = %v, want %v", commands, wantCommands)
			}

			var groups []string
			for _, group := range root.Groups() {
				groups = append(groups, group.Title)
			}
			if strings.Join(groups, " ") != strings.Join(tc.groups, " ") {
				t.Errorf("help groups = %v, want %v", groups, tc.groups)
			}
		})
	}
}

// TestDispatchByProgramName checks that argv[0] selects the tree: the two
// program names show their own usage, any other name runs the client, a
// program-name link runs its tree, and --version prints "peers <version>"
// under every name.
func TestDispatchByProgramName(t *testing.T) {
	cases := []struct {
		name  string
		prog  string
		usage string
	}{
		{"broker", progname.Broker, "peers-broker [command]"},
		{"relay", progname.Relay, "peers-relay [command]"},
		{"other name", "x", "peers [command]"},
		{"update helper", ".peers-update-1", "peers [command]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runTestBinary(t, tc.prog, "--version")
			if code != exitOK {
				t.Fatalf("--version exit code = %d, want %d (stderr %q)", code, exitOK, stderr)
			}
			if want := "peers 0.0.0-cmdtest\n"; stdout != want {
				t.Errorf("--version stdout = %q, want %q", stdout, want)
			}
			if stderr != "" {
				t.Errorf("--version stderr = %q, want empty", stderr)
			}

			stdout, stderr, code = runTestBinary(t, tc.prog, "-h")
			if code != exitOK {
				t.Fatalf("-h exit code = %d, want %d (stderr %q)", code, exitOK, stderr)
			}
			if !strings.Contains(stdout, "Usage:") || !strings.Contains(stdout, tc.usage) {
				t.Errorf("-h stdout = %q, want it to contain %q", stdout, tc.usage)
			}
			if stderr != "" {
				t.Errorf("-h stderr = %q, want empty", stderr)
			}
		})
	}

	t.Run("symbolic link", func(t *testing.T) {
		link := filepath.Join(t.TempDir(), progname.Broker)
		if err := os.Symlink(testBinary, link); err != nil {
			t.Fatalf("create link: %v", err)
		}
		cmd := exec.Command(link, "-h")
		cmd.Env = os.Environ()
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("run the link: %v (stderr %q)", err, stderr.String())
		}
		if !strings.Contains(stdout.String(), "peers-broker [command]") {
			t.Errorf("link -h stdout = %q, want the broker usage", stdout.String())
		}
	})
}

// TestNoRelayFlagInTheAdministrationTrees checks that no command of the
// peers-broker and peers-relay trees defines --relay.
func TestNoRelayFlagInTheAdministrationTrees(t *testing.T) {
	a, _, _, _ := newDispatchApp("dev")
	for _, root := range []*cobra.Command{newBrokerRoot(a), newRelayRoot(a)} {
		var walk func(*cobra.Command)
		walk = func(cmd *cobra.Command) {
			if cmd.Flags().Lookup("relay") != nil || cmd.PersistentFlags().Lookup("relay") != nil {
				t.Errorf("%s defines --relay", cmd.CommandPath())
			}
			for _, child := range cmd.Commands() {
				walk(child)
			}
		}
		walk(root)
	}
}

// TestRemovedCommandPathsExitTwo checks that every old command path is an
// unknown command or flag of the tree its program name now selects. It runs the
// command line in process over stubs and recorders, so a path that still
// resolved fails here instead of starting a Broker, installing a service,
// rewriting a service definition or writing a relay users file.
func TestRemovedCommandPathsExitTwo(t *testing.T) {
	cases := []struct {
		prog string
		args []string
	}{
		{progname.Client, []string{"service", "run"}},
		{progname.Client, []string{"service", "start", "--relay"}},
		{progname.Client, []string{"service", "status"}},
		{progname.Client, []string{"service", "status", "--relay"}},
		{progname.Client, []string{"service", "install"}},
		{progname.Client, []string{"config", "list"}},
		{progname.Client, []string{"config", "set", "k", "v"}},
		{progname.Client, []string{"config", "relay", "list"}},
		{progname.Client, []string{"relay", "user", "list"}},
		{progname.Client, []string{"relay", "key", "list"}},
		{progname.Client, []string{"relay", "key", "issue", "u"}},
		{progname.Broker, []string{"config", "relay", "list"}},
		{progname.Broker, []string{"service", "status"}},
		{progname.Broker, []string{"run", "--relay"}},
		{progname.Broker, []string{"status", "--relay"}},
	}
	for _, tc := range cases {
		t.Run(tc.prog+" "+strings.Join(tc.args, " "), func(t *testing.T) {
			a, stdout, stderr, stub := newDispatchApp("dev")
			serviceCalls := forbidServiceCalls(t)
			relayCalls := forbidRelayCalls(a)

			if got := a.run(context.Background(), tc.prog, tc.args); got != exitUsage {
				t.Fatalf("exit code = %d, want %d (stderr %q)", got, exitUsage, stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if !strings.Contains(stderr.String(), "unknown") {
				t.Errorf("stderr = %q, want an unknown-command or unknown-flag error", stderr.String())
			}
			stub.assertNoCalls(t)
			serviceCalls.assertNone(t)
			relayCalls.assertNone(t)
		})
	}

	// The relay user and key words are real commands of the peers-relay tree, so
	// the client tree's rejection is checked again through the binary with a
	// sandbox account, proving that the old paths write nothing even when they
	// name commands that would.
	t.Run("relay user and key files unchanged", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("the user-level relay files are resolved under HOME; as root the old paths would resolve /etc/peers")
		}
		sb := newSandbox(t)
		dir := filepath.Join(sb.home, ".peers")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("create the relay directory: %v", err)
		}
		usersFile := filepath.Join(dir, "relay-users.yaml")
		if err := os.WriteFile(usersFile, relayusers.Template(), 0o600); err != nil {
			t.Fatalf("write the users file: %v", err)
		}
		if _, err := relayusers.AddUser(usersFile, "u", "", nil); err != nil {
			t.Fatalf("add a relay user: %v", err)
		}

		before := snapshotSandbox(t, sb)
		for _, args := range [][]string{
			{"relay", "user", "list"},
			{"relay", "key", "list"},
			{"relay", "key", "issue", "u"},
		} {
			res := runProgram(t, sb, progname.Client, processTimeout, args...)
			if res.code != exitUsage {
				t.Fatalf("peers %s exit code = %d, want %d (stderr %q)", strings.Join(args, " "), res.code, exitUsage, res.stderr)
			}
			if !strings.Contains(res.stderr, "unknown") {
				t.Errorf("peers %s stderr = %q, want an unknown-command error", strings.Join(args, " "), res.stderr)
			}
		}
		if after := snapshotSandbox(t, sb); !reflect.DeepEqual(before, after) {
			t.Fatalf("an old relay path changed the sandbox:\nbefore %v\nafter  %v", before, after)
		}
	})
}

// removedCommandCalls records the dependencies a removed command path must not
// reach.
type removedCommandCalls struct {
	names []string
}

func (c *removedCommandCalls) record(name string) {
	c.names = append(c.names, name)
}

func (c *removedCommandCalls) assertNone(t *testing.T) {
	t.Helper()
	if len(c.names) > 0 {
		t.Fatalf("a removed command path reached %v", c.names)
	}
}

// forbidServiceCalls replaces the installation, removal and control seams with
// recorders, so a removed command path that still resolved reports the seam it
// reached instead of writing a service definition or calling systemctl.
func forbidServiceCalls(t *testing.T) *removedCommandCalls {
	t.Helper()

	calls := &removedCommandCalls{}
	setServiceSeams(t,
		func(service.Level) (service.Options, error) {
			calls.record("service options")
			return service.Options{}, nil
		},
		func(service.Options) (service.Result, error) {
			calls.record("install")
			return service.Result{}, nil
		},
		func(service.Options) (service.Result, error) {
			calls.record("remove")
			return service.Result{}, nil
		},
	)
	setControlSeams(t, controlSeams{
		options: func(service.Level) (service.Options, error) {
			calls.record("control options")
			return service.Options{}, nil
		},
		start: func(service.Options) (service.Result, error) {
			calls.record("start")
			return service.Result{}, nil
		},
		stop: func(service.Options) (service.Result, error) {
			calls.record("stop")
			return service.Result{}, nil
		},
		restart: func(service.Options) (service.Result, error) {
			calls.record("restart")
			return service.Result{}, nil
		},
	})
	setInstalledSeam(t, func(service.Options) (bool, error) {
		calls.record("installed")
		return false, nil
	})
	return calls
}

// forbidRelayCalls replaces every relay file and relay entry seam with a
// recorder returning an error, so a removed command path that still resolved
// fails before it can read or write a relay file or a configuration file.
func forbidRelayCalls(a *app) *removedCommandCalls {
	calls := &removedCommandCalls{}
	reached := func(name string) error {
		calls.record(name)
		return errors.New("a removed command path reached a relay seam")
	}

	a.deps.runConfigGet = func(context.Context, termcmd.Selector, string, io.Writer, bool) error {
		return reached("runConfigGet")
	}
	a.deps.runConfigSet = func(context.Context, termcmd.Selector, string, string, io.Writer) error {
		return reached("runConfigSet")
	}
	a.deps.runSetOnline = func(context.Context, bool, io.Writer) error { return reached("runSetOnline") }
	a.deps.relayStatus = func(context.Context) (termcmd.RelayStatus, error) {
		return termcmd.RelayStatus{}, reached("relayStatus")
	}
	a.deps.relayRead = func(config.RelayFiles) (*config.RelayEntries, error) { return nil, reached("relayRead") }
	a.deps.relayEdit = func(config.RelayFiles, func(*config.RelayEntries) error) (string, error) {
		return "", reached("relayEdit")
	}
	a.deps.relayFiles = func(config.Mode) (config.RelayFiles, error) { return config.RelayFiles{}, reached("relayFiles") }
	a.deps.now = func() time.Time { calls.record("now"); return time.Time{} }
	a.deps.sleep = func(time.Duration) { calls.record("sleep") }
	a.deps.terminalInput = func(io.Reader) bool { calls.record("terminalInput"); return false }
	a.deps.readTerminalLine = func(io.Reader) (string, error) { return "", reached("readTerminalLine") }
	a.deps.relayUsersFile = func(int) (relay.Level, string, error) {
		return relay.LevelUser, "", reached("relayUsersFile")
	}
	a.deps.relayConnectSettings = func(int) (string, relay.ConnectSettings, error) {
		return "", relay.ConnectSettings{}, reached("relayConnectSettings")
	}
	a.deps.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) { return nil, nil, reached("relayList") }
	a.deps.relayAddUser = func(string, string, string, *relayusers.IssueRequest) (*relayusers.Issued, error) {
		return nil, reached("relayAddUser")
	}
	a.deps.relaySetDisabled = func(string, string, bool) (bool, string, error) {
		return false, "", reached("relaySetDisabled")
	}
	a.deps.relayRemoveUser = func(string, string) (int, string, error) { return 0, "", reached("relayRemoveUser") }
	a.deps.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
		return relayusers.Issued{}, reached("relayIssueKey")
	}
	a.deps.relayStatusFile = func(int) (string, error) { return "", reached("relayStatusFile") }
	a.deps.relayPaths = func(int) (relay.Paths, error) { return relay.Paths{}, reached("relayPaths") }
	a.deps.relayUsage = func(relay.Paths) relay.UsageListing {
		calls.record("relayUsage")
		return relay.UsageListing{}
	}
	a.deps.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
		return relay.AdoptionResult{}, reached("relayWaitAdopted")
	}
	a.deps.relayRevokeKey = func(string, string) (relayusers.Revoked, error) {
		return relayusers.Revoked{}, reached("relayRevokeKey")
	}
	return calls
}

// forbidPostUpdateCalls replaces the post-update step's seams with recorders, so
// a removed internal path that still resolved cannot rewrite a service
// definition.
func forbidPostUpdateCalls(t *testing.T) *removedCommandCalls {
	t.Helper()

	calls := &removedCommandCalls{}
	previousOptions, previousRewrite := postUpdateOptionsFn, postUpdateFn
	postUpdateOptionsFn = func(service.Level) (service.Options, error) {
		calls.record("post-update options")
		return service.Options{}, nil
	}
	postUpdateFn = func(service.Options) error {
		calls.record("post-update")
		return nil
	}
	t.Cleanup(func() {
		postUpdateOptionsFn, postUpdateFn = previousOptions, previousRewrite
	})
	return calls
}

// snapshotSandbox records every file under the sandbox's home and runtime root
// with its content.
func snapshotSandbox(t *testing.T, sb *sandbox) map[string]string {
	t.Helper()

	files := snapshotTree(t, sb.home)
	for name, content := range snapshotTree(t, sb.root) {
		files["runtime/"+name] = content
	}
	return files
}

// snapshotTree records every regular file under root with its content.
func snapshotTree(t *testing.T, root string) map[string]string {
	t.Helper()

	files := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[rel] = string(content)
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return files
}

// TestProgramNameErrors checks the usage errors of the two program names: an
// unknown command names the program, a bare call prints its usage, and a
// command of another tree is an unknown command. It runs in process over stubs,
// so the post-update step remains a recorder rather than a rewrite.
func TestProgramNameErrors(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.run(context.Background(), progname.Broker, []string{"bogus"}); got != exitUsage {
		t.Fatalf("peers-broker bogus exit code = %d, want %d (stderr %q)", got, exitUsage, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	if !strings.Contains(stderr.String(), `peers-broker: unknown command "bogus" for "peers-broker"`) {
		t.Errorf("stderr = %q, want it to name the program and the command", stderr.String())
	}
	if !strings.Contains(stderr.String(), "Run 'peers-broker --help' for usage.") {
		t.Errorf("stderr = %q, want the help hint", stderr.String())
	}

	for _, prog := range []string{progname.Broker, progname.Relay} {
		a, stdout, stderr, _ := newDispatchApp("dev")
		if got := a.run(context.Background(), prog, nil); got != exitUsage {
			t.Errorf("%s with no arguments exit code = %d, want %d", prog, got, exitUsage)
		}
		if stdout.Len() != 0 {
			t.Errorf("%s stdout = %q, want empty", prog, stdout.String())
		}
		if !strings.Contains(stderr.String(), "Usage:") || !strings.Contains(stderr.String(), prog+" [command]") {
			t.Errorf("%s stderr = %q, want its usage", prog, stderr.String())
		}
	}

	for _, tc := range []struct {
		prog, command string
	}{
		{progname.Broker, "internal"},
		{progname.Relay, "mcp"},
	} {
		t.Run(tc.prog+" "+tc.command, func(t *testing.T) {
			a, stdout, stderr, _ := newDispatchApp("dev")
			calls := forbidPostUpdateCalls(t)

			if got := a.run(context.Background(), tc.prog, []string{tc.command, "post-update"}); got != exitUsage {
				t.Fatalf("%s %s exit code = %d, want %d (stderr %q)", tc.prog, tc.command, got, exitUsage, stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			calls.assertNone(t)
		})
	}
}

// TestCompletionPerProgramName checks that each name generates its own script
// and that only the client lists completion in its help.
func TestCompletionPerProgramName(t *testing.T) {
	for _, prog := range []string{progname.Client, progname.Broker, progname.Relay} {
		t.Run(prog, func(t *testing.T) {
			stdout, stderr, code := runTestBinary(t, prog, "completion", "bash")
			if code != exitOK {
				t.Fatalf("completion bash exit code = %d, want %d (stderr %q)", code, exitOK, stderr)
			}
			if want := "bash completion V2 for " + prog; !strings.Contains(stdout, want) {
				t.Errorf("stdout does not contain %q:\n%s", want, stdout)
			}

			stdout, _, code = runTestBinary(t, prog, "-h")
			if code != exitOK {
				t.Fatalf("-h exit code = %d, want %d", code, exitOK)
			}
			listsCompletion := strings.Contains(stdout, "completion")
			if want := prog == progname.Client; listsCompletion != want {
				t.Errorf("%s -h lists completion = %v, want %v", prog, listsCompletion, want)
			}
		})
	}
}

// TestCommandShortDescriptionsStartWithCapitalLetter checks that every command,
// hidden ones included, has a Short starting with a capital letter.
func TestCommandShortDescriptionsStartWithCapitalLetter(t *testing.T) {
	a, _, _, _ := newDispatchApp("dev")

	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		if cmd.Short == "" {
			t.Errorf("%s: Short is empty", cmd.CommandPath())
		} else if first, _ := utf8.DecodeRuneInString(cmd.Short); !unicode.IsUpper(first) {
			t.Errorf("%s: Short = %q, want it to start with a capital letter", cmd.CommandPath(), cmd.Short)
		}
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	for _, root := range []*cobra.Command{newClientRoot(a), newBrokerRoot(a), newRelayRoot(a)} {
		walk(root)
	}
}

// TestCompletionBashWritesAScript checks that completion bash writes a bash
// completion script and exits 0.
func TestCompletionBashWritesAScript(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("dev")

	if got := a.runClient(context.Background(), []string{"completion", "bash"}); got != exitOK {
		t.Fatalf("run(completion bash) = %d, want %d", got, exitOK)
	}
	if !strings.Contains(stdout.String(), "bash completion V2 for peers") {
		t.Fatalf("stdout does not look like a bash completion script:\n%s", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestUnknownOptionIsUsageError checks that an unknown flag is a usage error
// naming the flag.
func TestUnknownOptionIsUsageError(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("dev")

	if got := a.runClient(context.Background(), []string{"--bogus"}); got != exitUsage {
		t.Fatalf("run(--bogus) = %d, want %d", got, exitUsage)
	}
	if !strings.Contains(stderr.String(), "unknown flag") {
		t.Fatalf("stderr = %q, want it to name the unknown flag", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

// TestUsageNamesBrokerFlags checks that peers-broker run --help lists its
// Broker flags.
func TestUsageNamesBrokerFlags(t *testing.T) {
	a, stdout, _, _ := newDispatchApp("dev")

	if got := a.runBroker(context.Background(), []string{"run", "--help"}); got != exitOK {
		t.Fatalf("run(peers-broker run --help) = %d, want %d", got, exitOK)
	}
	for _, want := range []string{"peers-broker run", "--listen string", "--allow-degraded"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("usage does not contain %q:\n%s", want, stdout.String())
		}
	}
	for _, unwanted := range []string{"--system", "--user"} {
		if strings.Contains(stdout.String(), unwanted) {
			t.Errorf("usage contains the removed level flag %q:\n%s", unwanted, stdout.String())
		}
	}
}

// TestUsageNamesServiceInstallFlags checks that peers-broker install --help
// lists its installation flags.
func TestUsageNamesServiceInstallFlags(t *testing.T) {
	a, stdout, _, _ := newDispatchApp("dev")

	if got := a.runBroker(context.Background(), []string{"install", "--help"}); got != exitOK {
		t.Fatalf("run(peers-broker install --help) = %d, want %d", got, exitOK)
	}
	for _, want := range []string{"peers-broker install", "--admin-group string"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("usage does not contain %q:\n%s", want, stdout.String())
		}
	}
	for _, unwanted := range []string{"--system", "--user"} {
		if strings.Contains(stdout.String(), unwanted) {
			t.Errorf("usage contains the removed level flag %q:\n%s", unwanted, stdout.String())
		}
	}
}

// TestUnknownCommand checks that an unknown command is a usage error with the
// help hint.
func TestUnknownCommand(t *testing.T) {
	a, _, stderr, _ := newDispatchApp("dev")

	if got := a.runClient(context.Background(), []string{"frobnicate"}); got != exitUsage {
		t.Fatalf("run(frobnicate) = %d, want %d", got, exitUsage)
	}
	if !strings.Contains(stderr.String(), `unknown command "frobnicate"`) {
		t.Fatalf("stderr = %q, want it to name the unknown command", stderr.String())
	}
	if !strings.Contains(stderr.String(), "Run 'peers --help' for usage.") {
		t.Fatalf("stderr = %q, want the help hint for a usage error", stderr.String())
	}
}

// TestParentCommandsExitWithUsage checks that a command taking subcommands but
// having no body treats a bare call or a bad argument as a usage error.
func TestParentCommandsExitWithUsage(t *testing.T) {
	cases := []struct {
		args       []string
		wantStderr string
	}{
		{args: []string{"completion"}},
		{
			args:       []string{"completion", "bogus"},
			wantStderr: usageDiagnostic("peers completion", `unknown command "bogus" for "peers completion"`),
		},
		{
			args:       []string{"completion", "bash", "x"},
			wantStderr: usageDiagnostic("peers completion bash", `unknown command "x" for "peers completion bash"`),
		},
		{
			args:       []string{"help", "bogus"},
			wantStderr: usageDiagnostic("peers help", `unknown help topic "bogus"`),
		},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			a, stdout, stderr, _ := newDispatchApp("dev")

			if got := a.runClient(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitUsage, stderr.String())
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
			if stderr.Len() == 0 {
				t.Fatal("stderr is empty, want the usage or the reason")
			}
		})
	}
}

// TestCompletionDoesNotOfferHelp checks that the hidden help command stays out
// of the shell completion candidates.
func TestCompletionDoesNotOfferHelp(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("dev")

	if got := a.runClient(context.Background(), []string{"__complete", ""}); got != exitOK {
		t.Fatalf("run(__complete \"\") = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	for _, line := range strings.Split(stdout.String(), "\n") {
		name, _, _ := strings.Cut(line, "\t")
		if name == "help" || name == "help-topic" {
			t.Fatalf("completion offered %q:\n%s", name, stdout.String())
		}
	}
}

// TestUnknownInternalCommandIsHidden checks that the internal command reports
// an unknown subcommand as a usage error.
func TestUnknownInternalCommandIsHidden(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{
			args: []string{"internal"},
			want: usageDiagnostic("peers internal", `unknown command ""`),
		},
		{
			args: []string{"internal", "nope"},
			want: usageDiagnostic("peers internal", `unknown command "nope"`),
		},
		{
			args: []string{"internal", "account-helper"},
			want: usageDiagnostic("peers internal", `unknown command "account-helper"`),
		},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			a, stdout, stderr, _ := newDispatchApp("dev")

			if got := a.runClient(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			if got := stderr.String(); got != tc.want {
				t.Fatalf("stderr = %q, want %q", got, tc.want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

// TestSignalContextCancelsOnSIGTERM checks that SIGTERM cancels the signal
// context.
func TestSignalContextCancelsOnSIGTERM(t *testing.T) {
	ctx, stop := newSignalContext(context.Background())
	defer stop()

	//procsig:allow sends SIGTERM to this test's own process
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(processTimeout):
		t.Fatalf("context was not cancelled within %s of SIGTERM", processTimeout)
	}
}

type refProblem struct {
	lang    string
	command string
	item    string
}

func (p refProblem) String() string {
	return fmt.Sprintf("%s: %s: %s", p.lang, p.command, p.item)
}

// TestReferencePageCLI checks that the English and Chinese command reference
// pages of each program agree with that program's command tree.
func TestReferencePageCLI(t *testing.T) {
	a, _, _, _ := newDispatchApp("dev")

	pages := []struct {
		prog string
		page string
	}{
		{progname.Client, "cli"},
		{progname.Broker, "cli-broker"},
		{progname.Relay, "cli-relay"},
	}
	for _, p := range pages {
		for _, lang := range refpage.Langs {
			t.Run(p.prog+"/"+lang, func(t *testing.T) {
				root := a.newRootCommandFor(p.prog)
				problems := referenceCLIProblems(refpage.Read(t, lang, p.page), lang, root, p.prog)
				for _, problem := range problems {
					t.Error(problem)
				}
			})
		}
	}
}

// TestReferencePageCLIFixtures checks that the comparison reports each planted
// disagreement in the English and Chinese fixture pages.
func TestReferencePageCLIFixtures(t *testing.T) {
	for _, lang := range refpage.Langs {
		t.Run(lang, func(t *testing.T) {
			base := referenceFixturePage(lang)
			if problems := referenceCLIProblems([]byte(base), lang, newReferenceFixtureTree(), "peers"); len(problems) != 0 {
				t.Fatalf("the fixture page should match the fixture tree, got %v", problems)
			}

			cases := []struct {
				name     string
				page     func(string) string
				tree     func(*cobra.Command)
				command  string
				item     string
				wantNone bool
			}{
				{
					name:    "command heading removed",
					page:    func(src string) string { return dropSection(src, "## peers demo build") },
					command: "demo build",
					item:    "no section documents this command",
				},
				{
					name:    "nonexistent command heading added",
					page:    func(src string) string { return src + "\n## peers demo deploy\n\nDeploys the demo.\n" },
					command: "demo deploy",
					item:    "no such command",
				},
				{
					name:    "flag list item removed",
					page:    func(src string) string { return dropLinePrefix(src, "- `--force`") },
					command: "demo build",
					item:    "missing flag --force",
				},
				{
					name:    "nonexistent flag list item added",
					page:    func(src string) string { return src + "- `--dry-run` does nothing.\n" },
					command: "demo build",
					item:    "extra flag --dry-run",
				},
				{
					name: "grouped heading name removed",
					page: func(src string) string {
						return strings.Replace(src, "start, stop and restart", "start and restart", 1)
					},
					command: "demo stop",
					item:    "no section documents this command",
				},
				{
					name:    "root flag heading removed",
					page:    func(src string) string { return dropSection(src, "## peers --version") },
					command: "peers",
					item:    "missing flag --version",
				},
				{
					name: "flag on one command of a grouped heading",
					tree: func(root *cobra.Command) {
						fixtureCommand(root, "demo restart").Flags().Bool("wait", false, "wait for the restart")
					},
					command: "demo restart",
					item:    "missing flag --wait",
				},
				{
					name: "hidden flag is not required",
					tree: func(root *cobra.Command) {
						hideFixtureFlag(fixtureCommand(root, "demo build"), "trace")
					},
					wantNone: true,
				},
				{
					name: "documented hidden flag is not extra",
					tree: func(root *cobra.Command) {
						hideFixtureFlag(fixtureCommand(root, "demo build"), "trace")
					},
					page:     func(src string) string { return src + "- `--trace` records a trace.\n" },
					wantNone: true,
				},
				{
					name:     "section without flag items",
					page:     func(src string) string { return src + "\n## peers demo\n\nRuns the demo.\n" },
					wantNone: true,
				},
				{
					name: "hidden subcommand with flags",
					tree: func(root *cobra.Command) {
						debug := &cobra.Command{Use: "debug", Hidden: true}
						debug.Flags().Bool("verbose", false, "print more")
						fixtureCommand(root, "demo").AddCommand(debug)
					},
					page:     func(src string) string { return src + "\n## peers demo\n\nRuns the demo.\n" },
					wantNone: true,
				},
				{
					name: "command persistent flag",
					tree: func(root *cobra.Command) {
						fixtureCommand(root, "demo build").PersistentFlags().Bool("deep", false, "build deeper")
					},
					command: "demo build",
					item:    "missing flag --deep",
				},
				{
					name: "command with a flag needs its own section",
					tree: func(root *cobra.Command) {
						fixtureCommand(root, "demo").Flags().Bool("verbose", false, "print more")
					},
					command: "demo",
					item:    "no section documents this command",
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					tree := newReferenceFixtureTree()
					if tc.tree != nil {
						tc.tree(tree)
					}
					src := base
					if tc.page != nil {
						src = tc.page(src)
					}
					problems := referenceCLIProblems([]byte(src), lang, tree, "peers")
					if tc.wantNone {
						if len(problems) != 0 {
							t.Fatalf("got problems %v, want none", problems)
						}
						return
					}
					assertReferenceProblem(t, problems, lang, tc.command, tc.item)
				})
			}
		})
	}
}

// TestReferencePageBrokerFixtures checks that the comparison reads
// peers-broker headings as broker sections and reports a dropped one.
func TestReferencePageBrokerFixtures(t *testing.T) {
	root := &cobra.Command{Use: "peers-broker"}
	root.Flags().Bool("version", false, "print the version and exit")
	run := &cobra.Command{Use: "run"}
	run.Flags().Bool("listen", false, "listen on an address")
	root.AddCommand(run)

	src := "# Broker administration commands\n\n" +
		"## peers-broker --version\n\nPrints the version.\n\n" +
		"## peers-broker run\n\n- `--listen` listens.\n"
	for _, lang := range refpage.Langs {
		if problems := referenceCLIProblems([]byte(src), lang, root, "peers-broker"); len(problems) != 0 {
			t.Fatalf("%s: the broker fixture page should match, got %v", lang, problems)
		}
		dropped := referenceCLIProblems([]byte(dropSection(src, "## peers-broker run")), lang, root, "peers-broker")
		if len(dropped) == 0 {
			t.Fatalf("%s: a dropped broker section was not reported", lang)
		}
	}
}

func referenceCLIProblems(src []byte, lang string, root *cobra.Command, prog string) []refProblem {
	sections := refpage.CommandSections(src, lang, prog)
	commands := commandIndex(root)

	named := make(map[string]bool)
	for _, section := range sections {
		for _, path := range section.Paths {
			if path != "" {
				named[path] = true
			}
		}
	}

	var problems []refProblem
	for _, section := range sections {
		for _, path := range section.Paths {
			if path == "" {
				continue
			}
			if _, ok := commands[path]; !ok {
				problems = append(problems, refProblem{lang, path, "no such command in the command tree"})
			}
		}
	}

	for _, path := range sortedPaths(commands) {
		if commands[path].Hidden {
			continue
		}
		if !commandCovered(path, named, commands) {
			problems = append(problems, refProblem{lang, path, "no section documents this command"})
		}
	}

	return append(problems, flagProblems(sections, lang, root, commands, named)...)
}

func commandIndex(root *cobra.Command) map[string]*cobra.Command {
	index := make(map[string]*cobra.Command)
	prefix := root.CommandPath() + " "
	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		for _, child := range cmd.Commands() {
			index[strings.TrimPrefix(child.CommandPath(), prefix)] = child
			walk(child)
		}
	}
	walk(root)
	return index
}

func sortedPaths(commands map[string]*cobra.Command) []string {
	paths := make([]string, 0, len(commands))
	for path := range commands {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}

func commandCovered(path string, named map[string]bool, commands map[string]*cobra.Command) bool {
	if named[path] {
		return true
	}
	parent := parentPath(path)
	coveredByAncestor := parent != "" && named[parent]
	// A command with visible flags of its own needs a section that compares
	// them: one naming it, or one naming its nearest ancestor below the root,
	// which merges the flags of its unnamed descendants. A section of a
	// descendant covers only commands without such flags.
	if cmd, ok := commands[path]; ok && len(visibleFlagNames(cmd)) > 0 {
		return coveredByAncestor
	}
	if coveredByAncestor {
		return true
	}
	if !hasVisibleChild(path, commands) {
		return false
	}
	prefix := path + " "
	for candidate := range commands {
		if strings.HasPrefix(candidate, prefix) && named[candidate] {
			return true
		}
	}
	return false
}

func parentPath(path string) string {
	if i := strings.LastIndexByte(path, ' '); i >= 0 {
		return path[:i]
	}
	return ""
}

func hasVisibleChild(path string, commands map[string]*cobra.Command) bool {
	for candidate, cmd := range commands {
		if !cmd.Hidden && parentPath(candidate) == path {
			return true
		}
	}
	return false
}

func flagProblems(sections []refpage.CommandSection, lang string, root *cobra.Command, commands map[string]*cobra.Command, named map[string]bool) []refProblem {
	var problems []refProblem
	haveRootFlags := false
	var rootFlags []string

	for _, section := range sections {
		if len(section.Paths) == 1 && section.Paths[0] == "" {
			haveRootFlags = true
			rootFlags = append(rootFlags, section.Flags...)
			continue
		}
		for _, path := range section.Paths {
			cmd, ok := commands[path]
			if !ok {
				continue
			}
			want := availableFlags(cmd, section.Flags)
			for descendant, child := range commands {
				if child.Hidden || named[descendant] || !isDescendant(descendant, path) {
					continue
				}
				want = append(want, availableFlags(child, nil)...)
			}
			problems = append(problems, diffProblems(lang, path, want, section.Flags)...)
		}
	}

	rootPath := root.CommandPath()
	if !haveRootFlags {
		rootFlags = nil
	}
	problems = append(problems, diffProblems(lang, rootPath, availableFlags(root, rootFlags), rootFlags)...)
	return problems
}

func isDescendant(path, ancestor string) bool {
	return strings.HasPrefix(path, ancestor+" ")
}

func diffProblems(lang, command string, want, got []string) []refProblem {
	missing, extra := refpage.Diff(want, got)
	var problems []refProblem
	for _, name := range missing {
		problems = append(problems, refProblem{lang, command, "missing flag --" + name})
	}
	for _, name := range extra {
		problems = append(problems, refProblem{lang, command, "extra flag --" + name})
	}
	return problems
}

func availableFlags(cmd *cobra.Command, documented []string) []string {
	names := visibleFlagNames(cmd)
	local := cmd.LocalFlags()
	for _, name := range documented {
		if containsString(names, name) {
			continue
		}
		if flag := local.Lookup(name); flag != nil && flag.Hidden {
			names = append(names, name)
		}
	}
	return names
}

// visibleFlagNames returns the long names of the visible flags set on cmd
// itself, its persistent flags included and flags inherited from a parent
// excluded.
func visibleFlagNames(cmd *cobra.Command) []string {
	var names []string
	for _, line := range strings.Split(cmd.LocalFlags().FlagUsages(), "\n") {
		spec, _, _ := strings.Cut(strings.TrimLeft(line, " "), "  ")
		for _, field := range strings.Fields(spec) {
			name, ok := strings.CutPrefix(field, "--")
			if !ok {
				continue
			}
			if i := strings.IndexAny(name, "=["); i >= 0 {
				name = name[:i]
			}
			if name != "" && name != "help" {
				names = append(names, name)
			}
			break
		}
	}
	return names
}

func containsString(items []string, item string) bool {
	for _, candidate := range items {
		if candidate == item {
			return true
		}
	}
	return false
}

func assertReferenceProblem(t *testing.T, problems []refProblem, lang, command, item string) {
	t.Helper()
	for _, problem := range problems {
		if problem.lang == lang && problem.command == command && strings.Contains(problem.item, item) {
			return
		}
	}
	t.Fatalf("no problem names command %q and item %q, got %v", command, item, problems)
}

// fixtureCommand returns the command at path in the fixture tree.
func fixtureCommand(root *cobra.Command, path string) *cobra.Command {
	cmd := root
	for _, name := range strings.Fields(path) {
		for _, child := range cmd.Commands() {
			if child.Name() == name {
				cmd = child
				break
			}
		}
	}
	return cmd
}

// hideFixtureFlag adds a hidden flag to cmd.
func hideFixtureFlag(cmd *cobra.Command, name string) {
	cmd.Flags().Bool(name, false, "hidden from the help output")
	if err := cmd.Flags().MarkHidden(name); err != nil {
		panic(err)
	}
}

func newReferenceFixtureTree() *cobra.Command {
	root := &cobra.Command{Use: "peers"}
	root.Flags().Bool("version", false, "print the version and exit")

	demo := &cobra.Command{Use: "demo"}
	for _, name := range []string{"start", "stop", "restart"} {
		cmd := &cobra.Command{Use: name}
		cmd.Flags().Bool("system", false, "select the system level")
		cmd.Flags().Bool("user", false, "select the user level")
		demo.AddCommand(cmd)
	}
	build := &cobra.Command{Use: "build"}
	build.Flags().Bool("force", false, "overwrite the output")
	demo.AddCommand(build)

	root.AddCommand(demo)
	return root
}

func referenceFixturePage(lang string) string {
	if lang == "zh" {
		return `# 命令行

## peers --version

打印版本后退出。

## peers demo start, stop and restart

启动、停止或重启演示。

- ` + "`--system` 与 `--user` 选择级别。" + `

## peers demo build

构建演示。

- ` + "`--force` 覆盖输出。" + `
`
	}
	return `# Command line

## peers --version

Prints the version and exits.

## peers demo start, stop and restart

Starts, stops or restarts the demo.

- ` + "`--system` and `--user` select the level." + `

## peers demo build

Builds the demo.

- ` + "`--force` overwrites the output." + `
`
}

func dropSection(src, heading string) string {
	var out []string
	dropping := false
	for _, line := range strings.Split(src, "\n") {
		if line == heading {
			dropping = true
			continue
		}
		if dropping {
			if !strings.HasPrefix(line, "## ") {
				continue
			}
			dropping = false
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}

func dropLinePrefix(src, prefix string) string {
	var out []string
	for _, line := range strings.Split(src, "\n") {
		if strings.HasPrefix(line, prefix) {
			continue
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}

// TestAdminCommandsRegistered checks that the client root holds the pairing,
// messaging, relay and installation commands and neither service nor config.
func TestAdminCommandsRegistered(t *testing.T) {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	root := newClientRoot(a)
	for _, name := range []string{"broker", "key", "relay", "address", "chat", "update", "uninstall"} {
		cmd, _, err := root.Find([]string{name})
		if err != nil || cmd.Name() != name {
			t.Errorf("root command has no %q command", name)
		}
	}
	for _, name := range []string{"service", "config"} {
		if cmd, _, err := root.Find([]string{name}); err == nil && cmd.Name() == name {
			t.Errorf("root command still has %q", name)
		}
	}
}

// TestServiceHelpListsNoLevelFlags checks that the help of peers-broker and of
// each of its ten service commands lists neither removed level flag.
func TestServiceHelpListsNoLevelFlags(t *testing.T) {
	paths := [][]string{{}}
	for _, sub := range []string{"run", "install", "remove", "start", "stop", "restart", "status", "audit", "online", "offline"} {
		paths = append(paths, []string{sub})
	}
	for _, path := range paths {
		t.Run(strings.Join(path, " "), func(t *testing.T) {
			a, stdout, _, _ := newDispatchApp("dev")
			args := append(append([]string{}, path...), "--help")
			if got := a.run(context.Background(), progname.Broker, args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d", args, got, exitOK)
			}
			for _, flag := range []string{"--system", "--user"} {
				if strings.Contains(stdout.String(), flag) {
					t.Errorf("help of peers-broker %s lists %s:\n%s", strings.Join(path, " "), flag, stdout.String())
				}
			}
		})
	}
}
