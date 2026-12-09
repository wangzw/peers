package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/service"
	"io"
	"path/filepath"
	"strings"
	"testing"
)

func setAccessCheck(t *testing.T, fn func(io.Reader, io.Writer) error) {
	t.Helper()
	previous := runAccessCheckFn
	runAccessCheckFn = fn
	t.Cleanup(func() { runAccessCheckFn = previous })
}

func setCreateConfig(t *testing.T, fn func(service.Options) (service.Result, error)) {
	t.Helper()
	previous := createConfigFn
	createConfigFn = fn
	t.Cleanup(func() { createConfigFn = previous })
}

// TestWriteConfigCommand checks that the helper prints the configuration path
// and whether this run generated it.
func TestWriteConfigCommand(t *testing.T) {
	cases := []struct {
		name string
		new  bool
		want string
	}{
		{"generated", true, "/home/alice/.peers/config.yaml (generated)\n"},
		{"kept", false, "/home/alice/.peers/config.yaml (kept)\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setCreateConfig(t, func(service.Options) (service.Result, error) {
				return service.Result{ConfigPath: "/home/alice/.peers/config.yaml", ConfigNew: tc.new}, nil
			})
			a, stdout, stderr, _ := newDispatchApp("dev")

			if got := a.runClient(context.Background(), []string{"internal", "write-config"}); got != exitOK {
				t.Fatalf("run(internal write-config) = %d, want %d", got, exitOK)
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestWriteConfigCommandUsesLevelOfCaller checks that the helper writes the
// configuration file of the account's level: root gets the system file and an
// ordinary account the user file. A command that always asked for the user
// level would fail this test, and that regression would make a system install
// without a service refuse to run as root.
func TestWriteConfigCommandUsesLevelOfCaller(t *testing.T) {
	cases := []struct {
		name      string
		euid      int
		wantLevel service.Level
		wantPath  string
	}{
		{name: "root", euid: 0, wantLevel: service.LevelSystem, wantPath: "/etc/peers/config.yaml"},
		{name: "account", euid: 1000, wantLevel: service.LevelUser},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			previous := effectiveUIDFn
			effectiveUIDFn = func() int { return tc.euid }
			t.Cleanup(func() { effectiveUIDFn = previous })

			var got service.Options
			setCreateConfig(t, func(opts service.Options) (service.Result, error) {
				got = opts
				path := "/etc/peers/config.yaml"
				if opts.Level != service.LevelSystem {
					path = filepath.Join(opts.Home, ".peers", "config.yaml")
				}
				return service.Result{ConfigPath: path, ConfigNew: true}, nil
			})
			a, stdout, stderr, _ := newDispatchApp("dev")

			if code := a.runClient(context.Background(), []string{"internal", "write-config"}); code != exitOK {
				t.Fatalf("run(internal write-config) = %d, want %d", code, exitOK)
			}
			if got.Level != tc.wantLevel {
				t.Errorf("CreateConfig level = %v, want %v", got.Level, tc.wantLevel)
			}
			wantPath := tc.wantPath
			if wantPath == "" {
				wantPath = filepath.Join(got.Home, ".peers", "config.yaml")
			}
			if want := wantPath + " (generated)\n"; stdout.String() != want {
				t.Errorf("stdout = %q, want %q", stdout.String(), want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestWriteConfigCommandReportsFailure checks that a CreateConfig failure
// prints one prefixed line and exits 1.
func TestWriteConfigCommandReportsFailure(t *testing.T) {
	setCreateConfig(t, func(service.Options) (service.Result, error) {
		return service.Result{}, errors.New("boom")
	})
	a, stdout, stderr, _ := newDispatchApp("dev")

	if got := a.runClient(context.Background(), []string{"internal", "write-config"}); got != exitFailure {
		t.Fatalf("run(internal write-config) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	if got, want := stderr.String(), "peers internal write-config: boom\n"; got != want {
		t.Errorf("stderr = %q, want %q", got, want)
	}
}

// TestWriteConfigCommandRejectsEveryArgument checks that any argument,
// including a level flag, is a usage error and never reaches CreateConfig.
func TestWriteConfigCommandRejectsEveryArgument(t *testing.T) {
	for _, arg := range []string{"--system", "--user", "x"} {
		t.Run(arg, func(t *testing.T) {
			called := false
			setCreateConfig(t, func(service.Options) (service.Result, error) {
				called = true
				return service.Result{}, nil
			})
			a, stdout, stderr, _ := newDispatchApp("dev")

			if got := a.runClient(context.Background(), []string{"internal", "write-config", arg}); got != exitUsage {
				t.Fatalf("run(internal write-config %s) = %d, want %d", arg, got, exitUsage)
			}
			if called {
				t.Errorf("run(internal write-config %s) reached CreateConfig, want it rejected first", arg)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if got, want := stderr.String(), fmt.Sprintf("peers internal write-config: unexpected argument %q\n", arg); got != want {
				t.Errorf("stderr = %q, want %q", got, want)
			}
			if strings.Contains(stderr.String(), "usage: peers") {
				t.Errorf("stderr = %q, want the hidden command to print no usage", stderr.String())
			}
		})
	}
}

// TestAccessCheckRoutesStreams checks that access-check receives the app's
// standard input and output.
func TestAccessCheckRoutesStreams(t *testing.T) {
	var (
		gotStdin  io.Reader
		gotStdout io.Writer
	)
	setAccessCheck(t, func(stdin io.Reader, stdout io.Writer) error {
		gotStdin = stdin
		gotStdout = stdout
		_, err := io.WriteString(stdout, "checked\n")
		return err
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.runClient(context.Background(), []string{"internal", "access-check"}); got != exitOK {
		t.Fatalf("run(internal access-check) = %d, want %d", got, exitOK)
	}
	if gotStdin != a.stdin {
		t.Fatalf("access-check stdin = %T, want the app's stdin", gotStdin)
	}
	if gotStdout != a.stdout {
		t.Fatalf("access-check stdout = %T, want the app's stdout", gotStdout)
	}
	if want := "checked\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestInternalHelpersReportErrors checks that a helper failure writes one
// prefixed line and exits 1.
func TestInternalHelpersReportErrors(t *testing.T) {
	cases := []struct {
		args    []string
		install func(*testing.T)
		want    string
	}{
		{
			args: []string{"internal", "access-check"},
			install: func(t *testing.T) {
				setAccessCheck(t, func(io.Reader, io.Writer) error {
					return errors.New("boom")
				})
			},
			want: "peers internal access-check: boom\n",
		},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			tc.install(t)
			a, stdout, stderr, _ := newDispatchApp("dev")

			if got := a.runClient(context.Background(), tc.args); got != exitFailure {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitFailure)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if got := stderr.String(); got != tc.want {
				t.Fatalf("stderr = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestInternalHelpersRejectArguments checks that an extra argument is a usage
// error that prints no usage line.
func TestInternalHelpersRejectArguments(t *testing.T) {
	cases := []struct {
		args    []string
		install func(*testing.T, *bool)
		want    string
	}{
		{
			args: []string{"internal", "access-check", "x"},
			install: func(t *testing.T, called *bool) {
				setAccessCheck(t, func(io.Reader, io.Writer) error {
					*called = true
					return nil
				})
			},
			want: "peers internal access-check: unexpected argument \"x\"\n",
		},
		{
			args: []string{"internal", "write-config", "--system"},
			install: func(t *testing.T, called *bool) {
				setCreateConfig(t, func(service.Options) (service.Result, error) {
					*called = true
					return service.Result{}, nil
				})
			},
			want: "peers internal write-config: unexpected argument \"--system\"\n",
		},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			var called bool
			tc.install(t, &called)
			a, stdout, stderr, _ := newDispatchApp("dev")

			if got := a.runClient(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			if called {
				t.Fatalf("run(%q) reached the helper, want it rejected before dispatch", tc.args)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if got := stderr.String(); got != tc.want {
				t.Fatalf("stderr = %q, want %q", got, tc.want)
			}
			if strings.Contains(stderr.String(), "usage: peers") {
				t.Fatalf("stderr = %q, want the hidden command to print no usage", stderr.String())
			}
		})
	}
}

// TestLaunchdReloadIsGone checks that the removed launchd-reload subcommand now
// fails as an unknown command of the hidden internal group.
func TestLaunchdReloadIsGone(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.runClient(context.Background(), []string{"internal", "launchd-reload"}); got != exitUsage {
		t.Fatalf("run(internal launchd-reload) = %d, want %d", got, exitUsage)
	}
	if !strings.Contains(stderr.String(), `unknown command "launchd-reload"`) {
		t.Errorf("stderr = %q, want it to name the unknown command", stderr.String())
	}
	if strings.Contains(stderr.String(), "usage: peers") {
		t.Errorf("stderr = %q, want the hidden command to print no usage block", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
}

// setPostUpdateSeams replaces the effective user id, the options builder and
// the rewrite, restoring them when the test ends.
func setPostUpdateSeams(
	t *testing.T,
	euid func() int,
	options func(service.Level) (service.Options, error),
	rewrite func(service.Options) error,
) {
	t.Helper()
	previousEUID, previousOptions, previousRewrite := effectiveUIDFn, postUpdateOptionsFn, postUpdateFn
	if euid != nil {
		effectiveUIDFn = euid
	}
	if options != nil {
		postUpdateOptionsFn = options
	}
	if rewrite != nil {
		postUpdateFn = rewrite
	}
	t.Cleanup(func() {
		effectiveUIDFn, postUpdateOptionsFn, postUpdateFn = previousEUID, previousOptions, previousRewrite
	})
}

// TestPostUpdateCmdTakesTheLevelFromTheAccount checks that the step rewrites
// the level of the effective user id: the system level as root, that account's
// user level otherwise.
func TestPostUpdateCmdTakesTheLevelFromTheAccount(t *testing.T) {
	cases := []struct {
		name  string
		euid  int
		level service.Level
	}{
		{name: "root", euid: 0, level: service.LevelSystem},
		{name: "account", euid: 501, level: service.LevelUser},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				optionsLevel service.Level
				calls        int
				rewriteLevel service.Level
			)
			setPostUpdateSeams(t,
				func() int { return tc.euid },
				func(level service.Level) (service.Options, error) {
					optionsLevel = level
					return service.Options{Level: level, Exe: "/usr/local/bin/peers"}, nil
				},
				func(opts service.Options) error {
					calls++
					rewriteLevel = opts.Level
					return nil
				},
			)

			a, stdout, stderr, _ := newDispatchApp("dev")
			if got := a.runClient(context.Background(), []string{"internal", "post-update"}); got != exitOK {
				t.Fatalf("run(internal post-update) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if optionsLevel != tc.level {
				t.Errorf("PostUpdateOptions level = %v, want %v", optionsLevel, tc.level)
			}
			if calls != 1 || rewriteLevel != tc.level {
				t.Errorf("rewrite calls = %d at level %v, want one at %v", calls, rewriteLevel, tc.level)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Errorf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestPostUpdateCmdRefusesLevelOptions checks that an option that selects a
// level is a usage error that reads no definition and changes nothing.
func TestPostUpdateCmdRefusesLevelOptions(t *testing.T) {
	cases := []struct {
		arg  string
		name string
	}{
		{arg: "--system", name: "--system"},
		{arg: "--user", name: "--user"},
		{arg: "--system=x", name: "--system"},
		{arg: "--user=", name: "--user"},
	}
	for _, tc := range cases {
		t.Run(tc.arg, func(t *testing.T) {
			var optionsCalled, rewriteCalled bool
			setPostUpdateSeams(t, nil,
				func(service.Level) (service.Options, error) {
					optionsCalled = true
					return service.Options{}, nil
				},
				func(service.Options) error {
					rewriteCalled = true
					return nil
				},
			)

			a, stdout, stderr, _ := newDispatchApp("dev")
			if got := a.runClient(context.Background(), []string{"internal", "post-update", tc.arg}); got != exitFailure {
				t.Fatalf("run(internal post-update %s) = %d, want %d", tc.arg, got, exitFailure)
			}
			if optionsCalled || rewriteCalled {
				t.Fatal("the step read or rewrote a definition although the option selects a level")
			}
			want := "peers internal post-update: " + tc.name + " selects a level; the step acts on the level of the account that runs it\n"
			if got := stderr.String(); got != want {
				t.Errorf("stderr = %q, want %q", got, want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if strings.Contains(stderr.String(), "usage: peers") {
				t.Errorf("stderr = %q, want the hidden command to print no usage", stderr.String())
			}
		})
	}
}

// TestPostUpdateCmdIgnoresOtherOptions checks that an option this version does
// not know, and the option terminator, do not stop the step.
func TestPostUpdateCmdIgnoresOtherOptions(t *testing.T) {
	for _, arg := range []string{"--level=system", "--future=1", "--"} {
		t.Run(arg, func(t *testing.T) {
			rewritten := false
			setPostUpdateSeams(t, nil,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level, Exe: "/usr/local/bin/peers"}, nil
				},
				func(service.Options) error {
					rewritten = true
					return nil
				},
			)

			a, stdout, stderr, _ := newDispatchApp("dev")
			if got := a.runClient(context.Background(), []string{"internal", "post-update", arg}); got != exitOK {
				t.Fatalf("run(internal post-update %s) = %d, want %d (stderr %q)", arg, got, exitOK, stderr.String())
			}
			if !rewritten {
				t.Fatalf("%s kept the post-update step from running", arg)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Errorf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestPostUpdateCmdIgnoresHelp checks that -h and --help are options this
// version does not define and so do not stop the step.
func TestPostUpdateCmdIgnoresHelp(t *testing.T) {
	for _, arg := range []string{"-h", "--help"} {
		t.Run(arg, func(t *testing.T) {
			rewritten := false
			setPostUpdateSeams(t, nil,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level, Exe: "/usr/local/bin/peers"}, nil
				},
				func(service.Options) error {
					rewritten = true
					return nil
				},
			)

			a, stdout, stderr, _ := newDispatchApp("dev")
			if got := a.runClient(context.Background(), []string{"internal", "post-update", arg}); got != exitOK {
				t.Fatalf("run(internal post-update %s) = %d, want %d", arg, got, exitOK)
			}
			if !rewritten {
				t.Fatalf("%s kept the post-update step from running", arg)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Errorf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
		})
	}
}

// TestPostUpdateCmdRejectsPositionalArguments checks that a positional argument
// is a usage error, including the value of an option written apart from its
// name.
func TestPostUpdateCmdRejectsPositionalArguments(t *testing.T) {
	cases := []struct {
		name string
		args []string
		arg  string
	}{
		{name: "value apart from its option", args: []string{"--level", "system"}, arg: "system"},
		{name: "bare word", args: []string{"system"}, arg: "system"},
		{name: "single dash", args: []string{"-"}, arg: "-"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var optionsCalled, rewriteCalled bool
			setPostUpdateSeams(t, nil,
				func(service.Level) (service.Options, error) {
					optionsCalled = true
					return service.Options{}, nil
				},
				func(service.Options) error {
					rewriteCalled = true
					return nil
				},
			)

			a, stdout, stderr, _ := newDispatchApp("dev")
			args := append([]string{"internal", "post-update"}, tc.args...)
			if got := a.runClient(context.Background(), args); got != exitFailure {
				t.Fatalf("run(%q) = %d, want %d", args, got, exitFailure)
			}
			if optionsCalled || rewriteCalled {
				t.Fatalf("run(%q) reached the rewrite, want it rejected first", args)
			}
			want := "peers internal post-update: unexpected argument \"" + tc.arg + "\"\n"
			if got := stderr.String(); got != want {
				t.Errorf("stderr = %q, want %q", got, want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if strings.Contains(stderr.String(), "usage: peers") {
				t.Errorf("stderr = %q, want the hidden command to print no usage", stderr.String())
			}
		})
	}
}

// TestPostUpdateCmdReportsFailure checks that a rewrite failure writes one line
// and exits 1.
func TestPostUpdateCmdReportsFailure(t *testing.T) {
	setPostUpdateSeams(t, nil,
		func(level service.Level) (service.Options, error) {
			return service.Options{Level: level, Exe: "/usr/local/bin/peers"}, nil
		},
		func(service.Options) error { return errors.New("boom") },
	)

	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.runClient(context.Background(), []string{"internal", "post-update"}); got != exitFailure {
		t.Fatalf("run(internal post-update) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	if want := "peers internal post-update: boom\n"; stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestPostUpdateCmdBindsRelayHooks checks that the step hands the rewrite
// options whose relay hooks are bound: at the system level without a home
// directory, and at the user level with the account's home.
func TestPostUpdateCmdBindsRelayHooks(t *testing.T) {
	cases := []struct {
		name       string
		euid       int
		home       string
		wantConfig string
	}{
		{
			name:       "system without a home",
			euid:       0,
			home:       "",
			wantConfig: "/etc/peers/relay.yaml",
		},
		{
			name:       "user with the account home",
			euid:       501,
			home:       "/Users/alice",
			wantConfig: "/Users/alice/.peers/relay.yaml",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", tc.home)
			var got service.Options
			setPostUpdateSeams(t,
				func() int { return tc.euid },
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level, EUID: tc.euid, Home: tc.home, Exe: "/usr/local/bin/peers"}, nil
				},
				func(opts service.Options) error {
					got = opts
					return nil
				},
			)

			a, stdout, stderr, _ := newDispatchApp("dev")
			if code := a.runClient(context.Background(), []string{"internal", "post-update"}); code != exitOK {
				t.Fatalf("run(internal post-update) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Errorf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
			}
			hooks := got.Relay
			if hooks.Paths == nil || hooks.AddressSet == nil || hooks.ConfigTemplate == nil ||
				hooks.UsersTemplate == nil || hooks.Listen == nil || hooks.ReadStatus == nil || hooks.V1StatusFiles == nil {
				t.Fatalf("relay hooks = %+v, want every hook bound", hooks)
			}
			if cfg := hooks.Paths(got.EUID).ConfigFile; cfg != tc.wantConfig {
				t.Errorf("relay configuration file = %q, want %q", cfg, tc.wantConfig)
			}
		})
	}
}

// TestPostUpdateCmdReportsOptionFailure checks that failing to build the options
// exits 1 without running the rewrite.
func TestPostUpdateCmdReportsOptionFailure(t *testing.T) {
	var called bool
	setPostUpdateSeams(t, nil,
		func(service.Level) (service.Options, error) { return service.Options{}, errors.New("no executable") },
		func(service.Options) error {
			called = true
			return nil
		},
	)

	a, _, stderr, _ := newDispatchApp("dev")
	if got := a.runClient(context.Background(), []string{"internal", "post-update"}); got != exitFailure {
		t.Fatalf("run(internal post-update) = %d, want %d", got, exitFailure)
	}
	if called {
		t.Fatal("the rewrite ran although the options could not be built")
	}
	if want := "peers internal post-update: no executable\n"; stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}
