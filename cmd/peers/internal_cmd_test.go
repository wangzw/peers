package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/service"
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

			if got := a.run(context.Background(), []string{"internal", "write-config"}); got != exitOK {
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

			if code := a.run(context.Background(), []string{"internal", "write-config"}); code != exitOK {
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

	if got := a.run(context.Background(), []string{"internal", "write-config"}); got != exitFailure {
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

			if got := a.run(context.Background(), []string{"internal", "write-config", arg}); got != exitUsage {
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
	if got := a.run(context.Background(), []string{"internal", "access-check"}); got != exitOK {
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

			if got := a.run(context.Background(), tc.args); got != exitFailure {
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

			if got := a.run(context.Background(), tc.args); got != exitUsage {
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
