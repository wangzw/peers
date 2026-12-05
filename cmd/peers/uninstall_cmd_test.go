package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/service"
)

type uninstallSeams struct {
	options         func(service.Level) (service.Options, error)
	installed       func(service.Options) (bool, error)
	uninstallSvc    func(service.Options) (service.Result, error)
	serviceBinary   func(service.Options) (string, bool, error)
	removeRuntime   func(service.Options) ([]string, error)
	purgeData       func(service.Options) ([]string, error)
	otherAccounts   func(service.Options) ([]string, error)
	removeMCP       func(string, []string) (string, error)
	mcpLookup       func(string) mcpRegistration
	executable      func() (string, error)
	evalSymlinks    func(string) (string, error)
	getenv          func(string) string
	fileOwner       func(string) (uint32, error)
	removeFile      func(string) error
	systemInstalled func(service.Options) bool
	sudo            func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error
}

// uninstallTestReporter is the part of *testing.T withUninstallSeams uses, so
// a test can pass a recorder and check what an unset seam reports.
type uninstallTestReporter interface {
	Helper()
	Cleanup(func())
	Errorf(format string, args ...any)
}

func withUninstallSeams(t uninstallTestReporter, s uninstallSeams) {
	t.Helper()
	previous := uninstallSeams{
		options:         uninstallOptionsFn,
		installed:       uninstallInstalledFn,
		uninstallSvc:    uninstallServiceFn,
		serviceBinary:   uninstallServiceBinaryFn,
		removeRuntime:   uninstallRemoveRuntimeDirFn,
		purgeData:       uninstallPurgeDataFn,
		otherAccounts:   uninstallOtherAccountsFn,
		removeMCP:       uninstallMCPFn,
		mcpLookup:       uninstallMCPLookupFn,
		executable:      uninstallExecutableFn,
		evalSymlinks:    uninstallEvalSymlinksFn,
		getenv:          uninstallGetenvFn,
		fileOwner:       uninstallFileOwnerFn,
		removeFile:      uninstallRemoveFileFn,
		systemInstalled: uninstallSystemInstalledCheck,
		sudo:            uninstallSudoFn,
	}
	t.Cleanup(func() {
		uninstallOptionsFn = previous.options
		uninstallInstalledFn = previous.installed
		uninstallServiceFn = previous.uninstallSvc
		uninstallServiceBinaryFn = previous.serviceBinary
		uninstallRemoveRuntimeDirFn = previous.removeRuntime
		uninstallPurgeDataFn = previous.purgeData
		uninstallOtherAccountsFn = previous.otherAccounts
		uninstallMCPFn = previous.removeMCP
		uninstallMCPLookupFn = previous.mcpLookup
		uninstallExecutableFn = previous.executable
		uninstallEvalSymlinksFn = previous.evalSymlinks
		uninstallGetenvFn = previous.getenv
		uninstallFileOwnerFn = previous.fileOwner
		uninstallRemoveFileFn = previous.removeFile
		uninstallSystemInstalledCheck = previous.systemInstalled
		uninstallSudoFn = previous.sudo
	})

	seamError := func(name string) error {
		t.Errorf("uninstall test seam %q is unset: the command reached a production default that runs an external program or changes state outside the test's temporary directory", name)
		return errors.New("uninstall test seam " + name + " is unset")
	}

	if s.options != nil {
		uninstallOptionsFn = s.options
	}
	if s.installed != nil {
		uninstallInstalledFn = s.installed
	}
	if s.uninstallSvc != nil {
		uninstallServiceFn = s.uninstallSvc
	} else {
		uninstallServiceFn = func(service.Options) (service.Result, error) {
			return service.Result{}, seamError("uninstallSvc")
		}
	}
	if s.serviceBinary != nil {
		uninstallServiceBinaryFn = s.serviceBinary
	}
	if s.removeRuntime != nil {
		uninstallRemoveRuntimeDirFn = s.removeRuntime
	} else {
		uninstallRemoveRuntimeDirFn = func(service.Options) ([]string, error) {
			return nil, seamError("removeRuntime")
		}
	}
	if s.purgeData != nil {
		uninstallPurgeDataFn = s.purgeData
	} else {
		uninstallPurgeDataFn = func(service.Options) ([]string, error) {
			return nil, seamError("purgeData")
		}
	}
	if s.otherAccounts != nil {
		uninstallOtherAccountsFn = s.otherAccounts
	}
	if s.removeMCP != nil {
		uninstallMCPFn = s.removeMCP
	} else {
		uninstallMCPFn = func(string, []string) (string, error) {
			return "", seamError("removeMCP")
		}
	}
	if s.mcpLookup != nil {
		uninstallMCPLookupFn = s.mcpLookup
	} else {
		uninstallMCPLookupFn = func(string) mcpRegistration {
			_ = seamError("mcpLookup")
			return mcpRegistration{outcome: "uninstall test seam mcpLookup is unset"}
		}
	}
	if s.executable != nil {
		uninstallExecutableFn = s.executable
	}
	if s.evalSymlinks != nil {
		uninstallEvalSymlinksFn = s.evalSymlinks
	}
	if s.getenv != nil {
		uninstallGetenvFn = s.getenv
	} else {
		// getenv reads only SUDO_USER, so an empty answer keeps a test from
		// reading the real environment the test process happens to have.
		uninstallGetenvFn = func(string) string { return "" }
	}
	if s.fileOwner != nil {
		uninstallFileOwnerFn = s.fileOwner
	}
	if s.removeFile != nil {
		uninstallRemoveFileFn = s.removeFile
	}
	if s.systemInstalled != nil {
		uninstallSystemInstalledCheck = s.systemInstalled
	}
	if s.sudo != nil {
		uninstallSudoFn = s.sudo
	} else {
		uninstallSudoFn = func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error {
			return seamError("sudo")
		}
	}
}

type uninstallRecorder struct {
	steps       []string
	mcpFor      string
	mcpBinaries []string
}

// The prompt texts below are written out instead of taken from the production
// functions, so a change to a prompt is caught here.
const (
	rootDataPromptLiteral    = "Also remove configuration, identity, audit and service logs? [y/N] "
	accountDataPromptLiteral = "Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in /home/alice/.peers? [y/N] "
	purgePromptLiteral       = "Remove /home/alice/.peers, including the chat sessions and their message records? [y/N] "
)

func uninstallOptions(root string, level service.Level, euid int) service.Options {
	return service.Options{
		Level: level,
		GOOS:  "linux",
		EUID:  euid,
		UID:   euid,
		Home:  "/home/alice",
		Exe:   "/usr/local/bin/peers",
		Root:  root,
	}
}

// seamRecordingReporter records what withUninstallSeams' stubs report.
type seamRecordingReporter struct {
	cleanups []func()
	errors   []string
}

func (r *seamRecordingReporter) Helper()          {}
func (r *seamRecordingReporter) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }
func (r *seamRecordingReporter) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

// TestUninstallSeamDefaultsIgnoreSudoUser checks that a seam block that sets
// none of the risky seams does not read the real SUDO_USER. The production
// defaults fail it.
func TestUninstallSeamDefaultsIgnoreSudoUser(t *testing.T) {
	t.Setenv("SUDO_USER", "alice")
	withUninstallSeams(t, uninstallSeams{})
	if got := uninstallGetenvFn("SUDO_USER"); got != "" {
		t.Fatalf("uninstallGetenvFn(\"SUDO_USER\") = %q, want the empty default: the block read the real sudo environment", got)
	}
}

// TestUninstallSeamDefaultsFailWithTheSeamName checks that each seam whose
// production default runs an external program or changes state reports the
// seam when a block leaves it unset. It compares each seam with the production
// function before calling it, so a regression that leaves a seam at its
// production default fails here without running a real sudo or claude.
func TestUninstallSeamDefaultsFailWithTheSeamName(t *testing.T) {
	production := struct {
		uninstallSvc, removeRuntime, purgeData, removeMCP, mcpLookup, sudo uintptr
	}{
		uninstallSvc:  reflect.ValueOf(uninstallServiceFn).Pointer(),
		removeRuntime: reflect.ValueOf(uninstallRemoveRuntimeDirFn).Pointer(),
		purgeData:     reflect.ValueOf(uninstallPurgeDataFn).Pointer(),
		removeMCP:     reflect.ValueOf(uninstallMCPFn).Pointer(),
		mcpLookup:     reflect.ValueOf(uninstallMCPLookupFn).Pointer(),
		sudo:          reflect.ValueOf(uninstallSudoFn).Pointer(),
	}

	rec := &seamRecordingReporter{}
	withUninstallSeams(rec, uninstallSeams{})
	defer func() {
		for _, cleanup := range rec.cleanups {
			cleanup()
		}
	}()

	cases := []struct {
		name string
		prod uintptr
		stub uintptr
		call func()
	}{
		{"uninstallSvc", production.uninstallSvc, reflect.ValueOf(uninstallServiceFn).Pointer(), func() {
			_, _ = uninstallServiceFn(service.Options{})
		}},
		{"removeRuntime", production.removeRuntime, reflect.ValueOf(uninstallRemoveRuntimeDirFn).Pointer(), func() {
			_, _ = uninstallRemoveRuntimeDirFn(service.Options{})
		}},
		{"purgeData", production.purgeData, reflect.ValueOf(uninstallPurgeDataFn).Pointer(), func() {
			_, _ = uninstallPurgeDataFn(service.Options{})
		}},
		{"removeMCP", production.removeMCP, reflect.ValueOf(uninstallMCPFn).Pointer(), func() {
			_, _ = uninstallMCPFn("", nil)
		}},
		{"mcpLookup", production.mcpLookup, reflect.ValueOf(uninstallMCPLookupFn).Pointer(), func() {
			_ = uninstallMCPLookupFn("")
		}},
		{"sudo", production.sudo, reflect.ValueOf(uninstallSudoFn).Pointer(), func() {
			_ = uninstallSudoFn(context.Background(), "peers", nil, nil, io.Discard, io.Discard)
		}},
	}
	for _, c := range cases {
		if c.stub == c.prod {
			// Calling the production function would run a real sudo or claude;
			// report the missing stub and never call it.
			t.Errorf("withUninstallSeams left the %s seam at its production function; it must install a stub", c.name)
			continue
		}
		c.call()
	}

	for _, name := range []string{"uninstallSvc", "removeRuntime", "purgeData", "removeMCP", "mcpLookup", "sudo"} {
		found := false
		for _, reported := range rec.errors {
			if strings.Contains(reported, name) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("the unset %s seam did not report itself; reports: %q", name, rec.errors)
		}
	}
}

// TestUninstallUsageErrors checks that an unknown flag or a positional argument
// is a usage error.
func TestUninstallUsageErrors(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"uninstall", "--keep-data"}, "unknown flag: --keep-data"},
		{[]string{"uninstall", "extra"}, `unexpected argument "extra"`},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			a, _, stderr, _ := newDispatchApp("dev")
			if got := a.run(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			errOut := stderr.String()
			if !strings.Contains(errOut, "peers uninstall: "+tc.want) {
				t.Errorf("stderr = %q, want the command path and %q", errOut, tc.want)
			}
			if !strings.Contains(errOut, "Run 'peers uninstall --help' for usage.") {
				t.Errorf("stderr = %q, want the help hint", errOut)
			}
			if strings.Contains(errOut, "Usage:") {
				t.Errorf("stderr = %q, want no full usage block", errOut)
			}
		})
	}
}

// TestUninstallHelp checks that help lists the command's flags.
func TestUninstallHelp(t *testing.T) {
	a, stdout, _, _ := newDispatchApp("dev")
	if got := a.run(context.Background(), []string{"uninstall", "-h"}); got != exitOK {
		t.Fatalf("run(uninstall -h) = %d, want %d", got, exitOK)
	}
	out := stdout.String()
	for _, want := range []string{"Usage:", "peers uninstall [flags]", "--purge", "chat sessions", "--yes", "--help"} {
		if !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want it to contain %q", out, want)
		}
	}
}

// TestUninstallRootSystemLevel checks that a root uninstall removes the system
// level with the data purged.
func TestUninstallRootSystemLevel(t *testing.T) {
	root := t.TempDir()
	binary := "/usr/local/libexec/peers"
	binPath := filepath.Join(root, binary)
	if err := os.MkdirAll(filepath.Dir(binPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(binPath, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}

	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return binary, true, nil
		},
		uninstallSvc: func(opts service.Options) (service.Result, error) {
			if opts.Kind == service.KindRelay {
				return service.Result{}, nil
			}
			rec.steps = append(rec.steps, "service")
			return service.Result{UnitPath: "/etc/systemd/system/peers.service", Removed: true}, nil
		},
		removeMCP: func(account string, binaries []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			rec.mcpFor, rec.mcpBinaries = account, binaries
			return "removed the peer MCP registration for bob", nil
		},
		mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "runtime")
			return []string{"/run/peers"}, nil
		},
		purgeData: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			return []string{"/etc/peers", "group peers"}, nil
		},
		otherAccounts: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "others")
			return []string{"other"}, nil
		},
		getenv: func(key string) string {
			if key == "SUDO_USER" {
				return "bob"
			}
			return ""
		},
		fileOwner:    func(string) (uint32, error) { return 0, nil },
		removeFile:   func(path string) error { rec.steps = append(rec.steps, "binary"); return os.Remove(path) },
		executable:   func() (string, error) { return binPath, nil },
		evalSymlinks: func(path string) (string, error) { return path, nil },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --purge) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	if want := []string{"service", "mcp", "runtime", "purge", "others", "binary"}; !slices.Equal(rec.steps, want) {
		t.Errorf("steps = %q, want %q", rec.steps, want)
	}
	if rec.mcpFor != "bob" || !slices.Equal(rec.mcpBinaries, []string{binary}) {
		t.Errorf("MCP registration %q of %q, want bob of %s", rec.mcpFor, rec.mcpBinaries, binary)
	}
	if strings.Contains(stderr.String(), rootDataPromptLiteral) {
		t.Errorf("stderr = %q, want no data question with --purge", stderr)
	}
	for _, want := range []string{
		"Removing the system-level installation.",
		"Removed the system-level Broker service (peers.service).",
		"Other accounts run a user Broker: other",
		"removed the binary " + binary,
		"each account that registered the peer MCP server",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("stdout does not contain %q:\n%s", want, stdout)
		}
	}
	if _, err := os.Stat(binPath); !os.IsNotExist(err) {
		t.Errorf("binary still exists: %v", err)
	}
}

// TestUninstallRootPurgeSkipsDataQuestion checks that --purge purges the data
// without asking.
func TestUninstallRootPurgeSkipsDataQuestion(t *testing.T) {
	root := t.TempDir()
	purged := false
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/usr/local/bin/peers", true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/etc/systemd/system/peers.service", Removed: true}, nil
		},
		removeMCP: func(string, []string) (string, error) { return "removed", nil },
		mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) {
			return []string{"/run/peers"}, nil
		},
		purgeData: func(service.Options) ([]string, error) {
			purged = true
			return []string{"/etc/peers"}, nil
		},
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 0, nil },
		removeFile:    func(string) error { return nil },
		executable:    func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
	})

	a, _, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --purge) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if strings.Contains(stderr.String(), rootDataPromptLiteral) {
		t.Errorf("stderr = %q, want no data question with --purge", stderr)
	}
	if !purged {
		t.Error("PurgeData was not called with --purge")
	}
}

// TestUninstallPurgePrintsTheRelayAccountAndGroup checks that the entries a
// system-level purge reports for the relay account and group are printed as
// removed entries.
func TestUninstallPurgePrintsTheRelayAccountAndGroup(t *testing.T) {
	root := t.TempDir()
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/usr/local/bin/peers", true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/etc/systemd/system/peers-relay.service", Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData: func(service.Options) ([]string, error) {
			return []string{"/etc/peers", "account peers-relay", "group peers-relay"}, nil
		},
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 0, nil },
		removeFile:    func(string) error { return nil },
		executable:    func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --purge) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	for _, want := range []string{"removed account peers-relay\n", "removed group peers-relay\n"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("stdout = %q, want it to contain %q", stdout.String(), want)
		}
	}
}

// TestUninstallRootPurgeWithTerminalSkipsDataQuestion checks that --purge does
// not become the data question when a terminal is present.
func TestUninstallRootPurgeWithTerminalSkipsDataQuestion(t *testing.T) {
	root := t.TempDir()
	purged := false
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/usr/local/bin/peers", true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/etc/systemd/system/peers.service", Removed: true}, nil
		},
		removeMCP: func(string, []string) (string, error) { return "removed", nil },
		mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) {
			return []string{"/run/peers"}, nil
		},
		purgeData: func(service.Options) ([]string, error) {
			purged = true
			return []string{"/etc/peers"}, nil
		},
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 0, nil },
		removeFile:    func(string) error { return nil },
		executable:    func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
	})

	a, _, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	withTerminalAnswer(t, a, "n\n")
	if got := a.run(context.Background(), []string{"uninstall", "--purge"}); got != exitOK {
		t.Fatalf("run(uninstall --purge) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if strings.Contains(stderr.String(), rootDataPromptLiteral) {
		t.Errorf("stderr = %q, want no data question with --purge", stderr)
	}
	if !purged {
		t.Error("PurgeData was not called with --purge")
	}
}

// TestUninstallRootNotInstalled checks that a root uninstall with nothing
// installed reports it and changes nothing.
func TestUninstallRootNotInstalled(t *testing.T) {
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(t.TempDir(), level, 0), nil
		},
		installed:    func(service.Options) (bool, error) { return false, nil },
		executable:   func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks: func(path string) (string, error) { return path, nil },
		mcpLookup:    func(string) mcpRegistration { return mcpRegistration{} },
		uninstallSvc: func(service.Options) (service.Result, error) {
			rec.steps = append(rec.steps, "service")
			return service.Result{}, nil
		},
	})

	a, stdout, _, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall"}); got != exitOK {
		t.Fatalf("run(uninstall) = %d, want %d", got, exitOK)
	}
	if !strings.Contains(stdout.String(), "not installed") {
		t.Errorf("stdout = %q, want it to report no installation", stdout)
	}
	if len(rec.steps) != 0 {
		t.Errorf("steps = %q, want none", rec.steps)
	}
}

// TestUninstallRootNoServiceInstallation checks that a --no-service installation
// is found through the MCP registration and removed.
func TestUninstallRootNoServiceInstallation(t *testing.T) {
	root := t.TempDir()
	resolved := "/usr/local/bin/peers"
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(resolved)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, resolved), []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(service.Options) (bool, error) { return false, nil },
		mcpLookup: func(account string) mcpRegistration {
			if account == "bob" {
				return mcpRegistration{command: resolved}
			}
			return mcpRegistration{}
		},
		serviceBinary: func(service.Options) (string, bool, error) {
			return "", false, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			rec.steps = append(rec.steps, "service")
			return service.Result{}, nil
		},
		removeMCP: func(account string, binaries []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			rec.mcpFor, rec.mcpBinaries = account, binaries
			return "removed", nil
		},
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv: func(key string) string {
			if key == "SUDO_USER" {
				return "bob"
			}
			return ""
		},
		executable:   func() (string, error) { return filepath.Join(root, resolved), nil },
		evalSymlinks: func(string) (string, error) { return resolved, nil },
		fileOwner:    func(string) (uint32, error) { return 0, nil },
		removeFile:   func(path string) error { rec.steps = append(rec.steps, "binary"); return os.Remove(path) },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	if !slices.Equal(rec.mcpBinaries, []string{resolved}) || rec.mcpFor != "bob" {
		t.Errorf("MCP registration %q of %q, want bob of %s", rec.mcpFor, rec.mcpBinaries, resolved)
	}
	if !slices.Contains(rec.steps, "binary") {
		t.Errorf("steps = %q, want the no-service binary removed", rec.steps)
	}
	if _, err := os.Stat(filepath.Join(root, resolved)); !os.IsNotExist(err) {
		t.Errorf("binary still exists: %v", err)
	}
}

// TestUninstallAccountNoServiceAtDefaultPrefix checks that a user installation
// without a service at the default prefix is removed.
func TestUninstallAccountNoServiceAtDefaultPrefix(t *testing.T) {
	root := t.TempDir()
	exe := "/home/alice/.local/bin/peers"
	full := filepath.Join(root, exe)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(service.Options) (bool, error) { return false, nil },
		mcpLookup: func(account string) mcpRegistration {
			if account == "" {
				return mcpRegistration{command: exe}
			}
			return mcpRegistration{}
		},
		serviceBinary: func(service.Options) (string, bool, error) {
			return "", false, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			rec.steps = append(rec.steps, "service")
			return service.Result{}, nil
		},
		removeMCP: func(account string, binaries []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			rec.mcpFor, rec.mcpBinaries = account, binaries
			return "removed", nil
		},
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		fileOwner:     func(string) (uint32, error) { return 1000, nil },
		removeFile:    func(path string) error { rec.steps = append(rec.steps, "binary"); return os.Remove(path) },
		executable:    func() (string, error) { return full, nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool {
			return false
		},
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	if rec.mcpFor != "" || !slices.Equal(rec.mcpBinaries, []string{exe}) {
		t.Errorf("MCP registration %q of %q, want the running account of %s", rec.mcpFor, rec.mcpBinaries, exe)
	}
	if !slices.Contains(rec.steps, "binary") {
		t.Errorf("steps = %q, want the no-service binary removed", rec.steps)
	}
	if _, err := os.Stat(full); !os.IsNotExist(err) {
		t.Errorf("binary still exists: %v", err)
	}
}

// TestUninstallNoServiceOutsideTheDefaultPrefix checks that a downloaded copy
// outside the installation prefix is left alone.
func TestUninstallNoServiceOutsideTheDefaultPrefix(t *testing.T) {
	root := t.TempDir()
	exe := "/home/alice/downloads/peers"
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(service.Options) (bool, error) { return false, nil },
		mcpLookup: func(string) mcpRegistration {
			return mcpRegistration{command: exe}
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			rec.steps = append(rec.steps, "service")
			return service.Result{}, nil
		},
		removeMCP: func(string, []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			return "removed", nil
		},
		removeRuntime: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "runtime")
			return nil, nil
		},
		executable: func() (string, error) { return filepath.Join(root, exe), nil },
		evalSymlinks: func(path string) (string, error) {
			return path, nil
		},
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall"}); got != exitOK {
		t.Fatalf("run(uninstall) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	if !strings.Contains(stdout.String(), "not installed") {
		t.Errorf("stdout = %q, want it to report no installation", stdout)
	}
	if len(rec.steps) != 0 {
		t.Errorf("steps = %q, want a downloaded copy outside the prefix left alone", rec.steps)
	}
}

// TestUninstallKeepsADownloadedCopyWhenNoUnitFileExists checks that the running
// executable is kept when it is not the installation binary.
func TestUninstallKeepsADownloadedCopyWhenNoUnitFileExists(t *testing.T) {
	root := t.TempDir()
	exe := "/home/alice/downloads/peers"
	full := filepath.Join(root, exe)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "", false, nil
		},
		mcpLookup: func(string) mcpRegistration {
			return mcpRegistration{command: exe}
		},
		uninstallSvc: func(opts service.Options) (service.Result, error) {
			if opts.Kind == service.KindRelay {
				return service.Result{}, nil
			}
			rec.steps = append(rec.steps, "service")
			return service.Result{UnitPath: "/etc/systemd/system/peers.service", Removed: true}, nil
		},
		removeMCP: func(string, []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			return "removed", nil
		},
		removeRuntime: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "runtime")
			return nil, nil
		},
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv: func(key string) string {
			if key == "SUDO_USER" {
				return "bob"
			}
			return ""
		},
		fileOwner:    func(string) (uint32, error) { return 0, nil },
		removeFile:   func(string) error { t.Error("removed a downloaded copy"); return nil },
		executable:   func() (string, error) { return full, nil },
		evalSymlinks: func(path string) (string, error) { return path, nil },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	if want := []string{"service", "runtime"}; !slices.Equal(rec.steps, want) {
		t.Errorf("steps = %q, want %q", rec.steps, want)
	}
	if !strings.Contains(stdout.String(), "kept the running executable "+full) {
		t.Errorf("stdout = %q, want it to say the executable was kept", stdout)
	}
	if _, err := os.Stat(full); err != nil {
		t.Errorf("downloaded copy was removed: %v", err)
	}
}

// TestUninstallAccountUserLevelKeepsData checks that a user uninstall without
// --purge keeps the data.
func TestUninstallAccountUserLevelKeepsData(t *testing.T) {
	root := t.TempDir()
	binary := "/home/alice/bin/peers"
	binPath := filepath.Join(root, binary)
	if err := os.MkdirAll(filepath.Dir(binPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(binPath, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelUser, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return binary, true, nil
		},
		uninstallSvc: func(opts service.Options) (service.Result, error) {
			if opts.Kind == service.KindRelay {
				return service.Result{}, nil
			}
			rec.steps = append(rec.steps, "service")
			return service.Result{UnitPath: "/home/alice/.config/systemd/user/peers.service", Removed: true}, nil
		},
		removeMCP: func(account string, _ []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			if account != "" {
				t.Errorf("account = %q, want the running account", account)
			}
			return "removed the peer MCP registration", nil
		},
		mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "runtime")
			return []string{"/tmp/peers-1000"}, nil
		},
		purgeData: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			return nil, nil
		},
		otherAccounts: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "others")
			return nil, nil
		},
		fileOwner:       func(string) (uint32, error) { return 1000, nil },
		removeFile:      func(path string) error { rec.steps = append(rec.steps, "binary"); return os.Remove(path) },
		executable:      func() (string, error) { return filepath.Join(root, binary), nil },
		evalSymlinks:    func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool { return false },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	if want := []string{"service", "mcp", "runtime", "binary"}; !slices.Equal(rec.steps, want) {
		t.Errorf("steps = %q, want %q", rec.steps, want)
	}
	if !strings.Contains(stdout.String(), "kept configuration, data and logs: /home/alice/.peers") {
		t.Errorf("stdout = %q, want the kept paths", stdout)
	}
	if strings.Contains(stderr.String(), accountDataPromptLiteral) {
		t.Errorf("stderr = %q, want no data question with --yes", stderr)
	}
}

// TestUninstallAccountHintsAtSystemLevel checks that a user uninstall reports
// the remaining system installation.
func TestUninstallAccountHintsAtSystemLevel(t *testing.T) {
	root := t.TempDir()
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) { return true, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/home/alice/bin/peers", true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/home/alice/.config/systemd/user/peers.service", Removed: true}, nil
		},
		removeMCP:       func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:       func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime:   func(service.Options) ([]string, error) { return nil, nil },
		purgeData:       func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts:   func(service.Options) ([]string, error) { return nil, nil },
		fileOwner:       func(string) (uint32, error) { return 1000, nil },
		removeFile:      func(string) error { return nil },
		executable:      func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks:    func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool { return true },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if !strings.Contains(stdout.String(), "sudo peers uninstall") {
		t.Errorf("stdout = %q, want the sudo hint", stdout)
	}
	if !strings.Contains(stdout.String(), "--yes") {
		t.Errorf("stdout = %q, want the rerunnable --yes command", stdout)
	}
}

// TestUninstallAccountOnlySystemRefused checks that an account with only a
// system installation gets the rerunnable sudo command and exit failure.
func TestUninstallAccountOnlySystemRefused(t *testing.T) {
	cases := []struct {
		name  string
		purge bool
		want  string
	}{
		{"keep data", false, "sudo peers uninstall --yes"},
		{"purge", true, "sudo peers uninstall --purge --yes"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &uninstallRecorder{}
			withUninstallSeams(t, uninstallSeams{
				options: func(level service.Level) (service.Options, error) {
					return uninstallOptions(t.TempDir(), level, 1000), nil
				},
				installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
				mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
				uninstallSvc: func(service.Options) (service.Result, error) {
					rec.steps = append(rec.steps, "service")
					return service.Result{}, nil
				},
				executable: func() (string, error) { return "/usr/local/bin/peers", nil },
			})

			args := []string{"uninstall"}
			if tc.purge {
				args = append(args, "--purge")
			}
			a, stdout, stderr, _ := newDispatchApp("dev")
			a.deps.euid = func() int { return 1000 }
			if got := a.run(context.Background(), args); got != exitFailure {
				t.Fatalf("run(%q) = %d, want %d (stderr %s)", args, got, exitFailure, stderr)
			}
			if len(rec.steps) != 0 {
				t.Errorf("steps = %q, want nothing changed", rec.steps)
			}
			if !strings.Contains(stderr.String(), "only a system installation is present") {
				t.Errorf("stderr = %q, want it to explain the situation", stderr)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want the rerunnable command %q", stderr, tc.want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout)
			}
		})
	}
}

// TestUninstallAccountOnlySystemDoesNotRunSudo checks that the refused command
// reports the sudo command without running any step.
func TestUninstallAccountOnlySystemDoesNotRunSudo(t *testing.T) {
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(t.TempDir(), level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
		uninstallSvc: func(service.Options) (service.Result, error) {
			rec.steps = append(rec.steps, "service")
			return service.Result{}, nil
		},
		removeMCP: func(string, []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			return "removed", nil
		},
		executable: func() (string, error) { return "/usr/local/bin/peers", nil },
	})

	a, _, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall"}); got != exitFailure {
		t.Fatalf("run(uninstall) = %d, want %d", got, exitFailure)
	}
	if len(rec.steps) != 0 {
		t.Errorf("steps = %q, want none", rec.steps)
	}
	if !strings.Contains(stderr.String(), "sudo peers uninstall --yes") {
		t.Errorf("stderr = %q, want the rerunnable sudo command", stderr)
	}
}

func onlySystemSudoSeams(t *testing.T, exe string, sudo func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error) {
	t.Helper()
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(t.TempDir(), level, 1000), nil
		},
		installed:  func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		mcpLookup:  func(string) mcpRegistration { return mcpRegistration{} },
		executable: func() (string, error) { return exe, nil },
		sudo:       sudo,
	})
}

// TestUninstallAccountOnlySystemYesRunsSudo checks that --yes reruns the command
// through sudo with --yes.
func TestUninstallAccountOnlySystemYesRunsSudo(t *testing.T) {
	var (
		gotExe  string
		gotArgs []string
		calls   int
	)
	onlySystemSudoSeams(t, "/usr/local/bin/peers",
		func(_ context.Context, exe string, args []string, _ io.Reader, _, _ io.Writer) error {
			calls++
			gotExe, gotArgs = exe, args
			return nil
		})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d (stderr %q)", got, exitOK, stderr)
	}
	if calls != 1 {
		t.Fatalf("sudo calls = %d, want 1", calls)
	}
	if gotExe != "/usr/local/bin/peers" {
		t.Errorf("sudo executable = %q, want the running binary", gotExe)
	}
	if want := []string{"uninstall", "--yes"}; !slices.Equal(gotArgs, want) {
		t.Errorf("sudo args = %q, want %q", gotArgs, want)
	}
	if strings.Contains(stderr.String(), uninstallSystemPrompt) {
		t.Errorf("stderr = %q, want no question with --yes", stderr)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout)
	}
}

// TestUninstallAccountOnlySystemTerminalAnswersYesRunsSudo checks that a
// terminal answer of y reruns through sudo without adding --yes.
func TestUninstallAccountOnlySystemTerminalAnswersYesRunsSudo(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want []string
	}{
		{
			name: "leaves the data question to the child",
			args: []string{"uninstall"},
			want: []string{"uninstall"},
		},
		{
			name: "forwards --purge without --yes",
			args: []string{"uninstall", "--purge"},
			want: []string{"uninstall", "--purge"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotArgs []string
			onlySystemSudoSeams(t, "/usr/local/bin/peers",
				func(_ context.Context, _ string, args []string, _ io.Reader, _, _ io.Writer) error {
					gotArgs = args
					return nil
				})

			a, stdout, stderr, _ := newDispatchApp("dev")
			a.deps.euid = func() int { return 1000 }
			withTerminalAnswer(t, a, "y\n")
			if got := a.run(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr)
			}
			if !slices.Equal(gotArgs, tc.want) {
				t.Errorf("sudo args = %q, want %q", gotArgs, tc.want)
			}
			if !strings.Contains(stderr.String(), uninstallSystemPrompt) {
				t.Errorf("stderr = %q, want the system uninstall question", stderr)
			}
			if strings.Contains(stdout.String(), "Run: sudo") {
				t.Errorf("stdout = %q, want the command to run instead of being printed", stdout)
			}
		})
	}
}

// TestUninstallAccountOnlySystemTerminalDeclines checks that a declined question
// prints the rerunnable command and runs nothing.
func TestUninstallAccountOnlySystemTerminalDeclines(t *testing.T) {
	onlySystemSudoSeams(t, "/usr/local/bin/peers",
		func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error {
			t.Fatal("sudo ran after the question was declined")
			return nil
		})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	withTerminalAnswer(t, a, "\n")
	if got := a.run(context.Background(), []string{"uninstall"}); got != exitOK {
		t.Fatalf("run(uninstall) = %d, want %d (stderr %q)", got, exitOK, stderr)
	}
	if !strings.Contains(stdout.String(), "Run: sudo peers uninstall --yes") {
		t.Errorf("stdout = %q, want the rerunnable command", stdout)
	}
	if !strings.Contains(stderr.String(), uninstallSystemPrompt) {
		t.Errorf("stderr = %q, want the system uninstall question", stderr)
	}
}

// TestUninstallStopsAfterAFailedStep checks that a failed step names itself and
// stops the later steps.
func TestUninstallStopsAfterAFailedStep(t *testing.T) {
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(t.TempDir(), level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelUser, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/home/alice/bin/peers", true, nil
		},
		uninstallSvc: func(opts service.Options) (service.Result, error) {
			if opts.Kind == service.KindRelay {
				return service.Result{}, nil
			}
			return service.Result{}, os.ErrPermission
		},
		removeRuntime: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "runtime")
			return nil, nil
		},
		purgeData: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			return nil, nil
		},
		mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
	})

	a, _, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitFailure {
		t.Fatalf("run(uninstall --yes) = %d, want %d", got, exitFailure)
	}
	if !strings.Contains(stderr.String(), "cannot stop and remove the service") {
		t.Errorf("stderr = %q, want the failed step named", stderr)
	}
	if len(rec.steps) != 0 {
		t.Errorf("later steps ran after the failure: %q", rec.steps)
	}
}

// TestUninstallKeepsABinaryOfAnotherAccount checks that a user uninstall keeps a
// binary owned by another account.
func TestUninstallKeepsABinaryOfAnotherAccount(t *testing.T) {
	root := t.TempDir()
	binary := "/usr/local/bin/peers"
	full := filepath.Join(root, binary)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelUser, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return binary, true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/home/alice/.config/systemd/user/peers.service", Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		fileOwner:     func(string) (uint32, error) { return 0, nil },
		removeFile: func(string) error {
			t.Error("removed a binary that belongs to another account")
			return nil
		},
		executable:   func() (string, error) { return full, nil },
		evalSymlinks: func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool {
			return false
		},
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if !strings.Contains(stdout.String(), "belongs to another account") {
		t.Errorf("stdout = %q, want the reason the binary was kept", stdout)
	}
}

// TestUninstallReportsPathsRemovedBeforeAPurgeFailure checks that a mid-purge
// failure reports the removed paths before the error.
func TestUninstallReportsPathsRemovedBeforeAPurgeFailure(t *testing.T) {
	root := t.TempDir()
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelUser, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/home/alice/bin/peers", true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/home/alice/.config/systemd/user/peers.service", Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData: func(service.Options) ([]string, error) {
			return []string{
				"/home/alice/.peers",
				"kept group ops: the installation did not record creating it; remove it manually with: groupdel ops",
			}, errors.New("disk on fire")
		},
		otherAccounts:   func(service.Options) ([]string, error) { return nil, nil },
		fileOwner:       func(string) (uint32, error) { return 1000, nil },
		removeFile:      func(string) error { return nil },
		executable:      func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks:    func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool { return false },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitFailure {
		t.Fatalf("run(uninstall --purge) = %d, want %d", got, exitFailure)
	}
	if !strings.Contains(stdout.String(), "removed /home/alice/.peers") {
		t.Errorf("stdout does not list the removed path before the failure:\n%s", stdout)
	}
	if !strings.Contains(stdout.String(), "kept group ops:") {
		t.Errorf("stdout does not print the kept group as it is:\n%s", stdout)
	}
	if strings.Contains(stdout.String(), "removed kept group") {
		t.Errorf("stdout prefixes a kept-group message with removed:\n%s", stdout)
	}
	if !strings.Contains(stderr.String(), "cannot remove the data") {
		t.Errorf("stderr = %q, want the failed step named", stderr)
	}
}

// TestUninstallRejectsRelativeHomeBeforeAnyStep checks that a relative home
// directory fails before any step runs.
func TestUninstallRejectsRelativeHomeBeforeAnyStep(t *testing.T) {
	rec := &uninstallRecorder{}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			opts := uninstallOptions(t.TempDir(), level, 1000)
			opts.Home = "alice"
			return opts, nil
		},
		installed: func(service.Options) (bool, error) { return true, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/home/alice/.local/bin/peers", true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			rec.steps = append(rec.steps, "service")
			return service.Result{UnitPath: "/home/alice/.config/systemd/user/peers.service", Removed: true}, nil
		},
		removeMCP: func(string, []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			return "removed", nil
		},
		mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "runtime")
			return nil, nil
		},
		purgeData: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			return nil, nil
		},
		otherAccounts: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "others")
			return nil, nil
		},
		systemInstalled: func(service.Options) bool {
			return false
		},
	})

	a, _, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--purge"}); got != exitFailure {
		t.Errorf("run(uninstall --purge) = %d, want %d", got, exitFailure)
	}
	if !strings.Contains(stderr.String(), "home directory") {
		t.Errorf("stderr = %q, want it to name the home directory", stderr)
	}
	if len(rec.steps) != 0 {
		t.Errorf("steps = %q, want nothing changed before rejecting the home directory", rec.steps)
	}
}

// TestYesAnswer checks which answers count as yes.
func TestYesAnswer(t *testing.T) {
	for _, answer := range []string{"y", "Y", "yes", "YES"} {
		if !isYes(answer) {
			t.Errorf("isYes(%q) = false, want true", answer)
		}
	}
	for _, answer := range []string{"", "n", "no", "yess", "1"} {
		if isYes(answer) {
			t.Errorf("isYes(%q) = true, want false", answer)
		}
	}
	line, err := readAnswer(strings.NewReader(" yes \n"))
	if err != nil {
		t.Fatalf("readAnswer: %v", err)
	}
	if !isYes(line) {
		t.Errorf("isYes(readAnswer(%q)) = false, want true", " yes \n")
	}
}

func runBinaryDeletion(t *testing.T, binary, exe string) (removed bool, output string) {
	t.Helper()
	root := t.TempDir()
	full := filepath.Join(root, binary)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return binary, true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/etc/systemd/system/peers.service", Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 0, nil },
		removeFile: func(path string) error {
			removed = true
			return os.Remove(path)
		},
		executable:   func() (string, error) { return filepath.Join(root, exe), nil },
		evalSymlinks: func(path string) (string, error) { return path, nil },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	return removed, stdout.String()
}

// TestUninstallKeepsABinaryThatIsNotPeers checks that a binary that is not this
// peers binary is kept and reported.
func TestUninstallKeepsABinaryThatIsNotPeers(t *testing.T) {
	cases := []struct {
		name   string
		binary string
		exe    string
		script string
	}{
		{name: "shell", binary: "/bin/sh", exe: "/usr/local/bin/peers"},
		{name: "env", binary: "/usr/bin/env", exe: "/usr/local/bin/peers"},
		{
			name:   "same name different inode",
			binary: "/opt/check/peers",
			exe:    "/opt/other/peers",
			script: "#!/bin/sh\necho ran > \"$0.ran\"\necho peers fake-version\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.script != "" {
				removed, output, marker := runBinaryDeletionWithScript(t, tc.binary, tc.exe, tc.script)
				if removed {
					t.Errorf("removed %s, which is not this peers binary\n%s", tc.binary, output)
				}
				if _, err := os.Stat(marker); !os.IsNotExist(err) {
					t.Errorf("executed %s; a binary of another inode must not be run: %v", tc.binary, err)
				}
				if !strings.Contains(output, "kept the binary "+tc.binary) {
					t.Errorf("output does not say the binary was kept:\n%s", output)
				}
				if !strings.Contains(output, "remove it manually with: rm "+tc.binary) {
					t.Errorf("output does not give the manual removal command:\n%s", output)
				}
				return
			}
			removed, output := runBinaryDeletion(t, tc.binary, tc.exe)
			if removed {
				t.Errorf("removed %s, which is not this peers binary\n%s", tc.binary, output)
			}
			if !strings.Contains(output, "kept the binary "+tc.binary) {
				t.Errorf("output does not say the binary was kept:\n%s", output)
			}
		})
	}
}

func runBinaryDeletionWithScript(t *testing.T, binary, exe, script string) (removed bool, output, marker string) {
	t.Helper()
	root := t.TempDir()
	marker = filepath.Join(root, binary+".ran")
	for path, content := range map[string]string{binary: script, exe: "other"} {
		full := filepath.Join(root, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return binary, true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/etc/systemd/system/peers.service", Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 0, nil },
		removeFile: func(path string) error {
			removed = true
			return os.Remove(path)
		},
		executable:   func() (string, error) { return filepath.Join(root, exe), nil },
		evalSymlinks: func(path string) (string, error) { return path, nil },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	return removed, stdout.String(), marker
}

// TestUninstallRemovesTheServiceBinary checks that the service binary is
// removed.
func TestUninstallRemovesTheServiceBinary(t *testing.T) {
	root := t.TempDir()
	binary := "/usr/local/bin/peers"
	full := filepath.Join(root, binary)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	removed := false
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return binary, true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{UnitPath: "/etc/systemd/system/peers.service", Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 0, nil },
		removeFile: func(path string) error {
			removed = true
			return os.Remove(path)
		},
		executable:   func() (string, error) { return full, nil },
		evalSymlinks: func(path string) (string, error) { return path, nil },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
	}
	if !removed {
		t.Errorf("the service binary was not removed:\n%s", stdout)
	}
	if _, err := os.Stat(full); !os.IsNotExist(err) {
		t.Errorf("binary still exists: %v", err)
	}
}

func writeUnderRoot(t *testing.T, root, path string) {
	t.Helper()
	writeUnderRootWith(t, root, path, "content\n")
}

func writeUnderRootWith(t *testing.T, root, path, content string) {
	t.Helper()
	full := filepath.Join(root, path)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(full), err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", full, err)
	}
}

func completionMarker(path string) string {
	switch {
	case strings.HasSuffix(path, "_peers"):
		return "#compdef peers\n# zsh completion for peers\n"
	case strings.HasSuffix(path, ".fish"):
		return "# fish completion for peers\n"
	default:
		return "# bash completion V2 for peers\n"
	}
}

// TestUninstallWithoutTerminalNeedsYes checks that a data-removing uninstall
// without a terminal fails and names --yes.
func TestUninstallWithoutTerminalNeedsYes(t *testing.T) {
	cases := []struct {
		name   string
		system bool
		euid   int
		args   []string
	}{
		{"root system installation", true, 0, []string{"uninstall"}},
		{"account user installation", false, 1000, []string{"uninstall"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			rec := &uninstallRecorder{}
			withUninstallSeams(t, uninstallSeams{
				options: func(level service.Level) (service.Options, error) {
					return uninstallOptions(root, level, tc.euid), nil
				},
				installed: func(opts service.Options) (bool, error) { return opts.Level == levelForTest(tc.system), nil },
				serviceBinary: func(service.Options) (string, bool, error) {
					return "/usr/local/bin/peers", true, nil
				},
				uninstallSvc: func(service.Options) (service.Result, error) {
					rec.steps = append(rec.steps, "service")
					return service.Result{}, nil
				},
				removeMCP: func(string, []string) (string, error) {
					rec.steps = append(rec.steps, "mcp")
					return "removed", nil
				},
				mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
				removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
				purgeData: func(service.Options) ([]string, error) {
					rec.steps = append(rec.steps, "purge")
					return nil, nil
				},
				otherAccounts:   func(service.Options) ([]string, error) { return nil, nil },
				getenv:          func(string) string { return "" },
				systemInstalled: func(service.Options) bool { return false },
			})

			a, stdout, stderr, _ := newDispatchApp("dev")
			a.deps.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), tc.args); got != exitFailure {
				t.Fatalf("run(%q) = %d, want %d (stdout %q, stderr %q)", tc.args, got, exitFailure, stdout, stderr)
			}
			if !strings.Contains(stderr.String(), "--yes") {
				t.Errorf("stderr = %q, want it to name --yes", stderr)
			}
			if len(rec.steps) != 0 {
				t.Errorf("steps = %q, want nothing removed without an answer", rec.steps)
			}
		})
	}
}

// TestUninstallPurgeWithoutTerminalNeedsYes checks that --purge still needs
// --yes when there is no terminal.
func TestUninstallPurgeWithoutTerminalNeedsYes(t *testing.T) {
	cases := []struct {
		name   string
		system bool
		euid   int
	}{
		{"root system installation", true, 0},
		{"account user installation", false, 1000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			rec := &uninstallRecorder{}
			withUninstallSeams(t, uninstallSeams{
				options: func(level service.Level) (service.Options, error) {
					return uninstallOptions(root, level, tc.euid), nil
				},
				installed: func(opts service.Options) (bool, error) { return opts.Level == levelForTest(tc.system), nil },
				serviceBinary: func(service.Options) (string, bool, error) {
					return "/usr/local/bin/peers", true, nil
				},
				uninstallSvc: func(service.Options) (service.Result, error) {
					rec.steps = append(rec.steps, "service")
					return service.Result{}, nil
				},
				removeMCP: func(string, []string) (string, error) {
					rec.steps = append(rec.steps, "mcp")
					return "removed", nil
				},
				mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
				removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
				purgeData: func(service.Options) ([]string, error) {
					rec.steps = append(rec.steps, "purge")
					return nil, nil
				},
				otherAccounts:   func(service.Options) ([]string, error) { return nil, nil },
				getenv:          func(string) string { return "" },
				systemInstalled: func(service.Options) bool { return false },
			})

			a, stdout, stderr, _ := newDispatchApp("dev")
			a.deps.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"uninstall", "--purge"}); got != exitFailure {
				t.Fatalf("run(uninstall --purge) = %d, want %d (stdout %q, stderr %q)", got, exitFailure, stdout, stderr)
			}
			if !strings.Contains(stderr.String(), "--yes") {
				t.Errorf("stderr = %q, want it to name --yes", stderr)
			}
			if len(rec.steps) != 0 {
				t.Errorf("steps = %q, want nothing removed without --yes", rec.steps)
			}
		})
	}
}

// TestUninstallAnswersYesToTheDataQuestion checks that the question goes to
// standard error and an answer of y deletes the data.
func TestUninstallAnswersYesToTheDataQuestion(t *testing.T) {
	root := t.TempDir()
	purged := false
	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelUser, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/home/alice/bin/peers", true, nil
		},
		uninstallSvc:  func(service.Options) (service.Result, error) { return service.Result{}, nil },
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData: func(service.Options) ([]string, error) {
			purged = true
			return nil, nil
		},
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 1000, nil },
		removeFile:    func(string) error { return nil },
		executable:    func() (string, error) { return "/home/alice/bin/peers", nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool {
			return false
		},
	})

	a, _, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	withTerminalAnswer(t, a, "y\n")
	if got := a.run(context.Background(), []string{"uninstall"}); got != exitOK {
		t.Fatalf("run(uninstall) = %d, want %d (stderr %q)", got, exitOK, stderr)
	}
	if !strings.Contains(stderr.String(), accountDataPromptLiteral) {
		t.Errorf("stderr = %q, want the data question", stderr)
	}
	if !purged {
		t.Error("PurgeData was not called after answering y")
	}
}

// TestUninstallRemovesCompletionsAndManPages checks that the installation's
// completion files and man pages are removed and foreign ones kept.
func TestUninstallRemovesCompletionsAndManPages(t *testing.T) {
	t.Run("system installation", func(t *testing.T) {
		root := t.TempDir()
		installed := []string{
			"/usr/local/share/bash-completion/completions/peers",
			"/usr/local/share/zsh/site-functions/_peers",
			"/usr/local/share/fish/vendor_completions.d/peers.fish",
			"/usr/local/share/man/man1/peers.1",
			"/usr/local/share/man/man1/peers-update.1",
		}
		for _, path := range installed {
			if strings.Contains(path, "completion") || strings.HasSuffix(path, "_peers") || strings.HasSuffix(path, ".fish") {
				writeUnderRootWith(t, root, path, completionMarker(path))
				continue
			}
			writeUnderRoot(t, root, path)
		}
		unrelated := []string{
			"/usr/local/share/man/man1/other.1",
			"/usr/local/share/man/man1/peerstat.1",
		}
		for _, path := range unrelated {
			writeUnderRoot(t, root, path)
		}

		withUninstallSeams(t, uninstallSeams{
			options: func(level service.Level) (service.Options, error) {
				return uninstallOptions(root, level, 0), nil
			},
			installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
			serviceBinary: func(service.Options) (string, bool, error) {
				return "/usr/local/bin/peers", true, nil
			},
			uninstallSvc:  func(service.Options) (service.Result, error) { return service.Result{}, nil },
			removeMCP:     func(string, []string) (string, error) { return "removed", nil },
			mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
			removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
			purgeData:     func(service.Options) ([]string, error) { return nil, nil },
			otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
			getenv:        func(string) string { return "" },
		})

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 0 }
		if got := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitOK {
			t.Fatalf("run(uninstall --purge) = %d, want %d (stderr %q)", got, exitOK, stderr)
		}
		for _, path := range installed {
			if _, err := os.Stat(filepath.Join(root, path)); !os.IsNotExist(err) {
				t.Errorf("%s still exists: %v", path, err)
			}
			if !strings.Contains(stdout.String(), "removed "+filepath.Join(root, path)) {
				t.Errorf("stdout does not report removing %s:\n%s", path, stdout)
			}
		}
		for _, path := range unrelated {
			if _, err := os.Stat(filepath.Join(root, path)); err != nil {
				t.Errorf("removed an unrelated man page %s: %v", path, err)
			}
		}
	})

	t.Run("user installation", func(t *testing.T) {
		root := t.TempDir()
		installed := []string{
			"/home/alice/.local/share/bash-completion/completions/peers",
			"/home/alice/.config/fish/completions/peers.fish",
		}
		for _, path := range installed {
			writeUnderRootWith(t, root, path, completionMarker(path))
		}
		untouched := "/home/alice/.local/share/zsh/site-functions/_peers"
		writeUnderRoot(t, root, untouched)

		withUninstallSeams(t, uninstallSeams{
			options: func(level service.Level) (service.Options, error) {
				return uninstallOptions(root, level, 1000), nil
			},
			installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelUser, nil },
			serviceBinary: func(service.Options) (string, bool, error) {
				return "/home/alice/bin/peers", true, nil
			},
			uninstallSvc:  func(service.Options) (service.Result, error) { return service.Result{}, nil },
			removeMCP:     func(string, []string) (string, error) { return "removed", nil },
			mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
			removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
			purgeData:     func(service.Options) ([]string, error) { return nil, nil },
			otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
			systemInstalled: func(service.Options) bool {
				return false
			},
		})

		a, _, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
			t.Fatalf("run(uninstall --yes) = %d, want %d (stderr %q)", got, exitOK, stderr)
		}
		for _, path := range installed {
			if _, err := os.Stat(filepath.Join(root, path)); !os.IsNotExist(err) {
				t.Errorf("%s still exists: %v", path, err)
			}
		}
		if _, err := os.Stat(filepath.Join(root, untouched)); err != nil {
			t.Errorf("removed the user zsh completion: %v", err)
		}
	})
}

// TestUninstallKeepsForeignFilesAtInstallationPaths checks that a file without
// cobra's marker and a directory at an installation path are kept and reported.
func TestUninstallKeepsForeignFilesAtInstallationPaths(t *testing.T) {
	root := t.TempDir()
	foreign := "/usr/local/share/bash-completion/completions/peers"
	writeUnderRoot(t, root, foreign)
	directory := "/usr/local/share/man/man1/peers-extra.1"
	if err := os.MkdirAll(filepath.Join(root, directory), 0o755); err != nil {
		t.Fatal(err)
	}

	withUninstallSeams(t, uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/usr/local/bin/peers", true, nil
		},
		uninstallSvc:  func(service.Options) (service.Result, error) { return service.Result{}, nil },
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --purge --yes) = %d, want %d (stderr %q)", got, exitOK, stderr)
	}
	if _, err := os.Stat(filepath.Join(root, foreign)); err != nil {
		t.Errorf("removed a completion file that was not written by peers: %v", err)
	}
	if !strings.Contains(stdout.String(), "kept "+filepath.Join(root, foreign)+": it was not written by peers") {
		t.Errorf("stdout does not report keeping the foreign completion file:\n%s", stdout)
	}
	if _, err := os.Stat(filepath.Join(root, directory)); err != nil {
		t.Errorf("removed a directory named like a man page: %v", err)
	}
	if !strings.Contains(stdout.String(), "kept "+filepath.Join(root, directory)+": it is a directory") {
		t.Errorf("stdout does not report keeping the directory:\n%s", stdout)
	}
}

// lineReader returns one line per Read, so a second confirmation does not lose
// the answer the first one buffered.
type lineReader struct{ lines []string }

func (r *lineReader) Read(p []byte) (int, error) {
	if len(r.lines) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.lines[0])
	if n < len(r.lines[0]) {
		r.lines[0] = r.lines[0][n:]
		return n, nil
	}
	r.lines = r.lines[1:]
	return n, nil
}

func withTerminalLines(t *testing.T, a *app, lines ...string) {
	t.Helper()
	previous := isTerminal
	isTerminal = func(io.Reader) bool { return true }
	t.Cleanup(func() { isTerminal = previous })
	a.stdin = &lineReader{lines: lines}
}

// accountDataOnlySeams builds an account's seams when no user-level
// installation exists.
func accountDataOnlySeams(root string, systemInstalled bool, rec *uninstallRecorder,
	purge func(service.Options) ([]string, error),
	sudo func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error,
) uninstallSeams {
	if sudo == nil {
		sudo = func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error { return nil }
	}
	return uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) {
			return opts.Level == service.LevelSystem && systemInstalled, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			rec.steps = append(rec.steps, "service")
			return service.Result{}, nil
		},
		removeMCP: func(string, []string) (string, error) {
			rec.steps = append(rec.steps, "mcp")
			return "removed", nil
		},
		mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "runtime")
			return nil, nil
		},
		purgeData:     purge,
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 1000, nil },
		removeFile: func(string) error {
			rec.steps = append(rec.steps, "binary")
			return nil
		},
		executable:      func() (string, error) { return "/home/alice/downloads/peers", nil },
		evalSymlinks:    func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool { return systemInstalled },
		sudo:            sudo,
	}
}

// TestUninstallAccountPurgeConfirmation checks the question asked before an
// account with a user-level installation removes its data with --purge.
func TestUninstallAccountPurgeConfirmation(t *testing.T) {
	newSeams := func(root string, rec *uninstallRecorder, purge func(service.Options) ([]string, error)) uninstallSeams {
		return uninstallSeams{
			options: func(level service.Level) (service.Options, error) {
				return uninstallOptions(root, level, 1000), nil
			},
			installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelUser, nil },
			serviceBinary: func(service.Options) (string, bool, error) {
				return "/home/alice/bin/peers", true, nil
			},
			uninstallSvc: func(opts service.Options) (service.Result, error) {
				if opts.Kind == service.KindRelay {
					return service.Result{}, nil
				}
				rec.steps = append(rec.steps, "service")
				return service.Result{}, nil
			},
			removeMCP: func(string, []string) (string, error) {
				rec.steps = append(rec.steps, "mcp")
				return "removed", nil
			},
			mcpLookup: func(string) mcpRegistration { return mcpRegistration{} },
			removeRuntime: func(service.Options) ([]string, error) {
				rec.steps = append(rec.steps, "runtime")
				return nil, nil
			},
			purgeData: purge,
			otherAccounts: func(service.Options) ([]string, error) {
				rec.steps = append(rec.steps, "others")
				return nil, nil
			},
			fileOwner:    func(string) (uint32, error) { return 1000, nil },
			removeFile:   func(string) error { rec.steps = append(rec.steps, "binary"); return nil },
			executable:   func() (string, error) { return filepath.Join(root, "/home/alice/bin/peers"), nil },
			evalSymlinks: func(path string) (string, error) { return path, nil },
			systemInstalled: func(service.Options) bool {
				return false
			},
		}
	}

	t.Run("answer y runs the uninstall with the purge", func(t *testing.T) {
		root := t.TempDir()
		writeUnderRoot(t, root, "/home/alice/bin/peers")
		rec := &uninstallRecorder{}
		var purgeOpts service.Options
		s := newSeams(root, rec, func(opts service.Options) ([]string, error) {
			purgeOpts = opts
			rec.steps = append(rec.steps, "purge")
			return []string{"/home/alice/.peers"}, nil
		})
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		withTerminalAnswer(t, a, "y\n")
		if got := a.run(context.Background(), []string{"uninstall", "--purge"}); got != exitOK {
			t.Fatalf("run(uninstall --purge) = %d, want %d (stdout %q, stderr %q)", got, exitOK, stdout, stderr)
		}
		if want := purgePromptLiteral; stderr.String() != want {
			t.Errorf("stderr = %q, want the purge question %q", stderr, want)
		}
		if want := []string{"service", "mcp", "runtime", "purge", "binary"}; !slices.Equal(rec.steps, want) {
			t.Errorf("steps = %q, want %q", rec.steps, want)
		}
		if purgeOpts.Level != service.LevelUser {
			t.Errorf("PurgeData level = %v, want the user level", purgeOpts.Level)
		}
		if !strings.Contains(stdout.String(), "Removing the user-level installation.") {
			t.Errorf("stdout = %q, want the first line", stdout)
		}
	})

	t.Run("any other answer removes nothing", func(t *testing.T) {
		root := t.TempDir()
		writeUnderRoot(t, root, "/home/alice/bin/peers")
		rec := &uninstallRecorder{}
		s := newSeams(root, rec, func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			return nil, nil
		})
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		withTerminalAnswer(t, a, "\n")
		if got := a.run(context.Background(), []string{"uninstall", "--purge"}); got != exitOK {
			t.Fatalf("run(uninstall --purge) = %d, want %d", got, exitOK)
		}
		if want := purgePromptLiteral; stderr.String() != want {
			t.Errorf("stderr = %q, want the purge question %q", stderr, want)
		}
		if got, want := stdout.String(), "Nothing was removed.\n"; got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
		if len(rec.steps) != 0 {
			t.Errorf("steps = %q, want nothing removed after a refusal", rec.steps)
		}
		if strings.Contains(stdout.String(), "Removing the") {
			t.Errorf("stdout = %q, want no first line for a refused uninstall", stdout)
		}
	})

	t.Run("the data question names the chat sessions", func(t *testing.T) {
		for _, answer := range []string{"\n", "y\n"} {
			t.Run(strings.TrimSpace(answer), func(t *testing.T) {
				root := t.TempDir()
				writeUnderRoot(t, root, "/home/alice/bin/peers")
				rec := &uninstallRecorder{}
				purged := false
				s := newSeams(root, rec, func(service.Options) ([]string, error) {
					purged = true
					return nil, nil
				})
				withUninstallSeams(t, s)

				a, _, stderr, _ := newDispatchApp("dev")
				a.deps.euid = func() int { return 1000 }
				withTerminalAnswer(t, a, answer)
				if got := a.run(context.Background(), []string{"uninstall"}); got != exitOK {
					t.Fatalf("run(uninstall) = %d, want %d", got, exitOK)
				}
				want := accountDataPromptLiteral
				if stderr.String() != want {
					t.Errorf("stderr = %q, want the account data question %q", stderr, want)
				}
				if strings.Contains(stderr.String(), rootDataPromptLiteral) {
					t.Errorf("stderr = %q, want no root data question", stderr)
				}
				if wantPurge := isYes(strings.TrimSpace(answer)); purged != wantPurge {
					t.Errorf("purged = %v, want %v for answer %q", purged, wantPurge, answer)
				}
			})
		}
	})
}

// TestUninstallDataOnlyPurgeWithSystemInstallation checks that an account with
// no user-level installation purges its data before the sudo rerun.
func TestUninstallDataOnlyPurgeWithSystemInstallation(t *testing.T) {
	newCase := func(t *testing.T, purgeErr error) (string, *uninstallRecorder, *service.Options, func(service.Options) ([]string, error)) {
		t.Helper()
		root := t.TempDir()
		writeUnderRoot(t, root, "/home/alice/.peers/chat/index.lock")
		rec := &uninstallRecorder{}
		got := new(service.Options)
		purge := func(opts service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			*got = opts
			_ = os.RemoveAll(filepath.Join(root, opts.Home, ".peers"))
			return []string{filepath.Join(opts.Home, ".peers")}, purgeErr
		}
		return root, rec, got, purge
	}

	t.Run("--yes purges before the sudo rerun", func(t *testing.T) {
		root, rec, got, purge := newCase(t, nil)
		var sudoArgs []string
		s := accountDataOnlySeams(root, true, rec, purge,
			func(_ context.Context, _ string, args []string, _ io.Reader, _, _ io.Writer) error {
				rec.steps = append(rec.steps, "sudo")
				sudoArgs = args
				return nil
			})
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		if gotCode := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); gotCode != exitOK {
			t.Fatalf("run(uninstall --purge --yes) = %d, want %d (stderr %q)", gotCode, exitOK, stderr)
		}
		if got.Level != service.LevelUser {
			t.Errorf("PurgeData level = %v, want the user level", got.Level)
		}
		if got.Home != "/home/alice" {
			t.Errorf("PurgeData home = %q, want /home/alice", got.Home)
		}
		if want := []string{"purge", "sudo"}; !slices.Equal(rec.steps, want) {
			t.Errorf("steps = %q, want %q", rec.steps, want)
		}
		if want := []string{"uninstall", "--purge", "--yes"}; !slices.Equal(sudoArgs, want) {
			t.Errorf("sudo args = %q, want %q", sudoArgs, want)
		}
		if !strings.Contains(stdout.String(), "removed /home/alice/.peers") {
			t.Errorf("stdout = %q, want the removed path", stdout)
		}
		if strings.Contains(stdout.String(), "Removing the") {
			t.Errorf("stdout = %q, want no first line for a data-only purge", stdout)
		}
		if strings.Contains(stdout.String(), "peers is not installed") {
			t.Errorf("stdout = %q, want no not-installed notice", stdout)
		}
		if _, err := os.Stat(filepath.Join(root, "/home/alice/.peers")); !os.IsNotExist(err) {
			t.Errorf("data directory still exists: %v", err)
		}
	})

	t.Run("a terminal asks the data question before the sudo question", func(t *testing.T) {
		root, rec, _, purge := newCase(t, nil)
		var sudoArgs []string
		s := accountDataOnlySeams(root, true, rec, purge,
			func(_ context.Context, _ string, args []string, _ io.Reader, _, _ io.Writer) error {
				rec.steps = append(rec.steps, "sudo")
				sudoArgs = args
				return nil
			})
		withUninstallSeams(t, s)

		a, _, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		withTerminalLines(t, a, "y\n", "y\n")
		if gotCode := a.run(context.Background(), []string{"uninstall", "--purge"}); gotCode != exitOK {
			t.Fatalf("run(uninstall --purge) = %d, want %d (stderr %q)", gotCode, exitOK, stderr)
		}
		if want := purgePromptLiteral + uninstallSystemPrompt; stderr.String() != want {
			t.Errorf("stderr = %q, want the data question before the sudo question %q", stderr, want)
		}
		if want := []string{"purge", "sudo"}; !slices.Equal(rec.steps, want) {
			t.Errorf("steps = %q, want %q", rec.steps, want)
		}
		if want := []string{"uninstall", "--purge"}; !slices.Equal(sudoArgs, want) {
			t.Errorf("sudo args = %q, want %q", sudoArgs, want)
		}
	})

	t.Run("a refused data question asks no sudo question", func(t *testing.T) {
		root, rec, _, purge := newCase(t, nil)
		s := accountDataOnlySeams(root, true, rec, purge,
			func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error {
				t.Fatal("sudo ran after the data question was declined")
				return nil
			})
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		withTerminalAnswer(t, a, "\n")
		if gotCode := a.run(context.Background(), []string{"uninstall", "--purge"}); gotCode != exitOK {
			t.Fatalf("run(uninstall --purge) = %d, want %d", gotCode, exitOK)
		}
		if got, want := stdout.String(), "Nothing was removed.\n"; got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
		if len(rec.steps) != 0 {
			t.Errorf("steps = %q, want nothing", rec.steps)
		}
		if strings.Contains(stderr.String(), uninstallSystemPrompt) {
			t.Errorf("stderr = %q, want no sudo question", stderr)
		}
	})

	t.Run("a purge failure stops before the sudo rerun", func(t *testing.T) {
		root, rec, _, purge := newCase(t, errors.New("disk on fire"))
		s := accountDataOnlySeams(root, true, rec, purge,
			func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error {
				t.Fatal("sudo ran after the purge failed")
				return nil
			})
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		if gotCode := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); gotCode != exitFailure {
			t.Fatalf("run(uninstall --purge --yes) = %d, want %d", gotCode, exitFailure)
		}
		if !strings.Contains(stderr.String(), "cannot remove the data") {
			t.Errorf("stderr = %q, want the purge failure named", stderr)
		}
		if !slices.Equal(rec.steps, []string{"purge"}) {
			t.Errorf("steps = %q, want only the purge", rec.steps)
		}
		if !strings.Contains(stdout.String(), "removed /home/alice/.peers") {
			t.Errorf("stdout = %q, want the paths removed before the failure", stdout)
		}
	})
}

// TestUninstallDataOnlyPurgeWithoutSystemInstallation checks that an account
// with neither installation can purge its data.
func TestUninstallDataOnlyPurgeWithoutSystemInstallation(t *testing.T) {
	root := t.TempDir()
	writeUnderRoot(t, root, "/home/alice/.peers/chat/index.lock")

	t.Run("--yes purges", func(t *testing.T) {
		rec := &uninstallRecorder{}
		var got service.Options
		s := accountDataOnlySeams(root, false, rec, func(opts service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			got = opts
			return []string{filepath.Join(opts.Home, ".peers")}, nil
		}, func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error {
			t.Fatal("sudo ran without a system installation")
			return nil
		})
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		if gotCode := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); gotCode != exitOK {
			t.Fatalf("run(uninstall --purge --yes) = %d, want %d (stderr %q)", gotCode, exitOK, stderr)
		}
		if got.Level != service.LevelUser {
			t.Errorf("PurgeData level = %v, want the user level", got.Level)
		}
		if !slices.Equal(rec.steps, []string{"purge"}) {
			t.Errorf("steps = %q, want only the purge", rec.steps)
		}
		if strings.Contains(stdout.String(), "Removing the") {
			t.Errorf("stdout = %q, want no first line", stdout)
		}
		if strings.Contains(stdout.String(), "peers is not installed") {
			t.Errorf("stdout = %q, want no not-installed notice", stdout)
		}
	})

	t.Run("a data directory holding only the configuration still purges", func(t *testing.T) {
		root := t.TempDir()
		writeUnderRoot(t, root, "/home/alice/.peers/config.yaml")
		rec := &uninstallRecorder{}
		var got service.Options
		s := accountDataOnlySeams(root, false, rec, func(opts service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			got = opts
			return []string{filepath.Join(opts.Home, ".peers")}, nil
		}, func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) error {
			t.Fatal("sudo ran without a system installation")
			return nil
		})
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		if code := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); code != exitOK {
			t.Fatalf("run(uninstall --purge --yes) = %d, want %d (stderr %q)", code, exitOK, stderr)
		}
		if !slices.Equal(rec.steps, []string{"purge"}) {
			t.Errorf("steps = %q, want only the purge", rec.steps)
		}
		if got.Level != service.LevelUser {
			t.Errorf("PurgeData level = %v, want the user level", got.Level)
		}
		if strings.Contains(stdout.String(), "peers is not installed") {
			t.Errorf("stdout = %q, want no not-installed notice", stdout)
		}
	})

	t.Run("a terminal asks and purges on y", func(t *testing.T) {
		rec := &uninstallRecorder{}
		var got service.Options
		s := accountDataOnlySeams(root, false, rec, func(opts service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			got = opts
			return nil, nil
		}, nil)
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		withTerminalAnswer(t, a, "y\n")
		if gotCode := a.run(context.Background(), []string{"uninstall", "--purge"}); gotCode != exitOK {
			t.Fatalf("run(uninstall --purge) = %d, want %d (stderr %q)", gotCode, exitOK, stderr)
		}
		if want := purgePromptLiteral; stderr.String() != want {
			t.Errorf("stderr = %q, want the purge question %q", stderr, want)
		}
		if !slices.Equal(rec.steps, []string{"purge"}) {
			t.Errorf("steps = %q, want only the purge", rec.steps)
		}
		if got.Level != service.LevelUser {
			t.Errorf("PurgeData level = %v, want the user level", got.Level)
		}
		if strings.Contains(stdout.String(), "peers is not installed") {
			t.Errorf("stdout = %q, want no not-installed notice", stdout)
		}
	})

	t.Run("a refused question removes nothing", func(t *testing.T) {
		rec := &uninstallRecorder{}
		s := accountDataOnlySeams(root, false, rec, func(service.Options) ([]string, error) {
			rec.steps = append(rec.steps, "purge")
			return nil, nil
		}, nil)
		withUninstallSeams(t, s)

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 1000 }
		withTerminalAnswer(t, a, "\n")
		if gotCode := a.run(context.Background(), []string{"uninstall", "--purge"}); gotCode != exitOK {
			t.Fatalf("run(uninstall --purge) = %d, want %d", gotCode, exitOK)
		}
		if got, want := stdout.String(), "Nothing was removed.\n"; got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
		if want := purgePromptLiteral; stderr.String() != want {
			t.Errorf("stderr = %q, want the purge question %q", stderr, want)
		}
		if len(rec.steps) != 0 {
			t.Errorf("steps = %q, want nothing", rec.steps)
		}
	})
}

// TestUninstallWithoutPurgeOrDataReportsNotInstalled checks that a command
// without --purge, or without a data directory, reports nothing installed and
// calls no purge.
func TestUninstallWithoutPurgeOrDataReportsNotInstalled(t *testing.T) {
	cases := []struct {
		name string
		data bool
		args []string
	}{
		{"no data directory with --purge", false, []string{"uninstall", "--purge", "--yes"}},
		{"data directory without --purge", true, []string{"uninstall", "--yes"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if tc.data {
				writeUnderRoot(t, root, "/home/alice/.peers/chat/index.lock")
			}
			rec := &uninstallRecorder{}
			s := accountDataOnlySeams(root, false, rec, func(service.Options) ([]string, error) {
				rec.steps = append(rec.steps, "purge")
				return nil, nil
			}, nil)
			withUninstallSeams(t, s)

			a, stdout, stderr, _ := newDispatchApp("dev")
			a.deps.euid = func() int { return 1000 }
			if got := a.run(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitOK)
			}
			if !strings.Contains(stdout.String(), "peers is not installed") {
				t.Errorf("stdout = %q, want the not-installed notice", stdout)
			}
			if len(rec.steps) != 0 {
				t.Errorf("steps = %q, want no purge", rec.steps)
			}
			if strings.Contains(stderr.String(), purgePromptLiteral) {
				t.Errorf("stderr = %q, want no purge question", stderr)
			}
		})
	}
}

// TestUninstallPrintsTheRemovedLink checks that a symlinked data directory that
// the purge removes as a link is reported with the target it keeps.
func TestUninstallPrintsTheRemovedLink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "/srv/data/.peers")
	writeUnderRoot(t, root, "/srv/data/.peers/config.yaml")
	link := filepath.Join(root, "/home/alice/.peers")
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	rec := &uninstallRecorder{}
	withUninstallSeams(t, accountDataOnlySeams(root, false, rec, service.PurgeData, nil))

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --purge --yes) = %d, want %d (stderr %q)", got, exitOK, stderr)
	}
	want := "removed the link /home/alice/.peers (its target " + target + " is kept)"
	if !strings.Contains(stdout.String(), want) {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
	if _, err := os.Stat(filepath.Join(target, "config.yaml")); err != nil {
		t.Errorf("the link target was changed: %v", err)
	}
}

// TestUninstallRootKeepsAccountData checks that a root uninstall asks only the
// root question and never reads or removes an account's data directory.
func TestUninstallRootKeepsAccountData(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{"/home/alice/.peers/chat/a/session.json", "/root/.peers/chat/b/session.json"} {
		writeUnderRoot(t, root, dir)
	}

	seams := func(purge func(service.Options) ([]string, error)) uninstallSeams {
		return uninstallSeams{
			options: func(level service.Level) (service.Options, error) {
				return uninstallOptions(root, level, 0), nil
			},
			installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
			serviceBinary: func(service.Options) (string, bool, error) {
				return "/usr/local/bin/peers", true, nil
			},
			uninstallSvc:  func(service.Options) (service.Result, error) { return service.Result{}, nil },
			removeMCP:     func(string, []string) (string, error) { return "removed", nil },
			mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
			removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
			purgeData:     purge,
			otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
			getenv:        func(string) string { return "" },
			fileOwner:     func(string) (uint32, error) { return 0, nil },
			removeFile:    func(string) error { return nil },
			executable:    func() (string, error) { return "/usr/local/bin/peers", nil },
			evalSymlinks:  func(path string) (string, error) { return path, nil },
		}
	}

	assertSystemOnly := func(t *testing.T, calls []service.Options) {
		t.Helper()
		if len(calls) != 1 {
			t.Fatalf("PurgeData calls = %d, want exactly one", len(calls))
		}
		if calls[0].Level != service.LevelSystem {
			t.Errorf("PurgeData level = %v, want the system level", calls[0].Level)
		}
	}

	t.Run("without --purge asks the root question", func(t *testing.T) {
		var calls []service.Options
		withUninstallSeams(t, seams(func(opts service.Options) ([]string, error) {
			calls = append(calls, opts)
			return nil, nil
		}))

		a, stdout, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 0 }
		withTerminalAnswer(t, a, "\n")
		if got := a.run(context.Background(), []string{"uninstall"}); got != exitOK {
			t.Fatalf("run(uninstall) = %d, want %d (stderr %q)", got, exitOK, stderr)
		}
		if stderr.String() != rootDataPromptLiteral {
			t.Errorf("stderr = %q, want the root data question", stderr)
		}
		if strings.Contains(stderr.String(), accountDataPromptLiteral) {
			t.Errorf("stderr = %q, want no account data question", stderr)
		}
		if len(calls) != 0 {
			t.Errorf("PurgeData calls = %v, want none after a blank answer", calls)
		}
		if !strings.Contains(stdout.String(), "kept configuration, data and logs") {
			t.Errorf("stdout = %q, want the kept paths", stdout)
		}
	})

	t.Run("--purge asks nothing and leaves account data", func(t *testing.T) {
		var calls []service.Options
		withUninstallSeams(t, seams(func(opts service.Options) ([]string, error) {
			calls = append(calls, opts)
			return []string{"/etc/peers"}, nil
		}))

		a, _, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 0 }
		if code := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); code != exitOK {
			t.Fatalf("run(uninstall --purge --yes) = %d, want %d (stderr %q)", code, exitOK, stderr)
		}
		assertSystemOnly(t, calls)
		if stderr.Len() != 0 {
			t.Errorf("stderr = %q, want no question with --purge", stderr)
		}
		for _, path := range []string{"/home/alice/.peers/chat/a/session.json", "/root/.peers/chat/b/session.json"} {
			if _, err := os.Stat(filepath.Join(root, path)); err != nil {
				t.Errorf("account data %s changed: %v", path, err)
			}
		}
	})

	t.Run("a terminal --purge without --yes asks nothing", func(t *testing.T) {
		var calls []service.Options
		withUninstallSeams(t, seams(func(opts service.Options) ([]string, error) {
			calls = append(calls, opts)
			return []string{"/etc/peers"}, nil
		}))

		a, _, stderr, _ := newDispatchApp("dev")
		a.deps.euid = func() int { return 0 }
		withTerminalAnswer(t, a, "n\n")
		if code := a.run(context.Background(), []string{"uninstall", "--purge"}); code != exitOK {
			t.Fatalf("run(uninstall --purge) = %d, want %d (stderr %q)", code, exitOK, stderr)
		}
		assertSystemOnly(t, calls)
		if stderr.Len() != 0 {
			t.Errorf("stderr = %q, want no question with --purge on a terminal", stderr)
		}
		for _, path := range []string{"/home/alice/.peers/chat/a/session.json", "/root/.peers/chat/b/session.json"} {
			if _, err := os.Stat(filepath.Join(root, path)); err != nil {
				t.Errorf("account data %s changed: %v", path, err)
			}
		}
	})
}

// TestUninstallRelayOnly checks that a level with only a relay definition is
// uninstalled: the relay service is removed, the Broker reports nothing to
// remove, and the binary the relay definition starts is removed.
func TestUninstallRelayOnly(t *testing.T) {
	cases := []struct {
		name  string
		euid  int
		level service.Level
		home  string
	}{
		{"account at the user level", 1000, service.LevelUser, "/home/alice"},
		{"root at the system level", 0, service.LevelSystem, "/root"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			binary := "/usr/local/bin/peers"
			if tc.level == service.LevelUser {
				binary = "/home/alice/.local/bin/peers"
			}
			full := filepath.Join(root, binary)
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, []byte("binary"), 0o755); err != nil {
				t.Fatal(err)
			}

			var kinds []service.Kind
			var removed []string
			s := uninstallSeams{
				options: func(level service.Level) (service.Options, error) {
					opts := uninstallOptions(root, level, tc.euid)
					opts.Home = tc.home
					return opts, nil
				},
				installed: func(opts service.Options) (bool, error) {
					return opts.Level == tc.level, nil
				},
				serviceBinary: func(opts service.Options) (string, bool, error) {
					if opts.Kind == service.KindRelay {
						return binary, true, nil
					}
					return "", false, nil
				},
				uninstallSvc: func(opts service.Options) (service.Result, error) {
					kinds = append(kinds, opts.Kind)
					if opts.Kind == service.KindRelay {
						return service.Result{Removed: true}, nil
					}
					return service.Result{}, nil
				},
				removeMCP:     func(string, []string) (string, error) { return "removed", nil },
				mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
				removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
				purgeData:     func(service.Options) ([]string, error) { return nil, nil },
				otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
				getenv:        func(string) string { return "" },
				fileOwner:     func(string) (uint32, error) { return uint32(tc.euid), nil },
				removeFile: func(path string) error {
					removed = append(removed, path)
					return os.Remove(path)
				},
				executable:      func() (string, error) { return full, nil },
				evalSymlinks:    func(path string) (string, error) { return path, nil },
				systemInstalled: func(service.Options) bool { return false },
			}
			withUninstallSeams(t, s)

			a, stdout, stderr, _ := newDispatchApp("dev")
			a.deps.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
				t.Fatalf("run(uninstall --yes) = %d, want %d\nstdout: %s\nstderr: %s", got, exitOK, stdout, stderr)
			}
			if want := []service.Kind{service.KindRelay, service.KindBroker}; !slices.Equal(kinds, want) {
				t.Errorf("removal order = %v, want the relay before the Broker", kinds)
			}
			if want := []string{full}; !slices.Equal(removed, want) {
				t.Errorf("removed binaries = %q, want %q", removed, want)
			}
			out := stdout.String()
			relayLine := "Removed the " + tc.level.String() + "-level relay service (peers-relay.service)."
			brokerLine := "No Broker service is installed at the " + tc.level.String() + " level; nothing was removed."
			relayAt, brokerAt := strings.Index(out, relayLine), strings.Index(out, brokerLine)
			if relayAt < 0 || brokerAt < 0 {
				t.Errorf("stdout lacks the relay line (%q) or the Broker nothing line (%q):\n%s", relayLine, brokerLine, out)
			} else if relayAt > brokerAt {
				t.Errorf("the relay line does not come before the Broker line:\n%s", out)
			}
			if _, err := os.Stat(full); !os.IsNotExist(err) {
				t.Errorf("binary still exists: %v", err)
			}
		})
	}
}

// TestUninstallRemovesTheRelayBeforeTheBroker checks that both definitions are
// removed relay first, each with the shared removal line, and that the binary
// they share is removed once.
func TestUninstallRemovesTheRelayBeforeTheBroker(t *testing.T) {
	root := t.TempDir()
	binary := "/home/alice/.local/bin/peers"
	full := filepath.Join(root, binary)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	var kinds []service.Kind
	removed := 0
	s := uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed:     func(service.Options) (bool, error) { return true, nil },
		serviceBinary: func(service.Options) (string, bool, error) { return binary, true, nil },
		uninstallSvc: func(opts service.Options) (service.Result, error) {
			kinds = append(kinds, opts.Kind)
			return service.Result{Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 1000, nil },
		removeFile: func(path string) error {
			removed++
			return os.Remove(path)
		},
		executable:      func() (string, error) { return full, nil },
		evalSymlinks:    func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool { return false },
	}
	withUninstallSeams(t, s)

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if want := []service.Kind{service.KindRelay, service.KindBroker}; !slices.Equal(kinds, want) {
		t.Errorf("removal order = %v, want the relay before the Broker", kinds)
	}
	if removed != 1 {
		t.Errorf("binary removal calls = %d, want one for the shared binary", removed)
	}
	out := stdout.String()
	relayLine := "Removed the user-level relay service (peers-relay.service)."
	brokerLine := "Removed the user-level Broker service (peers.service)."
	relayAt, brokerAt := strings.Index(out, relayLine), strings.Index(out, brokerLine)
	if relayAt < 0 || brokerAt < 0 {
		t.Errorf("stdout lacks the relay line (%q) or the Broker line (%q):\n%s", relayLine, brokerLine, out)
	} else if relayAt > brokerAt {
		t.Errorf("the relay line does not come before the Broker line:\n%s", out)
	}
}

// TestUninstallARelayFailureStopsBeforeTheBroker checks that a failed relay
// removal ends the command before the Broker step.
func TestUninstallARelayFailureStopsBeforeTheBroker(t *testing.T) {
	root := t.TempDir()
	brokerCalls := 0
	s := uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed:     func(service.Options) (bool, error) { return true, nil },
		serviceBinary: func(service.Options) (string, bool, error) { return "/home/alice/bin/peers", true, nil },
		uninstallSvc: func(opts service.Options) (service.Result, error) {
			if opts.Kind == service.KindRelay {
				return service.Result{}, os.ErrPermission
			}
			brokerCalls++
			return service.Result{Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		executable:    func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool {
			return false
		},
	}
	withUninstallSeams(t, s)

	a, _, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitFailure {
		t.Fatalf("run(uninstall --yes) = %d, want %d", got, exitFailure)
	}
	if !strings.Contains(stderr.String(), "cannot stop and remove the relay service: permission denied") {
		t.Errorf("stderr = %q, want the failed relay step named", stderr)
	}
	if brokerCalls != 0 {
		t.Errorf("the Broker step ran %d times after the relay failed, want none", brokerCalls)
	}
}

// TestUninstallAccountOnlyASystemRelayRunsSudo checks that a system relay
// definition alone sends the account through the sudo flow.
func TestUninstallAccountOnlyASystemRelayRunsSudo(t *testing.T) {
	root := t.TempDir()
	writeUnderRoot(t, root, "/etc/systemd/system/peers-relay.service")
	var gotArgs []string
	s := uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			opts := uninstallOptions(root, level, 1000)
			opts.Run = func(string, ...string) ([]byte, error) { return nil, errors.New("no service manager") }
			return opts, nil
		},
		mcpLookup:  func(string) mcpRegistration { return mcpRegistration{} },
		executable: func() (string, error) { return "/usr/local/bin/peers", nil },
		sudo: func(_ context.Context, _ string, args []string, _ io.Reader, _, _ io.Writer) error {
			gotArgs = args
			return nil
		},
	}
	withUninstallSeams(t, s)

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d (stderr %q)", got, exitOK, stderr)
	}
	if want := []string{"uninstall", "--yes"}; !slices.Equal(gotArgs, want) {
		t.Errorf("sudo args = %q, want %q", gotArgs, want)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout)
	}
}

// TestUninstallTwoDefinitionsWithDifferentBinaries checks that both definition
// binaries are considered: the running one is removed and the other kept, and
// the MCP registration is checked against either.
func TestUninstallTwoDefinitionsWithDifferentBinaries(t *testing.T) {
	root := t.TempDir()
	brokerBinary := "/usr/local/bin/peers"
	relayBinary := "/opt/peers/bin/peers"
	brokerFull := filepath.Join(root, brokerBinary)
	relayFull := filepath.Join(root, relayBinary)
	for _, path := range []string{brokerFull, relayFull} {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("binary"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	var gotBinaries []string
	s := uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 0), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelSystem, nil },
		serviceBinary: func(opts service.Options) (string, bool, error) {
			if opts.Kind == service.KindRelay {
				return relayBinary, true, nil
			}
			return brokerBinary, true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{Removed: true}, nil
		},
		removeMCP: func(_ string, binaries []string) (string, error) {
			gotBinaries = binaries
			return "removed", nil
		},
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv: func(key string) string {
			if key == "SUDO_USER" {
				return "bob"
			}
			return ""
		},
		removeFile:   func(path string) error { return os.Remove(path) },
		executable:   func() (string, error) { return brokerFull, nil },
		evalSymlinks: func(path string) (string, error) { return path, nil },
	}
	withUninstallSeams(t, s)

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 0 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if want := []string{brokerBinary, relayBinary}; !slices.Equal(gotBinaries, want) {
		t.Errorf("MCP registration binaries = %q, want both %q", gotBinaries, want)
	}
	out := stdout.String()
	if !strings.Contains(out, "removed the binary "+brokerBinary) {
		t.Errorf("stdout does not report removing the running binary:\n%s", out)
	}
	if !strings.Contains(out, "kept the binary "+relayBinary+": it is not this peers binary") {
		t.Errorf("stdout does not report keeping the other definition's binary:\n%s", out)
	}
	if _, err := os.Stat(brokerFull); !os.IsNotExist(err) {
		t.Errorf("the running binary still exists: %v", err)
	}
	if _, err := os.Stat(relayFull); err != nil {
		t.Errorf("the kept binary was removed: %v", err)
	}
}

// TestUninstallRelayNothingToRemoveAndSecondRun checks the relay's
// nothing-to-remove line on a level with only a Broker definition, and that a
// second run reports no installation.
func TestUninstallRelayNothingToRemoveAndSecondRun(t *testing.T) {
	root := t.TempDir()
	exe := filepath.Join(root, "/home/alice/.local/bin/peers")
	installedNow := true
	var removeRelayCalls int
	s := uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) {
			if !installedNow {
				return false, nil
			}
			return opts.Level == service.LevelUser, nil
		},
		serviceBinary: func(opts service.Options) (string, bool, error) {
			if opts.Kind == service.KindRelay {
				removeRelayCalls++
				return "", false, nil
			}
			return "/home/alice/.local/bin/peers", true, nil
		},
		uninstallSvc: func(opts service.Options) (service.Result, error) {
			if opts.Kind == service.KindRelay {
				return service.Result{}, nil
			}
			return service.Result{Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData:     func(service.Options) ([]string, error) { return nil, nil },
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		removeFile:    func(string) error { return nil },
		executable:    func() (string, error) { return exe, nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool {
			return false
		},
	}
	withUninstallSeams(t, s)

	a, stdout, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --yes) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if !strings.Contains(stdout.String(), "No relay service is installed at the user level; nothing was removed.") {
		t.Errorf("stdout = %q, want the relay nothing-to-remove line", stdout)
	}
	if removeRelayCalls != 1 {
		t.Errorf("relay definition reads = %d, want one", removeRelayCalls)
	}

	installedNow = false
	stdout.Reset()
	if got := a.run(context.Background(), []string{"uninstall", "--yes"}); got != exitOK {
		t.Fatalf("second run(uninstall --yes) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if !strings.Contains(stdout.String(), "peers is not installed") {
		t.Errorf("second run stdout = %q, want no installation reported", stdout)
	}
}

// TestUninstallPurgeDataGetsTheLevelOptionsOnce checks that --purge calls
// PurgeData once with the level's options.
func TestUninstallPurgeDataGetsTheLevelOptionsOnce(t *testing.T) {
	root := t.TempDir()
	var (
		calls int
		got   service.Options
	)
	s := uninstallSeams{
		options: func(level service.Level) (service.Options, error) {
			return uninstallOptions(root, level, 1000), nil
		},
		installed: func(opts service.Options) (bool, error) { return opts.Level == service.LevelUser, nil },
		serviceBinary: func(service.Options) (string, bool, error) {
			return "/home/alice/.local/bin/peers", true, nil
		},
		uninstallSvc: func(service.Options) (service.Result, error) {
			return service.Result{Removed: true}, nil
		},
		removeMCP:     func(string, []string) (string, error) { return "removed", nil },
		mcpLookup:     func(string) mcpRegistration { return mcpRegistration{} },
		removeRuntime: func(service.Options) ([]string, error) { return nil, nil },
		purgeData: func(opts service.Options) ([]string, error) {
			calls++
			got = opts
			return []string{"/home/alice/.peers"}, nil
		},
		otherAccounts: func(service.Options) ([]string, error) { return nil, nil },
		getenv:        func(string) string { return "" },
		fileOwner:     func(string) (uint32, error) { return 1000, nil },
		removeFile:    func(string) error { return nil },
		executable:    func() (string, error) { return "/usr/local/bin/peers", nil },
		evalSymlinks:  func(path string) (string, error) { return path, nil },
		systemInstalled: func(service.Options) bool {
			return false
		},
	}
	withUninstallSeams(t, s)

	a, _, stderr, _ := newDispatchApp("dev")
	a.deps.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"uninstall", "--purge", "--yes"}); got != exitOK {
		t.Fatalf("run(uninstall --purge --yes) = %d, want %d (stderr %s)", got, exitOK, stderr)
	}
	if calls != 1 {
		t.Errorf("PurgeData calls = %d, want one", calls)
	}
	if got.Kind != service.KindBroker || got.Level != service.LevelUser {
		t.Errorf("PurgeData options Kind = %v, Level = %v, want the level's Broker options", got.Kind, got.Level)
	}
}

// TestInstalledAtLevelCountsEitherKind checks that a relay definition alone
// counts as an installation of the level.
func TestInstalledAtLevelCountsEitherKind(t *testing.T) {
	root := t.TempDir()
	writeUnderRoot(t, root, "/etc/systemd/system/peers-relay.service")
	opts := service.Options{
		Level: service.LevelSystem,
		GOOS:  "linux",
		Root:  root,
		Run:   func(string, ...string) ([]byte, error) { return nil, errors.New("no service manager") },
	}
	installed, err := installedAtLevel(opts)
	if err != nil {
		t.Fatalf("installedAtLevel: %v", err)
	}
	if !installed {
		t.Error("a relay unit file alone was not reported as installed")
	}
	if !systemInstallationPresent(opts) {
		t.Error("systemInstallationPresent did not count the relay unit file")
	}
	if err := os.Remove(filepath.Join(root, "/etc/systemd/system/peers-relay.service")); err != nil {
		t.Fatal(err)
	}
	if installed, err := installedAtLevel(opts); err != nil || installed {
		t.Errorf("installedAtLevel after removing the relay unit = %v, %v; want false, nil", installed, err)
	}
}
