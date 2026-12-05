package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/service"
)

func newBrokerCmdApp(stub *stubDeps) (*app, *bytes.Buffer, *bytes.Buffer) {
	stdout := new(bytes.Buffer)
	stderr := new(bytes.Buffer)
	return &app{
		stdout:  stdout,
		stderr:  stderr,
		version: "v-test",
		deps:    stub.deps(),
	}, stdout, stderr
}

func runServiceRun(a *app, args ...string) int {
	return a.run(context.Background(), append([]string{"service", "run"}, args...))
}

func brokerLastLine(s string) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return lines[len(lines)-1]
}

// TestBrokerPassesListenOverride checks that --listen replaces the configured
// address for this run.
func TestBrokerPassesListenOverride(t *testing.T) {
	stub := &stubDeps{}
	a, _, _ := newBrokerCmdApp(stub)

	code := runServiceRun(a, "--listen", "127.0.0.1:17444")
	if code != exitOK {
		t.Fatalf("service run returned %d, want %d", code, exitOK)
	}
	if len(stub.brokerCalls) != 1 {
		t.Fatalf("runBroker called %d times, want 1", len(stub.brokerCalls))
	}
	got := stub.brokerCalls[0]
	if got.Listen != "127.0.0.1:17444" {
		t.Errorf("Listen = %q, want %q", got.Listen, "127.0.0.1:17444")
	}
	if got.Version != a.version {
		t.Errorf("Version = %q, want %q", got.Version, a.version)
	}
}

// TestBrokerWithoutListenLeavesConfigInCharge checks that without --listen the
// configuration supplies the address.
func TestBrokerWithoutListenLeavesConfigInCharge(t *testing.T) {
	stub := &stubDeps{}
	a, _, _ := newBrokerCmdApp(stub)

	if code := runServiceRun(a); code != exitOK {
		t.Fatalf("service run returned %d, want %d", code, exitOK)
	}
	if len(stub.brokerCalls) != 1 {
		t.Fatalf("runBroker called %d times, want 1", len(stub.brokerCalls))
	}
	if got := stub.brokerCalls[0].Listen; got != "" {
		t.Errorf("Listen = %q, want empty", got)
	}
	if len(stub.relayCalls) != 0 {
		t.Errorf("runRelay called %d times without --relay, want 0", len(stub.relayCalls))
	}
}

// TestBrokerRejectsEmptyListen checks that an empty --listen is a usage error.
func TestBrokerRejectsEmptyListen(t *testing.T) {
	for _, args := range [][]string{{"--listen", ""}, {"--listen="}} {
		stub := &stubDeps{}
		a, _, stderr := newBrokerCmdApp(stub)

		if code := runServiceRun(a, args...); code != exitUsage {
			t.Fatalf("service run %q returned %d, want %d", args, code, exitUsage)
		}
		if !strings.Contains(stderr.String(), "--listen requires a non-empty address") {
			t.Errorf("stderr = %q, want the empty --listen explanation", stderr.String())
		}
		if len(stub.brokerCalls) != 0 {
			t.Errorf("runBroker called %d times, want 0", len(stub.brokerCalls))
		}
	}
}

// TestBrokerStartupFailureExitCodes checks that each startup failure keeps its
// own exit code and its reason.
func TestBrokerStartupFailureExitCodes(t *testing.T) {
	cases := []struct {
		failure startFailure
		code    int
	}{
		{failAlreadyRunning, exitAlreadyRunning},
		{failListenUnavailable, exitListenUnavailable},
		{failInvalidConfig, exitInvalidConfig},
		{failRuntimeDir, exitRuntimeDir},
		{failInvalidListen, exitUsage},
		{failOther, exitFailure},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("failure_%d", tc.failure), func(t *testing.T) {
			stub := &stubDeps{
				brokerErr:      errors.New("startup failed"),
				classifyResult: tc.failure,
			}
			a, _, stderr := newBrokerCmdApp(stub)

			if code := runServiceRun(a); code != tc.code {
				t.Fatalf("service run returned %d, want %d", code, tc.code)
			}
			const want = "peers service run: startup failed"
			if tc.code == exitUsage {
				if !strings.Contains(stderr.String(), want+"\n") {
					t.Errorf("stderr = %q, want the diagnostic %q", stderr.String(), want)
				}
				if !strings.Contains(stderr.String(), "Run 'peers service run --help' for usage.") {
					t.Errorf("stderr = %q, want the usage hint", stderr.String())
				}
			} else if brokerLastLine(stderr.String()) != want {
				t.Errorf("last stderr line = %q, want %q", brokerLastLine(stderr.String()), want)
			}
		})
	}
}

// TestBrokerPassesNoLevel checks that service run passes no level: root and an
// account alike reach the Broker with the same options.
func TestBrokerPassesNoLevel(t *testing.T) {
	for _, euid := range []int{0, 1000} {
		t.Run(fmt.Sprintf("euid_%d", euid), func(t *testing.T) {
			stub := &stubDeps{euid: func() int { return euid }}
			a, _, stderr := newBrokerCmdApp(stub)

			if code := runServiceRun(a); code != exitOK {
				t.Fatalf("service run returned %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			if len(stub.brokerCalls) != 1 {
				t.Fatalf("runBroker called %d times, want 1", len(stub.brokerCalls))
			}
		})
	}
}

// TestBrokerPassesAllowDegraded checks that --allow-degraded reaches the Broker.
func TestBrokerPassesAllowDegraded(t *testing.T) {
	stub := &stubDeps{}
	a, _, _ := newBrokerCmdApp(stub)

	if code := runServiceRun(a, "--allow-degraded"); code != exitOK {
		t.Fatalf("service run returned %d, want %d", code, exitOK)
	}
	if len(stub.brokerCalls) != 1 {
		t.Fatalf("runBroker called %d times, want 1", len(stub.brokerCalls))
	}
	if !stub.brokerCalls[0].AllowDegraded {
		t.Error("AllowDegraded = false, want true")
	}
}

// TestBrokerHelpMentionsAllowDegraded checks that the usage lists
// --allow-degraded.
func TestBrokerHelpMentionsAllowDegraded(t *testing.T) {
	stub := &stubDeps{}
	a, stdout, _ := newBrokerCmdApp(stub)

	if code := runServiceRun(a, "-h"); code != exitOK {
		t.Fatalf("service run returned %d, want %d", code, exitOK)
	}
	if !strings.Contains(stdout.String(), "--allow-degraded") {
		t.Errorf("usage = %q, want it to mention --allow-degraded", stdout.String())
	}
}

// TestBrokerRejectsPositionalArgument checks that a positional argument is a
// usage error.
func TestBrokerRejectsPositionalArgument(t *testing.T) {
	stub := &stubDeps{}
	a, _, stderr := newBrokerCmdApp(stub)

	if code := runServiceRun(a, "extra"); code != exitUsage {
		t.Fatalf("service run returned %d, want %d", code, exitUsage)
	}
	if !strings.Contains(stderr.String(), `unexpected argument "extra"`) {
		t.Errorf("stderr = %q, want the unexpected argument message", stderr.String())
	}
	if len(stub.brokerCalls) != 0 {
		t.Errorf("runBroker called %d times, want 0", len(stub.brokerCalls))
	}
}

// TestBrokerHelpGoesToStdout checks that --help prints the usage to standard
// output.
func TestBrokerHelpGoesToStdout(t *testing.T) {
	stub := &stubDeps{}
	a, stdout, stderr := newBrokerCmdApp(stub)

	if code := runServiceRun(a, "-h"); code != exitOK {
		t.Fatalf("service run returned %d, want %d", code, exitOK)
	}
	if !strings.Contains(stdout.String(), "peers service run") {
		t.Errorf("stdout = %q, want the service run usage", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
	if len(stub.brokerCalls) != 0 {
		t.Errorf("runBroker called %d times, want 0", len(stub.brokerCalls))
	}
}

// TestBrokerRejectsLevelFlags checks that --system and --user are unknown flags
// on service run, with and without --relay.
func TestBrokerRejectsLevelFlags(t *testing.T) {
	for _, flag := range []string{"--system", "--user"} {
		for _, extra := range [][]string{nil, {"--relay"}} {
			t.Run(flag+"_"+fmt.Sprint(extra), func(t *testing.T) {
				stub := &stubDeps{}
				a, _, stderr := newBrokerCmdApp(stub)

				args := append(append([]string{}, extra...), flag)
				if code := runServiceRun(a, args...); code != exitUsage {
					t.Fatalf("service run %q returned %d, want %d", args, code, exitUsage)
				}
				if !strings.Contains(stderr.String(), "unknown flag: "+flag) {
					t.Errorf("stderr = %q, want it to name the unknown flag", stderr.String())
				}
				if len(stub.brokerCalls) != 0 || len(stub.relayCalls) != 0 {
					t.Errorf("runBroker called %d times and runRelay %d, want 0", len(stub.brokerCalls), len(stub.relayCalls))
				}
			})
		}
	}
}

// TestRelayRunsInsteadOfBroker checks that --relay calls runRelay and never
// runBroker, with the command's version.
func TestRelayRunsInsteadOfBroker(t *testing.T) {
	stub := &stubDeps{}
	a, _, stderr := newBrokerCmdApp(stub)

	if code := runServiceRun(a, "--relay"); code != exitOK {
		t.Fatalf("service run --relay returned %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
	if len(stub.relayCalls) != 1 {
		t.Fatalf("runRelay called %d times, want 1", len(stub.relayCalls))
	}
	if got := stub.relayCalls[0]; got != a.version {
		t.Errorf("runRelay version = %q, want %q", got, a.version)
	}
	if len(stub.brokerCalls) != 0 {
		t.Errorf("runBroker called %d times, want 0", len(stub.brokerCalls))
	}
}

// TestRelayRejectsBrokerFlags checks that --listen and --allow-degraded are
// usage errors with --relay and call neither entry point.
func TestRelayRejectsBrokerFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--relay", "--listen", "127.0.0.1:17444"},
		{"--relay", "--allow-degraded"},
	} {
		stub := &stubDeps{}
		a, _, stderr := newBrokerCmdApp(stub)

		if code := runServiceRun(a, args...); code != exitUsage {
			t.Fatalf("service run %q returned %d, want %d", args, code, exitUsage)
		}
		if !strings.Contains(stderr.String(), args[1]) {
			t.Errorf("stderr = %q, want it to name %q", stderr.String(), args[1])
		}
		if len(stub.brokerCalls) != 0 || len(stub.relayCalls) != 0 {
			t.Errorf("runBroker called %d times and runRelay %d, want 0", len(stub.brokerCalls), len(stub.relayCalls))
		}
	}
}

// TestRelayExitCodes checks that a runRelay error exits 1 with its message and
// nil exits 0.
func TestRelayExitCodes(t *testing.T) {
	stub := &stubDeps{relayErr: errors.New("relay.address is not set")}
	a, _, stderr := newBrokerCmdApp(stub)
	if code := runServiceRun(a, "--relay"); code != exitFailure {
		t.Fatalf("service run --relay returned %d, want %d", code, exitFailure)
	}
	if !strings.Contains(stderr.String(), "relay.address is not set") {
		t.Errorf("stderr = %q, want the relay error", stderr.String())
	}

	stub = &stubDeps{}
	a, _, stderr = newBrokerCmdApp(stub)
	if code := runServiceRun(a, "--relay"); code != exitOK {
		t.Fatalf("service run --relay returned %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
}

// TestRelayRunPaths checks the paths the relay service runs with: under the
// account's home and runtime directory, and without a home lookup for root.
func TestRelayRunPaths(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	const euid = 1000
	paths, err := relayRunPaths(euid)
	if err != nil {
		t.Fatalf("relayRunPaths(%d): %v", euid, err)
	}
	if paths.Level != relay.LevelUser {
		t.Errorf("Level = %v, want LevelUser", paths.Level)
	}
	if paths.ConfigFile != filepath.Join(home, ".peers", "relay.yaml") {
		t.Errorf("ConfigFile = %q, want under %q", paths.ConfigFile, home)
	}
	runtimeDir := service.RuntimeDir(euid)
	if paths.LockFile != filepath.Join(runtimeDir, "relay.lock") {
		t.Errorf("LockFile = %q, want under %q", paths.LockFile, runtimeDir)
	}
	if paths.StatusFile != filepath.Join(runtimeDir, "relay-status.json") {
		t.Errorf("StatusFile = %q, want under %q", paths.StatusFile, runtimeDir)
	}

	// Root ignores the home directory entirely.
	t.Setenv("HOME", "not-an-absolute-path")
	root, err := relayRunPaths(0)
	if err != nil {
		t.Fatalf("relayRunPaths(0) with an unusable HOME: %v", err)
	}
	if root.Level != relay.LevelSystem {
		t.Errorf("Level = %v, want LevelSystem", root.Level)
	}
	if want := relay.PathsFor(relay.LevelSystem, "", service.RuntimeDir(0)); root != want {
		t.Errorf("relayRunPaths(0) = %+v, want %+v", root, want)
	}
}
