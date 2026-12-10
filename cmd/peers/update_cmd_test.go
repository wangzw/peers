package main

import (
	"context"
	"errors"
	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/internal/update"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
)

type updateTestEnv struct {
	target     string
	systemRoot string
	signals    []os.Signal
}

// newUpdateTestEnv replaces the update command's seams for one test and
// restores them afterwards.
func newUpdateTestEnv(t *testing.T) *updateTestEnv {
	t.Helper()
	return newUpdateTestEnvAt(t, t.TempDir())
}

// newUpdateTestEnvAt is newUpdateTestEnv with the installed target under dir.
func newUpdateTestEnvAt(t *testing.T, dir string) *updateTestEnv {
	t.Helper()
	target := filepath.Join(dir, "peers")
	if err := os.WriteFile(target, []byte("old binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	env := &updateTestEnv{target: target, systemRoot: t.TempDir()}
	previousFindRemovedPathDefinitions := updateFindRemovedPathDefinitions

	previous := struct {
		executable      func() (string, error)
		evalSymlinks    func(string) (string, error)
		newClient       func() *http.Client
		goos, goarch    string
		systemOpts      func() (service.Options, error)
		relayOpts       func(service.Level) (service.Options, error)
		probeStatus     func(string) (termcmd.StatusReport, error)
		mainPID         func(service.Options) (int, bool)
		restartNoWait   func(service.Options) (service.Result, error)
		restartPossible func(service.Options) error
		notify          func(chan<- os.Signal, ...os.Signal)
		stop            func(chan<- os.Signal)
	}{
		updateExecutable, updateEvalSymlinks, updateNewClient,
		updateGOOS, updateGOARCH, updateSystemOptions, updateRelayOptions, updateProbeStatus,
		updateServiceMainPID, updateServiceRestartNoWait, updateServiceRestartPossible,
		updateNotifySignals, updateStopSignals,
	}
	updateExecutable = func() (string, error) { return target, nil }
	updateEvalSymlinks = func(path string) (string, error) { return path, nil }
	updateNewClient = func() *http.Client { return &http.Client{Transport: http.DefaultTransport} }
	updateGOOS = "linux"
	updateGOARCH = "amd64"
	updateSystemOptions = func() (service.Options, error) {
		return service.Options{Level: service.LevelSystem, GOOS: "linux", Root: env.systemRoot}, nil
	}
	updateRelayOptions = func(level service.Level) (service.Options, error) {
		return service.Options{
			Kind:          service.KindRelay,
			Level:         level,
			GOOS:          "linux",
			EUID:          1000,
			UID:           1000,
			Root:          env.systemRoot,
			XDGConfigHome: "/config",
			Relay: service.RelayHooks{
				Paths: func(int) service.RelayPaths {
					return service.RelayPaths{StatusFile: "/run/peers/relay-status.json"}
				},
				ReadStatus: func(string) (service.RelayStatus, error) {
					return service.RelayStatus{PID: os.Getpid(), Version: "v0.2.0"}, nil
				},
				V1StatusFiles: func(service.Level) []service.V1StatusFile { return nil },
			},
		}, nil
	}
	updateProbeStatus = func(string) (termcmd.StatusReport, error) {
		return termcmd.StatusReport{}, errors.New("no Broker answered")
	}
	updateNotifySignals = func(_ chan<- os.Signal, sigs ...os.Signal) {
		env.signals = append([]os.Signal(nil), sigs...)
	}
	updateStopSignals = func(chan<- os.Signal) {}
	t.Cleanup(func() {
		updateExecutable = previous.executable
		updateEvalSymlinks = previous.evalSymlinks
		updateNewClient = previous.newClient
		updateGOOS = previous.goos
		updateGOARCH = previous.goarch
		updateSystemOptions = previous.systemOpts
		updateRelayOptions = previous.relayOpts
		updateProbeStatus = previous.probeStatus
		updateServiceMainPID = previous.mainPID
		updateServiceRestartNoWait = previous.restartNoWait
		updateServiceRestartPossible = previous.restartPossible
		updateNotifySignals = previous.notify
		updateStopSignals = previous.stop
		updateFindRemovedPathDefinitions = previousFindRemovedPathDefinitions
	})
	return env
}

// setSystemDefinition writes the system-level systemd definition under the
// environment's filesystem root, naming binary as the program it starts.
func setSystemDefinition(t *testing.T, env *updateTestEnv, binary string) {
	t.Helper()
	dir := filepath.Join(env.systemRoot, "etc", "systemd", "system")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	content := "[Unit]\nDescription=peers\n\n[Service]\nExecStart=" + binary + "\n"
	if err := os.WriteFile(filepath.Join(dir, service.UnitName), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// symlinkedTempDir returns a temporary directory reached through a symbolic
// link, so its written path differs from the path it resolves to. macOS reaches
// its temporary directory under /var the same way, through /private/var.
func symlinkedTempDir(t *testing.T) string {
	t.Helper()
	link := filepath.Join(t.TempDir(), "root")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Fatal(err)
	}
	return link
}

// resolvedPath returns path as filepath.EvalSymlinks reports it, the form
// systemServiceBinaries returns.
func resolvedPath(t *testing.T, path string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatalf("resolving %s: %v", path, err)
	}
	return resolved
}

// setRelaySystemDefinition writes the system-level relay definition under the
// environment's filesystem root, naming binary as the program it starts.
func setRelaySystemDefinition(t *testing.T, env *updateTestEnv, binary string) {
	t.Helper()
	dir := filepath.Join(env.systemRoot, "etc", "systemd", "system")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	content := "[Unit]\nDescription=peers relay\n\n[Service]\nExecStart=" + binary + " service run --relay\n"
	if err := os.WriteFile(filepath.Join(dir, service.RelayUnitName), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// setRelayUserDefinition writes the user-level relay definition under the
// environment's filesystem root at the test options' XDG_CONFIG_HOME.
func setRelayUserDefinition(t *testing.T, env *updateTestEnv, binary string) {
	t.Helper()
	dir := filepath.Join(env.systemRoot, "config", "systemd", "user")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	content := "[Unit]\nDescription=peers relay\n\n[Service]\nExecStart=" + binary + " service run --relay\n"
	if err := os.WriteFile(filepath.Join(dir, service.RelayUnitName), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestUpdateBuildsTheRunOptions checks that the command hands the procedure an
// option set for the caller's level, with the resolved target, the wired client
// and the Broker entry first.
func TestUpdateBuildsTheRunOptions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		euid  int
		level service.Level
	}{
		{"user", 1000, service.LevelUser},
		{"system", 0, service.LevelSystem},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newUpdateTestEnv(t)
			var checkedOptions service.Options
			var checkedTarget string
			updateFindRemovedPathDefinitions = func(_ context.Context, opts service.Options, target string) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
				checkedOptions, checkedTarget = opts, target
				return nil, nil
			}
			a, stdout, stderr, stub := newDispatchApp("v0.1.1")
			stub.euid = func() int { return tc.euid }
			a.deps = stub.deps()

			if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitOK {
				t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if len(stub.runCalls) != 1 {
				t.Fatalf("run calls = %d, want 1", len(stub.runCalls))
			}
			got := stub.runCalls[0]
			if got.Level != tc.level {
				t.Errorf("Level = %v, want %v", got.Level, tc.level)
			}
			if got.Version != "0.1.1" {
				t.Errorf("Version = %q, want %q", got.Version, "0.1.1")
			}
			if got.Target != env.target {
				t.Errorf("Target = %q, want %q", got.Target, env.target)
			}
			if got.Stdout != stdout || got.Stderr != stderr {
				t.Errorf("Stdout/Stderr are not the command's writers")
			}
			if got.API != "https://api.example" {
				t.Errorf("API = %q, want the wired base", got.API)
			}
			if got.Client == nil {
				t.Error("Client is nil")
			}
			if got.GOOS != "linux" || got.GOARCH != "amd64" {
				t.Errorf("platform = %s/%s, want linux/amd64", got.GOOS, got.GOARCH)
			}
			if got.Signals == nil {
				t.Error("Signals is nil")
			}
			if len(got.Services) != 2 || got.Services[0].Kind != "Broker" || got.Services[1].Kind != "relay" {
				t.Fatalf("Services = %+v, want the Broker entry then the relay entry", got.Services)
			}
			for _, entry := range got.Services {
				if entry.Installed == nil || entry.Binary == nil || entry.MainPID == nil ||
					entry.Restart == nil || entry.Probe == nil || entry.RestartPossible == nil {
					t.Errorf("%s service operations are incomplete: %+v", entry.Kind, entry)
				}
			}
			if got.SystemBinaries == nil || got.SaveDefinitions == nil {
				t.Error("SystemBinaries or SaveDefinitions is nil")
			}
			if runtime.GOOS == "linux" && got.DefinitionsLoaded == nil {
				t.Error("DefinitionsLoaded is nil on Linux")
			}
			if runtime.GOOS != "linux" && got.DefinitionsLoaded != nil {
				t.Error("DefinitionsLoaded is not nil off Linux")
			}
			if tc.level != service.LevelSystem {
				if got.RemovedPathServices != nil {
					t.Error("RemovedPathServices is not nil at the user level")
				}
				return
			}
			if got.RemovedPathServices == nil {
				t.Fatal("RemovedPathServices is nil at the system level")
			}
			if _, problems := got.RemovedPathServices(context.Background()); problems != nil {
				t.Fatalf("RemovedPathServices: %v", problems)
			}
			if checkedTarget != env.target {
				t.Errorf("the check received target %q, want %q", checkedTarget, env.target)
			}
			if checkedOptions.Level != service.LevelSystem {
				t.Errorf("the check received the %v-level options, want the system level", checkedOptions.Level)
			}
		})
	}
}

// TestUpdateSystemPrintsARemovedPathService checks that a system-level update
// that finds the installation up to date runs the wired check and prints its
// finding on standard output.
func TestUpdateSystemPrintsARemovedPathService(t *testing.T) {
	env := newUpdateTestEnv(t)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/wangzw/peers/releases/latest" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"tag_name":"v0.1.1","html_url":"https://example/releases/v0.1.1"}`)
	}))
	t.Cleanup(srv.Close)

	a, stdout, stderr, stub := newDispatchApp("v0.1.1")
	stub.euid = func() int { return 0 }
	stub.updateRun = func(ctx context.Context, o update.RunOptions) (update.Outcome, error) {
		// The host may run a system-level service that starts another binary;
		// the check of removed command paths does not need the service
		// inventory.
		o.Services = nil
		return update.Run(ctx, o)
	}
	stub.updateAPIBase = func() string { return srv.URL }
	a.deps = stub.deps()
	updateNewClient = func() *http.Client { return srv.Client() }
	updateFindRemovedPathDefinitions = func(context.Context, service.Options, string) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
		return []service.RemovedPathDefinition{{
			Account: "alice",
			Kind:    service.KindBroker,
			Path:    "/home/alice/.config/systemd/user/peers.service",
			Binary:  env.target,
			Program: "peers-broker",
		}}, nil
	}

	if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stdout %q, stderr %q)", got, exitOK, stdout.String(), stderr.String())
	}
	want := "The user-level Broker service of account alice starts " + env.target +
		" with a command path the installed release no longer accepts; it fails at its next start until alice runs peers-broker install.\n"
	got := stdout.String()
	if !strings.HasPrefix(got, "peers 0.1.1 is up to date\n") || !strings.HasSuffix(got, want) {
		t.Errorf("stdout = %q, want the up-to-date line followed by %q", got, want)
	}
}

// TestUpdateBuildsTheRelayServiceOperations checks that the relay entry acts on
// a relay Options at the caller's level and on the relay unit, that its probe
// converts the relay status record, and that the definition is read from the
// level's slot.
func TestUpdateBuildsTheRelayServiceOperations(t *testing.T) {
	for _, tc := range []struct {
		name  string
		euid  int
		level service.Level
		set   func(*testing.T, *updateTestEnv, string)
	}{
		{"user", 1000, service.LevelUser, setRelayUserDefinition},
		{"system", 0, service.LevelSystem, setRelaySystemDefinition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newUpdateTestEnv(t)
			a, _, stderr, stub := newDispatchApp("v0.1.1")
			stub.euid = func() int { return tc.euid }
			a.deps = stub.deps()
			tc.set(t, env, env.target)

			var calls []service.Options
			updateServiceMainPID = func(opts service.Options) (int, bool) {
				calls = append(calls, opts)
				return 4242, true
			}
			updateServiceRestartNoWait = func(opts service.Options) (service.Result, error) {
				calls = append(calls, opts)
				return service.Result{}, nil
			}
			updateServiceRestartPossible = func(opts service.Options) error {
				calls = append(calls, opts)
				return nil
			}

			if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitOK {
				t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if got := stub.runCalls[0].Level; got != tc.level {
				t.Fatalf("Level = %v, want %v", got, tc.level)
			}
			relay := stub.runCalls[0].Services[1]

			installed, err := relay.Installed()
			if err != nil || !installed {
				t.Fatalf("Installed() = %v, %v, want true", installed, err)
			}
			binary, ok, err := relay.Binary()
			if err != nil || !ok || binary != env.target {
				t.Fatalf("Binary() = %q, %v, %v, want %q", binary, ok, err, env.target)
			}

			report, err := relay.Probe(context.Background())
			if err != nil {
				t.Fatalf("Probe: %v", err)
			}
			if report != (update.Report{PID: os.Getpid(), Version: "0.2.0"}) {
				t.Errorf("Probe = %+v, want the record's live pid and version 0.2.0", report)
			}

			pid, running := relay.MainPID()
			if pid != 4242 || !running {
				t.Errorf("MainPID() = %d, %v, want 4242, true", pid, running)
			}
			if err := relay.Restart(); err != nil {
				t.Errorf("Restart: %v", err)
			}
			if err := relay.RestartPossible(); err != nil {
				t.Errorf("RestartPossible: %v", err)
			}
			if len(calls) != 3 {
				t.Fatalf("service operations called %d times, want 3", len(calls))
			}
			for _, opts := range calls {
				if opts.Kind != service.KindRelay {
					t.Errorf("operation acts on the %v kind, want the relay kind", opts.Kind)
				}
				if opts.Level != tc.level {
					t.Errorf("operation acts at the %v level, want %v", opts.Level, tc.level)
				}
				if name := service.DefinitionName(opts); name != service.RelayUnitName {
					t.Errorf("operation acts on %q, want %q", name, service.RelayUnitName)
				}
			}
		})
	}
}

// TestUpdateRefusesARelayThisSessionCannotRestart checks that the relay entry's
// RestartPossible refusal names the user-level relay service and stops the
// update before the release lookup.
func TestUpdateRefusesARelayThisSessionCannotRestart(t *testing.T) {
	env := newUpdateTestEnv(t)
	setRelayUserDefinition(t, env, env.target)

	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	t.Cleanup(srv.Close)

	a, _, _, stub := newDispatchApp("v0.1.1")
	stub.updateAPIBase = func() string { return srv.URL }
	stub.updateRun = update.Run
	a.deps = stub.deps()
	updateNewClient = func() *http.Client { return srv.Client() }
	updateServiceMainPID = func(opts service.Options) (int, bool) {
		if opts.Kind == service.KindRelay {
			return os.Getpid(), true
		}
		return 0, false
	}
	updateServiceRestartPossible = func(opts service.Options) error {
		if opts.Kind == service.KindRelay {
			return errors.New(`the session is "Background", not a graphical login session`)
		}
		return nil
	}

	err := a.updateCmd(context.Background(), true)
	want := `the user-level relay service cannot be restarted from this session: the session is "Background", not a graphical login session`
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("updateCmd error = %v, want it to start with %q", err, want)
	}
	if got := requests.Load(); got != 0 {
		t.Errorf("release server received %d requests, want 0", got)
	}
}

// TestUpdateConfirmHonoursYes checks that --yes answers the procedure's question
// without writing it.
func TestUpdateConfirmHonoursYes(t *testing.T) {
	newUpdateTestEnv(t)
	a, _, stderr, stub := newDispatchApp("0.1.1")
	confirmed := false
	stub.updateRun = func(_ context.Context, o update.RunOptions) (update.Outcome, error) {
		var err error
		confirmed, err = o.Confirm("Update? [y/N] ")
		return update.Outcome{}, err
	}
	a.deps = stub.deps()

	if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if !confirmed {
		t.Error("Confirm returned false with --yes")
	}
	if strings.Contains(stderr.String(), "[y/N]") {
		t.Errorf("stderr = %q, want no question with --yes", stderr.String())
	}
}

// TestUpdateConfirmRefusesWithoutATerminal checks that the procedure's question
// fails before asking when standard input is not a terminal and --yes is absent.
func TestUpdateConfirmRefusesWithoutATerminal(t *testing.T) {
	newUpdateTestEnv(t)
	a, _, stderr, stub := newDispatchApp("0.1.1")
	a.stdin = strings.NewReader("y\n")
	stub.updateRun = func(_ context.Context, o update.RunOptions) (update.Outcome, error) {
		if _, err := o.Confirm("Update? [y/N] "); err != nil {
			return update.Outcome{}, err
		}
		return update.Outcome{}, nil
	}
	a.deps = stub.deps()

	if got := a.runClient(context.Background(), []string{"update"}); got != exitFailure {
		t.Fatalf("run(update) = %d, want %d", got, exitFailure)
	}
	if !strings.Contains(stderr.String(), "--yes") {
		t.Fatalf("stderr = %q, want it to offer --yes", stderr.String())
	}
	if len(stub.runCalls) != 1 {
		t.Fatalf("run calls = %d, want the procedure to see the error", len(stub.runCalls))
	}
}

// TestUpdateConfirmAsksTheQuestion checks that the question goes to standard
// error and an answer of y proceeds.
func TestUpdateConfirmAsksTheQuestion(t *testing.T) {
	newUpdateTestEnv(t)
	a, _, stderr, stub := newDispatchApp("0.1.1")
	confirmed := false
	stub.updateRun = func(_ context.Context, o update.RunOptions) (update.Outcome, error) {
		var err error
		confirmed, err = o.Confirm("Update? [y/N] ")
		return update.Outcome{}, err
	}
	a.deps = stub.deps()
	withTerminalAnswer(t, a, "y\n")

	if got := a.runClient(context.Background(), []string{"update"}); got != exitOK {
		t.Fatalf("run(update) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if !confirmed {
		t.Error("Confirm returned false for an answer of y")
	}
	if !strings.Contains(stderr.String(), "Update? [y/N] ") {
		t.Errorf("stderr = %q, want the question", stderr.String())
	}
}

// TestUpdateErrorKeepsTheCommandPrefixOnTheFirstLine checks that a failing
// procedure is reported as peers update's error without prefixing later lines.
func TestUpdateErrorKeepsTheCommandPrefixOnTheFirstLine(t *testing.T) {
	newUpdateTestEnv(t)
	a, _, stderr, stub := newDispatchApp("0.1.1")
	stub.runErr = errors.New("first line\nsecond line")
	a.deps = stub.deps()

	if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitFailure {
		t.Fatalf("run(update --yes) = %d, want %d", got, exitFailure)
	}
	if want := "peers update: first line\nsecond line\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestUpdateDegradedExitsThree checks that a degraded Broker after the update
// exits 3 with the degraded sentence, sudo included at the system level.
func TestUpdateDegradedExitsThree(t *testing.T) {
	for _, tc := range []struct {
		name string
		euid int
		want string
	}{
		{"user", 1000, "The Broker is running degraded; run peers-broker status to see why and how to fix it.\n"},
		{"system", 0, "The Broker is running degraded; run sudo peers-broker status to see why and how to fix it.\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newUpdateTestEnv(t)
			a, stdout, stderr, stub := newDispatchApp("0.1.1")
			stub.euid = func() int { return tc.euid }
			stub.runOutcome = update.Outcome{Degraded: true}
			a.deps = stub.deps()

			if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitServiceDegraded {
				t.Fatalf("run(update --yes) = %d, want %d", got, exitServiceDegraded)
			}
			if stderr.String() != tc.want {
				t.Errorf("stderr = %q, want %q", stderr.String(), tc.want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

// TestBrokerProbeAcceptsTheServiceProcess checks that the Broker's probe
// reports only an answer from the same positive process id on both sides of the
// status read.
func TestBrokerProbeAcceptsTheServiceProcess(t *testing.T) {
	newUpdateTestEnv(t)
	status := termcmd.StatusReport{CurrentVersion: "0.7.1", Degraded: true}
	updateProbeStatus = func(string) (termcmd.StatusReport, error) { return status, nil }

	ids := []int{4242}
	opts := service.Options{
		Level: service.LevelUser,
		GOOS:  "linux",
		Probe: func(string) (int, bool) {
			if len(ids) == 0 {
				return 0, false
			}
			pid := ids[0]
			ids = ids[1:]
			return pid, true
		},
	}
	probe := brokerProbe(opts)

	ids = []int{4242, 4242}
	report, err := probe(context.Background())
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	if report != (update.Report{PID: 4242, Version: "0.7.1", Degraded: true}) {
		t.Fatalf("report = %+v, want pid 4242, version 0.7.1, degraded", report)
	}

	ids = []int{4242, 4343}
	if _, err := probe(context.Background()); !errors.Is(err, errBrokerNotAnswering) {
		t.Fatalf("probe with a changed process id = %v, want %v", err, errBrokerNotAnswering)
	}

	ids = []int{0}
	if _, err := probe(context.Background()); !errors.Is(err, errBrokerNotAnswering) {
		t.Fatalf("probe with no answer = %v, want %v", err, errBrokerNotAnswering)
	}

	ids = []int{0}
	opts.Probe = func(string) (int, bool) { return 0, true }
	if _, err := brokerProbe(opts)(context.Background()); !errors.Is(err, errBrokerNotAnswering) {
		t.Fatalf("probe with a zero process id = %v, want %v", err, errBrokerNotAnswering)
	}

	updateProbeStatus = func(string) (termcmd.StatusReport, error) { return termcmd.StatusReport{}, errors.New("status failed") }
	opts.Probe = func(string) (int, bool) { return 4242, true }
	if _, err := brokerProbe(opts)(context.Background()); err == nil {
		t.Fatal("probe with a failed status read returned no error")
	}
}

// TestSystemServiceBinaries checks the system-level definition's binary report.
func TestSystemServiceBinaries(t *testing.T) {
	t.Run("definition", func(t *testing.T) {
		env := newUpdateTestEnvAt(t, symlinkedTempDir(t))
		setSystemDefinition(t, env, env.target)
		updateEvalSymlinks = filepath.EvalSymlinks
		got, err := systemServiceBinaries()
		if err != nil {
			t.Fatalf("systemServiceBinaries: %v", err)
		}
		want := resolvedPath(t, env.target)
		if len(got) != 1 || got[0] != want {
			t.Fatalf("binaries = %q, want [%q]", got, want)
		}
	})

	t.Run("relay definition", func(t *testing.T) {
		env := newUpdateTestEnvAt(t, symlinkedTempDir(t))
		setRelaySystemDefinition(t, env, env.target)
		updateEvalSymlinks = filepath.EvalSymlinks
		got, err := systemServiceBinaries()
		if err != nil {
			t.Fatalf("systemServiceBinaries: %v", err)
		}
		want := resolvedPath(t, env.target)
		if len(got) != 1 || got[0] != want {
			t.Fatalf("binaries = %q, want [%q]", got, want)
		}
	})

	t.Run("no definition", func(t *testing.T) {
		newUpdateTestEnv(t)
		got, err := systemServiceBinaries()
		if err != nil {
			t.Fatalf("systemServiceBinaries: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("binaries = %q, want none", got)
		}
	})

	t.Run("symlink definition", func(t *testing.T) {
		env := newUpdateTestEnv(t)
		real := filepath.Join(symlinkedTempDir(t), "real-peers")
		if err := os.WriteFile(real, []byte("binary"), 0o755); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "peers-link")
		if err := os.Symlink(real, link); err != nil {
			t.Fatal(err)
		}
		setSystemDefinition(t, env, link)
		updateEvalSymlinks = filepath.EvalSymlinks
		got, err := systemServiceBinaries()
		if err != nil {
			t.Fatalf("systemServiceBinaries: %v", err)
		}
		want := resolvedPath(t, real)
		if len(got) != 1 || got[0] != want {
			t.Fatalf("binaries = %q, want [%q]", got, want)
		}
	})

	t.Run("two links to one client", func(t *testing.T) {
		env := newUpdateTestEnv(t)
		root := symlinkedTempDir(t)
		real := filepath.Join(root, "peers")
		if err := os.WriteFile(real, []byte("binary"), 0o755); err != nil {
			t.Fatal(err)
		}
		brokerLink := filepath.Join(root, "peers-broker")
		if err := os.Symlink("peers", brokerLink); err != nil {
			t.Fatal(err)
		}
		relayLink := filepath.Join(root, "peers-relay")
		if err := os.Symlink("peers", relayLink); err != nil {
			t.Fatal(err)
		}
		setSystemDefinition(t, env, brokerLink)
		setRelaySystemDefinition(t, env, relayLink)
		updateEvalSymlinks = filepath.EvalSymlinks
		got, err := systemServiceBinaries()
		if err != nil {
			t.Fatalf("systemServiceBinaries: %v", err)
		}
		want := resolvedPath(t, real)
		if len(got) != 2 || got[0] != want || got[1] != want {
			t.Fatalf("binaries = %q, want [%q %q]", got, want, want)
		}
	})

	t.Run("hard link definition", func(t *testing.T) {
		env := newUpdateTestEnv(t)
		root := symlinkedTempDir(t)
		real := filepath.Join(root, "real-peers")
		if err := os.WriteFile(real, []byte("binary"), 0o755); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(root, "peers-link")
		if err := os.Link(real, link); err != nil {
			t.Fatal(err)
		}
		setSystemDefinition(t, env, link)
		updateEvalSymlinks = filepath.EvalSymlinks
		got, err := systemServiceBinaries()
		if err != nil {
			t.Fatalf("systemServiceBinaries: %v", err)
		}
		want := resolvedPath(t, link)
		if len(got) != 1 || got[0] != want {
			t.Fatalf("binaries = %q, want [%q]", got, want)
		}
	})

	t.Run("malformed definition", func(t *testing.T) {
		env := newUpdateTestEnv(t)
		dir := filepath.Join(env.systemRoot, "etc", "systemd", "system")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, service.UnitName), []byte("[Unit]\nDescription=peers\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := systemServiceBinaries(); err == nil {
			t.Fatal("systemServiceBinaries with no program returned no error")
		}
	})

	t.Run("definition path is a directory", func(t *testing.T) {
		env := newUpdateTestEnv(t)
		defPath := filepath.Join(env.systemRoot, "etc", "systemd", "system", service.UnitName)
		if err := os.MkdirAll(defPath, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := systemServiceBinaries(); err == nil {
			t.Fatal("systemServiceBinaries with a directory definition returned no error")
		}
	})

	t.Run("unresolvable binary", func(t *testing.T) {
		env := newUpdateTestEnv(t)
		setSystemDefinition(t, env, filepath.Join(env.systemRoot, "missing"))
		updateEvalSymlinks = filepath.EvalSymlinks
		got, err := systemServiceBinaries()
		if err != nil {
			t.Fatalf("systemServiceBinaries: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("binaries = %q, want none for an unresolvable file", got)
		}
	})
}

// TestDefinitionsLoadedOnlyOnLinux checks that the loaded check exists only for
// a Linux level.
func TestDefinitionsLoadedOnlyOnLinux(t *testing.T) {
	if definitionsLoaded(service.Options{GOOS: "linux"}) == nil {
		t.Error("definitionsLoaded(linux) = nil, want the check")
	}
	if definitionsLoaded(service.Options{GOOS: "darwin"}) != nil {
		t.Error("definitionsLoaded(darwin) is not nil")
	}
}

// TestUpdateRunsCommandsInTheirOwnProcessGroup checks that a command the update
// procedure starts belongs to a process group of its own.
func TestUpdateRunsCommandsInTheirOwnProcessGroup(t *testing.T) {
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no shell to report a process group with")
	}
	out, err := runInOwnProcessGroup(shell, "-c", `echo "$$ $(ps -o pgid= -p $$)"`)
	if err != nil {
		t.Fatalf("runInOwnProcessGroup: %v\n%s", err, out)
	}
	fields := strings.Fields(string(out))
	if len(fields) != 2 {
		t.Fatalf("child output = %q, want its pid and process group id", out)
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		t.Fatalf("pid %q: %v", fields[0], err)
	}
	pgid, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatalf("pgid %q: %v", fields[1], err)
	}
	if pid != pgid {
		t.Fatalf("child pid %d is not its process group leader (pgid %d)", pid, pgid)
	}
	if pgid == syscall.Getpgrp() {
		t.Fatalf("child process group %d is the test process's group", pgid)
	}
}

// TestUpdateServicesRunCommandsInTheirOwnProcessGroup checks that a command a
// service operation of the built Services[0] starts belongs to a process group
// of its own.
func TestUpdateServicesRunCommandsInTheirOwnProcessGroup(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the systemctl path this test exercises is Linux-only")
	}
	newUpdateTestEnv(t)
	dir := t.TempDir()
	report := filepath.Join(dir, "pgid")
	script := "#!/bin/sh\necho \"$$ $(ps -o pgid= -p $$)\" > " + report + "\n"
	if err := os.WriteFile(filepath.Join(dir, "systemctl"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))

	a, _, stderr, stub := newDispatchApp("v0.1.1")
	stub.updateRun = func(_ context.Context, o update.RunOptions) (update.Outcome, error) {
		if len(o.Services) != 2 {
			t.Fatalf("Services = %d entries, want the Broker entry then the relay entry", len(o.Services))
		}
		_, _ = o.Services[0].MainPID()
		return update.Outcome{}, nil
	}
	a.deps = stub.deps()
	if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}

	data, err := os.ReadFile(report)
	if err != nil {
		t.Fatalf("the fake systemctl did not run: %v", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		t.Fatalf("the fake systemctl reported %q, want its pid and process group id", data)
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		t.Fatalf("pid %q: %v", fields[0], err)
	}
	pgid, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatalf("pgid %q: %v", fields[1], err)
	}
	if pid != pgid {
		t.Fatalf("the child pid %d is not its process group leader (pgid %d)", pid, pgid)
	}
	if pgid == syscall.Getpgrp() {
		t.Fatalf("the child process group %d is the test process's group", pgid)
	}
}

// TestUpdateSubscribesTheInterruptSignals checks the signals the update
// procedure watches for the whole of peers update.
func TestUpdateSubscribesTheInterruptSignals(t *testing.T) {
	env := newUpdateTestEnv(t)
	a, _, stderr, stub := newDispatchApp("v0.1.1")
	a.deps = stub.deps()

	if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	want := []os.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP}
	if !slices.Equal(env.signals, want) {
		t.Fatalf("subscribed signals = %v, want %v", env.signals, want)
	}
}

// TestUpdateTargetFailure reports a failed executable lookup or resolution
// before the procedure runs.
func TestUpdateTargetFailure(t *testing.T) {
	t.Run("executable", func(t *testing.T) {
		newUpdateTestEnv(t)
		updateExecutable = func() (string, error) { return "", errors.New("no executable") }
		a, _, stderr, stub := newDispatchApp("0.1.1")
		a.deps = stub.deps()

		if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitFailure {
			t.Fatalf("run(update --yes) = %d, want %d", got, exitFailure)
		}
		if want := "cannot locate the executable: no executable"; !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr = %q, want it to contain %q", stderr.String(), want)
		}
		if len(stub.runCalls) != 0 {
			t.Errorf("run calls = %d, want none before the target is known", len(stub.runCalls))
		}
	})

	t.Run("resolution", func(t *testing.T) {
		newUpdateTestEnv(t)
		updateEvalSymlinks = func(string) (string, error) { return "", errors.New("broken link") }
		a, _, stderr, stub := newDispatchApp("0.1.1")
		a.deps = stub.deps()

		if got := a.runClient(context.Background(), []string{"update", "--yes"}); got != exitFailure {
			t.Fatalf("run(update --yes) = %d, want %d", got, exitFailure)
		}
		if want := "cannot resolve the executable"; !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr = %q, want it to contain %q", stderr.String(), want)
		}
		if len(stub.runCalls) != 0 {
			t.Errorf("run calls = %d, want none after a failed resolution", len(stub.runCalls))
		}
	})
}

// TestUpdateUsageErrors checks that usage errors print the command path and the
// help hint.
func TestUpdateUsageErrors(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"update", "extra"}, `unexpected argument "extra"`},
		{[]string{"update", "--bogus"}, "unknown flag: --bogus"},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			a, stdout, stderr, stub := newDispatchApp("0.1.1")
			if got := a.runClient(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			errOut := stderr.String()
			if !strings.Contains(errOut, "peers update: "+tc.want) {
				t.Fatalf("stderr = %q, want the command path and %q", errOut, tc.want)
			}
			if !strings.Contains(errOut, "Run 'peers update --help' for usage.") {
				t.Fatalf("stderr = %q, want the help hint", errOut)
			}
			if strings.Contains(errOut, "Usage:") {
				t.Fatalf("stderr = %q, want no full usage block", errOut)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if len(stub.runCalls) != 0 {
				t.Fatalf("run calls = %d, want none", len(stub.runCalls))
			}
		})
	}
}

// TestUpdateHelpPrintsUsage checks that --help prints the update usage.
func TestUpdateHelpPrintsUsage(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("0.1.1")
	if got := a.runClient(context.Background(), []string{"update", "--help"}); got != exitOK {
		t.Fatalf("run(update --help) = %d, want %d", got, exitOK)
	}
	out := stdout.String()
	for _, want := range []string{"Usage:", "peers update [flags]", "--yes", "--help"} {
		if !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want it to contain %q", out, want)
		}
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestUpdateDefaultClientUsesTheDefaultTransport checks that the default update
// client uses http.DefaultTransport.
func TestUpdateDefaultClientUsesTheDefaultTransport(t *testing.T) {
	client := updateNewClient()
	if client.Transport != http.DefaultTransport {
		t.Errorf("updateNewClient().Transport = %T, want http.DefaultTransport", client.Transport)
	}
}

// TestReadAnswerPropagatesReadErrors returns the reader's error.
func TestReadAnswerPropagatesReadErrors(t *testing.T) {
	broken := errors.New("read failed")
	if _, err := readAnswer(errorReader{err: broken}); !errors.Is(err, broken) {
		t.Errorf("readAnswer = %v, want the reader's error", err)
	}
}

// probeTopics is the least TopicTable a Broker needs to answer Status.
type probeTopics struct{}

func (probeTopics) Join(broker.AgentID, string) error          { return nil }
func (probeTopics) Leave(broker.AgentID, string) error         { return nil }
func (probeTopics) LeaveAll(broker.AgentID)                    {}
func (probeTopics) TopicsOf(broker.AgentID) []string           { return nil }
func (probeTopics) AgentChanged(broker.AgentID, broker.Member) {}
func (probeTopics) Visible(broker.AgentID, broker.VisibleAgent) ([]string, bool) {
	return nil, false
}
func (probeTopics) VisibleAgents(broker.AgentID) []broker.VisibleAgent { return nil }
func (probeTopics) RemoteMembers([32]byte) []broker.Member             { return nil }

var _ broker.TopicTable = probeTopics{}

// foreignProtocolVersion is a local protocol version that differs from any
// version this binary speaks.
const foreignProtocolVersion = 1 << 16

// startBrokerForeignProtocol starts a real Broker on socket that runs version
// and whose local interface uses foreignProtocolVersion. The Broker reads its
// configuration through the package source without a load, so Status reports no
// offline value and its read failure goes to a discarded logger.
func startBrokerForeignProtocol(t *testing.T, socket, version string) {
	t.Helper()
	b, err := broker.New(broker.Deps{
		Config:               broker.PackageConfig(),
		Topics:               probeTopics{},
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:              version,
		LocalProtocolVersion: foreignProtocolVersion,
	})
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listen on %s: %v", socket, err)
	}
	go func() { _ = b.Serve(ln) }()
	t.Cleanup(b.Stop)
}

// TestUpdateProbeReadsARestartedBrokerOfAnotherProtocolVersion checks that the
// update's status probe reads the version of a Broker whose local protocol
// version differs from this binary's, as the restarted Broker of an update can.
func TestUpdateProbeReadsARestartedBrokerOfAnotherProtocolVersion(t *testing.T) {
	socket := socktest.Path(t, "broker.sock")
	startBrokerForeignProtocol(t, socket, "0.7.2")

	report, err := updateProbeStatus(socket)
	if err != nil {
		t.Fatalf("update probe against a Broker one protocol version ahead: %v", err)
	}
	if report.CurrentVersion != "0.7.2" {
		t.Errorf("CurrentVersion = %q, want %q", report.CurrentVersion, "0.7.2")
	}
	if report.Degraded {
		t.Error("Degraded = true for a normally running Broker")
	}
}

// TestServiceStatusProbeStillReportsAProtocolVersionMismatch checks that the
// probe peers-broker status uses keeps greeting the Broker and reporting the
// mismatch.
func TestServiceStatusProbeStillReportsAProtocolVersionMismatch(t *testing.T) {
	socket := socktest.Path(t, "broker.sock")
	startBrokerForeignProtocol(t, socket, "0.7.2")

	_, err := termcmd.ProbeStatus(socket)
	if err == nil || !strings.Contains(err.Error(), "not supported by this Broker") {
		t.Fatalf("ProbeStatus error = %v, want the version mismatch", err)
	}
}
