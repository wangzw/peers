package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

type brokerProc struct {
	t      *testing.T
	cmd    *exec.Cmd
	stderr *lockedBuffer

	exited  chan struct{}
	waitErr error
}

func (p *brokerProc) wait(timeout time.Duration) int {
	p.t.Helper()

	select {
	case <-p.exited:
	case <-time.After(timeout):
		p.t.Fatalf("broker did not exit within %s (stderr: %s)", timeout, p.stderr.String())
	}
	return p.cmd.ProcessState.ExitCode()
}

func (p *brokerProc) lastStderrLine(prefix string) string {
	text := strings.TrimRight(p.stderr.String(), "\n")
	if text == "" {
		return ""
	}
	lines := strings.Split(text, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.HasPrefix(lines[i], prefix) {
			return lines[i]
		}
	}
	return ""
}

// stop terminates a running Broker with SIGTERM and falls back to SIGKILL after
// processTimeout.
func (p *brokerProc) stop() {
	select {
	case <-p.exited:
		return
	default:
	}

	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.exited:
		return
	case <-time.After(processTimeout):
	}
	_ = p.cmd.Process.Kill()
	// WaitDelay closes the pipes, so the exit is waited for with processTimeout
	// rather than waitDelay; racing the same instant would turn a delayed reap
	// into a false failure.
	select {
	case <-p.exited:
	case <-time.After(processTimeout):
		p.t.Errorf("broker process %d did not exit after SIGKILL", p.cmd.Process.Pid)
	}
}

func listenAddr(port int) string {
	return "127.0.0.1:" + strconv.Itoa(port)
}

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
	return a.runBroker(context.Background(), append([]string{"run"}, args...))
}

// runRelayServiceRun runs peers-relay run.
func runRelayServiceRun(a *app, args ...string) int {
	return a.runRelay(context.Background(), append([]string{"run"}, args...))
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
		t.Errorf("runRelay called %d times for the Broker kind, want 0", len(stub.relayCalls))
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
			const want = "peers-broker run: startup failed"
			if tc.code == exitUsage {
				if !strings.Contains(stderr.String(), want+"\n") {
					t.Errorf("stderr = %q, want the diagnostic %q", stderr.String(), want)
				}
				if !strings.Contains(stderr.String(), "Run 'peers-broker run --help' for usage.") {
					t.Errorf("stderr = %q, want the usage hint", stderr.String())
				}
			} else if brokerLastLine(stderr.String()) != want {
				t.Errorf("last stderr line = %q, want %q", brokerLastLine(stderr.String()), want)
			}
		})
	}
}

// TestBrokerPassesNoLevel checks that peers-broker run passes no level: root and an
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
	if !strings.Contains(stdout.String(), "peers-broker run") {
		t.Errorf("stdout = %q, want the broker run usage", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
	if len(stub.brokerCalls) != 0 {
		t.Errorf("runBroker called %d times, want 0", len(stub.brokerCalls))
	}
}

// TestBrokerRejectsLevelFlags checks that --system and --user are unknown flags
// on peers-broker run.
func TestBrokerRejectsLevelFlags(t *testing.T) {
	for _, flag := range []string{"--system", "--user"} {
		t.Run(flag, func(t *testing.T) {
			stub := &stubDeps{}
			a, _, stderr := newBrokerCmdApp(stub)

			if code := runServiceRun(a, flag); code != exitUsage {
				t.Fatalf("peers-broker run %q returned %d, want %d", flag, code, exitUsage)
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

// TestRelayRunsInsteadOfBroker checks that peers-relay run calls runRelay and
// never runBroker, with the command's version.
func TestRelayRunsInsteadOfBroker(t *testing.T) {
	stub := &stubDeps{}
	a, _, stderr := newBrokerCmdApp(stub)

	if code := runRelayServiceRun(a); code != exitOK {
		t.Fatalf("peers-relay run returned %d, want %d (stderr %q)", code, exitOK, stderr.String())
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
// unknown flags on peers-relay run and call neither entry point.
func TestRelayRejectsBrokerFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--listen", "127.0.0.1:17444"},
		{"--allow-degraded"},
	} {
		stub := &stubDeps{}
		a, _, stderr := newBrokerCmdApp(stub)

		if code := runRelayServiceRun(a, args...); code != exitUsage {
			t.Fatalf("peers-relay run %q returned %d, want %d", args, code, exitUsage)
		}
		if !strings.Contains(stderr.String(), "unknown flag: "+args[0]) {
			t.Errorf("stderr = %q, want it to name %q", stderr.String(), args[0])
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
	if code := runRelayServiceRun(a); code != exitFailure {
		t.Fatalf("peers-relay run returned %d, want %d", code, exitFailure)
	}
	if !strings.Contains(stderr.String(), "relay.address is not set") {
		t.Errorf("stderr = %q, want the relay error", stderr.String())
	}

	stub = &stubDeps{}
	a, _, stderr = newBrokerCmdApp(stub)
	if code := runRelayServiceRun(a); code != exitOK {
		t.Fatalf("peers-relay run returned %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
}

// TestRelayRunFailureExitCodes checks that a relay startup failure exits with
// the code for its cause, without changing the message, and that any other
// failure exits 1.
func TestRelayRunFailureExitCodes(t *testing.T) {
	cases := []struct {
		name  string
		class error
		msg   string
		want  int
	}{
		{"lock held", relay.ErrAlreadyRunning, "relay lock /run/relay.lock is held by another relay of this level", exitAlreadyRunning},
		{"listen unavailable", relay.ErrListenUnavailable, "relay.listen 127.0.0.1:17444: bind: address already in use", exitListenUnavailable},
		{"invalid configuration", relay.ErrInvalidConfig, "/etc/peers/relay.yaml: relay.bogus at line 3: unknown key", exitInvalidConfig},
		{"data directory", relay.ErrRuntimeDir, "relay.data_dir /srv/relay does not exist", exitRuntimeDir},
		{"other", nil, "cannot load the self-signed certificate", exitFailure},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := errors.New(tc.msg)
			if tc.class != nil {
				err = relay.WithStartFailure(tc.class, err)
			}
			stub := &stubDeps{relayErr: err}
			a, _, stderr := newBrokerCmdApp(stub)
			if code := runRelayServiceRun(a); code != tc.want {
				t.Fatalf("peers-relay run returned %d, want %d", code, tc.want)
			}
			if !strings.Contains(stderr.String(), tc.msg) {
				t.Errorf("stderr = %q, want it to carry the unchanged message %q", stderr.String(), tc.msg)
			}
		})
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

func dialBroker(t *testing.T, addr string) {
	t.Helper()

	conn, err := net.DialTimeout("tcp", addr, processTimeout)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	_ = conn.Close()
}

// waitBrokerStarted polls until the child writes its broker_started record,
// which is emitted only after the account lock and both listeners are in
// place, so the record means the Broker serves this account.
func waitBrokerStarted(t *testing.T, p *brokerProc) bool {
	t.Helper()

	pid := p.cmd.Process.Pid
	deadline := time.Now().Add(processTimeout)
	for {
		select {
		case <-p.exited:
			return false
		default:
		}
		if hasBrokerStarted(p, pid) {
			return true
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}
		poll := remaining
		if poll > 10*time.Millisecond {
			poll = 10 * time.Millisecond
		}
		<-time.After(poll)
	}
}

func hasBrokerStarted(p *brokerProc, pid int) bool {
	for _, line := range strings.Split(p.stderr.String(), "\n") {
		var rec struct {
			Event string `json:"event"`
			PID   int    `json:"pid"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec.Event == broker.EvBrokerStarted && rec.PID == pid {
			return true
		}
	}
	return false
}

// skipSystemBrokerAsRoot skips a test that starts a Broker when the suite runs
// as root: root runs the system Broker, which writes /etc/peers, /var/lib/peers
// and /var/log/peers instead of the test's temporary paths.
func skipSystemBrokerAsRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root runs the system Broker, which writes /etc/peers, /var/lib/peers and /var/log/peers instead of the test's temporary paths")
	}
}

func startBrokerTerminal(t *testing.T, sb *sandbox, args ...string) *brokerProc {
	t.Helper()

	cmd := progname.Command(context.Background(), testBinary, progname.Broker, append([]string{"run"}, args...)...)
	cmd.Env = sb.env()
	cmd.WaitDelay = waitDelay
	stderr := &lockedBuffer{}
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start broker: %v", err)
	}

	p := &brokerProc{t: t, cmd: cmd, stderr: stderr, exited: make(chan struct{})}
	go func() {
		p.waitErr = cmd.Wait()
		close(p.exited)
	}()
	t.Cleanup(p.stop)
	return p
}

func startBrokerTerminalOnFreePort(t *testing.T, sb *sandbox, args ...string) (*brokerProc, int) {
	t.Helper()

	const attempts = 2
	for attempt := 1; ; attempt++ {
		port := freePort(t)
		addr := listenAddr(port)
		p := startBrokerTerminal(t, sb, append([]string{"--listen", addr}, args...)...)
		if waitBrokerStarted(t, p) {
			return p, port
		}
		select {
		case <-p.exited:
		default:
			t.Fatalf("broker did not report %s on %s within %s while still running (stderr: %s)", broker.EvBrokerStarted, addr, processTimeout, p.stderr.String())
		}
		code := p.cmd.ProcessState.ExitCode()
		if code != exitListenUnavailable || attempt == attempts {
			t.Fatalf("broker start on %s: exit code %d (stderr: %s)", addr, code, p.stderr.String())
		}
		p.stop()
	}
}

// TestBrokerListenFlagOverridesConfig checks that --listen overrides the
// configured address and leaves the configuration file untouched.
func TestBrokerListenFlagOverridesConfig(t *testing.T) {
	t.Parallel()
	skipSystemBrokerAsRoot(t)

	sb := newSandbox(t)
	configPort, _ := occupiedPort(t)
	sb.writeConfig(fmt.Sprintf("broker:\n  listen: %q\n", listenAddr(configPort)))
	before, err := os.ReadFile(sb.configPath())
	if err != nil {
		t.Fatalf("read config before start: %v", err)
	}

	p, listenPort := startBrokerTerminalOnFreePort(t, sb)
	dialBroker(t, listenAddr(listenPort))

	after, err := os.ReadFile(sb.configPath())
	if err != nil {
		t.Fatalf("read config after start: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("config file changed:\nbefore %q\nafter  %q", before, after)
	}

	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal broker: %v", err)
	}
	if code := p.wait(processTimeout); code != exitOK {
		t.Fatalf("exit code after SIGTERM = %d, want %d (stderr: %s)", code, exitOK, p.stderr.String())
	}

	afterExit, err := os.ReadFile(sb.configPath())
	if err != nil {
		t.Fatalf("read config after exit: %v", err)
	}
	if !bytes.Equal(before, afterExit) {
		t.Fatalf("config file changed after exit:\nbefore %q\nafter  %q", before, afterExit)
	}
}

// TestBrokerSecondInstanceFailsWithAnotherListenAddress checks that a second
// instance fails on the account lock whatever address it asks for, and the
// first keeps serving.
func TestBrokerSecondInstanceFailsWithAnotherListenAddress(t *testing.T) {
	t.Parallel()
	skipSystemBrokerAsRoot(t)

	sb := newSandbox(t)
	first, firstPort := startBrokerTerminalOnFreePort(t, sb)

	// Keep the address held with occupiedPort rather than freePort, so a second
	// instance that bound before taking the lock exits with exitListenUnavailable
	// instead of exitAlreadyRunning.
	secondPort, _ := occupiedPort(t)

	second := startBrokerTerminal(t, sb, "--listen", listenAddr(secondPort))
	if code := second.wait(processTimeout); code != exitAlreadyRunning {
		t.Fatalf("second exit code = %d, want %d (stderr: %s)", code, exitAlreadyRunning, second.stderr.String())
	}
	reason := second.lastStderrLine("peers-broker run: ")
	if !strings.Contains(reason, "already running") {
		t.Fatalf("second stderr line = %q, want it to contain %q", reason, "already running")
	}

	if err := first.cmd.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("first broker is not running after the second failed: %v", err)
	}
	dialBroker(t, listenAddr(firstPort))

	if err := first.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal first broker: %v", err)
	}
	if code := first.wait(processTimeout); code != exitOK {
		t.Fatalf("first exit code after SIGTERM = %d, want %d (stderr: %s)", code, exitOK, first.stderr.String())
	}

	startBrokerTerminalOnFreePort(t, sb)
}

// TestBrokerListenAddressUnavailable checks that an unavailable address fails
// the start instead of falling back to another one.
func TestBrokerListenAddressUnavailable(t *testing.T) {
	t.Parallel()
	skipSystemBrokerAsRoot(t)

	sb := newSandbox(t)
	port, _ := occupiedPort(t)
	addr := listenAddr(port)

	p := startBrokerTerminal(t, sb, "--listen", addr)
	if code := p.wait(processTimeout); code != exitListenUnavailable {
		t.Fatalf("exit code = %d, want %d (stderr: %s)", code, exitListenUnavailable, p.stderr.String())
	}
	reason := p.lastStderrLine("peers-broker run: ")
	if !strings.Contains(reason, addr) {
		t.Fatalf("stderr line = %q, want it to contain %q", reason, addr)
	}
}

// TestBrokerInvalidConfig checks that a malformed or unreadable configuration
// file fails the start with exitInvalidConfig.
func TestBrokerInvalidConfig(t *testing.T) {
	t.Parallel()
	skipSystemBrokerAsRoot(t)

	t.Run("malformed YAML", func(t *testing.T) {
		t.Parallel()

		sb := newSandbox(t)
		sb.writeConfig("broker: [\n")

		p := startBrokerTerminal(t, sb)
		if code := p.wait(processTimeout); code != exitInvalidConfig {
			t.Fatalf("exit code = %d, want %d (stderr: %s)", code, exitInvalidConfig, p.stderr.String())
		}
		reason := p.lastStderrLine("peers-broker run: ")
		if !strings.Contains(reason, "config file parse error") {
			t.Fatalf("stderr line = %q, want it to contain %q", reason, "config file parse error")
		}
	})

	t.Run("unreadable config", func(t *testing.T) {
		t.Parallel()

		sb := newSandbox(t)
		if err := os.MkdirAll(sb.configPath(), 0o700); err != nil {
			t.Fatalf("create config path as a directory: %v", err)
		}

		p := startBrokerTerminal(t, sb)
		if code := p.wait(processTimeout); code != exitInvalidConfig {
			t.Fatalf("exit code = %d, want %d (stderr: %s)", code, exitInvalidConfig, p.stderr.String())
		}
		reason := p.lastStderrLine("peers-broker run: ")
		if !strings.Contains(reason, sb.configPath()) {
			t.Fatalf("stderr line = %q, want it to name the config file %q", reason, sb.configPath())
		}
	})
}

// TestBrokerStartsInsideSession checks that a Broker started inside a Claude
// Code session's process tree starts, answers Hello on its local socket, and
// stops cleanly on SIGTERM.
func TestBrokerStartsInsideSession(t *testing.T) {
	t.Parallel()
	skipSystemBrokerAsRoot(t)

	for _, tt := range []struct {
		name string
		args []string
	}{
		{name: "default"},
		{name: "allow degraded", args: []string{"--allow-degraded"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sb := newSandbox(t)
			sb.extraEnv = append(sb.extraEnv, "CLAUDE_CODE_MESSAGING_SOCKET=/tmp/x.sock")

			p, _ := startBrokerTerminalOnFreePort(t, sb, tt.args...)

			sock := filepath.Join(sb.runtimeDir(), "broker.sock")
			if err := helloLocalSocket(t, sock); err != nil {
				t.Fatalf("Hello on %s: %v", sock, err)
			}

			if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatalf("signal broker: %v", err)
			}
			if code := p.wait(processTimeout); code != exitOK {
				t.Fatalf("exit code after SIGTERM = %d, want %d (stderr: %s)", code, exitOK, p.stderr.String())
			}
		})
	}
}

func helloLocalSocket(t *testing.T, sock string) error {
	t.Helper()

	cc, client, err := localclient.Dial(localclient.Target{Path: sock})
	if err != nil {
		t.Fatalf("localclient.Dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), processTimeout)
	defer cancel()
	_, err = localclient.Hello(ctx, client)
	return err
}

// TestBrokerUsesTestHome checks that the brokers write their identity into the
// test home and leave the developer's real data directory untouched.
func TestBrokerUsesTestHome(t *testing.T) {
	t.Parallel()

	skipSystemBrokerAsRoot(t)

	account, err := user.Current()
	if err != nil {
		t.Fatalf("find the developer account: %v", err)
	}
	realData := filepath.Join(account.HomeDir, ".peers")
	before, beforeErr := os.Stat(realData)

	first, second := newSandbox(t), newSandbox(t)
	first.writeConfig("broker:\n  alias: host-a\n")
	second.writeConfig("broker:\n  alias: host-b\n")

	startBrokerTerminalOnFreePort(t, first)
	startBrokerTerminalOnFreePort(t, second)

	for _, sb := range []*sandbox{first, second} {
		for _, name := range []string{"identity.key", "identity.crt"} {
			path := filepath.Join(sb.home, ".peers", name)
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("identity file %s: %v", path, err)
			}
		}
	}

	after, afterErr := os.Stat(realData)
	switch {
	case beforeErr == nil:
		if afterErr != nil {
			t.Fatalf("real %s disappeared during the test: %v", realData, afterErr)
		}
		if !after.ModTime().Equal(before.ModTime()) {
			t.Fatalf("real %s was modified: mtime %v -> %v", realData, before.ModTime(), after.ModTime())
		}
	case os.IsNotExist(beforeErr):
		if !os.IsNotExist(afterErr) {
			t.Fatalf("real %s appeared during the test (%v)", realData, afterErr)
		}
	default:
		t.Fatalf("stat real %s before the test: %v", realData, beforeErr)
	}
}

// TestBrokerRuntimeDirBadPermissions checks that a world-writable runtime
// directory fails the start with exitRuntimeDir.
func TestBrokerRuntimeDirBadPermissions(t *testing.T) {
	t.Parallel()
	skipSystemBrokerAsRoot(t)

	sb := newSandbox(t)
	dir := sb.runtimeDir()
	if err := os.Mkdir(dir, 0o777); err != nil {
		t.Fatalf("create runtime directory: %v", err)
	}
	// Chmod after Mkdir so the umask cannot narrow the mode the check rejects.
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("chmod runtime directory: %v", err)
	}

	p := startBrokerTerminal(t, sb)
	if code := p.wait(processTimeout); code != exitRuntimeDir {
		t.Fatalf("exit code = %d, want %d (stderr: %s)", code, exitRuntimeDir, p.stderr.String())
	}
	reason := p.lastStderrLine("peers-broker run: ")
	if !strings.Contains(reason, dir) {
		t.Fatalf("stderr line = %q, want it to name the runtime directory %q", reason, dir)
	}
}

// TestBrokerInvalidListenValue checks that a malformed --listen value is a
// usage error.
func TestBrokerInvalidListenValue(t *testing.T) {
	t.Parallel()
	skipSystemBrokerAsRoot(t)

	sb := newSandbox(t)
	p := startBrokerTerminal(t, sb, "--listen", "not-an-address")
	if code := p.wait(processTimeout); code != exitUsage {
		t.Fatalf("exit code = %d, want %d (stderr: %s)", code, exitUsage, p.stderr.String())
	}
	if stderr := p.stderr.String(); !strings.Contains(stderr, "--listen") {
		t.Fatalf("stderr = %q, want it to mention %q", stderr, "--listen")
	}
	if stderr := p.stderr.String(); !strings.Contains(stderr, "peers-broker run") {
		t.Fatalf("stderr = %q, want the broker usage", stderr)
	}
}

// TestBrokerShutsDownOnSIGINT checks that a terminal Broker exits cleanly on
// SIGINT.
func TestBrokerShutsDownOnSIGINT(t *testing.T) {
	t.Parallel()

	skipSystemBrokerAsRoot(t)

	sb := newSandbox(t)
	p, _ := startBrokerTerminalOnFreePort(t, sb)

	if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("signal broker: %v", err)
	}
	if code := p.wait(processTimeout); code != exitOK {
		t.Fatalf("exit code after SIGINT = %d, want %d (stderr: %s)", code, exitOK, p.stderr.String())
	}
}
