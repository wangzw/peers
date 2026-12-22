package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

type cliResult struct {
	stdout string
	stderr string
	code   int
}

func runCLI(t *testing.T, sb *sandbox, timeout time.Duration, args ...string) cliResult {
	t.Helper()

	var stdout, stderr lockedBuffer
	cmd := exec.Command(testBinary, args...)
	cmd.Env = sb.env()
	cmd.Dir = sb.home
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	cmd.WaitDelay = waitDelay

	if err := cmd.Start(); err != nil {
		t.Fatalf("start peers %s: %v", strings.Join(args, " "), err)
	}
	done := make(chan struct{}, 1)
	go func() {
		_ = cmd.Wait()
		done <- struct{}{}
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("peers %s did not exit within %s (stdout %q, stderr %q)",
			strings.Join(args, " "), timeout, stdout.String(), stderr.String())
	}
	return cliResult{stdout: stdout.String(), stderr: stderr.String(), code: cmd.ProcessState.ExitCode()}
}

func countCalls(calls []peerstest.Call, method string) int {
	n := 0
	for _, c := range calls {
		if c.Method == method {
			n++
		}
	}
	return n
}

// TestStatusThroughExplicitSocket checks that status reads the selected Broker
// given by an explicit socket.
func TestStatusThroughExplicitSocket(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)
	sock := filepath.Join(sb.root, "x.sock")
	peerstest.Start(t, sock, fakelocal.SampleHandlers(nil, nil))
	sb.extraEnv = append(sb.extraEnv, "PEERS_TEST_SOCKET="+sock)

	res := runProgram(t, sb, progname.Broker, processTimeout, "status")
	if res.code != exitOK {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", res.code, res.stderr)
	}
	if want := fakelocal.SampleStatusText(); res.stdout != want {
		t.Fatalf("stdout:\ngot  %q\nwant %q", res.stdout, want)
	}
	if res.stderr != "" {
		t.Fatalf("stderr = %q, want empty", res.stderr)
	}
}

// TestStatusExplicitSocketUnavailable checks that an unusable explicit socket
// fails without falling back to the user Broker.
func TestStatusExplicitSocketUnavailable(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)
	missing := filepath.Join(sb.root, "missing.sock")

	// A user Broker that would answer if the command fell back to it.
	dir := sb.runtimeDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("create runtime directory: %v", err)
	}
	fake := peerstest.Start(t, filepath.Join(dir, "broker.sock"), fakelocal.SampleHandlers(nil, nil))

	sb.extraEnv = append(sb.extraEnv, "PEERS_TEST_SOCKET="+missing)

	res := runProgram(t, sb, progname.Broker, processTimeout, "status")
	if res.code != exitFailure {
		t.Fatalf("exit code = %d, want %d (stderr %q)", res.code, exitFailure, res.stderr)
	}
	if !strings.Contains(res.stderr, "missing.sock") {
		t.Fatalf("stderr = %q, want it to name %q", res.stderr, missing)
	}
	if !strings.Contains(res.stderr, "cannot reach the Broker") {
		t.Fatalf("stderr = %q, want it to contain %q", res.stderr, "cannot reach the Broker")
	}
	if n := countCalls(fake.Calls(), "Status"); n != 0 {
		t.Fatalf("the user fake served %d Status calls; the command must not fall back to it", n)
	}
}

// TestStatusPrefersUserBroker checks that status uses this account's user
// Broker when no socket is given.
func TestStatusPrefersUserBroker(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)
	dir := sb.runtimeDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("create runtime directory: %v", err)
	}
	fake := peerstest.Start(t, filepath.Join(dir, "broker.sock"), fakelocal.SampleHandlers(nil, nil))

	res := runProgram(t, sb, progname.Broker, processTimeout, "status")
	if res.code != exitOK {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", res.code, res.stderr)
	}
	if want := fakelocal.SampleStatusText(); res.stdout != want {
		t.Fatalf("stdout:\ngot  %q\nwant %q", res.stdout, want)
	}
	if n := countCalls(fake.Calls(), "Status"); n != 1 {
		t.Fatalf("Status calls = %d, want 1", n)
	}
}

// TestStatusDoesNotLaunchBroker checks that a status without a Broker writes
// the state of the installed Broker services and exits 1 without launching one.
func TestStatusDoesNotLaunchBroker(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)

	res := runProgram(t, sb, progname.Broker, processTimeout, "status")
	if res.code != exitFailure {
		t.Fatalf("exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitFailure, res.stdout, res.stderr)
	}
	if res.stderr != "" {
		t.Fatalf("stderr = %q, want empty", res.stderr)
	}
	forms := []string{
		"Broker service, user level\n  state:        installed, not running; start it with peers-broker start\n",
		"Broker service, system level\n  state:        installed, not running; start it with sudo peers-broker start\n",
		"No Broker service is installed at the user or system level; install one with peers-broker install.\n",
		"No Broker service is installed at the system level; install one with peers-broker install.\n",
	}
	if !slices.Contains(forms, res.stdout) {
		t.Fatalf("stdout = %q, want one of the no-Broker forms %q", res.stdout, forms)
	}
	assertNoBrokerFiles(t, sb.root)
}

// TestAuditThroughExplicitSocket checks that audit streams the log from the
// selected Broker and passes the limit.
func TestAuditThroughExplicitSocket(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)
	sock := filepath.Join(sb.root, "x.sock")
	reqs := &fakelocal.AuditRequests{}
	peerstest.Start(t, sock, fakelocal.SampleHandlers(reqs, nil))
	sb.extraEnv = append(sb.extraEnv, "PEERS_TEST_SOCKET="+sock)

	res := runProgram(t, sb, progname.Broker, processTimeout, "audit", "--limit", "2")
	if res.code != exitOK {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", res.code, res.stderr)
	}
	if want := fakelocal.SampleAuditText(2); res.stdout != want {
		t.Fatalf("stdout:\ngot  %q\nwant %q", res.stdout, want)
	}
	if got := reqs.Limits(); len(got) != 1 || got[0] != 2 {
		t.Fatalf("audit limits = %v, want [2]", got)
	}
}

// TestAuditPermissionDenied checks that a caller without read permission gets a
// permission error.
func TestAuditPermissionDenied(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)
	sock := filepath.Join(sb.root, "x.sock")
	reqs := &fakelocal.AuditRequests{}
	peerstest.Start(t, sock, fakelocal.SampleHandlers(reqs, fakelocal.PermissionDenied("not allowed")))
	sb.extraEnv = append(sb.extraEnv, "PEERS_TEST_SOCKET="+sock)

	res := runProgram(t, sb, progname.Broker, processTimeout, "audit")
	if res.code != exitFailure {
		t.Fatalf("exit code = %d, want %d (stderr %q)", res.code, exitFailure, res.stderr)
	}
	if want := "peers-broker audit: permission_denied: not allowed\n"; res.stderr != want {
		t.Fatalf("stderr = %q, want %q", res.stderr, want)
	}
	if res.stdout != "" {
		t.Fatalf("stdout = %q, want empty", res.stdout)
	}
}

type configGetCall struct {
	sel    termcmd.Selector
	key    string
	out    io.Writer
	asJSON bool
}

type configSetCall struct {
	sel   termcmd.Selector
	key   string
	value string
	out   io.Writer
}

type initCall struct {
	dir   string
	alias string
}

type peerConnectCall struct {
	address string
	key     string
	out     io.Writer
	json    bool
}

type cardExportCall struct {
	sel  termcmd.Selector
	out  io.Writer
	json bool
}

type peerAddCall struct {
	sel  termcmd.Selector
	card string
	role string
	out  io.Writer
	json bool
}

type peerRedialCall struct {
	broker string
	out    io.Writer
	json   bool
}

type termcmdStub struct {
	euid func() int

	findBroker termcmd.Selector
	openDir    func(ctx context.Context, dir string, stderr io.Writer) (termcmd.Selector, func(), error)
	initDir    func(dir, alias string) (string, error)
	initCalls  []initCall

	statusCalls int
	statusOut   io.Writer
	statusJSON  []bool
	statusErr   error

	installedLevels []service.Level
	installed       map[service.Level]bool
	installedErr    error

	auditCalls int
	auditOut   io.Writer
	auditLimit uint32
	auditJSON  bool
	auditErr   error

	configGetCalls      []configGetCall
	configGetErr        error
	configSetCalls      []configSetCall
	configSetErr        error
	setOnlineCalls      []setOnlineCall
	setOnlineErr        error
	pairingKeyCalls     []io.Writer
	pairingKeyJSON      []bool
	pairingKeyLifetimes []time.Duration
	pairingKeyErr       error
	peerListCalls       []io.Writer
	peerListJSON        []bool
	peerListSel         []termcmd.Selector
	peerListErr         error
	peerConnectCalls    []peerConnectCall
	peerConnectErr      error
	peerRedialCalls     []peerRedialCall
	peerRedialErr       error
	peerDisconnectCalls []string
	peerDisconnectOut   []io.Writer
	peerDisconnectSel   []termcmd.Selector
	peerDisconnectErr   error
	peerNames           []string
	peerNamesErr        error
	peerNamesCalls      int
	cardExportCalls     []cardExportCall
	cardExportErr       error
	peerAddCalls        []peerAddCall
	peerAddErr          error
}

func (s *termcmdStub) deps() deps {
	return deps{
		euid: func() int {
			if s.euid != nil {
				return s.euid()
			}
			return 1000
		},
		runStatus: func(_ context.Context, stdout io.Writer, asJSON bool) error {
			s.statusCalls++
			s.statusOut = stdout
			s.statusJSON = append(s.statusJSON, asJSON)
			return s.statusErr
		},
		serviceInstalled: func(level service.Level) (bool, error) {
			s.installedLevels = append(s.installedLevels, level)
			if s.installedErr != nil {
				return false, s.installedErr
			}
			return s.installed[level], nil
		},
		runAudit: func(_ context.Context, stdout io.Writer, limit uint32, asJSON bool) error {
			s.auditCalls++
			s.auditOut = stdout
			s.auditLimit = limit
			s.auditJSON = asJSON
			return s.auditErr
		},
		runConfigGet: func(_ context.Context, sel termcmd.Selector, key string, stdout io.Writer, asJSON bool) error {
			s.configGetCalls = append(s.configGetCalls, configGetCall{sel: sel, key: key, out: stdout, asJSON: asJSON})
			return s.configGetErr
		},
		runConfigSet: func(_ context.Context, sel termcmd.Selector, key, value string, stdout io.Writer) error {
			s.configSetCalls = append(s.configSetCalls, configSetCall{sel: sel, key: key, value: value, out: stdout})
			return s.configSetErr
		},
		runSetOnline: func(_ context.Context, online bool, stdout io.Writer) error {
			s.setOnlineCalls = append(s.setOnlineCalls, setOnlineCall{online: online, out: stdout})
			return s.setOnlineErr
		},
		runPairingKeyCreate: func(_ context.Context, lifetime time.Duration, stdout io.Writer, asJSON bool) error {
			s.pairingKeyCalls = append(s.pairingKeyCalls, stdout)
			s.pairingKeyJSON = append(s.pairingKeyJSON, asJSON)
			s.pairingKeyLifetimes = append(s.pairingKeyLifetimes, lifetime)
			return s.pairingKeyErr
		},
		runPeerList: func(_ context.Context, sel termcmd.Selector, stdout io.Writer, asJSON bool) error {
			s.peerListCalls = append(s.peerListCalls, stdout)
			s.peerListJSON = append(s.peerListJSON, asJSON)
			s.peerListSel = append(s.peerListSel, sel)
			return s.peerListErr
		},
		runPeerConnect: func(_ context.Context, address, key string, stdout io.Writer, asJSON bool) error {
			s.peerConnectCalls = append(s.peerConnectCalls, peerConnectCall{
				address: address, key: key, out: stdout, json: asJSON,
			})
			return s.peerConnectErr
		},
		runPeerRedial: func(_ context.Context, broker string, stdout io.Writer, asJSON bool) error {
			s.peerRedialCalls = append(s.peerRedialCalls, peerRedialCall{
				broker: broker, out: stdout, json: asJSON,
			})
			return s.peerRedialErr
		},
		runPeerDisconnect: func(_ context.Context, sel termcmd.Selector, broker string, stdout io.Writer) error {
			s.peerDisconnectCalls = append(s.peerDisconnectCalls, broker)
			s.peerDisconnectOut = append(s.peerDisconnectOut, stdout)
			s.peerDisconnectSel = append(s.peerDisconnectSel, sel)
			return s.peerDisconnectErr
		},
		findBroker: s.findBroker,
		openDir:    s.openDir,
		initDir: func(dir, alias string) (string, error) {
			s.initCalls = append(s.initCalls, initCall{dir: dir, alias: alias})
			if s.initDir != nil {
				return s.initDir(dir, alias)
			}
			return "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff", nil
		},
		peerNames: func(context.Context) ([]string, error) {
			s.peerNamesCalls++
			return s.peerNames, s.peerNamesErr
		},
		runCardExport: func(_ context.Context, sel termcmd.Selector, stdout io.Writer, asJSON bool) error {
			s.cardExportCalls = append(s.cardExportCalls, cardExportCall{sel: sel, out: stdout, json: asJSON})
			return s.cardExportErr
		},
		runPeerAdd: func(_ context.Context, sel termcmd.Selector, card, role string, stdout io.Writer, asJSON bool) error {
			s.peerAddCalls = append(s.peerAddCalls, peerAddCall{sel: sel, card: card, role: role, out: stdout, json: asJSON})
			return s.peerAddErr
		},
	}
}

func newTermcmdApp(s *termcmdStub) (*app, *bytes.Buffer, *bytes.Buffer) {
	stdout := new(bytes.Buffer)
	stderr := new(bytes.Buffer)
	return &app{stdout: stdout, stderr: stderr, deps: s.deps()}, stdout, stderr
}

func runService(a *app, args ...string) int {
	return a.runBroker(context.Background(), args)
}

// TestStatusCallsRunner checks that service status reaches the runner with the
// standard output writer.
func TestStatusCallsRunner(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "status"); got != exitOK {
		t.Fatalf("service status returned %d, want %d", got, exitOK)
	}
	if stub.statusCalls != 1 {
		t.Fatalf("runStatus called %d times, want 1", stub.statusCalls)
	}
	if stub.statusOut != stdout {
		t.Fatalf("runStatus got writer %T, want app.stdout", stub.statusOut)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestStatusErrorExitsOne checks that a status error writes one line and exits
// 1.
func TestStatusErrorExitsOne(t *testing.T) {
	stub := &termcmdStub{statusErr: errors.New("permission_denied: x")}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "status"); got != exitFailure {
		t.Fatalf("service status returned %d, want %d", got, exitFailure)
	}
	if want := "peers-broker status: permission_denied: x\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

// TestStatusDiagnosticsOnlyExitsOne checks that a diagnostics-only status fails
// without adding a line to either stream.
func TestStatusDiagnosticsOnlyExitsOne(t *testing.T) {
	stub := &termcmdStub{statusErr: termcmd.ErrDiagnosticsOnly}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "status"); got != exitFailure {
		t.Fatalf("service status returned %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty; the runner wrote the status itself", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

// TestStatusNoBrokerShowsBrokerServices checks each form written when no Broker
// runs, with exit 1, nothing on standard error and only the levels whose state
// matters queried.
func TestStatusNoBrokerShowsBrokerServices(t *testing.T) {
	const (
		userForm   = "Broker service, user level\n  state:        installed, not running; start it with peers-broker start\n"
		systemForm = "Broker service, system level\n  state:        installed, not running; start it with sudo peers-broker start\n"
		noneForm   = "No Broker service is installed at the user or system level; install one with peers-broker install.\n"
		rootNone   = "No Broker service is installed at the system level; install one with peers-broker install.\n"
	)
	tests := []struct {
		name        string
		euid        int
		installed   map[service.Level]bool
		wantOut     string
		wantQueries []service.Level
	}{
		{"user level installed", 1000, map[service.Level]bool{service.LevelUser: true}, userForm, []service.Level{service.LevelUser}},
		{"only the system level installed", 1000, map[service.Level]bool{service.LevelSystem: true}, systemForm, []service.Level{service.LevelUser, service.LevelSystem}},
		{"no service installed", 1000, nil, noneForm, []service.Level{service.LevelUser, service.LevelSystem}},
		{"root with the system level installed", 0, map[service.Level]bool{service.LevelSystem: true}, systemForm, []service.Level{service.LevelSystem}},
		{"root with no service installed", 0, nil, rootNone, []service.Level{service.LevelSystem}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{
				euid:      func() int { return tc.euid },
				installed: tc.installed,
				statusErr: localclient.ErrNoBroker,
			}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := runService(a, "status"); got != exitFailure {
				t.Fatalf("service status returned %d, want %d", got, exitFailure)
			}
			if stdout.String() != tc.wantOut {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.wantOut)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
			if !slices.Equal(stub.installedLevels, tc.wantQueries) {
				t.Fatalf("installed query levels = %v, want %v", stub.installedLevels, tc.wantQueries)
			}
		})
	}
}

// TestStatusNoBrokerInstalledQueryErrorFails checks that an error from either
// installed-service query fails the command with that error.
func TestStatusNoBrokerInstalledQueryErrorFails(t *testing.T) {
	queryErr := errors.New("cannot inspect the unit")
	for _, tc := range []struct {
		name string
		euid int
	}{
		{"user level query", 1000},
		{"system level query", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{
				euid:         func() int { return tc.euid },
				installedErr: queryErr,
				statusErr:    localclient.ErrNoBroker,
			}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := runService(a, "status"); got != exitFailure {
				t.Fatalf("service status returned %d, want %d", got, exitFailure)
			}
			if want := "peers-broker status: cannot inspect the unit\n"; stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

// TestStatusNoPermissionReportsDenial checks that a system socket this account
// may not connect to is reported as a denial, not as a stopped service, with no
// installed-service query.
func TestStatusNoPermissionReportsDenial(t *testing.T) {
	const socket = "/run/peers/broker.sock"
	denied := &localclient.NoPermissionError{Path: socket, Kind: localclient.KindSystem}
	stub := &termcmdStub{
		euid:      func() int { return 1000 },
		statusErr: fmt.Errorf("cannot reach the Broker: %w", denied),
	}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "status"); got != exitFailure {
		t.Fatalf("service status returned %d, want %d", got, exitFailure)
	}
	want := "Broker service, system level\n  state:        cannot reach the system Broker at " + socket + ": permission denied\n"
	if stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
	if len(stub.installedLevels) != 0 {
		t.Fatalf("installed query levels = %v, want none", stub.installedLevels)
	}
}

// TestStatusJSONPassesTheFlag checks that --json reaches the runner and that a
// run without it passes false.
func TestStatusJSONPassesTheFlag(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want bool
	}{
		{"without --json", []string{"status"}, false},
		{"with --json", []string{"status", "--json"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, _, _ := newTermcmdApp(stub)

			if got := runService(a, tc.args...); got != exitOK {
				t.Fatalf("service status returned %d, want %d", got, exitOK)
			}
			if len(stub.statusJSON) != 1 || stub.statusJSON[0] != tc.want {
				t.Fatalf("runStatus JSON flags = %v, want [%v]", stub.statusJSON, tc.want)
			}
		})
	}
}

// TestStatusJSONFlagRegistered checks the --json flag the reference page reads.
func TestStatusJSONFlagRegistered(t *testing.T) {
	a, _, _ := newTermcmdApp(&termcmdStub{})
	commands := []struct {
		name string
		cmd  *cobra.Command
	}{
		{"peers-broker status", a.serviceStatusBrokerCommand()},
		{"peers-relay status", a.serviceStatusRelayCommand()},
	}
	for _, tc := range commands {
		flag := tc.cmd.Flags().Lookup("json")
		if flag == nil {
			t.Fatalf("%s has no --json flag", tc.name)
		}
		if want := "print the result as one JSON document"; flag.Usage != want {
			t.Fatalf("%s --json usage = %q, want %q", tc.name, flag.Usage, want)
		}
		if !strings.HasPrefix(flag.DefValue, "false") {
			t.Fatalf("%s --json default = %q, want false", tc.name, flag.DefValue)
		}
	}
}

// TestStatusJSONNoBroker checks the document of each state where no Broker
// answered, with exit 1, nothing on standard error and the levels the text form
// queries.
func TestStatusJSONNoBroker(t *testing.T) {
	tests := []struct {
		name        string
		euid        int
		installed   map[service.Level]bool
		wantOut     string
		wantQueries []service.Level
	}{
		{
			"user level installed", 1000,
			map[service.Level]bool{service.LevelUser: true},
			`{"format":1,"service":"broker","level":"user","state":"not_running"}` + "\n",
			[]service.Level{service.LevelUser},
		},
		{
			"only the system level installed", 1000,
			map[service.Level]bool{service.LevelSystem: true},
			`{"format":1,"service":"broker","level":"system","state":"not_running"}` + "\n",
			[]service.Level{service.LevelUser, service.LevelSystem},
		},
		{
			"no service installed", 1000,
			nil,
			`{"format":1,"service":"broker","level":"user","state":"not_installed"}` + "\n",
			[]service.Level{service.LevelUser, service.LevelSystem},
		},
		{
			"root with the system level installed", 0,
			map[service.Level]bool{service.LevelSystem: true},
			`{"format":1,"service":"broker","level":"system","state":"not_running"}` + "\n",
			[]service.Level{service.LevelSystem},
		},
		{
			"root with no service installed", 0,
			nil,
			`{"format":1,"service":"broker","level":"system","state":"not_installed"}` + "\n",
			[]service.Level{service.LevelSystem},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{
				euid:      func() int { return tc.euid },
				installed: tc.installed,
				statusErr: localclient.ErrNoBroker,
			}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := runService(a, "status", "--json"); got != exitFailure {
				t.Fatalf("service status returned %d, want %d", got, exitFailure)
			}
			if stdout.String() != tc.wantOut {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.wantOut)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
			if !slices.Equal(stub.installedLevels, tc.wantQueries) {
				t.Fatalf("installed query levels = %v, want %v", stub.installedLevels, tc.wantQueries)
			}
		})
	}
}

// TestStatusJSONNoPermission checks the document of a denied socket: the level
// of the denial and no other statement.
func TestStatusJSONNoPermission(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind localclient.Kind
		want string
	}{
		{"system socket", localclient.KindSystem, `{"format":1,"service":"broker","level":"system","state":"no_permission"}` + "\n"},
		{"user socket", localclient.KindUser, `{"format":1,"service":"broker","level":"user","state":"no_permission"}` + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			denied := &localclient.NoPermissionError{Path: "/run/peers/broker.sock", Kind: tc.kind}
			stub := &termcmdStub{statusErr: fmt.Errorf("cannot reach the Broker: %w", denied)}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := runService(a, "status", "--json"); got != exitFailure {
				t.Fatalf("service status returned %d, want %d", got, exitFailure)
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
			if len(stub.installedLevels) != 0 {
				t.Fatalf("installed query levels = %v, want none", stub.installedLevels)
			}
		})
	}
}

// TestStatusJSONErrorWritesNothing checks that a failing run keeps its standard
// error line and exit code and writes nothing to standard output in JSON mode.
func TestStatusJSONErrorWritesNothing(t *testing.T) {
	stub := &termcmdStub{statusErr: errors.New("permission_denied: x")}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "status", "--json"); got != exitFailure {
		t.Fatalf("service status returned %d, want %d", got, exitFailure)
	}
	if want := "peers-broker status: permission_denied: x\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

// TestStatusJSONUsageErrors checks that --json changes no usage error: an
// unknown flag and a positional argument both exit 2 before the runner.
func TestStatusJSONUsageErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		item string
	}{
		{"unknown flag", []string{"status", "--json", "--bogus"}, "unknown flag: --bogus"},
		{"positional argument", []string{"status", "--json", "x"}, `unexpected argument "x"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, stdout, stderr := newTermcmdApp(stub)

			if got := runService(a, tc.args...); got != exitUsage {
				t.Fatalf("service status returned %d, want %d", got, exitUsage)
			}
			if stub.statusCalls != 0 {
				t.Fatalf("runStatus called %d times, want 0", stub.statusCalls)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if want := usageDiagnostic("peers-broker status", tc.item); stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
		})
	}
}

// TestNoBrokerErrorOtherCommandsUnchanged checks that only service status
// handles the no-Broker error; every other Broker-facing command reports it on
// standard error.
func TestNoBrokerErrorOtherCommandsUnchanged(t *testing.T) {
	tests := []struct {
		name string
		prog string
		args []string
		path string
		stub *termcmdStub
	}{
		{"service audit", progname.Broker, []string{"audit"}, "audit", &termcmdStub{auditErr: localclient.ErrNoBroker}},
		{"service online", progname.Broker, []string{"online"}, "online", &termcmdStub{setOnlineErr: localclient.ErrNoBroker}},
		{"service offline", progname.Broker, []string{"offline"}, "offline", &termcmdStub{setOnlineErr: localclient.ErrNoBroker}},
		{"broker list", progname.Client, []string{"broker", "list"}, "broker list", &termcmdStub{peerListErr: localclient.ErrNoBroker}},
		{"broker connect", progname.Client, []string{"broker", "connect", "hostb.example:17443", "--key", "one-time-key"}, "broker connect", &termcmdStub{peerConnectErr: localclient.ErrNoBroker}},
		{"broker disconnect", progname.Client, []string{"broker", "disconnect", "hostB"}, "broker disconnect", &termcmdStub{peerDisconnectErr: localclient.ErrNoBroker}},
		{"key create", progname.Client, []string{"key", "create"}, "key create", &termcmdStub{pairingKeyErr: localclient.ErrNoBroker}},
		{"config get", progname.Broker, []string{"config", "get", "broker.alias"}, "config get", &termcmdStub{configGetErr: localclient.ErrNoBroker}},
		{"config set", progname.Broker, []string{"config", "set", "broker.alias", "x"}, "config set", &termcmdStub{configSetErr: localclient.ErrNoBroker}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, stdout, stderr := newTermcmdApp(tc.stub)

			if got := a.run(context.Background(), tc.prog, tc.args); got != exitFailure {
				t.Fatalf("%v returned %d, want %d", tc.args, got, exitFailure)
			}
			if want := tc.prog + " " + tc.path + ": " + localclient.ErrNoBroker.Error() + "\n"; stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

// TestStatusRejectsUnknownFlag checks that an unknown status flag is a usage
// error before the runner is reached.
func TestStatusRejectsUnknownFlag(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "status", "--bogus"); got != exitUsage {
		t.Fatalf("service status returned %d, want %d", got, exitUsage)
	}
	if stub.statusCalls != 0 {
		t.Fatalf("runStatus called %d times, want 0", stub.statusCalls)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if want := usageDiagnostic("peers-broker status", "unknown flag: --bogus"); stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestStatusRejectsArguments checks that service status rejects a positional
// argument.
func TestStatusRejectsArguments(t *testing.T) {
	stub := &termcmdStub{}
	a, _, stderr := newTermcmdApp(stub)

	if got := runService(a, "status", "x"); got != exitUsage {
		t.Fatalf("service status returned %d, want %d", got, exitUsage)
	}
	if stub.statusCalls != 0 {
		t.Fatalf("runStatus called %d times, want 0", stub.statusCalls)
	}
	if want := usageDiagnostic("peers-broker status", `unexpected argument "x"`); stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestAuditRejectsArguments checks that service audit rejects a positional
// argument.
func TestAuditRejectsArguments(t *testing.T) {
	stub := &termcmdStub{}
	a, _, stderr := newTermcmdApp(stub)

	if got := runService(a, "audit", "x"); got != exitUsage {
		t.Fatalf("service audit returned %d, want %d", got, exitUsage)
	}
	if stub.auditCalls != 0 {
		t.Fatalf("runAudit called %d times, want 0", stub.auditCalls)
	}
	if want := usageDiagnostic("peers-broker audit", `unexpected argument "x"`); stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestAuditLimit checks that --limit is read as a decimal count, with a leading
// zero meaning decimal.
func TestAuditLimit(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want uint32
	}{
		{"default is unlimited", nil, 0},
		{"separate value", []string{"--limit", "5"}, 5},
		{"equals zero", []string{"--limit=0"}, 0},
		{"leading zero is decimal", []string{"--limit", "010"}, 10},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, _, _ := newTermcmdApp(stub)

			if got := runService(a, append([]string{"audit"}, tc.args...)...); got != exitOK {
				t.Fatalf("service audit returned %d, want %d", got, exitOK)
			}
			if stub.auditCalls != 1 {
				t.Fatalf("runAudit called %d times, want 1", stub.auditCalls)
			}
			if stub.auditLimit != tc.want {
				t.Fatalf("runAudit got limit %d, want %d", stub.auditLimit, tc.want)
			}
		})
	}
}

// TestAuditLimitRange checks that an out-of-range, negative or non-numeric
// --limit is a usage error.
func TestAuditLimitRange(t *testing.T) {
	cases := []struct {
		name   string
		args   []string
		prefix string
	}{
		{"above uint32", []string{"--limit", "4294967296"}, "peers-broker audit: "},
		{"negative", []string{"--limit", "-1"}, "peers-broker audit: "},
		{"not a number", []string{"--limit", "x"}, "peers-broker audit: "},
		{"json with not a number", []string{"--json", "--limit", "x"}, "peers-broker audit: "},
		{"single dash", []string{"-limit", "7"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &termcmdStub{}
			a, _, stderr := newTermcmdApp(stub)

			if got := runService(a, append([]string{"audit"}, tc.args...)...); got != exitUsage {
				t.Fatalf("service audit returned %d, want %d", got, exitUsage)
			}
			if stub.auditCalls != 0 {
				t.Fatalf("runAudit called %d times, want 0", stub.auditCalls)
			}
			if tc.prefix != "" && !strings.HasPrefix(stderr.String(), tc.prefix) {
				t.Fatalf("stderr = %q, want it to start with %q", stderr.String(), tc.prefix)
			}
			if stderr.Len() == 0 {
				t.Fatal("stderr is empty, want the reason")
			}
		})
	}
}

// TestAuditJSONFlag checks that --json reaches the runner beside --limit and
// that the flag carries the shared help text.
func TestAuditJSONFlag(t *testing.T) {
	stub := &termcmdStub{}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "audit", "--json", "--limit", "2"); got != exitOK {
		t.Fatalf("service audit returned %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if stub.auditCalls != 1 {
		t.Fatalf("runAudit called %d times, want 1", stub.auditCalls)
	}
	if !stub.auditJSON {
		t.Error("runAudit got asJSON = false, want true")
	}
	if stub.auditLimit != 2 {
		t.Errorf("runAudit got limit %d, want 2", stub.auditLimit)
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}

	root := a.newRootCommandFor(progname.Broker)
	cmd, _, err := root.Find([]string{"audit"})
	if err != nil {
		t.Fatalf("find peers-broker audit: %v", err)
	}
	flag := cmd.Flags().Lookup("json")
	if flag == nil {
		t.Fatal("service audit has no --json flag")
	}
	if flag.Usage != jsonFlagHelp {
		t.Errorf("service audit --json help = %q, want %q", flag.Usage, jsonFlagHelp)
	}
}

// TestAuditJSONErrorExitsOne checks that an audit failure with --json writes
// nothing on standard output and exits 1 with the usual standard error line.
func TestAuditJSONErrorExitsOne(t *testing.T) {
	stub := &termcmdStub{auditErr: errors.New("permission_denied: x")}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "audit", "--json"); got != exitFailure {
		t.Fatalf("service audit returned %d, want %d", got, exitFailure)
	}
	if want := "peers-broker audit: permission_denied: x\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

// TestAuditErrorExitsOne checks that an audit error writes one line and exits 1.
func TestAuditErrorExitsOne(t *testing.T) {
	stub := &termcmdStub{auditErr: errors.New("permission_denied: x")}
	a, stdout, stderr := newTermcmdApp(stub)

	if got := runService(a, "audit"); got != exitFailure {
		t.Fatalf("service audit returned %d, want %d", got, exitFailure)
	}
	if want := "peers-broker audit: permission_denied: x\n"; stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

// TestLevelCommandsUseTheAccountSelector checks that each Broker-facing service
// command reaches its runner through the account selector, with no level
// argument.
func TestLevelCommandsUseTheAccountSelector(t *testing.T) {
	cases := []struct {
		args []string
		run  func(*termcmdStub) int
	}{
		{[]string{"status"}, func(s *termcmdStub) int { return s.statusCalls }},
		{[]string{"audit"}, func(s *termcmdStub) int { return s.auditCalls }},
		{[]string{"online"}, func(s *termcmdStub) int { return len(s.setOnlineCalls) }},
		{[]string{"offline"}, func(s *termcmdStub) int { return len(s.setOnlineCalls) }},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			stub := &termcmdStub{}
			a, _, stderr := newTermcmdApp(stub)
			if got := runService(a, tc.args...); got != exitOK {
				t.Fatalf("service %s = %d, want %d (stderr %q)", strings.Join(tc.args, " "), got, exitOK, stderr)
			}
			if got := tc.run(stub); got != 1 {
				t.Fatalf("runner called %d times, want 1", got)
			}
		})
	}
}

// TestServiceCommandsRejectLevelFlags checks that --system and --user are
// unknown flags on every Broker-facing service command.
func TestServiceCommandsRejectLevelFlags(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"status", []string{"status"}},
		{"audit", []string{"audit"}},
		{"online", []string{"online"}},
		{"offline", []string{"offline"}},
	}
	for _, tc := range cases {
		for _, flag := range []string{"--system", "--user"} {
			t.Run(tc.name+"/"+flag, func(t *testing.T) {
				stub := &termcmdStub{}
				a, _, stderr := newTermcmdApp(stub)

				args := append(append([]string{}, tc.args...), flag)
				if got := runService(a, args...); got != exitUsage {
					t.Fatalf("service %s returned %d, want %d", strings.Join(args, " "), got, exitUsage)
				}
				if want := usageDiagnostic("peers-broker "+tc.args[0], "unknown flag: "+flag); stderr.String() != want {
					t.Fatalf("stderr = %q, want %q", stderr.String(), want)
				}
				if stub.statusCalls != 0 || stub.auditCalls != 0 || len(stub.setOnlineCalls) != 0 {
					t.Fatalf("a runner was called for a usage error")
				}
			})
		}
	}
}
