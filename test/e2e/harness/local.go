package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/internal/testkit/systemtmp"
	"github.com/wangzw/peers/test/e2e/node"
)

type localNode struct {
	t       *testing.T
	name    string
	bin     string
	release string
	root    string
	acct    string
	home    string
	env     BaseEnv

	cleanupOnce sync.Once

	mu            sync.Mutex
	sessions      []*Session
	oracles       []*OracleClient
	oracleClient  *OracleClient
	testAdapters  *node.TestAdapters
	broker        *node.BrokerProc
	brokerLogPath string
	brokers       int
	freeAddrs     map[string]bool
	reservedPorts []int
}

// NewLocalHost starts a node that runs on the test host. Its runtime root,
// account home and system root are fresh temporary directories, so it shares
// neither the account lock nor ~/.peers with the developer or with another
// node, and reads none of the host's system installation. All processes and
// directories are removed when the test ends.
func NewLocalHost(t *testing.T, opts LocalOptions) *Node {
	t.Helper()

	bin := opts.Binary
	release := opts.Release
	if bin == "" {
		bin = BuildBinary(t, runtime.GOOS, runtime.GOARCH, "peers_testenv")
	} else if release == "" {
		release = releaseOfBinary(bin)
	}

	// The root sits under the run's TMPDIR, and only a path whose Broker socket
	// would exceed the length limit falls back to a short directory. The name
	// carries the owner marker, so a cleanup can leave a live suite's root alone
	// and remove one whose owner is gone.
	root := socktest.DirRel(t, "ape2e-"+currentOwner().String()+"-", filepath.Join(runtimeDirName(os.Geteuid()), "broker.sock"))
	acct := systemtmp.Dir(t)
	home := systemtmp.Dir(t)
	// The system level reads its configuration, relay entries, data directory
	// and audit log under this root, so a system installation on the test host
	// never leaks into the node.
	systemRoot := systemtmp.Dir(t)

	l := &localNode{
		t:       t,
		name:    opts.Name,
		bin:     bin,
		release: release,
		root:    root,
		acct:    acct,
		home:    home,
		env: BaseEnv{
			Home:  home,
			Path:  os.Getenv("PATH"),
			Extra: localEnvExtra(root, acct, systemRoot),
		},
		freeAddrs: map[string]bool{},
	}
	l.testAdapters = node.NewTestAdapters(node.TestAdapterSpec{BrokerSocket: l.brokerSocket()}, nil)
	t.Cleanup(l.cleanup)
	return &Node{impl: l}
}

func localEnvExtra(root, acct, systemRoot string) map[string]string {
	extra := map[string]string{
		"PEERS_TEST_RUNTIME_ROOT": root,
		"PEERS_TEST_HOME":         acct,
		"PEERS_TEST_SYSTEM_ROOT":  systemRoot,
		// A host-local node has no control-directory mount, so it has no trust
		// directory and reads only the system bundle.
		"SSL_CERT_DIR": "",
	}
	if coverDir := CoverageDir(); coverDir != "" {
		extra["GOCOVERDIR"] = coverDir
	}
	return extra
}

func (l *localNode) brokerSocket() string {
	return filepath.Join(l.root, runtimeDirName(os.Geteuid()), "broker.sock")
}

// runtimeDirName returns the account component of a runtime directory the way
// the product names it: "root" for uid 0, else the decimal uid. It mirrors
// config's testenv hook, which the Broker under test uses to place its files.
func runtimeDirName(uid int) string {
	if uid == 0 {
		return "root"
	}
	return strconv.Itoa(uid)
}

func (l *localNode) configPath() string {
	return filepath.Join(l.acct, ".peers", "config.yaml")
}

func (l *localNode) relaysPath() string {
	return filepath.Join(l.acct, ".peers", "relays.yaml")
}

func (l *localNode) accountHome() string { return l.acct }

func (l *localNode) freeAddr(t testing.TB) string {
	t.Helper()
	addr, port, err := reservePort(currentOwner())
	if err != nil {
		t.Fatalf("harness: node %s: reserving a free address: %v", l.name, err)
		return ""
	}
	l.mu.Lock()
	l.freeAddrs[addr] = true
	l.reservedPorts = append(l.reservedPorts, port)
	l.mu.Unlock()
	return addr
}

func (l *localNode) writeConfig(t testing.TB, yaml string) {
	t.Helper()
	l.writeConfigFile(t, l.configPath(), yaml)
}

func (l *localNode) writeRelays(t testing.TB, yaml string) {
	t.Helper()
	l.writeConfigFile(t, l.relaysPath(), yaml)
}

// writeConfigFile writes yaml to path in the account's .peers directory,
// creating the directory.
func (l *localNode) writeConfigFile(t testing.TB, path, yaml string) {
	t.Helper()
	dir := filepath.Join(l.acct, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("harness: node %s: creating config dir %s: %v", l.name, dir, err)
		return
	}

	// A Broker may be watching the directory, so write a complete file and
	// rename it into place; a reader never sees a half-written configuration.
	tmp, err := os.CreateTemp(dir, "config-*.yaml")
	if err != nil {
		t.Fatalf("harness: node %s: creating temporary config: %v", l.name, err)
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.WriteString(yaml); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		t.Fatalf("harness: node %s: writing %s: %v", l.name, tmpName, err)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		t.Fatalf("harness: node %s: closing %s: %v", l.name, tmpName, err)
		return
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = os.Remove(tmpName)
		t.Fatalf("harness: node %s: setting mode of %s: %v", l.name, tmpName, err)
		return
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		t.Fatalf("harness: node %s: installing %s: %v", l.name, path, err)
	}
}

func (l *localNode) readConfig(t testing.TB) []byte {
	t.Helper()
	return l.readConfigFile(t, l.configPath())
}

func (l *localNode) readRelays(t testing.TB) []byte {
	t.Helper()
	return l.readConfigFile(t, l.relaysPath())
}

func (l *localNode) readConfigFile(t testing.TB, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("harness: node %s: reading %s: %v", l.name, path, err)
		return nil
	}
	return data
}

func (l *localNode) readConfigMaybe() ([]byte, bool) {
	data, err := os.ReadFile(l.configPath())
	if err != nil {
		return nil, false
	}
	return data, true
}

func (l *localNode) writeFile(t testing.TB, path string, data []byte, mode uint32) {
	t.Helper()
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("harness: node %s: creating the directory of %s: %v", l.name, path, err)
	}
	// Write a complete file and rename it into place so a reader that rereads
	// the file never sees an empty or partial value.
	tmp, err := os.CreateTemp(dir, ".ap-write-*")
	if err != nil {
		t.Fatalf("harness: node %s: creating a temporary file in %s: %v", l.name, dir, err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		t.Fatalf("harness: node %s: writing %s: %v", l.name, tmpName, err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		t.Fatalf("harness: node %s: closing %s: %v", l.name, tmpName, err)
	}
	if err := os.Chmod(tmpName, os.FileMode(mode)); err != nil {
		cleanup()
		t.Fatalf("harness: node %s: setting mode of %s: %v", l.name, tmpName, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		cleanup()
		t.Fatalf("harness: node %s: renaming %s to %s: %v", l.name, tmpName, path, err)
	}
}

func (l *localNode) readFile(t testing.TB, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("harness: node %s: reading %s: %v", l.name, path, err)
		return nil
	}
	return data
}

func (l *localNode) workspace(t testing.TB, kind, origin, projectYAML string) string {
	t.Helper()
	dir := systemtmp.Dir(t)
	env := l.env.Build(map[string]string{"GIT_CONFIG_NOSYSTEM": "1"})
	var (
		path string
		err  error
	)
	switch kind {
	case "git":
		path, err = node.GitWorkspace(dir, origin, env)
	case "project":
		path, err = node.ProjectWorkspace(dir, projectYAML, origin, env)
	case "plain":
		path, err = node.PlainWorkspace(dir)
	default:
		t.Fatalf("harness: node %s: unknown workspace kind %q", l.name, kind)
		return ""
	}
	if err != nil {
		t.Fatalf("harness: node %s: creating a %s workspace: %v", l.name, kind, err)
		return ""
	}
	return path
}

func (l *localNode) exec(t testing.TB, argv []string, env map[string]string) ExecResult {
	t.Helper()
	return l.execWithin(t, argv, env, 0)
}

// binaryPath returns the binary the node runs: the working tree's build, or the
// release binary the caller chose.
func (l *localNode) binaryPath() string { return l.bin }

func (l *localNode) execProgram(t testing.TB, argv []string, program string, env map[string]string) ExecResult {
	t.Helper()
	return l.execWithinProgram(t, argv, program, env, 0)
}

func (l *localNode) execWithin(t testing.TB, argv []string, env map[string]string, timeout time.Duration) ExecResult {
	t.Helper()
	return l.execWithinProgram(t, argv, "", env, timeout)
}

func (l *localNode) execWithinProgram(t testing.TB, argv []string, program string, env map[string]string, timeout time.Duration) ExecResult {
	t.Helper()
	if len(argv) == 0 {
		t.Fatalf("harness: node %s: Exec needs a command", l.name)
		return ExecResult{}
	}

	var ctx context.Context
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), timeout)
		defer cancel()
	} else {
		ctx, cancel = context.WithCancel(context.Background())
		defer cancel()
	}
	var cmd *exec.Cmd
	if program != "" {
		cmd = progname.Command(ctx, argv[0], program, argv[1:]...)
	} else {
		cmd = exec.CommandContext(ctx, argv[0], argv[1:]...)
	}
	cmd.Dir = l.home
	cmd.Env = l.env.Build(env)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	result := ExecResult{}
	err := cmd.Run()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		result.ExitCode = 0
	case errors.As(err, &exitErr):
		result.ExitCode = exitErr.ExitCode()
	case ctx.Err() != nil:
		t.Fatalf("harness: node %s: %v did not finish within %s", l.name, argv, timeout)
	default:
		t.Fatalf("harness: node %s: running %v: %v", l.name, argv, err)
	}
	result.Stdout = stdout.String()
	result.Stderr = stderr.String()
	return result
}

// sessionMCPArgs returns the mcp arguments for a session on spec. An override
// path runs the working tree's binary, whose mcp subcommand accepts
// --agent-type; otherwise the node's release decides.
func (l *localNode) sessionMCPArgs(spec SessionSpec) []string {
	if spec.Codex != nil {
		return node.CodexMCPArgs()
	}
	agentType := "claude-code"
	if spec.Opencode != nil {
		agentType = "opencode"
	}
	if spec.Path != "" {
		return node.MCPArgsFor("", agentType)
	}
	return node.MCPArgsFor(l.release, agentType)
}

func (l *localNode) startSession(tb testing.TB, spec SessionSpec) *Session {
	tb.Helper()

	// StartSession completes the MCP initialize handshake before it returns;
	// the deadline is the startup allowance, not the project-wide test wait.
	ctx, cancel := context.WithTimeout(context.Background(), sessionStartBound)
	defer cancel()

	session, err := node.StartSession(ctx, tb, l.env, node.MCPCommand{Path: binaryPath(l.bin, spec.Path), Args: l.sessionMCPArgs(spec)}, withStallDumpEnv(spec))
	if err != nil {
		tb.Fatalf("harness: node %s: starting session %s: %v", l.name, spec.Name, err)
		return nil
	}

	s := &Session{
		name: spec.Name,
		impl: &localSession{name: spec.Name, session: session, node: l, tb: tb},
	}
	l.mu.Lock()
	l.sessions = append(l.sessions, s)
	l.mu.Unlock()
	return s
}

func (l *localNode) startTestAdapter(tb testing.TB) *TestAdapter {
	tb.Helper()
	id := l.testAdapters.Start(node.TestAdapterSpec{})
	if id == "" {
		tb.Fatalf("harness: node %s: starting a test adapter: the adapter set is closed", l.name)
		return nil
	}
	adapter, err := l.testAdapters.Get(id)
	if err != nil {
		tb.Fatalf("harness: node %s: starting a test adapter: %v", l.name, err)
		return nil
	}
	started := &TestAdapter{impl: &localTestAdapter{set: l.testAdapters, id: id, adapter: adapter}}
	tb.Cleanup(func() { started.Stop(tb) })
	return started
}

func (l *localNode) tryStartSession(spec SessionSpec) (*Session, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sessionStartBound)
	defer cancel()

	tb := &deferredTB{TB: l.t}
	var (
		session  *node.Session
		startErr error
	)
	if err := node.Guard(func() {
		session, startErr = node.StartSession(ctx, tb, l.env, node.MCPCommand{Path: binaryPath(l.bin, spec.Path), Args: l.sessionMCPArgs(spec)}, withStallDumpEnv(spec))
	}); err != nil {
		return nil, fmt.Errorf("harness: node %s: starting session %s: %w", l.name, spec.Name, err)
	}
	if startErr != nil {
		return nil, fmt.Errorf("harness: node %s: starting session %s: %w", l.name, spec.Name, startErr)
	}
	if errs := tb.TakeErrors(); len(errs) > 0 {
		return nil, fmt.Errorf("harness: node %s: starting session %s: %s", l.name, spec.Name, strings.Join(errs, "; "))
	}

	s := &Session{
		name: spec.Name,
		impl: &localSession{name: spec.Name, session: session, node: l, tb: tb, deferred: tb},
	}
	l.mu.Lock()
	l.sessions = append(l.sessions, s)
	l.mu.Unlock()
	return s, nil
}

func (l *localNode) startChat(tb testing.TB, spec ChatSpec) *Chat {
	tb.Helper()
	proc, err := node.StartChat(l.env, node.ChatCommand{Path: l.bin, Args: []string{"chat"}}, node.ChatSpec{
		Args:     spec.Args,
		Workdir:  spec.Workdir,
		Terminal: spec.Terminal,
		Env:      spec.Env,
	})
	if err != nil {
		tb.Fatalf("harness: node %s: starting chat: %v", l.name, err)
		return nil
	}
	return &Chat{name: "peers chat", impl: &localChat{proc: proc}, pid: proc.PID()}
}

// startProgram runs an arbitrary long-lived program on the host-local node.
func (l *localNode) startProgram(tb testing.TB, spec ProgramSpec) *Chat {
	tb.Helper()
	proc, err := node.StartChat(l.env, node.ChatCommand{Path: spec.Path}, node.ChatSpec{
		Args:    spec.Args,
		Workdir: spec.Workdir,
		Env:     spec.Env,
	})
	if err != nil {
		tb.Fatalf("harness: node %s: starting %s: %v", l.name, spec.Path, err)
		return nil
	}
	return &Chat{name: filepath.Base(spec.Path), impl: &localChat{proc: proc}, pid: proc.PID()}
}

func (l *localNode) terminalRun(tb testing.TB, spec TerminalRunSpec) TerminalRunResult {
	tb.Helper()
	proc, err := node.StartChat(l.env, node.ChatCommand{Path: l.bin, Args: spec.Args}, node.ChatSpec{
		Terminal: true,
		Workdir:  spec.Workdir,
		Env:      spec.Env,
	})
	if err != nil {
		tb.Fatalf("harness: node %s: starting a terminal command: %v", l.name, err)
		return TerminalRunResult{}
	}
	defer proc.Kill()
	bound := spec.Timeout
	if bound <= 0 {
		bound = EventTimeout
	}
	if spec.Prompt != "" {
		deadline := time.Now().Add(bound)
		for !strings.Contains(proc.StderrText(), spec.Prompt) {
			if time.Now().After(deadline) {
				tb.Fatalf("harness: node %s: the command did not write the prompt %q: %q", l.name, spec.Prompt, proc.StderrText())
			}
			time.Sleep(10 * time.Millisecond)
		}
		// The prompt is written before the command turns echo off, so input
		// written as soon as the prompt appears can still be echoed. Wait for the
		// echo flag to clear before typing anything.
		if !proc.WaitEchoOff(bound) {
			tb.Fatalf("harness: node %s: the command did not turn echo off after its prompt %q", l.name, spec.Prompt)
		}
	}
	for _, line := range spec.Lines {
		if err := proc.WriteLine(line); err != nil {
			tb.Fatalf("harness: node %s: writing to the terminal: %v", l.name, err)
		}
	}
	if err := proc.CloseInput(); err != nil {
		tb.Fatalf("harness: node %s: closing the terminal input: %v", l.name, err)
	}
	exit, stderr, err := proc.Wait(bound)
	if err != nil {
		tb.Fatalf("harness: node %s: waiting for the terminal command: %v", l.name, err)
	}
	return TerminalRunResult{ExitCode: exit, Output: strings.Join(proc.Lines(), "\n"), Stderr: stderr}
}

type deferredTB struct {
	testing.TB

	mu   sync.Mutex
	errs []string
}

func (d *deferredTB) Helper() {}

func (d *deferredTB) Errorf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	d.mu.Lock()
	d.errs = append(d.errs, msg)
	d.mu.Unlock()
}

func (d *deferredTB) Fatalf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	d.mu.Lock()
	d.errs = append(d.errs, msg)
	d.mu.Unlock()
	panic(node.FatalError{Msg: msg})
}

// TakeErrors returns the recorded failures and forgets them.
func (d *deferredTB) TakeErrors() []string {
	d.mu.Lock()
	errs := d.errs
	d.errs = nil
	d.mu.Unlock()
	return errs
}

type localSession struct {
	name    string
	session *node.Session
	node    *localNode
	tb      testing.TB
	// deferred carries the failures fakesession reports when the session was
	// started through TryStartSession. A session started on the test goroutine
	// reports them through the real testing.T immediately.
	deferred *deferredTB

	stallMu    sync.Mutex
	stalledPID int
}

// callErrWithin runs one tool call. armStall arms the stall watchdog for it;
// only a call whose stall already fails the test is armed (a single
// Session.Call and a ConsistentlyPoll sample), never one that a later poll can
// absorb. dumpDeadline bounds the watchdog's dump when armStall is set.
func (s *localSession) callErrWithin(bound time.Duration, dumpDeadline time.Time, opencodeSession, tool string, args map[string]any, armStall bool) (Result, error) {
	ctx := context.Background()
	if bound > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, bound)
		defer cancel()
	}
	stopWatch := s.armStallWatch(bound, dumpDeadline, armStall)
	var result node.ToolResult
	var err error
	if opencodeSession == "" {
		result, err = s.session.Call(ctx, tool, args)
	} else {
		result, err = s.session.CallAs(ctx, opencodeSession, tool, args)
	}
	stalled := stopWatch()
	if err != nil {
		if stalled {
			return Result{}, fmt.Errorf("%sharness: session %s: calling %s: the MCP server was still in the call at %s of its %s bound: %w", stallStatePrefix, s.name, tool, stallWatchdogDelay(bound), bound, err)
		}
		return Result{}, fmt.Errorf("harness: session %s: calling %s: %w", s.name, tool, err)
	}
	return Result{ToolResult: result}, nil
}

// stallWatchdogDelay returns how long one call bounded by bound may run before
// the watchdog dumps the MCP server's diagnostics, and zero when the call is too
// short to watch. The trigger sits pollBoundMargin/2 before the bound: after the
// product's own latest end of a call (its handler timeout plus update hint,
// which the bound mirrors with one full margin) and before the call is cut off.
func stallWatchdogDelay(bound time.Duration) time.Duration {
	delay := bound - pollBoundMargin/2
	if delay <= 0 {
		return 0
	}
	return delay
}

// armStallWatch starts the stall watchdog for one call, when armStall is set,
// and returns a function that stops it and reports whether it fired. That
// function waits for the dump to finish logging, so the test cannot end under a
// late Logf. dumpDeadline bounds how long the dump may take, which is the
// sample window's deadline when the call runs inside a ConsistentlyPoll sample.
func (s *localSession) armStallWatch(bound time.Duration, dumpDeadline time.Time, armStall bool) func() bool {
	if !armStall {
		return func() bool { return false }
	}
	delay := stallWatchdogDelay(bound)
	if delay == 0 {
		return func() bool { return false }
	}
	done := make(chan struct{})
	var fired atomic.Bool
	var running sync.WaitGroup
	running.Add(1)
	go func() {
		defer running.Done()
		runStallWatch(delay, done, func() {
			fired.Store(true)
			s.dumpStall(dumpDeadline)
		})
	}()
	return func() bool {
		close(done)
		running.Wait()
		return fired.Load()
	}
}

// runStallWatch calls dump when delay elapses before done closes, and reports
// whether it did.
func runStallWatch(delay time.Duration, done <-chan struct{}, dump func()) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-done:
		return false
	case <-timer.C:
		dump()
		return true
	}
}

// dumpStall writes the MCP server's /proc state and its goroutine dump to the
// test log. The /proc read comes before SIGQUIT, which ends the process. One
// dump is taken per MCP server process, so concurrent stalled calls do not send
// a second signal to a pid that may no longer be the server. dumpDeadline
// bounds the dump, so a slow host that writes it late is still reported.
func (s *localSession) dumpStall(dumpDeadline time.Time) {
	pid := s.session.MCPPID()
	if pid <= 0 {
		s.tb.Logf("harness: session %s: stall watchdog: the session has no MCP server process", s.name)
		return
	}
	s.stallMu.Lock()
	dumped := s.stalledPID == pid
	s.stalledPID = pid
	s.stallMu.Unlock()
	if dumped {
		return
	}

	states, err := readProcStateDir(fmt.Sprintf("/proc/%d", pid))
	if err != nil {
		s.tb.Logf("harness: session %s: stall watchdog: reading /proc/%d: %v", s.name, pid, err)
	}
	if states != "" {
		s.tb.Logf("harness: session %s: MCP server process %d state at the stall:\n%s", s.name, pid, states)
	}
	stack := s.session.MCPStackUntil(dumpDeadline)
	s.tb.Logf("harness: session %s: MCP server dump after SIGQUIT (GOTRACEBACK=crash):\n%s", s.name, quitDumpAll([]byte(stack)))
}

// withStallDumpEnv returns spec with GOTRACEBACK=crash on Linux, where it makes
// SIGQUIT relay to every thread and catches a goroutine busy on another thread
// that GOTRACEBACK=system reports only as "stack unavailable". Other platforms
// keep the default level, whose dump already lists every goroutine. A value the
// caller set wins.
func withStallDumpEnv(spec SessionSpec) SessionSpec {
	env := make(map[string]string, len(spec.Env)+1)
	for name, value := range spec.Env {
		env[name] = value
	}
	if _, ok := env["GOTRACEBACK"]; !ok && runtime.GOOS == "linux" {
		env["GOTRACEBACK"] = "crash"
	}
	spec.Env = env
	return spec
}

var procStateNames = map[string]string{
	"R": "running",
	"S": "sleeping",
	"D": "uninterruptible",
	"T": "stopped",
	"t": "tracing",
	"Z": "zombie",
	"X": "dead",
	"I": "idle",
}

// readProcStateDir returns the state and thread-count lines of dir's status
// file and one line per entry of dir/task, dir being a /proc/<pid> directory.
// Each thread line carries its state, command name, wait channel and syscall
// file, the last of which shows the system call a thread is in or "running".
// A platform without /proc returns an error, which the caller logs instead of
// the states.
func readProcStateDir(dir string) (string, error) {
	status, err := os.ReadFile(filepath.Join(dir, "status"))
	if err != nil {
		return "", err
	}
	var b strings.Builder
	for _, line := range strings.Split(string(status), "\n") {
		if strings.HasPrefix(line, "State:") || strings.HasPrefix(line, "Threads:") {
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}

	tasks, err := os.ReadDir(filepath.Join(dir, "task"))
	if err != nil {
		return b.String(), err
	}
	names := make([]string, 0, len(tasks))
	for _, task := range tasks {
		if task.IsDir() {
			names = append(names, task.Name())
		}
	}
	sort.Strings(names)
	for _, name := range names {
		stat, err := os.ReadFile(filepath.Join(dir, "task", name, "stat"))
		if err != nil {
			fmt.Fprintf(&b, "thread %s: reading stat: %v\n", name, err)
			continue
		}
		comm, state := procStatCommState(string(stat))
		line := fmt.Sprintf("thread %s: state %s comm %q", name, procStateLabel(state), comm)
		if wchan, err := os.ReadFile(filepath.Join(dir, "task", name, "wchan")); err == nil {
			if text := strings.TrimSpace(string(wchan)); text != "" {
				line += " wchan " + text
			}
		}
		if sc, err := os.ReadFile(filepath.Join(dir, "task", name, "syscall")); err == nil {
			if text := strings.TrimSpace(string(sc)); text != "" {
				line += " syscall " + text
			}
		}
		b.WriteString(line + "\n")
	}
	return b.String(), nil
}

func procStateLabel(state string) string {
	if name := procStateNames[state]; name != "" {
		return state + " (" + name + ")"
	}
	return state
}

// procStatCommState returns the command name and state letter from a
// /proc/<pid>/stat line. The command name is parenthesised and may itself
// contain spaces and parentheses, so it is bounded by the last ')'.
func procStatCommState(stat string) (comm, state string) {
	open := strings.IndexByte(stat, '(')
	end := strings.LastIndexByte(stat, ')')
	if open < 0 || end < open {
		return "", "?"
	}
	comm = stat[open+1 : end]
	rest := strings.Fields(stat[end+1:])
	if len(rest) == 0 {
		return comm, "?"
	}
	return comm, rest[0]
}

func (s *localSession) mcpLogTail(lines int) (string, bool) { return s.session.MCPLogTail(lines) }

func (s *localSession) mcpStack(t testing.TB) string {
	t.Helper()
	return s.session.MCPStack()
}

func (s *localSession) logBrokerStack(t testing.TB) string {
	t.Helper()
	if s.node == nil {
		return "no node is attached to session " + s.name
	}
	return s.node.brokerStack(t)
}

func (s *localSession) tools(t testing.TB) []node.ToolInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testWaitBound)
	defer cancel()
	tools, err := s.session.Tools(ctx)
	if err != nil {
		t.Fatalf("harness: session %s: listing tools: %v", s.name, err)
		return nil
	}
	return tools
}

func (s *localSession) instructions(t testing.TB) string {
	t.Helper()
	text, err := s.session.Instructions()
	if err != nil {
		t.Fatalf("harness: session %s: reading the initialize instructions: %v", s.name, err)
		return ""
	}
	return text
}

func (s *localSession) stopMCP(t testing.TB, sig syscall.Signal) int {
	t.Helper()
	code, err := s.session.StopMCP(sig)
	if err != nil {
		t.Fatalf("harness: session %s: stopping the MCP server process: %v", s.name, err)
		return -1
	}
	return code
}

func (s *localSession) restartMCP(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sessionStartBound)
	defer cancel()
	if err := s.session.RestartMCP(ctx); err != nil {
		t.Fatalf("harness: session %s: restarting the MCP server process: %v", s.name, err)
	}
}

func (s *localSession) startExtraMCP(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sessionStartBound)
	defer cancel()
	if _, err := s.session.StartExtraMCP(ctx); err != nil {
		t.Fatalf("harness: session %s: starting an extra MCP server process: %v", s.name, err)
	}
}

func (s *localSession) inboxConnections(t testing.TB) int {
	t.Helper()
	count, err := s.session.InboxConnections()
	if err != nil {
		t.Fatalf("harness: session %s: counting inbox connections: %v", s.name, err)
		return 0
	}
	return count
}

func (s *localSession) fake() FakeSession { return s.session.Fake() }

func (s *localSession) takeFakeErrors(t testing.TB) []error {
	t.Helper()
	return s.session.Fake().TakeErrors()
}

func (s *localSession) end() error {
	fakeErrs := s.session.Fake().TakeErrors()
	err := s.session.End()
	if s.deferred != nil {
		if errs := s.deferred.TakeErrors(); len(errs) > 0 {
			fakeErrs = append(fakeErrs, stringErrors(errs)...)
		}
	}
	if len(fakeErrs) > 0 {
		background := fmt.Errorf("harness: session %s: simulated session failures: %s", s.name, joinErrors(fakeErrs))
		if err == nil {
			return background
		}
		return fmt.Errorf("%v; %w", err, background)
	}
	return err
}

func stringErrors(messages []string) []error {
	errs := make([]error, 0, len(messages))
	for _, message := range messages {
		errs = append(errs, errors.New(message))
	}
	return errs
}

func joinErrors(errs []error) string {
	parts := make([]string, 0, len(errs))
	for _, err := range errs {
		parts = append(parts, err.Error())
	}
	return strings.Join(parts, "; ")
}

func (l *localNode) cleanup() {
	l.cleanupOnce.Do(func() {
		l.mu.Lock()
		sessions := l.sessions
		l.sessions = nil
		broker := l.broker
		l.broker = nil
		oracles := l.oracles
		l.oracles = nil
		ports := l.reservedPorts
		l.reservedPorts = nil
		l.mu.Unlock()

		for _, s := range sessions {
			if err := s.endIfNotEnded(); err != nil {
				l.t.Errorf("harness: node %s: ending session %s: %v", l.name, s.name, err)
			}
		}
		l.testAdapters.Close()
		for _, o := range oracles {
			o.close()
		}
		if broker != nil {
			terminateBroker(broker)
		}

		l.killProcesses()

		// Collect the logs before the runtime root and the home directories
		// are removed. Only a failed test needs them.
		if l.t.Failed() {
			l.collectArtifacts()
		}

		// The ports are free once the processes are gone, so another suite may
		// take them.
		releasePorts(ports, currentOwner())

		if err := os.RemoveAll(l.root); err != nil {
			l.t.Errorf("harness: node %s: removing runtime root %s: %v", l.name, l.root, err)
		}
	})
}

func terminateBroker(b *node.BrokerProc) {
	_ = b.Signal(syscall.SIGTERM)
	if _, err := b.Wait(2 * time.Second); err == nil {
		return
	}
	_ = b.Signal(syscall.SIGKILL)
	_, _ = b.Wait(2 * time.Second)
}

// coverKillBound is how long a detached process gets to exit after SIGTERM
// before it is killed under coverage; it is generous because the process must
// flush its counters while it shuts down.
const coverKillBound = 10 * time.Second

const coverKillPoll = 100 * time.Millisecond

func (l *localNode) killProcesses() {
	procs, err := node.ListProcs(func(p node.Proc) bool {
		return p.Env["PEERS_TEST_RUNTIME_ROOT"] == l.root
	})
	if err != nil {
		if !errors.Is(err, errors.ErrUnsupported) {
			l.t.Errorf("harness: node %s: listing processes: %v", l.name, err)
		}
		return
	}
	self := os.Getpid()
	pids := make([]int, 0, len(procs))
	for _, proc := range procs {
		if proc.PID == self {
			continue
		}
		pids = append(pids, proc.PID)
	}
	killPids(pids, procsig.SendSignal, procsig.Alive, processStartTime, coverKillBound, coverKillPoll)
}

// killPids ends every process in pids: without coverage it sends SIGKILL at
// once, and under coverage it sends SIGTERM, waits up to bound and SIGKILLs the
// survivors. The wait is long enough for the kernel to reuse a pid, so a survivor
// is killed only when its start time still matches the one recorded before
// SIGTERM, and a pid observed dead is dropped for good.
func killPids(pids []int, send func(int, syscall.Signal) error, alive func(int) bool, startTime func(int) (uint64, error), bound, poll time.Duration) {
	if !CoverageEnabled() {
		for _, pid := range pids {
			_ = send(pid, syscall.SIGKILL)
		}
		return
	}
	starts := make(map[int]uint64, len(pids))
	for _, pid := range pids {
		if start, err := startTime(pid); err == nil {
			starts[pid] = start
		}
	}
	for _, pid := range pids {
		_ = send(pid, syscall.SIGTERM)
	}
	live := make(map[int]bool, len(pids))
	for _, pid := range pids {
		live[pid] = true
	}
	deadline := time.Now().Add(bound)
	for {
		for pid := range live {
			if !alive(pid) {
				delete(live, pid)
			}
		}
		if len(live) == 0 {
			return
		}
		if !time.Now().Before(deadline) {
			for pid := range live {
				start, ok := starts[pid]
				if !ok {
					continue
				}
				current, err := startTime(pid)
				if err != nil || current != start {
					continue
				}
				_ = send(pid, syscall.SIGKILL)
			}
			return
		}
		time.Sleep(poll)
	}
}

func logHasAddressInUse(path string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	return strings.Contains(string(data), "address already in use")
}

// replaceFreeAddrs replaces every address this node handed out through
// FreeAddr that appears in args or configText with a fresh one. Addresses the
// test obtained elsewhere are left alone, so a scenario that deliberately
// occupies a port still sees the Broker fail. The returned map records each
// replacement so callers can learn the address the Broker actually used.
func (l *localNode) replaceFreeAddrs(tb testing.TB, args []string, configText string) ([]string, string, map[string]string) {
	l.mu.Lock()
	addrs := make([]string, 0, len(l.freeAddrs))
	for addr := range l.freeAddrs {
		addrs = append(addrs, addr)
	}
	l.mu.Unlock()
	// Longer addresses first, so an address that is a prefix of another is not
	// replaced inside it.
	sort.Slice(addrs, func(i, j int) bool { return len(addrs[i]) > len(addrs[j]) })

	replacements := map[string]string{}
	replace := func(text string) string {
		for _, old := range addrs {
			if !strings.Contains(text, old) {
				continue
			}
			fresh, ok := replacements[old]
			if !ok {
				fresh = l.freeAddr(tb)
				replacements[old] = fresh
			}
			text = strings.ReplaceAll(text, old, fresh)
		}
		return text
	}

	newArgs := make([]string, len(args))
	for i, arg := range args {
		newArgs[i] = replace(arg)
	}
	return newArgs, replace(configText), replacements
}

func (l *localNode) startBroker(tb testing.TB, spec BrokerSpec) BrokerStart {
	tb.Helper()

	l.mu.Lock()
	if l.broker != nil {
		l.mu.Unlock()
		tb.Fatalf("harness: node %s: a Broker is already running", l.name)
		return BrokerStart{}
	}
	l.mu.Unlock()

	args := append([]string(nil), spec.Args...)
	configText := spec.ConfigYAML
	if configText == "" {
		// Retrying rewrites the file the Broker is about to read, so keep its
		// current contents at hand even when the caller did not pass any.
		if data, ok := l.readConfigMaybe(); ok {
			configText = string(data)
		}
	}
	if spec.ConfigYAML != "" {
		l.writeConfig(tb, spec.ConfigYAML)
	}
	if spec.RelaysYAML != "" {
		l.writeRelays(tb, spec.RelaysYAML)
	}

	var replaced map[string]string

	for attempt := 0; ; attempt++ {
		l.mu.Lock()
		l.brokers++
		logPath := filepath.Join(l.root, fmt.Sprintf("broker-%d.log", l.brokers))
		l.brokerLogPath = logPath
		l.mu.Unlock()

		release := l.release
		if spec.Release != "" {
			release = spec.Release
		} else if spec.Path != "" {
			// An overridden binary is a build of the working tree, so its run
			// words follow the working tree rather than the node's release.
			release = ""
		}
		proc, start, err := node.StartBroker(context.Background(), node.BrokerSpec{
			Path:    binaryPath(l.bin, spec.Path),
			Args:    args,
			Release: release,
			Env:     l.env.Build(spec.Env),
			LogPath: logPath,
			Socket:  l.brokerSocket(),
		}, spec.Bound)
		if err != nil {
			tb.Fatalf("harness: node %s: starting Broker: %v", l.name, err)
			return BrokerStart{}
		}
		if start.Running {
			l.mu.Lock()
			l.broker = proc
			l.mu.Unlock()
			start.Addrs = replaced
			return start
		}

		// A port handed out by FreeAddr can be taken between the probe and the
		// bind. Accept that race once: move every such address to a new one,
		// rewrite the configuration file, and start again.
		if attempt == 0 && logHasAddressInUse(logPath) {
			newArgs, newConfig, replacements := l.replaceFreeAddrs(tb, args, configText)
			if len(replacements) > 0 {
				if newConfig != "" {
					l.writeConfig(tb, newConfig)
				}
				args = newArgs
				configText = newConfig
				replaced = replacements
				continue
			}
		}
		start.Addrs = replaced
		return start
	}
}

func (l *localNode) stopBroker(tb testing.TB, sig syscall.Signal) int {
	tb.Helper()

	l.mu.Lock()
	broker := l.broker
	l.mu.Unlock()
	if broker == nil {
		tb.Fatalf("harness: node %s: no Broker is running", l.name)
		return -1
	}

	_ = broker.Signal(sig)
	// The Broker exits as soon as its context is cancelled and has no drain
	// timer; the same bound the container path uses applies here.
	code, err := broker.Wait(brokerStopBound)
	if err != nil {
		_ = broker.Signal(syscall.SIGKILL)
		code, _ = broker.Wait(2 * time.Second)
	}

	l.mu.Lock()
	if l.broker == broker {
		l.broker = nil
	}
	l.mu.Unlock()
	return code
}

func (l *localNode) releaseBroker(tb testing.TB) {
	tb.Helper()
	l.mu.Lock()
	broker := l.broker
	l.mu.Unlock()
	if broker != nil {
		l.stopBroker(tb, syscall.SIGTERM)
	}
	paths := l.accountLockPaths()
	Eventually(tb, brokerStopBound, "node "+l.name+" releases the account lock", func() (bool, string) {
		free, detail := node.AccountLockFree(paths)
		if free {
			return true, ""
		}
		return false, "the account lock " + detail + " is held"
	})
}

func (l *localNode) accountLockPaths() []string {
	uid := os.Geteuid()
	preferred := filepath.Join(l.root, runtimeDirName(uid), "broker.lock")
	if uid == 0 {
		return []string{preferred}
	}
	return []string{preferred, filepath.Join(l.root, "fallback", strconv.Itoa(uid), "peers", "broker.lock")}
}

func (l *localNode) brokerPID(tb testing.TB) int {
	tb.Helper()

	l.mu.Lock()
	broker := l.broker
	l.mu.Unlock()
	if broker == nil {
		tb.Fatalf("harness: node %s: no Broker is running", l.name)
		return 0
	}
	return broker.PID()
}

func (l *localNode) brokerLog(tb testing.TB) []byte {
	tb.Helper()

	l.mu.Lock()
	path := l.brokerLogPath
	l.mu.Unlock()
	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		tb.Fatalf("harness: node %s: reading Broker log %s: %v", l.name, path, err)
		return nil
	}
	return data
}

// oracle returns the node's one Oracle client, dialing on the first call. The
// Broker caps how many local connections one account may hold, so a client per
// call would let a polling test exhaust that limit although it uses one
// connection at a time.
func (l *localNode) oracle() *OracleClient {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.oracleClient != nil {
		return l.oracleClient
	}
	oracle, err := node.DialOracle(l.brokerSocket())
	if err != nil {
		l.t.Fatalf("harness: node %s: connecting to the local socket: %v", l.name, err)
		return nil
	}
	o := &OracleClient{oracle: oracle}
	l.oracles = append(l.oracles, o)
	l.oracleClient = o
	return o
}
