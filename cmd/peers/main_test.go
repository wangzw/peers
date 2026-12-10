package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/spf13/cobra"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
)

var testBinary string

// The three helpers below run a command line of one program tree, so a test
// names only the tree it exercises.
func (a *app) runClient(ctx context.Context, args []string) int {
	return a.run(ctx, progname.Client, args)
}

func (a *app) runBroker(ctx context.Context, args []string) int {
	return a.run(ctx, progname.Broker, args)
}

func (a *app) runRelay(ctx context.Context, args []string) int {
	return a.run(ctx, progname.Relay, args)
}

// runProgram runs the built test binary as prog, so a subprocess test reaches
// the broker or relay tree through argv[0].
func runProgram(t *testing.T, sb *sandbox, prog string, timeout time.Duration, args ...string) cliResult {
	t.Helper()

	var stdout, stderr lockedBuffer
	cmd := progname.Command(context.Background(), testBinary, prog, args...)
	cmd.Env = sb.env()
	cmd.Dir = sb.home
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	cmd.WaitDelay = waitDelay

	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s %s: %v", prog, strings.Join(args, " "), err)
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
		t.Fatalf("%s %s did not exit within %s (stdout %q, stderr %q)",
			prog, strings.Join(args, " "), timeout, stdout.String(), stderr.String())
	}
	return cliResult{stdout: stdout.String(), stderr: stderr.String(), code: cmd.ProcessState.ExitCode()}
}

// runTestBinary runs the built test binary as prog in a fresh environment and
// returns its streams and exit code.
func runTestBinary(t *testing.T, prog string, args ...string) (stdout, stderr string, code int) {
	t.Helper()

	cmd := progname.Command(context.Background(), testBinary, prog, args...)
	cmd.Env = os.Environ()
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	err := cmd.Run()
	code = 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("run %s %s: %v", prog, strings.Join(args, " "), err)
		}
		code = exitErr.ExitCode()
	}
	return out.String(), errOut.String(), code
}

// newClientRoot, newBrokerRoot and newRelayRoot build one program's tree.
func newClientRoot(a *app) *cobra.Command {
	return a.newRootCommandFor(progname.Client)
}

func newBrokerRoot(a *app) *cobra.Command {
	return a.newRootCommandFor(progname.Broker)
}

func newRelayRoot(a *app) *cobra.Command {
	return a.newRootCommandFor(progname.Relay)
}

// waitDelay bounds how long Wait waits for the child's I/O pipes after it
// exits: an os/exec backstop, not a wait for the process itself.
const waitDelay = 3 * time.Second

// processTimeout bounds every wait on an event from a child process; it only
// decides how long a wait that never completes takes to fail.
const processTimeout = 30 * time.Second

// maxSocketPathBytes is the shorter sun_path of the supported platforms (macOS
// 104 bytes including the NUL), so a path may use at most 103 bytes.
const maxSocketPathBytes = 103

// TestMain builds the peers test binary and runs the package's tests.
func TestMain(m *testing.M) {
	// A child re-executed to reach the real main must not run the tests again.
	if os.Getenv(mainEntryEnv) != "" {
		runMainEntryForTest()
	}

	dir, err := os.MkdirTemp("", "peers-bin-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create binary directory: %v\n", err)
		os.Exit(1)
	}
	testBinary = filepath.Join(dir, "peers")

	build := exec.Command("go", "build",
		"-tags", "peers_testenv",
		"-ldflags", "-X main.version=0.0.0-cmdtest",
		"-o", testBinary,
		".")
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build test binary: %v\n%s", err, out)
		_ = os.RemoveAll(dir)
		os.Exit(1)
	}

	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// sandbox is one isolated account environment for a subprocess test; its
// runtime root comes from os.MkdirTemp because t.TempDir's path can exceed the
// Unix socket limit on macOS.
type sandbox struct {
	t        *testing.T
	root     string
	home     string
	extraEnv []string
}

func newSandbox(t *testing.T) *sandbox {
	t.Helper()

	root := sandboxRoot(t)
	// Chmod after MkdirTemp so a umask cannot narrow 0700.
	if err := os.Chmod(root, 0o700); err != nil {
		_ = os.RemoveAll(root)
		t.Fatalf("chmod runtime root: %v", err)
	}

	sb := &sandbox{t: t, root: root, home: t.TempDir()}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return sb
}

// sandboxRoot returns a runtime root whose broker socket fits the Unix socket
// path limit, created under TMPDIR and falling back to a short directory only
// when TMPDIR's path is too long. The product places the socket at
// <root>/<account>/broker.sock.
func sandboxRoot(t *testing.T) string {
	t.Helper()
	return socktest.DirRel(t, "ap-", filepath.Join(runtimeAccountName(), "broker.sock"))
}

// runtimeAccountName returns the account component of the sandbox runtime
// directory the way the product names it: "root" for uid 0, else the decimal
// uid.
func runtimeAccountName() string {
	if euid := os.Geteuid(); euid == 0 {
		return "root"
	}
	return strconv.Itoa(os.Geteuid())
}

// env is the child environment, built from nothing so the runner's session
// variables cannot leak into the process under test. The one exception is
// GIT_CEILING_DIRECTORIES: the gate exports its run directory there, and a
// workspace under it must not be discovered as part of the checkout.
func (s *sandbox) env() []string {
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + s.home,
		"PEERS_TEST_RUNTIME_ROOT=" + s.root,
		"PEERS_TEST_HOME=" + s.home,
	}
	if ceiling := os.Getenv("GIT_CEILING_DIRECTORIES"); ceiling != "" {
		env = append(env, "GIT_CEILING_DIRECTORIES="+ceiling)
	}
	return append(env, s.extraEnv...)
}

func (s *sandbox) runtimeDir() string {
	return filepath.Join(s.root, runtimeAccountName())
}

func (s *sandbox) configPath() string {
	return filepath.Join(s.home, ".peers", "config.yaml")
}

// writeConfig writes the account configuration through PEERS_TEST_HOME, not
// HOME.
func (s *sandbox) writeConfig(yaml string) {
	s.t.Helper()

	dir := filepath.Dir(s.configPath())
	if err := os.MkdirAll(dir, 0o700); err != nil {
		s.t.Fatalf("create config directory: %v", err)
	}
	if err := os.WriteFile(s.configPath(), []byte(yaml), 0o600); err != nil {
		s.t.Fatalf("write config: %v", err)
	}
}

func occupiedPort(t *testing.T) (int, net.Listener) {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on an ephemeral port: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l.Addr().(*net.TCPAddr).Port, l
}

// freePort returns a released port; because the close leaves an unavoidable
// race, prefer occupiedPort when binding must fail.
func freePort(t *testing.T) int {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on an ephemeral port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatalf("close ephemeral listener: %v", err)
	}
	return port
}

// lockedBuffer is a concurrency-safe child stderr sink: os/exec writes from
// another goroutine while tests read.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestSandboxEnvFromEmpty checks that the child environment holds only the
// fixed variables and does not leak the runner's session variables.
func TestSandboxEnvFromEmpty(t *testing.T) {
	t.Setenv("CLAUDE_CODE_MESSAGING_SOCKET", "/x")
	t.Setenv("PEERS_TEST_SOCKET", "/y")
	t.Setenv("GIT_CEILING_DIRECTORIES", "")

	sb := newSandbox(t)
	env := sb.env()

	got := make(map[string]string, len(env))
	for _, kv := range env {
		name, value, ok := strings.Cut(kv, "=")
		if !ok {
			t.Fatalf("environment entry %q has no =", kv)
		}
		if _, dup := got[name]; dup {
			t.Fatalf("duplicate environment variable %q", name)
		}
		got[name] = value
	}

	want := []string{"HOME", "PATH", "PEERS_TEST_HOME", "PEERS_TEST_RUNTIME_ROOT"}
	if len(got) != len(want) {
		t.Fatalf("env has %d variables, want exactly %d: %q", len(got), len(want), env)
	}
	for _, name := range want {
		if _, ok := got[name]; !ok {
			t.Fatalf("env is missing %s: %q", name, env)
		}
	}
	for _, name := range []string{"CLAUDE_CODE_MESSAGING_SOCKET", "PEERS_TEST_SOCKET"} {
		if _, ok := got[name]; ok {
			t.Fatalf("env leaked %s from the test process: %q", name, env)
		}
	}

	root := got["PEERS_TEST_RUNTIME_ROOT"]
	if !filepath.IsAbs(root) {
		t.Fatalf("runtime root %q is not absolute", root)
	}
	if socket := filepath.Join(root, runtimeAccountName(), "broker.sock"); len(socket) > maxSocketPathBytes {
		t.Fatalf("runtime root %q leaves a %d-byte broker socket path, over %d", root, len(socket), maxSocketPathBytes)
	}
	if root != sb.root {
		t.Fatalf("runtime root %q is not the sandbox root %q", root, sb.root)
	}
	if got["HOME"] != got["PEERS_TEST_HOME"] {
		t.Fatalf("HOME %q and PEERS_TEST_HOME %q differ", got["HOME"], got["PEERS_TEST_HOME"])
	}

	wantRuntime := filepath.Join(sb.root, runtimeAccountName())
	if dir := sb.runtimeDir(); dir != wantRuntime {
		t.Fatalf("runtimeDir() = %q, want %q", dir, wantRuntime)
	}
}

// TestSandboxRootKeepsTheBrokerSocketWithinTheLimit checks that the sandbox
// root uses a TMPDIR whose runtime root is longer than 60 bytes while the
// broker socket still fits, and falls back outside TMPDIR only when it does
// not fit.
func TestSandboxRootKeepsTheBrokerSocketWithinTheLimit(t *testing.T) {
	base := socktest.Dir(t)
	if len(base)+1 >= 90 {
		t.Skipf("the short temporary base %q is too long for this test", base)
	}
	account := runtimeAccountName()

	t.Run("root over the old bound that fits", func(t *testing.T) {
		size := 57
		if len(base)+1 >= size {
			size = len(base) + 2
		}
		dir := childDirOfLength(t, base, size)
		t.Setenv("TMPDIR", dir)
		root := sandboxRoot(t)
		if !strings.HasPrefix(root, dir+string(filepath.Separator)) {
			t.Fatalf("sandboxRoot() = %q, want a root under the fitting TMPDIR %q", root, dir)
		}
		if len(root) <= 60 {
			t.Fatalf("sandboxRoot() = %q is %d bytes, want a root over the old 60-byte bound", root, len(root))
		}
		if socket := filepath.Join(root, account, "broker.sock"); len(socket) > maxSocketPathBytes {
			t.Fatalf("broker socket %q is %d bytes, over %d", socket, len(socket), maxSocketPathBytes)
		}
	})

	t.Run("fallback when the socket would not fit", func(t *testing.T) {
		dir := childDirOfLength(t, base, 90)
		t.Setenv("TMPDIR", dir)
		root := sandboxRoot(t)
		if strings.HasPrefix(root, dir+string(filepath.Separator)) {
			t.Fatalf("sandboxRoot() = %q, want a fallback outside the long TMPDIR %q", root, dir)
		}
		if socket := filepath.Join(root, account, "broker.sock"); len(socket) > maxSocketPathBytes {
			t.Fatalf("broker socket %q is %d bytes, over %d", socket, len(socket), maxSocketPathBytes)
		}
	})
}

// childDirOfLength creates and returns a directory of exactly size bytes under
// base.
func childDirOfLength(t *testing.T, base string, size int) string {
	t.Helper()
	if len(base)+1 >= size {
		t.Fatalf("the base %q leaves no room for a %d-byte directory", base, size)
	}
	dir := filepath.Join(base, strings.Repeat("x", size-len(base)-1))
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("creating the %d-byte directory: %v", size, err)
	}
	return dir
}

// TestSandboxEnvCarriesGitCeiling checks that the ceiling the gate exported
// reaches the child, and that an unset or empty value is not forwarded.
func TestSandboxEnvCarriesGitCeiling(t *testing.T) {
	const ceiling = "/src/.tmp/tmp.123"
	t.Setenv("GIT_CEILING_DIRECTORIES", ceiling)
	sb := newSandbox(t)
	if env := sb.env(); !slices.Contains(env, "GIT_CEILING_DIRECTORIES="+ceiling) {
		t.Fatalf("env = %q, want it to hold %s=%s", env, "GIT_CEILING_DIRECTORIES", ceiling)
	}

	t.Setenv("GIT_CEILING_DIRECTORIES", "")
	for _, kv := range sb.env() {
		if strings.HasPrefix(kv, "GIT_CEILING_DIRECTORIES=") {
			t.Fatalf("env carries %q, want no GIT_CEILING_DIRECTORIES when the gate exported none", kv)
		}
	}
}

// TestOccupiedPortRefusesBind checks that an occupied port refuses a second
// bind and freePort yields a usable one.
func TestOccupiedPortRefusesBind(t *testing.T) {
	t.Parallel()

	port, held := occupiedPort(t)
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	if l, err := net.Listen("tcp", addr); err == nil {
		_ = l.Close()
		t.Fatalf("port %d was not occupied", port)
	}

	if err := held.Close(); err != nil {
		t.Fatalf("close held listener: %v", err)
	}

	var listenErr error
	for attempt := 1; attempt <= 5; attempt++ {
		free := freePort(t)
		l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(free)))
		if err == nil {
			_ = l.Close()
			listenErr = nil
			break
		}
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("listen on freePort %d: %v", free, err)
		}
		listenErr = err
	}
	if listenErr != nil {
		t.Fatalf("freePort yielded no bindable port after 5 attempts: %v", listenErr)
	}
}

// TestSandboxShortRootUnderLongTMPDIR checks that a long TMPDIR falls back to a
// root short enough for the socket paths.
func TestSandboxShortRootUnderLongTMPDIR(t *testing.T) {
	base := t.TempDir()
	long := filepath.Join(base, strings.Repeat("very-long-temp-root-", 4))
	if err := os.MkdirAll(long, 0o700); err != nil {
		t.Fatalf("create long TMPDIR: %v", err)
	}
	t.Setenv("TMPDIR", long)

	sb := newSandbox(t)

	if strings.HasPrefix(sb.root, long) {
		t.Fatalf("runtime root %q still sits under the long TMPDIR %q", sb.root, long)
	}
	for _, path := range []string{
		filepath.Join(sb.root, strconv.Itoa(os.Geteuid()), "broker.sock"),
		filepath.Join(sb.root, "root", "broker.sock"),
	} {
		if len(path) > maxSocketPathBytes {
			t.Fatalf("socket path %q is %d bytes, want at most %d", path, len(path), maxSocketPathBytes)
		}
	}
}

// TestBinaryBuilt checks that TestMain produced a runnable binary.
func TestBinaryBuilt(t *testing.T) {
	t.Parallel()

	info, err := os.Stat(testBinary)
	if err != nil {
		t.Fatalf("test binary: %v", err)
	}
	if info.Mode()&0o111 == 0 {
		t.Fatalf("test binary %s is not executable (mode %v)", testBinary, info.Mode())
	}

	out, err := exec.Command(testBinary, "--version").CombinedOutput()
	if err != nil {
		t.Fatalf("--version: %v\n%s", err, out)
	}
}

// mainEntryEnv marks a re-execution of the test binary as the real entry point;
// TestMain checks it before running the tests.
const mainEntryEnv = "PEERS_TEST_MAIN_ENTRY"

func runMainEntryForTest() {
	addTestInternalCommands = func(internal *cobra.Command, _ *app) {
		internal.AddCommand(&cobra.Command{
			Use:                "panic-test",
			Hidden:             true,
			DisableFlagParsing: true,
			RunE: func(_ *cobra.Command, _ []string) error {
				panic("test-entry panic")
			},
		})
	}
	os.Args = []string{"peers", "internal", "panic-test"}
	main()
	// main exits through os.Exit, so this is only a compiler guard.
	os.Exit(exitFailure)
}

// TestMainEntryTurnsAPanicIntoExitFailure checks that the compiled entry point
// turns a panic into exitFailure rather than status 2.
func TestMainEntryTurnsAPanicIntoExitFailure(t *testing.T) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), mainEntryEnv+"=1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	err := cmd.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("run the entry point: %v; stderr: %s", err, stderr.String())
	}
	if got := exitErr.ExitCode(); got != exitFailure {
		t.Fatalf("exit code = %d, want %d; stderr: %s", got, exitFailure, stderr.String())
	}
	if want := "peers: internal error: test-entry panic"; !strings.Contains(stderr.String(), want) {
		t.Errorf("stderr = %q, want it to contain %q", stderr.String(), want)
	}
}

// lineWriter is a concurrency-safe child stderr sink delivering complete lines.
// cmd.Stderr leaves the pipe owned by os/exec, so Wait may run while the test
// reads without racing a pipe close.
type lineWriter struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	lines chan string
}

func newLineWriter() *lineWriter {
	return &lineWriter{lines: make(chan string, 16)}
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.buf.Write(p)
	for {
		data := w.buf.Bytes()
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			break
		}
		line := strings.TrimRight(string(data[:i]), "\r")
		w.buf.Next(i + 1)
		w.lines <- line
	}
	return len(p), nil
}

func assertNoBrokerFiles(t *testing.T, root string) {
	t.Helper()

	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		switch d.Name() {
		case "broker.lock", "broker.sock":
			t.Errorf("a Broker left %s behind", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
}

// TestBinaryVersionFromLdflags checks that the built binary reports the version
// injected with -ldflags.
func TestBinaryVersionFromLdflags(t *testing.T) {
	t.Parallel()

	res := runCLI(t, newSandbox(t), processTimeout, "--version")
	if res.code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", res.code, res.stderr)
	}
	if want := "peers 0.0.0-cmdtest\n"; res.stdout != want {
		t.Fatalf("stdout = %q, want %q", res.stdout, want)
	}
	if res.stderr != "" {
		t.Fatalf("stderr = %q, want empty", res.stderr)
	}
}

// TestBinaryUnknownCommandExitCode checks the exit code for an unknown command
// and for a bad flag.
func TestBinaryUnknownCommandExitCode(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)

	res := runCLI(t, sb, processTimeout, "nope")
	if res.code != exitUsage {
		t.Fatalf("unknown command exit code = %d, want %d (stderr %q)", res.code, exitUsage, res.stderr)
	}

	// A bad flag fails before the command reaches the installation, which would
	// otherwise write a unit file and run systemctl against the real system.
	res = runProgram(t, sb, progname.Broker, processTimeout, "install", "--bogus")
	if res.code != exitUsage {
		t.Fatalf("peers-broker install --bogus exit code = %d, want %d (stderr %q)", res.code, exitUsage, res.stderr)
	}
	if !strings.Contains(res.stderr, "unknown flag: --bogus") {
		t.Fatalf("peers-broker install --bogus stderr = %q, want it to name the bad flag", res.stderr)
	}
}

// TestSecondSignalTerminates checks that the first SIGTERM cancels the command
// and the second terminates the process.
func TestSecondSignalTerminates(t *testing.T) {
	t.Parallel()

	sb := newSandbox(t)
	cmd := exec.Command(testBinary, "internal", "signal-block")
	cmd.Env = sb.env()
	cmd.WaitDelay = waitDelay
	stderr := newLineWriter()
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start signal-block: %v", err)
	}

	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		select {
		case <-exited:
			return
		default:
		}
		_ = cmd.Process.Kill()
		select {
		case <-exited:
		case <-time.After(processTimeout):
			t.Errorf("signal-block process %d did not exit after SIGKILL", cmd.Process.Pid)
		}
	})

	// Read lines while Wait runs in its own goroutine; os/exec's copy goroutine
	// drains the pipe into the writer before Wait returns.
	nextLine := func(want string) {
		t.Helper()
		select {
		case line := <-stderr.lines:
			if line != want {
				t.Fatalf("stderr line = %q, want %q", line, want)
			}
		case <-time.After(processTimeout):
			t.Fatalf("no %q line from signal-block within %s", want, processTimeout)
		}
	}

	// Wait for the handler before signalling, so the first SIGTERM cannot race
	// its installation.
	nextLine("ready")

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send first SIGTERM: %v", err)
	}
	nextLine("cancelled")

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send second SIGTERM: %v", err)
	}
	select {
	case <-exited:
	case <-time.After(processTimeout):
		t.Fatalf("process did not exit within %s of the second SIGTERM", processTimeout)
	}

	status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !ok {
		t.Fatalf("process state %T, want syscall.WaitStatus", cmd.ProcessState.Sys())
	}
	if !status.Signaled() || status.Signal() != syscall.SIGTERM {
		t.Fatalf("process ended with %v, want termination by %v", status, syscall.SIGTERM)
	}
}
