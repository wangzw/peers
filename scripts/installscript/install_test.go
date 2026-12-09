package installscript

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/service"
)

// installScriptPath is the script under test, relative to this package.
const installScriptPath = "../install.sh"

// systemPath is a fixed search path for the real tools the script needs. It
// deliberately omits the usual locations of claude, which live under $HOME or
// /usr/local, so a test that needs claude missing can drop the fake bin
// directory and still run every standard tool.
var systemPath = strings.Join([]string{"/usr/bin", "/bin", "/usr/sbin", "/sbin"}, string(os.PathListSeparator))

// completionPrograms are the program names the install writes completions for.
var completionPrograms = []string{"peers", "peers-broker", "peers-relay"}

// completionName returns the file name of a program's completion for a shell.
func completionName(program, shell string) string {
	switch shell {
	case "fish":
		return program + ".fish"
	case "zsh":
		return "_" + program
	}
	return program
}

// completionShareDir returns the share directory a system install writes a
// shell's completions into, relative to the share root.
func completionShareDir(shell string) string {
	switch shell {
	case "fish":
		return "fish/vendor_completions.d"
	case "zsh":
		return "zsh/site-functions"
	}
	return "bash-completion/completions"
}

// fixture is one extracted archive plus the fake command directory and the
// environment the script runs with.
type fixture struct {
	t     *testing.T
	base  string
	home  string
	fakes string

	archive string
	script  string
	destdir string

	systemdDir string

	agentLog     string
	pathAgentLog string
	linksLog     string
	claudeLog    string
	claudeState  string
	xattrLog     string
	installLog   string
	orderLog     string
	groupLog     string
	sudoLog      string
	writeLog     string
}

// newFixture builds an archive root with install.sh and a fake peers binary, and
// a fake bin directory holding every command the tests replace.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	base := t.TempDir()
	f := &fixture{
		t:            t,
		base:         base,
		home:         filepath.Join(base, "home"),
		fakes:        filepath.Join(base, "fakebin"),
		archive:      filepath.Join(base, "archive"),
		destdir:      filepath.Join(base, "destdir"),
		systemdDir:   filepath.Join(base, "systemd"),
		agentLog:     filepath.Join(base, "agent.log"),
		pathAgentLog: filepath.Join(base, "path-agent.log"),
		linksLog:     filepath.Join(base, "links.log"),
		claudeLog:    filepath.Join(base, "claude.log"),
		claudeState:  filepath.Join(base, "claude-state"),
		xattrLog:     filepath.Join(base, "xattr.log"),
		installLog:   filepath.Join(base, "install.log"),
		orderLog:     filepath.Join(base, "order.log"),
		groupLog:     filepath.Join(base, "group.log"),
		sudoLog:      filepath.Join(base, "sudo.log"),
		writeLog:     filepath.Join(base, "write.log"),
	}
	for _, dir := range []string{f.home, f.fakes, f.archive, f.systemdDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
	}

	realInstall := mustLookPath(t, "install")
	realID := mustLookPath(t, "id")
	realUname := mustLookPath(t, "uname")
	realMktemp := mustLookPath(t, "mktemp")
	realChmod := mustLookPath(t, "chmod")
	realMv := mustLookPath(t, "mv")
	realCp := mustLookPath(t, "cp")
	realMkdir := mustLookPath(t, "mkdir")

	source, err := filepath.Abs(installScriptPath)
	if err != nil {
		t.Fatalf("resolving %s: %v", installScriptPath, err)
	}
	data, err := os.ReadFile(source)
	if err != nil {
		t.Fatalf("reading %s: %v", source, err)
	}
	f.script = filepath.Join(f.archive, "install.sh")
	writeExecutable(t, f.script, string(data))
	writeExecutable(t, filepath.Join(f.archive, "peers"), fakePeers)

	writeExecutable(t, filepath.Join(f.fakes, "claude"), fakeClaude)
	writeExecutable(t, filepath.Join(f.fakes, "peers"), fakePathPeers)
	writeExecutable(t, filepath.Join(f.fakes, "systemctl"), fakeSystemctl)
	writeExecutable(t, filepath.Join(f.fakes, "fish"), fakeFish)
	writeExecutable(t, filepath.Join(f.fakes, "stat"), fakeStat)
	writeExecutable(t, filepath.Join(f.fakes, "id"), strings.ReplaceAll(fakeID, "@REAL_ID@", shellQuote(realID)))
	writeExecutable(t, filepath.Join(f.fakes, "uname"), strings.ReplaceAll(fakeUname, "@REAL_UNAME@", shellQuote(realUname)))
	writeExecutable(t, filepath.Join(f.fakes, "xattr"), fakeXattr)
	writeExecutable(t, filepath.Join(f.fakes, "plutil"), fakePlutil)
	writeExecutable(t, filepath.Join(f.fakes, "install"), strings.ReplaceAll(fakeInstall, "@REAL_INSTALL@", shellQuote(realInstall)))
	writeExecutable(t, filepath.Join(f.fakes, "sudo"), fakeSudo)
	writeExecutable(t, filepath.Join(f.fakes, "usermod"), fakeUsermod)
	writeExecutable(t, filepath.Join(f.fakes, "dseditgroup"), fakeDseditgroup)
	writeExecutable(t, filepath.Join(f.fakes, "mktemp"), strings.ReplaceAll(fakeMktemp, "@REAL_MKTEMP@", shellQuote(realMktemp)))
	writeExecutable(t, filepath.Join(f.fakes, "chmod"), strings.ReplaceAll(fakeChmod, "@REAL_CHMOD@", shellQuote(realChmod)))
	writeExecutable(t, filepath.Join(f.fakes, "mv"), strings.ReplaceAll(fakeMv, "@REAL_MV@", shellQuote(realMv)))
	writeExecutable(t, filepath.Join(f.fakes, "cp"), strings.ReplaceAll(fakeCp, "@REAL_CP@", shellQuote(realCp)))
	writeExecutable(t, filepath.Join(f.fakes, "mkdir"), strings.ReplaceAll(fakeMkdir, "@REAL_MKDIR@", shellQuote(realMkdir)))
	return f
}

// environ returns the environment the script runs with. overrides replace or
// add an environment variable; a nil map keeps the defaults.
func (f *fixture) environ(overrides map[string]string) []string {
	env := map[string]string{
		"HOME":                      f.home,
		"PATH":                      f.fakes + string(os.PathListSeparator) + systemPath,
		"LC_ALL":                    "C",
		"DESTDIR":                   f.destdir,
		"PEERS_INSTALL_SYSTEMD_DIR": f.systemdDir,
		"FAKE_AGENT_LOG":            f.agentLog,
		"FAKE_AGENT_VERSION":        "peers test-version",
		"FAKE_AGENT_SERVICE_EXIT":   "0",
		"FAKE_LINKS_LOG":            f.linksLog,
		"FAKE_PATH_AGENT_LOG":       f.pathAgentLog,
		"FAKE_CLAUDE_LOG":           f.claudeLog,
		"FAKE_CLAUDE_STATE":         f.claudeState,
		"FAKE_STAT_OWNER":           "0",
		"FAKE_STAT_MODE":            "755",
		"FAKE_STAT_REJECT_GNU":      "0",
		"FAKE_INSTALL_COPY":         "0",
		"FAKE_INSTALL_LOG":          f.installLog,
		"FAKE_XATTR_LOG":            f.xattrLog,
		"FAKE_XATTR_EXIT":           "0",
		"FAKE_ORDER_LOG":            f.orderLog,
		"FAKE_GROUP_LOG":            f.groupLog,
		"FAKE_GROUP_EXIT":           "0",
		"FAKE_SUDO_LOG":             f.sudoLog,
		"FAKE_WRITE_LOG":            f.writeLog,
	}
	for key, value := range overrides {
		env[key] = value
	}

	keys := make([]string, 0, len(env))
	for key := range env {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	environ := make([]string, 0, len(keys))
	for _, key := range keys {
		environ = append(environ, key+"="+env[key])
	}
	return environ
}

// run executes the copied install.sh with the fixture environment in a new
// session without a controlling terminal. The level prompt then has no terminal
// to read, so a test that runs without --system or --user exercises the
// no-terminal path instead of blocking on the terminal that runs the tests.
func (f *fixture) run(overrides map[string]string, args ...string) (stdout, stderr string, code int) {
	f.t.Helper()
	return f.runCommand(exec.Command("sh", append([]string{f.script}, args...)...), overrides)
}

// runUnderUmask runs install.sh through a wrapper shell that sets umask before
// exec'ing it, so a test can show that a mode the script creates does not come
// from the caller's umask.
func (f *fixture) runUnderUmask(mask string, overrides map[string]string, args ...string) (stdout, stderr string, code int) {
	f.t.Helper()
	wrapper := "umask " + mask + ` && exec sh "$0" "$@"`
	cmdArgs := append([]string{"-c", wrapper, f.script}, args...)
	return f.runCommand(exec.Command("sh", cmdArgs...), overrides)
}

// runCommand runs command in the fixture environment in a new session without a
// controlling terminal, and returns its output and exit status.
func (f *fixture) runCommand(command *exec.Cmd, overrides map[string]string) (stdout, stderr string, code int) {
	f.t.Helper()
	command.Dir = f.archive
	command.Env = f.environ(overrides)
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	var out, errOut strings.Builder
	command.Stdout = &out
	command.Stderr = &errOut
	err := command.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			f.t.Fatalf("running install.sh: %v", err)
		}
		code = exitErr.ExitCode()
	}
	return out.String(), errOut.String(), code
}

// runDetached runs install.sh in a new session without a controlling terminal,
// so /dev/tty cannot be opened. stdin holds stdin for the script; a prompt that
// reads stdin instead of /dev/tty would see it.
func (f *fixture) runDetached(stdin string, overrides map[string]string, args ...string) (stdout, stderr string, code int) {
	f.t.Helper()
	cmd := exec.Command("sh", append([]string{f.script}, args...)...)
	cmd.Dir = f.archive
	cmd.Env = f.environ(overrides)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Stdin = strings.NewReader(stdin)
	var out, errOut strings.Builder
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	err := cmd.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			f.t.Fatalf("running install.sh: %v", err)
		}
		code = exitErr.ExitCode()
	}
	return out.String(), errOut.String(), code
}

// runWithUnwritableStdout runs install.sh with stdout on a read-only
// descriptor, so its first write to stdout fails. A run that reaches such a
// write ends through set -e with status 1 rather than through fail, which is a
// path the exit trap must map under --via-sudo.
func (f *fixture) runWithUnwritableStdout(overrides map[string]string, args ...string) (stderr string, code int) {
	f.t.Helper()
	readOnly, err := os.Open(f.script)
	if err != nil {
		f.t.Fatalf("opening %s read-only: %v", f.script, err)
	}
	defer func() { _ = readOnly.Close() }()
	command := exec.Command("sh", append([]string{f.script}, args...)...)
	command.Dir = f.archive
	command.Env = f.environ(overrides)
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	command.Stdout = readOnly
	var errOut strings.Builder
	command.Stderr = &errOut
	err = command.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			f.t.Fatalf("running install.sh: %v", err)
		}
		code = exitErr.ExitCode()
	}
	return errOut.String(), code
}

// ttyTimeout bounds one pseudo-terminal run. The install waits for the service
// to answer, and a loaded CI runner can take several seconds.
const ttyTimeout = time.Minute

// runWithTTY runs install.sh under a pseudo-terminal, so /dev/tty exists.
// answer is typed on that terminal while the script's stdin is /dev/null, which
// means the script can only learn the answer by reading /dev/tty. stdout and
// stderr go to files so they stay separate from the terminal conversation,
// which runWithTTY returns as tty.
func (f *fixture) runWithTTY(t *testing.T, answer string, overrides map[string]string, args ...string) (stdout, stderr, tty string, code int) {
	t.Helper()
	scriptPath, err := exec.LookPath("script")
	if err != nil {
		t.Fatalf("script(1) is required to run the prompt tests: %v", err)
	}

	outPath := filepath.Join(f.base, "tty-stdout")
	errPath := filepath.Join(f.base, "tty-stderr")
	statusPath := filepath.Join(f.base, "tty-status")
	inner := "sh " + shellQuote(f.script)
	for _, arg := range args {
		inner += " " + shellQuote(arg)
	}
	inner += " </dev/null >" + shellQuote(outPath) + " 2>" + shellQuote(errPath)
	inner += "; printf '%s' \"$?\" >" + shellQuote(statusPath)

	ctx, cancel := context.WithTimeout(t.Context(), ttyTimeout)
	defer cancel()
	var cmd *exec.Cmd
	if runtime.GOOS == "darwin" {
		cmd = exec.CommandContext(ctx, scriptPath, "-q", "/dev/null", "sh", "-c", inner)
	} else {
		cmd = exec.CommandContext(ctx, scriptPath, "-q", "-c", inner, "/dev/null")
	}
	cmd.Dir = f.archive
	cmd.Env = f.environ(overrides)
	cmd.Stdin = strings.NewReader(answer)
	var terminal strings.Builder
	cmd.Stdout = &terminal
	cmd.Stderr = &terminal
	// The exit status travels through statusPath because script(1) does not
	// report the command's status the same way on every platform.
	_ = cmd.Run()

	data, err := os.ReadFile(statusPath)
	if err != nil {
		t.Fatalf("install.sh recorded no exit status under the terminal: %v\nterminal output:\n%s", err, terminal.String())
	}
	code, err = strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		t.Fatalf("parsing the recorded exit status %q: %v", data, err)
	}
	return readFile(t, outPath), readFile(t, errPath), terminal.String(), code
}

// systemPrefix creates the install directory a system test installs into.
func (f *fixture) systemPrefix(t *testing.T) string {
	t.Helper()
	prefix := filepath.Join(f.base, "sysbin")
	if err := os.MkdirAll(prefix, 0o755); err != nil {
		t.Fatalf("creating %s: %v", prefix, err)
	}
	return prefix
}

// systemInstallEnv returns overrides for a system install that passes the
// directory checks with the fake stat. sudoUser is set only when non-empty, and
// the fake group listing then contains just that account, so the account is not
// yet in the admin group.
func (f *fixture) systemInstallEnv(sudoUser string) map[string]string {
	env := map[string]string{
		"FAKE_ID_UID":       "0",
		"FAKE_STAT_OWNER":   "0",
		"FAKE_STAT_MODE":    "755",
		"FAKE_INSTALL_COPY": "1",
		"FAKE_GROUP_LOG":    f.groupLog,
	}
	if sudoUser != "" {
		env["SUDO_USER"] = sudoUser
		env["FAKE_ID_GROUPS"] = sudoUser
	}
	return env
}

// systemInstallArgs returns the arguments for a system install that
// installs the service and skips MCP registration.
func systemInstallArgs(prefix string, extra ...string) []string {
	args := []string{"--system", "--no-mcp", "--prefix", prefix}
	return append(args, extra...)
}

// pathUnderHome returns an absolute path under the home directory as the
// script sees it. The user prefix keeps the caller's spelling rather
// than a resolved physical path, so PATH comparisons and registered command
// paths match what the user wrote.
func (f *fixture) pathUnderHome(t *testing.T, elems ...string) string {
	t.Helper()
	if !filepath.IsAbs(f.home) {
		t.Fatalf("the fixture home %s is not absolute", f.home)
	}
	return filepath.Join(append([]string{f.home}, elems...)...)
}

// userBinary returns the installed binary path for a user prefix, which
// keeps the caller's spelling.
func (f *fixture) userBinary(dir string) string {
	return filepath.Join(dir, "peers")
}

// installedBinary returns the installed binary path for a prefix directory
// that exists, resolving symlinks the same way the script does.
func (f *fixture) installedBinary(t *testing.T, dir string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatalf("resolving %s: %v", dir, err)
	}
	return filepath.Join(resolved, "peers")
}

// installedBrokerBinary returns the peers-broker link beside the installed
// binary for a prefix directory that exists.
func (f *fixture) installedBrokerBinary(t *testing.T, dir string) string {
	t.Helper()
	return filepath.Join(filepath.Dir(f.installedBinary(t, dir)), "peers-broker")
}

// resolvedArchive returns the archive root after the same symlink resolution
// the script applies to its own directory.
func (f *fixture) resolvedArchive(t *testing.T) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(f.archive)
	if err != nil {
		t.Fatalf("resolving %s: %v", f.archive, err)
	}
	return resolved
}

// resolvedBase returns the fixture base after the same symlink resolution the
// script applies to a system install directory. A system install resolves the
// prefix with cd -P, so the confinement check must compare against the
// resolved spelling.
func (f *fixture) resolvedBase(t *testing.T) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(f.base)
	if err != nil {
		t.Fatalf("resolving %s: %v", f.base, err)
	}
	return resolved
}

func TestInstallScriptHelpAndUsageErrors(t *testing.T) {
	t.Run("help", func(t *testing.T) {
		f := newFixture(t)
		stdout, _, code := f.run(nil, "--help")
		if code != 0 {
			t.Fatalf("--help exit = %d, want 0", code)
		}
		for _, want := range []string{
			"--system", "--user", "--prefix <dir>", "--no-service", "--no-mcp",
			"--admin-group <name>", "--join-admin-group", "--no-admin-group",
			"peers-broker install", "peers uninstall",
		} {
			mustContain(t, "help output", stdout, want)
		}
		mustNotContain(t, "help output", stdout, "via-sudo")
		mustNotContain(t, "help output", stdout, "peers service")
	})

	t.Run("admin group without value", func(t *testing.T) {
		f := newFixture(t)
		_, stderr, code := f.run(nil, "--admin-group")
		if code != 2 {
			t.Fatalf("--admin-group without a value exit = %d, want 2", code)
		}
		mustContain(t, "stderr", stderr, "--admin-group needs a group name")
	})

	t.Run("empty admin group", func(t *testing.T) {
		f := newFixture(t)
		_, stderr, code := f.run(nil, "--admin-group=")
		if code != 2 {
			t.Fatalf("--admin-group= exit = %d, want 2", code)
		}
		mustContain(t, "stderr", stderr, "--admin-group needs a non-empty group name")
	})

	t.Run("admin group option without system", func(t *testing.T) {
		f := newFixture(t)
		_, stderr, code := f.runDetached("", nil, "--join-admin-group")
		if code != 2 {
			t.Fatalf("--join-admin-group without --system exit = %d, want 2", code)
		}
		mustContain(t, "stderr", stderr, "only valid with --system")
	})

	t.Run("unknown argument", func(t *testing.T) {
		f := newFixture(t)
		_, stderr, code := f.run(nil, "--bogus")
		if code != 2 {
			t.Fatalf("unknown argument exit = %d, want 2", code)
		}
		mustContain(t, "stderr", stderr, "unknown argument")
		mustContain(t, "stderr", stderr, "usage:")
	})

	t.Run("missing prefix value", func(t *testing.T) {
		f := newFixture(t)
		_, stderr, code := f.run(nil, "--prefix")
		if code != 2 {
			t.Fatalf("--prefix without a value exit = %d, want 2", code)
		}
		mustContain(t, "stderr", stderr, "--prefix needs a directory")
	})

	t.Run("empty prefix value", func(t *testing.T) {
		f := newFixture(t)
		_, stderr, code := f.run(nil, "--prefix=")
		if code != 2 {
			t.Fatalf("--prefix= exit = %d, want 2", code)
		}
		mustContain(t, "stderr", stderr, "--prefix needs a non-empty directory")
	})
}

func TestInstallScriptUserInstall(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(nil)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	binary := f.pathUnderHome(t, ".local", "bin", "peers")
	if _, err := os.Stat(binary); err != nil {
		t.Fatalf("the installed binary is missing: %v", err)
	}

	agent := readLines(t, f.agentLog)
	if got := countLines(agent, "peers-broker install"); got != 1 {
		t.Errorf("peers-broker install calls = %d, want 1; calls: %q", got, agent)
	}
	if got := countLines(agent, "peers --version"); got != 1 {
		t.Errorf("--version calls = %d, want 1; calls: %q", got, agent)
	}
	if got := linesContaining(strings.Join(agent, "\n"), " status"); len(got) != 0 {
		t.Errorf("status calls = %d, want 0; the service summary reports the state; calls: %q", len(got), agent)
	}
	// The completions run after the service, so a failure there cannot undo an
	// installed service.
	if serviceAt, bashAt := indexOf(agent, "peers-broker install"), indexOf(agent, "peers completion bash"); serviceAt < 0 || bashAt < 0 || bashAt < serviceAt {
		t.Errorf("completion calls do not follow peers-broker install: %q", agent)
	}

	claude := readLines(t, f.claudeLog)
	if got := countLines(claude, "mcp get peer"); got != 1 {
		t.Errorf("mcp get calls = %d, want 1; calls: %q", got, claude)
	}
	if got := countLines(claude, "mcp add --scope user peer -- "+binary+" mcp --agent-type claude-code"); got != 1 {
		t.Errorf("mcp add calls = %d, want 1 with %s; calls: %q", got, binary, claude)
	}
	// The registration names the binary, never one of the program links.
	mustNotContain(t, "the mcp add registration", strings.Join(claude, "\n"), "/peers-broker")
	mustNotContain(t, "the mcp add registration", strings.Join(claude, "\n"), "/peers-relay")

	mustContain(t, "stdout", stdout, "peers test-version Broker service installed (user level, starts at login)")
	mustContain(t, "stdout", stdout, "MCP:        registered")
	mustContain(t, "stdout", stdout, "Restart any Claude Code session that is already running so it loads the peer MCP server")
	mustContain(t, "stdout", stdout, binary[:strings.LastIndex(binary, "/")]+" is not on PATH")

	// The binary, version, service state and status belong to peers-broker
	// install; the script must not repeat them.
	mustNotContain(t, "stdout", stdout, "  version:")
	mustNotContain(t, "stdout", stdout, "  service:")
	mustNotContain(t, "stdout", stdout, "  status:")

	// The script must run the installed binary, never one found on PATH.
	if calls := readLines(t, f.pathAgentLog); len(calls) != 0 {
		t.Errorf("install.sh called peers from PATH: %q", calls)
	}
}

// TestInstallScriptCreatesProgramLinks covers the peers-broker and peers-relay
// links: every install leaves them beside the binary as relative links to
// "peers", a link whose target is already "peers" is left alone, another
// symbolic link, a dangling one included, is replaced, and a name that holds
// anything else is refused before the install changes anything, at the system
// level too. A failure after a link was already replaced leaves that link in
// place rather than rolling it back. An install into the archive's own
// directory creates the links beside the binary it leaves in place.
func TestInstallScriptCreatesProgramLinks(t *testing.T) {
	checkLinks := func(t *testing.T, prefix string) {
		t.Helper()
		for _, name := range []string{"peers-broker", "peers-relay"} {
			link := filepath.Join(prefix, name)
			info, err := os.Lstat(link)
			if err != nil {
				t.Fatalf("the %s link is missing: %v", name, err)
			}
			if info.Mode()&os.ModeSymlink == 0 {
				t.Fatalf("%s is not a symbolic link", link)
			}
			target, err := os.Readlink(link)
			if err != nil {
				t.Fatalf("reading %s: %v", link, err)
			}
			if target != "peers" {
				t.Errorf("%s points at %q, want the relative target %q", link, target, "peers")
			}
		}
	}

	t.Run("user install with service", func(t *testing.T) {
		f := newFixture(t)
		_, stderr, code := f.run(nil)
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		checkLinks(t, f.pathUnderHome(t, ".local", "bin"))
		states := readLines(t, f.linksLog)
		if len(states) != 1 || states[0] != "present" {
			t.Errorf("the links seen by peers-broker install = %q, want [present]", states)
		}
	})

	t.Run("system install", func(t *testing.T) {
		f := newFixture(t)
		prefix := f.systemPrefix(t)
		_, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix)...)
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		checkLinks(t, prefix)
		states := readLines(t, f.linksLog)
		if len(states) != 1 || states[0] != "present" {
			t.Errorf("the links seen by peers-broker install = %q, want [present]", states)
		}
	})

	t.Run("no service", func(t *testing.T) {
		f := newFixture(t)
		_, stderr, code := f.run(nil, "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		checkLinks(t, f.pathUnderHome(t, ".local", "bin"))
	})

	t.Run("a rerun keeps the links", func(t *testing.T) {
		f := newFixture(t)
		if _, stderr, code := f.run(nil, "--no-service", "--no-mcp"); code != 0 {
			t.Fatalf("first run exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		prefix := f.pathUnderHome(t, ".local", "bin")
		before := map[string]os.FileInfo{}
		for _, name := range []string{"peers-broker", "peers-relay"} {
			info, err := os.Lstat(filepath.Join(prefix, name))
			if err != nil {
				t.Fatalf("reading the %s link: %v", name, err)
			}
			before[name] = info
		}
		if _, stderr, code := f.run(nil, "--no-service", "--no-mcp"); code != 0 {
			t.Fatalf("second run exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		for _, name := range []string{"peers-broker", "peers-relay"} {
			after, err := os.Lstat(filepath.Join(prefix, name))
			if err != nil {
				t.Fatalf("reading the %s link after the rerun: %v", name, err)
			}
			if !os.SameFile(before[name], after) {
				t.Errorf("the rerun replaced the %s link although its target was already peers", name)
			}
		}
	})

	t.Run("replaces a symbolic link to a file", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "bin")
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		victim := filepath.Join(f.base, "link-victim")
		const victimContent = "the install must not rewrite this file\n"
		if err := os.WriteFile(victim, []byte(victimContent), 0o644); err != nil {
			t.Fatalf("writing %s: %v", victim, err)
		}
		if err := os.Symlink(victim, filepath.Join(prefix, "peers-broker")); err != nil {
			t.Fatalf("creating the symbolic link: %v", err)
		}
		if _, stderr, code := f.run(nil, "--prefix", prefix, "--no-service", "--no-mcp"); code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		checkLinks(t, prefix)
		if got := readFile(t, victim); got != victimContent {
			t.Errorf("the link target was rewritten: %q", got)
		}
	})

	t.Run("replaces a symbolic link to a directory", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "bin")
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		elsewhere := filepath.Join(f.base, "elsewhere")
		if err := os.MkdirAll(elsewhere, 0o755); err != nil {
			t.Fatalf("creating %s: %v", elsewhere, err)
		}
		kept := filepath.Join(elsewhere, "keep")
		if err := os.WriteFile(kept, []byte("keep\n"), 0o644); err != nil {
			t.Fatalf("writing %s: %v", kept, err)
		}
		if err := os.Symlink(elsewhere, filepath.Join(prefix, "peers-relay")); err != nil {
			t.Fatalf("creating the symbolic link: %v", err)
		}
		if _, stderr, code := f.run(nil, "--prefix", prefix, "--no-service", "--no-mcp"); code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		checkLinks(t, prefix)
		entries, err := os.ReadDir(elsewhere)
		if err != nil {
			t.Fatalf("reading %s: %v", elsewhere, err)
		}
		if len(entries) != 1 || entries[0].Name() != "keep" {
			t.Errorf("the directory behind the replaced link changed: %v", entries)
		}
	})

	t.Run("refuses a regular file at peers-broker", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "bin")
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		blocker := filepath.Join(prefix, "peers-broker")
		if err := os.WriteFile(blocker, []byte("not a link\n"), 0o644); err != nil {
			t.Fatalf("writing %s: %v", blocker, err)
		}
		binary := filepath.Join(prefix, "peers")
		const existing = "#!/bin/sh\nexit 0\n"
		if err := os.WriteFile(binary, []byte(existing), 0o755); err != nil {
			t.Fatalf("writing %s: %v", binary, err)
		}
		_, stderr, code := f.run(nil, "--prefix", prefix, "--no-service", "--no-mcp")
		if code != 1 {
			t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
		}
		mustContain(t, "stderr", stderr, blocker)
		if got := readFile(t, binary); got != existing {
			t.Errorf("the binary at the target path was replaced: %q", got)
		}
		if _, err := os.Lstat(filepath.Join(prefix, "peers-relay")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the other link was created: %v", err)
		}
		if calls := readLines(t, f.agentLog); len(calls) != 0 {
			t.Errorf("the binary was run after the refusal: %q", calls)
		}
	})

	t.Run("refuses a directory at peers-relay", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "bin")
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		blocker := filepath.Join(prefix, "peers-relay")
		if err := os.MkdirAll(blocker, 0o755); err != nil {
			t.Fatalf("creating %s: %v", blocker, err)
		}
		binary := filepath.Join(prefix, "peers")
		const existing = "#!/bin/sh\nexit 0\n"
		if err := os.WriteFile(binary, []byte(existing), 0o755); err != nil {
			t.Fatalf("writing %s: %v", binary, err)
		}
		_, stderr, code := f.run(nil, "--prefix", prefix, "--no-service", "--no-mcp")
		if code != 1 {
			t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
		}
		mustContain(t, "stderr", stderr, blocker)
		if got := readFile(t, binary); got != existing {
			t.Errorf("the binary at the target path was replaced: %q", got)
		}
		if _, err := os.Lstat(filepath.Join(prefix, "peers-broker")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the other link was created: %v", err)
		}
		if calls := readLines(t, f.agentLog); len(calls) != 0 {
			t.Errorf("the binary was run after the refusal: %q", calls)
		}
	})

	t.Run("keeps a replaced peers-broker link when peers-relay fails", func(t *testing.T) {
		f := newFixture(t)
		// The fake ln fails only the peers-relay creation, so the install has
		// already replaced peers-broker when the failure stops it.
		writeExecutable(t, filepath.Join(f.fakes, "ln"),
			strings.ReplaceAll(fakeLn, "@REAL_LN@", shellQuote(mustLookPath(t, "ln"))))
		prefix := filepath.Join(f.base, "bin")
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		victim := filepath.Join(f.base, "link-victim")
		if err := os.WriteFile(victim, []byte("not a link\n"), 0o644); err != nil {
			t.Fatalf("writing %s: %v", victim, err)
		}
		if err := os.Symlink(victim, filepath.Join(prefix, "peers-broker")); err != nil {
			t.Fatalf("creating the symbolic link: %v", err)
		}
		_, stderr, code := f.run(map[string]string{"FAKE_LN_FAIL_NAME": "peers-relay"}, "--prefix", prefix)
		if code != 1 {
			t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
		}
		mustContain(t, "stderr", stderr, filepath.Join(prefix, "peers-relay"))
		target, err := os.Readlink(filepath.Join(prefix, "peers-broker"))
		if err != nil {
			t.Fatalf("reading the replaced peers-broker link: %v", err)
		}
		if target != "peers" {
			t.Errorf("peers-broker points at %q after the failure, want %q: the replaced link was rolled back", target, "peers")
		}
		if _, err := os.Lstat(filepath.Join(prefix, "peers-relay")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("peers-relay exists after its creation failed: %v", err)
		}
		if _, err := os.Stat(filepath.Join(prefix, "peers")); err != nil {
			t.Errorf("the installed binary is missing: %v", err)
		}
		// The failure stopped the script before the service step, so only the
		// version check of the installed binary ran.
		if calls := readLines(t, f.agentLog); len(calls) != 1 || calls[0] != "peers --version" {
			t.Errorf("the binary calls after the failure = %q, want only the version check", calls)
		}
	})

	t.Run("replaces a dangling symbolic link at peers-broker", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "bin")
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		missing := filepath.Join(f.base, "gone-target")
		if err := os.Symlink(missing, filepath.Join(prefix, "peers-broker")); err != nil {
			t.Fatalf("creating the dangling link: %v", err)
		}
		if _, stderr, code := f.run(nil, "--prefix", prefix, "--no-service", "--no-mcp"); code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		checkLinks(t, prefix)
	})

	t.Run("refuses a regular file in a system install", func(t *testing.T) {
		f := newFixture(t)
		prefix := f.systemPrefix(t)
		resolved, err := filepath.EvalSymlinks(prefix)
		if err != nil {
			t.Fatalf("resolving %s: %v", prefix, err)
		}
		blocker := filepath.Join(resolved, "peers-broker")
		if err := os.WriteFile(blocker, []byte("not a link\n"), 0o644); err != nil {
			t.Fatalf("writing %s: %v", blocker, err)
		}
		_, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
		if code != 1 {
			t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
		}
		mustContain(t, "stderr", stderr, blocker)
		if _, err := os.Lstat(filepath.Join(resolved, "peers-relay")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the other link was created: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(resolved, "peers")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the binary was installed after the refusal: %v", err)
		}
		if calls := readLines(t, f.agentLog); len(calls) != 0 {
			t.Errorf("the binary was run after the refusal: %q", calls)
		}
	})

	t.Run("archive's own directory", func(t *testing.T) {
		f := newFixture(t)
		archive := f.resolvedArchive(t)
		if _, stderr, code := f.run(nil, "--prefix", archive, "--no-service", "--no-mcp"); code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		checkLinks(t, archive)
		if _, err := os.Stat(filepath.Join(archive, "peers")); err != nil {
			t.Errorf("the archive binary is missing after the install: %v", err)
		}
	})
}

// TestInstallScriptReadsDefinitionNamingBrokerLink checks that a service
// definition whose first field is D/peers-broker keeps D as the install
// directory, for a systemd user unit and a launchd agent alike.
func TestInstallScriptReadsDefinitionNamingBrokerLink(t *testing.T) {
	t.Run("linux unit", func(t *testing.T) {
		f := newFixture(t)
		dir := filepath.Join(f.base, "opt-bin")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
		writeServiceDefinition(t, f.userUnitPath(),
			"[Service]\nExecStart="+filepath.Join(dir, "peers-broker")+" run --allow-degraded\n")

		_, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Linux"}, "--user", "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
			t.Errorf("the binary is not in the definition's directory: %v", err)
		}
		mustHaveNoDefinitionWarning(t, stderr)
	})

	t.Run("darwin plist", func(t *testing.T) {
		f := newFixture(t)
		dir := filepath.Join(f.base, "opt-bin")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
		plist := `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
	<key>ProgramArguments</key>
	<array>
		<string>` + filepath.Join(dir, "peers-broker") + `</string>
		<string>run</string>
	</array>
</dict>
</plist>
`
		writeServiceDefinition(t, f.launchAgentPath(), plist)

		_, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Darwin"}, "--user", "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
		}
		if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
			t.Errorf("the binary is not in the definition's directory: %v", err)
		}
		mustHaveNoDefinitionWarning(t, stderr)
	})
}

// TestInstallScriptCompletionFailureIsolatesOneProgram checks that a failing
// completion costs only its own warning: the other programs' files are
// written, the install exits 0 and the warning names the program.
func TestInstallScriptCompletionFailureIsolatesOneProgram(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{
		"FAKE_COMPLETION_FAIL_PROGRAM": "peers-broker",
		"FAKE_COMPLETION_FAIL_SHELL":   "bash",
	}, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	bashDir := f.pathUnderHome(t, ".local", "share", "bash-completion", "completions")
	for _, program := range []string{"peers", "peers-relay"} {
		path := filepath.Join(bashDir, completionName(program, "bash"))
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the %s bash completion is missing: %v", program, err)
		}
	}
	if _, err := os.Stat(filepath.Join(bashDir, "peers-broker")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the failed peers-broker completion left a file: %v", err)
	}
	if warnings := linesContaining(stderr, "could not write the bash completion for peers-broker"); len(warnings) != 1 {
		t.Errorf("warnings for the peers-broker bash completion = %d, want 1\nstderr:\n%s", len(warnings), stderr)
	}
	if got := countLines(readLines(t, f.agentLog), "peers-broker completion fish"); got != 1 {
		t.Errorf("the peers-broker fish completion was not written although only its bash completion failed: %q", readLines(t, f.agentLog))
	}
}

func TestInstallScriptUserCompletions(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(nil, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	for _, program := range completionPrograms {
		bash := f.pathUnderHome(t, ".local", "share", "bash-completion", "completions", completionName(program, "bash"))
		fish := f.pathUnderHome(t, ".config", "fish", "completions", completionName(program, "fish"))
		for _, path := range []string{bash, fish} {
			if _, err := os.Stat(path); err != nil {
				t.Errorf("the completion file %s is missing: %v", path, err)
			}
		}
		mustContain(t, program+" bash completion", readFile(t, bash), "# "+program+" completion")
		mustContain(t, program+" fish completion", readFile(t, fish), "# "+program+" completion")
	}

	zsh := f.pathUnderHome(t, ".local", "share", "zsh", "site-functions", "_peers")
	if _, err := os.Stat(zsh); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the user install wrote the zsh completion %s: %v", zsh, err)
	}
	mustContain(t, "stdout", stdout, "the zsh completion was not installed")
	for _, program := range completionPrograms {
		mustContain(t, "stdout", stdout, f.pathUnderHome(t, ".local", "bin", program)+" completion zsh > ~/.zfunc/_"+program)
	}

	if _, err := os.Stat(f.pathUnderHome(t, ".local", "share", "man")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the user install wrote man pages: %v", err)
	}

	agent := readLines(t, f.agentLog)
	for _, program := range completionPrograms {
		for _, shell := range []string{"bash", "fish"} {
			want := program + " completion " + shell
			if got := countLines(agent, want); got != 1 {
				t.Errorf("%q calls = %d, want 1; calls: %q", want, got, agent)
			}
		}
		if got := countLines(agent, program+" completion zsh"); got != 0 {
			t.Errorf("%s completion zsh calls = %d, want none; calls: %q", program, got, agent)
		}
	}
}

// TestInstallScriptSkipsFishWhenFishIsMissing checks that the fish completion
// and the fish configuration directory are not created when fish is absent.
func TestInstallScriptSkipsFishWhenFishIsMissing(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(map[string]string{"PATH": f.pathWithout(t, "fish")},
		"--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	fish := f.pathUnderHome(t, ".config", "fish", "completions", "peers.fish")
	if _, err := os.Stat(fish); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the fish completion %s exists although fish is missing: %v", fish, err)
	}
	if _, err := os.Stat(f.pathUnderHome(t, ".config")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the fish configuration directory was created although fish is missing")
	}
	agent := readLines(t, f.agentLog)
	for _, program := range completionPrograms {
		if got := countLines(agent, program+" completion fish"); got != 0 {
			t.Errorf("%s completion fish calls = %d, want none; calls: %q", program, got, agent)
		}
		bash := f.pathUnderHome(t, ".local", "share", "bash-completion", "completions", completionName(program, "bash"))
		if _, err := os.Stat(bash); err != nil {
			t.Errorf("the %s bash completion is missing: %v", program, err)
		}
	}
}

func TestInstallScriptSystemCompletionsAndManPages(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("")
	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	for _, program := range completionPrograms {
		for _, shell := range []string{"bash", "zsh", "fish"} {
			path := f.systemShare(t, completionShareDir(shell), completionName(program, shell))
			if _, err := os.Stat(path); err != nil {
				t.Errorf("the installed %s %s completion is missing: %v", program, shell, err)
			}
			mustContain(t, program+" "+shell+" completion", readFile(t, path), "# "+program+" completion")
		}
	}
	for _, path := range []string{
		f.systemShare(t, "man", "man1", "peers.1"),
		f.systemShare(t, "man", "man1", "peers-update.1"),
		f.systemShare(t, "man", "man8", "peers-broker.8"),
	} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the installed file %s is missing: %v", path, err)
		}
	}
	mustContain(t, "man page", readFile(t, f.systemShare(t, "man", "man1", "peers.1")), ".TH PEERS")

	agent := readLines(t, f.agentLog)
	for _, program := range completionPrograms {
		for _, shell := range []string{"bash", "zsh", "fish"} {
			want := program + " completion " + shell
			if got := countLines(agent, want); got != 1 {
				t.Errorf("%q calls = %d, want 1; calls: %q", want, got, agent)
			}
		}
	}
	mustNotContain(t, "stdout", stdout, "the zsh completion was not installed")
}

// TestInstallScriptSystemSkipsFishWhenFishIsMissing checks that a system
// install without fish writes the other completions and the man pages, but
// neither the fish completion nor its configuration directory.
func TestInstallScriptSystemSkipsFishWhenFishIsMissing(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("")
	env["PATH"] = f.pathWithout(t, "fish")
	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	for _, program := range completionPrograms {
		for _, shell := range []string{"bash", "zsh"} {
			path := f.systemShare(t, completionShareDir(shell), completionName(program, shell))
			if _, err := os.Stat(path); err != nil {
				t.Errorf("the installed %s %s completion is missing: %v", program, shell, err)
			}
		}
	}
	if _, err := os.Stat(f.systemShare(t, "man", "man1", "peers.1")); err != nil {
		t.Errorf("the installed man page is missing: %v", err)
	}
	if _, err := os.Stat(f.systemShare(t, "fish")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the fish configuration directory was created although fish is missing: %v", err)
	}
	agent := readLines(t, f.agentLog)
	for _, program := range completionPrograms {
		if got := countLines(agent, program+" completion fish"); got != 0 {
			t.Errorf("%s completion fish calls = %d, want none; calls: %q", program, got, agent)
		}
	}
}

// TestInstallScriptWarnsAboutCompletionFailure checks that a completion that
// cannot be written is a warning: the service is already installed and the
// script still succeeds.
func TestInstallScriptWarnsAboutCompletionFailure(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(map[string]string{"FAKE_AGENT_COMPLETION_EXIT": "1"})
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	mustContain(t, "stderr", stderr, "warning: could not write the bash completion")
	if got := countLines(readLines(t, f.agentLog), "peers-broker install"); got != 1 {
		t.Errorf("peers-broker install calls = %d, want 1; the failure must not undo the install", got)
	}
	mustContain(t, "stdout", stdout, "MCP:")
}

// TestInstallScriptWarnsAboutManPageFailure checks the same for the man pages:
// a regular file where the man directory belongs skips every page with one
// warning, not one per page, and the warning names no file in the installer's
// own directory, which the online installer deletes on exit.
func TestInstallScriptWarnsAboutManPageFailure(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	// A regular file where the man directory belongs is refused, not written
	// through.
	manDir := filepath.Join(f.destdir, "usr", "local", "share", "man", "man1")
	if err := os.MkdirAll(filepath.Dir(manDir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manDir, []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	prefix := f.systemPrefix(t)
	stdout, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if got := strings.Count(stderr, "skipped the man pages"); got != 1 {
		t.Errorf("man-page skip warnings = %d, want 1\nstderr:\n%s", got, stderr)
	}
	for _, want := range []string{"is not a directory", "copy them from the man/ directory of the release archive into"} {
		mustContain(t, "stderr", stderr, want)
	}
	mustNotContain(t, "stderr", stderr, filepath.Join(f.resolvedArchive(t), "man"))
	mustNotContain(t, "stderr", stderr, "install -m 0644")
}

// TestInstallScriptSystemCompletionReplacesSymlink checks that a system install
// replaces a symlink at the completion target instead of writing through it.
// The directory may be owned by another account, so a symlink there would
// otherwise let that account truncate any file the install can write.
func TestInstallScriptSystemCompletionReplacesSymlink(t *testing.T) {
	for _, program := range completionPrograms {
		t.Run(program, func(t *testing.T) {
			f := newFixture(t)
			zshDir := f.systemShare(t, "zsh", "site-functions")
			if err := os.MkdirAll(zshDir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", zshDir, err)
			}
			victim := filepath.Join(f.base, "symlink-target")
			const victimContent = "the install must not rewrite this file\n"
			if err := os.WriteFile(victim, []byte(victimContent), 0o644); err != nil {
				t.Fatalf("writing %s: %v", victim, err)
			}
			target := filepath.Join(zshDir, completionName(program, "zsh"))
			if err := os.Symlink(victim, target); err != nil {
				t.Fatalf("creating the symlink %s: %v", target, err)
			}

			prefix := f.systemPrefix(t)
			_, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
			}

			if got := readFile(t, victim); got != victimContent {
				t.Errorf("the symlink target was rewritten: %q", got)
			}
			info, err := os.Lstat(target)
			if err != nil {
				t.Fatalf("reading %s: %v", target, err)
			}
			if info.Mode()&os.ModeSymlink != 0 {
				t.Errorf("%s is still a symlink; the completion must replace the link itself", target)
			}
			mustContain(t, program+" zsh completion", readFile(t, target), "# "+program+" completion")
		})
	}
}

// TestInstallScriptSystemWritesInSudoUserDirectoryAsTheAccount checks that a
// completion directory owned by the account that ran sudo is written by that
// account through sudo -u: mktemp, the copy of the generated content, chmod and
// mv all run as the account, and root runs none of them in the directory. A
// process of the account that swapped a temporary file for a link therefore
// cannot make root write through it.
func TestInstallScriptSystemWritesInSudoUserDirectoryAsTheAccount(t *testing.T) {
	f := newFixture(t)
	zshDir := f.systemShare(t, "zsh", "site-functions")
	if err := os.MkdirAll(zshDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", zshDir, err)
	}
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_ID_UID_FOR_NAME"] = "2100"
	env["FAKE_STAT_UNSAFE_PATH"] = zshDir
	env["FAKE_STAT_UNSAFE_OWNER"] = "2100"
	env["FAKE_STAT_UNSAFE_MODE"] = "755"

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, program := range completionPrograms {
		mustContain(t, program+" zsh completion", readFile(t, filepath.Join(zshDir, completionName(program, "zsh"))), "# "+program+" completion")
	}

	seen := map[string]bool{}
	for _, line := range readLines(t, f.writeLog) {
		if !strings.Contains(line, zshDir) {
			continue
		}
		if !strings.Contains(line, "as=alice") {
			t.Errorf("root operated in the account's directory: %q", line)
		}
		for _, op := range []string{"mktemp", "cp", "chmod", "mv"} {
			if strings.HasPrefix(line, op+" ") {
				seen[op] = true
			}
		}
	}
	for _, op := range []string{"mktemp", "cp", "chmod", "mv"} {
		if !seen[op] {
			t.Errorf("no %s call for %s ran as the account; log: %q", op, zshDir, readLines(t, f.writeLog))
		}
	}
}

// TestInstallScriptSystemCreatesSudoUserDirectoryAsTheAccount checks that a
// missing completion directory under one owned by the account that ran sudo is
// created by that account, so root never creates a directory inside it.
func TestInstallScriptSystemCreatesSudoUserDirectoryAsTheAccount(t *testing.T) {
	f := newFixture(t)
	zshParent := f.systemShare(t, "zsh")
	if err := os.MkdirAll(zshParent, 0o755); err != nil {
		t.Fatalf("creating %s: %v", zshParent, err)
	}
	zshDir := filepath.Join(zshParent, "site-functions")
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_ID_UID_FOR_NAME"] = "2100"
	env["FAKE_STAT_UNSAFE_PATH"] = zshParent
	env["FAKE_STAT_UNSAFE_OWNER"] = "2100"
	env["FAKE_STAT_UNSAFE_MODE"] = "755"

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	created := false
	for _, line := range readLines(t, f.writeLog) {
		if !strings.HasPrefix(line, "mkdir ") || !strings.Contains(line, zshDir) {
			continue
		}
		created = true
		if !strings.Contains(line, "as=alice") {
			t.Errorf("root created the directory in the account's tree: %q", line)
		}
	}
	if !created {
		t.Errorf("no mkdir call for %s was logged; log: %q", zshDir, readLines(t, f.writeLog))
	}
}

// TestInstallScriptSystemCreatesNestedDirectoryAsTheAccount checks that a
// missing directory below an ancestor owned by the account that ran sudo is
// created by that account even when the immediate parent is root-owned. The
// account owns share but not zsh, so after zsh passes its check the account can
// replace zsh with a link to a root-owned directory. The link is put in place
// just before the mkdir: root's mkdir would create site-functions inside the
// root-owned directory, while the account's own mkdir fails there.
func TestInstallScriptSystemCreatesNestedDirectoryAsTheAccount(t *testing.T) {
	f := newFixture(t)
	zshParent := f.systemShare(t, "zsh")
	if err := os.MkdirAll(zshParent, 0o755); err != nil {
		t.Fatalf("creating %s: %v", zshParent, err)
	}
	shareDir := f.systemShare(t)
	rootDir := filepath.Join(f.base, "root-owned")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", rootDir, err)
	}
	zshDir := filepath.Join(zshParent, "site-functions")
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_ID_UID_FOR_NAME"] = "2100"
	env["FAKE_STAT_UNSAFE_PATH"] = shareDir
	env["FAKE_STAT_UNSAFE_OWNER"] = "2100"
	env["FAKE_STAT_UNSAFE_MODE"] = "755"
	env["FAKE_MKDIR_SWAP_DIR"] = zshParent
	env["FAKE_MKDIR_SWAP_TARGET"] = rootDir
	env["FAKE_MKDIR_REFUSE_DROPPED"] = "1"

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	entries, err := os.ReadDir(rootDir)
	if err != nil {
		t.Fatalf("reading %s: %v", rootDir, err)
	}
	if len(entries) != 0 {
		t.Errorf("the install created %v in the root-owned directory through the swapped parent", entries)
	}
	mustContain(t, "stderr", stderr, "skipped the zsh completion")
	attempted := false
	for _, line := range readLines(t, f.writeLog) {
		if !strings.HasPrefix(line, "mkdir ") || !strings.Contains(line, zshDir) {
			continue
		}
		attempted = true
		if !strings.Contains(line, "as=alice") {
			t.Errorf("root created the directory below the account's ancestor: %q", line)
		}
	}
	if !attempted {
		t.Errorf("no mkdir call for %s was logged; log: %q", zshDir, readLines(t, f.writeLog))
	}
}

// TestInstallScriptSystemDoesNotWriteThroughSwappedTemporaryFile reproduces the
// write race: after mktemp the temporary file is replaced with a link to a
// victim, which a process of the account can do because it owns the directory.
// With the write run as that account the victim is untouched; root writing
// through the link would truncate it.
func TestInstallScriptSystemDoesNotWriteThroughSwappedTemporaryFile(t *testing.T) {
	f := newFixture(t)
	zshDir := f.systemShare(t, "zsh", "site-functions")
	if err := os.MkdirAll(zshDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", zshDir, err)
	}
	victim := filepath.Join(f.base, "victim")
	const victimContent = "the install must not truncate this file\n"
	if err := os.WriteFile(victim, []byte(victimContent), 0o644); err != nil {
		t.Fatalf("writing %s: %v", victim, err)
	}

	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_ID_UID_FOR_NAME"] = "2100"
	env["FAKE_STAT_UNSAFE_PATH"] = zshDir
	env["FAKE_STAT_UNSAFE_OWNER"] = "2100"
	env["FAKE_STAT_UNSAFE_MODE"] = "755"
	env["FAKE_MKTEMP_SYMLINK"] = victim
	env["FAKE_MKTEMP_SYMLINK_DIR"] = zshDir
	env["FAKE_CP_REFUSE_SYMLINK"] = "1"

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if got := readFile(t, victim); got != victimContent {
		t.Errorf("the swapped temporary file let the install rewrite the victim: %q", got)
	}
	mustContain(t, "stderr", stderr, "could not write the zsh completion")
}

// TestInstallScriptSystemDoesNotWriteThroughSwappedAncestor reproduces the
// ancestor-symlink attack. The account that ran sudo owns an intermediate
// directory, so it can replace the completion directory with a link to a
// root-owned directory right after the install checks the path. A second stat
// of the target would follow the link and read root as the owner, and root
// would then create and rename files inside the root-owned directory. The
// install must carry the result of the first check into the write, write as
// the account, and leave the root-owned directory untouched.
func TestInstallScriptSystemDoesNotWriteThroughSwappedAncestor(t *testing.T) {
	for _, program := range completionPrograms {
		t.Run(program, func(t *testing.T) {
			f := newFixture(t)
			zshDir := f.systemShare(t, "zsh", "site-functions")
			if err := os.MkdirAll(zshDir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", zshDir, err)
			}
			// The account owns the parent of the completion directory, which is what
			// lets it replace the directory itself; the directory is reported as
			// root-owned, as it is on the Homebrew layout.
			zshParent := f.systemShare(t, "zsh")
			rootDir := filepath.Join(f.base, "root-dir")
			if err := os.MkdirAll(rootDir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", rootDir, err)
			}
			victim := filepath.Join(rootDir, completionName(program, "zsh"))
			const victimContent = "the install must not overwrite this root-owned file\n"
			if err := os.WriteFile(victim, []byte(victimContent), 0o644); err != nil {
				t.Fatalf("writing %s: %v", victim, err)
			}

			prefix := f.systemPrefix(t)
			env := f.systemInstallEnv("alice")
			env["FAKE_ID_UID_FOR_NAME"] = "2100"
			env["FAKE_STAT_UNSAFE_PATH"] = zshParent
			env["FAKE_STAT_UNSAFE_OWNER"] = "2100"
			env["FAKE_STAT_UNSAFE_MODE"] = "755"
			// When a mktemp runs against the completion directory, the account has
			// already swapped it for a link to the root-owned directory. The account's
			// own mktemp cannot create a file there and fails; root must never run the
			// mktemp that would follow the link.
			env["FAKE_MKTEMP_SWAP_DIR"] = zshDir
			env["FAKE_MKTEMP_SWAP_TARGET"] = rootDir
			env["FAKE_MKTEMP_REFUSE_DROPPED"] = "1"

			stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}

			if got := readFile(t, victim); got != victimContent {
				t.Errorf("the root-owned file was overwritten through the swapped ancestor: %q", got)
			}
			entries, err := os.ReadDir(rootDir)
			if err != nil {
				t.Fatalf("reading %s: %v", rootDir, err)
			}
			if len(entries) != 1 || entries[0].Name() != completionName(program, "zsh") {
				t.Errorf("the install created files in the root-owned directory: %v", entries)
			}
			mustContain(t, "stderr", stderr, "could not write the zsh completion")
		})
	}
}

// TestInstallScriptRemovesStagingFileOnInterrupt checks that an interrupted
// system install does not leave its root-owned staging file behind. The
// completion is generated into a temporary file under /tmp; the fake peers
// signals the installer after that file is created, and the fake mktemp puts
// the staging file in a directory the test can inspect instead of /tmp.
func TestInstallScriptRemovesStagingFileOnInterrupt(t *testing.T) {
	for _, program := range completionPrograms {
		t.Run(program, func(t *testing.T) {
			f := newFixture(t)
			zshDir := f.systemShare(t, "zsh", "site-functions")
			if err := os.MkdirAll(zshDir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", zshDir, err)
			}
			stageDir := filepath.Join(f.base, "stage")
			if err := os.MkdirAll(stageDir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", stageDir, err)
			}

			prefix := f.systemPrefix(t)
			env := f.systemInstallEnv("alice")
			env["FAKE_ID_UID_FOR_NAME"] = "2100"
			env["FAKE_STAT_UNSAFE_PATH"] = zshDir
			env["FAKE_STAT_UNSAFE_OWNER"] = "2100"
			env["FAKE_STAT_UNSAFE_MODE"] = "755"
			env["FAKE_MKTEMP_STAGE_DIR"] = stageDir
			env["FAKE_PEERS_SIGNAL"] = "TERM"
			env["FAKE_PEERS_SIGNAL_SHELL"] = "zsh"
			env["FAKE_PEERS_SIGNAL_PROGRAM"] = program

			stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
			if code != 143 {
				t.Fatalf("exit = %d, want 143 from the SIGTERM trap\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			entries, err := os.ReadDir(stageDir)
			if err != nil {
				t.Fatalf("reading %s: %v", stageDir, err)
			}
			if len(entries) != 0 {
				t.Errorf("the interrupt left staging files behind: %v", entries)
			}
		})
	}
}

// TestInstallScriptDoesNotRemoveARecreatedStagingPath checks that the install
// clears the staging path once it has removed the file. Otherwise the exit trap
// removes whatever another process creates at that path between the removal and
// the exit. The chmod of the completion's temporary file runs right after the
// removal and recreates a file at the recorded path; the trap must leave it.
func TestInstallScriptDoesNotRemoveARecreatedStagingPath(t *testing.T) {
	f := newFixture(t)
	zshDir := f.systemShare(t, "zsh", "site-functions")
	if err := os.MkdirAll(zshDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", zshDir, err)
	}
	stageDir := filepath.Join(f.base, "stage")
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", stageDir, err)
	}
	stageLog := filepath.Join(f.base, "stage-path")

	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_ID_UID_FOR_NAME"] = "2100"
	env["FAKE_STAT_UNSAFE_PATH"] = zshDir
	env["FAKE_STAT_UNSAFE_OWNER"] = "2100"
	env["FAKE_STAT_UNSAFE_MODE"] = "755"
	env["FAKE_MKTEMP_STAGE_DIR"] = stageDir
	env["FAKE_STAGE_PATH_LOG"] = stageLog
	env["FAKE_CHMOD_RESTORE_STAGE"] = "1"

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	stages := readLines(t, stageLog)
	if len(stages) == 0 {
		t.Fatalf("the fake mktemp recorded no staging path")
	}
	stage := stages[0]
	content, err := os.ReadFile(stage)
	if err != nil {
		t.Fatalf("the exit trap removed the file recreated at the staging path %s: %v", stage, err)
	}
	mustContain(t, "recreated file", string(content), "recreated after the install removed the staging file")
}

// TestInstallScriptSystemSkipsCompletionThroughSymlinkedParent checks that a
// symbolic link in the install path is refused before any directory is created
// through it.
func TestInstallScriptSystemSkipsCompletionThroughSymlinkedParent(t *testing.T) {
	f := newFixture(t)
	shareDir := filepath.Dir(f.systemShare(t, "zsh"))
	if err := os.MkdirAll(shareDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", shareDir, err)
	}
	elsewhere := filepath.Join(f.base, "elsewhere")
	if err := os.MkdirAll(elsewhere, 0o755); err != nil {
		t.Fatalf("creating %s: %v", elsewhere, err)
	}
	if err := os.Symlink(elsewhere, filepath.Join(shareDir, "zsh")); err != nil {
		t.Fatalf("creating the symlinked parent: %v", err)
	}

	prefix := f.systemPrefix(t)
	stdout, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, want := range []string{"skipped the zsh completion", "is a symbolic link", "install it with:"} {
		mustContain(t, "stderr", stderr, want)
	}
	entries, err := os.ReadDir(elsewhere)
	if err != nil {
		t.Fatalf("reading %s: %v", elsewhere, err)
	}
	if len(entries) != 0 {
		t.Errorf("the install created %v through the symlinked parent", entries)
	}
	if _, err := os.Stat(f.systemShare(t, "bash-completion", "completions", "peers")); err != nil {
		t.Errorf("the bash completion is missing although only the zsh tree is unsafe: %v", err)
	}
}

// TestInstallScriptSystemCompletionReplacesSymlinkToDirectory checks the same
// replacement for a symlink that points at a directory, which mv would
// otherwise follow and move the completed file inside.
func TestInstallScriptSystemCompletionReplacesSymlinkToDirectory(t *testing.T) {
	for _, program := range completionPrograms {
		t.Run(program, func(t *testing.T) {
			f := newFixture(t)
			zshDir := f.systemShare(t, "zsh", "site-functions")
			if err := os.MkdirAll(zshDir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", zshDir, err)
			}
			elsewhere := filepath.Join(f.base, "elsewhere")
			if err := os.MkdirAll(elsewhere, 0o755); err != nil {
				t.Fatalf("creating %s: %v", elsewhere, err)
			}
			target := filepath.Join(zshDir, completionName(program, "zsh"))
			if err := os.Symlink(elsewhere, target); err != nil {
				t.Fatalf("creating the symlink %s: %v", target, err)
			}

			prefix := f.systemPrefix(t)
			_, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
			}
			entries, err := os.ReadDir(elsewhere)
			if err != nil {
				t.Fatalf("reading %s: %v", elsewhere, err)
			}
			if len(entries) != 0 {
				t.Errorf("the completion was moved into the linked directory: %v", entries)
			}
			info, err := os.Lstat(target)
			if err != nil {
				t.Fatalf("reading %s: %v", target, err)
			}
			if info.Mode()&os.ModeSymlink != 0 {
				t.Errorf("%s is still a symlink; the completion must replace the link itself", target)
			}
			mustContain(t, program+" zsh completion", readFile(t, target), "# "+program+" completion")
		})
	}
}

// TestInstallScriptSystemCompletionSkipsDirectoryTarget checks that a directory
// at the completion target is refused with a warning instead of receiving the
// renamed temporary file.
func TestInstallScriptSystemCompletionSkipsDirectoryTarget(t *testing.T) {
	for _, program := range completionPrograms {
		t.Run(program, func(t *testing.T) {
			f := newFixture(t)
			target := filepath.Join(f.systemShare(t, "zsh", "site-functions"), completionName(program, "zsh"))
			if err := os.MkdirAll(target, 0o755); err != nil {
				t.Fatalf("creating %s: %v", target, err)
			}
			sentinel := filepath.Join(target, "keep")
			if err := os.WriteFile(sentinel, []byte("keep\n"), 0o644); err != nil {
				t.Fatalf("writing %s: %v", sentinel, err)
			}

			prefix := f.systemPrefix(t)
			_, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
			}
			for _, want := range []string{"skipped the zsh completion for " + program, target + " is a directory", "install it with:"} {
				mustContain(t, "stderr", stderr, want)
			}
			entries, err := os.ReadDir(target)
			if err != nil {
				t.Fatalf("reading %s: %v", target, err)
			}
			if len(entries) != 1 || entries[0].Name() != "keep" {
				t.Errorf("the completion was moved into the target directory: %v", entries)
			}
			if _, err := os.Stat(f.systemShare(t, "bash-completion", "completions", completionName(program, "bash"))); err != nil {
				t.Errorf("the %s bash completion is missing although only the zsh target is a directory: %v", program, err)
			}
		})
	}
}

// TestInstallScriptSystemCompletionFailureKeepsTarget checks that a completion
// that cannot be generated leaves the existing file alone and removes its
// temporary file.
func TestInstallScriptSystemCompletionFailureKeepsTarget(t *testing.T) {
	f := newFixture(t)
	bashDir := f.systemShare(t, "bash-completion", "completions")
	if err := os.MkdirAll(bashDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", bashDir, err)
	}
	target := filepath.Join(bashDir, "peers")
	const original = "# completion from an earlier install\n"
	if err := os.WriteFile(target, []byte(original), 0o644); err != nil {
		t.Fatalf("writing %s: %v", target, err)
	}

	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("")
	env["FAKE_AGENT_COMPLETION_EXIT"] = "1"
	_, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "warning: could not write the bash completion")
	if got := readFile(t, target); got != original {
		t.Errorf("the failed completion run changed the target: %q", got)
	}
	entries, err := os.ReadDir(bashDir)
	if err != nil {
		t.Fatalf("reading %s: %v", bashDir, err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".peers-") {
			t.Errorf("a temporary file %s was left behind", entry.Name())
		}
	}
}

// TestInstallScriptSystemWritesGroupWritableShare checks that a system install
// writes every completion and man page when the share directory is writable by
// its group: the owner and the permission bits of the directories do not
// decide whether a file is written.
func TestInstallScriptSystemWritesGroupWritableShare(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("")
	env["FAKE_STAT_UNSAFE_PATH"] = f.systemShare(t)
	env["FAKE_STAT_UNSAFE_OWNER"] = "0"
	env["FAKE_STAT_UNSAFE_MODE"] = "775"

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, path := range []string{
		f.systemShare(t, "bash-completion", "completions", "peers"),
		f.systemShare(t, "zsh", "site-functions", "_peers"),
		f.systemShare(t, "man", "man1", "peers.1"),
		f.systemShare(t, "man", "man1", "peers-update.1"),
	} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the installed file %s is missing: %v", path, err)
		}
	}
	if strings.Contains(stderr, "warning") {
		t.Errorf("stderr has a warning although every file was written:\n%s", stderr)
	}
}

// TestInstallScriptSystemWritesInForeignCompletionDirectory checks that a
// completion directory owned by another account is written: the owner only
// decides whether the account that ran sudo writes, and here root does.
func TestInstallScriptSystemWritesInForeignCompletionDirectory(t *testing.T) {
	f := newFixture(t)
	zshDir := f.systemShare(t, "zsh", "site-functions")
	if err := os.MkdirAll(zshDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", zshDir, err)
	}
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_ID_UID_FOR_NAME"] = "2100"
	env["FAKE_STAT_UNSAFE_PATH"] = zshDir
	env["FAKE_STAT_UNSAFE_OWNER"] = "501"
	env["FAKE_STAT_UNSAFE_MODE"] = "755"

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(filepath.Join(zshDir, "_peers")); err != nil {
		t.Errorf("the zsh completion is missing: %v", err)
	}
	for _, line := range readLines(t, f.writeLog) {
		if strings.Contains(line, zshDir) && strings.Contains(line, "as=alice") {
			t.Errorf("the account that ran sudo operated in a directory it does not own: %q", line)
		}
	}
	if strings.Contains(stderr, "warning") {
		t.Errorf("stderr has a warning although the completion was written:\n%s", stderr)
	}
}

// TestInstallScriptSystemSkipsManPagesThroughSymlinkedDirectory checks that a
// symbolic link at the man directory's level still skips every man page, with
// one warning for each of the two man sections, and writes nothing through the
// link.
func TestInstallScriptSystemSkipsManPagesThroughSymlinkedDirectory(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	shareDir := f.systemShare(t)
	if err := os.MkdirAll(shareDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", shareDir, err)
	}
	elsewhere := filepath.Join(f.base, "elsewhere")
	if err := os.MkdirAll(elsewhere, 0o755); err != nil {
		t.Fatalf("creating %s: %v", elsewhere, err)
	}
	if err := os.Symlink(elsewhere, filepath.Join(shareDir, "man")); err != nil {
		t.Fatalf("creating the symlinked man directory: %v", err)
	}

	prefix := f.systemPrefix(t)
	stdout, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if got := strings.Count(stderr, "skipped the man pages"); got != 2 {
		t.Errorf("man-page skip warnings = %d, want 2, one per man section\nstderr:\n%s", got, stderr)
	}
	mustContain(t, "stderr", stderr, "is a symbolic link")
	entries, err := os.ReadDir(elsewhere)
	if err != nil {
		t.Fatalf("reading %s: %v", elsewhere, err)
	}
	if len(entries) != 0 {
		t.Errorf("the install wrote %v through the symlinked man directory", entries)
	}
}

// TestInstallScriptSystemReplacesSymlinkAtManPageTarget checks that a symbolic
// link at a man page's own place is replaced rather than followed, like a
// completion's.
func TestInstallScriptSystemReplacesSymlinkAtManPageTarget(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	manDir := f.systemShare(t, "man", "man1")
	if err := os.MkdirAll(manDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", manDir, err)
	}
	victim := filepath.Join(f.base, "man-page-victim")
	const victimContent = "the install must not rewrite this file\n"
	if err := os.WriteFile(victim, []byte(victimContent), 0o644); err != nil {
		t.Fatalf("writing %s: %v", victim, err)
	}
	target := filepath.Join(manDir, "peers.1")
	if err := os.Symlink(victim, target); err != nil {
		t.Fatalf("creating the symlink %s: %v", target, err)
	}

	prefix := f.systemPrefix(t)
	_, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if got := readFile(t, victim); got != victimContent {
		t.Errorf("the symlink target was rewritten: %q", got)
	}
	info, err := os.Lstat(target)
	if err != nil {
		t.Fatalf("reading %s: %v", target, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		t.Errorf("%s is still a symlink; the man page must replace the link itself", target)
	}
	mustContain(t, "man page", readFile(t, target), ".TH PEERS")
}

// TestInstallScriptSystemReplacesDanglingSymlinkAtManPageTarget checks that a
// dangling symbolic link at a man page's own place is replaced rather than
// followed. An install that only writes through the link would create or
// truncate the file the link points at, which an account that can write the man
// directory could choose.
func TestInstallScriptSystemReplacesDanglingSymlinkAtManPageTarget(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	manDir := f.systemShare(t, "man", "man1")
	if err := os.MkdirAll(manDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", manDir, err)
	}
	victim := filepath.Join(f.base, "dangling-man-page-victim")
	target := filepath.Join(manDir, "peers.1")
	if err := os.Symlink(victim, target); err != nil {
		t.Fatalf("creating the symlink %s: %v", target, err)
	}

	prefix := f.systemPrefix(t)
	_, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if _, err := os.Lstat(victim); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the install followed the dangling link and created %s: %v", victim, err)
	}
	info, err := os.Lstat(target)
	if err != nil {
		t.Fatalf("reading %s: %v", target, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		t.Errorf("%s is still a symlink; the man page must replace the link itself", target)
	}
	mustContain(t, "man page", readFile(t, target), ".TH PEERS")
}

// TestInstallScriptSystemRemovesDanglingManPageLinkAsTheAccount checks that a
// dangling symbolic link at a man page's own place is removed by the account
// that ran sudo when that account owns the man directory, before install(1)
// writes the page. The fake install, like Apple's, follows a dangling link, so
// skipping the removal would create the link's destination as a root-owned file
// and leave the link in place.
func TestInstallScriptSystemRemovesDanglingManPageLinkAsTheAccount(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	manDir := f.systemShare(t, "man", "man1")
	if err := os.MkdirAll(manDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", manDir, err)
	}
	victim := filepath.Join(f.base, "dangling-man-page-victim")
	target := filepath.Join(manDir, "peers.1")
	if err := os.Symlink(victim, target); err != nil {
		t.Fatalf("creating the symlink %s: %v", target, err)
	}

	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_ID_UID_FOR_NAME"] = "2100"
	env["FAKE_STAT_UNSAFE_PATH"] = manDir
	env["FAKE_STAT_UNSAFE_OWNER"] = "2100"
	env["FAKE_STAT_UNSAFE_MODE"] = "755"

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Lstat(victim); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the install followed the dangling link and created %s: %v", victim, err)
	}
	info, err := os.Lstat(target)
	if err != nil {
		t.Fatalf("reading %s: %v", target, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		t.Errorf("%s is still a symlink; the man page must replace the link itself", target)
	}
	if !info.Mode().IsRegular() {
		t.Errorf("%s is not a regular file; mode = %v", target, info.Mode())
	}
	mustContain(t, "man page", readFile(t, target), ".TH PEERS")
}

// TestInstallScriptSystemWarnsAboutUnwrittenManPages checks that man pages that
// cannot be written produce one warning naming every page, not one per page.
func TestInstallScriptSystemWarnsAboutUnwrittenManPages(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	manDir := f.systemShare(t, "man", "man1")
	for _, name := range []string{"peers.1", "peers-update.1"} {
		if err := os.MkdirAll(filepath.Join(manDir, name), 0o755); err != nil {
			t.Fatalf("creating the directory at the man page target: %v", err)
		}
	}

	prefix := f.systemPrefix(t)
	stdout, stderr, code := f.run(f.systemInstallEnv(""), systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	warnings := linesContaining(stderr, "could not write the man pages")
	if len(warnings) != 1 {
		t.Fatalf("man-page write warnings = %d, want 1\nstderr:\n%s", len(warnings), stderr)
	}
	for _, want := range []string{"peers.1", "peers-update.1", "copy them from the man/ directory of the release archive"} {
		mustContain(t, "the man-page write warning", warnings[0], want)
	}
}

// TestInstallScriptSystemCountsDirectoryManPageTarget checks that a directory
// at a man page's own place counts as a page that was not written even when
// install(1) reports success: the install of macOS up to 15.3 exits 0 after it
// fails to write such a page.
func TestInstallScriptSystemCountsDirectoryManPageTarget(t *testing.T) {
	f := newFixture(t)
	writeArchiveManPages(t, f)
	manDir := f.systemShare(t, "man", "man1")
	if err := os.MkdirAll(filepath.Join(manDir, "peers.1"), 0o755); err != nil {
		t.Fatalf("creating the directory at the man page target: %v", err)
	}

	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("")
	env["FAKE_INSTALL_DIR_OK"] = "1"
	_, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	warnings := linesContaining(stderr, "could not write the man pages")
	if len(warnings) != 1 {
		t.Fatalf("man-page write warnings = %d, want 1\nstderr:\n%s", len(warnings), stderr)
	}
	mustContain(t, "the man-page write warning", warnings[0], "peers.1")
	mustNotContain(t, "the man-page write warning", warnings[0], "peers-update.1")
}

// TestInstallScriptSystemChecksShareDirectoriesWithBSDStat checks that the
// directory check for the completions falls back to the BSD stat form, like the
// binary's directory check does.
func TestInstallScriptSystemChecksShareDirectoriesWithBSDStat(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("")
	env["FAKE_STAT_REJECT_GNU"] = "1"
	_, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0; the BSD stat fallback did not work\nstderr:\n%s", code, stderr)
	}
	if _, err := os.Stat(f.systemShare(t, "zsh", "site-functions", "_peers")); err != nil {
		t.Errorf("the zsh completion is missing: %v", err)
	}
}

// TestInstallScriptUserCompletionReplacesSymlink checks that a user install
// also replaces a symlink at the completion target rather than writing through
// it; the user install has no owner check.
func TestInstallScriptUserCompletionReplacesSymlink(t *testing.T) {
	for _, program := range completionPrograms {
		t.Run(program, func(t *testing.T) {
			f := newFixture(t)
			bashDir := f.pathUnderHome(t, ".local", "share", "bash-completion", "completions")
			if err := os.MkdirAll(bashDir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", bashDir, err)
			}
			victim := filepath.Join(f.base, "user-symlink-target")
			const victimContent = "the user install must not rewrite this file\n"
			if err := os.WriteFile(victim, []byte(victimContent), 0o644); err != nil {
				t.Fatalf("writing %s: %v", victim, err)
			}
			target := filepath.Join(bashDir, completionName(program, "bash"))
			if err := os.Symlink(victim, target); err != nil {
				t.Fatalf("creating the symlink %s: %v", target, err)
			}

			_, stderr, code := f.run(nil, "--no-service", "--no-mcp")
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
			}
			if got := readFile(t, victim); got != victimContent {
				t.Errorf("the symlink target was rewritten: %q", got)
			}
			info, err := os.Lstat(target)
			if err != nil {
				t.Fatalf("reading %s: %v", target, err)
			}
			if info.Mode()&os.ModeSymlink != 0 {
				t.Errorf("%s is still a symlink; the completion must replace the link itself", target)
			}
			mustContain(t, program+" bash completion", readFile(t, target), "# "+program+" completion")
		})
	}
}

// writeArchiveManPages adds the man pages a release archive carries to the
// fixture's archive directory.
func writeArchiveManPages(t *testing.T, f *fixture) {
	t.Helper()
	dir := filepath.Join(f.archive, "man")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	for _, name := range []string{"peers.1", "peers-update.1", "peers-broker.8"} {
		content := ".TH " + strings.ToUpper(strings.TrimSuffix(name, filepath.Ext(name))) + " " + strings.TrimPrefix(filepath.Ext(name), ".") + "\n"
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}
}

// systemShare returns a path under the staged system share directory.
func (f *fixture) systemShare(t *testing.T, elems ...string) string {
	t.Helper()
	return filepath.Join(append([]string{f.destdir, "usr", "local", "share"}, elems...)...)
}

func TestInstallScriptUserInstallRejectsRoot(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{"FAKE_ID_UID": "0"}, "--user")
	if code != 1 {
		t.Fatalf("--user as root exited %d, want 1\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "must not run as root")
	mustContain(t, "stderr", stderr, "drop --user")

	if got := readLines(t, f.installLog); len(got) != 0 {
		t.Errorf("the binary was installed before the root check failed: %q", got)
	}
	if got := readLines(t, f.agentLog); len(got) != 0 {
		t.Errorf("the binary ran before the root check failed: %q", got)
	}
	if got := readLines(t, f.claudeLog); len(got) != 0 {
		t.Errorf("claude ran before the root check failed: %q", got)
	}
	if _, err := os.Stat(filepath.Join(f.home, ".local")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the root check left files under $HOME: %v", err)
	}
}

func TestInstallScriptCustomPrefix(t *testing.T) {
	f := newFixture(t)
	prefix := filepath.Join(f.base, "custom", "bin")
	stdout, stderr, code := f.run(nil, "--prefix", prefix, "--no-service")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	binary := f.userBinary(prefix)
	if _, err := os.Stat(binary); err != nil {
		t.Fatalf("the installed binary is missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(f.home, ".local", "bin", "peers")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the default prefix was used as well: %v", err)
	}
	claude := readLines(t, f.claudeLog)
	if got := countLines(claude, "mcp add --scope user peer -- "+binary+" mcp --agent-type claude-code"); got != 1 {
		t.Errorf("mcp add calls = %d, want 1 with %s; calls: %q", got, binary, claude)
	}
	mustContain(t, "stdout", stdout, "peers test-version installed (no service)")
	mustContain(t, "stdout", stdout, "binary:     "+binary)
}

func TestInstallScriptNoPathHintWhenPrefixIsOnPath(t *testing.T) {
	f := newFixture(t)
	prefix := f.pathUnderHome(t, ".local", "bin")
	path := f.fakes + string(os.PathListSeparator) + prefix + string(os.PathListSeparator) + systemPath
	stdout, stderr, code := f.run(map[string]string{"PATH": path})
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if strings.Contains(stdout+stderr, "is not on PATH") {
		t.Errorf("output mentions PATH although %s is already on it:\n%s\n%s", prefix, stdout, stderr)
	}
}

func TestInstallScriptClaudeMissing(t *testing.T) {
	f := newFixture(t)
	// The fake bin directory has every command except claude, so no claude is
	// on the search path. The fake id reports a non-root uid and the explicit
	// level keeps the real uid and the terminal out of the choice.
	stdout, stderr, code := f.run(map[string]string{
		"PATH":        f.pathWithout(t, "claude"),
		"FAKE_ID_UID": "1000",
	}, "--user")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	binary := f.pathUnderHome(t, ".local", "bin", "peers")
	combined := stdout + stderr
	mustContain(t, "output", combined, "claude mcp add --scope user peer -- "+binary+" mcp --agent-type claude-code")
	mustContain(t, "stdout", stdout, "MCP:        skipped (claude not found)")
	if calls := readLines(t, f.claudeLog); len(calls) != 0 {
		t.Errorf("claude was called although it is missing: %q", calls)
	}
}

func TestInstallScriptClaudeAlreadyRegistered(t *testing.T) {
	cases := []struct {
		name string
		args string
	}{
		{"without the agent type", "mcp"},
		{"with the agent type", "mcp --agent-type claude-code"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			binary := f.pathUnderHome(t, ".local", "bin", "peers")
			writeRegisteredWithArgs(t, f.claudeState, binary, tc.args)

			stdout, stderr, code := f.run(nil)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
			}
			if got := countLines(readLines(t, f.claudeLog), "mcp add"); got != 0 {
				t.Errorf("mcp add calls = %d, want 0", got)
			}
			mustContain(t, "stdout", stdout, "already registered")
			if strings.Contains(stdout, "different command") {
				t.Errorf("stdout reports a different command for the same path:\n%s", stdout)
			}
		})
	}
}

func TestInstallScriptClaudeRegisteredElsewhere(t *testing.T) {
	f := newFixture(t)
	writeRegistered(t, f.claudeState, "/opt/other/peers")

	stdout, stderr, code := f.run(nil)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if got := countLines(readLines(t, f.claudeLog), "mcp add"); got != 0 {
		t.Errorf("mcp add calls = %d, want 0; the existing registration must stay untouched", got)
	}
	mustContain(t, "stdout", stdout, "/opt/other/peers")
	mustContain(t, "stdout", stdout, "leaving it unchanged")
	mustContain(t, "stdout", stdout, "claude mcp remove -s user peer")
}

func TestInstallScriptRegistersOnceAcrossRuns(t *testing.T) {
	f := newFixture(t)
	for run := 1; run <= 2; run++ {
		stdout, stderr, code := f.run(nil)
		if code != 0 {
			t.Fatalf("run %d exit = %d, want 0\nstderr:\n%s", run, code, stderr)
		}
		if run == 2 {
			mustContain(t, "stdout on the second run", stdout, "already registered")
		}
	}
	if got := countLines(readLines(t, f.claudeLog), "mcp add"); got != 1 {
		t.Errorf("mcp add calls across two runs = %d, want 1; calls: %q", got, readLines(t, f.claudeLog))
	}
}

func TestInstallScriptNoServiceNoMCP(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(nil, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	agent := readLines(t, f.agentLog)
	if got := countLines(agent, "peers-broker install"); got != 0 {
		t.Errorf("service install calls = %d, want 0; calls: %q", got, agent)
	}
	if got := countLines(agent, "peers internal write-config"); got != 1 {
		t.Errorf("internal write-config calls = %d, want 1; calls: %q", got, agent)
	}
	if got := linesContaining(strings.Join(agent, "\n"), " status"); len(got) != 0 {
		t.Errorf("status calls = %d, want 0; calls: %q", len(got), agent)
	}
	if calls := readLines(t, f.claudeLog); len(calls) != 0 {
		t.Errorf("claude was called with --no-mcp: %q", calls)
	}
	mustContain(t, "stdout", stdout, "peers test-version installed (no service)")
	mustContain(t, "stdout", stdout, "binary:     "+f.pathUnderHome(t, ".local", "bin", "peers"))
	mustContain(t, "stdout", stdout, "config:     "+f.pathUnderHome(t, ".peers", "config.yaml")+" (generated)")
	mustContain(t, "stdout", stdout, "start:      "+f.pathUnderHome(t, ".local", "bin", "peers-broker")+" run")
	mustContain(t, "stdout", stdout, "MCP:        skipped (--no-mcp)")
}

// TestInstallScriptWithoutRunningSystemd checks that a Linux host whose systemd
// is not running gets no Broker service and the summary of an installation
// without one.
func TestInstallScriptWithoutRunningSystemd(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(map[string]string{
		"FAKE_UNAME":                "Linux",
		"PEERS_INSTALL_SYSTEMD_DIR": filepath.Join(f.base, "no-systemd"),
	})
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	agent := readLines(t, f.agentLog)
	if got := countLines(agent, "peers-broker install"); got != 0 {
		t.Errorf("service install calls = %d, want 0; calls: %q", got, agent)
	}
	if got := countLines(agent, "peers internal write-config"); got != 1 {
		t.Errorf("internal write-config calls = %d, want 1; calls: %q", got, agent)
	}
	mustContain(t, "stdout", stdout, "install.sh: no Broker service was registered: systemd is not running on this host.")
	mustContain(t, "stdout", stdout, "peers test-version installed (no service)")
	mustContain(t, "stdout", stdout, "binary:     "+f.pathUnderHome(t, ".local", "bin", "peers"))
	mustContain(t, "stdout", stdout, "config:     "+f.pathUnderHome(t, ".peers", "config.yaml")+" (generated)")
	mustContain(t, "stdout", stdout, "start:      "+f.pathUnderHome(t, ".local", "bin", "peers-broker")+" run")
	mustContain(t, "stdout", stdout, "MCP:        registered")
	mustContain(t, "stdout", stdout, "No service starts the Broker; run the start command in a terminal and leave it running.")
	if got := countLines(readLines(t, f.claudeLog), "mcp add --scope user peer --"); got != 1 {
		t.Errorf("mcp add calls = %d, want 1; calls: %q", got, readLines(t, f.claudeLog))
	}
}

// TestInstallScriptWithoutSystemctl checks the reason the summary gives when
// systemctl is not found at all.
func TestInstallScriptWithoutSystemctl(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(map[string]string{
		"FAKE_UNAME":                "Linux",
		"PATH":                      f.pathWithoutSystemctl(t),
		"PEERS_INSTALL_SYSTEMD_DIR": filepath.Join(f.base, "no-systemd"),
	}, "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	agent := readLines(t, f.agentLog)
	if got := countLines(agent, "peers-broker install"); got != 0 {
		t.Errorf("service install calls = %d, want 0; calls: %q", got, agent)
	}
	mustContain(t, "stdout", stdout, "install.sh: no Broker service was registered: systemctl was not found.")
	mustContain(t, "stdout", stdout, "start:      "+f.pathUnderHome(t, ".local", "bin", "peers-broker")+" run")
}

// TestInstallScriptSystemWithoutServiceManager checks a system installation on
// a host without a service manager: no service, no admin group change, and the
// start command carries sudo only when the script runs under sudo.
func TestInstallScriptSystemWithoutServiceManager(t *testing.T) {
	cases := []struct {
		name      string
		sudoUser  string
		wantStart string
	}{
		{name: "without an invoking account", sudoUser: "", wantStart: ""},
		{name: "with an invoking account", sudoUser: "alice", wantStart: "sudo "},
		{name: "with root as the invoking account", sudoUser: "root", wantStart: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := filepath.Join(f.base, "sysprefix")
			configPath := filepath.Join(f.base, "etc", "peers", "config.yaml")
			env := f.systemInstallEnv(tc.sudoUser)
			env["FAKE_UNAME"] = "Linux"
			env["PEERS_INSTALL_SYSTEMD_DIR"] = filepath.Join(f.base, "no-systemd")
			env["FAKE_AGENT_CONFIG_PATH"] = configPath

			stdout, stderr, code := f.run(env, systemInstallArgs(prefix)...)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}

			agent := readLines(t, f.agentLog)
			if got := countLines(agent, "peers-broker install"); got != 0 {
				t.Errorf("service install calls = %d, want 0; calls: %q", got, agent)
			}
			if got := countLines(agent, "peers internal write-config"); got != 1 {
				t.Errorf("internal write-config calls = %d, want 1; calls: %q", got, agent)
			}
			if calls := readLines(t, f.groupLog); len(calls) != 0 {
				t.Errorf("the admin group was changed: %q", calls)
			}
			if tc.sudoUser != "" {
				mustNotContain(t, "stdout", stdout, "to add "+tc.sudoUser+" to the")
			}
			mustContain(t, "stdout", stdout, "install.sh: no Broker service was registered: systemd is not running on this host.")
			mustContain(t, "stdout", stdout, "config:     "+configPath+" (generated)")
			mustContain(t, "stdout", stdout, "start:      "+tc.wantStart+f.installedBrokerBinary(t, prefix)+" run")
		})
	}
}

// TestInstallScriptNoServiceWritesConfig checks that --no-service on a host with
// a service manager still generates the configuration file.
func TestInstallScriptNoServiceWritesConfig(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(nil, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	agent := readLines(t, f.agentLog)
	if got := countLines(agent, "peers-broker install"); got != 0 {
		t.Errorf("service install calls = %d, want 0; calls: %q", got, agent)
	}
	if got := countLines(agent, "peers internal write-config"); got != 1 {
		t.Errorf("internal write-config calls = %d, want 1; calls: %q", got, agent)
	}
	mustNotContain(t, "stdout", stdout, "no Broker service was registered")
	mustContain(t, "stdout", stdout, "config:     "+f.pathUnderHome(t, ".peers", "config.yaml")+" (generated)")
	mustContain(t, "stdout", stdout, "start:      "+f.pathUnderHome(t, ".local", "bin", "peers-broker")+" run")
}

// TestInstallScriptSystemNoServiceWritesConfig checks the system level of the
// same rule.
func TestInstallScriptSystemNoServiceWritesConfig(t *testing.T) {
	f := newFixture(t)
	prefix := filepath.Join(f.base, "sysprefix")
	configPath := filepath.Join(f.base, "etc", "peers", "config.yaml")
	env := f.systemInstallEnv("")
	env["FAKE_AGENT_CONFIG_PATH"] = configPath

	stdout, stderr, code := f.run(env, systemInstallArgs(prefix, "--no-service")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	agent := readLines(t, f.agentLog)
	if got := countLines(agent, "peers-broker install"); got != 0 {
		t.Errorf("service install calls = %d, want 0; calls: %q", got, agent)
	}
	if got := countLines(agent, "peers internal write-config"); got != 1 {
		t.Errorf("internal write-config calls = %d, want 1; calls: %q", got, agent)
	}
	mustNotContain(t, "stdout", stdout, "no Broker service was registered")
	mustContain(t, "stdout", stdout, "config:     "+configPath+" (generated)")
	mustContain(t, "stdout", stdout, "start:      "+f.installedBrokerBinary(t, prefix)+" run")
}

// TestInstallScriptReportsConfigWriteFailure checks that a failed configuration
// write fails the installation.
func TestInstallScriptReportsConfigWriteFailure(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{"FAKE_AGENT_CONFIG_EXIT": "1"}, "--no-service", "--no-mcp")
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "install.sh: cannot write the configuration file")
}

// TestInstallScriptDarwinIgnoresSystemdCheck checks that macOS keeps installing
// its service when no systemd exists: launchd is always present.
func TestInstallScriptDarwinIgnoresSystemdCheck(t *testing.T) {
	f := newFixture(t)
	prefix := filepath.Join(f.base, "darwinbin")
	stdout, stderr, code := f.run(map[string]string{
		"FAKE_UNAME":                "Darwin",
		"PATH":                      f.pathWithoutSystemctl(t),
		"PEERS_INSTALL_SYSTEMD_DIR": filepath.Join(f.base, "no-systemd"),
	}, "--prefix", prefix, "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if got := countLines(readLines(t, f.agentLog), "peers-broker install"); got != 1 {
		t.Errorf("service install calls = %d, want 1; calls: %q", got, readLines(t, f.agentLog))
	}
	mustNotContain(t, "stdout", stdout, "no Broker service was registered")
}

func TestInstallScriptRejectsUnexpectedVersion(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{"FAKE_AGENT_VERSION": "not peers"})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	mustContain(t, "stderr", stderr, "unexpected output from")
	if got := countLines(readLines(t, f.agentLog), "peers-broker install"); got != 0 {
		t.Errorf("service install calls = %d, want 0 after a version mismatch", got)
	}
}

func TestInstallScriptRequiresTheArchiveBinary(t *testing.T) {
	f := newFixture(t)
	if err := os.Remove(filepath.Join(f.archive, "peers")); err != nil {
		t.Fatalf("removing the archive binary: %v", err)
	}
	_, stderr, code := f.run(nil)
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	mustContain(t, "stderr", stderr, "no peers binary")
}

func TestInstallScriptReportsInstallFailure(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{"FAKE_INSTALL_COPY": "fail"})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	mustContain(t, "stderr", stderr, "cannot install the binary to")
}

func TestInstallScriptReportsServiceFailure(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{"FAKE_AGENT_SERVICE_EXIT": "1"})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	mustContain(t, "stderr", stderr, "cannot install the user service")
}

func TestInstallScriptAcceptsDegradedService(t *testing.T) {
	f := newFixture(t)
	stdout, stderr, code := f.run(map[string]string{"FAKE_AGENT_SERVICE_EXIT": "3"})
	if code != 3 {
		t.Fatalf("exit = %d, want 3\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	// service install printed the summary; the script kept going through the
	// MCP registration and its own summary.
	mustContain(t, "stdout", stdout, "Broker service installed (user level, starts at login)")
	mustContain(t, "stdout", stdout, "peers test-version Broker service installed")
	mustContain(t, "stdout", stdout, "MCP:        registered")
	const degraded = "The Broker is running degraded; run peers-broker status to see why and how to fix it."
	if got := strings.TrimSpace(stderr); got != degraded {
		t.Fatalf("stderr = %q, want exactly %q", got, degraded)
	}
	mustNotContain(t, "stderr", stderr, "Fix:")

	agent := readLines(t, f.agentLog)
	if got := countLines(agent, "peers-broker install"); got != 1 {
		t.Errorf("service install calls = %d, want 1; calls: %q", got, agent)
	}
	claude := readLines(t, f.claudeLog)
	if got := countLines(claude, "mcp add --scope user peer --"); got != 1 {
		t.Errorf("mcp add calls = %d, want 1; calls: %q", got, claude)
	}
}

func TestInstallScriptReportsUpgrade(t *testing.T) {
	writeOldBinary := func(t *testing.T, prefix, version string) {
		t.Helper()
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		writeExecutable(t, filepath.Join(prefix, "peers"),
			"#!/bin/sh\nprintf 'peers "+version+"\\n'\n")
	}

	t.Run("no service", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "upbin")
		writeOldBinary(t, prefix, "0.2.0")

		stdout, stderr, code := f.run(
			map[string]string{"FAKE_AGENT_VERSION": "peers 0.5.0"},
			"--prefix", prefix, "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		mustContain(t, "stdout", stdout, "Upgraded from 0.2.0.")
		mustContain(t, "stdout", stdout, "peers 0.5.0 installed (no service)")
		mustContain(t, "stdout", stdout, "binary:     "+f.userBinary(prefix))
		if got := countLines(readLines(t, f.agentLog), "peers --version"); got != 1 {
			t.Errorf("new binary --version calls = %d, want 1", got)
		}
	})

	t.Run("before the service summary", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "upbin")
		writeOldBinary(t, prefix, "0.1.0")

		stdout, stderr, code := f.run(
			map[string]string{"FAKE_AGENT_VERSION": "peers 0.5.0"},
			"--prefix", prefix, "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		upgraded := strings.Index(stdout, "Upgraded from 0.1.0.")
		summary := strings.Index(stdout, "peers 0.5.0 Broker service installed")
		if upgraded < 0 || summary < 0 || upgraded > summary {
			t.Errorf("stdout does not report the upgrade before the service summary:\n%s", stdout)
		}
	})

	t.Run("unexpected version output", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "upbin")
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		writeExecutable(t, filepath.Join(prefix, "peers"), "#!/bin/sh\nprintf 'something else\\n'\n")

		stdout, stderr, code := f.run(nil, "--prefix", prefix, "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		mustNotContain(t, "stdout", stdout, "Upgraded from")
	})
}

// TestInstallScriptReportsVersionChange checks that the line before the
// summary compares the installed version with the one it replaced: an upgrade,
// a reinstall and a downgrade each get their own sentence, the comparison is
// numeric, so 0.10.0 is newer than 0.9.0, and a version whose order cannot be
// established is reported as a replacement. Two identical version strings are
// the same version even when they have no release form, so that case is a
// reinstall too.
func TestInstallScriptReportsVersionChange(t *testing.T) {
	cases := []struct {
		name       string
		oldVersion string
		newVersion string
		want       string
		unwanted   []string
	}{
		{
			name:       "older version is upgraded",
			oldVersion: "0.4.0",
			newVersion: "0.5.0",
			want:       "Upgraded from 0.4.0.",
			unwanted:   []string{"Downgraded", "Reinstalled"},
		},
		{
			name:       "same version is reinstalled",
			oldVersion: "0.4.0",
			newVersion: "0.4.0",
			want:       "Reinstalled peers 0.4.0.",
			unwanted:   []string{"Upgraded", "Downgraded"},
		},
		{
			name:       "identical version without a release form is reinstalled",
			oldVersion: "e2e",
			newVersion: "e2e",
			want:       "Reinstalled peers e2e.",
			unwanted:   []string{"Upgraded", "Downgraded", "Replaced"},
		},
		{
			name:       "newer version is downgraded",
			oldVersion: "0.5.0",
			newVersion: "0.4.0",
			want:       "Downgraded from 0.5.0.",
			unwanted:   []string{"Upgraded", "Reinstalled"},
		},
		{
			name:       "0.10.0 is newer than 0.9.0",
			oldVersion: "0.9.0",
			newVersion: "0.10.0",
			want:       "Upgraded from 0.9.0.",
			unwanted:   []string{"Downgraded", "Reinstalled"},
		},
		{
			name:       "development version is replaced without an order",
			oldVersion: "0.4.0",
			newVersion: "dev",
			want:       "Replaced peers 0.4.0.",
			unwanted:   []string{"Upgraded", "Downgraded", "Reinstalled"},
		},
		{
			name:       "pre-release version is replaced without an order",
			oldVersion: "0.5.0-rc1",
			newVersion: "0.5.0",
			want:       "Replaced peers 0.5.0-rc1.",
			unwanted:   []string{"Upgraded", "Downgraded", "Reinstalled"},
		},
		{
			name:       "replaced development version is named as is",
			oldVersion: "dev",
			newVersion: "0.5.0",
			want:       "Replaced peers dev.",
			unwanted:   []string{"Upgraded", "Downgraded", "Reinstalled"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := filepath.Join(f.base, "vbin")
			if err := os.MkdirAll(prefix, 0o755); err != nil {
				t.Fatalf("creating %s: %v", prefix, err)
			}
			writeExecutable(t, filepath.Join(prefix, "peers"),
				"#!/bin/sh\nprintf 'peers "+tc.oldVersion+"\\n'\n")

			stdout, stderr, code := f.run(
				map[string]string{"FAKE_AGENT_VERSION": "peers " + tc.newVersion},
				"--prefix", prefix, "--no-service", "--no-mcp")
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			mustContain(t, "stdout", stdout, tc.want)
			for _, unwanted := range tc.unwanted {
				mustNotContain(t, "stdout", stdout, unwanted)
			}
		})
	}
}

// hostSystemDefinitionPath is the existence check the script makes for a
// system service on this platform.
func hostSystemDefinitionPath() string {
	if runtime.GOOS == "darwin" {
		return "/Library/LaunchDaemons/io.github.wangzw.peers.plist"
	}
	return "/etc/systemd/system/peers.service"
}

const (
	levelInstallPrompt = "Install for every account on this host? [y/N]"
	levelUpgradePrompt = "Upgrade the system installation? [Y/n]"
)

func TestInstallScriptSystemReexecutesThroughSudo(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":       "1000",
		"FAKE_STAT_OWNER":   "0",
		"FAKE_STAT_MODE":    "755",
		"FAKE_INSTALL_COPY": "1",
	}
	stdout, stderr, code := f.run(env, "--system", "--prefix", prefix,
		"--no-service", "--no-mcp", "--admin-group", "ops", "--join-admin-group")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	want := "sudo sh " + filepath.Join(f.resolvedArchive(t), "install.sh") +
		" --via-sudo --system --prefix " + prefix +
		" --no-service --no-mcp --admin-group ops --join-admin-group"
	calls := readLines(t, f.sudoLog)
	if len(calls) != 1 || calls[0] != want {
		t.Fatalf("sudo calls = %q, want exactly %q", calls, want)
	}
	if _, err := os.Stat(f.installedBinary(t, prefix)); err != nil {
		t.Fatalf("the binary is missing after the sudo re-exec: %v", err)
	}
	if got := countLines(readLines(t, f.installLog), "-o root -g 0 -m 0755"); got != 1 {
		t.Errorf("root-owned install calls = %d, want 1; calls: %q", got, readLines(t, f.installLog))
	}
}

func TestInstallScriptSystemWithoutSudo(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":       "1000",
		"FAKE_STAT_OWNER":   "0",
		"FAKE_STAT_MODE":    "755",
		"FAKE_INSTALL_COPY": "1",
		"PATH":              f.pathWithoutSudo(t),
	}
	_, stderr, code := f.run(env, "--system", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "needs sudo")
	mustContain(t, "stderr", stderr, "--user")
	if got := readLines(t, f.installLog); len(got) != 0 {
		t.Errorf("the binary was installed without sudo: %q", got)
	}
}

// TestInstallScriptReportsInstallerFailureUnderSudo checks that an installer
// that fails under sudo, on a host where sudo -n -v would fail, is reported as
// the installation failing rather than as sudo being unusable. The inner run
// carries the internal marker and exits with 4, which the outer run tells
// apart from sudo's own failure.
func TestInstallScriptReportsInstallerFailureUnderSudo(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":           "1000",
		"FAKE_SUDO_VERIFY_EXIT": "1",
		"FAKE_INSTALL_COPY":     "fail",
	}
	_, stderr, code := f.run(env, "--system", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "the system installation did not complete")
	mustContain(t, "stderr", stderr, "Fix the error above and run the script again.")
	mustNotContain(t, "stderr", stderr, "not usable")
	mustNotContain(t, "stderr", stderr, "--user")
	if calls := readLines(t, f.sudoLog); len(calls) != 1 {
		t.Errorf("sudo calls = %q, want exactly the install re-exec", calls)
	}
	if got := readLines(t, f.installLog); len(got) != 0 {
		t.Errorf("the binary was installed although the installer failed: %q", got)
	}
}

// TestInstallScriptReportsSudoDidNotRunInstaller checks that a sudo failure,
// where sudo itself exits with 1 without running the installer, is reported as
// sudo not running the installer and suggests a user install, rather than
// telling the caller to fix an installer error that was never printed.
func TestInstallScriptReportsSudoDidNotRunInstaller(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":       "1000",
		"FAKE_INSTALL_COPY": "1",
		"FAKE_SUDO_EXIT":    "1",
	}
	_, stderr, code := f.run(env, "--system", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "sudo did not run the installer")
	mustContain(t, "stderr", stderr, "--user")
	mustNotContain(t, "stderr", stderr, "Fix the error above")
	if calls := readLines(t, f.sudoLog); len(calls) != 1 {
		t.Errorf("sudo calls = %q, want exactly the install re-exec", calls)
	}
	if got := readLines(t, f.installLog); len(got) != 0 {
		t.Errorf("the binary was installed although sudo did not run the installer: %q", got)
	}
}

// TestInstallScriptViaSudoMapsFailureToStatusFour checks that the internal
// marker turns an exit status of 1 into 4, so the outer run can tell an
// installer failure from sudo's own failure. The same failure without the
// marker keeps status 1.
func TestInstallScriptViaSudoMapsFailureToStatusFour(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":       "0",
		"FAKE_INSTALL_COPY": "fail",
	}
	_, stderr, code := f.run(env, "--via-sudo", "--system", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 4 {
		t.Fatalf("exit with --via-sudo = %d, want 4\nstderr:\n%s", code, stderr)
	}
	_, stderr, code = f.run(env, "--system", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 1 {
		t.Fatalf("exit without --via-sudo = %d, want 1\nstderr:\n%s", code, stderr)
	}
}

// TestInstallScriptViaSudoMapsEarlyExitToStatusFour checks that an exit that
// happens before _current_uid is set is still mapped to 4 for the root inner
// run: the script cannot resolve its own directory and exits 1, and the exit
// trap turns that into 4.
func TestInstallScriptViaSudoMapsEarlyExitToStatusFour(t *testing.T) {
	f := newFixture(t)
	data, err := os.ReadFile(f.script)
	if err != nil {
		t.Fatalf("reading %s: %v", f.script, err)
	}
	missing := filepath.Join(f.archive, "missing", "install.sh")
	command := exec.Command("sh", append([]string{"-c", string(data), missing}, "--via-sudo", "--system")...)
	_, stderr, code := f.runCommand(command, map[string]string{"FAKE_ID_UID": "0"})
	if code != 4 {
		t.Fatalf("exit = %d, want 4 from an exit before _current_uid is set\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "cannot resolve the directory that contains this script")
}

// TestInstallScriptIgnoresViaSudoOnNonRootRun checks that a caller who passes
// the internal marker to a non-root run cannot make that run exit with 4: only
// the root run sudo starts honours the marker, so a sudo failure in the re-exec
// keeps status 1 at the caller.
func TestInstallScriptIgnoresViaSudoOnNonRootRun(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":    "1000",
		"FAKE_SUDO_EXIT": "1",
	}
	_, stderr, code := f.run(env, "--via-sudo", "--system", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "sudo did not run the installer")
	mustNotContain(t, "stderr", stderr, "Fix the error above")
}

// TestInstallScriptViaSudoMapsSetEExitToStatusFour checks that a status-1 exit
// from set -e is mapped to 4 under --via-sudo, as one from fail is.
func TestInstallScriptViaSudoMapsSetEExitToStatusFour(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":       "0",
		"FAKE_INSTALL_COPY": "1",
	}
	if _, code := f.runWithUnwritableStdout(env, "--via-sudo", "--system", "--prefix", prefix, "--no-service", "--no-mcp"); code != 4 {
		t.Fatalf("exit with --via-sudo = %d, want 4", code)
	}
	if _, code := f.runWithUnwritableStdout(env, "--system", "--prefix", prefix, "--no-service", "--no-mcp"); code != 1 {
		t.Fatalf("exit without --via-sudo = %d, want 1", code)
	}
}

// TestInstallScriptReportsInstallerOtherStatus checks that a status other than
// 0, 1, 3 or 4 is reported with the status it carried and passed through.
func TestInstallScriptReportsInstallerOtherStatus(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":    "1000",
		"FAKE_SUDO_EXIT": "2",
	}
	_, stderr, code := f.run(env, "--system", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 2 {
		t.Fatalf("exit = %d, want 2\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "the installer exited with status 2")
	mustContain(t, "stderr", stderr, "Fix the error above and run the script again.")
	if calls := readLines(t, f.sudoLog); len(calls) != 1 {
		t.Errorf("sudo calls = %q, want exactly the install re-exec", calls)
	}
}

// TestInstallScriptPassesThroughSudoDegradedExit checks that the degraded
// service status reaches the caller unchanged and is not reported as a failed
// installation.
func TestInstallScriptPassesThroughSudoDegradedExit(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":       "1000",
		"FAKE_STAT_OWNER":   "0",
		"FAKE_STAT_MODE":    "755",
		"FAKE_INSTALL_COPY": "1",
		"FAKE_SUDO_EXIT":    "3",
	}
	_, stderr, code := f.run(env, "--system", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 3 {
		t.Fatalf("exit = %d, want 3 from the degraded service\nstderr:\n%s", code, stderr)
	}
	if strings.Contains(stderr, "did not complete") {
		t.Errorf("a degraded service was reported as a failed install:\n%s", stderr)
	}
	if got := readLines(t, f.installLog); len(got) != 0 {
		t.Errorf("the outer install installed a binary although the sudo run reported a degraded service: %q", got)
	}
}

// TestInstallScriptPassesThroughInnerDegradedExit checks that the inner run
// sudo starts, ending with the degraded service status 3, keeps that status at
// the caller: the marker maps only status 1, so the outer run passes 3 through.
func TestInstallScriptPassesThroughInnerDegradedExit(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":             "1000",
		"FAKE_INSTALL_COPY":       "1",
		"FAKE_AGENT_SERVICE_EXIT": "3",
	}
	_, stderr, code := f.run(env, "--system", "--prefix", prefix, "--no-mcp", "--no-admin-group")
	if code != 3 {
		t.Fatalf("exit = %d, want 3 from the inner degraded service\nstderr:\n%s", code, stderr)
	}
	if strings.Contains(stderr, "did not complete") {
		t.Errorf("a degraded inner service was reported as a failed install:\n%s", stderr)
	}
	if calls := readLines(t, f.sudoLog); len(calls) != 1 {
		t.Errorf("sudo calls = %q, want exactly the install re-exec", calls)
	}
}

// pathWithout builds a search path with every fake command except name, plus
// the real tools the script needs outside the fake set. The host's real command
// is then invisible, so a test can check the behavior for its absence.
func (f *fixture) pathWithout(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(f.base, "no"+name+"bin")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	entries, err := os.ReadDir(f.fakes)
	if err != nil {
		t.Fatalf("reading %s: %v", f.fakes, err)
	}
	// These tools are linked from their real paths below; a fake with the same
	// name is skipped here so the second link does not collide.
	realTools := []string{"grep", "dirname", "mkdir", "cp", "mktemp", "chmod", "mv", "rm", "ln", "readlink"}
	isReal := func(name string) bool {
		for _, tool := range realTools {
			if name == tool {
				return true
			}
		}
		return false
	}
	for _, entry := range entries {
		if entry.Name() == name || isReal(entry.Name()) {
			continue
		}
		if err := os.Symlink(filepath.Join(f.fakes, entry.Name()), filepath.Join(dir, entry.Name())); err != nil {
			t.Fatalf("linking %s: %v", entry.Name(), err)
		}
	}
	for _, tool := range realTools {
		if err := os.Symlink(mustLookPath(t, tool), filepath.Join(dir, tool)); err != nil {
			t.Fatalf("linking the real %s: %v", tool, err)
		}
	}
	return dir
}

// pathWithoutSudo is the search path used to test a missing sudo.
func (f *fixture) pathWithoutSudo(t *testing.T) string {
	t.Helper()
	return f.pathWithout(t, "sudo")
}

// pathWithoutSystemctl builds a search path with no systemctl at all: every
// fake command except systemctl and the real tools the script runs, with none
// of the system directories that could hold a real systemctl.
func (f *fixture) pathWithoutSystemctl(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(f.base, "nosystemctlbin")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	entries, err := os.ReadDir(f.fakes)
	if err != nil {
		t.Fatalf("reading %s: %v", f.fakes, err)
	}
	realTools := []string{"grep", "dirname", "mkdir", "cp", "mktemp", "chmod", "mv", "rm", "ln", "readlink", "sed", "head", "cut", "cat", "tr"}
	isReal := func(name string) bool {
		for _, tool := range realTools {
			if name == tool {
				return true
			}
		}
		return false
	}
	for _, entry := range entries {
		if entry.Name() == "systemctl" || isReal(entry.Name()) {
			continue
		}
		if err := os.Symlink(filepath.Join(f.fakes, entry.Name()), filepath.Join(dir, entry.Name())); err != nil {
			t.Fatalf("linking %s: %v", entry.Name(), err)
		}
	}
	for _, tool := range realTools {
		if err := os.Symlink(mustLookPath(t, tool), filepath.Join(dir, tool)); err != nil {
			t.Fatalf("linking the real %s: %v", tool, err)
		}
	}
	return dir
}

// skipWithoutTTYForwarding skips the prompt tests on the platforms whose
// script(1) does not forward a piped answer to the terminal.
func skipWithoutTTYForwarding(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "darwin" {
		t.Skip("the macOS script(1) does not forward a piped answer to /dev/tty; " +
			"the no-terminal, flag and Darwin branch tests cover the level choice")
	}
}

func TestInstallScriptLevelPromptInstallsSystemLevel(t *testing.T) {
	skipWithoutTTYForwarding(t)
	for _, tc := range []struct {
		name   string
		answer string
	}{
		{"y", "y\n"},
		{"yes", "yes\n"},
		{"mixed-case yes", "YeS\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := f.systemPrefix(t)
			env := map[string]string{
				"FAKE_ID_UID":       "1000",
				"FAKE_STAT_OWNER":   "0",
				"FAKE_STAT_MODE":    "755",
				"FAKE_INSTALL_COPY": "1",
			}
			stdout, stderr, tty, code := f.runWithTTY(t, tc.answer, env,
				"--prefix", prefix, "--no-service", "--no-mcp")
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
			}
			mustContain(t, "terminal", tty, levelInstallPrompt)
			if calls := readLines(t, f.sudoLog); len(calls) != 1 || !strings.Contains(calls[0], " --system ") {
				t.Fatalf("sudo calls = %q, want one system re-exec", calls)
			}
			if _, err := os.Stat(f.installedBinary(t, prefix)); err != nil {
				t.Fatalf("the binary is missing after choosing the system installation: %v", err)
			}
		})
	}
}

func TestInstallScriptLevelPromptInstallsUserLevel(t *testing.T) {
	skipWithoutTTYForwarding(t)
	for _, tc := range []struct {
		name   string
		answer string
	}{
		{"enter", "\n"},
		{"n", "n\n"},
		{"other answer", "maybe\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := filepath.Join(f.base, "userbin")
			env := map[string]string{"FAKE_ID_UID": "1000"}
			stdout, stderr, tty, code := f.runWithTTY(t, tc.answer, env,
				"--prefix", prefix, "--no-service", "--no-mcp")
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
			}
			mustContain(t, "terminal", tty, levelInstallPrompt)
			if calls := readLines(t, f.sudoLog); len(calls) != 0 {
				t.Errorf("sudo calls = %q, want none for a user install", calls)
			}
			if _, err := os.Stat(f.userBinary(prefix)); err != nil {
				t.Fatalf("the user binary is missing: %v", err)
			}
		})
	}
}

func TestInstallScriptLevelPromptUpgrades(t *testing.T) {
	skipWithoutTTYForwarding(t)
	for _, tc := range []struct {
		name   string
		answer string
	}{
		{"enter", "\n"},
		{"y", "y\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := f.systemPrefix(t)
			env := map[string]string{
				"FAKE_ID_UID":            "1000",
				"FAKE_STAT_OWNER":        "0",
				"FAKE_STAT_MODE":         "755",
				"FAKE_INSTALL_COPY":      "1",
				"FAKE_STAT_PRESENT_PATH": hostSystemDefinitionPath(),
			}
			stdout, stderr, tty, code := f.runWithTTY(t, tc.answer, env,
				"--prefix", prefix, "--no-service", "--no-mcp")
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
			}
			mustContain(t, "terminal", tty, levelUpgradePrompt)
			mustNotContain(t, "terminal", tty, levelInstallPrompt)
			if calls := readLines(t, f.sudoLog); len(calls) != 1 || !strings.Contains(calls[0], " --system ") {
				t.Fatalf("sudo calls = %q, want one system re-exec", calls)
			}
			if _, err := os.Stat(f.installedBinary(t, prefix)); err != nil {
				t.Fatalf("the binary is missing after the upgrade: %v", err)
			}
		})
	}
}

func TestInstallScriptLevelPromptDeclinesUpgrade(t *testing.T) {
	skipWithoutTTYForwarding(t)
	f := newFixture(t)
	prefix := filepath.Join(f.base, "userbin")
	env := map[string]string{
		"FAKE_ID_UID":            "1000",
		"FAKE_STAT_PRESENT_PATH": hostSystemDefinitionPath(),
	}
	stdout, stderr, tty, code := f.runWithTTY(t, "n\n", env,
		"--prefix", prefix, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
	}
	mustContain(t, "terminal", tty, levelUpgradePrompt)
	mustContain(t, "stdout", stdout, "install.sh: the system installation was left unchanged.")
	mustNotContain(t, "stdout", stdout, "--user")
	for what, path := range map[string]string{"sudo log": f.sudoLog, "install log": f.installLog, "agent log": f.agentLog, "claude log": f.claudeLog} {
		if calls := readLines(t, path); len(calls) != 0 {
			t.Errorf("%s = %q, want no changes when the upgrade is declined", what, calls)
		}
	}
	if _, err := os.Stat(prefix); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the declined upgrade created %s: %v", prefix, err)
	}
}

func TestInstallScriptRootDoesNotAskForLevel(t *testing.T) {
	skipWithoutTTYForwarding(t)
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":       "0",
		"FAKE_STAT_OWNER":   "0",
		"FAKE_STAT_MODE":    "755",
		"FAKE_INSTALL_COPY": "1",
	}
	stdout, stderr, tty, code := f.runWithTTY(t, "", env,
		"--prefix", prefix, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
	}
	mustNotContain(t, "terminal", tty, levelInstallPrompt)
	mustNotContain(t, "terminal", tty, levelUpgradePrompt)
	if _, err := os.Stat(f.installedBinary(t, prefix)); err != nil {
		t.Fatalf("the system binary is missing: %v", err)
	}
}

func TestInstallScriptExplicitLevelSkipsPrompt(t *testing.T) {
	skipWithoutTTYForwarding(t)
	t.Run("--user", func(t *testing.T) {
		f := newFixture(t)
		prefix := filepath.Join(f.base, "userbin")
		_, stderr, tty, code := f.runWithTTY(t, "", map[string]string{"FAKE_ID_UID": "1000"},
			"--user", "--prefix", prefix, "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s\nterminal:\n%s", code, stderr, tty)
		}
		mustNotContain(t, "terminal", tty, levelInstallPrompt)
		mustNotContain(t, "terminal", tty, levelUpgradePrompt)
		if _, err := os.Stat(f.userBinary(prefix)); err != nil {
			t.Fatalf("the user binary is missing: %v", err)
		}
	})

	t.Run("--system", func(t *testing.T) {
		f := newFixture(t)
		prefix := f.systemPrefix(t)
		env := map[string]string{
			"FAKE_ID_UID":       "1000",
			"FAKE_STAT_OWNER":   "0",
			"FAKE_STAT_MODE":    "755",
			"FAKE_INSTALL_COPY": "1",
		}
		_, stderr, tty, code := f.runWithTTY(t, "", env,
			"--system", "--prefix", prefix, "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstderr:\n%s\nterminal:\n%s", code, stderr, tty)
		}
		mustNotContain(t, "terminal", tty, levelInstallPrompt)
		mustNotContain(t, "terminal", tty, levelUpgradePrompt)
		if calls := readLines(t, f.sudoLog); len(calls) != 1 {
			t.Fatalf("sudo calls = %q, want one system re-exec", calls)
		}
	})
}

func TestInstallScriptBothLevelsIsAUsageError(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(nil, "--system", "--user")
	if code != 2 {
		t.Fatalf("--system --user exit = %d, want 2\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "--system and --user cannot be used together")
	for what, path := range map[string]string{"install log": f.installLog, "agent log": f.agentLog, "sudo log": f.sudoLog} {
		if calls := readLines(t, path); len(calls) != 0 {
			t.Errorf("%s = %q, want no changes", what, calls)
		}
	}
}

func TestInstallScriptWithoutTerminalInstallsUserLevel(t *testing.T) {
	f := newFixture(t)
	prefix := filepath.Join(f.base, "userbin")
	// stdin says yes, but without a terminal the answer must not be read, so
	// the install stays a user install.
	stdout, stderr, code := f.runDetached("y\n", map[string]string{"FAKE_ID_UID": "1000"},
		"--prefix", prefix, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	mustNotContain(t, "stdout", stdout, levelInstallPrompt)
	mustNotContain(t, "stderr", stderr, "/dev/tty")
	if calls := readLines(t, f.sudoLog); len(calls) != 0 {
		t.Errorf("sudo calls = %q, want none without a terminal", calls)
	}
	if _, err := os.Stat(f.userBinary(prefix)); err != nil {
		t.Fatalf("the user binary is missing: %v", err)
	}
}

func TestInstallScriptAdminGroupAcceptedAfterPrompt(t *testing.T) {
	skipWithoutTTYForwarding(t)
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := map[string]string{
		"FAKE_ID_UID":       "1000",
		"FAKE_STAT_OWNER":   "0",
		"FAKE_STAT_MODE":    "755",
		"FAKE_INSTALL_COPY": "1",
	}
	_, stderr, tty, code := f.runWithTTY(t, "y\n", env,
		"--admin-group", "operators", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s\nterminal:\n%s", code, stderr, tty)
	}
	if calls := readLines(t, f.sudoLog); len(calls) != 1 || !strings.Contains(calls[0], "--admin-group operators") {
		t.Fatalf("sudo calls = %q, want the admin group to reach the system re-exec", calls)
	}
	mustNotContain(t, "stderr", stderr, "only valid with --system")
}

func TestInstallScriptAdminGroupRejectedForPromptedUserLevel(t *testing.T) {
	skipWithoutTTYForwarding(t)
	f := newFixture(t)
	prefix := filepath.Join(f.base, "userbin")
	_, stderr, tty, code := f.runWithTTY(t, "\n", map[string]string{"FAKE_ID_UID": "1000"},
		"--admin-group", "operators", "--prefix", prefix, "--no-service", "--no-mcp")
	if code != 2 {
		t.Fatalf("exit = %d, want 2\nstderr:\n%s\nterminal:\n%s", code, stderr, tty)
	}
	mustContain(t, "terminal", tty, levelInstallPrompt)
	mustContain(t, "stderr", stderr, "--admin-group is only valid with --system")
	if got := readLines(t, f.installLog); len(got) != 0 {
		t.Errorf("the binary was installed before the admin group was rejected: %q", got)
	}
}

// TestInstallScriptSystemInstallsIntoAccountOwnedDirectory checks that a system
// install succeeds into a directory an ordinary account owns and that group can
// write.
func TestInstallScriptSystemInstallsIntoAccountOwnedDirectory(t *testing.T) {
	f := newFixture(t)
	prefix := filepath.Join(f.base, "sysbin")
	if err := os.MkdirAll(prefix, 0o755); err != nil {
		t.Fatalf("creating %s: %v", prefix, err)
	}
	env := map[string]string{
		"FAKE_UNAME":           "Darwin",
		"FAKE_STAT_REJECT_GNU": "1",
		"FAKE_ID_UID":          "0",
		"FAKE_STAT_OWNER":      "501",
		"FAKE_STAT_MODE":       "775",
		"FAKE_INSTALL_COPY":    "1",
	}
	stdout, stderr, code := f.run(env, "--system", "--no-service", "--no-mcp", "--prefix", prefix)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	installs := readLines(t, f.installLog)
	if got := countLines(installs, "-o root -g 0 -m 0755"); got != 1 {
		t.Errorf("root-owned install calls = %d, want 1; calls: %q", got, installs)
	}
	binary := f.installedBinary(t, prefix)
	if _, err := os.Stat(binary); err != nil {
		t.Fatalf("the installed binary is missing: %v", err)
	}
}

// TestInstallScriptSystemInstallsBelowWritableAncestor checks that a system
// install succeeds below a directory that group can write.
func TestInstallScriptSystemInstallsBelowWritableAncestor(t *testing.T) {
	f := newFixture(t)
	prefix := filepath.Join(f.base, "sysbin")
	if err := os.MkdirAll(prefix, 0o755); err != nil {
		t.Fatalf("creating %s: %v", prefix, err)
	}
	// The install directory is safe; only the directory above it is writable by
	// its group.
	ancestor, err := filepath.EvalSymlinks(f.base)
	if err != nil {
		t.Fatalf("resolving %s: %v", f.base, err)
	}
	env := map[string]string{
		"FAKE_UNAME":             "Darwin",
		"FAKE_STAT_REJECT_GNU":   "1",
		"FAKE_ID_UID":            "0",
		"FAKE_STAT_OWNER":        "0",
		"FAKE_STAT_MODE":         "755",
		"FAKE_STAT_UNSAFE_PATH":  ancestor,
		"FAKE_STAT_UNSAFE_OWNER": "0",
		"FAKE_STAT_UNSAFE_MODE":  "775",
		"FAKE_INSTALL_COPY":      "1",
	}
	stdout, stderr, code := f.run(env, "--system", "--no-service", "--no-mcp", "--prefix", prefix)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
}

func TestInstallScriptSystemInstallsIntoRootOwnedDirectory(t *testing.T) {
	f := newFixture(t)
	prefix := filepath.Join(f.base, "sysbin")
	if err := os.MkdirAll(prefix, 0o755); err != nil {
		t.Fatalf("creating %s: %v", prefix, err)
	}
	env := map[string]string{
		"FAKE_ID_UID":       "0",
		"FAKE_STAT_OWNER":   "0",
		"FAKE_STAT_MODE":    "755",
		"FAKE_INSTALL_COPY": "1",
	}
	stdout, stderr, code := f.run(env, "--system", "--no-service", "--no-mcp", "--prefix", prefix)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	installs := readLines(t, f.installLog)
	if got := countLines(installs, "-o root -g 0 -m 0755"); got != 1 {
		t.Errorf("root-owned install calls = %d, want 1; calls: %q", got, installs)
	}
	binary := f.installedBinary(t, prefix)
	if _, err := os.Stat(binary); err != nil {
		t.Fatalf("the installed binary is missing: %v", err)
	}
	if got := countLines(readLines(t, f.agentLog), "peers --version"); got != 1 {
		t.Errorf("--version calls = %d, want 1", got)
	}
	mustContain(t, "stdout", stdout, "peers test-version installed (no service)")
	mustContain(t, "stdout", stdout, "binary:     "+binary)
	mustContain(t, "stdout", stdout, "MCP:        skipped (--no-mcp)")
}

// TestInstallScriptSystemCreatesMissingDirectory checks that a system install
// creates a missing binary directory and its parent with mode 0755 under any
// umask.
func TestInstallScriptSystemCreatesMissingDirectory(t *testing.T) {
	f := newFixture(t)
	parent := filepath.Join(f.base, "new")
	prefix := filepath.Join(parent, "sysbin")
	env := map[string]string{
		"FAKE_ID_UID":       "0",
		"FAKE_INSTALL_COPY": "1",
	}
	// umask 077 would make a directory created without an explicit mode 0700,
	// so a 0755 result proves the script sets the mode itself.
	stdout, stderr, code := f.runUnderUmask("077", env, "--system", "--no-service", "--no-mcp", "--prefix", prefix)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	for _, dir := range []string{parent, prefix} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("the created directory %s is missing: %v", dir, err)
		}
		if got := info.Mode().Perm(); got != 0o755 {
			t.Errorf("mode of %s = %o, want 0755 despite umask 077", dir, got)
		}
	}
	binary := f.installedBinary(t, prefix)
	if _, err := os.Stat(binary); err != nil {
		t.Fatalf("the installed binary is missing: %v", err)
	}
}

// TestInstallScriptSystemReportsDirectoryCreationFailure checks that a system
// install whose binary directory cannot be created fails before installing.
func TestInstallScriptSystemReportsDirectoryCreationFailure(t *testing.T) {
	f := newFixture(t)
	blocker := filepath.Join(f.base, "blocker")
	if err := os.WriteFile(blocker, []byte("not a directory\n"), 0o644); err != nil {
		t.Fatalf("writing %s: %v", blocker, err)
	}
	prefix := filepath.Join(blocker, "sysbin")
	env := map[string]string{
		"FAKE_ID_UID":       "0",
		"FAKE_INSTALL_COPY": "1",
	}
	_, stderr, code := f.run(env, "--system", "--no-service", "--no-mcp", "--prefix", prefix)
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "cannot create the system install directory")
	if got := readLines(t, f.installLog); len(got) != 0 {
		t.Errorf("the binary was installed after the directory creation failed: %q", got)
	}
}

func TestInstallScriptSystemPrintsManualMCPCommand(t *testing.T) {
	cases := []struct {
		name     string
		sudoUser string // empty means the variable is not set
	}{
		{"no sudo user", ""},
		{"sudo user is root", "root"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := filepath.Join(f.base, "sysbin")
			if err := os.MkdirAll(prefix, 0o755); err != nil {
				t.Fatalf("creating %s: %v", prefix, err)
			}
			env := map[string]string{
				"FAKE_ID_UID":       "0",
				"FAKE_STAT_OWNER":   "0",
				"FAKE_STAT_MODE":    "755",
				"FAKE_INSTALL_COPY": "1",
			}
			if tc.sudoUser != "" {
				env["SUDO_USER"] = tc.sudoUser
			}
			stdout, stderr, code := f.run(env, "--system", "--no-service", "--prefix", prefix)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			binary := f.installedBinary(t, prefix)
			combined := stdout + stderr
			mustContain(t, "output", combined, "claude mcp add --scope user peer -- "+binary+" mcp --agent-type claude-code")
			mustContain(t, "stdout", stdout, "MCP:        skipped (no account to register for)")
			if calls := readLines(t, f.claudeLog); len(calls) != 0 {
				t.Errorf("claude was called without a user to register for: %q", calls)
			}
		})
	}
}

func TestInstallScriptSystemRegistersForSudoUser(t *testing.T) {
	f := newFixture(t)
	prefix := filepath.Join(f.base, "sysbin")
	if err := os.MkdirAll(prefix, 0o755); err != nil {
		t.Fatalf("creating %s: %v", prefix, err)
	}
	env := map[string]string{
		"FAKE_ID_UID":       "0",
		"FAKE_STAT_OWNER":   "0",
		"FAKE_STAT_MODE":    "755",
		"FAKE_INSTALL_COPY": "1",
		"SUDO_USER":         "alice",
	}
	binary := f.installedBinary(t, prefix)
	for run := 1; run <= 2; run++ {
		stdout, stderr, code := f.run(env, "--system", "--no-service", "--prefix", prefix)
		if code != 0 {
			t.Fatalf("run %d exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", run, code, stdout, stderr)
		}
		if run == 1 {
			mustContain(t, "stdout", stdout, "MCP:        registered")
		} else {
			mustContain(t, "stdout", stdout, "MCP:        already registered")
		}
	}
	if got := countLines(readLines(t, f.claudeLog), "mcp add --scope user peer -- "+binary+" mcp --agent-type claude-code"); got != 1 {
		t.Errorf("mcp add calls across two system runs = %d, want 1; calls: %q", got, readLines(t, f.claudeLog))
	}
}

// adminGroupPrompt is the question the script asks on the controlling terminal.
func adminGroupPrompt(user, group string) string {
	return "Add " + user + " to the " + group + " group so " + user + " can manage the Broker without sudo? [y/N]"
}

// adminGroupHint is the closing notice after the account joined the group.
func adminGroupHint(user, group string) string {
	return user + " was added to the " + group + " group; log in again or run `newgrp " + group + "` to manage the Broker without sudo."
}

// adminGroupJoinCommand is the command the script prints when the account is
// left out of the group on Linux.
func adminGroupJoinCommand(user, group string) string {
	return "install.sh: to add " + user + " to the " + group + " group, run: sudo usermod -aG " + group + " " + user
}

// darwinAdminGroupJoinCommand is the same command on macOS.
func darwinAdminGroupJoinCommand(user, group string) string {
	return "install.sh: to add " + user + " to the " + group + " group, run: sudo dseditgroup -o edit -a " + user + " -t user " + group
}

// hostAdminGroupJoinCommand is the join command the script prints on the host
// platform. The fake uname reports the host OS unless a test forces Darwin.
func hostAdminGroupJoinCommand(user, group string) string {
	if runtime.GOOS == "darwin" {
		return darwinAdminGroupJoinCommand(user, group)
	}
	return adminGroupJoinCommand(user, group)
}

// hostAdminGroupJoinCall is the group command the script runs on the host
// platform.
func hostAdminGroupJoinCall(user, group string) string {
	if runtime.GOOS == "darwin" {
		return "dseditgroup -o edit -a " + user + " -t user " + group
	}
	return "usermod -aG " + group + " " + user
}

func TestInstallScriptSystemPromptJoinsAdminGroup(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("the macOS script(1) does not forward a piped answer to /dev/tty; " +
			"the join flag and no-terminal tests cover the Darwin branch")
	}
	for _, tc := range []struct {
		name   string
		answer string
	}{
		{"y", "y\n"},
		{"Y", "Y\n"},
		{"yes", "yes\n"},
		{"mixed-case yes", "YeS\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := f.systemPrefix(t)
			env := f.systemInstallEnv("alice")
			stdout, stderr, tty, code := f.runWithTTY(t, tc.answer, env, systemInstallArgs(prefix)...)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
			}
			if calls := readLines(t, f.groupLog); len(calls) != 1 || calls[0] != "usermod -aG peers alice" {
				t.Fatalf("group command calls = %q, want one usermod call", calls)
			}
			mustContain(t, "stdout", stdout, adminGroupHint("alice", "peers"))
			mustContain(t, "terminal", tty, adminGroupPrompt("alice", "peers"))
			mustNotContain(t, "stdout", stdout, adminGroupJoinCommand("alice", "peers"))
		})
	}
}

func TestInstallScriptSystemPromptDeclinesAdminGroup(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("the macOS script(1) does not forward a piped answer to /dev/tty; " +
			"the no-terminal and Darwin decline tests cover the refusal")
	}
	for _, tc := range []struct {
		name   string
		answer string
	}{
		{"enter", "\n"},
		{"n", "n\n"},
		{"other answer", "maybe\n"},
		{"a word starting with y", "yeah\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := f.systemPrefix(t)
			env := f.systemInstallEnv("alice")
			stdout, stderr, tty, code := f.runWithTTY(t, tc.answer, env, systemInstallArgs(prefix)...)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
			}
			if calls := readLines(t, f.groupLog); len(calls) != 0 {
				t.Fatalf("group command calls = %q, want none", calls)
			}
			mustContain(t, "stdout", stdout, adminGroupJoinCommand("alice", "peers"))
			mustNotContain(t, "stdout", stdout, adminGroupHint("alice", "peers"))
			mustContain(t, "terminal", tty, adminGroupPrompt("alice", "peers"))
		})
	}
}

func TestInstallScriptSystemPromptWithoutTerminal(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	// stdin says yes, but without a terminal the answer must not come from
	// stdin, so the account stays out of the group.
	stdout, stderr, code := f.runDetached("y\n", env, systemInstallArgs(prefix)...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if calls := readLines(t, f.groupLog); len(calls) != 0 {
		t.Fatalf("group command calls = %q, want none", calls)
	}
	mustContain(t, "stdout", stdout, hostAdminGroupJoinCommand("alice", "peers"))
	mustNotContain(t, "stdout", stdout, adminGroupPrompt("alice", "peers"))
	mustNotContain(t, "stdout", stdout, adminGroupHint("alice", "peers"))
	mustNotContain(t, "stderr", stderr, "/dev/tty")
}

// TestInstallScriptSystemServiceCallHasNoLevelFlag checks that a system install
// runs peers-broker install, expresses the level only through the identity that
// runs it, never through an option or the old service path.
func TestInstallScriptSystemServiceCallHasNoLevelFlag(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("")
	stdout, stderr, code := f.runDetached("", env, systemInstallArgs(prefix)...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	agent := readLines(t, f.agentLog)
	if got := countLines(agent, "peers-broker install"); got != 1 {
		t.Errorf("peers-broker install calls = %d, want 1; calls: %q", got, agent)
	}
	for _, call := range agent {
		mustNotContain(t, "peers call", call, "--system")
		mustNotContain(t, "peers call", call, "--user")
		mustNotContain(t, "peers call", call, " service ")
	}
}

func TestInstallScriptSystemJoinAdminGroupWithoutPrompt(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	// stdin says no and there is no terminal: --join-admin-group must join
	// without reading either.
	stdout, stderr, code := f.runDetached("n\n", env, systemInstallArgs(prefix, "--join-admin-group")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if calls := readLines(t, f.groupLog); len(calls) != 1 || calls[0] != hostAdminGroupJoinCall("alice", "peers") {
		t.Fatalf("group command calls = %q, want %q", calls, hostAdminGroupJoinCall("alice", "peers"))
	}
	mustContain(t, "stdout", stdout, adminGroupHint("alice", "peers"))
	mustNotContain(t, "stdout", stdout, hostAdminGroupJoinCommand("alice", "peers"))
}

func TestInstallScriptSystemNoAdminGroup(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	// A terminal answers yes, but --no-admin-group must suppress the prompt and
	// the membership change.
	stdout, stderr, tty, code := f.runWithTTY(t, "y\n", env, systemInstallArgs(prefix, "--no-admin-group")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
	}
	if calls := readLines(t, f.groupLog); len(calls) != 0 {
		t.Fatalf("group command calls = %q, want none", calls)
	}
	mustNotContain(t, "terminal", tty, adminGroupPrompt("alice", "peers"))
	mustNotContain(t, "stdout", stdout, adminGroupHint("alice", "peers"))
	mustNotContain(t, "stdout", stdout, hostAdminGroupJoinCommand("alice", "peers"))
}

func TestInstallScriptSystemAdminGroupFlagsConflict(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	_, stderr, code := f.run(env, systemInstallArgs(prefix, "--join-admin-group", "--no-admin-group")...)
	if code != 2 {
		t.Fatalf("exit = %d, want 2\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "--join-admin-group and --no-admin-group cannot be used together")
	mustContain(t, "stderr", stderr, "usage:")
	if got := readLines(t, f.installLog); len(got) != 0 {
		t.Errorf("the conflict was rejected after installing the binary: %q", got)
	}
	if got := readLines(t, f.agentLog); len(got) != 0 {
		t.Errorf("the conflict was rejected after running the binary: %q", got)
	}
}

func TestInstallScriptSystemRejectsInvalidAdminGroupName(t *testing.T) {
	for _, name := range []string{"-bad", "Agent", "1ops", "a b", "a.b"} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			prefix := f.systemPrefix(t)
			env := f.systemInstallEnv("alice")
			_, stderr, code := f.run(env, systemInstallArgs(prefix, "--admin-group="+name)...)
			if code != 2 {
				t.Fatalf("invalid --admin-group %q: exit %d, want 2\nstderr:\n%s", name, code, stderr)
			}
			mustContain(t, "stderr", stderr, "invalid --admin-group name")
			if got := readLines(t, f.installLog); len(got) != 0 {
				t.Errorf("the invalid name was installed after validation: %q", got)
			}
		})
	}
}

func TestInstallScriptSystemAcceptsValidAdminGroupName(t *testing.T) {
	for _, name := range []string{"a", "_ops"} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			prefix := f.systemPrefix(t)
			env := f.systemInstallEnv("alice")
			stdout, stderr, code := f.runDetached("", env,
				systemInstallArgs(prefix, "--admin-group="+name, "--join-admin-group")...)
			if code != 0 {
				t.Fatalf("valid --admin-group %q: exit %d\nstdout:\n%s\nstderr:\n%s", name, code, stdout, stderr)
			}
			wantCall := "peers-broker install --admin-group " + name
			if got := countLines(readLines(t, f.agentLog), wantCall); got != 1 {
				t.Errorf("service install calls with %q = %d, want 1; calls: %q", wantCall, got, readLines(t, f.agentLog))
			}
		})
	}
}

func TestInstallScriptSystemSkipsAdminGroupWhenAlreadyMember(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_ID_GROUPS"] = "alice staff peers"
	stdout, stderr, tty, code := f.runWithTTY(t, "y\n", env, systemInstallArgs(prefix)...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s\nterminal:\n%s", code, stdout, stderr, tty)
	}
	if calls := readLines(t, f.groupLog); len(calls) != 0 {
		t.Fatalf("group command calls = %q, want none for an existing member", calls)
	}
	mustNotContain(t, "terminal", tty, adminGroupPrompt("alice", "peers"))
	mustNotContain(t, "stdout", stdout, adminGroupHint("alice", "peers"))
}

func TestInstallScriptSystemSkipsAdminGroupWithoutSudoUser(t *testing.T) {
	for _, tc := range []struct {
		name string
		user string
	}{
		{"no sudo user", ""},
		{"sudo user is root", "root"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			prefix := f.systemPrefix(t)
			env := f.systemInstallEnv(tc.user)
			stdout, stderr, code := f.runDetached("y\n", env, systemInstallArgs(prefix)...)
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			if calls := readLines(t, f.groupLog); len(calls) != 0 {
				t.Fatalf("group command calls = %q, want none", calls)
			}
			mustNotContain(t, "stdout", stdout, "was added to")
			mustNotContain(t, "stdout", stdout, "to add ")
		})
	}
}

func TestInstallScriptSystemAdminGroupOnDarwin(t *testing.T) {
	t.Run("join", func(t *testing.T) {
		f := newFixture(t)
		prefix := f.systemPrefix(t)
		env := f.systemInstallEnv("alice")
		env["FAKE_UNAME"] = "Darwin"
		// --join-admin-group picks the platform command without a terminal, so
		// this checks the Darwin dseditgroup call without the pty harness.
		stdout, stderr, code := f.runDetached("", env, systemInstallArgs(prefix, "--join-admin-group")...)
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if calls := readLines(t, f.groupLog); len(calls) != 1 || calls[0] != "dseditgroup -o edit -a alice -t user peers" {
			t.Fatalf("group command calls = %q, want one dseditgroup call", calls)
		}
		mustContain(t, "stdout", stdout, adminGroupHint("alice", "peers"))
	})

	t.Run("decline", func(t *testing.T) {
		f := newFixture(t)
		prefix := f.systemPrefix(t)
		env := f.systemInstallEnv("alice")
		env["FAKE_UNAME"] = "Darwin"
		stdout, stderr, _, code := f.runWithTTY(t, "n\n", env, systemInstallArgs(prefix)...)
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if calls := readLines(t, f.groupLog); len(calls) != 0 {
			t.Fatalf("group command calls = %q, want none", calls)
		}
		mustContain(t, "stdout", stdout, darwinAdminGroupJoinCommand("alice", "peers"))
		mustNotContain(t, "stdout", stdout, "sudo usermod")
	})
}

func TestInstallScriptSystemCustomAdminGroup(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	stdout, stderr, code := f.runDetached("n\n", env,
		systemInstallArgs(prefix, "--admin-group", "operators", "--join-admin-group")...)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if calls := readLines(t, f.groupLog); len(calls) != 1 || calls[0] != hostAdminGroupJoinCall("alice", "operators") {
		t.Fatalf("group command calls = %q, want %q", calls, hostAdminGroupJoinCall("alice", "operators"))
	}
	if got := countLines(readLines(t, f.agentLog), "peers-broker install --admin-group operators"); got != 1 {
		t.Errorf("service install calls with --admin-group = %d, want 1; calls: %q", got, readLines(t, f.agentLog))
	}
	mustContain(t, "stdout", stdout, adminGroupHint("alice", "operators"))
}

func TestInstallScriptSystemAdminGroupFailure(t *testing.T) {
	f := newFixture(t)
	prefix := f.systemPrefix(t)
	env := f.systemInstallEnv("alice")
	env["FAKE_GROUP_EXIT"] = "1"
	_, stderr, code := f.runDetached("", env, systemInstallArgs(prefix, "--join-admin-group")...)
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr:\n%s", code, stderr)
	}
	mustContain(t, "stderr", stderr, "cannot add alice to the peers group")
}

func TestInstallScriptRemovesQuarantineOnDarwin(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Darwin"})
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	want := "-d com.apple.quarantine " + filepath.Join(f.resolvedArchive(t), "peers")
	mustContain(t, "xattr log", strings.Join(readLines(t, f.xattrLog), "\n"), want)

	order := readLines(t, f.orderLog)
	if len(order) < 2 {
		t.Fatalf("the order log = %q, want the xattr step before the install step", order)
	}
	if !strings.HasPrefix(order[0], "xattr ") {
		t.Errorf("first step = %q, want xattr", order[0])
	}
	if !strings.HasPrefix(order[1], "install ") {
		t.Errorf("second step = %q, want install", order[1])
	}
}

func TestInstallScriptIgnoresQuarantineFailure(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Darwin", "FAKE_XATTR_EXIT": "1"})
	if code != 0 {
		t.Fatalf("exit = %d, want 0; a missing quarantine attribute is not an error\nstderr:\n%s", code, stderr)
	}
}

// writeServiceDefinition writes a service definition and creates its directory.
func writeServiceDefinition(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

// userUnitPath is the systemd user unit the script reads for a user install.
func (f *fixture) userUnitPath() string {
	return filepath.Join(f.home, ".config", "systemd", "user", "peers.service")
}

// launchAgentPath is the launchd agent the script reads for a user install.
func (f *fixture) launchAgentPath() string {
	return filepath.Join(f.home, "Library", "LaunchAgents", "io.github.wangzw.peers.plist")
}

// mustHaveDefinitionWarning fails unless stderr holds a line that starts with
// "install.sh: warning:" and names the definition file.
func mustHaveDefinitionWarning(t *testing.T, stderr, path string) {
	t.Helper()
	for _, line := range strings.Split(stderr, "\n") {
		if strings.HasPrefix(line, "install.sh: warning:") && strings.Contains(line, path) {
			return
		}
	}
	t.Errorf("stderr has no install.sh warning naming %s:\n%s", path, stderr)
}

// mustHaveNoDefinitionWarning fails when the script warned about a definition.
func mustHaveNoDefinitionWarning(t *testing.T, stderr string) {
	t.Helper()
	if strings.Contains(stderr, "install.sh: warning:") {
		t.Errorf("stderr has an unexpected warning:\n%s", stderr)
	}
}

// newServiceDirectory creates the directory a service definition will name and
// returns the directory and the binary path in it.
func (f *fixture) newServiceDirectory(t *testing.T, name string) (dir, binary string) {
	t.Helper()
	dir = filepath.Join(f.base, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	return dir, filepath.Join(dir, "peers")
}

// linkProgramNames adds the peers-broker and peers-relay links beside a client
// binary, as installing a service leaves them, so a definition that starts one
// names a file that exists.
func linkProgramNames(t *testing.T, dir string) {
	t.Helper()
	for _, name := range []string{"peers-broker", "peers-relay"} {
		if err := os.Symlink("peers", filepath.Join(dir, name)); err != nil {
			t.Fatalf("linking %s: %v", name, err)
		}
	}
}

// TestInstallScriptSystemKeepsServiceDirectory covers a system install without
// --prefix when the installed system service definition runs a binary outside
// the default directory.
func TestInstallScriptSystemKeepsServiceDirectory(t *testing.T) {
	t.Run("linux unit", func(t *testing.T) {
		f := newFixture(t)
		dir, binary := f.newServiceDirectory(t, "opt-bin")
		unit, err := service.SystemdSystemUnit(binary)
		if err != nil {
			t.Fatalf("building the system unit: %v", err)
		}
		definition := filepath.Join(f.base, "system", "peers.service")
		writeServiceDefinition(t, definition, unit)

		env := f.systemInstallEnv("")
		env["FAKE_UNAME"] = "Linux"
		env["FAKE_INSTALL_CONFINE"] = f.resolvedBase(t)
		env["PEERS_INSTALL_SYSTEM_DEFINITION"] = definition
		stdout, stderr, code := f.run(env, "--system", "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
			t.Errorf("the binary is not in the service's directory: %v", err)
		}
		mustHaveNoDefinitionWarning(t, stderr)
		for _, line := range readLines(t, f.installLog) {
			mustNotContain(t, "install log", line, "/usr/local/bin")
		}
	})

	t.Run("darwin plist", func(t *testing.T) {
		f := newFixture(t)
		dir, binary := f.newServiceDirectory(t, "opt-bin")
		plist, err := service.LaunchDaemonPlist(binary)
		if err != nil {
			t.Fatalf("building the system plist: %v", err)
		}
		definition := filepath.Join(f.base, "LaunchDaemons", "io.github.wangzw.peers.plist")
		writeServiceDefinition(t, definition, plist)

		env := f.systemInstallEnv("")
		env["FAKE_UNAME"] = "Darwin"
		env["FAKE_INSTALL_CONFINE"] = f.resolvedBase(t)
		env["PEERS_INSTALL_SYSTEM_DEFINITION"] = definition
		stdout, stderr, code := f.run(env, "--system", "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
			t.Errorf("the binary is not in the service's directory: %v", err)
		}
		mustHaveNoDefinitionWarning(t, stderr)
		for _, line := range readLines(t, f.installLog) {
			mustNotContain(t, "install log", line, "/usr/local/bin")
		}
	})
}

// TestInstallScriptUserKeepsServiceDirectory covers a user install without
// --prefix when the installed user service definition runs a binary outside the
// default directory.
func TestInstallScriptUserKeepsServiceDirectory(t *testing.T) {
	t.Run("linux unit", func(t *testing.T) {
		f := newFixture(t)
		dir, binary := f.newServiceDirectory(t, "opt-bin")
		unit, err := service.SystemdUserUnit(binary)
		if err != nil {
			t.Fatalf("building the user unit: %v", err)
		}
		writeServiceDefinition(t, f.userUnitPath(), unit)

		stdout, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Linux"},
			"--user", "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
			t.Errorf("the binary is not in the service's directory: %v", err)
		}
		if _, err := os.Stat(filepath.Join(f.home, ".local", "bin", "peers")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the default directory was used as well: %v", err)
		}
		mustHaveNoDefinitionWarning(t, stderr)
	})

	t.Run("linux unit under XDG_CONFIG_HOME", func(t *testing.T) {
		f := newFixture(t)
		dir, binary := f.newServiceDirectory(t, "opt-bin")
		unit, err := service.SystemdUserUnit(binary)
		if err != nil {
			t.Fatalf("building the user unit: %v", err)
		}
		xdg := filepath.Join(f.base, "xdg")
		writeServiceDefinition(t, filepath.Join(xdg, "systemd", "user", "peers.service"), unit)

		stdout, stderr, code := f.run(
			map[string]string{"FAKE_UNAME": "Linux", "XDG_CONFIG_HOME": xdg},
			"--user", "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
			t.Errorf("the binary is not in the service's directory: %v", err)
		}
		mustHaveNoDefinitionWarning(t, stderr)
	})

	t.Run("darwin plist", func(t *testing.T) {
		f := newFixture(t)
		dir, binary := f.newServiceDirectory(t, "opt-bin")
		plist, err := service.LaunchAgentPlist(binary,
			filepath.Join(f.home, "Library", "Logs", "peers", "broker.log"))
		if err != nil {
			t.Fatalf("building the user plist: %v", err)
		}
		writeServiceDefinition(t, f.launchAgentPath(), plist)

		stdout, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Darwin"},
			"--user", "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
			t.Errorf("the binary is not in the service's directory: %v", err)
		}
		mustHaveNoDefinitionWarning(t, stderr)
	})

	for _, tc := range []struct {
		name string
		dir  string
	}{
		{"directory with a space", "opt dir"},
		{"directory with a percent sign", "opt%bin"},
		{"directory with a dollar sign", "opt$bin"},
		{"directory with a space and a percent sign", "opt dir%"},
		{"directory with a backslash", `opt\bin`},
		{"directory with a double quote", `opt"bin`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			dir, binary := f.newServiceDirectory(t, tc.dir)
			unit, err := service.SystemdUserUnit(binary)
			if err != nil {
				t.Fatalf("building the user unit: %v", err)
			}
			writeServiceDefinition(t, f.userUnitPath(), unit)

			stdout, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Linux"},
				"--user", "--no-service", "--no-mcp")
			if code != 0 {
				t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
				t.Errorf("the binary is not in the service's directory: %v", err)
			}
			mustHaveNoDefinitionWarning(t, stderr)
		})
	}
}

// TestInstallScriptFallsBackToDefaultDirectory covers a definition the script
// cannot use: it warns, names the definition file and installs into the
// default directory.
func TestInstallScriptFallsBackToDefaultDirectory(t *testing.T) {
	defaultBinary := func(t *testing.T, f *fixture) string {
		t.Helper()
		return filepath.Join(f.home, ".local", "bin", "peers")
	}
	checkUserFallback := func(t *testing.T, f *fixture, definition, overrides map[string]string) {
		t.Helper()
		stdout, stderr, code := f.run(overrides, "--user", "--no-service", "--no-mcp")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		mustHaveDefinitionWarning(t, stderr, definition["path"])
		if _, err := os.Stat(defaultBinary(t, f)); err != nil {
			t.Errorf("the binary is not in the default directory: %v", err)
		}
	}

	t.Run("unit without ExecStart", func(t *testing.T) {
		f := newFixture(t)
		path := f.userUnitPath()
		writeServiceDefinition(t, path, "[Unit]\nDescription=peers\n")
		checkUserFallback(t, f, map[string]string{"path": path},
			map[string]string{"FAKE_UNAME": "Linux"})
	})

	t.Run("plutil cannot read the plist", func(t *testing.T) {
		f := newFixture(t)
		path := f.launchAgentPath()
		writeServiceDefinition(t, path, "not a plist\n")
		checkUserFallback(t, f, map[string]string{"path": path},
			map[string]string{"FAKE_UNAME": "Darwin", "FAKE_PLUTIL_EXIT": "1"})
	})

	t.Run("relative binary path", func(t *testing.T) {
		f := newFixture(t)
		path := f.userUnitPath()
		writeServiceDefinition(t, path, "[Service]\nExecStart=bin/peers-broker run --user\n")
		checkUserFallback(t, f, map[string]string{"path": path},
			map[string]string{"FAKE_UNAME": "Linux"})
	})

	t.Run("missing directory", func(t *testing.T) {
		f := newFixture(t)
		unit, err := service.SystemdUserUnit(filepath.Join(f.base, "missing", "peers"))
		if err != nil {
			t.Fatalf("building the user unit: %v", err)
		}
		path := f.userUnitPath()
		writeServiceDefinition(t, path, unit)
		checkUserFallback(t, f, map[string]string{"path": path},
			map[string]string{"FAKE_UNAME": "Linux"})
	})

	t.Run("unwritable directory", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can write every directory; the check is the account's own access")
		}
		f := newFixture(t)
		dir, binary := f.newServiceDirectory(t, "read-only")
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatalf("making %s read-only: %v", dir, err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
		unit, err := service.SystemdUserUnit(binary)
		if err != nil {
			t.Fatalf("building the user unit: %v", err)
		}
		path := f.userUnitPath()
		writeServiceDefinition(t, path, unit)
		checkUserFallback(t, f, map[string]string{"path": path},
			map[string]string{"FAKE_UNAME": "Linux"})
	})

	t.Run("system unit without ExecStart", func(t *testing.T) {
		if info, err := os.Stat("/usr/local/bin"); err != nil || !info.IsDir() {
			t.Skip("/usr/local/bin is not a directory on this host")
		}
		f := newFixture(t)
		path := filepath.Join(f.base, "system", "peers.service")
		writeServiceDefinition(t, path, "[Unit]\nDescription=peers\n")

		env := f.systemInstallEnv("")
		env["FAKE_UNAME"] = "Linux"
		env["FAKE_INSTALL_CONFINE"] = f.resolvedBase(t)
		env["PEERS_INSTALL_SYSTEM_DEFINITION"] = path
		_, stderr, code := f.run(env, "--system", "--no-service", "--no-mcp")
		if code != 1 {
			t.Fatalf("exit = %d, want 1 because the confined install refuses /usr/local/bin\nstderr:\n%s", code, stderr)
		}
		mustHaveDefinitionWarning(t, stderr, path)
		mustContain(t, "stderr", stderr, "cannot install the binary to /usr/local/bin")
		mustContain(t, "install log", strings.Join(readLines(t, f.installLog), "\n"), "/usr/local/bin/peers")
	})
}

// TestInstallScriptPrefixWinsOverServiceDefinition checks that an explicit
// --prefix is used even when the installed service runs a binary elsewhere,
// without a warning.
func TestInstallScriptPrefixWinsOverServiceDefinition(t *testing.T) {
	f := newFixture(t)
	defDir, binary := f.newServiceDirectory(t, "service-bin")
	unit, err := service.SystemdUserUnit(binary)
	if err != nil {
		t.Fatalf("building the user unit: %v", err)
	}
	writeServiceDefinition(t, f.userUnitPath(), unit)

	given := filepath.Join(f.base, "given-bin")
	stdout, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Linux"},
		"--user", "--prefix", given, "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(filepath.Join(given, "peers")); err != nil {
		t.Errorf("the binary is not in the --prefix directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(defDir, "peers")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the service's directory was used although --prefix was given: %v", err)
	}
	mustHaveNoDefinitionWarning(t, stderr)
}

// TestInstallScriptUsesDefaultWithoutServiceDefinition checks that no
// definition means the default directory with no warning.
func TestInstallScriptUsesDefaultWithoutServiceDefinition(t *testing.T) {
	f := newFixture(t)
	_, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Linux"},
		"--user", "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr:\n%s", code, stderr)
	}
	if _, err := os.Stat(filepath.Join(f.home, ".local", "bin", "peers")); err != nil {
		t.Errorf("the binary is not in the default directory: %v", err)
	}
	mustHaveNoDefinitionWarning(t, stderr)
}

// TestInstallScriptSymlinkedUserInstallKeepsMCPRegistration covers a reinstall
// without --prefix when the service definition holds the resolved path while
// the MCP registration and PATH keep a symbolic-link spelling. The script must
// compare physical locations, not spellings, so it reports neither a different
// command nor a directory missing from PATH.
func TestInstallScriptSymlinkedUserInstallKeepsMCPRegistration(t *testing.T) {
	check := func(t *testing.T, f *fixture, env map[string]string, registered, wantPrefix string) {
		t.Helper()
		writeRegistered(t, f.claudeState, registered)
		stdout, stderr, code := f.run(env, "--user", "--no-service")
		if code != 0 {
			t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		combined := stdout + stderr
		mustNotContain(t, "output", combined, "already registered with")
		mustNotContain(t, "output", combined, "is not on PATH")
		mustContain(t, "stdout", stdout, "MCP:        already registered\n")
		if _, err := os.Stat(filepath.Join(wantPrefix, "peers")); err != nil {
			t.Errorf("the binary is not in the definition's directory: %v", err)
		}
		if got := countLines(readLines(t, f.claudeLog), "mcp add"); got != 0 {
			t.Errorf("mcp add calls = %d, want 0; the existing registration must stay", got)
		}
	}

	t.Run("home reached through a symbolic link", func(t *testing.T) {
		f := newFixture(t)
		realHome := filepath.Join(f.base, "real-home")
		linkHome := filepath.Join(f.base, "home-link")
		prefix := filepath.Join(realHome, ".local", "bin")
		if err := os.MkdirAll(prefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", prefix, err)
		}
		if err := os.Symlink(realHome, linkHome); err != nil {
			t.Fatalf("linking %s: %v", linkHome, err)
		}
		unit, err := service.SystemdUserUnit(filepath.Join(prefix, "peers"))
		if err != nil {
			t.Fatalf("building the user unit: %v", err)
		}
		writeServiceDefinition(t, filepath.Join(linkHome, ".config", "systemd", "user", "peers.service"), unit)
		env := map[string]string{
			"HOME":       linkHome,
			"PATH":       f.fakes + string(os.PathListSeparator) + filepath.Join(linkHome, ".local", "bin") + string(os.PathListSeparator) + systemPath,
			"FAKE_UNAME": "Linux",
		}
		check(t, f, env, filepath.Join(linkHome, ".local", "bin", "peers"), prefix)
	})

	t.Run("prefix reached through a symbolic link", func(t *testing.T) {
		f := newFixture(t)
		realPrefix := filepath.Join(f.base, "real-bin")
		linkPrefix := filepath.Join(f.base, "link-bin")
		if err := os.MkdirAll(realPrefix, 0o755); err != nil {
			t.Fatalf("creating %s: %v", realPrefix, err)
		}
		if err := os.Symlink(realPrefix, linkPrefix); err != nil {
			t.Fatalf("linking %s: %v", linkPrefix, err)
		}
		unit, err := service.SystemdUserUnit(filepath.Join(realPrefix, "peers"))
		if err != nil {
			t.Fatalf("building the user unit: %v", err)
		}
		writeServiceDefinition(t, f.userUnitPath(), unit)
		env := map[string]string{
			"PATH":       f.fakes + string(os.PathListSeparator) + linkPrefix + string(os.PathListSeparator) + systemPath,
			"FAKE_UNAME": "Linux",
		}
		check(t, f, env, filepath.Join(linkPrefix, "peers"), realPrefix)
	})
}

// TestInstallScriptReportsRegisteredCommandInAnotherFile covers a registration
// in the install's own directory but under another file name. The script must
// not mistake it for this install's binary: it reports the different command,
// the summary says so, and the registration stays as it is.
func TestInstallScriptReportsRegisteredCommandInAnotherFile(t *testing.T) {
	f := newFixture(t)
	dir := filepath.Join(f.base, "install-bin")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	registered := filepath.Join(dir, "peers-old")
	writeRegistered(t, f.claudeState, registered)

	stdout, stderr, code := f.run(map[string]string{"FAKE_UNAME": "Linux"},
		"--user", "--prefix", dir, "--no-service")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
		t.Errorf("the binary is not in the --prefix directory: %v", err)
	}
	mustContain(t, "stdout", stdout, "already registered with "+registered)
	mustContain(t, "stdout", stdout, "MCP:        already registered with a different command")
	if got := countLines(readLines(t, f.claudeLog), "mcp add"); got != 0 {
		t.Errorf("mcp add calls = %d, want 0; the existing registration must stay", got)
	}
}

// TestInstallScriptIgnoresBinaryOwnedByAnotherAccount covers a user install
// without --prefix whose service definition runs a binary another account owns
// in a directory this account can write. The script must warn, name the
// definition file and install into the default directory without touching that
// binary.
func TestInstallScriptIgnoresBinaryOwnedByAnotherAccount(t *testing.T) {
	f := newFixture(t)
	dir, binary := f.newServiceDirectory(t, "shared-bin")
	linkProgramNames(t, dir)
	const original = "another account's binary\n"
	if err := os.WriteFile(binary, []byte(original), 0o755); err != nil {
		t.Fatalf("writing %s: %v", binary, err)
	}
	unit, err := service.SystemdUserUnit(binary)
	if err != nil {
		t.Fatalf("building the user unit: %v", err)
	}
	writeServiceDefinition(t, f.userUnitPath(), unit)

	// The fake id reports an account different from the owner the fake stat
	// reports for the binary. A test account cannot create a file another uid
	// owns, so the owner is simulated.
	env := map[string]string{
		"FAKE_UNAME":      "Linux",
		"FAKE_ID_UID":     "1000",
		"FAKE_STAT_OWNER": "0",
	}
	stdout, stderr, code := f.run(env, "--user", "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	mustHaveDefinitionWarning(t, stderr, f.userUnitPath())
	if got := readFile(t, binary); got != original {
		t.Errorf("the binary another account owns was replaced: %q", got)
	}
	if _, err := os.Stat(filepath.Join(f.home, ".local", "bin", "peers")); err != nil {
		t.Errorf("the binary is not in the default directory: %v", err)
	}
}

// TestInstallScriptOwnerCheckFallsBackToBSDStat covers the owner check reading
// an existing binary's owner through the BSD stat form, as on macOS. With the
// GNU form rejected, the definition's directory must be kept and the script
// must not warn.
func TestInstallScriptOwnerCheckFallsBackToBSDStat(t *testing.T) {
	f := newFixture(t)
	dir, binary := f.newServiceDirectory(t, "opt-bin")
	if err := os.WriteFile(binary, []byte("installed binary\n"), 0o755); err != nil {
		t.Fatalf("writing %s: %v", binary, err)
	}
	linkProgramNames(t, dir)
	unit, err := service.SystemdUserUnit(binary)
	if err != nil {
		t.Fatalf("building the user unit: %v", err)
	}
	writeServiceDefinition(t, f.userUnitPath(), unit)

	env := map[string]string{
		"FAKE_UNAME":           "Linux",
		"FAKE_STAT_REJECT_GNU": "1",
		"FAKE_STAT_OWNER":      "1000",
		"FAKE_ID_UID":          "1000",
	}
	stdout, stderr, code := f.run(env, "--user", "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
		t.Errorf("the binary is not in the service's directory: %v", err)
	}
	mustHaveNoDefinitionWarning(t, stderr)
}

// TestInstallScriptFallsBackWhenOwnerCannotBeRead covers a definition whose
// binary exists but whose owner neither stat form can read. The script must
// warn, naming the definition file and the reason, and install into the
// default directory.
func TestInstallScriptFallsBackWhenOwnerCannotBeRead(t *testing.T) {
	f := newFixture(t)
	dir, binary := f.newServiceDirectory(t, "opt-bin")
	if err := os.WriteFile(binary, []byte("installed binary\n"), 0o755); err != nil {
		t.Fatalf("writing %s: %v", binary, err)
	}
	linkProgramNames(t, dir)
	unit, err := service.SystemdUserUnit(binary)
	if err != nil {
		t.Fatalf("building the user unit: %v", err)
	}
	writeServiceDefinition(t, f.userUnitPath(), unit)

	stdout, stderr, code := f.run(map[string]string{
		"FAKE_UNAME":             "Linux",
		"FAKE_STAT_REJECT_OWNER": "1",
	}, "--user", "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	mustHaveDefinitionWarning(t, stderr, f.userUnitPath())
	mustContain(t, "stderr", stderr, "cannot read the owner")
	if _, err := os.Stat(filepath.Join(f.home, ".local", "bin", "peers")); err != nil {
		t.Errorf("the binary is not in the default directory: %v", err)
	}
}

// TestInstallScriptUserDefinitionPointingAtArchive covers a definition that
// runs the archive's own binary. Installing that file onto itself fails, so
// the script must leave the copy out and finish.
func TestInstallScriptUserDefinitionPointingAtArchive(t *testing.T) {
	f := newFixture(t)
	archiveBinary := filepath.Join(f.resolvedArchive(t), "peers")
	unit, err := service.SystemdUserUnit(archiveBinary)
	if err != nil {
		t.Fatalf("building the user unit: %v", err)
	}
	writeServiceDefinition(t, f.userUnitPath(), unit)

	stdout, stderr, code := f.run(map[string]string{
		"FAKE_UNAME":      "Linux",
		"FAKE_STAT_OWNER": "1000",
		"FAKE_ID_UID":     "1000",
	}, "--user", "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0; a definition that runs the archive's own binary is not an error\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(archiveBinary); err != nil {
		t.Errorf("the archive binary is missing after the install: %v", err)
	}
	mustHaveNoDefinitionWarning(t, stderr)
}

// TestInstallScriptReadsRealDarwinPlist runs a user install against the real
// plutil, on a plist written by service.LaunchAgentPlist. Only macOS has
// plutil, so the test skips elsewhere.
func TestInstallScriptReadsRealDarwinPlist(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("the real plutil exists only on macOS")
	}
	f := newFixture(t)
	if err := os.Remove(filepath.Join(f.fakes, "plutil")); err != nil {
		t.Fatalf("removing the fake plutil: %v", err)
	}
	dir, binary := f.newServiceDirectory(t, "opt-bin")
	plist, err := service.LaunchAgentPlist(binary,
		filepath.Join(f.home, "Library", "Logs", "peers", "broker.log"))
	if err != nil {
		t.Fatalf("building the user plist: %v", err)
	}
	writeServiceDefinition(t, f.launchAgentPath(), plist)

	stdout, stderr, code := f.run(nil, "--user", "--no-service", "--no-mcp")
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if _, err := os.Stat(filepath.Join(dir, "peers")); err != nil {
		t.Errorf("the binary is not in the service's directory: %v", err)
	}
	mustHaveNoDefinitionWarning(t, stderr)
}

func TestInstallScriptHasNoNetworkOperations(t *testing.T) {
	data, err := os.ReadFile(installScriptPath)
	if err != nil {
		t.Fatalf("reading %s: %v", installScriptPath, err)
	}
	text := string(data)
	for _, tool := range []string{"curl", "wget"} {
		if strings.Contains(text, tool) {
			t.Errorf("install.sh mentions %q; the installer must not download anything", tool)
		}
	}
	if !strings.HasPrefix(text, "#!/bin/sh\n") {
		t.Errorf("install.sh does not start with a POSIX sh shebang")
	}
	if !strings.Contains(text, "set -eu") {
		t.Errorf("install.sh does not set -eu")
	}
}

const fakePeers = `#!/bin/sh
_program=${0##*/}
printf '%s %s\n' "$_program" "$*" >> "$FAKE_AGENT_LOG"
case $1 in
--version)
	printf '%s\n' "$FAKE_AGENT_VERSION"
	;;
completion)
	# FAKE_PEERS_SIGNAL_SHELL names the shell and, when set,
	# FAKE_PEERS_SIGNAL_PROGRAM the program whose completion sends
	# FAKE_PEERS_SIGNAL to the installer, standing for a Ctrl-C or a kill while
	# the staging file exists.
	if [ "${FAKE_PEERS_SIGNAL_SHELL:-}" = "$2" ] &&
		{ [ -z "${FAKE_PEERS_SIGNAL_PROGRAM:-}" ] || [ "$FAKE_PEERS_SIGNAL_PROGRAM" = "$_program" ]; } &&
		[ -n "${FAKE_PEERS_SIGNAL:-}" ]; then
		kill -s "$FAKE_PEERS_SIGNAL" "$PPID" 2>/dev/null || :
	fi
	_fail=${FAKE_AGENT_COMPLETION_EXIT:-0}
	if [ -n "${FAKE_COMPLETION_FAIL_PROGRAM:-}" ] && [ "$FAKE_COMPLETION_FAIL_PROGRAM" = "$_program" ]; then
		if [ -z "${FAKE_COMPLETION_FAIL_SHELL:-}" ] || [ "$FAKE_COMPLETION_FAIL_SHELL" = "$2" ]; then
			_fail=1
		fi
	fi
	if [ "$_fail" != "0" ]; then
		exit "$_fail"
	fi
	printf '# %s completion\n' "$_program"
	;;
install)
	_exit=${FAKE_AGENT_SERVICE_EXIT:-0}
	if [ -n "${FAKE_LINKS_LOG:-}" ]; then
		_link_dir=${0%/*}
		_link_state=absent
		if [ -L "$_link_dir/peers-broker" ] && [ -L "$_link_dir/peers-relay" ]; then
			_link_state=present
		fi
		printf '%s\n' "$_link_state" >> "$FAKE_LINKS_LOG"
	fi
	if [ "$_exit" = "0" ] || [ "$_exit" = "3" ]; then
		printf 'peers %s Broker service installed (user level, starts at login)\n' "${FAKE_AGENT_VERSION#peers }"
		printf '  binary:     %s\n' "${FAKE_AGENT_BINARY:-/usr/local/bin/peers}"
		printf '  uninstall:  peers uninstall\n'
	fi
	if [ "$_exit" = "3" ]; then
		printf 'The Broker is running degraded; run peers-broker status to see why and how to fix it.\n' >&2
	fi
	if [ "$_exit" != "0" ]; then
		exit "$_exit"
	fi
	;;
internal)
	[ "$#" -eq 2 ] || exit 2
	if [ "$2" = "write-config" ]; then
		if [ "${FAKE_AGENT_CONFIG_EXIT:-0}" != "0" ]; then
			exit "$FAKE_AGENT_CONFIG_EXIT"
		fi
		printf '%s (generated)\n' "${FAKE_AGENT_CONFIG_PATH:-$HOME/.peers/config.yaml}"
	fi
	;;
esac
exit 0
`

const fakePathPeers = `#!/bin/sh
printf '%s\n' "$*" >> "$FAKE_PATH_AGENT_LOG"
exit 0
`

const fakeFish = `#!/bin/sh
exit 0
`

// fakeSystemctl stands for systemctl on PATH in the fixture's default service
// manager; the script only asks whether it exists.
const fakeSystemctl = `#!/bin/sh
exit 0
`

const fakeClaude = `#!/bin/sh
printf '%s\n' "$*" >> "$FAKE_CLAUDE_LOG"
case "$1 $2" in
"mcp get")
	if [ -f "$FAKE_CLAUDE_STATE" ]; then
		cat "$FAKE_CLAUDE_STATE"
		exit 0
	fi
	printf 'No MCP server found with name: peer\n' >&2
	exit 1
	;;
"mcp add")
	{
		printf 'peer:\n'
		printf '  Scope: User config\n'
		printf '  Command: %s\n' "$7"
		printf '  Args: %s\n' "${8} ${9} ${10}"
	} > "$FAKE_CLAUDE_STATE"
	;;
esac
exit 0
`

const fakeStat = `#!/bin/sh
gnu=0
format=
path=
for arg in "$@"; do
	case $arg in
	-c) gnu=1 ;;
	-f) gnu=0 ;;
	-L) ;;
	%u|%a|%Lp) format=$arg ;;
	*) path=$arg ;;
	esac
done
if [ "$gnu" = 1 ] && [ "${FAKE_STAT_REJECT_GNU:-0}" = "1" ]; then
	exit 1
fi
# FAKE_STAT_REJECT_OWNER fails both the GNU and the BSD owner read, so a test
# can reach the fallback for a binary whose owner cannot be read.
if [ "$format" = "%u" ] && [ "${FAKE_STAT_REJECT_OWNER:-0}" = "1" ]; then
	exit 1
fi
# A bare path asks only whether the path exists. FAKE_STAT_PRESENT_PATH makes the
# platform's system service definition answer yes, so the level prompt can take
# its upgrade branch without touching the real system directories.
if [ -z "$format" ] && [ -n "${FAKE_STAT_PRESENT_PATH:-}" ] && [ "$path" = "$FAKE_STAT_PRESENT_PATH" ]; then
	exit 0
fi
owner=${FAKE_STAT_OWNER:-0}
mode=${FAKE_STAT_MODE:-755}
if [ -n "${FAKE_STAT_UNSAFE_PATH:-}" ] && [ "$path" = "$FAKE_STAT_UNSAFE_PATH" ]; then
	owner=${FAKE_STAT_UNSAFE_OWNER:-$owner}
	mode=${FAKE_STAT_UNSAFE_MODE:-$mode}
fi
case $format in
%u) printf '%s\n' "$owner" ;;
%a|%Lp) printf '%s\n' "$mode" ;;
*) exit 1 ;;
esac
`

// fakePlutil prints the first ProgramArguments item of a launchd plist. It
// accepts only the invocation the installer makes, -extract
// ProgramArguments.0 raw -o - <file>, and exits non-zero for any other, so a
// wrong call fails here instead of only on a macOS host with the real plutil.
// FAKE_PLUTIL_EXIT stands for a plist the property list tool cannot read.
const fakePlutil = `#!/bin/sh
if [ "${FAKE_PLUTIL_EXIT:-0}" != "0" ]; then
	printf 'ProgramArguments: no such key\n' >&2
	exit "$FAKE_PLUTIL_EXIT"
fi
if [ "$#" -ne 6 ] || [ "$1" != "-extract" ] || [ "$2" != "ProgramArguments.0" ] || [ "$3" != "raw" ] || [ "$4" != "-o" ] || [ "$5" != "-" ]; then
	printf 'plutil: unexpected arguments: %s\n' "$*" >&2
	exit 2
fi
file=$6
awk '
/<key>ProgramArguments<\/key>/ { found=1; next }
found && /<string>/ {
	line=$0
	sub(/^.*<string>/, "", line)
	sub(/<\/string>.*$/, "", line)
	print line
	exit
}
' "$file"
`

const fakeID = `#!/bin/sh
case $1 in
-u)
	if [ -n "${2:-}" ]; then
		if [ -n "${FAKE_ID_UID_FOR_NAME:-}" ]; then
			printf '%s\n' "$FAKE_ID_UID_FOR_NAME"
		else
			# A named lookup is the account that ran sudo. It gets its own
			# non-zero id so a root-owned directory is never mistaken for one
			# that account owns.
			printf '1000\n'
		fi
	else
		# The caller's uid decides the install level. A test that sets none
		# gets a fixed non-root uid, so the fixture never reads the real id and
		# never reaches the system level whatever account runs the tests.
		printf '%s\n' "${FAKE_ID_UID:-1000}"
	fi
	;;
-un)
	printf '%s\n' "${FAKE_ID_UN-tester}"
	;;
-Gn|-nG)
	printf '%s\n' "${FAKE_ID_GROUPS-tester}"
	;;
*)
	exec @REAL_ID@ "$@"
	;;
esac
`

const fakeUname = `#!/bin/sh
if [ -n "${FAKE_UNAME:-}" ]; then
	printf '%s\n' "$FAKE_UNAME"
	exit 0
fi
exec @REAL_UNAME@ "$@"
`

const fakeXattr = `#!/bin/sh
printf 'xattr %s\n' "$*" >> "$FAKE_ORDER_LOG"
printf '%s\n' "$*" >> "$FAKE_XATTR_LOG"
exit "${FAKE_XATTR_EXIT:-0}"
`

const fakeSudo = `#!/bin/sh
printf 'sudo %s\n' "$*" >> "$FAKE_SUDO_LOG"
if [ "$1" = "-n" ] && [ "$2" = "-v" ]; then
	exit "${FAKE_SUDO_VERIFY_EXIT:-0}"
fi
if [ "${FAKE_SUDO_EXIT:-0}" != "0" ]; then
	exit "$FAKE_SUDO_EXIT"
fi
# Drop the options the installer passes, then run the command. A login shell
# command (-lc) is run with sh -c so the test keeps its own PATH; the positional
# arguments still reach the command the same way. A plain sudo call is the
# system re-exec: it runs the rest of the installation as root, so the
# fake id reports uid 0 and SUDO_USER names the invoking account.
privileged=1
dropped=
while [ "$#" -gt 0 ]; do
	case $1 in
	-u) privileged=0; dropped=$2; shift 2 ;;
	-H) shift ;;
	*) break ;;
	esac
done
if [ "$2" = "-lc" ]; then
	shift 2
	exec sh -c "$@"
fi
if [ -n "$dropped" ]; then
	FAKE_SUDO_DROPPED=$dropped
	export FAKE_SUDO_DROPPED
fi
if [ "$privileged" = 1 ]; then
	FAKE_ID_UID=0
	SUDO_USER=${FAKE_SUDO_USER:-alice}
	export FAKE_ID_UID SUDO_USER
fi
exec "$@"
`

const fakeUsermod = `#!/bin/sh
printf 'usermod %s\n' "$*" >> "$FAKE_GROUP_LOG"
exit "${FAKE_GROUP_EXIT:-0}"
`

const fakeDseditgroup = `#!/bin/sh
printf 'dseditgroup %s\n' "$*" >> "$FAKE_GROUP_LOG"
exit "${FAKE_GROUP_EXIT:-0}"
`

const fakeInstall = `#!/bin/sh
printf 'install %s\n' "$*" >> "$FAKE_ORDER_LOG"
if [ -n "${FAKE_INSTALL_CONFINE:-}" ]; then
	for arg in "$@"; do dst=$arg; done
	case $dst in
	"$FAKE_INSTALL_CONFINE"/*) ;;
	*)
		printf 'refused install %s\n' "$*" >> "${FAKE_INSTALL_LOG:-/dev/null}"
		exit 1
		;;
	esac
fi
case ${FAKE_INSTALL_COPY:-0} in
1)
	printf '%s\n' "$*" >> "$FAKE_INSTALL_LOG"
	src=
	dst=
	for arg in "$@"; do
		src=$dst
		dst=$arg
	done
	target=$dst
	if [ -d "$dst" ]; then
		target=$dst/${src##*/}
	fi
	if [ -n "${FAKE_INSTALL_DIR_OK:-}" ] && [ -d "$target" ] && [ ! -L "$target" ]; then
		# The install of macOS up to 15.3 reports a directory at the destination
		# on its own stderr and still exits 0.
		printf 'install: %s is a directory\n' "$target" >&2
		exit 0
	fi
	# The install of Apple file_cmds 400 and 430 follows only a dangling
	# symbolic link at the destination and unlinks a link to an existing file.
	# This fake follows every destination link on purpose, a weaker install
	# than any real one, so a destination the fake writes through would be
	# caught here even when the real install leaves it alone.
	if [ -L "$target" ]; then
		link=$(readlink "$target") || exit 1
		case $link in
		/*) target=$link ;;
		*) target=$(dirname "$target")/$link ;;
		esac
		cp "$src" "$target"
		exit $?
	fi
	cp "$src" "$dst"
	exit $?
	;;
fail)
	exit 1
	;;
esac
exec @REAL_INSTALL@ "$@"
`

// fakeMktemp logs every call with the account it would run as. In the
// temporary-file-race test, FAKE_MKTEMP_SYMLINK names a victim and a template
// ending in .peers-XXXXXX is created and then replaced with a link to it,
// standing for another process of the account swapping the file after mktemp.
const fakeMktemp = `#!/bin/sh
printf 'mktemp as=%s %s\n' "${FAKE_SUDO_DROPPED:-root}" "$*" >> "${FAKE_WRITE_LOG:-/dev/null}"
if [ -n "${FAKE_MKTEMP_SYMLINK:-}" ] && [ -n "${FAKE_MKTEMP_SYMLINK_DIR:-}" ]; then
	case $1 in
	"$FAKE_MKTEMP_SYMLINK_DIR"/.peers-XXXXXX)
		created=$(@REAL_MKTEMP@ "$@") || exit $?
		rm -f "$created"
		ln -s "$FAKE_MKTEMP_SYMLINK" "$created" || exit 1
		printf '%s\n' "$created"
		exit 0
		;;
	esac
fi
# FAKE_MKTEMP_SWAP_DIR reproduces the ancestor swap: right before the template
# under that directory is filled in, the directory is replaced by a link to
# FAKE_MKTEMP_SWAP_TARGET. FAKE_MKTEMP_REFUSE_DROPPED makes the call fail for
# the account the installer dropped to, standing for that account's inability
# to create a file in the root-owned directory the link points at.
if [ -n "${FAKE_MKTEMP_SWAP_DIR:-}" ] && [ "$1" = "$FAKE_MKTEMP_SWAP_DIR/.peers-XXXXXX" ]; then
	if [ ! -L "$FAKE_MKTEMP_SWAP_DIR" ]; then
		rmdir "$FAKE_MKTEMP_SWAP_DIR" || exit 1
		ln -s "$FAKE_MKTEMP_SWAP_TARGET" "$FAKE_MKTEMP_SWAP_DIR" || exit 1
	fi
	if [ -n "${FAKE_MKTEMP_REFUSE_DROPPED:-}" ] && [ -n "${FAKE_SUDO_DROPPED:-}" ]; then
		exit 1
	fi
fi
# FAKE_MKTEMP_STAGE_DIR sends the installer's /tmp staging template into a
# directory the test can inspect, so the cleanup can be checked without
# touching the real /tmp.
if [ -n "${FAKE_MKTEMP_STAGE_DIR:-}" ] && [ "$1" = "/tmp/peers-completion-XXXXXX" ]; then
	set -- "$FAKE_MKTEMP_STAGE_DIR/peers-completion-XXXXXX"
	stage=1
fi
# FAKE_STAGE_PATH_LOG records the staging file mktemp created, so a later fake
# command can recreate a file at that path and the test can check whether the
# exit trap removes it again.
if [ -n "${FAKE_STAGE_PATH_LOG:-}" ] && [ "${stage:-0}" = 1 ]; then
	created=$(@REAL_MKTEMP@ "$@") || exit $?
	printf '%s\n' "$created" >> "$FAKE_STAGE_PATH_LOG"
	printf '%s\n' "$created"
	exit 0
fi
exec @REAL_MKTEMP@ "$@"
`

// fakeChmod and fakeMv log the call with the account they would run as.
// FAKE_CHMOD_RESTORE_STAGE makes the chmod of the completion's temporary file,
// which runs after the install removed its staging file, recreate a file at the
// recorded staging path. It stands for a process that writes there between the
// removal and the exit; the exit trap must not remove that file.
const fakeChmod = `#!/bin/sh
printf 'chmod as=%s %s\n' "${FAKE_SUDO_DROPPED:-root}" "$*" >> "${FAKE_WRITE_LOG:-/dev/null}"
if [ -n "${FAKE_CHMOD_RESTORE_STAGE:-}" ] && [ -n "${FAKE_STAGE_PATH_LOG:-}" ]; then
	case $2 in
	*/.peers-*)
		stage=$(sed -n '1p' "$FAKE_STAGE_PATH_LOG")
		if [ -n "$stage" ] && [ ! -e "$stage" ]; then
			printf 'recreated after the install removed the staging file\n' > "$stage" || exit 1
		fi
		;;
	esac
fi
exec @REAL_CHMOD@ "$@"
`

const fakeMv = `#!/bin/sh
printf 'mv as=%s %s\n' "${FAKE_SUDO_DROPPED:-root}" "$*" >> "${FAKE_WRITE_LOG:-/dev/null}"
exec @REAL_MV@ "$@"
`

// fakeCp logs the call with the account it would run as. When the destination
// is a symbolic link and the call runs as the dropped account, it fails the way
// that account's open of a file it cannot write does, so a test can show that
// root no longer writes through the link.
const fakeCp = `#!/bin/sh
printf 'cp as=%s %s\n' "${FAKE_SUDO_DROPPED:-root}" "$*" >> "${FAKE_WRITE_LOG:-/dev/null}"
if [ -n "${FAKE_CP_REFUSE_SYMLINK:-}" ] && [ -n "${FAKE_SUDO_DROPPED:-}" ]; then
	for arg in "$@"; do
		dest=$arg
	done
	if [ -L "$dest" ]; then
		exit 1
	fi
fi
exec @REAL_CP@ "$@"
`

// fakeMkdir logs the call with the account it would run as. FAKE_MKDIR_SWAP_DIR
// reproduces the ancestor swap: right before the directory below it is created,
// that directory is replaced by a link to FAKE_MKDIR_SWAP_TARGET, standing for
// the account that owns a higher ancestor swapping the checked parent after the
// check. FAKE_MKDIR_REFUSE_DROPPED makes the call fail for the account the
// installer dropped to, which cannot create a directory in the root-owned target
// the link points at.
const fakeMkdir = `#!/bin/sh
printf 'mkdir as=%s %s\n' "${FAKE_SUDO_DROPPED:-root}" "$*" >> "${FAKE_WRITE_LOG:-/dev/null}"
for arg in "$@"; do
	dest=$arg
done
if [ -n "${FAKE_MKDIR_SWAP_DIR:-}" ] && [ "$dest" = "$FAKE_MKDIR_SWAP_DIR/site-functions" ]; then
	if [ ! -L "$FAKE_MKDIR_SWAP_DIR" ]; then
		rmdir "$FAKE_MKDIR_SWAP_DIR" || exit 1
		ln -s "$FAKE_MKDIR_SWAP_TARGET" "$FAKE_MKDIR_SWAP_DIR" || exit 1
	fi
	if [ -n "${FAKE_MKDIR_REFUSE_DROPPED:-}" ] && [ -n "${FAKE_SUDO_DROPPED:-}" ]; then
		exit 1
	fi
fi
exec @REAL_MKDIR@ "$@"
`

// fakeLn fails the call whose destination has the name FAKE_LN_FAIL_NAME,
// standing for a file system that refuses one of the two links after the other
// was already replaced.
const fakeLn = `#!/bin/sh
for arg in "$@"; do dest=$arg; done
if [ -n "${FAKE_LN_FAIL_NAME:-}" ] && [ "${dest##*/}" = "$FAKE_LN_FAIL_NAME" ]; then
	exit 1
fi
exec @REAL_LN@ "$@"
`

// writeExecutable writes a file with the executable bit set.
func writeExecutable(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

// writeRegistered writes the output claude mcp get returns for a registered
// peer server whose command is the given path and whose arguments are mcp.
func writeRegistered(t *testing.T, path, command string) {
	t.Helper()
	writeRegisteredWithArgs(t, path, command, "mcp")
}

// writeRegisteredWithArgs writes the output claude mcp get returns for a
// registered peer server whose command is the given path and whose arguments
// are args.
func writeRegisteredWithArgs(t *testing.T, path, command, args string) {
	t.Helper()
	content := "peer:\n  Scope: User config\n  Command: " + command + "\n  Args: " + args + "\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

// mustLookPath resolves a real command before the fake bin directory is on
// PATH, so a fake can delegate to it.
func mustLookPath(t *testing.T, name string) string {
	t.Helper()
	path, err := exec.LookPath(name)
	if err != nil {
		t.Fatalf("looking up %s: %v", name, err)
	}
	return path
}

// shellQuote returns a single-quoted shell word.
func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

// readLines returns the non-empty lines of a file, or nil when it does not
// exist.
func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var lines []string
	for _, line := range strings.Split(string(data), "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// readFile returns the contents of a file the test expects the script to write.
func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}

// indexOf returns the position of the first line that starts with prefix, or
// -1 when there is none.
func indexOf(lines []string, prefix string) int {
	for i, line := range lines {
		if strings.HasPrefix(line, prefix) {
			return i
		}
	}
	return -1
}

// countLines counts the lines that start with prefix.
func countLines(lines []string, prefix string) int {
	count := 0
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			count++
		}
	}
	return count
}

// linesContaining returns the non-empty lines of s that contain want.
func linesContaining(s, want string) []string {
	var lines []string
	for _, line := range strings.Split(s, "\n") {
		if line != "" && strings.Contains(line, want) {
			lines = append(lines, line)
		}
	}
	return lines
}

func mustContain(t *testing.T, what, got, want string) {
	t.Helper()
	if !strings.Contains(got, want) {
		t.Errorf("%s = %q, want it to contain %q", what, got, want)
	}
}

func mustNotContain(t *testing.T, what, got, want string) {
	t.Helper()
	if strings.Contains(got, want) {
		t.Errorf("%s = %q, want it not to contain %q", what, got, want)
	}
}
