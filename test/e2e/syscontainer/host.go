//go:build e2e

package syscontainer

import (
	"bytes"
	"errors"
	"fmt"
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

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	peersBinary      = "/usr/local/bin/peers"
	systemConfigPath = "/etc/peers/config.yaml"
	systemRelaysPath = "/etc/peers/relays.yaml"
	systemSocketPath = "/run/peers/broker.sock"
	// accountPath is the fixed PATH of every account process.
	accountPath = "/usr/bin:/bin:/usr/sbin:/sbin"
	// procStopBound is how long a Broker process gets to exit after SIGTERM,
	// and again after SIGKILL; a Broker stops in well under a second, and the
	// bound leaves room for a loaded container's scheduler.
	procStopBound = 5 * time.Second
)

// Proc is one Broker process started by a test.
type Proc struct {
	// Cmd is the running process.
	Cmd *exec.Cmd
	// PID is the process's pid.
	PID int
	// Stdout collects the process's standard output.
	Stdout *bytes.Buffer
	// Stderr collects the process's standard error.
	Stderr *bytes.Buffer

	exited  chan struct{}
	waitErr error
}

// Result is the outcome of one process run to completion.
type Result struct {
	// Stdout is the process's standard output.
	Stdout string
	// Stderr is the process's standard error.
	Stderr string
	// ExitCode is the process's exit status.
	ExitCode int
}

// ProcInfo is one process found by Pids.
type ProcInfo struct {
	// PID is the process id.
	PID int
	// PPID is the parent process id.
	PPID int
	// UID is the process's owner uid.
	UID uint32
	// Args is the process's argv, as /proc/<pid>/cmdline reports it.
	Args []string
}

// PeersBinary returns the path of the peers build the session helpers start.
func PeersBinary() string { return peersBinary }

// StartSystemBroker writes configYAML to the system configuration file when it
// is non-empty, runs "peers-broker run" as root, and waits for
// /run/peers/broker.sock. The process is terminated when the test ends.
func StartSystemBroker(t *testing.T, configYAML string) *Proc {
	t.Helper()
	return StartSystemBrokerEnv(t, configYAML, nil)
}

// StartSystemBrokerEnv is StartSystemBroker with extra environment entries,
// such as the variables a shell inherits from the process that opened it.
func StartSystemBrokerEnv(t *testing.T, configYAML string, env []string) *Proc {
	t.Helper()
	if !InContainer() {
		t.Fatalf("syscontainer: StartSystemBrokerEnv runs inside the container")
	}
	if configYAML != "" {
		writeSystemConfig(t, configYAML)
	}
	// REQ-broker-config-118: "peers-broker run" runs the system Broker as root.
	cmd := CommandProgram("root", env, peersBinary, progname.Broker, "run")
	return startAndWait(t, cmd, systemSocketPath, "the system Broker")
}

// StartUserBroker runs "peers-broker run <args>" as account and waits
// for that account's user socket. The process is terminated when the
// test ends.
func StartUserBroker(t *testing.T, account string, args ...string) *Proc {
	t.Helper()
	return StartUserBrokerPath(t, peersBinary, account, nil, args...)
}

// StartUserBrokerPath is StartUserBroker with an explicit executable and
// environment.
func StartUserBrokerPath(t *testing.T, exe, account string, env []string, args ...string) *Proc {
	t.Helper()
	if !InContainer() {
		t.Fatalf("syscontainer: StartUserBrokerPath runs inside the container")
	}
	socket := UserSocketPath(t, account)
	// A Broker refuses to start while another instance of the account holds
	// the account lock, and a killed instance releases it only when its
	// process exits. A start right after a kill is therefore a race the
	// product wins by refusing; wait for the lock to be released instead.
	waitAccountLockFree(t, account)
	cmd := CommandProgram(account, env, exe, progname.Broker, append([]string{"run"}, args...)...)
	return startAndWait(t, cmd, socket, "the "+account+" user Broker")
}

// waitAccountLockFree waits until no process holds the account lock of
// account, and fails the test when one still does after procStopBound, the
// bound the harness gives a Broker to exit.
func waitAccountLockFree(t *testing.T, account string) {
	t.Helper()
	paths := accountLockPaths(AccountUID(t, account))
	harness.Eventually(t, procStopBound, "the "+account+" account lock to be released", func() (bool, string) {
		if held := heldAccountLock(paths); held != "" {
			return false, held + " is held by another process"
		}
		return true, ""
	})
}

// UserSocketPath returns the local socket path a user Broker of account
// binds.
func UserSocketPath(t *testing.T, account string) string {
	t.Helper()
	uid := AccountUID(t, account)
	return filepath.Join(fmt.Sprintf("/tmp/peers-%d", uid), "broker.sock")
}

// socketProbe is what startAndWait can observe about a socket path. answerPID
// names the process that answers on a connection to it, and is the only fact
// readiness goes by: a killed Broker leaves its socket file behind, and on a
// filesystem with whole-second times the restarted Broker's socket can reuse
// its device, inode and time, so the file does not say which Broker answers.
type socketProbe struct {
	answerPID func(conn net.Conn) int
}

func startAndWait(t *testing.T, cmd *exec.Cmd, socket, what string) *Proc {
	t.Helper()
	return startAndWaitWith(t, cmd, socket, what, socketProbe{answerPID: socketAnswerPID})
}

func startAndWaitWith(t *testing.T, cmd *exec.Cmd, socket, what string, probe socketProbe) *Proc {
	t.Helper()
	stdout := new(bytes.Buffer)
	stderr := new(bytes.Buffer)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("syscontainer: starting %s: %v", what, err)
	}

	p := &Proc{
		Cmd:    cmd,
		PID:    cmd.Process.Pid,
		Stdout: stdout,
		Stderr: stderr,
		exited: make(chan struct{}),
	}
	go func() {
		p.waitErr = cmd.Wait()
		close(p.exited)
	}()
	t.Cleanup(func() { p.stop(t) })

	WaitFor(t, what+" socket "+socket, func() bool {
		select {
		case <-p.exited:
			t.Fatalf("syscontainer: %s exited before creating %s: %v\n%s",
				what, socket, p.waitErr, strings.TrimSpace(stderr.String()))
		default:
		}
		conn, err := net.Dial("unix", socket)
		if err != nil {
			return false
		}
		answered := probe.answerPID(conn)
		_ = conn.Close()
		// A platform that cannot report the answering pid falls back to the
		// connection itself. The socket file is never consulted: a restarted
		// Broker can replace it with one of the same device, inode and time.
		return answered == 0 || answered == p.PID
	})

	return p
}

func (p *Proc) stop(t *testing.T) {
	t.Helper()
	select {
	case <-p.exited:
		return
	default:
	}
	if err := p.Cmd.Process.Signal(syscall.SIGTERM); err != nil {
		_ = p.Cmd.Process.Kill()
	}
	select {
	case <-p.exited:
		return
	case <-time.After(procStopBound):
	}
	_ = p.Cmd.Process.Kill()
	select {
	case <-p.exited:
	case <-time.After(procStopBound):
		t.Logf("syscontainer: process %d did not exit after SIGKILL", p.PID)
	}
}

// Stop terminates the process and waits for it to exit. It is idempotent.
func (p *Proc) Stop(t *testing.T) {
	t.Helper()
	p.stop(t)
}

// AccountUID returns the uid of account from the account database.
func AccountUID(t *testing.T, account string) uint32 {
	t.Helper()
	_, uid, _ := accountIDs(t, account)
	return uid
}

// AccountHome returns account's home directory from the account database,
// reaching NSS for an extrausers account the cgo-free os/user cannot see.
func AccountHome(t *testing.T, account string) string {
	t.Helper()
	u, _, _ := accountIDs(t, account)
	return u.HomeDir
}

func accountIDs(t *testing.T, account string) (*user.User, uint32, uint32) {
	t.Helper()
	u, uid, gid, err := systemAccount(account)
	if err != nil {
		t.Fatalf("syscontainer: looking up account %q: %v", account, err)
	}
	return u, uid, gid
}

// SudoEnv returns the environment entries sudo under the image's sudoers drop-in
// gives a root command that account started: SUDO_USER, SUDO_UID, SUDO_GID and
// the image's secure_path. Callers pass them to Command("root", …) or a helper
// built on it and append only variables the image's env_keep lists or that the
// command line itself sets. An account it cannot resolve fails t.
func SudoEnv(t *testing.T, account string) []string {
	t.Helper()
	u, uid, gid := accountIDs(t, account)
	return []string{
		"SUDO_USER=" + u.Username,
		"SUDO_UID=" + strconv.FormatUint(uint64(uid), 10),
		"SUDO_GID=" + strconv.FormatUint(uint64(gid), 10),
		"PATH=" + sudoSecurePath,
	}
}

// RunAs runs the release peers binary as account ("root" is allowed) and
// returns its output and exit code.
func RunAs(t *testing.T, account string, env []string, args ...string) Result {
	t.Helper()
	if len(args) == 0 {
		t.Fatalf("syscontainer: RunAs needs a command")
	}
	return runCommand(t, account, env, peersBinary, args...)
}

// RunAsProgram is RunAs with the peers binary's argv[0] set to prog, so it runs
// that program's command tree without a link.
func RunAsProgram(t *testing.T, account string, env []string, prog string, args ...string) Result {
	t.Helper()
	return runCommandProgram(t, account, env, peersBinary, prog, args...)
}

// runCommand runs name as account and returns its output and exit code. A
// process that cannot be started fails the test; a non-zero exit is returned.
func runCommand(t *testing.T, account string, env []string, name string, args ...string) Result {
	t.Helper()
	return runCommandProgram(t, account, env, name, "", args...)
}

// runCommandProgram runs name as account with argv[0] set to prog when prog is
// not empty.
func runCommandProgram(t *testing.T, account string, env []string, name, prog string, args ...string) Result {
	t.Helper()
	cmd := Command(account, env, name, args...)
	if prog != "" {
		cmd.Args[0] = prog
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()

	result := Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return result
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("syscontainer: running %s as %s: %v", name, account, err)
	}
	result.ExitCode = exitErr.ExitCode()
	return result
}

// Command builds a command that runs as account with the account's home as
// working directory. The environment starts empty: HOME, USER and LOGNAME come
// from the account, PATH is the fixed accountPath, and env entries follow and
// override those defaults; under coverage a directory of this process's own
// beneath the coverage root is added as GOCOVERDIR unless env already names
// one. The credential is set from the
// account database and left alone when the target account is the current one,
// because changing the group list then fails.
//
// Inside a container, asking for an account other than the process's own while
// the process is not root fails with a message that names AsRoot: a run the
// test means to perform as another account must be marked AsRoot("REQ-...") on
// the host instead of switching accounts from an ordinary run.
func Command(account string, env []string, name string, args ...string) *exec.Cmd {
	u, uid, gid := lookupAccount(account)
	cmd := exec.Command(name, args...)
	cmd.Dir = u.HomeDir
	cmd.Env = append([]string{
		"HOME=" + u.HomeDir,
		"USER=" + u.Username,
		"LOGNAME=" + u.Username,
		"PATH=" + accountPath,
	}, env...)
	if coverDir := harness.CoverageDir(); coverDir != "" && !hasEnv(env, "GOCOVERDIR") {
		// Give this process a directory of its own beneath the coverage root:
		// Go names a counter file after the meta-data hash, the pid and the
		// nanosecond, and a container reuses pids, so two runs that share the
		// directory can interleave into a corrupt counter file. The harness
		// pre-created the directories on the host, so this claims one rather
		// than create one a container account would own. coverreport recurses
		// into the directories beneath an input, so they merge. A failure fails
		// the run rather than fall back to the shared root.
		sub, err := node.ProcessCoverDir(coverDir)
		if err != nil {
			panic(fmt.Sprintf("syscontainer: claiming a per-process coverage directory beneath %q: %v", coverDir, err))
		}
		cmd.Env = append(cmd.Env, "GOCOVERDIR="+sub)
	}
	if euid := os.Geteuid(); uint32(euid) != uid {
		if euid != 0 {
			panic(fmt.Sprintf("syscontainer: running a process as %q from uid %d needs the run marked AsRoot(\"REQ-...\"); the test must declare the requirement its root run exercises", account, euid))
		}
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Credential: &syscall.Credential{
				Uid:    uid,
				Gid:    gid,
				Groups: accountGroups(u),
			},
		}
	}
	return cmd
}

// CommandProgram is Command with the binary's argv[0] set to prog, so the
// binary at name runs that program's command tree without a link.
func CommandProgram(account string, env []string, name, prog string, args ...string) *exec.Cmd {
	cmd := Command(account, env, name, args...)
	cmd.Args[0] = prog
	return cmd
}

func hasEnv(env []string, name string) bool {
	prefix := name + "="
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			return true
		}
	}
	return false
}

// lookupAccount is Command's account lookup; Command has no *testing.T, so a
// missing account panics.
func lookupAccount(account string) (*user.User, uint32, uint32) {
	u, uid, gid, err := systemAccount(account)
	if err != nil {
		panic(fmt.Sprintf("syscontainer: looking up account %q: %v", account, err))
	}
	return u, uid, gid
}

func accountGroups(u *user.User) []uint32 {
	ids, err := u.GroupIds()
	if err != nil {
		ids = getentGroupIDs(u.Username)
	}
	groups := make([]uint32, 0, len(ids))
	for _, id := range ids {
		n, err := strconv.ParseUint(id, 10, 32)
		if err != nil {
			continue
		}
		groups = append(groups, uint32(n))
	}
	return groups
}

func getentGroupIDs(name string) []string {
	out, err := exec.Command("getent", "initgroups", name).Output()
	if err != nil {
		return nil
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 || fields[0] != name {
		return nil
	}
	return fields[1:]
}

func writeSystemConfig(t *testing.T, configYAML string) {
	t.Helper()
	writeSystemFile(t, systemConfigPath, configYAML)
}

// WriteSystemRelays writes yaml to the system relays file, /etc/peers/relays.yaml,
// owned by root with mode 0600, as the system Broker's relay entries.
func WriteSystemRelays(t *testing.T, yaml string) {
	t.Helper()
	if !InContainer() {
		t.Fatalf("syscontainer: WriteSystemRelays runs inside the container")
	}
	writeSystemFile(t, systemRelaysPath, yaml)
}

// writeSystemFile writes yaml to path in /etc/peers, owned by root with mode
// 0600.
func writeSystemFile(t *testing.T, path, yaml string) {
	t.Helper()
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("syscontainer: creating %s: %v", dir, err)
	}
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatalf("syscontainer: writing %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("syscontainer: chmod %s: %v", path, err)
	}
	if err := os.Chown(path, 0, 0); err != nil {
		t.Fatalf("syscontainer: chown %s: %v", path, err)
	}
}

// Pids returns the processes whose command line contains every word. The scan
// is node.ListProcs, so this package does not read /proc itself.
func Pids(words ...string) []ProcInfo {
	procs, err := node.ListProcs(func(p node.Proc) bool {
		cmdline := strings.Join(p.Args, " ")
		for _, word := range words {
			if !strings.Contains(cmdline, word) {
				return false
			}
		}
		return true
	})
	if err != nil {
		return nil
	}
	out := make([]ProcInfo, 0, len(procs))
	for _, p := range procs {
		uid := uint32(0)
		if p.UID >= 0 {
			uid = uint32(p.UID)
		}
		out = append(out, ProcInfo{PID: p.PID, PPID: p.PPID, UID: uid, Args: p.Args})
	}
	return out
}
