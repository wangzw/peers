//go:build e2e

package e2e

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	req088Topic        = "req088-session-registry"
	req088SystemConfig = "/etc/peers/config.yaml"
	req088UserConfig   = "/home/peer/.peers/config.yaml"

	// req088SystemAlias and req088UserAlias are applied by the configuration
	// reload the positive control creates, so a session's address changing to
	// it proves the reload reached the Broker.
	req088SystemAlias = "req088sys"
	req088UserAlias   = "req088user"

	// req088StopBound covers a Broker exit under a full-file trace and the
	// strace process that follows it.
	req088StopBound = 20 * time.Second
	// req088StartBound covers a Broker start under strace, including the Go
	// runtime's first file reads.
	req088StartBound = 30 * time.Second
)

// TestREQAgentMessaging088_BrokerReadsNoSessionRegistry traces every file the
// Broker process opens while sessions of the e2e harness register, are renamed,
// turn busy and idle and end. The trace must hold no path under a session's
// registry, and the configuration file the Broker opens on a reload in the same
// run must appear in it.
func TestREQAgentMessaging088_BrokerReadsNoSessionRegistry(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	t.Run("system broker", req088SystemBroker)
}

// TestREQAgentMessaging088_UserBrokerReadsNoSessionRegistry runs the same trace
// on a user Broker with two sessions of its own account, as that account.
func TestREQAgentMessaging088_UserBrokerReadsNoSessionRegistry(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain)
		return
	}
	req088UserBroker(t)
}

// req088SystemBroker runs the scenario on a system Broker serving two accounts.
func req088SystemBroker(t *testing.T) {
	if err := os.MkdirAll(filepath.Dir(req088SystemConfig), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(req088SystemConfig), err)
	}
	broker := req088StartTracedBroker(t, "root", []string{"service", "run"}, e2eSystemSocketPath)
	t.Cleanup(func() {
		// A stale system socket would win the user Broker's selection below.
		_ = os.RemoveAll(filepath.Dir(e2eSystemSocketPath))
	})

	peer := syscontainer.NewSession(t, "peer", "req088-peer")
	other := syscontainer.NewSession(t, "other", "req088-other")
	req088Exercise(t, peer, other, "req088-peer", "req088-other", "req088-renamed")

	req088EndSession(t, other)
	req088WaitGone(t, peer, "req088-renamed")

	req088ReloadConfig(t, peer, req088SystemAlias, func() {
		req088WriteRootConfig(t, req088SystemConfig, "broker:\n  alias: "+req088SystemAlias+"\n")
	})

	req088EndSession(t, peer)
	req088WaitMCPGone(t)
	broker.stop(t)

	req088AssertConfigOpen(t, broker.tracePath, req088SystemConfig)
	req088AssertNoRegistryOpen(t, broker.tracePath, peer.Fake.ConfigDir(), other.Fake.ConfigDir())
}

// req088UserBroker runs the scenario on a user Broker with two sessions of its
// own account.
func req088UserBroker(t *testing.T) {
	// The configuration directory must exist when the Broker starts so its
	// watcher is installed, but the file itself must not, so the reload the
	// positive control triggers is the first successful open of it.
	writeAccountFile(t, "peer", req088UserConfig, "broker:\n  alias: "+req088UserAlias+"\n")
	if err := os.Remove(req088UserConfig); err != nil {
		t.Fatalf("removing %s before the Broker starts: %v", req088UserConfig, err)
	}

	broker := req088StartTracedBroker(t, "peer", []string{"service", "run"}, syscontainer.UserSocketPath(t, "peer"))

	first := syscontainer.NewSession(t, "peer", "req088-u1")
	second := syscontainer.NewSession(t, "peer", "req088-u2")
	req088Exercise(t, first, second, "req088-u1", "req088-u2", "req088-u2-renamed")

	req088EndSession(t, second)
	req088WaitGone(t, first, "req088-u2-renamed")

	req088ReloadConfig(t, first, req088UserAlias, func() {
		writeAccountFile(t, "peer", req088UserConfig, "broker:\n  alias: "+req088UserAlias+"\n")
	})

	req088EndSession(t, first)
	req088WaitMCPGone(t)
	broker.stop(t)

	req088AssertConfigOpen(t, broker.tracePath, req088UserConfig)
	req088AssertNoRegistryOpen(t, broker.tracePath, first.Fake.ConfigDir(), second.Fake.ConfigDir())
}

// req088Exercise drives one subject session through a rename and a status
// change, observed from the other session.
func req088Exercise(t *testing.T, observer, subject *syscontainer.Session, observerName, subjectName, renamed string) {
	t.Helper()
	e2eSysWaitRegistered(t, observer)
	e2eSysWaitRegistered(t, subject)
	e2eSysJoinTopic(t, observer, req088Topic)
	e2eSysJoinTopic(t, subject, req088Topic)

	req088WaitSelfName(t, observer, observerName)
	req088WaitListed(t, observer, subjectName)

	subject.Fake.Rename(renamed)
	req088WaitListed(t, observer, renamed)

	subject.Fake.SetBusy(true)
	req088WaitStatus(t, observer, renamed, "busy")
	subject.Fake.SetBusy(false)
	req088WaitStatus(t, observer, renamed, "idle")
}

func req088EndSession(t *testing.T, session *syscontainer.Session) {
	t.Helper()
	closeSession(t, session)
}

func req088WaitSelfName(t *testing.T, session *syscontainer.Session, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session "+session.Account+" reports itself as "+name, func(deadline time.Time) (bool, string) {
		out, state := e2eSysListAgentsPoll(t, deadline, session, nil)
		if state != "" {
			return false, state
		}
		got, _ := req088SplitAddress(out.Self)
		if got != name {
			return false, "self_address is " + out.Self
		}
		return true, ""
	})
}

func req088WaitListed(t *testing.T, observer *syscontainer.Session, name string) {
	t.Helper()
	req088WaitAgent(t, observer, name, "", "listed")
}

func req088WaitStatus(t *testing.T, observer *syscontainer.Session, name, status string) {
	t.Helper()
	req088WaitAgent(t, observer, name, status, "reported as "+status)
}

func req088WaitAgent(t *testing.T, observer *syscontainer.Session, name, status, what string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the agent "+name+" is "+what, func(deadline time.Time) (bool, string) {
		out, state := e2eSysListAgentsPoll(t, deadline, observer, nil)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			got, _ := req088SplitAddress(agent.Address)
			if got != name {
				continue
			}
			if status != "" && agent.Status != status {
				return false, fmt.Sprintf("status is %q, want %q", agent.Status, status)
			}
			return true, ""
		}
		return false, "not listed"
	})
}

func req088WaitGone(t *testing.T, observer *syscontainer.Session, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the agent "+name+" is removed after its session ends", func(deadline time.Time) (bool, string) {
		out, state := e2eSysListAgentsPoll(t, deadline, observer, nil)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if got, _ := req088SplitAddress(agent.Address); got == name {
				return false, "still listed as " + agent.Address
			}
		}
		return true, ""
	})
}

func req088WaitMCPGone(t *testing.T) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the sessions' MCP server processes to exit", func() (bool, string) {
		if procs := syscontainer.Pids("peers", "mcp"); len(procs) > 0 {
			return false, fmt.Sprintf("%d MCP server processes are still running", len(procs))
		}
		return true, ""
	})
}

// req088SplitAddress splits name[ref]@alias, the form list_agents returns, into
// its name and alias.
func req088SplitAddress(address string) (name, alias string) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return strings.TrimSpace(address), ""
	}
	name, alias = address[:at], address[at+1:]
	if open := strings.LastIndexByte(name, '['); open >= 0 && strings.HasSuffix(name, "]") {
		name = name[:open]
	}
	return strings.TrimSpace(name), strings.TrimSpace(alias)
}

// req088ReloadConfig creates the configuration file, which did not exist when
// the Broker started, and waits until the Broker's alias changes to the one the
// file names. The changed alias shows the Broker applied the reload.
func req088ReloadConfig(t *testing.T, observer *syscontainer.Session, alias string, write func()) {
	t.Helper()
	write()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the Broker applies the reloaded alias "+alias, func(deadline time.Time) (bool, string) {
		out, state := e2eSysListAgentsPoll(t, deadline, observer, nil)
		if state != "" {
			return false, state
		}
		_, got := req088SplitAddress(out.Self)
		if got != alias {
			return false, "self_address is " + out.Self
		}
		return true, ""
	})
}

// req088TB is the part of testing.TB req088AssertConfigOpen uses, so the unit
// test can supply a stub that records a failure instead of ending the test.
type req088TB interface {
	Helper()
	Fatalf(format string, args ...any)
}

// req088PidPrefix matches the prefix strace -f puts before a syscall line: the
// pid when the output goes to a file, or [pid N] when it goes to a terminal.
var req088PidPrefix = regexp.MustCompile(`^(?:\[pid (\d+)\]\s*|(\d+)\s+)`)

// req088OpenCall matches an open-family syscall name at the start of the line
// after the pid prefix.
var req088OpenCall = regexp.MustCompile(`^(open|openat|openat2)\(`)

// req088OpenResumed matches strace's line for the second half of a call it
// split across two lines.
var req088OpenResumed = regexp.MustCompile(`^<\.\.\. (open|openat|openat2) resumed>`)

// req088TraceBody splits strace's pid prefix from the rest of the line.
func req088TraceBody(line string) (pid, body string) {
	if m := req088PidPrefix.FindStringSubmatch(line); m != nil {
		if m[1] != "" {
			return m[1], line[len(m[0]):]
		}
		return m[2], line[len(m[0]):]
	}
	return "", line
}

// req088OpenCallName reports the syscall name when body starts an open-family
// call, and whether it is the resumed half of a split call.
func req088OpenCallName(body string) (name string, resumed, ok bool) {
	if m := req088OpenResumed.FindStringSubmatch(body); m != nil {
		return m[1], true, true
	}
	if m := req088OpenCall.FindStringSubmatch(body); m != nil {
		return m[1], false, true
	}
	return "", false, false
}

// req088CallSucceeded reports whether a complete trace line returns a
// non-negative value. An unfinished call, or a failure, returns false. strace
// aligns the result column, so the gap between the call's closing parenthesis
// and the equals sign can be several spaces wide, as on the resumed half of a
// call it split across two lines.
func req088CallSucceeded(line string) bool {
	eq := strings.LastIndexByte(line, '=')
	if eq < 0 {
		return false
	}
	if !strings.HasSuffix(strings.TrimRight(line[:eq], " \t"), ")") {
		return false
	}
	fields := strings.Fields(line[eq+1:])
	if len(fields) == 0 {
		return false
	}
	return fields[0] != "?" && !strings.HasPrefix(fields[0], "-")
}

// req088AssertConfigOpen checks the trace holds a successful open of the
// configuration file itself. The Broker could not open it at startup, so this
// line comes from the reload; only an open, openat or openat2 of the file that
// returns a non-negative value satisfies the control, so a startup-time lstat
// of the file or access to its directory does not.
func req088AssertConfigOpen(t req088TB, tracePath, configPath string) {
	t.Helper()
	quoted := `"` + configPath + `"`
	var named []string
	// pending holds the pid and syscall of an unfinished open of the file, so
	// the resumed half can complete the call.
	pending := make(map[string]bool)
	for _, line := range req088TraceLines(t, tracePath) {
		pid, body := req088TraceBody(line)
		name, resumed, ok := req088OpenCallName(body)
		if !ok {
			continue
		}
		key := pid + "|" + name
		if resumed {
			if !pending[key] {
				continue
			}
			delete(pending, key)
			if req088CallSucceeded(line) {
				return
			}
			continue
		}
		if !strings.Contains(line, quoted) {
			continue
		}
		named = append(named, line)
		if strings.Contains(line, "<unfinished ...>") {
			pending[key] = true
			continue
		}
		if req088CallSucceeded(line) {
			return
		}
	}
	t.Fatalf("the trace holds no successful open of %s, the file the Broker reloaded; lines naming it:\n%s",
		configPath, strings.Join(named, "\n"))
}

// req088AssertNoRegistryOpen fails naming every trace line under a session
// configuration directory.
func req088AssertNoRegistryOpen(t *testing.T, tracePath string, dirs ...string) {
	t.Helper()
	var hits []string
	for _, line := range req088TraceLines(t, tracePath) {
		for _, dir := range dirs {
			if strings.Contains(line, dir) {
				hits = append(hits, line)
				break
			}
		}
	}
	if len(hits) > 0 {
		shown := hits
		if len(shown) > 10 {
			shown = shown[:10]
		}
		t.Fatalf("the Broker opened a path under a session registry (%d lines, %d shown):\n%s",
			len(hits), len(shown), strings.Join(shown, "\n"))
	}
}

func req088TraceLines(t req088TB, tracePath string) []string {
	t.Helper()
	data, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("reading the trace %s: %v", tracePath, err)
	}
	return strings.Split(string(data), "\n")
}

func req088WriteRootConfig(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chown(path, 0, 0); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// req088Broker is a Broker started under a full-file strace as its parent, so
// the trace covers every path the process and its threads open.
type req088Broker struct {
	tracePath string
	strace    *exec.Cmd
	stracePID int
	peerPID   int

	stderr *req088Log
	exited chan struct{}
	err    error
}

// req088Log collects a child process's stderr while other goroutines may read
// it for a failure message.
type req088Log struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *req088Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *req088Log) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func req088StartTracedBroker(t *testing.T, account string, argv []string, socketPath string) *req088Broker {
	t.Helper()

	dir, err := os.MkdirTemp("", "req088-trace-")
	if err != nil {
		t.Fatalf("creating the trace directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("opening %s to the Broker's account: %v", dir, err)
	}
	tracePath := filepath.Join(dir, "trace")

	args := []string{"-q", "-f", "-e", "trace=%file", "-s", "256", "-o", tracePath, syscontainer.PeersBinary()}
	args = append(args, argv...)
	cmd := syscontainer.Command(account, nil, "strace", args...)
	stderr := new(req088Log)
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the traced Broker: %v", err)
	}

	b := &req088Broker{
		tracePath: tracePath,
		strace:    cmd,
		stracePID: cmd.Process.Pid,
		stderr:    stderr,
		exited:    make(chan struct{}),
	}
	go func() {
		b.err = cmd.Wait()
		close(b.exited)
	}()
	t.Cleanup(func() { b.stop(t) })

	harness.Eventually(t, req088StartBound, "the traced Broker socket "+socketPath, func() (bool, string) {
		select {
		case <-b.exited:
			return false, fmt.Sprintf("the Broker exited before creating %s: %v\n%s",
				socketPath, b.err, strings.TrimSpace(stderr.String()))
		default:
		}
		if _, err := os.Stat(socketPath); err != nil {
			return false, ""
		}
		for _, proc := range syscontainer.Pids("peers") {
			if proc.PPID == b.stracePID {
				b.peerPID = proc.PID
				return true, ""
			}
		}
		return false, "the Broker process is not visible yet"
	})
	return b
}

func (b *req088Broker) stop(t *testing.T) {
	t.Helper()
	select {
	case <-b.exited:
		return
	default:
	}
	if procsig.Alive(b.peerPID) {
		_ = procsig.SendSignal(b.peerPID, syscall.SIGTERM)
	}
	select {
	case <-b.exited:
		return
	case <-time.After(req088StopBound):
	}
	_ = procsig.SendSignal(b.stracePID, syscall.SIGKILL)
	select {
	case <-b.exited:
	case <-time.After(req088StopBound):
		t.Errorf("the strace process did not exit after SIGKILL")
	}
}
