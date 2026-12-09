//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// scReadyBound is the ten seconds a Broker gets to bind its local socket plus
// three, the bound harness.BrokerSpec uses.
const scReadyBound = 13 * time.Second

// TestBrokerFromSessionCommand checks that a Broker started from a command a
// Claude Code session runs, with the session's environment, starts, keeps
// running and serves two sessions that exchange a message, both by default and
// with --allow-degraded.
func TestBrokerFromSessionCommand(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		args []string
	}{
		{name: "default"},
		{name: "allow degraded", args: []string{"--allow-degraded"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scRun(t, tt.args)
		})
	}
}

func scRun(t *testing.T, extraArgs []string) {
	t.Helper()

	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "session-command"})
	workspace := slPlain(t)

	// alpha is the session whose command starts the Broker: its MCP server is
	// already running and reconnects once the Broker answers.
	alpha := slSession(t, host, "alpha", workspace)
	defer alpha.End(t)

	broker := scStartBroker(t, host, alpha, extraArgs)
	scWaitReady(t, host, broker)
	scAssertParent(t, host, broker)

	beta := slSession(t, host, "beta", workspace)
	defer beta.End(t)

	slWaitRegistered(t, alpha, "alpha")
	slWaitRegistered(t, beta, "beta")

	topic := "session-command"
	slJoin(t, alpha, topic)
	slJoin(t, beta, topic)
	slWaitVisible(t, alpha, "beta")
	slWaitVisible(t, beta, "alpha")

	var betaAddress string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "alpha lists beta in the shared topic", func(deadline time.Time) (bool, string) {
		out, state := slListAgentsPoll(t, deadline, alpha, nil)
		if state != "" {
			return false, state
		}
		entry, ok := slFindAgent(out, "beta")
		if !ok {
			return false, "beta is not listed"
		}
		betaAddress = entry.Address
		return true, ""
	})

	hello := slMark("hello-")
	r := alpha.Call(t, "send_message", map[string]any{"to": betaAddress, "message": hello})
	r.MustOK(t)
	frame := beta.WaitFrame(t, harness.EventTimeout)
	if body := slEnvelopeBody(t, frame.Content); body != hello {
		t.Fatalf("beta received %q, want %q", body, hello)
	}

	reply := slMark("reply-")
	r = beta.Call(t, "send_message", map[string]any{"to": frame.FromName, "message": reply})
	r.MustOK(t)
	replyFrame := alpha.WaitFrame(t, harness.EventTimeout)
	if body := slEnvelopeBody(t, replyFrame.Content); body != reply {
		t.Fatalf("alpha received %q, want %q", body, reply)
	}

	pid, err := strconv.Atoi(broker.pid)
	if err != nil {
		t.Fatalf("parsing the Broker pid %q: %v", broker.pid, err)
	}
	if !procsig.Alive(pid) {
		t.Fatalf("the Broker stopped during the exchange")
	}
	if err := procsig.SendSignal(pid, syscall.SIGTERM); err != nil {
		t.Fatalf("stopping the Broker: %v", err)
	}
	harness.Eventually(t, scReadyBound, "the Broker exits cleanly on SIGTERM", func() (bool, string) {
		data, err := os.ReadFile(broker.rcPath)
		if err != nil {
			return false, "the Broker has not exited yet"
		}
		if code := strings.TrimSpace(string(data)); code != "0" {
			return false, fmt.Sprintf("the Broker exited with code %s: %s", code, scLogTail(broker.logPath))
		}
		return true, ""
	})
}

type scBroker struct {
	pid        string
	supervisor string
	rcPath     string
	logPath    string
}

// scStartBroker runs the Broker from a supervisor process that carries the
// session's environment and waits for the Broker, so the Broker's parent is the
// session's command rather than the test process. The supervisor and the Broker
// are part of one process tree, and the test host's account, runtime directory
// and listen address stay the test's own.
func scStartBroker(t *testing.T, host *harness.Node, session *harness.Session, extraArgs []string) scBroker {
	t.Helper()

	dir := t.TempDir()
	scriptPath := filepath.Join(dir, "session-command.sh")
	logPath := filepath.Join(dir, "broker.log")
	pidPath := filepath.Join(dir, "broker.pid")
	rcPath := filepath.Join(dir, "broker.rc")

	const script = `bin=$1; listen=$2; log=$3; pidfile=$4; rcfile=$5
shift 5
"$bin" run --listen "$listen" "$@" </dev/null >>"$log" 2>&1 &
pid=$!
printf '%s\n' "$pid" >"$pidfile"
wait "$pid"
printf '%s\n' "$?" >"$rcfile"
`
	if err := os.WriteFile(scriptPath, []byte(script), 0o700); err != nil {
		t.Fatalf("writing the session's command: %v", err)
	}

	listen := host.FreeAddr(t)
	bin := harness.BuildBinary(t, runtime.GOOS, runtime.GOARCH, "peers_testenv")
	link := filepath.Join(dir, progname.Broker)
	if err := os.Symlink(bin, link); err != nil {
		t.Fatalf("linking %s as %s: %v", bin, progname.Broker, err)
	}
	argv := []string{
		"sh", "-c", `sh "$0" "$@" </dev/null >/dev/null 2>&1 & echo $!`,
		scriptPath, link, listen, logPath, pidPath, rcPath,
	}
	argv = append(argv, extraArgs...)
	res := host.Exec(t, argv, map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": session.Fake().SocketPath(),
	})
	if res.ExitCode != 0 {
		t.Fatalf("starting the session's command: exit code %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	supervisor := strings.TrimSpace(res.Stdout)
	if supervisor == "" {
		t.Fatal("the session's command did not report its pid")
	}

	var pid string
	harness.Eventually(t, scReadyBound+harness.EventTimeout, "the session's command reports the Broker's pid", func() (bool, string) {
		data, err := os.ReadFile(pidPath)
		if err != nil {
			return false, "the Broker pid is not written yet"
		}
		pid = strings.TrimSpace(string(data))
		return pid != "", "the Broker pid is empty"
	})
	return scBroker{pid: pid, supervisor: supervisor, rcPath: rcPath, logPath: logPath}
}

func scWaitReady(t *testing.T, host *harness.Node, broker scBroker) {
	t.Helper()

	sock := scBrokerSocket(t, host)
	harness.Eventually(t, scReadyBound+harness.EventTimeout, "the Broker started from the session's command answers Hello", func() (bool, string) {
		if data, err := os.ReadFile(broker.rcPath); err == nil {
			return false, fmt.Sprintf("the Broker exited with code %s: %s", strings.TrimSpace(string(data)), scLogTail(broker.logPath))
		}
		oracle, err := node.DialOracle(sock)
		if err != nil {
			return false, err.Error()
		}
		defer func() { _ = oracle.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		if _, err := oracle.Hello(ctx); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
}

func scAssertParent(t *testing.T, host *harness.Node, broker scBroker) {
	t.Helper()

	res := host.Exec(t, []string{"ps", "-o", "ppid=", "-p", broker.pid}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("reading the Broker's parent: exit code %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	if got := strings.TrimSpace(res.Stdout); got != broker.supervisor {
		t.Fatalf("the Broker's parent is %s, want the session's command %s", got, broker.supervisor)
	}
}

func scBrokerSocket(t *testing.T, host *harness.Node) string {
	t.Helper()

	res := host.Exec(t, []string{"sh", "-c", `printf %s "$PEERS_TEST_RUNTIME_ROOT"`}, nil)
	root := strings.TrimSpace(res.Stdout)
	if res.ExitCode != 0 || root == "" {
		t.Fatalf("reading the harness runtime root: exit code %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return filepath.Join(root, strconv.Itoa(os.Geteuid()), "broker.sock")
}

func scLogTail(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return "no Broker log"
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) > 5 {
		lines = lines[len(lines)-5:]
	}
	return strings.Join(lines, " | ")
}
