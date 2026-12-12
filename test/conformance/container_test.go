//go:build conformance

package conformance

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/test/realagent/driver"
)

// programRoot is the fixed path a language's program directory and the Broker
// take inside a scenario container.
const programRoot = "/opt/conformance"

// runID names this run's containers for the test log.
var (
	runIDOnce sync.Once
	runIDText string
)

func runID() string {
	runIDOnce.Do(func() {
		runIDText = fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
	})
	return runIDText
}

// dockerfilePath returns the path of conformance.Dockerfile next to this file.
func dockerfilePath() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "conformance.Dockerfile")
}

// conformanceImageLock serializes the image's inspect-and-build, so parallel
// scenarios starting on a cold Docker daemon build it once instead of racing
// to build the same content tag.
var conformanceImageLock sync.Mutex

// conformanceImage builds the scenario image through the content-tagged entry,
// once per Docker daemon. The context holds the Python SDK's lock file, from
// which the image fills its wheelhouse, so a changed lock file changes the
// tag; the Go driver needs no context.
func conformanceImage(tb testing.TB) string {
	tb.Helper()
	conformanceImageLock.Lock()
	defer conformanceImageLock.Unlock()
	root, err := moduleRoot()
	if err != nil {
		tb.Fatalf("locating the module root: %v", err)
	}
	contextDir := tb.TempDir()
	lock, err := os.ReadFile(filepath.Join(root, "sdk/python/requirements-dev.txt"))
	if err != nil {
		tb.Fatalf("reading the Python SDK's lock file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(contextDir, "requirements-dev.txt"), lock, 0o644); err != nil {
		tb.Fatalf("writing the build context's lock file: %v", err)
	}
	return driver.BuildImageContext(tb, dockerfilePath(), contextDir, "peers-conformance")
}

// setupContainer builds the image, starts this scenario's container and copies
// the Broker and the language's driver in.
func (s *scenario) setupContainer() {
	s.image = conformanceImage(s.t)
	s.containerID = s.startContainer()
	s.work = programRoot + "/work"
	peers, err := peersPath(s.mode, false)
	if err != nil {
		s.t.Fatalf("building peers: %v", err)
	}
	for _, name := range []string{"peers", "peers-broker"} {
		if err := s.copyFileIntoContainer(peers, programRoot+"/bin/"+name); err != nil {
			s.t.Fatalf("copying %s into the container: %v", name, err)
		}
	}
}

// startContainer starts this scenario's container: no network, no added
// capability, the image's ordinary account, and a main process that ends when
// the test binary's deadline passes. The container is removed by its id from
// the moment it exists, so a later setup failure leaves nothing behind.
func (s *scenario) startContainer() string {
	s.t.Helper()
	seconds := int64(3600)
	if deadline, ok := s.t.Deadline(); ok {
		seconds = int64(time.Until(deadline).Seconds()) + 60
		if seconds < 60 {
			seconds = 60
		}
	}
	name := "peers-conformance-" + runID() + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	args := containerRunArgs(s.image, name, s.lang.runLine, seconds)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).Output()
	if err != nil {
		s.t.Fatalf("starting the conformance container: %v\n%s", err, out)
	}
	s.containerID = strings.TrimSpace(string(out))
	s.t.Cleanup(s.removeContainer)
	return s.containerID
}

// containerRunArgs returns the docker run arguments of one scenario container:
// no network, no added capability, a main process that ends when the test
// binary's deadline passes, and labels naming the run and, when the selection
// runs on one, the runtime line.
func containerRunArgs(image, name, line string, seconds int64) []string {
	args := []string{
		"run", "-d", "--rm", "--init",
		"--network", "none", "--cap-drop", "NET_RAW",
		"--name", name,
		"--label", "peers-conformance-run=" + runID(),
	}
	if line != "" {
		args = append(args, "--label", "peers-conformance-line="+line)
	}
	return append(args, image, "sleep", strconv.FormatInt(seconds, 10))
}

// removeContainer removes this scenario's container by its recorded id. It is
// idempotent, so both the early cleanup and the scenario's own cleanup may call
// it.
func (s *scenario) removeContainer() {
	if s.containerID == "" {
		return
	}
	id := s.containerID
	s.containerID = ""
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", id).CombinedOutput(); err != nil {
		s.t.Logf("removing container %s: %v\n%s", id, err, out)
	}
}

// docker runs one docker command and returns its combined output.
func (s *scenario) docker(args ...string) (string, error) {
	cmd := exec.Command("docker", args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// containerExec runs argv as account in this scenario's container and returns
// its combined output.
func (s *scenario) containerExec(account string, argv ...string) (string, error) {
	args := append([]string{"exec", "-u", account, s.containerID}, argv...)
	out, err := s.docker(args...)
	if err != nil {
		return out, fmt.Errorf("docker exec -u %s %v: %w: %s", account, argv, err, strings.TrimSpace(out))
	}
	return out, nil
}

// containerReadFile reads path as account.
func (s *scenario) containerReadFile(account, path string) ([]byte, error) {
	out, err := s.containerExec(account, "cat", path)
	if err != nil {
		return nil, err
	}
	return []byte(out), nil
}

// containerWriteFile writes data to path as account, creating the parent
// directory.
func (s *scenario) containerWriteFile(account, path string, data []byte) error {
	cmd := exec.Command("docker", "exec", "-i", "-u", account, s.containerID,
		"sh", "-c", `mkdir -p "$(dirname "$1")" && cat > "$1"`, "sh", path)
	cmd.Stdin = bytes.NewReader(data)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("writing %s as %s: %w: %s", path, account, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// copyIntoContainer copies a host directory's contents to dest in this
// scenario's container.
func (s *scenario) copyIntoContainer(dir, dest string) error {
	if out, err := s.containerExec("conformance", "mkdir", "-p", dest); err != nil {
		return fmt.Errorf("creating %s: %w: %s", dest, err, out)
	}
	if out, err := s.docker("cp", dir+"/.", s.containerID+":"+dest); err != nil {
		return fmt.Errorf("copying %s into %s: %w: %s", dir, dest, err, out)
	}
	return nil
}

// copyFileIntoContainer copies one host file to dest in this scenario's
// container.
func (s *scenario) copyFileIntoContainer(file, dest string) error {
	if out, err := s.docker("cp", file, s.containerID+":"+dest); err != nil {
		return fmt.Errorf("copying %s into %s: %w: %s", file, dest, err, out)
	}
	return nil
}

// uidOf returns an account's uid in this scenario's container.
func (s *scenario) uidOf(account string) (int, error) {
	if uid, ok := s.uids[account]; ok {
		return uid, nil
	}
	out, err := s.containerExec(account, "id", "-u")
	if err != nil {
		return 0, err
	}
	uid, err := strconv.Atoi(strings.TrimSpace(out))
	if err != nil {
		return 0, fmt.Errorf("reading the uid of %s from %q: %w", account, out, err)
	}
	s.uids[account] = uid
	return uid, nil
}

// startContainerBroker writes the configuration and starts the Broker as its
// account, then waits for the socket.
func (s *scenario) startContainerBroker(h *brokerHandle) error {
	if h.level == levelUser {
		if _, err := s.containerExec("conformance", "mkdir", "-m", "0700", "-p", "/home/conformance/.peers"); err != nil {
			return err
		}
		if err := s.containerWriteFile("conformance", "/home/conformance/.peers/config.yaml", []byte(h.config)); err != nil {
			return err
		}
	}

	binary := programRoot + "/bin/peers-broker"
	env := []string{"HOME=/home/conformance"}
	if h.opts.ProtocolVersion != 0 {
		testenv, err := peersPath(s.mode, true)
		if err != nil {
			return err
		}
		binary = programRoot + "/testenv/peers-broker"
		if err := s.copyFileIntoContainer(testenv, binary); err != nil {
			return err
		}
		env = append(env, "PEERS_TEST_LOCAL_PROTOCOL_VERSION="+strconv.Itoa(int(h.opts.ProtocolVersion)))
	}

	h.pidFile = "/tmp/peers-broker-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ".pid"
	h.logFile = "/tmp/peers-broker-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ".log"
	command := shellQuote(binary) + " run"
	for _, arg := range h.opts.Args {
		command += " " + shellQuote(arg)
	}
	script := "echo $$ > " + shellQuote(h.pidFile) + "; exec " + command + " > " + shellQuote(h.logFile) + " 2>&1"
	if h.level == levelSystem {
		// The only root use in the suite: the system Broker runs as root.
		//rootreq:allow REQ-broker-config-118 the system Broker runs as root
		cmd := exec.Command("docker", "exec", "-d", "-u", "root", "-e", "HOME=/root", s.containerID, "sh", "-c", script)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("starting the system Broker: %w: %s", err, strings.TrimSpace(string(out)))
		}
	} else {
		args := []string{"exec", "-d", "-u", h.account}
		for _, e := range env {
			args = append(args, "-e", e)
		}
		args = append(args, s.containerID, "sh", "-c", script)
		if out, err := s.docker(args...); err != nil {
			return fmt.Errorf("starting the user Broker: %w: %s", err, strings.TrimSpace(out))
		}
	}
	if err := s.waitForContainerSocket(h.socket, 30*time.Second); err != nil {
		if log, readErr := s.containerReadFile("conformance", h.logFile); readErr == nil {
			return fmt.Errorf("%w; the Broker wrote:\n%s", err, log)
		}
		return err
	}
	h.running = true
	return nil
}

// stopContainerBroker ends a user Broker by the pid recorded at its start and
// waits for that process to be gone. The system Broker is left to the
// container's removal, so no later docker command reaches it as root.
func (s *scenario) stopContainerBroker(h *brokerHandle) error {
	if h.level == levelSystem {
		return nil
	}
	pidData, err := s.containerReadFile(h.account, h.pidFile)
	if err != nil {
		return err
	}
	pid := strings.TrimSpace(string(pidData))
	if pid == "" {
		return fmt.Errorf("the Broker's pid file %s is empty", h.pidFile)
	}
	_, _ = s.signalContainerProcess(h.account, "TERM", pid)
	if s.waitForContainerProcessGone(h.account, pid, 10*time.Second) {
		return nil
	}
	_, _ = s.signalContainerProcess(h.account, "KILL", pid)
	if s.waitForContainerProcessGone(h.account, pid, 5*time.Second) {
		return nil
	}
	logData, _ := s.containerReadFile(h.account, h.logFile)
	return fmt.Errorf("the Broker process %s is still running; it wrote:\n%s", pid, logData)
}

// signalContainerProcess sends one signal to pid through the container's shell,
// whose kill builtin is the only one the image carries.
func (s *scenario) signalContainerProcess(account, signal, pid string) (string, error) {
	return s.containerExec(account, "sh", "-c", "kill -"+signal+` "$1"`, "sh", pid)
}

// waitForContainerProcessGone reports whether pid stopped being a live process
// of account within timeout.
func (s *scenario) waitForContainerProcessGone(account, pid string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if _, err := s.signalContainerProcess(account, "0", pid); err != nil {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (s *scenario) waitForContainerSocket(path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if _, err := s.containerExec("conformance", "test", "-S", path); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the Broker's socket %s did not appear within %s", path, timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// shellQuote quotes s for a POSIX shell.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
