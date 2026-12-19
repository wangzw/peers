//go:build conformance

package conformance

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// hostNodeLine returns the host mode's one Node.js line: the node the caller's
// search path finds, named node<major> from its --version, with the node's
// directory as its search path entry.
func hostNodeLine() (runtimeLine, error) {
	path, err := exec.LookPath("node")
	if err != nil {
		return runtimeLine{}, fmt.Errorf("the host mode needs Node.js as node on the search path: %w", err)
	}
	return nodeLineAt(path)
}

// nodeLineAt returns the runtime line of the Node.js binary at path.
func nodeLineAt(path string) (runtimeLine, error) {
	out, err := exec.Command(path, "--version").CombinedOutput()
	if err != nil {
		return runtimeLine{}, fmt.Errorf("%s --version: %w\n%s", path, err, out)
	}
	version := strings.TrimSpace(string(out))
	major, err := nodeMajor(version)
	if err != nil {
		return runtimeLine{}, fmt.Errorf("%s --version printed %q: %w", path, version, err)
	}
	number, err := strconv.Atoi(major)
	if err != nil {
		return runtimeLine{}, fmt.Errorf("%s --version printed %q: %w", path, version, err)
	}
	if number < 22 {
		return runtimeLine{}, fmt.Errorf("the host mode needs Node.js 22 or later, but %s --version printed %q", path, version)
	}
	return runtimeLine{name: "node" + major, pathEntries: []string{filepath.Dir(path)}}, nil
}

// nodeMajor returns the major version of a node --version output such as
// v22.0.0.
func nodeMajor(version string) (string, error) {
	version = strings.TrimPrefix(version, "v")
	major, _, _ := strings.Cut(version, ".")
	if major == "" {
		return "", fmt.Errorf("no major version")
	}
	for _, r := range major {
		if r < '0' || r > '9' {
			return "", fmt.Errorf("the major version is not a number")
		}
	}
	return major, nil
}

// setupHost creates this scenario's host directories and builds the
// peers_testenv Broker. Its runtime root is a short directory under the system
// temporary directory, because the Broker's socket must fit a Unix socket path.
func (s *scenario) setupHost() {
	s.t.Helper()
	base := os.Getenv("PEERS_TEST_SYSTEM_TMPDIR")
	if base == "" {
		base = os.TempDir()
	}
	root, err := os.MkdirTemp(base, "conformance-rt-")
	if err != nil {
		s.t.Fatalf("creating the runtime root: %v", err)
	}
	s.runtimeRoot = root
	s.t.Cleanup(func() { _ = os.RemoveAll(root) })
	s.home = s.t.TempDir()
	s.work = s.t.TempDir()
	peers, err := peersPath(s.mode, true)
	if err != nil {
		s.t.Fatalf("building the peers_testenv Broker: %v", err)
	}
	s.peers = peers
}

// hostForwardTMPDIR returns a fresh directory for one forwarding driver's
// socket, leaving room for "fwd.sock" within peerstest.MaxSocketPath.
func (s *scenario) hostForwardTMPDIR() string {
	return peerstest.SocketDir(s.t)
}

// startHostBroker writes the configuration and starts peers-broker run with
// the test's runtime root and home, then waits for the socket.
func (s *scenario) startHostBroker(h *brokerHandle) error {
	if h.level != levelUser {
		return fmt.Errorf("the host mode starts no system Broker")
	}
	configPath := filepath.Join(s.home, ".peers", "config.yaml")
	if err := os.MkdirAll(filepath.Dir(configPath), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(configPath, []byte(h.config), 0o600); err != nil {
		return err
	}

	env := []string{
		"HOME=" + s.home,
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"PEERS_TEST_RUNTIME_ROOT=" + s.runtimeRoot,
		"PEERS_TEST_HOME=" + s.home,
	}
	if h.opts.ProtocolVersion != 0 {
		env = append(env, "PEERS_TEST_LOCAL_PROTOCOL_VERSION="+strconv.Itoa(int(h.opts.ProtocolVersion)))
	}
	if h.opts.ForceSealed {
		env = append(env, "PEERS_TEST_FILE_FORCE_SEALED=1")
	}
	if h.opts.DropLocalAfter > 0 {
		env = append(env, "PEERS_TEST_FILE_DROP_LOCAL_AFTER="+strconv.FormatInt(h.opts.DropLocalAfter, 10))
	}
	if h.opts.ForceDirectTransport {
		env = append(env, "PEERS_TEST_FILE_FORCE_DIRECT_TRANSPORT=1")
	}
	if h.opts.HandoffFail {
		env = append(env, "PEERS_TEST_FILE_HANDOFF_FAIL=1")
	}
	if h.opts.RecordMarker != "" {
		env = append(env, "PEERS_TEST_FILE_BROKER_RECORD_MARKER="+h.opts.RecordMarker)
	}
	if h.opts.RecordDump != "" {
		env = append(env, "PEERS_TEST_FILE_BROKER_RECORD_DUMP="+h.opts.RecordDump)
	}
	if h.opts.DirectDump != "" {
		env = append(env, "PEERS_TEST_FILE_DIRECT_SOCKET_DUMP="+h.opts.DirectDump)
	}
	h.env = append([]string(nil), env...)
	cmd := exec.Command(s.peers)
	cmd.Args = append([]string{"peers-broker", "run"}, h.opts.Args...)
	cmd.Dir = s.work
	cmd.Env = env
	logPath := filepath.Join(s.work, "broker.log")
	log, err := os.Create(logPath)
	if err != nil {
		return fmt.Errorf("creating the Broker's log: %w", err)
	}
	cmd.Stdout = log
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		_ = log.Close()
		return fmt.Errorf("starting peers-broker run: %w", err)
	}
	_ = log.Close()
	h.hostCmd = cmd
	h.logFile = logPath

	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := os.Stat(h.socket); err == nil {
			h.running = true
			return nil
		}
		if time.Now().After(deadline) {
			h.StopHostProcess()
			logData, _ := os.ReadFile(logPath)
			return fmt.Errorf("the Broker's socket %s did not appear within 30s; the Broker wrote:\n%s", h.socket, logData)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// stopHostBroker ends the Broker through the exec.Cmd it was started with.
func (s *scenario) stopHostBroker(h *brokerHandle) error {
	h.StopHostProcess()
	return nil
}

// StopHostProcess ends the host Broker process through its handle.
func (h *brokerHandle) StopHostProcess() {
	cmd := h.hostCmd
	if cmd == nil || cmd.Process == nil {
		return
	}
	h.hostCmd = nil
	_ = cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		<-done
	}
}
