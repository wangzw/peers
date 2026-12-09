//go:build e2e_darwin

package darwinservice

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	// runLogCap is the cap a peers_testenv build keeps when
	// PEERS_TEST_LOG_SIZE_KIB is 1, 1/1024 of the release cap.
	runLogCap = 10 << 10
	// runLogRenames is how many renames the test reports. Each writes an
	// agent_renamed record carrying two 124-byte names, so the run log passes
	// four caps and rotates several times.
	runLogRenames = 180
	// foregroundRenames writes past the cap once more through a run whose
	// standard error is another file, where the writer is inert.
	foregroundRenames = 60
)

// TestREQBrokerConfig139_UserRunLogRotation checks that a user-level Broker
// installed by launchd rotates its own run log at the scaled cap without a new
// process, and that a foreground run whose standard error is another file
// rotates nothing.
func TestREQBrokerConfig139_UserRunLogRotation(t *testing.T) {
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })

	// The testenv build scales the cap down; a binary this test starts, not the
	// suite's own.
	binary := copyTestenvBinary(t)
	dsutil.WriteUserConfig(t, "")
	logPath := filepath.Join(os.Getenv("HOME"), "Library", "Logs", "peers", "broker.log")
	removeRunLogFiles(t, logPath)

	domain := dsutil.UserDomain(t)
	if res := dsutil.RunProgram(t, binary, progname.Broker, "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	plist := filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")
	addPlistEnvironment(t, plist, "PEERS_TEST_LOG_SIZE_KIB", "1")
	if res := dsutil.RunProgram(t, binary, progname.Broker, "restart"); res.ExitCode != 0 {
		t.Fatalf("peers-broker restart: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	pid := waitForPID(t, domain, serviceStartBound)

	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	adapter, handle := registerRunLogAdapter(t, socket)
	// The mode of the file launchd created is the baseline every kept file must
	// keep.
	waitForRunLogEvent(t, logPath, "broker_started")
	baseline, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat %s: %v", logPath, err)
	}
	baseMode := baseline.Mode().Perm()
	// A record written before the bulk of the renames proves generation 0 was
	// rotated out when no kept file still carries it.
	evicted := fmt.Sprintf("runlog-first-%d-%d", os.Getpid(), time.Now().UnixNano())
	if err := adapter.ReportName(handle, evicted); err != nil {
		t.Fatalf("reporting the first rename: %v", err)
	}
	waitForRunLogEvent(t, logPath, evicted)

	finalName := fmt.Sprintf("runlog-final-%d-%d", os.Getpid(), time.Now().UnixNano())
	for i := 0; i < runLogRenames; i++ {
		if err := adapter.ReportName(handle, rotationName(i)); err != nil {
			t.Fatalf("reporting rename %d: %v", i, err)
		}
	}
	if err := adapter.ReportName(handle, finalName); err != nil {
		t.Fatalf("reporting the last rename: %v", err)
	}
	waitForRunLogEvent(t, logPath, finalName)
	assertRotatedRunLog(t, logPath, finalName, baseMode, evicted)
	if got := launchdPID(domain); got != pid {
		t.Errorf("the Broker pid changed from %d to %d while it rotated its run log", pid, got)
	}

	// The launchd service is stopped so a Broker run in the foreground owns the
	// account lock; its standard error is a file PEERS_RUN_LOG does not name.
	if err := adapter.Close(handle); err != nil {
		t.Fatalf("closing the adapter: %v", err)
	}
	if res := dsutil.RunProgram(t, binary, progname.Broker, "stop"); res.ExitCode != 0 {
		t.Fatalf("peers-broker stop: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForGone(t, domain, serviceStopBound)

	foregroundLog := filepath.Join(t.TempDir(), "foreground.log")
	proc := startForegroundBroker(t, binary, foregroundLog)
	waitForRunLogEvent(t, foregroundLog, "broker_started")
	adapter, handle = registerRunLogAdapter(t, socket)
	foregroundFinal := fmt.Sprintf("runlog-foreground-%d-%d", os.Getpid(), time.Now().UnixNano())
	for i := 0; i < foregroundRenames; i++ {
		if err := adapter.ReportName(handle, rotationName(i)); err != nil {
			t.Fatalf("reporting foreground rename %d: %v", i, err)
		}
	}
	if err := adapter.ReportName(handle, foregroundFinal); err != nil {
		t.Fatalf("reporting the last foreground rename: %v", err)
	}
	waitForRunLogEvent(t, foregroundLog, foregroundFinal)
	if err := procsig.SendSignal(proc.Process.Pid, syscall.SIGTERM); err != nil {
		t.Fatalf("stopping the foreground Broker: %v", err)
	}
	if err := proc.Wait(); err != nil {
		t.Fatalf("waiting for the foreground Broker: %v", err)
	}

	info, err := os.Stat(foregroundLog)
	if err != nil {
		t.Fatalf("stat %s: %v", foregroundLog, err)
	}
	if info.Size() <= runLogCap {
		t.Errorf("the foreground run log is %d bytes, want more than the cap %d", info.Size(), runLogCap)
	}
	if _, err := os.Stat(foregroundLog + ".1"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a foreground run whose standard error is %s rotated it: %v", foregroundLog, err)
	}
}

// copyTestenvBinary builds the product with the peers_testenv tag and copies it
// under the account's home, where launchd can start it and uninstall does not
// remove it as an installed binary named peers.
func copyTestenvBinary(t *testing.T) string {
	t.Helper()
	built := harness.BuildBinaryVersion(t, harness.DefaultVersion, "darwin", runtime.GOARCH, "peers_testenv")
	data, err := os.ReadFile(built)
	if err != nil {
		t.Fatalf("reading %s: %v", built, err)
	}
	dir := filepath.Join(os.Getenv("HOME"), "runlog-rotation-test")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	dst := filepath.Join(dir, "peers-testenv")
	if err := os.WriteFile(dst, data, 0o755); err != nil {
		t.Fatalf("writing %s: %v", dst, err)
	}
	if err := os.Chmod(dst, 0o755); err != nil {
		t.Fatalf("chmod %s: %v", dst, err)
	}
	t.Cleanup(func() { _ = os.Remove(dst) })
	return dst
}

// registerRunLogAdapter opens one registration handle against the Broker at
// socket and waits until it is registered. The set is closed with the test.
func registerRunLogAdapter(t *testing.T, socket string) (*node.TestAdapter, string) {
	t.Helper()
	adapters := node.NewTestAdapters(node.TestAdapterSpec{BrokerSocket: socket}, nil)
	t.Cleanup(adapters.Close)
	adapter, err := adapters.Get(adapters.Start(node.TestAdapterSpec{}))
	if err != nil {
		t.Fatalf("starting the test adapter: %v", err)
	}
	handle, err := adapter.Open(node.AdapterAgentSpec{Name: "runlog-rotation", StableID: "runlog-rotation"})
	if err != nil {
		t.Fatalf("opening the adapter handle: %v", err)
	}
	if state, ok, err := adapter.WaitState(handle, node.AdapterStateMatch{Phase: "registered"}, serviceStartBound); !ok || err != nil {
		t.Fatalf("the adapter did not register within %s: state %+v, err %v", serviceStartBound, state, err)
	}
	return adapter, handle
}

// startForegroundBroker runs the Broker through the peers-broker program name
// with its standard output and error on logPath, the testenv scale on, and
// PEERS_RUN_LOG unset.
func startForegroundBroker(t *testing.T, binary, logPath string) *exec.Cmd {
	t.Helper()
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("creating %s: %v", logPath, err)
	}
	t.Cleanup(func() { _ = logFile.Close() })
	cmd := progname.Command(context.Background(), binary, progname.Broker, "run", "--allow-degraded")
	cmd.Env = foregroundEnv()
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting %s peers-broker run: %v", binary, err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState != nil {
			return
		}
		_ = procsig.SendSignal(cmd.Process.Pid, syscall.SIGTERM)
		_ = cmd.Wait()
	})
	return cmd
}

// foregroundEnv is the test process's environment with the run-log variables
// removed and the testenv scale set.
func foregroundEnv() []string {
	drop := map[string]bool{"PEERS_RUN_LOG": true, "PEERS_TEST_LOG_SIZE_KIB": true}
	env := make([]string, 0, len(os.Environ())+1)
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if drop[name] {
			continue
		}
		env = append(env, entry)
	}
	return append(env, "PEERS_TEST_LOG_SIZE_KIB=1")
}

// rotationName returns the i-th valid agent name, 124 lowercase bytes long so
// each rename record is large and every name differs from the previous one.
func rotationName(i int) string {
	return fmt.Sprintf("%s%04d", strings.Repeat("n", 120), i)
}

// addPlistEnvironment adds key to a plist's EnvironmentVariables dictionary,
// which a definition this binary wrote already carries.
func addPlistEnvironment(t *testing.T, plist, key, value string) {
	t.Helper()
	res := dsutil.Run(t, "/usr/libexec/PlistBuddy", "-c", "Add :EnvironmentVariables:"+key+" string "+value, plist)
	if res.ExitCode != 0 {
		t.Fatalf("PlistBuddy Add %s: exit %d\nstdout: %s\nstderr: %s", key, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// removeRunLogFiles removes the run log and the generations this unit rotates,
// so the test starts from no file.
func removeRunLogFiles(t *testing.T, path string) {
	t.Helper()
	for _, name := range []string{path, path + ".1", path + ".2", path + ".3", path + ".4"} {
		if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("removing %s: %v", name, err)
		}
	}
}

// waitForRunLogEvent waits until the run log at path carries marker.
func waitForRunLogEvent(t *testing.T, path, marker string) {
	t.Helper()
	dsutil.WaitFor(t, serviceStartBound, "the run log "+path+" to carry "+marker, func() (bool, string) {
		data, err := os.ReadFile(path)
		if err != nil {
			return false, err.Error()
		}
		return strings.Contains(string(data), marker), "the event is not in the file yet"
	})
}

// assertRotatedRunLog checks the file set the writer keeps: the current file
// at most the cap, generations .1 through .3 present, .4 absent, every file
// with the baseline mode, and a record written before at least four rotations
// gone from every kept file.
func assertRotatedRunLog(t *testing.T, path, newest string, baseMode os.FileMode, evicted string) {
	t.Helper()
	current, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if current.Size() > runLogCap {
		t.Errorf("%s is %d bytes, want at most the cap %d", path, current.Size(), runLogCap)
	}
	if current.Mode().Perm() != baseMode {
		t.Errorf("%s has mode %#o, want the baseline %#o", path, current.Mode().Perm(), baseMode)
	}
	kept := []string{path}
	for _, generation := range []string{".1", ".2", ".3"} {
		kept = append(kept, path+generation)
		info, err := os.Stat(path + generation)
		if err != nil {
			t.Errorf("stat %s%s: %v", path, generation, err)
			continue
		}
		if info.Mode().Perm() != baseMode {
			t.Errorf("%s%s has mode %#o, want the baseline %#o", path, generation, info.Mode().Perm(), baseMode)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if !strings.Contains(string(data), newest) {
		t.Errorf("the newest event %q is not in %s", newest, path)
	}
	for _, file := range kept {
		body, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		if strings.Contains(string(body), evicted) {
			t.Errorf("%s still carries the record written before four rotations", file)
		}
	}
	if _, err := os.Stat(path + ".4"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s.4 exists, want no generation past .3", path)
	}
}
