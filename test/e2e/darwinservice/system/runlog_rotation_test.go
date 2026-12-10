//go:build e2e_darwin

package system

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
)

const (
	// relayRunLogCap is the cap a peers_testenv build keeps when
	// PEERS_TEST_LOG_SIZE_KIB is 1, 1/1024 of the release cap.
	relayRunLogCap = 10 << 10
	// relayConfigErrorWrites is how many rejected configuration writes the
	// test makes. Each writes an error record whose error names a marker of
	// relayConfigMarkerBytes bytes, so the run log passes four caps and rotates
	// several times.
	relayConfigErrorWrites = 80
	// relayConfigMarkerBytes is the length of the unknown key that makes each
	// configuration write fail with a new error. It stays under YAML's 1024
	// character limit for an implicit key, above which the document fails to
	// parse and the error names no key.
	relayConfigMarkerBytes = 900
)

const relayRunLogPath = "/var/log/peers-relay/relay.log"

// TestREQBrokerConfig139_SystemRelayRunLogRotation checks that a system-level
// relay, installed by launchd as the relay account, rotates its own run log at
// the scaled cap without a new process, and that the rotated files keep the
// relay account and mode 0600.
func TestREQBrokerConfig139_SystemRelayRunLogRotation(t *testing.T) {
	preserveSystemFile(t, installedBinary)
	resetRelayService(t)
	t.Cleanup(func() { resetRelayService(t) })
	t.Cleanup(func() {
		if t.Failed() {
			dumpRelayDiagnostics(t)
		}
	})

	installRootBinary(t, fixturePath(t, sysfixture.TestenvProduct), installedBinary)
	if res := runRelayService(t, "service", "install", "--relay"); res.ExitCode != 0 {
		t.Fatalf("service install --relay: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	// The first installation creates the relay account and the log directory
	// without starting the relay, so a stale log can be removed now.
	removeRelayRunLogFiles(t, relayRunLogPath)
	relayAddr := dsutil.FreeLoopbackAddr(t)
	setRelayConfigV2(t, relayAddr)
	addRelayDaemonEnvironment(t, "PEERS_TEST_LOG_SIZE_KIB", "1")
	if res := runRelayService(t, "service", "install", "--relay"); res.ExitCode != 0 {
		t.Fatalf("service install --relay with relay.address: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	uid := dsclID(t, "/Users/_peers-relay", "UniqueID")
	gid := dsclID(t, "/Groups/_peers-relay", "PrimaryGroupID")
	// A directory whose group is already the relay's would let every file the
	// rotations create inherit that group, so change it before the relay writes
	// and rotates; the owner check below then proves the writer set the files'
	// group.
	ensureLogDirGroupDiffers(t, filepath.Dir(relayRunLogPath), gid)
	version := installedPeersVersion(t)
	waitRelayRunning(t, version, "")
	pid := relayPID("system")

	for i := 0; i < relayConfigErrorWrites; i++ {
		marker := relayConfigMarker(i)
		writeRejectedRelayConfig(t, relayAddr, marker)
		waitForAnyRunLogEvent(t, marker)
	}
	final := fmt.Sprintf("runlog-final-%d-%d", os.Getpid(), time.Now().UnixNano())
	writeRejectedRelayConfig(t, relayAddr, final)
	waitForAnyRunLogEvent(t, final)

	assertRotatedRelayRunLog(t, final)
	if got := relayPID("system"); got != pid {
		t.Errorf("the relay pid changed from %d to %d while it rotated its run log", pid, got)
	}
	for _, path := range []string{relayRunLogPath, relayRunLogPath + ".1", relayRunLogPath + ".2", relayRunLogPath + ".3"} {
		assertOwned(t, path, uid, gid, 0o600)
	}
}

// ensureLogDirGroupDiffers changes dir's group to wheel when it is the relay's
// group and fails when it cannot be made different.
func ensureLogDirGroupDiffers(t *testing.T, dir string, relayGid int) {
	t.Helper()
	groupOf := func() int {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat %s: %v", dir, err)
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatalf("stat of %s is %T, want *syscall.Stat_t", dir, info.Sys())
		}
		return int(st.Gid)
	}
	if groupOf() == relayGid {
		mustRun(t, "chgrp", "wheel", dir)
	}
	if got := groupOf(); got == relayGid {
		t.Fatalf("the log directory %s still has the relay group %d, so the files' group proves nothing", dir, relayGid)
	}
}

// relayConfigMarker returns the i-th unknown configuration key: a valid YAML
// key long enough that its error record alone fills much of the run log.
func relayConfigMarker(i int) string {
	return fmt.Sprintf("%s%04d", strings.Repeat("n", relayConfigMarkerBytes), i)
}

// writeRejectedRelayConfig writes a configuration whose only fault is an
// unknown key named marker, keeping the file's owner, group and mode, which the
// relay's watch requires.
func writeRejectedRelayConfig(t *testing.T, relayAddr, marker string) {
	t.Helper()
	content := fmt.Sprintf("relay:\n  address: %q\n  tls: self_signed\n  listen: %q\n  %s: 1\n", relayAddr, relayAddr, marker)
	tmp := filepath.Join(t.TempDir(), "relay.yaml")
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", tmp, err)
	}
	mustRun(t, "install", "-o", "root", "-g", "_peers-relay", "-m", "0640", tmp, relayConfigPath())
}

// addRelayDaemonEnvironment adds key to the relay daemon plist's existing
// EnvironmentVariables dictionary.
func addRelayDaemonEnvironment(t *testing.T, key, value string) {
	t.Helper()
	mustRun(t, "/usr/libexec/PlistBuddy", "-c", "Add :EnvironmentVariables:"+key+" string "+value, relayDaemonPlistPath)
}

// removeRelayRunLogFiles removes the run log and the generations this unit
// rotates, so the test starts from no file.
func removeRelayRunLogFiles(t *testing.T, path string) {
	t.Helper()
	for _, name := range []string{path, path + ".1", path + ".2", path + ".3", path + ".4"} {
		if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("removing %s: %v", name, err)
		}
	}
}

// waitForAnyRunLogEvent waits until the current run log or a kept generation
// carries marker. A later record can rotate the one carrying marker into a
// generation before the poll reads the current file.
func waitForAnyRunLogEvent(t *testing.T, marker string) {
	t.Helper()
	paths := []string{relayRunLogPath, relayRunLogPath + ".1", relayRunLogPath + ".2", relayRunLogPath + ".3"}
	dsutil.WaitFor(t, serviceStartBound, "the relay run log to carry "+marker, func() (bool, string) {
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil {
				continue
			}
			if strings.Contains(string(data), marker) {
				return true, ""
			}
		}
		return false, "the event is not in the current file or a kept generation yet"
	})
}

// assertRotatedRelayRunLog checks the file set the relay's writer keeps: the
// current file at most the cap and carrying the newest event, generations .1
// through .3 present, .4 absent, and every file with the current file's mode.
func assertRotatedRelayRunLog(t *testing.T, newest string) {
	t.Helper()
	current, err := os.Stat(relayRunLogPath)
	if err != nil {
		t.Fatalf("stat %s: %v", relayRunLogPath, err)
	}
	if current.Size() > relayRunLogCap {
		t.Errorf("%s is %d bytes, want at most the cap %d", relayRunLogPath, current.Size(), relayRunLogCap)
	}
	data, err := os.ReadFile(relayRunLogPath)
	if err != nil {
		t.Fatalf("reading %s: %v", relayRunLogPath, err)
	}
	if !strings.Contains(string(data), newest) {
		t.Errorf("the newest event %q is not in %s", newest, relayRunLogPath)
	}
	for _, generation := range []string{".1", ".2", ".3"} {
		info, err := os.Stat(relayRunLogPath + generation)
		if err != nil {
			t.Errorf("stat %s%s: %v", relayRunLogPath, generation, err)
			continue
		}
		if info.Mode().Perm() != current.Mode().Perm() {
			t.Errorf("%s%s has mode %#o, want the current file's %#o", relayRunLogPath, generation, info.Mode().Perm(), current.Mode().Perm())
		}
	}
	if _, err := os.Stat(relayRunLogPath + ".4"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s.4 exists, want no generation past .3", relayRunLogPath)
	}
}
