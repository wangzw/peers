//go:build e2e_darwin

package system

import (
	"errors"
	"os"
	"testing"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
)

// TestSystemService checks that installing the system service starts it under
// launchd, that launchd restarts it after a kill, and that uninstall removes it.
func TestSystemService(t *testing.T) {
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })

	res := dsutil.Run(t, "sudo", "-n", installedBinary, "service", "install")
	if res.ExitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	if _, err := os.Stat(daemonPlist); err != nil {
		t.Fatalf("plist %s after install: %v", daemonPlist, err)
	}
	assertProgramArguments(t, daemonPlist, installedBinary)

	pid := waitForPID(t, "system", serviceStartBound)
	t.Logf("launchd started the system Broker with pid %d", pid)

	killPID(t, pid)
	restarted := waitForNewPID(t, "system", pid, restartBound)
	t.Logf("launchd restarted the system Broker with pid %d", restarted)

	res = dsutil.Run(t, "sudo", "-n", installedBinary, "service", "remove")
	if res.ExitCode != 0 {
		t.Fatalf("service remove as root: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForGone(t, "system", serviceStopBound)
	if dsutil.ProcessAlive(restarted) {
		t.Errorf("pid %d still runs after uninstall", restarted)
	}
	if _, err := os.Stat(daemonPlist); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("plist %s still exists after uninstall: %v", daemonPlist, err)
	}
}

// assertProgramArguments checks that the plist starts binary with
// "service run --allow-degraded".
func assertProgramArguments(t *testing.T, path, binary string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	dsutil.AssertProgramArguments(t, path, data, []string{binary, "service", "run", "--allow-degraded"})
}
