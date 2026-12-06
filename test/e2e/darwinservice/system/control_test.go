//go:build e2e_darwin

package system

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
)

// TestSystemServiceControl checks that stopping, starting and restarting the
// system service each leave launchd's view as expected.
func TestSystemServiceControl(t *testing.T) {
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })

	if res := dsutil.Run(t, installedBinary, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	first := waitForPID(t, "system", serviceStartBound)

	res := dsutil.Run(t, installedBinary, "service", "stop")
	if res.ExitCode != 0 {
		t.Fatalf("service stop as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "The system-level Broker service has stopped.\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
	assertUnloaded(t, "system")
	dsutil.WaitFor(t, serviceStopBound, "the stopped system Broker process to exit", func() (bool, string) {
		return !dsutil.ProcessAlive(first), fmt.Sprintf("pid %d is still running", first)
	})
	if _, err := os.Stat(daemonPlist); err != nil {
		t.Errorf("plist %s after service stop: %v; stop must not remove it", daemonPlist, err)
	}

	res = dsutil.Run(t, installedBinary, "service", "start")
	if res.ExitCode != 0 {
		t.Fatalf("service start as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "The system-level Broker service has started.\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
	second := waitForNewPID(t, "system", first, serviceStartBound)

	res = dsutil.Run(t, installedBinary, "service", "restart")
	if res.ExitCode != 0 {
		t.Fatalf("service restart as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "The system-level Broker service has restarted.\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
	waitForNewPID(t, "system", second, restartBound)
}

// TestServiceControlNotInstalled checks the messages for a level without a
// service and for an account that only has the system installation.
func TestServiceControlNotInstalled(t *testing.T) {
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })

	t.Run("an account with only the system installation is told to use sudo", func(t *testing.T) {
		acct, reason := sysfixture.TestAccount()
		if reason != "" {
			t.Skip(reason)
		}
		t.Logf("dropping privileges to %s (uid %d, gid %d)", acct.Name, acct.UID, acct.GID)
		resetUserService(t, acct)
		t.Cleanup(func() { resetUserService(t, acct) })

		if res := dsutil.Run(t, installedBinary, "service", "install"); res.ExitCode != 0 {
			t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		waitForPID(t, "system", serviceStartBound)

		res := runAs(t, acct, installedBinary, "service", "start")
		if res.ExitCode != 1 {
			t.Fatalf("service start with only a system install: exit %d, want 1\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		for _, want := range []string{"no Broker service is installed at the user level", "but one is installed at the system level", "run it with sudo: sudo peers service start"} {
			if !strings.Contains(res.Stderr, want) {
				t.Errorf("stderr = %q, want it to contain %q", strings.TrimSpace(res.Stderr), want)
			}
		}

		if res := dsutil.Run(t, installedBinary, "service", "remove"); res.ExitCode != 0 {
			t.Fatalf("service remove as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		waitForGone(t, "system", serviceStopBound)
	})

	res := dsutil.Run(t, installedBinary, "service", "start")
	if res.ExitCode != 1 {
		t.Fatalf("service start as root with nothing installed: exit %d, want 1\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"no Broker service is installed at the system level", "install it with sudo peers service install"} {
		if !strings.Contains(res.Stderr, want) {
			t.Errorf("stderr = %q, want it to contain %q", strings.TrimSpace(res.Stderr), want)
		}
	}
}

// assertUnloaded checks that launchd no longer knows the service in domain,
// once rather than by polling: the service commands return only after the
// unload, so polling here would hide a missing wait.
func assertUnloaded(t *testing.T, domain string) {
	t.Helper()
	dsutil.AssertUnloaded(t, systemQuery, domain, serviceLabel)
}

func resetSystemService(t *testing.T) {
	t.Helper()
	// A failure to start the installed binary must not fail the cleanup.
	ignoreRun(installedBinary, "service", "remove")
	bootout("system")
	_ = os.Remove(daemonPlist)
}
