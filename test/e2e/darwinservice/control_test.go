//go:build e2e_darwin

package darwinservice

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	controlUserPort = "17448"
	// controlObservationWindow is three times launchd's 10-second
	// ThrottleInterval, so it covers three restart attempts.
	controlObservationWindow = 30 * time.Second
)

// TestUserServiceControl checks that stopping, starting and restarting the user
// service each leave launchd's view as expected.
func TestUserServiceControl(t *testing.T) {
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })

	domain := dsutil.UserDomain(t)
	dsutil.WriteUserConfig(t, "127.0.0.1:"+controlUserPort)
	if res := dsutil.Run(t, installedBinary, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("service install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	first := waitForPID(t, domain, serviceStartBound)
	plist := filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")

	res := dsutil.Run(t, installedBinary, "service", "stop")
	if res.ExitCode != 0 {
		t.Fatalf("service stop: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "The user-level Broker service has stopped.\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
	assertUnloaded(t, domain)
	dsutil.WaitFor(t, serviceStopBound, "the stopped Broker process to exit", func() (bool, string) {
		return !dsutil.ProcessAlive(first), fmt.Sprintf("pid %d is still running", first)
	})
	if _, err := os.Stat(plist); err != nil {
		t.Errorf("plist %s after service stop: %v; stop must not remove it", plist, err)
	}

	res = dsutil.Run(t, installedBinary, "service", "start")
	if res.ExitCode != 0 {
		t.Fatalf("service start: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "The user-level Broker service has started.\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
	second := waitForNewPID(t, domain, first, serviceStartBound)
	t.Logf("service start replaced pid %d with pid %d", first, second)

	res = dsutil.Run(t, installedBinary, "service", "restart")
	if res.ExitCode != 0 {
		t.Fatalf("service restart: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "The user-level Broker service has restarted.\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
	third := waitForNewPID(t, domain, second, restartBound)
	t.Logf("service restart replaced pid %d with pid %d", second, third)
}

// assertUnloaded checks that launchd no longer knows the service in domain,
// once rather than by polling: the service commands return only after the
// unload, so polling here would hide a missing wait.
func assertUnloaded(t *testing.T, domain string) {
	t.Helper()
	dsutil.AssertUnloaded(t, launchdQuery, domain, serviceLabel)
}

// TestUserServiceRestartWithoutPlist checks that restart refuses to unload a
// running service whose plist was deleted.
func TestUserServiceRestartWithoutPlist(t *testing.T) {
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })

	domain := dsutil.UserDomain(t)
	dsutil.WriteUserConfig(t, "127.0.0.1:"+controlUserPort)
	if res := dsutil.Run(t, installedBinary, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("service install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	pid := waitForPID(t, domain, serviceStartBound)
	plist := filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")
	if err := os.Remove(plist); err != nil {
		t.Fatalf("remove %s: %v", plist, err)
	}

	res := dsutil.Run(t, installedBinary, "service", "restart")
	if res.ExitCode != 1 {
		t.Fatalf("service restart without a plist: exit %d, want 1\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"plist", "service install"} {
		if !strings.Contains(res.Stderr, want) {
			t.Errorf("stderr = %q, want it to contain %q", strings.TrimSpace(res.Stderr), want)
		}
	}
	if got := launchdPID(domain); got != pid {
		t.Errorf("launchd pid = %d after the refused restart, want the unchanged %d", got, pid)
	}
	if !dsutil.ProcessAlive(pid) {
		t.Errorf("pid %d did not survive the refused restart", pid)
	}
}

// TestSystemServiceControl checks that stopping, starting and restarting the
// system service each leave launchd's view as expected.
func TestSystemServiceControl(t *testing.T) {
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })

	if res := dsutil.Run(t, "sudo", "-n", installedBinary, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	first := waitForPID(t, "system", serviceStartBound)

	res := dsutil.Run(t, "sudo", "-n", installedBinary, "service", "stop")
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

	res = dsutil.Run(t, "sudo", "-n", installedBinary, "service", "start")
	if res.ExitCode != 0 {
		t.Fatalf("service start as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "The system-level Broker service has started.\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
	second := waitForNewPID(t, "system", first, serviceStartBound)

	res = dsutil.Run(t, "sudo", "-n", installedBinary, "service", "restart")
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
	resetUserService(t)
	resetSystemService(t)
	t.Cleanup(func() {
		resetUserService(t)
		resetSystemService(t)
	})

	if res := dsutil.Run(t, "sudo", "-n", installedBinary, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, "system", serviceStartBound)

	res := dsutil.Run(t, installedBinary, "service", "start")
	if res.ExitCode != 1 {
		t.Fatalf("service start with only a system install: exit %d, want 1\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"no Broker service is installed at the user level", "but one is installed at the system level", "run it with sudo: sudo peers service start"} {
		if !strings.Contains(res.Stderr, want) {
			t.Errorf("stderr = %q, want it to contain %q", strings.TrimSpace(res.Stderr), want)
		}
	}

	if res := dsutil.Run(t, "sudo", "-n", installedBinary, "service", "remove"); res.ExitCode != 0 {
		t.Fatalf("service remove as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForGone(t, "system", serviceStopBound)

	res = dsutil.Run(t, "sudo", "-n", installedBinary, "service", "start")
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

// TestUserServiceControlDegraded checks that a start with the listen address
// taken leaves the service running degraded, reports it, and keeps its pid.
func TestUserServiceControlDegraded(t *testing.T) {
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })

	domain := dsutil.UserDomain(t)
	dsutil.WriteUserConfig(t, "127.0.0.1:"+controlUserPort)
	plist := filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")

	if res := dsutil.Run(t, installedBinary, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("service install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	assertProgramArguments(t, plist, installedBinary)
	pid := waitForPID(t, domain, serviceStartBound)

	if res := dsutil.Run(t, installedBinary, "service", "stop"); res.ExitCode != 0 {
		t.Fatalf("service stop: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForGone(t, domain, serviceStopBound)
	dsutil.WaitFor(t, serviceStopBound, "the stopped Broker process to exit", func() (bool, string) {
		return !dsutil.ProcessAlive(pid), fmt.Sprintf("pid %d is still running", pid)
	})

	listener, err := net.Listen("tcp", "127.0.0.1:"+controlUserPort)
	if err != nil {
		t.Fatalf("holding the user Broker's port: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	res := dsutil.Run(t, installedBinary, "service", "start")
	if res.ExitCode != 3 {
		t.Fatalf("service start with the port taken: exit %d, want 3\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	if want := "The user-level Broker service has started.\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
	status := dsutil.Run(t, installedBinary, "service", "status")
	if status.ExitCode != 0 {
		t.Fatalf("peers service status in local-only degradation: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	for _, want := range []string{"Broker: degraded (local only):", "Fix:"} {
		if !strings.Contains(status.Stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(status.Stdout), want)
		}
	}

	stable := waitForPID(t, domain, serviceStartBound)
	t.Logf("the degraded user Broker runs with pid %d", stable)
	harness.Consistently(t, controlObservationWindow, "launchd to keep the degraded Broker's pid", func() (bool, string) {
		current := launchdPID(domain)
		return current == stable, fmt.Sprintf("pid = %d, want the unchanged %d", current, stable)
	})
}
