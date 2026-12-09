//go:build e2e_darwin

package darwinservice

import (
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
)

const (
	// reinstallCommandBound covers the worst case of the 20-second stop budget,
	// the 10-second bootstrap retry and the 20-second readiness wait, 50 seconds
	// in all, plus margin for a loaded runner.
	reinstallCommandBound = 75 * time.Second
)

// TestUserServiceReinstall checks that installing the user service while it
// runs replaces the running Broker.
func TestUserServiceReinstall(t *testing.T) {
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })

	reinstallRunningService(t, dsutil.UserDomain(t), installedBinary)
}

func reinstallRunningService(t *testing.T, domain, name string) {
	t.Helper()

	res := dsutil.RunWithinEnvProgram(t, reinstallCommandBound, nil, name, "peers-broker", "install")
	if res.ExitCode != 0 {
		t.Fatalf("first peers-broker install: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	first := waitForPID(t, domain, serviceStartBound)
	t.Logf("launchd started the first Broker with pid %d in %s", first, domain)

	if out, loaded := launchctlPrint(domain); loaded {
		t.Logf("before the reinstall, %s/%s is loaded:\n%s", domain, serviceLabel, out)
	} else {
		t.Logf("before the reinstall, %s/%s is not loaded:\n%s", domain, serviceLabel, out)
	}

	res = dsutil.RunWithinEnvProgram(t, reinstallCommandBound, nil, name, "peers-broker", "install")
	if res.ExitCode != 0 {
		out, loaded := launchctlPrint(domain)
		t.Fatalf("peers-broker install over the running service: exit %d\nstdout: %s\nstderr: %s\nlaunchctl print %s/%s (loaded=%t):\n%s",
			res.ExitCode, res.Stdout, res.Stderr, domain, serviceLabel, loaded, out)
	}
	second := waitForNewPID(t, domain, first, restartBound)
	t.Logf("the reinstall replaced pid %d with pid %d", first, second)

	status := dsutil.RunProgram(t, installedBinary, "peers-broker", "status")
	if status.ExitCode != 0 {
		t.Fatalf("peers-broker status after the reinstall: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, status.Stdout, status.Stderr)
	}
}
