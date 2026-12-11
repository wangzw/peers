//go:build e2e_darwin

package system

import (
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// systemUpdateWait shortens the update's wait for a restarted service to
	// report the new version; the wait-timeout release delays its status record
	// past it.
	systemUpdateWait     = "15s"
	systemUpdateWaitText = "15 seconds"
)

// TestREQUpdate035_SystemWaitTimeoutRollsBack checks REQ-update-035 at the system
// level, where it runs as root (REQ-update-038): a relay that keeps its old
// status past the shortened wait fails the update, which states the wait and
// restores the binary and both daemon plists.
func TestREQUpdate035_SystemWaitTimeoutRollsBack(t *testing.T) {
	resetSystemService(t)
	preserveSystemFile(t, installedBinary)
	t.Cleanup(func() { resetSystemService(t) })
	logSystemBrokerOnFailure(t)

	installOldRelease(t)
	if res := dsutil.RunProgram(t, installedBinary, progname.Broker, "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateOldVersion)
	fingerprint := installRunningSystemRelay(t)
	brokerBefore := updateReadFile(t, daemonPlist)
	relayBefore := updateReadFile(t, relayDaemonPlistPath)

	next := fixturePath(t, sysfixture.RelaySlowNextRelease)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	env := []string{updateAPIEnv(fake), "PEERS_TEST_UPDATE_WAIT=" + systemUpdateWait}
	res := dsutil.RunWithinEnv(t, updateCommandBound, env, installedBinary, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 1 {
		t.Fatalf("peers update --yes with a relay that misses the wait: exit %d, want 1\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	if strings.Contains(combined, "Installed peers ") {
		t.Errorf("the failed update printed a success line:\n%s", combined)
	}
	for _, want := range []string{
		"the system-level relay service did not report peers " + updateNewVersion + " within " + systemUpdateWaitText,
		"Rolled back to peers " + updateOldVersion + ": the binary and the service definitions were restored; " +
			"the system-level Broker service and the system-level relay service run peers " + updateOldVersion + " again.",
	} {
		if !strings.Contains(combined, want) {
			t.Errorf("the update output does not contain %q:\n%s", want, combined)
		}
	}

	if got := binaryVersion(t, installedBinary); got != "peers "+updateOldVersion {
		t.Errorf("the installed binary reports %q after the rollback, want %q", got, "peers "+updateOldVersion)
	}
	if got := updateReadFile(t, daemonPlist); got != brokerBefore {
		t.Errorf("the Broker plist was not restored after the failed update\nbefore:\n%s\nafter:\n%s", brokerBefore, got)
	}
	if got := updateReadFile(t, relayDaemonPlistPath); got != relayBefore {
		t.Errorf("the relay plist was not restored after the failed update\nbefore:\n%s\nafter:\n%s", relayBefore, got)
	}

	waitForSystemVersion(t, updateOldVersion)
	waitRelayRunning(t, updateOldVersion, fingerprint)
	if out, loaded := systemQuery("system", serviceLabel); !loaded {
		t.Errorf("launchd does not know the system Broker service after the rollback")
	} else if env := dsutil.LaunchdEnvironment(out); env[updateNextEnvName] != "" {
		t.Errorf("launchd loaded the next version's Broker plist (%s=%q) despite the rollback",
			updateNextEnvName, env[updateNextEnvName])
	}
	if out, loaded := relayLaunchctlPrint("system"); !loaded {
		t.Errorf("launchd does not know the system relay service after the rollback")
	} else if env := dsutil.LaunchdEnvironment(out); env[relayNextEnvName] != "" {
		t.Errorf("launchd loaded the next version's relay plist (%s=%q) despite the rollback",
			relayNextEnvName, env[relayNextEnvName])
	}
}
