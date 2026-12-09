//go:build e2e_darwin

package system

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	updateOldVersion = sysfixture.OldVersion
	updateNewVersion = sysfixture.NewVersion

	// updateNextEnvName is an environment entry only the next release's plist
	// templates carry, so launchd reporting it proves the rewritten definition is
	// the one loaded.
	updateNextEnvName  = sysfixture.NextEnvName
	updateNextEnvValue = sysfixture.NextEnvValue

	// updateKeptEnvName is an environment entry the installed plist carries; the
	// rewrite must keep it.
	updateKeptEnvName  = "PEERS_E2E_USER_ENV"
	updateKeptEnvValue = "kept"

	// updateFailRewriteError is the error the failing next release returns after
	// rewriting the service definition.
	updateFailRewriteError = sysfixture.FailRewriteError

	// updateRestartBound follows launchd's default 10-second ThrottleInterval
	// plus the Broker's startup and readiness, matching restartBound.
	updateRestartBound = 30 * time.Second

	// updateCommandBound covers the 60-second version wait, the 30-second
	// post-update step and the service restart, so a stuck update fails with its
	// output instead of hanging the test.
	updateCommandBound = 180 * time.Second
)

// TestREQUpdate009_LaunchDaemonRewrittenAndRestarted checks that a system update
// rewrites the loaded LaunchDaemon in the next release's format, keeps the
// environment the user added, and restarts the Broker on the new version.
func TestREQUpdate009_LaunchDaemonRewrittenAndRestarted(t *testing.T) {
	resetSystemService(t)
	preserveSystemFile(t, installedBinary)
	t.Cleanup(func() { resetSystemService(t) })
	logSystemBrokerOnFailure(t)

	old := fixturePath(t, sysfixture.OldRelease)
	installRootBinary(t, old, installedBinary)
	next := fixturePath(t, sysfixture.NextRelease)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	if res := dsutil.RunProgram(t, installedBinary, "peers-broker", "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	pid := waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateOldVersion)

	addDaemonEnvironment(t, updateKeptEnvName, updateKeptEnvValue)
	before := updateReadFile(t, daemonPlist)

	res := runUpdate(t, updateCommandBound, fake)
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"Installed peers " + updateNewVersion + " at " + installedBinary + ".",
		"Restarted the system-level Broker service; it runs peers " + updateNewVersion + ".",
	} {
		if !strings.Contains(combined, want) {
			t.Fatalf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if fake.Downloads() == 0 {
		t.Errorf("the update succeeded without downloading the release from the fake API")
	}
	if got := binaryVersion(t, installedBinary); got != "peers "+updateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
	}

	waitForSystemVersion(t, updateNewVersion)
	waitForNewPID(t, "system", pid, updateRestartBound)
	waitForLaunchdArguments(t, "system", []string{progname.Path(installedBinary, progname.Broker), "run", "--allow-degraded"})
	waitForLaunchdEnvironment(t, "system", updateNextEnvName, updateNextEnvValue)
	waitForLaunchdEnvironment(t, "system", updateKeptEnvName, updateKeptEnvValue)

	after := updateReadFile(t, daemonPlist)
	if after == before {
		t.Errorf("the plist %s was not rewritten", daemonPlist)
	}
	for _, want := range []string{updateNextEnvName, updateKeptEnvName} {
		if !strings.Contains(after, want) {
			t.Errorf("the rewritten plist %s does not carry %q:\n%s", daemonPlist, want, after)
		}
	}
}

// TestREQUpdate009_StoppedLaunchDaemonRunsNewPlistWhenStarted checks that an
// update of a stopped LaunchDaemon leaves it stopped, rewrites its plist, and
// starts the new version with the new plist when the service starts.
func TestREQUpdate009_StoppedLaunchDaemonRunsNewPlistWhenStarted(t *testing.T) {
	resetSystemService(t)
	preserveSystemFile(t, installedBinary)
	t.Cleanup(func() { resetSystemService(t) })
	logSystemBrokerOnFailure(t)

	old := fixturePath(t, sysfixture.OldRelease)
	installRootBinary(t, old, installedBinary)
	next := fixturePath(t, sysfixture.NextRelease)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	if res := dsutil.RunProgram(t, installedBinary, "peers-broker", "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	pid := waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateOldVersion)

	if res := dsutil.RunProgram(t, installedBinary, "peers-broker", "stop"); res.ExitCode != 0 {
		t.Fatalf("peers-broker stop as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForGone(t, "system", serviceStopBound)
	dsutil.WaitFor(t, serviceStopBound, "the stopped Broker process to exit", func() (bool, string) {
		return !dsutil.ProcessAlive(pid), fmt.Sprintf("pid %d is still running", pid)
	})

	before := updateReadFile(t, daemonPlist)

	res := runUpdate(t, updateCommandBound, fake)
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"Installed peers " + updateNewVersion + " at " + installedBinary + ".",
		"The system-level Broker service is not running and was not started; it runs peers " + updateNewVersion + " when next started.",
	} {
		if !strings.Contains(combined, want) {
			t.Fatalf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if got := binaryVersion(t, installedBinary); got != "peers "+updateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
	}
	if got := launchdPID("system"); got != 0 {
		t.Fatalf("launchd still runs the stopped service with pid %d after the update", got)
	}
	after := updateReadFile(t, daemonPlist)
	if after == before {
		t.Errorf("the plist %s was not rewritten", daemonPlist)
	}
	if !strings.Contains(after, updateNextEnvName) {
		t.Errorf("the rewritten plist %s does not carry %q:\n%s", daemonPlist, updateNextEnvName, after)
	}

	if res := dsutil.RunProgram(t, installedBinary, "peers-broker", "start"); res.ExitCode != 0 {
		t.Fatalf("peers-broker start as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateNewVersion)
	waitForLaunchdEnvironment(t, "system", updateNextEnvName, updateNextEnvValue)
}

// TestREQUpdate011_FailedPostUpdateRestoresLaunchDaemon checks that a post-update
// step that rewrites the plist and then fails restores the old plist and binary
// and leaves the old Broker running.
func TestREQUpdate011_FailedPostUpdateRestoresLaunchDaemon(t *testing.T) {
	resetSystemService(t)
	preserveSystemFile(t, installedBinary)
	t.Cleanup(func() { resetSystemService(t) })
	logSystemBrokerOnFailure(t)

	old := fixturePath(t, sysfixture.OldRelease)
	installRootBinary(t, old, installedBinary)
	next := fixturePath(t, sysfixture.FailingNextRelease)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	if res := dsutil.RunProgram(t, installedBinary, "peers-broker", "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	pid := waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateOldVersion)

	beforePlist := updateReadFile(t, daemonPlist)
	beforeHash := updateFileHash(t, installedBinary)

	res := runUpdate(t, updateCommandBound, fake)
	combined := res.Stdout + res.Stderr
	if res.ExitCode == 0 {
		t.Fatalf("the update succeeded although the post-update step failed\nstdout:\n%s\nstderr:\n%s", res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"the post-update step failed",
		updateFailRewriteError,
		"Rolled back to peers " + updateOldVersion + ": the binary and the service definitions were restored.",
	} {
		if !strings.Contains(combined, want) {
			t.Fatalf("the failure output does not contain %q:\n%s", want, combined)
		}
	}
	if strings.Contains(combined, "Installed peers "+updateNewVersion) {
		t.Fatalf("the failed update printed a success line:\n%s", combined)
	}

	if got := updateFileHash(t, installedBinary); got != beforeHash {
		t.Fatalf("the binary at %s changed after the failed update", installedBinary)
	}
	if got := binaryVersion(t, installedBinary); got != "peers "+updateOldVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateOldVersion)
	}
	if got := updateReadFile(t, daemonPlist); got != beforePlist {
		t.Fatalf("the plist was not restored after the failed post-update step\nbefore:\n%s\nafter:\n%s", beforePlist, got)
	}
	if got := launchdPID("system"); got != pid {
		t.Fatalf("launchd reports pid %d after the failed update, want the unchanged %d", got, pid)
	}
	if !dsutil.ProcessAlive(pid) {
		t.Errorf("pid %d did not survive the failed update", pid)
	}
	waitForSystemVersion(t, updateOldVersion)
	if out, loaded := launchctlPrint("system"); loaded {
		if env := dsutil.LaunchdEnvironment(out); env[updateNextEnvName] != "" {
			t.Errorf("the loaded definition carries %s=%q after the rollback", updateNextEnvName, env[updateNextEnvName])
		}
	}
}

func fixturePath(t *testing.T, name string) string {
	t.Helper()
	path, err := sysfixture.Path(name)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return path
}

func runUpdate(t *testing.T, bound time.Duration, fake *harness.FakeGitHub) dsutil.Result {
	t.Helper()
	return dsutil.RunWithinEnv(t, bound, []string{updateAPIEnv(fake)}, installedBinary, "update", "--yes")
}

func updateAPIEnv(fake *harness.FakeGitHub) string {
	return "PEERS_TEST_UPDATE_API=" + fake.URL()
}

func installRootBinary(t *testing.T, src, dst string) {
	t.Helper()
	mustRun(t, "install", "-o", "root", "-g", "wheel", "-m", "0755", src, dst)
}

func addDaemonEnvironment(t *testing.T, key, value string) {
	t.Helper()
	const plistBuddy = "/usr/libexec/PlistBuddy"
	// PlistBuddy refuses to add a dictionary that exists, and a definition this
	// binary wrote already carries PEERS_RUN_LOG in one.
	if err := exec.Command(plistBuddy, "-c", "Print :EnvironmentVariables", daemonPlist).Run(); err != nil {
		mustRun(t, plistBuddy, "-c", "Add :EnvironmentVariables dict", daemonPlist)
	}
	mustRun(t, plistBuddy, "-c", "Add :EnvironmentVariables:"+key+" string "+value, daemonPlist)
}

func binaryVersion(t *testing.T, path string) string {
	t.Helper()
	res := dsutil.Run(t, path, "--version")
	if res.ExitCode != 0 {
		t.Fatalf("%s --version: exit %d\nstderr: %s", path, res.ExitCode, res.Stderr)
	}
	return strings.TrimSpace(res.Stdout)
}

func updateReadFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}

func updateFileHash(t *testing.T, path string) string {
	t.Helper()
	sum := sha256.Sum256([]byte(updateReadFile(t, path)))
	return hex.EncodeToString(sum[:])
}

func logSystemBrokerOnFailure(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		if data, err := os.ReadFile("/var/log/peers/broker.log"); err == nil {
			t.Logf("system Broker log:\n%s", data)
		}
	})
}

func waitForSystemVersion(t *testing.T, want string) {
	t.Helper()
	dsutil.WaitFor(t, updateRestartBound, "the system Broker to report version "+want, func() (bool, string) {
		got, err := systemBrokerVersion()
		if err != nil {
			return false, err.Error()
		}
		return got == want, "the Broker reports " + got
	})
}

func systemBrokerVersion() (string, error) {
	cmd := exec.Command(e2eBinary, systemUpdateStatusRole)
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return "", fmt.Errorf("system-update-status: %w: %s", err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return "", fmt.Errorf("system-update-status: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func waitForLaunchdArguments(t *testing.T, domain string, want []string) {
	t.Helper()
	dsutil.WaitForArguments(t, systemQuery, domain, serviceLabel,
		"launchd to load the rewritten ProgramArguments", want, updateRestartBound)
}

func waitForLaunchdEnvironment(t *testing.T, domain, name, want string) {
	t.Helper()
	dsutil.WaitForEnvironment(t, systemQuery, domain, serviceLabel, name, want, updateRestartBound)
}
