//go:build e2e_darwin

package darwinservice

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	updateOldVersion = "0.1.0"
	updateNewVersion = "0.1.2"

	// updateNextEnvName is an environment entry only the next release's plist
	// templates carry, so launchd reporting it proves the rewritten definition is
	// the one loaded.
	updateNextEnvName  = "PEERS_E2E_POST_UPDATE"
	updateNextEnvValue = "next-format"

	// updateKeptEnvName is an environment entry the installed plist carries; the
	// rewrite must keep it.
	updateKeptEnvName  = "PEERS_E2E_USER_ENV"
	updateKeptEnvValue = "kept"

	// updateRestartBound follows launchd's default 10-second ThrottleInterval
	// plus the Broker's startup and readiness, matching restartBound.
	updateRestartBound = 30 * time.Second

	// updateCommandBound covers the 60-second version wait, the 30-second
	// post-update step and the service restart, so a stuck update fails with its
	// output instead of hanging the test.
	updateCommandBound = 180 * time.Second

	updateFailRewriteError = "the next release rewrote the service definition and then failed: e2e"
)

// TestREQUpdate009_LaunchDaemonRewrittenAndRestarted checks that a system update
// rewrites the loaded LaunchDaemon in the next release's format, keeps the
// environment the user added, and restarts the Broker on the new version.
func TestREQUpdate009_LaunchDaemonRewrittenAndRestarted(t *testing.T) {
	resetSystemService(t)
	preserveSystemFile(t, installedBinary)
	t.Cleanup(func() { resetSystemService(t) })
	logSystemBrokerOnFailure(t)

	old := harness.BuildBinaryVersion(t, updateOldVersion, "darwin", runtime.GOARCH, "peers_testenv")
	installRootBinary(t, old, installedBinary)
	next := buildNextRelease(t, updateNewVersion)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	if res := run(t, "sudo", "-n", installedBinary, "service", "install"); res.exitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", res.exitCode, res.stdout, res.stderr)
	}
	pid := waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateOldVersion)

	addDaemonEnvironment(t, updateKeptEnvName, updateKeptEnvValue)
	before := updateReadFile(t, daemonPlist)

	res := runWithin(t, updateCommandBound, "sudo", "-n", "env", updateAPIEnv(fake), installedBinary, "update", "--yes")
	combined := res.stdout + res.stderr
	if res.exitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.exitCode, res.stdout, res.stderr)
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
	waitForLaunchdArguments(t, "system", []string{installedBinary, "service", "run", "--allow-degraded"})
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

	old := harness.BuildBinaryVersion(t, updateOldVersion, "darwin", runtime.GOARCH, "peers_testenv")
	installRootBinary(t, old, installedBinary)
	next := buildNextRelease(t, updateNewVersion)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	if res := run(t, "sudo", "-n", installedBinary, "service", "install"); res.exitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", res.exitCode, res.stdout, res.stderr)
	}
	pid := waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateOldVersion)

	if res := run(t, "sudo", "-n", installedBinary, "service", "stop"); res.exitCode != 0 {
		t.Fatalf("service stop as root: exit %d\nstdout: %s\nstderr: %s", res.exitCode, res.stdout, res.stderr)
	}
	waitForGone(t, "system", serviceStopBound)
	waitFor(t, serviceStopBound, "the stopped Broker process to exit", func() (bool, string) {
		return !processAlive(pid), fmt.Sprintf("pid %d is still running", pid)
	})

	before := updateReadFile(t, daemonPlist)

	res := runWithin(t, updateCommandBound, "sudo", "-n", "env", updateAPIEnv(fake), installedBinary, "update", "--yes")
	combined := res.stdout + res.stderr
	if res.exitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.exitCode, res.stdout, res.stderr)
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

	if res := run(t, "sudo", "-n", installedBinary, "service", "start"); res.exitCode != 0 {
		t.Fatalf("service start as root: exit %d\nstdout: %s\nstderr: %s", res.exitCode, res.stdout, res.stderr)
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

	old := harness.BuildBinaryVersion(t, updateOldVersion, "darwin", runtime.GOARCH, "peers_testenv")
	installRootBinary(t, old, installedBinary)
	next := buildFailingNextRelease(t, updateNewVersion)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	if res := run(t, "sudo", "-n", installedBinary, "service", "install"); res.exitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", res.exitCode, res.stdout, res.stderr)
	}
	pid := waitForPID(t, "system", serviceStartBound)
	waitForSystemVersion(t, updateOldVersion)

	beforePlist := updateReadFile(t, daemonPlist)
	beforeHash := updateFileHash(t, installedBinary)

	res := runWithin(t, updateCommandBound, "sudo", "-n", "env", updateAPIEnv(fake), installedBinary, "update", "--yes")
	combined := res.stdout + res.stderr
	if res.exitCode == 0 {
		t.Fatalf("the update succeeded although the post-update step failed\nstdout:\n%s\nstderr:\n%s", res.stdout, res.stderr)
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
	if !processAlive(pid) {
		t.Errorf("pid %d did not survive the failed update", pid)
	}
	waitForSystemVersion(t, updateOldVersion)
	if out, loaded := launchctlPrint("system"); loaded {
		if env := launchdEnvironment(out); env[updateNextEnvName] != "" {
			t.Errorf("the loaded definition carries %s=%q after the rollback", updateNextEnvName, env[updateNextEnvName])
		}
	}
}

// TestREQUpdate009_UserLaunchAgentRestarted checks that a user update rewrites
// the LaunchAgent in the next release's format and restarts the Broker in the
// runner's graphical session.
func TestREQUpdate009_UserLaunchAgentRestarted(t *testing.T) {
	resetUserService(t)

	userBinary := copyUserUpdateBinary(t)
	t.Cleanup(func() { resetUserService(t) })
	next := buildNextRelease(t, updateNewVersion)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())

	if res := run(t, userBinary, "service", "install"); res.exitCode != 0 {
		t.Fatalf("service install: exit %d\nstdout: %s\nstderr: %s", res.exitCode, res.stdout, res.stderr)
	}
	domain := userDomain(t)
	pid := waitForPID(t, domain, serviceStartBound)
	waitForUserVersion(t, socket, updateOldVersion)

	plist := filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")
	before := updateReadFile(t, plist)

	res := runWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, userBinary, "update", "--yes")
	combined := res.stdout + res.stderr
	if res.exitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.exitCode, res.stdout, res.stderr)
	}
	for _, want := range []string{
		"Installed peers " + updateNewVersion + " at " + userBinary + ".",
		"Restarted the user-level Broker service; it runs peers " + updateNewVersion + ".",
	} {
		if !strings.Contains(combined, want) {
			t.Fatalf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if got := binaryVersion(t, userBinary); got != "peers "+updateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
	}

	waitForNewPID(t, domain, pid, updateRestartBound)
	waitForUserVersion(t, socket, updateNewVersion)
	waitForLaunchdArguments(t, domain, []string{userBinary, "service", "run", "--allow-degraded"})
	waitForLaunchdEnvironment(t, domain, updateNextEnvName, updateNextEnvValue)

	after := updateReadFile(t, plist)
	if after == before {
		t.Errorf("the plist %s was not rewritten", plist)
	}
	if !strings.Contains(after, updateNextEnvName) {
		t.Errorf("the rewritten plist %s does not carry %q:\n%s", plist, updateNextEnvName, after)
	}
}

func runWithin(t *testing.T, bound time.Duration, name string, args ...string) result {
	t.Helper()
	return runWithinEnv(t, bound, nil, name, args...)
}

func runWithinEnv(t *testing.T, bound time.Duration, env []string, name string, args ...string) result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()

	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(os.Environ(), env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := result{stdout: stdout.String(), stderr: stderr.String()}
	if err == nil {
		return res
	}
	if ctx.Err() != nil {
		t.Fatalf("running %s %v did not finish within %s\nstdout:\n%s\nstderr:\n%s",
			name, args, bound, res.stdout, res.stderr)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s %v: %v", name, args, err)
	}
	res.exitCode = exitErr.ExitCode()
	return res
}

func updateAPIEnv(fake *harness.FakeGitHub) string {
	return "PEERS_TEST_UPDATE_API=" + fake.URL()
}

func copyUserUpdateBinary(t *testing.T) string {
	t.Helper()
	old := harness.BuildBinaryVersion(t, updateOldVersion, "darwin", runtime.GOARCH, "peers_testenv")
	data, err := os.ReadFile(old)
	if err != nil {
		t.Fatalf("reading %s: %v", old, err)
	}
	dir := filepath.Join(os.Getenv("HOME"), "update-test")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	dst := filepath.Join(dir, "peers")
	if err := os.WriteFile(dst, data, 0o755); err != nil {
		t.Fatalf("writing %s: %v", dst, err)
	}
	if err := os.Chmod(dst, 0o755); err != nil {
		t.Fatalf("chmod %s: %v", dst, err)
	}
	t.Cleanup(func() { _ = os.Remove(dst) })
	return dst
}

func installRootBinary(t *testing.T, src, dst string) {
	t.Helper()
	if err := sudo("install", "-o", "root", "-g", "wheel", "-m", "0755", src, dst); err != nil {
		t.Fatalf("installing %s as %s: %v", src, dst, err)
	}
}

func addDaemonEnvironment(t *testing.T, key, value string) {
	t.Helper()
	const plistBuddy = "/usr/libexec/PlistBuddy"
	if err := sudo(plistBuddy, "-c", "Add :EnvironmentVariables dict", daemonPlist); err != nil {
		t.Fatalf("adding EnvironmentVariables to %s: %v", daemonPlist, err)
	}
	if err := sudo(plistBuddy, "-c", "Add :EnvironmentVariables:"+key+" string "+value, daemonPlist); err != nil {
		t.Fatalf("adding %s to %s: %v", key, daemonPlist, err)
	}
}

func binaryVersion(t *testing.T, path string) string {
	t.Helper()
	res := run(t, path, "--version")
	if res.exitCode != 0 {
		t.Fatalf("%s --version: exit %d\nstderr: %s", path, res.exitCode, res.stderr)
	}
	return strings.TrimSpace(res.stdout)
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
		if data, err := exec.Command("sudo", "-n", "cat", "/var/log/peers/broker.log").Output(); err == nil {
			t.Logf("system Broker log:\n%s", data)
		}
	})
}

func waitForSystemVersion(t *testing.T, want string) {
	t.Helper()
	waitFor(t, updateRestartBound, "the system Broker to report version "+want, func() (bool, string) {
		got, err := systemBrokerVersion()
		if err != nil {
			return false, err.Error()
		}
		return got == want, "the Broker reports " + got
	})
}

func systemBrokerVersion() (string, error) {
	binary, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("locating the test binary: %w", err)
	}
	cmd := exec.Command("sudo", "-n", "env", roleEnv+"="+systemUpdateStatusRole, binary)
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

func waitForUserVersion(t *testing.T, socket, want string) {
	t.Helper()
	waitFor(t, updateRestartBound, "the user Broker to report version "+want, func() (bool, string) {
		got, err := userBrokerVersion(socket)
		if err != nil {
			return false, err.Error()
		}
		return got == want, "the Broker reports " + got
	})
}

func userBrokerVersion(socket string) (string, error) {
	oracle, err := node.DialOracle(socket)
	if err != nil {
		return "", err
	}
	defer func() { _ = oracle.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := oracle.UpdateStatus(ctx)
	if err != nil {
		return "", err
	}
	return strings.TrimPrefix(resp.GetCurrentVersion(), "v"), nil
}

type updateSourceEdit struct {
	path        string
	original    string
	replacement string
}

// buildNextRelease builds version from this tree with plist templates that carry
// updateNextEnvName, which only the next release writes.
func buildNextRelease(t *testing.T, version string) string {
	t.Helper()
	return updateBuildOverlay(t, version,
		updateSourceEdit{
			path:        "internal/service/units.go",
			original:    "\t<key>Umask</key>\n\t<integer>18</integer>\n",
			replacement: "\t<key>Umask</key>\n\t<integer>18</integer>\n" + updatePlistEnvironmentBlock(updateNextEnvName, updateNextEnvValue),
		},
		updateSourceEdit{
			path:        "internal/service/units.go",
			original:    "\t<key>Umask</key>\n\t<integer>63</integer>\n\t<key>StandardOutPath</key>\n",
			replacement: "\t<key>Umask</key>\n\t<integer>63</integer>\n" + updatePlistEnvironmentBlock(updateNextEnvName, updateNextEnvValue) + "\t<key>StandardOutPath</key>\n",
		},
	)
}

// buildFailingNextRelease builds version with the next release's daemon format
// and a post-update step that rewrites the definition and then fails.
func buildFailingNextRelease(t *testing.T, version string) string {
	t.Helper()
	return updateBuildOverlay(t, version,
		updateSourceEdit{
			path:        "internal/service/units.go",
			original:    "\t<key>Umask</key>\n\t<integer>18</integer>\n",
			replacement: "\t<key>Umask</key>\n\t<integer>18</integer>\n" + updatePlistEnvironmentBlock(updateNextEnvName, updateNextEnvValue),
		},
		updateSourceEdit{
			path:        "internal/service/postupdate.go",
			original:    "\treturn nil\n}\n\nfunc rollBackRewrite(",
			replacement: "\treturn fmt.Errorf(\"" + updateFailRewriteError + "\")\n}\n\nfunc rollBackRewrite(",
		},
	)
}

func updatePlistEnvironmentBlock(name, value string) string {
	return "\t<key>EnvironmentVariables</key>\n\t<dict>\n\t\t<key>" + name + "</key>\n\t\t<string>" + value + "</string>\n\t</dict>\n"
}

// updateBuildOverlay builds version with the edited source files substituted for
// this build only; each edit must match exactly once so a tree change fails the
// build rather than producing an unmodified release.
func updateBuildOverlay(t *testing.T, version string, edits ...updateSourceEdit) string {
	t.Helper()
	root := harness.ModuleRoot(t)
	dir := t.TempDir()

	modified := make(map[string][]byte, len(edits))
	for _, edit := range edits {
		source := filepath.Join(root, edit.path)
		data, ok := modified[source]
		if !ok {
			var err error
			data, err = os.ReadFile(source)
			if err != nil {
				t.Fatalf("reading %s: %v", source, err)
			}
		}
		if got := strings.Count(string(data), edit.original); got != 1 {
			t.Fatalf("%s has %d matches of the text the next-version build replaces, want exactly 1", source, got)
		}
		modified[source] = []byte(strings.Replace(string(data), edit.original, edit.replacement, 1))
	}

	replace := make(map[string]string, len(modified))
	for source, data := range modified {
		modifiedPath := filepath.Join(dir, filepath.Base(source))
		if err := os.WriteFile(modifiedPath, data, 0o644); err != nil {
			t.Fatalf("writing the overlaid %s: %v", source, err)
		}
		replace[source] = modifiedPath
	}

	overlayPath := filepath.Join(dir, "overlay.json")
	overlay, err := json.Marshal(struct {
		Replace map[string]string `json:"Replace"`
	}{Replace: replace})
	if err != nil {
		t.Fatalf("encoding the build overlay: %v", err)
	}
	if err := os.WriteFile(overlayPath, overlay, 0o644); err != nil {
		t.Fatalf("writing the build overlay: %v", err)
	}
	return harness.BuildBinaryVersionOverlay(t, version, "darwin", runtime.GOARCH, overlayPath)
}

var launchdArgumentsPattern = regexp.MustCompile(`(?ms)^\s*arguments = \{\n(.*?)^\s*\}`)

// launchdEnvironmentPattern captures the environment block of launchctl print;
// the line must start with "environment", so the inherited and default
// environment blocks do not match.
var launchdEnvironmentPattern = regexp.MustCompile(`(?ms)^\s*environment = \{\n(.*?)^\s*\}`)

func waitForLaunchdArguments(t *testing.T, domain string, want []string) {
	t.Helper()
	waitFor(t, updateRestartBound, "launchd to load the rewritten ProgramArguments", func() (bool, string) {
		out, loaded := launchctlPrint(domain)
		if !loaded {
			return false, "the job is not loaded"
		}
		got := launchdArguments(out)
		return slices.Equal(got, want), fmt.Sprintf("arguments = %q", got)
	})
}

func launchdArguments(out string) []string {
	match := launchdArgumentsPattern.FindStringSubmatch(out)
	if match == nil {
		return nil
	}
	var args []string
	for _, line := range strings.Split(match[1], "\n") {
		if line = strings.TrimSpace(line); line != "" {
			args = append(args, line)
		}
	}
	return args
}

func launchdEnvironment(out string) map[string]string {
	match := launchdEnvironmentPattern.FindStringSubmatch(out)
	if match == nil {
		return nil
	}
	env := map[string]string{}
	for _, line := range strings.Split(match[1], "\n") {
		name, value, ok := strings.Cut(strings.TrimSpace(line), " => ")
		if ok {
			env[name] = value
		}
	}
	return env
}

func waitForLaunchdEnvironment(t *testing.T, domain, name, want string) {
	t.Helper()
	waitFor(t, updateRestartBound, "launchd to load "+name+"="+want, func() (bool, string) {
		out, loaded := launchctlPrint(domain)
		if !loaded {
			return false, "the job is not loaded"
		}
		env := launchdEnvironment(out)
		return env[name] == want, fmt.Sprintf("%s = %q", name, env[name])
	})
}
