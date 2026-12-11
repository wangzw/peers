//go:build e2e_darwin

package darwinservice

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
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

	// updateKeptEnvName is an environment entry the test adds to the installed
	// LaunchAgent; a rewrite must keep it.
	updateKeptEnvName  = "PEERS_E2E_USER_ENV"
	updateKeptEnvValue = "kept"

	// updateRestartBound follows launchd's default 10-second ThrottleInterval
	// plus the Broker's startup and readiness, matching restartBound.
	updateRestartBound = 30 * time.Second

	// updateCommandBound covers the 60-second version wait, the 30-second
	// post-update step and the service restart, so a stuck update fails with its
	// output instead of hanging the test.
	updateCommandBound = 180 * time.Second
)

// TestREQUpdate009_UserLaunchAgentRestarted checks that a user update rewrites
// the LaunchAgent in the next release's format, keeps the environment entry the
// user added, and restarts the Broker in the runner's graphical session.
func TestREQUpdate009_UserLaunchAgentRestarted(t *testing.T) {
	resetUserService(t)

	userBinary := copyUserUpdateBinary(t)
	t.Cleanup(func() { resetUserService(t) })
	next := buildNextRelease(t, updateNewVersion)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())

	if res := dsutil.RunProgram(t, userBinary, progname.Broker, "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	domain := dsutil.UserDomain(t)
	pid := waitForPID(t, domain, serviceStartBound)
	waitForUserVersion(t, socket, updateOldVersion)

	plist := userBrokerPlistPath()
	addUserAgentEnvironment(t, plist, updateKeptEnvName, updateKeptEnvValue)
	before := updateReadFile(t, plist)

	res := dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, userBinary, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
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
	waitForLaunchdArguments(t, domain, []string{progname.Path(userBinary, progname.Broker), "run", "--allow-degraded"})
	waitForLaunchdEnvironment(t, domain, updateNextEnvName, updateNextEnvValue)
	waitForLaunchdEnvironment(t, domain, updateKeptEnvName, updateKeptEnvValue)

	after := updateReadFile(t, plist)
	if after == before {
		t.Errorf("the plist %s was not rewritten", plist)
	}
	for _, want := range []string{updateNextEnvName, updateKeptEnvName} {
		if !strings.Contains(after, want) {
			t.Errorf("the rewritten plist %s does not carry %q:\n%s", plist, want, after)
		}
	}
}

// addUserAgentEnvironment adds an environment entry to the account's LaunchAgent
// with PlistBuddy, as the user who owns it.
func addUserAgentEnvironment(t *testing.T, path, key, value string) {
	t.Helper()

	const plistBuddy = "/usr/libexec/PlistBuddy"
	if err := exec.Command(plistBuddy, "-c", "Print :EnvironmentVariables", path).Run(); err != nil {
		if out, err := exec.Command(plistBuddy, "-c", "Add :EnvironmentVariables dict", path).CombinedOutput(); err != nil {
			t.Fatalf("adding EnvironmentVariables to %s: %v: %s", path, err, out)
		}
	}
	if out, err := exec.Command(plistBuddy, "-c", "Add :EnvironmentVariables:"+key+" string "+value, path).CombinedOutput(); err != nil {
		t.Fatalf("adding %s to %s: %v: %s", key, path, err, out)
	}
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

func waitForUserVersion(t *testing.T, socket, want string) {
	t.Helper()
	dsutil.WaitFor(t, updateRestartBound, "the user Broker to report version "+want, func() (bool, string) {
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

// nextReleaseEdits makes the next release's LaunchAgent templates carry
// updateNextEnvName, which only the next release writes: the Broker's agent, the
// relay's agent and, for completeness, the Broker's daemon.
var nextReleaseEdits = []updateSourceEdit{
	{
		path:        "internal/service/units.go",
		original:    "\t\t<key>PEERS_RUN_LOG</key>\n\t\t<string>/var/log/peers/broker.log</string>\n",
		replacement: "\t\t<key>PEERS_RUN_LOG</key>\n\t\t<string>/var/log/peers/broker.log</string>\n" + updatePlistEnvironmentEntry(updateNextEnvName, updateNextEnvValue),
	},
	{
		path: "internal/service/units.go",
		original: "\t<key>Umask</key>\n\t<integer>63</integer>\n" +
			"\t<key>StandardOutPath</key>\n\t<string>%s</string>\n" +
			"\t<key>StandardErrorPath</key>\n\t<string>%s</string>\n" +
			"\t<key>EnvironmentVariables</key>\n\t<dict>\n",
		replacement: "\t<key>Umask</key>\n\t<integer>63</integer>\n" +
			"\t<key>StandardOutPath</key>\n\t<string>%s</string>\n" +
			"\t<key>StandardErrorPath</key>\n\t<string>%s</string>\n" +
			"\t<key>EnvironmentVariables</key>\n\t<dict>\n" + updatePlistEnvironmentEntry(updateNextEnvName, updateNextEnvValue),
	},
	relayAgentMarkerEdit,
}

// relayAgentMarkerEdit adds updateNextEnvName to the user relay LaunchAgent
// template; its HardResourceLimits block precedes the log paths only there.
var relayAgentMarkerEdit = updateSourceEdit{
	path: "internal/service/units.go",
	original: "\t<key>HardResourceLimits</key>\n\t<dict>\n" +
		"\t\t<key>NumberOfFiles</key>\n\t\t<integer>65536</integer>\n" +
		"\t</dict>\n" +
		"\t<key>StandardOutPath</key>\n\t<string>%s</string>\n" +
		"\t<key>StandardErrorPath</key>\n\t<string>%s</string>\n" +
		"\t<key>EnvironmentVariables</key>\n\t<dict>\n",
	replacement: "\t<key>HardResourceLimits</key>\n\t<dict>\n" +
		"\t\t<key>NumberOfFiles</key>\n\t\t<integer>65536</integer>\n" +
		"\t</dict>\n" +
		"\t<key>StandardOutPath</key>\n\t<string>%s</string>\n" +
		"\t<key>StandardErrorPath</key>\n\t<string>%s</string>\n" +
		"\t<key>EnvironmentVariables</key>\n\t<dict>\n" + updatePlistEnvironmentEntry(updateNextEnvName, updateNextEnvValue),
}

// buildNextRelease builds version from this tree with plist templates that carry
// updateNextEnvName, which only the next release writes.
func buildNextRelease(t *testing.T, version string) string {
	t.Helper()
	return updateBuildOverlay(t, version, nextReleaseEdits...)
}

func updatePlistEnvironmentEntry(name, value string) string {
	return "\t\t<key>" + name + "</key>\n\t\t<string>" + value + "</string>\n"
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

func waitForLaunchdArguments(t *testing.T, domain string, want []string) {
	t.Helper()
	dsutil.WaitForArguments(t, dsutil.LaunchctlPrint, domain, serviceLabel,
		"launchd to load the rewritten ProgramArguments", want, updateRestartBound)
}

func waitForLaunchdEnvironment(t *testing.T, domain, name, want string) {
	t.Helper()
	dsutil.WaitForEnvironment(t, dsutil.LaunchctlPrint, domain, serviceLabel, name, want, updateRestartBound)
}
