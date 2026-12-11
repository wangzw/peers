//go:build e2e_darwin

package darwinservice

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQUpdate009_UserRelayLaunchAgentUpdated checks REQ-update-009 at the user
// level on macOS with the Broker and the relay running: the update rewrites both
// LaunchAgents in the next release's format and restarts both services on the
// new version.
func TestREQUpdate009_UserRelayLaunchAgentUpdated(t *testing.T) {
	userBinary := copyUserUpdateBinary(t)
	startUserUpdateServices(t, userBinary)
	domain := dsutil.UserDomain(t)
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())

	brokerLink := progname.Path(userBinary, progname.Broker)
	relayLink := progname.Path(userBinary, progname.Relay)

	next := buildNextRelease(t, updateNewVersion)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	res := dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, userBinary, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"Installed peers " + updateNewVersion + " at " + userBinary + ".",
		"Restarted the user-level Broker service; it runs peers " + updateNewVersion + ".",
		"Restarted the user-level relay service; it runs peers " + updateNewVersion + ".",
	} {
		if !strings.Contains(combined, want) {
			t.Errorf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if strings.Contains(combined, "Rolled back") {
		t.Fatalf("the update rolled back:\n%s", combined)
	}
	if got := binaryVersion(t, userBinary); got != "peers "+updateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
	}

	waitForUserVersion(t, socket, updateNewVersion)
	waitRelayRunning(t, updateNewVersion, "")
	waitForLaunchdEnvironment(t, domain, updateNextEnvName, updateNextEnvValue)
	dsutil.WaitForEnvironment(t, dsutil.LaunchctlPrint, domain, relayServiceLabel,
		updateNextEnvName, updateNextEnvValue, updateRestartBound)

	brokerPlist := userBrokerPlistPath()
	relayPlist := relayAgentPlistPath()
	for _, path := range []string{brokerPlist, relayPlist} {
		if data := updateReadFile(t, path); !strings.Contains(data, updateNextEnvName) {
			t.Errorf("the rewritten plist %s does not carry %q:\n%s", path, updateNextEnvName, data)
		}
	}
	dsutil.AssertProgramArguments(t, brokerPlist, []byte(updateReadFile(t, brokerPlist)),
		[]string{brokerLink, "run", "--allow-degraded"})
	dsutil.AssertProgramArguments(t, relayPlist, []byte(updateReadFile(t, relayPlist)),
		[]string{relayLink, "run"})
}

// TestREQUpdate009_UserRelayRunsWhileBrokerStopped checks REQ-update-009 at the
// user level on macOS with the Broker stopped and the relay running: the update
// restarts the relay on the new version with the rewritten LaunchAgent and
// leaves the Broker stopped; starting the Broker afterwards runs the new version
// with the rewritten LaunchAgent.
func TestREQUpdate009_UserRelayRunsWhileBrokerStopped(t *testing.T) {
	userBinary := copyUserUpdateBinary(t)
	startUserUpdateServices(t, userBinary)
	domain := dsutil.UserDomain(t)
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())

	if res := dsutil.RunProgram(t, userBinary, progname.Broker, "stop"); res.ExitCode != 0 {
		t.Fatalf("peers-broker stop: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForGone(t, domain, serviceStopBound)
	relayBefore := relayPID(domain)

	next := buildNextRelease(t, updateNewVersion)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	res := dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, userBinary, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"Installed peers " + updateNewVersion + " at " + userBinary + ".",
		"The user-level Broker service is not running and was not started; it runs peers " + updateNewVersion + " when next started.",
		"Restarted the user-level relay service; it runs peers " + updateNewVersion + ".",
	} {
		if !strings.Contains(combined, want) {
			t.Errorf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if got := binaryVersion(t, userBinary); got != "peers "+updateNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
	}

	waitRelayRunning(t, updateNewVersion, "")
	if pid := relayPID(domain); pid == 0 || pid == relayBefore {
		t.Errorf("the relay pid is %d after the update, want a new process replacing %d", pid, relayBefore)
	}
	dsutil.WaitForEnvironment(t, dsutil.LaunchctlPrint, domain, relayServiceLabel,
		updateNextEnvName, updateNextEnvValue, updateRestartBound)
	if data := updateReadFile(t, relayAgentPlistPath()); !strings.Contains(data, updateNextEnvName) {
		t.Errorf("the rewritten relay plist does not carry %q:\n%s", updateNextEnvName, data)
	}
	if pid := launchdPID(domain); pid != 0 {
		t.Errorf("the update started the stopped Broker service with pid %d", pid)
	}

	if res := dsutil.RunProgram(t, userBinary, progname.Broker, "start"); res.ExitCode != 0 {
		t.Fatalf("peers-broker start after the update: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, domain, serviceStartBound)
	waitForUserVersion(t, socket, updateNewVersion)
	waitForLaunchdEnvironment(t, domain, updateNextEnvName, updateNextEnvValue)
}

// startUserUpdateServices resets the account's user services and installs
// binary's Broker and relay services with the relay configured to serve. It
// returns the relay's address.
func startUserUpdateServices(t *testing.T, binary string) string {
	t.Helper()

	resetUserService(t)
	resetRelayService(t)
	t.Cleanup(func() { resetRelayService(t) })
	t.Cleanup(func() { resetUserService(t) })

	domain := dsutil.UserDomain(t)
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	dsutil.WriteUserConfig(t, dsutil.FreeLoopbackAddr(t))
	if res := dsutil.RunProgram(t, binary, progname.Broker, "install"); res.ExitCode != 0 {
		t.Fatalf("peers-broker install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, domain, serviceStartBound)
	waitForUserVersion(t, socket, updateOldVersion)

	relayAddr := dsutil.FreeLoopbackAddr(t)
	writeUserUpdateRelayConfig(t, relayAddr)
	if res := dsutil.RunProgram(t, binary, progname.Relay, "install"); res.ExitCode != 0 {
		t.Fatalf("peers-relay install: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if status := waitRelayRunning(t, updateOldVersion, ""); status.Listen != relayAddr {
		t.Fatalf("the relay listens on %q, want the configured %q", status.Listen, relayAddr)
	}
	return relayAddr
}

// userBrokerPlistPath is the account's Broker LaunchAgent.
func userBrokerPlistPath() string {
	return filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")
}

// writeUserUpdateRelayConfig writes the user relay configuration with the
// address Brokers use, the same address as its listener, the self-signed TLS
// mode, and the update check off so the test reaches no network.
func writeUserUpdateRelayConfig(t *testing.T, listen string) {
	t.Helper()

	content := fmt.Sprintf("relay:\n  address: %q\n  tls: self_signed\n  listen: %q\nupdate:\n  check: false\n", listen, listen)
	if err := os.WriteFile(relayConfigPath(), []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", relayConfigPath(), err)
	}
	if err := os.Chmod(relayConfigPath(), 0o600); err != nil {
		t.Fatalf("chmod %s: %v", relayConfigPath(), err)
	}
}
