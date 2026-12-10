//go:build e2e_darwin

package system

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// relayServiceLabel is the launchd label shared by the user relay agent and
	// the system relay daemon (design-service "Names and Paths").
	relayServiceLabel = "io.github.wangzw.peers.relay"

	// relayNextEnvName is an environment entry only the next release's relay
	// plist template carries; launchctl print reading it back is the proof that
	// launchd loaded the rewritten plist.
	relayNextEnvName  = sysfixture.RelayNextEnvName
	relayNextEnvValue = sysfixture.RelayNextEnvValue

	relaySystemConfigPath = "/etc/peers/relay.yaml"
	relaySystemUsersPath  = "/etc/peers/relay-users.yaml"
)

const relayDaemonPlistPath = "/Library/LaunchDaemons/" + relayServiceLabel + ".plist"

func relayConfigPath() string {
	return relaySystemConfigPath
}

func relayUsersPath() string {
	return relaySystemUsersPath
}

func relayStatusPath() string {
	return "/var/lib/peers-relay/run/relay-status.json"
}

// TestRelayServiceLaunchDaemon checks the relay service at the system level
// under root, where the daemon plist names UserName _peers-relay.
func TestRelayServiceLaunchDaemon(t *testing.T) {
	exerciseRelayService(t)
}

func exerciseRelayService(t *testing.T) {
	t.Helper()

	level, domain, prefix := "system", "system", "sudo "
	plist := relayDaemonPlistPath

	resetRelayService(t)
	t.Cleanup(func() { resetRelayService(t) })
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })
	// Registered after the resets so it runs before them: cleanups run in
	// reverse order, and the state must still exist when it is dumped.
	t.Cleanup(func() {
		if t.Failed() {
			dumpRelayDiagnostics(t)
		}
	})

	installed := runRelayService(t, "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay: exit %d\nstdout: %s\nstderr: %s",
			installed.ExitCode, installed.Stdout, installed.Stderr)
	}
	for _, want := range []string{
		fmt.Sprintf("relay service installed (%s level, not started)", level),
		relayConfigPath() + " (generated)",
		relayUsersPath() + " (generated)",
		"The relay service was not started: " + relayConfigPath() + " does not set relay.address.",
		"Set relay.address there to the host:port Brokers use to reach this relay, then run " + prefix + "peers service start --relay.",
	} {
		if !strings.Contains(installed.Stdout, want) {
			t.Errorf("the install output does not contain %q:\n%s", want, installed.Stdout)
		}
	}
	for _, path := range []string{relayConfigPath(), relayUsersPath()} {
		if !relayFileExists(t, path) {
			t.Errorf("the install did not create %s", path)
		}
	}

	if _, err := os.Stat(plist); err != nil {
		t.Fatalf("the relay plist %s after install: %v", plist, err)
	}
	args := relayPlistArguments(t, plist)
	if want := []string{installedBinary, "service", "run", "--relay"}; !slices.Equal(args, want) {
		t.Errorf("ProgramArguments of %s = %q, want %q", plist, args, want)
	}
	for _, flag := range []string{"--system", "--user"} {
		if slices.Contains(args, flag) {
			t.Errorf("the relay start command carries the level flag %s: %q", flag, args)
		}
	}
	if got := dsutil.PlistKeyString(t, plist, readRelayFile(t, plist), "UserName"); got != "_peers-relay" {
		t.Errorf("UserName of %s = %q, want %q", plist, got, "_peers-relay")
	}
	if got := dsutil.PlistKeyString(t, plist, readRelayFile(t, plist), "GroupName"); got != "_peers-relay" {
		t.Errorf("GroupName of %s = %q, want %q", plist, got, "_peers-relay")
	}

	if _, loaded := relayLaunchctlPrint(domain); loaded {
		t.Errorf("launchd loaded the relay label before a certificate was set")
	}
	if !relayDisabled(t, domain) {
		t.Errorf("the relay label is not disabled after an install without a certificate")
	}
	if pid := relayPID(domain); pid != 0 {
		t.Errorf("the relay runs with pid %d after an install without a certificate", pid)
	}

	fingerprint := ""
	relayAddr := dsutil.FreeLoopbackAddr(t)
	setRelayConfigV2(t, relayAddr)

	started := runRelayService(t, "service", "start", "--relay")
	if started.ExitCode != 0 {
		t.Fatalf("service start --relay: exit %d\nstdout: %s\nstderr: %s",
			started.ExitCode, started.Stdout, started.Stderr)
	}
	if want := fmt.Sprintf("The %s-level relay service has started.\n", level); started.Stdout != want {
		t.Errorf("stdout = %q, want %q", started.Stdout, want)
	}
	version := installedPeersVersion(t)
	status := waitRelayRunning(t, version, fingerprint)
	if status.Level != level {
		t.Errorf("the relay status record names level %q, want %q", status.Level, level)
	}
	if status.Listen != relayAddr {
		t.Errorf("the relay listens on %q, want the configured %q", status.Listen, relayAddr)
	}
	relayBeforeBroker := relayPID(domain)
	assertRelayStatusRunning(t, level, relayBeforeBroker, version)

	refused := dsutil.RunWithin(t, serviceStartBound, installedBinary, "service", "run", "--relay")
	if refused.ExitCode == 0 {
		t.Errorf("a foreground run as root served the system-level relay")
	}
	if want := "a system-level relay runs as account _peers-relay"; !strings.Contains(refused.Stdout+refused.Stderr, want) {
		t.Errorf("the root refusal does not name %q:\n%s%s", want, refused.Stdout, refused.Stderr)
	}

	assertRelaySystemAccountAndFiles(t, relayBeforeBroker)

	if res := dsutil.Run(t, installedBinary, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("installing the %s-level Broker service: exit %d\nstdout: %s\nstderr: %s",
			level, res.ExitCode, res.Stdout, res.Stderr)
	}
	brokerPID := waitForPID(t, domain, serviceStartBound)
	if got := relayPID(domain); got != relayBeforeBroker {
		t.Errorf("installing the %s-level Broker service changed the relay pid from %d to %d",
			level, relayBeforeBroker, got)
	}

	restarted := runRelayService(t, "service", "restart", "--relay")
	if restarted.ExitCode != 0 {
		t.Fatalf("service restart --relay: exit %d\nstdout: %s\nstderr: %s",
			restarted.ExitCode, restarted.Stdout, restarted.Stderr)
	}
	if want := fmt.Sprintf("The %s-level relay service has restarted.\n", level); restarted.Stdout != want {
		t.Errorf("stdout = %q, want %q", restarted.Stdout, want)
	}
	relayAfterRestart := waitForNewRelayPID(t, domain, relayBeforeBroker, restartBound)
	assertRelayStatusRunning(t, level, relayAfterRestart, version)
	assertRelaySystemAccountAndFiles(t, relayAfterRestart)
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("restarting the relay changed the Broker pid from %d to %d", brokerPID, got)
	}

	stopped := runRelayService(t, "service", "stop", "--relay")
	if stopped.ExitCode != 0 {
		t.Fatalf("service stop --relay: exit %d\nstdout: %s\nstderr: %s",
			stopped.ExitCode, stopped.Stdout, stopped.Stderr)
	}
	if want := fmt.Sprintf("The %s-level relay service has stopped.\n", level); stopped.Stdout != want {
		t.Errorf("stdout = %q, want %q", stopped.Stdout, want)
	}
	waitForRelayGone(t, domain, serviceStopBound)
	statusRes := relayServiceStatus(t)
	if statusRes.ExitCode != 1 {
		t.Errorf("peers service status --relay with the relay stopped: exit %d, want 1\nstdout: %s\nstderr: %s",
			statusRes.ExitCode, statusRes.Stdout, statusRes.Stderr)
	}
	if want := "not running; start it with " + prefix + "peers service start --relay"; !strings.Contains(statusRes.Stdout, want) {
		t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(statusRes.Stdout), want)
	}
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("stopping the relay changed the Broker pid from %d to %d", brokerPID, got)
	}

	if started := runRelayService(t, "service", "start", "--relay"); started.ExitCode != 0 {
		t.Fatalf("service start --relay after a stop: exit %d\nstdout: %s\nstderr: %s",
			started.ExitCode, started.Stdout, started.Stderr)
	}
	waitRelayRunning(t, version, fingerprint)
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("starting the relay again changed the Broker pid from %d to %d", brokerPID, got)
	}

	removed := runRelayService(t, "service", "remove", "--relay")
	if removed.ExitCode != 0 {
		t.Fatalf("service remove --relay: exit %d\nstdout: %s\nstderr: %s",
			removed.ExitCode, removed.Stdout, removed.Stderr)
	}
	if want := fmt.Sprintf("Removed the %s-level relay service (%s).\n", level, relayServiceLabel); removed.Stdout != want {
		t.Errorf("stdout = %q, want %q", removed.Stdout, want)
	}
	waitForRelayGone(t, domain, serviceStopBound)
	if _, err := os.Stat(plist); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the relay plist %s still exists after removal: %v", plist, err)
	}
	if _, loaded := relayLaunchctlPrint(domain); loaded {
		t.Errorf("launchd still knows the relay label after removal")
	}
	for _, path := range []string{relayConfigPath(), relayUsersPath()} {
		if !relayFileExists(t, path) {
			t.Errorf("removing the relay service removed %s; configuration and users must stay", path)
		}
	}
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("removing the relay changed the Broker pid from %d to %d", brokerPID, got)
	}
}

// TestRelayUpdateLaunchd checks the macOS halves of REQ-update-009 and
// REQ-update-011 for the relay service: the next release's plist marker proves
// the rewrite, and a failing post-update step restores the plist and the old
// binary.
func TestRelayUpdateLaunchd(t *testing.T) {
	preserveSystemFile(t, installedBinary)
	t.Cleanup(func() { resetRelayService(t) })

	t.Run("REQ-update-009: a running relay restarts with the rewritten plist on the new version", func(t *testing.T) {
		installOldRelease(t)
		fingerprint := installRunningSystemRelay(t)
		beforePID := relayPID("system")

		next := fixturePath(t, sysfixture.RelayNextRelease)
		fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

		res := runRelayUpdate(t, fake)
		if res.ExitCode != 0 {
			t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		for _, want := range []string{
			"Installed peers " + updateNewVersion + " at " + installedBinary,
			"Restarted the system-level relay service; it runs peers " + updateNewVersion,
		} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("the update output does not contain %q:\n%s", want, res.Stdout)
			}
		}
		if got := binaryVersion(t, installedBinary); got != "peers "+updateNewVersion {
			t.Errorf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
		}

		newPID := waitForNewRelayPID(t, "system", beforePID, updateRestartBound)
		waitRelayRunning(t, updateNewVersion, fingerprint)
		waitForRelayLaunchdArguments(t, "system", []string{installedBinary, "service", "run", "--relay"})
		waitForRelayLaunchdEnvironment(t, "system", relayNextEnvName, relayNextEnvValue)
		t.Logf("the relay restarted on peers %s with pid %d (was %d)", updateNewVersion, newPID, beforePID)
	})

	t.Run("REQ-update-009: a stopped relay's plist is rewritten and not loaded", func(t *testing.T) {
		installOldRelease(t)
		fingerprint := installRunningSystemRelay(t)
		if res := runRelayService(t, "service", "stop", "--relay"); res.ExitCode != 0 {
			t.Fatalf("service stop --relay: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		waitForRelayGone(t, "system", serviceStopBound)

		next := fixturePath(t, sysfixture.RelayNextRelease)
		fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

		res := runRelayUpdate(t, fake)
		if res.ExitCode != 0 {
			t.Fatalf("peers update --yes with the relay stopped: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if want := "The system-level relay service is not running and was not started; it runs peers " + updateNewVersion + " when next started."; !strings.Contains(res.Stdout, want) {
			t.Errorf("the update output does not contain %q:\n%s", want, res.Stdout)
		}
		if got := binaryVersion(t, installedBinary); got != "peers "+updateNewVersion {
			t.Errorf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
		}

		if data := readRelayFile(t, relayDaemonPlistPath); !strings.Contains(string(data), relayNextEnvName) {
			t.Errorf("the stopped relay's plist was not rewritten in the next version's format:\n%s", data)
		}
		if _, loaded := relayLaunchctlPrint("system"); loaded {
			t.Errorf("the update loaded the stopped relay's rewritten plist")
		}
		if pid := relayPID("system"); pid != 0 {
			t.Errorf("the stopped relay runs with pid %d after the update", pid)
		}

		if started := runRelayService(t, "service", "start", "--relay"); started.ExitCode != 0 {
			t.Fatalf("service start --relay after the update: exit %d\nstdout: %s\nstderr: %s",
				started.ExitCode, started.Stdout, started.Stderr)
		}
		waitRelayRunning(t, updateNewVersion, fingerprint)
		waitForRelayLaunchdEnvironment(t, "system", relayNextEnvName, relayNextEnvValue)
	})

	t.Run("REQ-update-011: a failing post-update step restores the relay plist and the old binary", func(t *testing.T) {
		installOldRelease(t)
		fingerprint := installRunningSystemRelay(t)
		beforePID := relayPID("system")
		beforePlist := readRelayFile(t, relayDaemonPlistPath)

		next := fixturePath(t, sysfixture.RelayFailingNextRelease)
		fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

		res := runRelayUpdate(t, fake)
		if res.ExitCode != 1 {
			t.Fatalf("peers update --yes with a failing post-update step: exit %d, want 1\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		combined := res.Stdout + res.Stderr
		for _, want := range []string{"post-update", "Rolled back to peers " + updateOldVersion} {
			if !strings.Contains(combined, want) {
				t.Errorf("the update output does not contain %q:\n%s", want, combined)
			}
		}
		if got := binaryVersion(t, installedBinary); got != "peers "+updateOldVersion {
			t.Errorf("the installed binary reports %q after the rollback, want %q", got, "peers "+updateOldVersion)
		}
		if afterPlist := readRelayFile(t, relayDaemonPlistPath); !bytes.Equal(beforePlist, afterPlist) {
			t.Errorf("the relay plist was not restored after the failed update\nbefore:\n%s\nafter:\n%s", beforePlist, afterPlist)
		}
		out, loaded := relayLaunchctlPrint("system")
		if !loaded {
			t.Fatalf("the relay plist is not loaded after the rollback; launchctl print: %s", out)
		}
		if env := dsutil.LaunchdEnvironment(out); env[relayNextEnvName] != "" {
			t.Errorf("launchd loaded the next version's relay plist (%s=%q) despite the rollback", relayNextEnvName, env[relayNextEnvName])
		}
		if pid := relayPID("system"); pid != beforePID {
			t.Errorf("the relay pid changed from %d to %d across the failed update", beforePID, pid)
		}
		waitRelayRunning(t, updateOldVersion, fingerprint)
	})
}

func runRelayService(t *testing.T, args ...string) dsutil.Result {
	t.Helper()
	return dsutil.Run(t, installedBinary, args...)
}

func relayServiceStatus(t *testing.T) dsutil.Result {
	t.Helper()
	return runRelayService(t, "service", "status", "--relay")
}

func assertRelayStatusRunning(t *testing.T, level string, pid int, version string) {
	t.Helper()
	res := relayServiceStatus(t)
	if res.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"Relay service, " + level + " level",
		fmt.Sprintf("running (pid %d)", pid),
		"peers " + version,
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.Stdout), want)
		}
	}
}

func installedPeersVersion(t *testing.T) string {
	t.Helper()
	return strings.TrimPrefix(binaryVersion(t, installedBinary), "peers ")
}

// resetRelayService removes the relay service and its configuration, users and
// keys file and data directory, matching the workflow's cleanup, so a test never
// inherits another run's files.
func resetRelayService(t *testing.T) {
	t.Helper()
	// A failure to start the installed binary must not fail the cleanup.
	ignoreRun(installedBinary, "service", "remove", "--relay")
	_ = exec.Command("launchctl", "bootout", "system/"+relayServiceLabel).Run()
	_ = os.Remove(relayDaemonPlistPath)
	_ = os.Remove(relaySystemConfigPath)
	_ = os.Remove(relaySystemUsersPath)
	_ = os.RemoveAll("/var/lib/peers/relay")
}

// cleanupRelayAccount removes what the suite's installations created once the
// tests have run: the relay's data directory and run log and the _peers-relay
// account and group, deleting the account and group only when they carry the
// peers relay real name.
func cleanupRelayAccount() {
	_ = exec.Command("launchctl", "bootout", "system/"+relayServiceLabel).Run()
	_ = os.Remove(relayDaemonPlistPath)
	_ = os.RemoveAll("/var/lib/peers-relay")
	_ = os.RemoveAll("/var/log/peers-relay")
	for _, path := range []string{"/Users/_peers-relay", "/Groups/_peers-relay"} {
		out, err := exec.Command("dscl", ".", "-read", path, "RealName").Output()
		if err == nil && strings.Contains(string(out), "peers relay") {
			_ = exec.Command("dscl", ".", "-delete", path).Run()
		}
	}
}

// dsclID reads the numeric attribute at path, such as UniqueID.
func dsclID(t *testing.T, path, attr string) int {
	t.Helper()
	out, err := exec.Command("dscl", ".", "-read", path, attr).Output()
	if err != nil {
		t.Fatalf("dscl -read %s %s: %v", path, attr, err)
	}
	fields := strings.Fields(string(out))
	if len(fields) < 2 {
		t.Fatalf("dscl -read %s %s = %q", path, attr, out)
	}
	id, err := strconv.Atoi(fields[len(fields)-1])
	if err != nil {
		t.Fatalf("dscl -read %s %s = %q", path, attr, out)
	}
	return id
}

// processUID returns the user id a process runs as.
func processUID(t *testing.T, pid int) int {
	t.Helper()
	out, err := exec.Command("ps", "-o", "uid=", "-p", fmt.Sprintf("%d", pid)).Output()
	if err != nil {
		t.Fatalf("ps -o uid= -p %d: %v", pid, err)
	}
	uid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("ps -o uid= -p %d = %q", pid, out)
	}
	return uid
}

// assertOwned checks the owner, group and mode of path.
func assertOwned(t *testing.T, path string, uid, gid int, mode os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Errorf("stat %s: %v", path, err)
		return
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Errorf("no owner information for %s", path)
		return
	}
	if int(st.Uid) != uid || int(st.Gid) != gid || info.Mode().Perm() != mode {
		t.Errorf("%s is %d:%d with mode %04o, want %d:%d with mode %04o",
			path, st.Uid, st.Gid, info.Mode().Perm(), uid, gid, mode)
	}
}

// assertRelaySystemAccountAndFiles checks the relay account and group and the
// owners and modes of the relay's files and directories at the system level.
func assertRelaySystemAccountAndFiles(t *testing.T, pid int) {
	t.Helper()
	uid := dsclID(t, "/Users/_peers-relay", "UniqueID")
	gid := dsclID(t, "/Groups/_peers-relay", "PrimaryGroupID")
	if uid == 0 {
		t.Errorf("the relay account's user id is 0")
	}
	if got := processUID(t, pid); got != uid {
		t.Errorf("the relay process runs as uid %d, want _peers-relay's %d", got, uid)
	}
	for _, path := range []string{relayConfigPath(), relayUsersPath()} {
		assertOwned(t, path, 0, gid, 0o640)
	}
	for _, path := range []string{"/var/lib/peers-relay", "/var/lib/peers-relay/run"} {
		assertOwned(t, path, uid, gid, 0o700)
	}
	assertOwned(t, "/var/log/peers-relay", uid, gid, 0o700)
	assertOwned(t, "/var/log/peers-relay/relay.log", uid, gid, 0o600)
}

func relayLaunchctlPrint(domain string) (string, bool) {
	return systemQuery(domain, relayServiceLabel)
}

func relayPID(domain string) int {
	return dsutil.PID(systemQuery, domain, relayServiceLabel)
}

func waitForNewRelayPID(t *testing.T, domain string, old int, bound time.Duration) int {
	t.Helper()
	var pid int
	dsutil.WaitFor(t, bound, fmt.Sprintf("launchd to replace relay pid %d in %s", old, domain), func() (bool, string) {
		pid = relayPID(domain)
		return pid != 0 && pid != old, fmt.Sprintf("pid = %d, want a pid different from %d", pid, old)
	})
	return pid
}

func waitForRelayGone(t *testing.T, domain string, bound time.Duration) {
	t.Helper()
	dsutil.WaitFor(t, bound, "the relay service to disappear from "+domain, func() (bool, string) {
		pid := relayPID(domain)
		return pid == 0, fmt.Sprintf("pid = %d", pid)
	})
}

func relayDisabled(t *testing.T, domain string) bool {
	t.Helper()
	out, err := exec.Command("launchctl", "print-disabled", "system").CombinedOutput()
	if err != nil {
		t.Fatalf("launchctl print-disabled %s: %v\n%s", domain, err, out)
	}
	return strings.Contains(string(out), `"`+relayServiceLabel+`" => disabled`)
}

// setRelayConfigV2 writes a version 2 relay configuration: the address Brokers
// use, the same address as the relay's listener, and the self-signed TLS mode,
// for which the relay generates its certificate in its data directory. The file
// belongs to root with the relay group and mode 0640, as a system-level relay
// requires.
func setRelayConfigV2(t *testing.T, address string) {
	t.Helper()
	content := fmt.Sprintf("relay:\n  address: %q\n  tls: self_signed\n  listen: %q\n", address, address)
	path := relayConfigPath()
	tmp := filepath.Join(t.TempDir(), "relay.yaml")
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", tmp, err)
	}
	mustRun(t, "install", "-o", "root", "-g", "_peers-relay", "-m", "0640", tmp, path)
}

func readRelayFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s as root: %v", path, err)
	}
	return data
}

func relayFileExists(t *testing.T, path string) bool {
	t.Helper()
	_, err := os.Stat(path)
	return err == nil
}

func relayPlistArguments(t *testing.T, path string) []string {
	t.Helper()
	data := readRelayFile(t, path)
	args, err := dsutil.ProgramArguments(data)
	if err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	return args
}

type relayStatus struct {
	PID                    int    `json:"pid"`
	Version                string `json:"version"`
	Level                  string `json:"level"`
	Listen                 string `json:"listen"`
	CertificateFingerprint string `json:"certificate_fingerprint"`
}

func tryReadRelayStatus() (relayStatus, bool) {
	data, err := os.ReadFile(relayStatusPath())
	if err != nil {
		return relayStatus{}, false
	}
	var status relayStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return relayStatus{}, false
	}
	return status, true
}

func waitRelayRunning(t *testing.T, version, fingerprint string) relayStatus {
	t.Helper()
	domain := "system"
	var last relayStatus
	dsutil.WaitFor(t, serviceStartBound, "the relay service to run peers "+version, func() (bool, string) {
		pid := relayPID(domain)
		if pid == 0 {
			return false, "launchd reports no relay pid"
		}
		if !dsutil.ProcessAlive(pid) {
			return false, fmt.Sprintf("pid %d is not alive", pid)
		}
		status, ok := tryReadRelayStatus()
		if !ok {
			return false, "no readable relay status record"
		}
		last = status
		if status.PID != pid {
			return false, fmt.Sprintf("the status record names pid %d, launchd pid %d", status.PID, pid)
		}
		if status.Version != version {
			return false, "the status record names version " + status.Version
		}
		if fingerprint != "" && status.CertificateFingerprint != fingerprint {
			return false, "the status record names fingerprint " + status.CertificateFingerprint
		}
		return true, ""
	})
	return last
}

func waitForRelayLaunchdArguments(t *testing.T, domain string, want []string) {
	t.Helper()
	dsutil.WaitForArguments(t, systemQuery, domain, relayServiceLabel,
		"launchd to load the rewritten relay ProgramArguments", want, updateRestartBound)
}

func waitForRelayLaunchdEnvironment(t *testing.T, domain, name, want string) {
	t.Helper()
	dsutil.WaitForEnvironment(t, systemQuery, domain, relayServiceLabel, name, want, updateRestartBound)
}

func installOldRelease(t *testing.T) {
	t.Helper()
	old := fixturePath(t, sysfixture.OldRelease)
	installRootBinary(t, old, installedBinary)
}

func installRunningSystemRelay(t *testing.T) string {
	t.Helper()
	resetRelayService(t)
	t.Cleanup(func() { resetRelayService(t) })
	// Registered after the reset so it runs before it: cleanups run in reverse
	// order, and the state must still exist when it is dumped.
	t.Cleanup(func() {
		if t.Failed() {
			dumpRelayDiagnostics(t)
		}
	})

	// The first install creates the relay account and group and leaves the
	// service not started; the configuration then names the account's group, and
	// the second install starts the relay. Installing first keeps the order of
	// the account creation and the configuration file from mattering.
	fingerprint := ""
	if res := runRelayService(t, "service", "install", "--relay"); res.ExitCode != 0 {
		t.Fatalf("service install --relay: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	relayAddr := dsutil.FreeLoopbackAddr(t)
	setRelayConfigV2(t, relayAddr)
	if res := runRelayService(t, "service", "install", "--relay"); res.ExitCode != 0 {
		t.Fatalf("service install --relay: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	status := waitRelayRunning(t, updateOldVersion, fingerprint)
	if status.Listen != relayAddr {
		t.Fatalf("the relay listens on %q, want the configured %q", status.Listen, relayAddr)
	}
	return fingerprint
}

func runRelayUpdate(t *testing.T, fake *harness.FakeGitHub) dsutil.Result {
	t.Helper()
	return dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, installedBinary, "update", "--yes")
}
