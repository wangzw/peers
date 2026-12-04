//go:build e2e_darwin

package darwinservice

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	// relayServiceLabel is the launchd label shared by the user relay agent and
	// the system relay daemon (design-service "Names and Paths").
	relayServiceLabel = "io.github.wangzw.peers.relay"

	// relayNextEnvName is an environment entry only the next release's relay
	// plist template carries; launchctl print reading it back is the proof that
	// launchd loaded the rewritten plist.
	relayNextEnvName  = "PEERS_E2E_RELAY_NEXT"
	relayNextEnvValue = "next-format"

	relaySystemConfigPath = "/etc/peers/relay.yaml"
	relaySystemUsersPath  = "/etc/peers/relay-users.yaml"
)

const relayDaemonPlistPath = "/Library/LaunchDaemons/" + relayServiceLabel + ".plist"

func relayAgentPlistPath() string {
	return filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", relayServiceLabel+".plist")
}

func relayConfigPath(system bool) string {
	if system {
		return relaySystemConfigPath
	}
	return filepath.Join(os.Getenv("HOME"), ".peers", "relay.yaml")
}

func relayUsersPath(system bool) string {
	if system {
		return relaySystemUsersPath
	}
	return filepath.Join(os.Getenv("HOME"), ".peers", "relay-users.yaml")
}

func relayStatusPath(system bool) string {
	if system {
		return "/var/run/peers/relay-status.json"
	}
	return fmt.Sprintf("/tmp/peers-%d/relay-status.json", os.Getuid())
}

// TestRelayServiceUserLaunchAgent checks the relay service in the runner's
// graphical login session: the agent plist, an install without a certificate,
// starting, stopping and restarting, the status output and removal, while the
// user Broker service keeps its process id.
func TestRelayServiceUserLaunchAgent(t *testing.T) {
	exerciseRelayService(t, false)
}

// TestRelayServiceLaunchDaemon checks the same at the system level under sudo,
// where the daemon plist names UserName root.
func TestRelayServiceLaunchDaemon(t *testing.T) {
	exerciseRelayService(t, true)
}

func exerciseRelayService(t *testing.T, system bool) {
	t.Helper()

	level, domain, root := "user", "", false
	if system {
		level, domain, root = "system", "system", true
	} else {
		domain = userDomain(t)
	}
	prefix := ""
	if system {
		prefix = "sudo "
	}
	plist := relayAgentPlistPath()
	if system {
		plist = relayDaemonPlistPath
	}

	resetRelayService(t, system)
	t.Cleanup(func() { resetRelayService(t, system) })
	// The exercise installs a Broker service at the same level to prove the
	// relay controls leave it alone; remove it like every other service test
	// so the next test does not inherit a system-level installation.
	if system {
		resetSystemService(t)
		t.Cleanup(func() { resetSystemService(t) })
	} else {
		resetUserService(t)
		t.Cleanup(func() { resetUserService(t) })
	}

	installed := runRelayService(t, system, "service", "install", "--relay")
	if installed.exitCode != 0 {
		t.Fatalf("service install --relay: exit %d\nstdout: %s\nstderr: %s",
			installed.exitCode, installed.stdout, installed.stderr)
	}
	for _, want := range []string{
		fmt.Sprintf("relay service installed (%s level, not started)", level),
		relayConfigPath(system) + " (generated)",
		relayUsersPath(system) + " (generated)",
		"The relay service was not started: " + relayConfigPath(system) + " names no certificate file and key file.",
		"Set relay.tls_cert_file and relay.tls_key_file there, then run " + prefix + "peers service start --relay.",
	} {
		if !strings.Contains(installed.stdout, want) {
			t.Errorf("the install output does not contain %q:\n%s", want, installed.stdout)
		}
	}
	for _, path := range []string{relayConfigPath(system), relayUsersPath(system)} {
		if !relayFileExists(t, path, root) {
			t.Errorf("the install did not create %s", path)
		}
	}

	if _, err := os.Stat(plist); err != nil {
		t.Fatalf("the relay plist %s after install: %v", plist, err)
	}
	args := relayPlistArguments(t, plist, root)
	if want := []string{installedBinary, "service", "run", "--relay"}; !slices.Equal(args, want) {
		t.Errorf("ProgramArguments of %s = %q, want %q", plist, args, want)
	}
	for _, flag := range []string{"--system", "--user"} {
		if slices.Contains(args, flag) {
			t.Errorf("the relay start command carries the level flag %s: %q", flag, args)
		}
	}
	wantUser := ""
	if system {
		wantUser = "root"
	}
	if got := plistKeyString(t, readRelayFile(t, plist, root), "UserName"); got != wantUser {
		t.Errorf("UserName of %s = %q, want %q", plist, got, wantUser)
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

	certFile, keyFile, fingerprint := writeRelayCertificate(t)
	setRelayConfigCertificate(t, system, certFile, keyFile)

	started := runRelayService(t, system, "service", "start", "--relay")
	if started.exitCode != 0 {
		t.Fatalf("service start --relay: exit %d\nstdout: %s\nstderr: %s",
			started.exitCode, started.stdout, started.stderr)
	}
	if want := fmt.Sprintf("The %s-level relay service has started.\n", level); started.stdout != want {
		t.Errorf("stdout = %q, want %q", started.stdout, want)
	}
	version := installedPeersVersion(t)
	status := waitRelayRunning(t, system, version, fingerprint)
	if status.Level != level {
		t.Errorf("the relay status record names level %q, want %q", status.Level, level)
	}
	if !strings.Contains(status.Listen, "17444") {
		t.Errorf("the relay listens on %q, want the default port 17444", status.Listen)
	}
	relayBeforeBroker := relayPID(domain)
	assertRelayStatusRunning(t, system, level, relayBeforeBroker, version)

	installBroker := func() {
		t.Helper()
		var res result
		if system {
			res = runSudo(t, installedBinary, "service", "install")
		} else {
			writeUserConfig(t, "127.0.0.1:"+controlUserPort)
			res = run(t, installedBinary, "service", "install")
		}
		if res.exitCode != 0 {
			t.Fatalf("installing the %s-level Broker service: exit %d\nstdout: %s\nstderr: %s",
				level, res.exitCode, res.stdout, res.stderr)
		}
	}
	installBroker()
	brokerPID := waitForPID(t, domain, serviceStartBound)
	if got := relayPID(domain); got != relayBeforeBroker {
		t.Errorf("installing the %s-level Broker service changed the relay pid from %d to %d",
			level, relayBeforeBroker, got)
	}

	restarted := runRelayService(t, system, "service", "restart", "--relay")
	if restarted.exitCode != 0 {
		t.Fatalf("service restart --relay: exit %d\nstdout: %s\nstderr: %s",
			restarted.exitCode, restarted.stdout, restarted.stderr)
	}
	if want := fmt.Sprintf("The %s-level relay service has restarted.\n", level); restarted.stdout != want {
		t.Errorf("stdout = %q, want %q", restarted.stdout, want)
	}
	relayAfterRestart := waitForNewRelayPID(t, domain, relayBeforeBroker, restartBound)
	assertRelayStatusRunning(t, system, level, relayAfterRestart, version)
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("restarting the relay changed the Broker pid from %d to %d", brokerPID, got)
	}

	stopped := runRelayService(t, system, "service", "stop", "--relay")
	if stopped.exitCode != 0 {
		t.Fatalf("service stop --relay: exit %d\nstdout: %s\nstderr: %s",
			stopped.exitCode, stopped.stdout, stopped.stderr)
	}
	if want := fmt.Sprintf("The %s-level relay service has stopped.\n", level); stopped.stdout != want {
		t.Errorf("stdout = %q, want %q", stopped.stdout, want)
	}
	waitForRelayGone(t, domain, serviceStopBound)
	statusRes := relayServiceStatus(t, system)
	if statusRes.exitCode != 1 {
		t.Errorf("peers service status --relay with the relay stopped: exit %d, want 1\nstdout: %s\nstderr: %s",
			statusRes.exitCode, statusRes.stdout, statusRes.stderr)
	}
	if want := "not running; start it with " + prefix + "peers service start --relay"; !strings.Contains(statusRes.stdout, want) {
		t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(statusRes.stdout), want)
	}
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("stopping the relay changed the Broker pid from %d to %d", brokerPID, got)
	}

	if started := runRelayService(t, system, "service", "start", "--relay"); started.exitCode != 0 {
		t.Fatalf("service start --relay after a stop: exit %d\nstdout: %s\nstderr: %s",
			started.exitCode, started.stdout, started.stderr)
	}
	waitRelayRunning(t, system, version, fingerprint)
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("starting the relay again changed the Broker pid from %d to %d", brokerPID, got)
	}

	removed := runRelayService(t, system, "service", "remove", "--relay")
	if removed.exitCode != 0 {
		t.Fatalf("service remove --relay: exit %d\nstdout: %s\nstderr: %s",
			removed.exitCode, removed.stdout, removed.stderr)
	}
	if want := fmt.Sprintf("Removed the %s-level relay service (%s).\n", level, relayServiceLabel); removed.stdout != want {
		t.Errorf("stdout = %q, want %q", removed.stdout, want)
	}
	waitForRelayGone(t, domain, serviceStopBound)
	if _, err := os.Stat(plist); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the relay plist %s still exists after removal: %v", plist, err)
	}
	if _, loaded := relayLaunchctlPrint(domain); loaded {
		t.Errorf("launchd still knows the relay label after removal")
	}
	for _, path := range []string{relayConfigPath(system), relayUsersPath(system)} {
		if !relayFileExists(t, path, root) {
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
	t.Cleanup(func() { resetRelayService(t, true) })

	t.Run("REQ-update-009: a running relay restarts with the rewritten plist on the new version", func(t *testing.T) {
		installOldRelease(t)
		fingerprint := installRunningSystemRelay(t)
		beforePID := relayPID("system")

		next := buildRelayNextRelease(t, updateNewVersion, brokerDaemonMarkerEdit(), relayMarkerEdit())
		fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

		res := runRelayUpdate(t, fake)
		if res.exitCode != 0 {
			t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.exitCode, res.stdout, res.stderr)
		}
		for _, want := range []string{
			"Installed peers " + updateNewVersion + " at " + installedBinary,
			"Restarted the system-level relay service; it runs peers " + updateNewVersion,
		} {
			if !strings.Contains(res.stdout, want) {
				t.Errorf("the update output does not contain %q:\n%s", want, res.stdout)
			}
		}
		if got := binaryVersion(t, installedBinary); got != "peers "+updateNewVersion {
			t.Errorf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
		}

		newPID := waitForNewRelayPID(t, "system", beforePID, updateRestartBound)
		waitRelayRunning(t, true, updateNewVersion, fingerprint)
		waitForRelayLaunchdArguments(t, "system", []string{installedBinary, "service", "run", "--relay"})
		waitForRelayLaunchdEnvironment(t, "system", relayNextEnvName, relayNextEnvValue)
		t.Logf("the relay restarted on peers %s with pid %d (was %d)", updateNewVersion, newPID, beforePID)
	})

	t.Run("REQ-update-009: a stopped relay's plist is rewritten and not loaded", func(t *testing.T) {
		installOldRelease(t)
		fingerprint := installRunningSystemRelay(t)
		if res := runSudo(t, installedBinary, "service", "stop", "--relay"); res.exitCode != 0 {
			t.Fatalf("service stop --relay: exit %d\nstdout: %s\nstderr: %s", res.exitCode, res.stdout, res.stderr)
		}
		waitForRelayGone(t, "system", serviceStopBound)

		next := buildRelayNextRelease(t, updateNewVersion, brokerDaemonMarkerEdit(), relayMarkerEdit())
		fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

		res := runRelayUpdate(t, fake)
		if res.exitCode != 0 {
			t.Fatalf("peers update --yes with the relay stopped: exit %d\nstdout:\n%s\nstderr:\n%s", res.exitCode, res.stdout, res.stderr)
		}
		if want := "The system-level relay service is not running and was not started; it runs peers " + updateNewVersion + " when next started."; !strings.Contains(res.stdout, want) {
			t.Errorf("the update output does not contain %q:\n%s", want, res.stdout)
		}
		if got := binaryVersion(t, installedBinary); got != "peers "+updateNewVersion {
			t.Errorf("the installed binary reports %q, want %q", got, "peers "+updateNewVersion)
		}

		if data := readRelayFile(t, relayDaemonPlistPath, true); !strings.Contains(string(data), relayNextEnvName) {
			t.Errorf("the stopped relay's plist was not rewritten in the next version's format:\n%s", data)
		}
		if _, loaded := relayLaunchctlPrint("system"); loaded {
			t.Errorf("the update loaded the stopped relay's rewritten plist")
		}
		if pid := relayPID("system"); pid != 0 {
			t.Errorf("the stopped relay runs with pid %d after the update", pid)
		}

		if started := runSudo(t, installedBinary, "service", "start", "--relay"); started.exitCode != 0 {
			t.Fatalf("service start --relay after the update: exit %d\nstdout: %s\nstderr: %s",
				started.exitCode, started.stdout, started.stderr)
		}
		waitRelayRunning(t, true, updateNewVersion, fingerprint)
		waitForRelayLaunchdEnvironment(t, "system", relayNextEnvName, relayNextEnvValue)
	})

	t.Run("REQ-update-011: a failing post-update step restores the relay plist and the old binary", func(t *testing.T) {
		installOldRelease(t)
		fingerprint := installRunningSystemRelay(t)
		beforePID := relayPID("system")
		beforePlist := readRelayFile(t, relayDaemonPlistPath, true)

		next := buildRelayNextRelease(t, updateNewVersion, brokerDaemonMarkerEdit(), relayMarkerEdit(), postUpdateFailureEdit)
		fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

		res := runRelayUpdate(t, fake)
		if res.exitCode != 1 {
			t.Fatalf("peers update --yes with a failing post-update step: exit %d, want 1\nstdout:\n%s\nstderr:\n%s",
				res.exitCode, res.stdout, res.stderr)
		}
		combined := res.stdout + res.stderr
		for _, want := range []string{"post-update", "Rolled back to peers " + updateOldVersion} {
			if !strings.Contains(combined, want) {
				t.Errorf("the update output does not contain %q:\n%s", want, combined)
			}
		}
		if got := binaryVersion(t, installedBinary); got != "peers "+updateOldVersion {
			t.Errorf("the installed binary reports %q after the rollback, want %q", got, "peers "+updateOldVersion)
		}
		if afterPlist := readRelayFile(t, relayDaemonPlistPath, true); !bytes.Equal(beforePlist, afterPlist) {
			t.Errorf("the relay plist was not restored after the failed update\nbefore:\n%s\nafter:\n%s", beforePlist, afterPlist)
		}
		out, loaded := relayLaunchctlPrint("system")
		if !loaded {
			t.Fatalf("the relay plist is not loaded after the rollback; launchctl print: %s", out)
		}
		if env := launchdEnvironment(out); env[relayNextEnvName] != "" {
			t.Errorf("launchd loaded the next version's relay plist (%s=%q) despite the rollback", relayNextEnvName, env[relayNextEnvName])
		}
		if pid := relayPID("system"); pid != beforePID {
			t.Errorf("the relay pid changed from %d to %d across the failed update", beforePID, pid)
		}
		waitRelayRunning(t, true, updateOldVersion, fingerprint)
	})
}

func runRelayService(t *testing.T, system bool, args ...string) result {
	t.Helper()
	if system {
		return runSudo(t, installedBinary, args...)
	}
	return run(t, installedBinary, args...)
}

func relayServiceStatus(t *testing.T, system bool) result {
	t.Helper()
	return runRelayService(t, system, "service", "status", "--relay")
}

func assertRelayStatusRunning(t *testing.T, system bool, level string, pid int, version string) {
	t.Helper()
	res := relayServiceStatus(t, system)
	if res.exitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			res.exitCode, res.stdout, res.stderr)
	}
	for _, want := range []string{
		"Relay service, " + level + " level",
		fmt.Sprintf("running (pid %d)", pid),
		"peers " + version,
	} {
		if !strings.Contains(res.stdout, want) {
			t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(res.stdout), want)
		}
	}
}

func installedPeersVersion(t *testing.T) string {
	t.Helper()
	return strings.TrimPrefix(binaryVersion(t, installedBinary), "peers ")
}

// resetRelayService removes the relay service and its configuration, users and
// keys file and data directory at one level, matching the workflow's cleanup, so
// a test never inherits another run's files.
func resetRelayService(t *testing.T, system bool) {
	t.Helper()
	if system {
		_ = sudo(installedBinary, "service", "remove", "--relay")
		_ = sudo("launchctl", "bootout", "system/"+relayServiceLabel)
		_ = sudo("rm", "-f", relayDaemonPlistPath)
		_ = sudo("rm", "-f", relaySystemConfigPath, relaySystemUsersPath)
		_ = sudo("rm", "-rf", "/var/lib/peers/relay")
		return
	}
	_ = exec.Command(installedBinary, "service", "remove", "--relay").Run()
	_ = exec.Command("launchctl", "bootout", fmt.Sprintf("gui/%d/%s", os.Getuid(), relayServiceLabel)).Run()
	_ = os.Remove(relayAgentPlistPath())
	_ = os.Remove(relayConfigPath(false))
	_ = os.Remove(relayUsersPath(false))
	_ = os.RemoveAll(filepath.Join(os.Getenv("HOME"), ".peers", "relay"))
}

func relayLaunchctlPrint(domain string) (string, bool) {
	target := domain + "/" + relayServiceLabel
	var cmd *exec.Cmd
	if domain == "system" {
		cmd = exec.Command("sudo", "-n", "launchctl", "print", target)
	} else {
		cmd = exec.Command("launchctl", "print", target)
	}
	out, err := cmd.CombinedOutput()
	return string(out), err == nil
}

func relayPID(domain string) int {
	out, loaded := relayLaunchctlPrint(domain)
	if !loaded {
		return 0
	}
	match := pidPattern.FindStringSubmatch(out)
	if match == nil {
		return 0
	}
	pid, err := strconv.Atoi(match[1])
	if err != nil {
		return 0
	}
	return pid
}

func waitForNewRelayPID(t *testing.T, domain string, old int, bound time.Duration) int {
	t.Helper()
	var pid int
	waitFor(t, bound, fmt.Sprintf("launchd to replace relay pid %d in %s", old, domain), func() (bool, string) {
		pid = relayPID(domain)
		return pid != 0 && pid != old, fmt.Sprintf("pid = %d, want a pid different from %d", pid, old)
	})
	return pid
}

func waitForRelayGone(t *testing.T, domain string, bound time.Duration) {
	t.Helper()
	waitFor(t, bound, "the relay service to disappear from "+domain, func() (bool, string) {
		pid := relayPID(domain)
		return pid == 0, fmt.Sprintf("pid = %d", pid)
	})
}

func relayDisabled(t *testing.T, domain string) bool {
	t.Helper()
	var cmd *exec.Cmd
	if domain == "system" {
		cmd = exec.Command("sudo", "-n", "launchctl", "print-disabled", "system")
	} else {
		cmd = exec.Command("launchctl", "print-disabled", domain)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("launchctl print-disabled %s: %v\n%s", domain, err, out)
	}
	return strings.Contains(string(out), `"`+relayServiceLabel+`" => disabled`)
}

func writeRelayCertificate(t *testing.T) (certFile, keyFile, fingerprint string) {
	t.Helper()
	ca, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating the test certificate authority: %v", err)
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"127.0.0.1", "localhost"}})
	if err != nil {
		t.Fatalf("issuing the relay certificate: %v", err)
	}
	dir := t.TempDir()
	certFile = filepath.Join(dir, "relay-cert.pem")
	keyFile = filepath.Join(dir, "relay-key.pem")
	if err := os.WriteFile(certFile, leaf.CertPEM, 0o600); err != nil {
		t.Fatalf("writing %s: %v", certFile, err)
	}
	if err := os.WriteFile(keyFile, leaf.KeyPEM, 0o600); err != nil {
		t.Fatalf("writing %s: %v", keyFile, err)
	}
	return certFile, keyFile, leaf.Fingerprint
}

func setRelayConfigCertificate(t *testing.T, system bool, certFile, keyFile string) {
	t.Helper()
	content := fmt.Sprintf("relay:\n  tls_cert_file: %q\n  tls_key_file: %q\n", certFile, keyFile)
	path := relayConfigPath(system)
	if !system {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("writing %s: %v", path, err)
		}
		return
	}
	tmp := filepath.Join(t.TempDir(), "relay.yaml")
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", tmp, err)
	}
	if err := sudo("install", "-o", "root", "-g", "wheel", "-m", "0600", tmp, path); err != nil {
		t.Fatalf("installing %s: %v", path, err)
	}
}

func readRelayFile(t *testing.T, path string, root bool) []byte {
	t.Helper()
	if !root {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		return data
	}
	out, err := exec.Command("sudo", "-n", "cat", path).Output()
	if err != nil {
		t.Fatalf("reading %s as root: %v", path, err)
	}
	return out
}

func relayFileExists(t *testing.T, path string, root bool) bool {
	t.Helper()
	if !root {
		_, err := os.Stat(path)
		return err == nil
	}
	return sudo("test", "-e", path) == nil
}

func plistKeyString(t *testing.T, data []byte, key string) string {
	t.Helper()
	dec := xml.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return ""
		}
		if err != nil {
			t.Fatalf("parsing the plist: %v", err)
		}
		start, ok := tok.(xml.StartElement)
		if !ok || start.Name.Local != "key" {
			continue
		}
		var name string
		if err := dec.DecodeElement(&name, &start); err != nil {
			t.Fatalf("parsing a plist key: %v", err)
		}
		if name != key {
			continue
		}
		for {
			tok, err := dec.Token()
			if err != nil {
				t.Fatalf("parsing the value of %s: %v", key, err)
			}
			value, ok := tok.(xml.StartElement)
			if !ok {
				continue
			}
			var text string
			if err := dec.DecodeElement(&text, &value); err != nil {
				t.Fatalf("parsing the value of %s: %v", key, err)
			}
			return text
		}
	}
}

func relayPlistArguments(t *testing.T, path string, root bool) []string {
	t.Helper()
	data := readRelayFile(t, path, root)
	var doc struct {
		Dict struct {
			ProgramArguments []string `xml:"array>string"`
		} `xml:"dict"`
	}
	if err := xml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	return doc.Dict.ProgramArguments
}

type relayStatus struct {
	PID                    int    `json:"pid"`
	Version                string `json:"version"`
	Level                  string `json:"level"`
	Listen                 string `json:"listen"`
	CertificateFingerprint string `json:"certificate_fingerprint"`
}

func tryReadRelayStatus(system bool) (relayStatus, bool) {
	path := relayStatusPath(system)
	var (
		data []byte
		err  error
	)
	if system {
		data, err = exec.Command("sudo", "-n", "cat", path).Output()
	} else {
		data, err = os.ReadFile(path)
	}
	if err != nil {
		return relayStatus{}, false
	}
	var status relayStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return relayStatus{}, false
	}
	return status, true
}

func waitRelayRunning(t *testing.T, system bool, version, fingerprint string) relayStatus {
	t.Helper()
	domain := "system"
	if !system {
		domain = userDomain(t)
	}
	var last relayStatus
	waitFor(t, serviceStartBound, "the relay service to run peers "+version, func() (bool, string) {
		pid := relayPID(domain)
		if pid == 0 {
			return false, "launchd reports no relay pid"
		}
		if !processAlive(pid) {
			return false, fmt.Sprintf("pid %d is not alive", pid)
		}
		status, ok := tryReadRelayStatus(system)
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
	waitFor(t, updateRestartBound, "launchd to load the rewritten relay ProgramArguments", func() (bool, string) {
		out, loaded := relayLaunchctlPrint(domain)
		if !loaded {
			return false, "the relay job is not loaded"
		}
		got := launchdArguments(out)
		return slices.Equal(got, want), fmt.Sprintf("arguments = %q", got)
	})
}

func waitForRelayLaunchdEnvironment(t *testing.T, domain, name, want string) {
	t.Helper()
	waitFor(t, updateRestartBound, "launchd to load "+name+"="+want, func() (bool, string) {
		out, loaded := relayLaunchctlPrint(domain)
		if !loaded {
			return false, "the relay job is not loaded"
		}
		env := launchdEnvironment(out)
		return env[name] == want, fmt.Sprintf("%s = %q", name, env[name])
	})
}

func installOldRelease(t *testing.T) {
	t.Helper()
	old := harness.BuildBinaryVersion(t, updateOldVersion, "darwin", runtime.GOARCH, "peers_testenv")
	installRootBinary(t, old, installedBinary)
}

func installRunningSystemRelay(t *testing.T) string {
	t.Helper()
	resetRelayService(t, true)
	t.Cleanup(func() { resetRelayService(t, true) })

	// Write the certificate configuration first, so the install starts the
	// relay instead of leaving it installed and disabled. The configuration
	// directory does not exist before the first system installation.
	certFile, keyFile, fingerprint := writeRelayCertificate(t)
	if err := sudo("mkdir", "-p", "/etc/peers"); err != nil {
		t.Fatalf("creating /etc/peers: %v", err)
	}
	setRelayConfigCertificate(t, true, certFile, keyFile)
	if res := runSudo(t, installedBinary, "service", "install", "--relay"); res.exitCode != 0 {
		t.Fatalf("service install --relay: exit %d\nstdout: %s\nstderr: %s", res.exitCode, res.stdout, res.stderr)
	}
	waitRelayRunning(t, true, updateOldVersion, fingerprint)
	return fingerprint
}

func runRelayUpdate(t *testing.T, fake *harness.FakeGitHub) result {
	t.Helper()
	return runWithin(t, updateCommandBound, "sudo", "-n", "env", updateAPIEnv(fake), installedBinary, "update", "--yes")
}

type relaySourceEdit struct {
	path        string
	original    string
	replacement string
}

// buildRelayNextRelease builds version from the tree with the edits applied to
// overlaid source copies. Edits naming the same file apply in order to one copy,
// each still required to match exactly once.
func buildRelayNextRelease(t *testing.T, version string, edits ...relaySourceEdit) string {
	t.Helper()

	root := harness.ModuleRoot(t)
	dir := t.TempDir()
	contents := make(map[string]string, len(edits))
	for _, edit := range edits {
		path := filepath.Join(root, edit.path)
		content, ok := contents[path]
		if !ok {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading %s: %v", path, err)
			}
			content = string(data)
		}
		if got := strings.Count(content, edit.original); got != 1 {
			t.Fatalf("%s has %d matches of the text the next-version build replaces, want exactly 1", path, got)
		}
		contents[path] = strings.Replace(content, edit.original, edit.replacement, 1)
	}

	replace := make(map[string]string, len(contents))
	index := 0
	for path, content := range contents {
		modifiedPath := filepath.Join(dir, fmt.Sprintf("%d-%s", index, filepath.Base(path)))
		index++
		if err := os.WriteFile(modifiedPath, []byte(content), 0o644); err != nil {
			t.Fatalf("writing the overlaid %s: %v", path, err)
		}
		replace[path] = modifiedPath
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

// brokerDaemonMarkerEdit adds the Broker daemon's next-version environment
// entry, as the batch-one update tests build their next release.
func brokerDaemonMarkerEdit() relaySourceEdit {
	original := "\t<key>Umask</key>\n\t<integer>18</integer>\n"
	return relaySourceEdit{
		path:     "internal/service/units.go",
		original: original,
		replacement: original +
			"\t<key>EnvironmentVariables</key>\n\t<dict>\n" +
			"\t\t<key>" + updateNextEnvName + "</key>\n" +
			"\t\t<string>" + updateNextEnvValue + "</string>\n" +
			"\t</dict>\n",
	}
}

// relayMarkerEdit adds an environment entry only the next release's relay
// daemon plist carries; the relay daemon's log path is unique to that template.
func relayMarkerEdit() relaySourceEdit {
	original := "\t<key>StandardErrorPath</key>\n\t<string>/var/log/peers/relay.log</string>\n"
	return relaySourceEdit{
		path:     "internal/service/units.go",
		original: original,
		replacement: original +
			"\t<key>EnvironmentVariables</key>\n\t<dict>\n" +
			"\t\t<key>" + relayNextEnvName + "</key>\n" +
			"\t\t<string>" + relayNextEnvValue + "</string>\n" +
			"\t</dict>\n",
	}
}

// postUpdateFailureEdit makes the next release's hidden post-update command do
// its rewrite and then fail, so the update has to roll back.
var postUpdateFailureEdit = relaySourceEdit{
	path: "cmd/peers/internal_cmd.go",
	original: "\t\t\tRunE: func(cmd *cobra.Command, args []string) error {\n" +
		"\t\t\t\treturn commandResult(a.postUpdateCmd(cmd.Context(), args))\n" +
		"\t\t\t},\n",
	replacement: "\t\t\tRunE: func(cmd *cobra.Command, args []string) error {\n" +
		"\t\t\t\t_ = a.postUpdateCmd(cmd.Context(), args)\n" +
		"\t\t\t\treturn fmt.Errorf(\"the next release's post-update step failed: e2e\")\n" +
		"\t\t\t},\n",
}
