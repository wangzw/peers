//go:build e2e_darwin

package darwinservice

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	// relayServiceLabel is the launchd label shared by the user relay agent and
	// the system relay daemon (design-service "Names and Paths").
	relayServiceLabel = "io.github.wangzw.peers.relay"
)

func relayAgentPlistPath() string {
	return filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", relayServiceLabel+".plist")
}

func relayConfigPath() string {
	return filepath.Join(os.Getenv("HOME"), ".peers", "relay.yaml")
}

func relayUsersPath() string {
	return filepath.Join(os.Getenv("HOME"), ".peers", "relay-users.yaml")
}

func relayStatusPath() string {
	return fmt.Sprintf("/tmp/peers-%d/relay-status.json", os.Getuid())
}

// TestRelayServiceUserLaunchAgent checks the relay service in the runner's
// graphical login session: the agent plist, an install without a certificate,
// starting, stopping and restarting, the status output and removal, while the
// user Broker service keeps its process id.
func TestRelayServiceUserLaunchAgent(t *testing.T) {
	exerciseRelayService(t)
}

func exerciseRelayService(t *testing.T) {
	t.Helper()

	level := "user"
	domain := dsutil.UserDomain(t)
	plist := relayAgentPlistPath()

	resetRelayService(t)
	t.Cleanup(func() { resetRelayService(t) })
	resetUserService(t)
	t.Cleanup(func() { resetUserService(t) })

	installed := runRelayUser(t, "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay: exit %d\nstdout: %s\nstderr: %s",
			installed.ExitCode, installed.Stdout, installed.Stderr)
	}
	for _, want := range []string{
		fmt.Sprintf("relay service installed (%s level, not started)", level),
		relayConfigPath() + " (generated)",
		relayUsersPath() + " (generated)",
		"The relay service was not started: " + relayConfigPath() + " does not set relay.address.",
		"Set relay.address there to the host:port Brokers use to reach this relay, then run peers service start --relay.",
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
	if got := dsutil.PlistKeyString(t, plist, readRelayFile(t, plist), "UserName"); got != "" {
		t.Errorf("UserName of %s = %q, want none in a LaunchAgent", plist, got)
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
	setRelayConfigCertificate(t, certFile, keyFile)

	started := runRelayUser(t, "service", "start", "--relay")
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
	if !strings.Contains(status.Listen, "17444") {
		t.Errorf("the relay listens on %q, want the default port 17444", status.Listen)
	}
	relayBeforeBroker := relayPID(domain)
	assertRelayStatusRunning(t, level, relayBeforeBroker, version)

	dsutil.WriteUserConfig(t, "127.0.0.1:"+controlUserPort)
	if res := dsutil.Run(t, installedBinary, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("installing the %s-level Broker service: exit %d\nstdout: %s\nstderr: %s",
			level, res.ExitCode, res.Stdout, res.Stderr)
	}
	brokerPID := waitForPID(t, domain, serviceStartBound)
	if got := relayPID(domain); got != relayBeforeBroker {
		t.Errorf("installing the %s-level Broker service changed the relay pid from %d to %d",
			level, relayBeforeBroker, got)
	}

	restarted := runRelayUser(t, "service", "restart", "--relay")
	if restarted.ExitCode != 0 {
		t.Fatalf("service restart --relay: exit %d\nstdout: %s\nstderr: %s",
			restarted.ExitCode, restarted.Stdout, restarted.Stderr)
	}
	if want := fmt.Sprintf("The %s-level relay service has restarted.\n", level); restarted.Stdout != want {
		t.Errorf("stdout = %q, want %q", restarted.Stdout, want)
	}
	relayAfterRestart := waitForNewRelayPID(t, domain, relayBeforeBroker, restartBound)
	assertRelayStatusRunning(t, level, relayAfterRestart, version)
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("restarting the relay changed the Broker pid from %d to %d", brokerPID, got)
	}

	stopped := runRelayUser(t, "service", "stop", "--relay")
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
	if want := "not running; start it with peers service start --relay"; !strings.Contains(statusRes.Stdout, want) {
		t.Errorf("status stdout = %q, want it to contain %q", strings.TrimSpace(statusRes.Stdout), want)
	}
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("stopping the relay changed the Broker pid from %d to %d", brokerPID, got)
	}

	if started := runRelayUser(t, "service", "start", "--relay"); started.ExitCode != 0 {
		t.Fatalf("service start --relay after a stop: exit %d\nstdout: %s\nstderr: %s",
			started.ExitCode, started.Stdout, started.Stderr)
	}
	waitRelayRunning(t, version, fingerprint)
	if got := launchdPID(domain); got != brokerPID {
		t.Errorf("starting the relay again changed the Broker pid from %d to %d", brokerPID, got)
	}

	removed := runRelayUser(t, "service", "remove", "--relay")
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

func runRelayUser(t *testing.T, args ...string) dsutil.Result {
	t.Helper()
	return dsutil.Run(t, installedBinary, args...)
}

func relayServiceStatus(t *testing.T) dsutil.Result {
	t.Helper()
	return runRelayUser(t, "service", "status", "--relay")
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
	_ = exec.Command(installedBinary, "service", "remove", "--relay").Run()
	_ = exec.Command("launchctl", "bootout", fmt.Sprintf("gui/%d/%s", os.Getuid(), relayServiceLabel)).Run()
	_ = os.Remove(relayAgentPlistPath())
	_ = os.Remove(relayConfigPath())
	_ = os.Remove(relayUsersPath())
	_ = os.RemoveAll(filepath.Join(os.Getenv("HOME"), ".peers", "relay"))
}

func relayLaunchctlPrint(domain string) (string, bool) {
	return dsutil.LaunchctlPrint(domain, relayServiceLabel)
}

func relayPID(domain string) int {
	return dsutil.PID(dsutil.LaunchctlPrint, domain, relayServiceLabel)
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
	out, err := exec.Command("launchctl", "print-disabled", domain).CombinedOutput()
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

func setRelayConfigCertificate(t *testing.T, certFile, keyFile string) {
	t.Helper()
	content := fmt.Sprintf("relay:\n  tls_cert_file: %q\n  tls_key_file: %q\n", certFile, keyFile)
	path := relayConfigPath()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

func readRelayFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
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
	domain := dsutil.UserDomain(t)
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
