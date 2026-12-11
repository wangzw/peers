//go:build e2e_darwin

// Package system exercises the system-level launchd installation on macOS. The
// suite starts as root, because the requirements it checks say the system level
// runs as root: REQ-broker-config-096 (the system level runs as root),
// REQ-broker-config-088 (the system-level relay service is installed and
// controlled as root), REQ-broker-config-135 (installing the relay service as
// root creates the relay account and group), REQ-update-038 (peers update run
// as root updates the system installation) and REQ-broker-config-129 (the
// system Broker's access check runs as root). Steps
// that must run as an ordinary account drop privileges to the account
// PEERS_TEST_ACCOUNT names.
package system

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
)

const (
	// installedBinary is the root-owned copy of the product the tests run.
	installedBinary  = "/usr/local/libexec/peers-test"
	e2eBinary        = "/usr/local/libexec/peers-e2e"
	serviceLabel     = "io.github.wangzw.peers"
	daemonPlist      = "/Library/LaunchDaemons/" + serviceLabel + ".plist"
	systemSocketPath = "/var/run/peers/broker.sock"
	systemConfigPath = "/etc/peers/config.yaml"

	// Helper role names the suite passes to the installed sysrole program.
	accessCheckRole        = "access-check-many-groups"
	getConfigRole          = "get-config"
	systemUpdateStatusRole = "system-update-status"

	// rootSkipLine is the one line a non-root start prints before exiting 0.
	// The example command uses placeholders, not the running account,
	// directory or binary path.
	rootSkipLine = "skip: github.com/wangzw/peers/test/e2e/darwinservice/system needs root to exercise REQ-broker-config-096, REQ-broker-config-088, REQ-broker-config-135, REQ-update-038, REQ-broker-config-129; start it as root, for example: sudo env PEERS_TEST_ACCOUNT=<account> PEERS_E2E_DARWIN_BIN_DIR=<dir> <dir>/system.test -test.v"

	// serviceStartBound covers launchd's RunAtLoad start after install, with
	// room for a loaded runner.
	serviceStartBound = 30 * time.Second
	// restartBound is set by launchd's default 10-second ThrottleInterval, not
	// by the unit.
	restartBound = 30 * time.Second
	// serviceStopBound is launchd's default 5-second exit timeout plus the
	// Broker's SIGTERM shutdown, with margin for a loaded runner.
	serviceStopBound = 20 * time.Second
	eventTimeout     = 30 * time.Second
)

// TestMain refuses to run as anything but root, refuses service resets outside
// CI, installs the root-owned fixtures and runs the tests.
func TestMain(m *testing.M) {
	if os.Geteuid() != 0 {
		fmt.Println(rootSkipLine)
		os.Exit(0)
	}
	if runtime.GOOS != "darwin" {
		fmt.Fprintln(os.Stderr, "system: these tests run on macOS only")
		os.Exit(1)
	}
	if os.Getenv("CI") == "" && os.Getenv("PEERS_E2E_ALLOW_SERVICE_RESET") != "1" {
		fmt.Fprintln(os.Stderr, "system: refusing to uninstall a possibly real service outside CI; set PEERS_E2E_ALLOW_SERVICE_RESET=1 to allow it")
		os.Exit(1)
	}
	if err := installFixtures(); err != nil {
		fmt.Fprintf(os.Stderr, "system: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	cleanupRelayAccount()
	removeInstalledBinaries()
	os.Exit(code)
}

func installFixtures() error {
	for _, name := range []string{
		sysfixture.Product,
		sysfixture.TestenvProduct,
		sysfixture.RoleHelper,
		sysfixture.OldRelease,
		sysfixture.NextRelease,
		sysfixture.FailingNextRelease,
		sysfixture.RelayNextRelease,
		sysfixture.RelayFailingNextRelease,
		sysfixture.RelaySlowNextRelease,
	} {
		if _, err := sysfixture.Path(name); err != nil {
			return fmt.Errorf("the fixture %s: %w; run make e2e-darwin-system to build the suite's binaries", name, err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(installedBinary), 0o755); err != nil {
		return fmt.Errorf("creating %s: %w", filepath.Dir(installedBinary), err)
	}
	for _, install := range []struct{ fixture, dest string }{
		{sysfixture.Product, installedBinary},
		{sysfixture.RoleHelper, e2eBinary},
	} {
		src, err := sysfixture.Path(install.fixture)
		if err != nil {
			return err
		}
		if err := installRoot(src, install.dest); err != nil {
			return err
		}
	}
	return nil
}

func installRoot(src, dst string) error {
	out, err := exec.Command("install", "-o", "root", "-g", "wheel", "-m", "0755", src, dst).CombinedOutput()
	if err != nil {
		return fmt.Errorf("installing %s as %s: %w: %s", src, dst, err, out)
	}
	return nil
}

func removeInstalledBinaries() {
	_ = os.Remove(installedBinary)
	_ = os.Remove(e2eBinary)
}

// systemQuery answers launchctl print for a domain; the suite runs as root, so
// it queries the system domain directly.
func systemQuery(domain, label string) (string, bool) {
	out, err := exec.Command("launchctl", "print", domain+"/"+label).CombinedOutput()
	return string(out), err == nil
}

func launchctlPrint(domain string) (string, bool) {
	return systemQuery(domain, serviceLabel)
}

func launchdPID(domain string) int {
	return dsutil.PID(systemQuery, domain, serviceLabel)
}

func waitForPID(t *testing.T, domain string, bound time.Duration) int {
	t.Helper()
	return dsutil.WaitForPID(t, systemQuery, domain, serviceLabel, bound)
}

func waitForNewPID(t *testing.T, domain string, old int, bound time.Duration) int {
	t.Helper()
	return dsutil.WaitForNewPID(t, systemQuery, domain, serviceLabel, old, bound)
}

func waitForGone(t *testing.T, domain string, bound time.Duration) {
	t.Helper()
	dsutil.WaitForGone(t, systemQuery, domain, serviceLabel, bound)
}

func killPID(t *testing.T, pid int) {
	t.Helper()
	// The process may have exited between sampling the pid and killing it.
	if err := procsig.SendSignal(pid, syscall.SIGKILL); err != nil && dsutil.ProcessAlive(pid) {
		t.Fatalf("killing pid %d: %v", pid, err)
	}
}

func bootout(domain string) {
	_ = exec.Command("launchctl", "bootout", domain+"/"+serviceLabel).Run()
}

// resetUserService removes acct's user-level service and plist, so a test that
// checks the two levels sees no user installation.
func resetUserService(t *testing.T, acct sysfixture.Account) {
	t.Helper()
	_ = runAsProgram(t, acct, installedBinary, progname.Broker, "remove")
	_ = runAs(t, acct, "launchctl", "bootout", fmt.Sprintf("gui/%d/%s", acct.UID, serviceLabel))
	_ = os.Remove(filepath.Join(acct.Home, "Library", "LaunchAgents", serviceLabel+".plist"))
}

// mustRun runs name with args and fails the test when it exits non-zero.
func mustRun(t *testing.T, name string, args ...string) {
	t.Helper()
	if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
		t.Fatalf("%s %v: %v: %s", name, args, err, out)
	}
}

// ignoreRun runs name with args and discards its result.
func ignoreRun(name string, args ...string) {
	_ = exec.Command(name, args...).Run()
}

// ignoreRunProgram runs name as prog and discards its result.
func ignoreRunProgram(name, prog string, args ...string) {
	_ = progname.Command(context.Background(), name, prog, args...).Run()
}
