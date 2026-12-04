//go:build e2e_darwin

// Package system exercises the system-level launchd installation on macOS. The
// tests run as root where the requirements call for it: REQ-broker-config-096
// (the system level runs as root), REQ-broker-config-089 (a system-level relay
// service runs as root) and REQ-update-038 (peers update run as root updates the
// system installation).
package system

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	// installedBinary is the root-owned copy of the product the tests run.
	installedBinary  = "/usr/local/libexec/peers-test"
	e2eBinary        = "/usr/local/libexec/peers-e2e"
	serviceLabel     = "io.github.wangzw.peers"
	daemonPlist      = "/Library/LaunchDaemons/" + serviceLabel + ".plist"
	systemSocketPath = "/var/run/peers/broker.sock"
	systemConfigPath = "/etc/peers/config.yaml"

	// roleEnv selects a helper role of the test binary; TestMain dispatches it
	// before the build so a sudo re-execution does not build again.
	roleEnv                = "PEERS_DARWIN_E2E_ROLE"
	accessCheckRole        = "access-check-many-groups"
	getConfigRole          = "get-config"
	systemUpdateStatusRole = "system-update-status"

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

// TestMain dispatches the helper roles, refuses service resets outside CI,
// installs the root-owned test binaries and runs the tests.
func TestMain(m *testing.M) {
	if runtime.GOOS != "darwin" {
		fmt.Fprintln(os.Stderr, "system: these tests run on macOS only")
		os.Exit(1)
	}
	switch os.Getenv(roleEnv) {
	case accessCheckRole:
		os.Exit(runAccessCheckRole())
	case getConfigRole:
		os.Exit(runGetConfigRole())
	case systemUpdateStatusRole:
		os.Exit(runSystemUpdateStatusRole())
	}
	if os.Getenv("CI") == "" && os.Getenv("PEERS_E2E_ALLOW_SERVICE_RESET") != "1" {
		fmt.Fprintln(os.Stderr, "system: refusing to uninstall a possibly real service outside CI; set PEERS_E2E_ALLOW_SERVICE_RESET=1 to allow it")
		os.Exit(1)
	}
	if err := buildAndInstallBinary(); err != nil {
		fmt.Fprintf(os.Stderr, "system: install the test binary: %v\n", err)
		os.Exit(1)
	}
	if err := installE2EBinary(); err != nil {
		fmt.Fprintf(os.Stderr, "system: install the e2e binary: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	removeInstalledBinary()
	os.Exit(code)
}

func runSystemUpdateStatusRole() int {
	oracle, err := node.DialOracle(systemSocketPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "system-update-status: %v\n", err)
		return 1
	}
	defer func() { _ = oracle.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	resp, err := oracle.UpdateStatus(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "system-update-status: %v\n", err)
		return 1
	}
	fmt.Println(resp.GetCurrentVersion())
	return 0
}

func buildAndInstallBinary() error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "peers-darwin-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()

	built := filepath.Join(tmp, "peers")
	build := exec.Command("go", "build", "-o", built, "./cmd/peers")
	build.Dir = root
	build.Stdout = os.Stdout
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		return fmt.Errorf("go build ./cmd/peers: %w", err)
	}
	if err := sudo("mkdir", "-p", filepath.Dir(installedBinary)); err != nil {
		return err
	}
	return sudo("install", "-o", "root", "-g", "wheel", "-m", "0755", built, installedBinary)
}

func installE2EBinary() error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if err := sudo("mkdir", "-p", filepath.Dir(e2eBinary)); err != nil {
		return err
	}
	return sudo("install", "-o", "root", "-g", "wheel", "-m", "0755", exe, e2eBinary)
}

func removeInstalledBinary() {
	_ = sudo("rm", "-f", installedBinary)
	_ = sudo("rm", "-f", e2eBinary)
}

func repoRoot() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("cannot locate the source file")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", "..")), nil
}

func sudo(args ...string) error {
	cmd := exec.Command("sudo", append([]string{"-n"}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("sudo %v: %w: %s", args, err, string(out))
	}
	return nil
}

// systemQuery answers launchctl print for the system domain under sudo.
func systemQuery(domain, label string) (string, bool) {
	out, err := exec.Command("sudo", "-n", "launchctl", "print", domain+"/"+label).CombinedOutput()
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
	if err := sudo("kill", "-9", strconv.Itoa(pid)); err != nil && dsutil.ProcessAlive(pid) {
		t.Fatalf("killing pid %d: %v", pid, err)
	}
}

func bootout(domain string) {
	_ = sudo("launchctl", "bootout", domain+"/"+serviceLabel)
}

// resetUserService removes the account's user-level service and plist, so a
// test that checks the two levels sees no user installation.
func resetUserService(t *testing.T) {
	t.Helper()
	_ = exec.Command(installedBinary, "service", "remove").Run()
	_ = exec.Command("launchctl", "bootout", fmt.Sprintf("gui/%d/%s", os.Getuid(), serviceLabel)).Run()
	_ = os.Remove(filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist"))
}
