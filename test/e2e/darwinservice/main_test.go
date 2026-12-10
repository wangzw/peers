//go:build e2e_darwin

// Package darwinservice exercises the user-level launchd installation on macOS:
// the install step starts the account's Broker, launchd restarts it after a
// crash, and uninstall stops it and removes the plist. The system-level
// installation is exercised by the system package.
package darwinservice

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	serviceLabel = "io.github.wangzw.peers"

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

	// rootSkipLine is the one line a root start prints before exiting 0. A
	// user-level launchd service lives in the gui domain of the account that
	// runs the suite, so root cannot observe it.
	rootSkipLine = "skip: github.com/wangzw/peers/test/e2e/darwinservice tests the user-level launchd service in the running account's gui domain, which cannot be observed from root, so it runs as an ordinary account"
)

// installedBinary is the user-owned copy of the product the tests run. TestMain
// sets it before any test runs.
var installedBinary string

// TestMain refuses to run as root, refuses service resets outside CI, builds
// the product into a user-owned directory outside the temporary directory, and
// removes it after the run.
func TestMain(m *testing.M) {
	if runtime.GOOS != "darwin" {
		fmt.Fprintln(os.Stderr, "darwinservice: these tests run on macOS only")
		os.Exit(1)
	}
	if os.Geteuid() == 0 {
		fmt.Println(rootSkipLine)
		os.Exit(0)
	}
	if os.Getenv("CI") == "" && os.Getenv("PEERS_E2E_ALLOW_SERVICE_RESET") != "1" {
		fmt.Fprintln(os.Stderr, "darwinservice: refusing to uninstall a possibly real service outside CI; set PEERS_E2E_ALLOW_SERVICE_RESET=1 to allow it")
		os.Exit(1)
	}
	dir, err := buildBinary()
	if err != nil {
		fmt.Fprintf(os.Stderr, "darwinservice: build the test binary: %v\n", err)
		os.Exit(1)
	}
	installedBinary = filepath.Join(dir, "peers-test")
	code := m.Run()
	_ = os.RemoveAll(dir)
	if err := harness.RemoveBuildDirectory(); err != nil {
		fmt.Fprintf(os.Stderr, "darwinservice: removing the build directory: %v\n", err)
	}
	os.Exit(code)
}

// buildBinary builds the product into a fresh directory under the account's
// home, which keeps the executable out of os.TempDir(), and returns the
// directory. The binary is named peers-test, not peers, because uninstall
// removes only a binary named peers.
func buildBinary() (string, error) {
	root, err := repoRoot()
	if err != nil {
		return "", err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp(home, "peers-darwin-e2e-")
	if err != nil {
		return "", err
	}
	built := filepath.Join(dir, "peers-test")
	build := exec.Command("go", "build", "-o", built, "./cmd/peers")
	build.Dir = root
	build.Stdout = os.Stdout
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("go build ./cmd/peers: %w", err)
	}
	return dir, nil
}

func repoRoot() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("cannot locate the source file")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..")), nil
}

// launchctlPrint queries the account's launchd domain for the Broker service.
func launchctlPrint(domain string) (string, bool) {
	return dsutil.LaunchctlPrint(domain, serviceLabel)
}

func launchdPID(domain string) int {
	return dsutil.PID(dsutil.LaunchctlPrint, domain, serviceLabel)
}

func waitForPID(t *testing.T, domain string, bound time.Duration) int {
	t.Helper()
	return dsutil.WaitForPID(t, dsutil.LaunchctlPrint, domain, serviceLabel, bound)
}

func waitForNewPID(t *testing.T, domain string, old int, bound time.Duration) int {
	t.Helper()
	return dsutil.WaitForNewPID(t, dsutil.LaunchctlPrint, domain, serviceLabel, old, bound)
}

func waitForGone(t *testing.T, domain string, bound time.Duration) {
	t.Helper()
	dsutil.WaitForGone(t, dsutil.LaunchctlPrint, domain, serviceLabel, bound)
}

func bootout(domain string) {
	_ = exec.Command("launchctl", "bootout", domain+"/"+serviceLabel).Run()
}

func runLaunchctl(name string, args ...string) error {
	return exec.Command(name, args...).Run()
}
