//go:build e2e_darwin

package system

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
)

const systemAuditPath = "/var/log/peers/audit.log"

// TestREQBrokerConfig050_SystemServiceInstallPrintsSummary checks the same
// summary for a system installation: the sudo prefix, starts at boot, and
// the system paths.
func TestREQBrokerConfig050_SystemServiceInstallPrintsSummary(t *testing.T) {
	resetSystemService(t)
	t.Cleanup(func() { resetSystemService(t) })
	preserveSystemFile(t, systemConfigPath)

	if err := sudo("rm", "-f", systemConfigPath); err != nil {
		t.Fatalf("removing %s: %v", systemConfigPath, err)
	}

	res := runSudo(t, installedBinary, "service", "install")
	if res.ExitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	assertInstallSummary(t, res.Stdout, "system", "boot", map[string]string{
		"binary:":    installedBinary,
		"config:":    systemConfigPath + " (generated)",
		"run log:":   "/var/log/peers/broker.log",
		"audit log:": systemAuditPath,
		"start:":     "sudo peers service start",
		"stop:":      "sudo peers service stop",
		"restart:":   "sudo peers service restart",
		"uninstall:": "sudo peers uninstall",
	})

	waitForRootFile(t, systemAuditPath, serviceStartBound)
	waitForRootFile(t, "/var/log/peers/broker.log", serviceStartBound)
	for _, path := range []string{installedBinary, systemConfigPath, systemAuditPath} {
		if err := sudo("test", "-e", path); err != nil {
			t.Errorf("the summary prints %s, but it does not exist: %v", path, err)
		}
	}

	again := runSudo(t, installedBinary, "service", "install")
	if again.ExitCode != 0 {
		t.Fatalf("reinstalling the system service: exit %d\nstdout: %s\nstderr: %s", again.ExitCode, again.Stdout, again.Stderr)
	}
	assertInstallSummary(t, again.Stdout, "system", "boot", map[string]string{
		"config:": systemConfigPath + " (kept)",
	})

	t.Run("the printed commands exist and run", func(t *testing.T) {
		for _, label := range []string{"start:", "stop:", "restart:", "uninstall:"} {
			args := printedCommandArgs(t, summaryValue(t, again.Stdout, label))
			// The test has no terminal, so uninstall needs --yes; the printed
			// summary keeps its form without it.
			note := ""
			if label == "uninstall:" {
				args = append(args, "--yes")
				note = " (with --yes, since the test has no terminal)"
			}
			res := runSudo(t, installedBinary, args...)
			if res.ExitCode != 0 {
				t.Fatalf("%s command from the summary%s: exit %d\nstdout: %s\nstderr: %s",
					strings.TrimSuffix(label, ":"), note, res.ExitCode, res.Stdout, res.Stderr)
			}
		}
	})
}

// TestREQBrokerConfig064_SystemReinstallReportsDegradedAuditLog checks that
// reinstalling the system service after making the audit log unusable keeps the
// service running degraded.
func TestREQBrokerConfig064_SystemReinstallReportsDegradedAuditLog(t *testing.T) {
	resetSystemService(t)
	preserveSystemFile(t, systemAuditPath)
	t.Cleanup(func() { resetSystemService(t) })

	install := runSudo(t, installedBinary, "service", "install")
	if install.ExitCode != 0 {
		t.Fatalf("service install as root: exit %d\nstdout: %s\nstderr: %s", install.ExitCode, install.Stdout, install.Stderr)
	}
	beforePID := waitForPID(t, "system", serviceStartBound)

	breakAuditPath(t, systemAuditPath)

	res := runSudo(t, installedBinary, "service", "install")
	if res.ExitCode != 3 {
		t.Fatalf("reinstalling the system service with an unusable audit log: exit %d, want 3\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	assertInstallSummary(t, res.Stdout, "system", "boot", map[string]string{
		"binary:":    installedBinary,
		"audit log:": systemAuditPath,
	})
	assertDegradedOutput(t, res.Stderr, systemAuditPath)

	afterPID := waitForPID(t, "system", serviceStartBound)
	if afterPID == 0 || !dsutil.ProcessAlive(afterPID) {
		t.Errorf("the system service did not survive the degraded reinstall; pid before %d, after %d", beforePID, afterPID)
	}

	status := runSudo(t, installedBinary, "service", "status")
	if status.ExitCode == 0 {
		t.Errorf("peers service status as root exited 0 for a diagnostics-only Broker\nstdout: %s\nstderr: %s", status.Stdout, status.Stderr)
	}
	if combined := status.Stdout + status.Stderr; !strings.Contains(combined, "degraded") {
		t.Errorf("peers service status output = %q, want it to report the degraded run", combined)
	}
}

// assertDegradedOutput checks the one-sentence notice that points at peers
// service status without stating the reason or a fix.
func assertDegradedOutput(t *testing.T, stderr, reason string) {
	t.Helper()

	want := "The Broker is running degraded; run sudo peers service status to see why and how to fix it."
	if !strings.Contains(stderr, want) {
		t.Errorf("stderr = %q, want it to contain %q", strings.TrimSpace(stderr), want)
	}
	if strings.Contains(stderr, "Fix:") {
		t.Errorf("stderr = %q, want no Fix: line", strings.TrimSpace(stderr))
	}
	if strings.Contains(stderr, reason) {
		t.Errorf("stderr = %q, want no reason (%s)", strings.TrimSpace(stderr), reason)
	}
}

// breakAuditPath replaces path with a directory, which cannot be opened for
// appending even by root.
func breakAuditPath(t *testing.T, path string) {
	t.Helper()

	if err := sudo("rm", "-f", path); err != nil {
		t.Fatalf("removing %s: %v", path, err)
	}
	if err := sudo("mkdir", "-m", "0755", path); err != nil {
		t.Fatalf("replacing %s with a directory: %v", path, err)
	}
	t.Cleanup(func() { _ = sudo("rmdir", path) })
}

func preserveSystemFile(t *testing.T, path string) {
	t.Helper()

	backup := path + ".e2e-backup"
	if err := sudo("cp", "-p", path, backup); err != nil {
		t.Cleanup(func() { _ = sudo("rm", "-f", path) })
		return
	}
	t.Cleanup(func() {
		_ = sudo("rm", "-f", path)
		if err := sudo("test", "-d", path); err == nil {
			t.Errorf("%s is still a directory at restore time; left the backup at %s", path, backup)
			return
		}
		if err := sudo("mv", backup, path); err != nil {
			t.Errorf("restoring %s: %v", path, err)
		}
	})
}

func assertInstallSummary(t *testing.T, stdout, level, start string, wants map[string]string) {
	t.Helper()

	lines := strings.Split(strings.TrimRight(stdout, "\n"), "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) == "" {
		t.Fatalf("the install printed no summary:\n%s", stdout)
	}
	first := strings.TrimSpace(lines[0])
	suffix := " Broker service installed (" + level + " level, starts at " + start + ")"
	if !strings.HasPrefix(first, "peers ") || !strings.HasSuffix(first, suffix) {
		t.Errorf("summary first line = %q, want %q", first, "peers <version>"+suffix)
	}
	if version := strings.TrimSuffix(strings.TrimPrefix(first, "peers "), suffix); strings.TrimSpace(version) == "" || strings.Contains(version, " ") {
		t.Errorf("summary first line = %q, want one version word", first)
	}

	for label, want := range wants {
		if got := summaryValue(t, stdout, label); got != want {
			t.Errorf("summary %s = %q, want %q", label, got, want)
		}
	}
}

func printedCommandArgs(t *testing.T, command string) []string {
	t.Helper()

	words := strings.Fields(command)
	if len(words) > 0 && words[0] == "sudo" {
		words = words[1:]
	}
	if len(words) == 0 || words[0] != "peers" {
		t.Fatalf("summary command = %q, want it to name peers", command)
	}
	return words[1:]
}

func summaryValue(t *testing.T, output, label string) string {
	t.Helper()

	for _, line := range strings.Split(output, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, label) {
			return strings.TrimSpace(strings.TrimPrefix(trimmed, label))
		}
	}
	t.Fatalf("output has no %q line:\n%s", label, output)
	return ""
}

func waitForRootFile(t *testing.T, path string, bound time.Duration) {
	t.Helper()

	dsutil.WaitFor(t, bound, path, func() (bool, string) {
		err := sudo("test", "-e", path)
		return err == nil, errDetail(err)
	})
}

func errDetail(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func runSudo(t *testing.T, name string, args ...string) dsutil.Result {
	t.Helper()

	cmd := exec.Command("sudo", append([]string{"-n", name}, args...)...)
	out, err := cmd.Output()
	res := dsutil.Result{Stdout: string(out)}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running sudo %s %v: %v", name, args, err)
	}
	res.ExitCode = exitErr.ExitCode()
	res.Stderr = string(exitErr.Stderr)
	return res
}
