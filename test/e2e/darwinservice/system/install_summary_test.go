//go:build e2e_darwin

package system

import (
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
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

	if err := os.Remove(systemConfigPath); err != nil && !os.IsNotExist(err) {
		t.Fatalf("removing %s: %v", systemConfigPath, err)
	}

	res := dsutil.RunProgram(t, installedBinary, "peers-broker", "install")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker install as root: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	assertInstallSummary(t, res.Stdout, "system", "boot", map[string]string{
		"binary:":    installedBinary,
		"config:":    systemConfigPath + " (generated)",
		"run log:":   "/var/log/peers/broker.log",
		"audit log:": systemAuditPath,
		"start:":     "sudo peers-broker start",
		"stop:":      "sudo peers-broker stop",
		"restart:":   "sudo peers-broker restart",
		"uninstall:": "sudo peers uninstall",
	})

	waitForRootFile(t, systemAuditPath, serviceStartBound)
	waitForRootFile(t, "/var/log/peers/broker.log", serviceStartBound)
	for _, path := range []string{installedBinary, systemConfigPath, systemAuditPath} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the summary prints %s, but it does not exist: %v", path, err)
		}
	}

	again := dsutil.RunProgram(t, installedBinary, "peers-broker", "install")
	if again.ExitCode != 0 {
		t.Fatalf("reinstalling the system service: exit %d\nstdout: %s\nstderr: %s", again.ExitCode, again.Stdout, again.Stderr)
	}
	assertInstallSummary(t, again.Stdout, "system", "boot", map[string]string{
		"config:": systemConfigPath + " (kept)",
	})

	t.Run("the printed commands exist and run", func(t *testing.T) {
		for _, label := range []string{"start:", "stop:", "restart:", "uninstall:"} {
			prog, args := printedCommandArgs(t, summaryValue(t, again.Stdout, label))
			// The test has no terminal, so uninstall needs --yes; the printed
			// summary keeps its form without it.
			note := ""
			if label == "uninstall:" {
				args = append(args, "--yes")
				note = " (with --yes, since the test has no terminal)"
			}
			var res dsutil.Result
			if prog == "peers" {
				res = dsutil.Run(t, installedBinary, args...)
			} else {
				res = dsutil.RunProgram(t, installedBinary, prog, args...)
			}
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

	install := dsutil.RunProgram(t, installedBinary, "peers-broker", "install")
	if install.ExitCode != 0 {
		t.Fatalf("peers-broker install as root: exit %d\nstdout: %s\nstderr: %s", install.ExitCode, install.Stdout, install.Stderr)
	}
	beforePID := waitForPID(t, "system", serviceStartBound)

	breakAuditPath(t, systemAuditPath)

	res := dsutil.RunProgram(t, installedBinary, "peers-broker", "install")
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

	status := dsutil.RunProgram(t, installedBinary, "peers-broker", "status")
	if status.ExitCode == 0 {
		t.Errorf("peers-broker status as root exited 0 for a diagnostics-only Broker\nstdout: %s\nstderr: %s", status.Stdout, status.Stderr)
	}
	if combined := status.Stdout + status.Stderr; !strings.Contains(combined, "degraded") {
		t.Errorf("peers-broker status output = %q, want it to report the degraded run", combined)
	}
}

// assertDegradedOutput checks the one-sentence notice that points at
// peers-broker status without stating the reason or a fix.
func assertDegradedOutput(t *testing.T, stderr, reason string) {
	t.Helper()

	want := "The Broker is running degraded; run sudo peers-broker status to see why and how to fix it."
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

	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		t.Fatalf("removing %s: %v", path, err)
	}
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatalf("replacing %s with a directory: %v", path, err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
}

// preserveSystemFile saves path before a test changes it and puts its content,
// owner, group and mode back when the test ends.
func preserveSystemFile(t *testing.T, path string) {
	t.Helper()

	restore, ok := saveSystemFile(path)
	if !ok {
		t.Cleanup(func() { _ = os.Remove(path) })
		return
	}
	t.Cleanup(func() {
		if err := restore(); err != nil {
			t.Errorf("restoring %s: %v", path, err)
		}
	})
}

// saveSystemFile copies path to path+".e2e-backup" with its owner, group and
// mode, and returns a function that puts the copy back. ok is false when path
// cannot be read or the copy cannot be given the original metadata.
func saveSystemFile(path string) (restore func() error, ok bool) {
	backup := path + ".e2e-backup"
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, false
	}
	if err := os.WriteFile(backup, data, info.Mode().Perm()); err != nil {
		return nil, false
	}
	if err := os.Chmod(backup, info.Mode().Perm()); err != nil {
		return nil, false
	}
	if stat, isStat := info.Sys().(*syscall.Stat_t); isStat {
		if err := os.Chown(backup, int(stat.Uid), int(stat.Gid)); err != nil {
			return nil, false
		}
	}
	return func() error {
		_ = os.Remove(path)
		if info, err := os.Stat(path); err == nil && info.IsDir() {
			return fmt.Errorf("%s is still a directory at restore time; left the backup at %s", path, backup)
		}
		return os.Rename(backup, path)
	}, true
}

// TestSaveSystemFileKeepsOwnerGroupAndMode checks that a save-and-restore round
// trip brings back the file's owner, group and mode, not only its content.
func TestSaveSystemFileKeepsOwnerGroupAndMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "preserved")
	if err := os.WriteFile(path, []byte("original"), 0o640); err != nil {
		t.Fatalf("writing the file: %v", err)
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatalf("setting the mode: %v", err)
	}
	wantUID, wantGID := os.Geteuid(), os.Getegid()
	// A group other than the creator's primary group makes the restore's group
	// handling observable.
	for _, name := range []string{"admin", "staff", "daemon"} {
		g, err := user.LookupGroup(name)
		if err != nil {
			continue
		}
		gid, err := strconv.Atoi(g.Gid)
		if err != nil || gid == wantGID {
			continue
		}
		wantGID = gid
		break
	}
	if err := os.Chown(path, wantUID, wantGID); err != nil {
		t.Fatalf("setting the owner and group to %d:%d: %v", wantUID, wantGID, err)
	}
	restore, ok := saveSystemFile(path)
	if !ok {
		t.Fatalf("saveSystemFile(%s) saved nothing", path)
	}
	if err := os.Remove(path); err != nil {
		t.Fatalf("removing the saved file: %v", err)
	}
	if err := os.WriteFile(path, []byte("changed"), 0o600); err != nil {
		t.Fatalf("rewriting the file: %v", err)
	}
	if err := restore(); err != nil {
		t.Fatalf("restoring the file: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the restored file: %v", err)
	}
	if string(data) != "original" {
		t.Errorf("restored content = %q, want %q", data, "original")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stating the restored file: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o640 {
		t.Errorf("restored mode = %o, want 640", got)
	}
	stat, isStat := info.Sys().(*syscall.Stat_t)
	if !isStat {
		t.Fatalf("stat of %s carries no syscall.Stat_t", path)
	}
	if int(stat.Uid) != wantUID || int(stat.Gid) != wantGID {
		t.Errorf("restored owner = %d:%d, want %d:%d", stat.Uid, stat.Gid, wantUID, wantGID)
	}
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

func printedCommandArgs(t *testing.T, command string) (string, []string) {
	t.Helper()

	words := strings.Fields(command)
	if len(words) > 0 && words[0] == "sudo" {
		words = words[1:]
	}
	if len(words) == 0 || (words[0] != "peers" && words[0] != "peers-broker" && words[0] != "peers-relay") {
		t.Fatalf("summary command = %q, want it to name a program", command)
	}
	return words[0], words[1:]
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
		_, err := os.Stat(path)
		return err == nil, errDetail(err)
	})
}

func errDetail(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
