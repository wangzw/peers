package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
)

// tempdirRunBin is the program built once for the tests, because the signal
// cases need a process of their own to signal.
var tempdirRunBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "tempdir-run-bin.")
	if err != nil {
		_, _ = os.Stderr.WriteString("tempdir-run tests: cannot create a build directory: " + err.Error() + "\n")
		os.Exit(1)
	}
	tempdirRunBin = filepath.Join(dir, "tempdir-run")
	build := exec.Command("go", "build", "-o", tempdirRunBin, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		_, _ = os.Stderr.WriteString("tempdir-run tests: building the program failed: " + err.Error() + "\n")
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// toolEnv returns the test process environment with overrides applied.
func toolEnv(overrides map[string]string) []string {
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, kv := range os.Environ() {
		key := kv
		if i := strings.IndexByte(kv, '='); i >= 0 {
			key = kv[:i]
		}
		if _, ok := overrides[key]; ok {
			continue
		}
		env = append(env, kv)
	}
	for key, value := range overrides {
		env = append(env, key+"="+value)
	}
	return env
}

// runTool runs the program and returns its streams and status.
func runTool(t *testing.T, env map[string]string, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.Command(tempdirRunBin, args...)
	cmd.Env = toolEnv(env)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	code := 0
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("running tempdir-run: %v", err)
		}
		code = exitErr.ExitCode()
	}
	return stdout.String(), stderr.String(), code
}

// waitForFile waits until path holds non-empty content or the bound runs out.
// Waiting for content, not for the file to exist, avoids reading a file the
// shell has created but not yet written.
func waitForFile(t *testing.T, path string, bound time.Duration) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(path); err == nil && strings.TrimSpace(string(data)) != "" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}

// readTrim reads a file and trims the surrounding whitespace.
func readTrim(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return strings.TrimSpace(string(data))
}

// tempEntries returns what a run left in its TMPDIR.
func tempEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// TestDirectoriesExistWhileTheChildRuns checks that each directory exists and
// is 0755 while COMMAND runs, that an inherited value is replaced, and that
// the directory is gone afterwards. The mode lets a test run a process as
// another account from a file below the directory.
func TestDirectoriesExistWhileTheChildRuns(t *testing.T) {
	tmp := t.TempDir()
	marker := filepath.Join(t.TempDir(), "dir")
	script := `printf '%s\n' "$D" > "$MARKER"; sleep 0.5`
	cmd := exec.Command(tempdirRunBin, "-env", "D", "--", "sh", "-c", script)
	cmd.Env = toolEnv(map[string]string{
		"TMPDIR": tmp,
		"MARKER": marker,
		"D":      "/inherited/value/must/be/replaced",
	})
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting tempdir-run: %v", err)
	}
	waitForFile(t, marker, 10*time.Second)
	dir := readTrim(t, marker)
	if dir == "" || strings.Contains(dir, "inherited") {
		t.Fatalf("D = %q, want a fresh directory", dir)
	}
	if !strings.HasPrefix(dir, tmp+string(os.PathSeparator)) {
		t.Errorf("D = %q, want a directory under TMPDIR %q", dir, tmp)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("the directory D names does not exist while the child runs: %v", err)
	}
	if !info.IsDir() {
		t.Errorf("%s is not a directory", dir)
	}
	if perm := info.Mode().Perm(); perm != 0o755 {
		t.Errorf("the directory has mode %o, want 0755", perm)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("tempdir-run exited %v\nstderr: %s", err, stderr.String())
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the directory still exists after the child exited: %v", err)
	}
	if entries := tempEntries(t, tmp); len(entries) != 0 {
		t.Errorf("TMPDIR still holds %q", entries)
	}
	if stdout.String() != "" {
		t.Errorf("stdout = %q, want only the child's output (none)", stdout.String())
	}
}

// TestPassesTheChildStatusThrough checks that a failing child's status becomes
// the program's status and the directories are still removed.
func TestPassesTheChildStatusThrough(t *testing.T) {
	tmp := t.TempDir()
	_, stderr, code := runTool(t, map[string]string{"TMPDIR": tmp},
		"-env", "D", "--", "sh", "-c", "exit 7")
	if code != 7 {
		t.Fatalf("exit = %d, want 7\nstderr: %s", code, stderr)
	}
	if entries := tempEntries(t, tmp); len(entries) != 0 {
		t.Errorf("TMPDIR still holds %q", entries)
	}
}

// TestSignalEndingTheChildGives128PlusSignal checks the status when a signal
// ends COMMAND and that the directories are removed.
func TestSignalEndingTheChildGives128PlusSignal(t *testing.T) {
	tmp := t.TempDir()
	dirFile := filepath.Join(t.TempDir(), "dir")
	pidFile := filepath.Join(t.TempDir(), "pid")
	script := `printf '%s\n' "$D" > "$DIRFILE"; printf '%s\n' "$$" > "$PIDFILE"; exec sleep 30`
	cmd := exec.Command(tempdirRunBin, "-env", "D", "--", "sh", "-c", script)
	cmd.Env = toolEnv(map[string]string{
		"TMPDIR":  tmp,
		"DIRFILE": dirFile,
		"PIDFILE": pidFile,
	})
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting tempdir-run: %v", err)
	}
	waitForFile(t, pidFile, 10*time.Second)
	pid, err := strconv.Atoi(readTrim(t, pidFile))
	if err != nil {
		t.Fatalf("reading the child pid: %v", err)
	}
	if err := procsig.SendSignal(pid, syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM to the child: %v", err)
	}
	err = cmd.Wait()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 143 {
		t.Fatalf("exit = %v, want 143", err)
	}
	dir := readTrim(t, dirFile)
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the directory still exists: %v", err)
	}
	if entries := tempEntries(t, tmp); len(entries) != 0 {
		t.Errorf("TMPDIR still holds %q", entries)
	}
}

// TestSignalToTheProgramIsRelayed checks that SIGTERM to the program reaches
// the child, the status reports the child's signal, and the directories are
// removed.
func TestSignalToTheProgramIsRelayed(t *testing.T) {
	tmp := t.TempDir()
	dirFile := filepath.Join(t.TempDir(), "dir")
	script := `sleep 1; printf '%s\n' "$D" > "$DIRFILE"; exec sleep 30`
	cmd := exec.Command(tempdirRunBin, "-env", "D", "--", "sh", "-c", script)
	cmd.Env = toolEnv(map[string]string{
		"TMPDIR":  tmp,
		"DIRFILE": dirFile,
	})
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting tempdir-run: %v", err)
	}
	waitForFile(t, dirFile, 10*time.Second)
	if err := procsig.SendSignal(cmd.Process.Pid, syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM to tempdir-run: %v", err)
	}
	err := cmd.Wait()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 143 {
		t.Fatalf("exit = %v, want 143", err)
	}
	dir := readTrim(t, dirFile)
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the directory still exists: %v", err)
	}
	if entries := tempEntries(t, tmp); len(entries) != 0 {
		t.Errorf("TMPDIR still holds %q", entries)
	}
}

// TestUnremovableDirectoryIsReported checks that a directory the child made
// unremovable is named on stderr and turns a success into status 1.
func TestUnremovableDirectoryIsReported(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions, so a directory it cannot remove cannot be produced as root")
	}
	tmp := t.TempDir()
	script := `mkdir "$D/sub"; : > "$D/sub/file"; chmod 0500 "$D"; exit 0`
	_, stderr, code := runTool(t, map[string]string{"TMPDIR": tmp},
		"-env", "D", "--", "sh", "-c", script)
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr: %s", code, stderr)
	}
	entries := tempEntries(t, tmp)
	if len(entries) != 1 {
		t.Fatalf("TMPDIR holds %q, want the one unremovable directory", entries)
	}
	dir := filepath.Join(tmp, entries[0])
	if !strings.Contains(stderr, dir) {
		t.Errorf("stderr does not name %s:\n%s", dir, stderr)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("restoring the directory's mode: %v", err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("removing the test's directory: %v", err)
	}
}

// TestUsageErrorsExit2 checks every usage error: status 2, no directory made.
func TestUsageErrorsExit2(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"no env", []string{"--", "sh", "-c", "true"}},
		{"empty name", []string{"-env", "", "--", "sh", "-c", "true"}},
		{"invalid name", []string{"-env", "1BAD", "--", "sh", "-c", "true"}},
		{"dash in name", []string{"-env", "BAD-NAME", "--", "sh", "-c", "true"}},
		{"duplicate name", []string{"-env", "D", "-env", "D", "--", "sh", "-c", "true"}},
		{"no command", []string{"-env", "D"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			_, stderr, code := runTool(t, map[string]string{"TMPDIR": tmp}, tc.args...)
			if code != 2 {
				t.Fatalf("exit = %d, want 2\nstderr: %s", code, stderr)
			}
			if entries := tempEntries(t, tmp); len(entries) != 0 {
				t.Errorf("a usage error created %q", entries)
			}
		})
	}
}

// TestSIGINTWaitsForTheChild checks that SIGINT to the program neither ends it
// nor is forwarded: it waits for COMMAND, then removes the directories.
func TestSIGINTWaitsForTheChild(t *testing.T) {
	tmp := t.TempDir()
	started := filepath.Join(t.TempDir(), "started")
	marker := filepath.Join(t.TempDir(), "done")
	script := `printf started > "$STARTED"; sleep 0.4; printf done > "$MARKER"; exit 0`
	cmd := exec.Command(tempdirRunBin, "-env", "D", "--", "sh", "-c", script)
	cmd.Env = toolEnv(map[string]string{"TMPDIR": tmp, "STARTED": started, "MARKER": marker})
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting tempdir-run: %v", err)
	}
	waitForFile(t, started, 10*time.Second)
	if err := procsig.SendSignal(cmd.Process.Pid, syscall.SIGINT); err != nil {
		t.Fatalf("sending SIGINT to tempdir-run: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("exit = %v, want 0 after waiting for the child", err)
	}
	if got, err := os.ReadFile(marker); err != nil || strings.TrimSpace(string(got)) != "done" {
		t.Errorf("the program did not wait for the child: marker %q, error %v", got, err)
	}
	if entries := tempEntries(t, tmp); len(entries) != 0 {
		t.Errorf("TMPDIR still holds %q", entries)
	}
}

// TestSIGHUPIsRelayed checks that SIGHUP to the program reaches COMMAND, whose
// signal status (129) becomes the program's status, and the directories are
// removed.
func TestSIGHUPIsRelayed(t *testing.T) {
	tmp := t.TempDir()
	started := filepath.Join(t.TempDir(), "started")
	script := `printf started > "$STARTED"; exec sleep 30`
	cmd := exec.Command(tempdirRunBin, "-env", "D", "--", "sh", "-c", script)
	cmd.Env = toolEnv(map[string]string{"TMPDIR": tmp, "STARTED": started})
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting tempdir-run: %v", err)
	}
	waitForFile(t, started, 10*time.Second)
	if err := procsig.SendSignal(cmd.Process.Pid, syscall.SIGHUP); err != nil {
		t.Fatalf("sending SIGHUP to tempdir-run: %v", err)
	}
	err := cmd.Wait()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 129 {
		t.Fatalf("exit = %v, want 129", err)
	}
	if entries := tempEntries(t, tmp); len(entries) != 0 {
		t.Errorf("TMPDIR still holds %q", entries)
	}
}

// TestStartFailureExits2AndRemovesDirectories checks a command that cannot be
// started leaves no directory behind.
func TestStartFailureExits2AndRemovesDirectories(t *testing.T) {
	tmp := t.TempDir()
	_, stderr, code := runTool(t, map[string]string{"TMPDIR": tmp},
		"-env", "D", "--", "/nonexistent/definitely-not-a-command")
	if code != 2 {
		t.Fatalf("exit = %d, want 2\nstderr: %s", code, stderr)
	}
	if entries := tempEntries(t, tmp); len(entries) != 0 {
		t.Errorf("a start failure left %q", entries)
	}
}

// TestMultipleDirectories checks that every -env gets its own directory.
func TestMultipleDirectories(t *testing.T) {
	tmp := t.TempDir()
	script := `printf '%s\n%s\n' "$A" "$B"`
	stdout, stderr, code := runTool(t, map[string]string{"TMPDIR": tmp},
		"-env", "A", "-env", "B", "--", "sh", "-c", script)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr: %s", code, stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 2 || lines[0] == lines[1] {
		t.Fatalf("directories = %q, want two distinct paths", lines)
	}
	for _, dir := range lines {
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the directory %s still exists", dir)
		}
	}
	if entries := tempEntries(t, tmp); len(entries) != 0 {
		t.Errorf("TMPDIR still holds %q", entries)
	}
}

// TestOnlyTheChildWritesToStdout checks that the program adds nothing to
// stdout, on success and on failure.
func TestOnlyTheChildWritesToStdout(t *testing.T) {
	for _, tc := range []struct {
		name   string
		script string
		code   int
	}{
		{"success", "printf child", 0},
		{"failure", "printf child; exit 3", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runTool(t, map[string]string{"TMPDIR": t.TempDir()},
				"-env", "D", "--", "sh", "-c", tc.script)
			if code != tc.code {
				t.Fatalf("exit = %d, want %d\nstderr: %s", code, tc.code, stderr)
			}
			if stdout != "child" {
				t.Errorf("stdout = %q, want only the child's output", stdout)
			}
		})
	}
}

// TestRootCreatesTheDirectoryUnderIt checks that -root puts the exported
// directory under the named base and that cleanup empties the base again.
func TestRootCreatesTheDirectoryUnderIt(t *testing.T) {
	base := filepath.Join(t.TempDir(), "gate-tmp")
	stdout, stderr, code := runTool(t, map[string]string{"TMPDIR": t.TempDir()},
		"-root", base, "-env", "D", "--", "sh", "-c", `test -d "$D" && printf %s "$D"`)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr: %s", code, stderr)
	}
	dir := strings.TrimSpace(stdout)
	if !strings.HasPrefix(dir, base+string(os.PathSeparator)) {
		t.Fatalf("D = %q, want a directory under -root %q", dir, base)
	}
	if entries := tempEntries(t, base); len(entries) != 0 {
		t.Errorf("-root still holds %q", entries)
	}
}

// TestSuffixIsCreatedBelowTheDirectory checks that -suffix names an existing
// subpath of the exported directory and that cleanup removes the base.
func TestSuffixIsCreatedBelowTheDirectory(t *testing.T) {
	base := filepath.Join(t.TempDir(), "gate-tmp")
	stdout, stderr, code := runTool(t, map[string]string{"TMPDIR": t.TempDir()},
		"-root", base, "-suffix", "deep/sub", "-env", "D",
		"--", "sh", "-c", `test -d "$D" && printf %s "$D"`)
	if code != 0 {
		t.Fatalf("exit = %d, want 0\nstderr: %s", code, stderr)
	}
	dir := strings.TrimSpace(stdout)
	if !strings.HasSuffix(dir, filepath.FromSlash("deep/sub")) {
		t.Fatalf("D = %q, want it to end with deep/sub", dir)
	}
	if entries := tempEntries(t, base); len(entries) != 0 {
		t.Errorf("-root still holds %q", entries)
	}
}

// TestRootAndSuffixUsageErrors checks a relative -root and a suffix that could
// leave the created directory: status 2 and no directory made.
func TestRootAndSuffixUsageErrors(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"relative root", []string{"-root", "relative/root", "-env", "D", "--", "sh", "-c", "true"}},
		{"absolute suffix", []string{"-suffix", "/escape", "-env", "D", "--", "sh", "-c", "true"}},
		{"suffix leaves the directory", []string{"-suffix", "../escape", "-env", "D", "--", "sh", "-c", "true"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			_, stderr, code := runTool(t, map[string]string{"TMPDIR": tmp}, tc.args...)
			if code != 2 {
				t.Fatalf("exit = %d, want 2\nstderr: %s", code, stderr)
			}
			if entries := tempEntries(t, tmp); len(entries) != 0 {
				t.Errorf("a usage error created %q", entries)
			}
		})
	}
}
