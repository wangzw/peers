package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const tracedExecHelperEnv = "RSPROBE_TRACED_EXEC"

// TestTracedExecHelper serves cmdTracedExec as the child half of the tests
// below, and skips otherwise. The arguments after the test binary's -- are the
// traced-exec arguments.
func TestTracedExecHelper(t *testing.T) {
	if os.Getenv(tracedExecHelperEnv) == "" {
		t.Skip("traced-exec child process only")
	}
	if err := cmdTracedExec(flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

func runTracedExec(t *testing.T, env []string, args ...string) (*exec.Cmd, *strings.Builder) {
	t.Helper()
	cmdArgs := append([]string{"-test.run=^TestTracedExecHelper$", "--"}, args...)
	cmd := exec.Command(os.Args[0], cmdArgs...)
	cmd.Env = append(os.Environ(), append([]string{tracedExecHelperEnv + "=1"}, env...)...)
	var stderr strings.Builder
	cmd.Stdout = os.Stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the traced-exec helper: %v", err)
	}
	return cmd, &stderr
}

// TestTracedExecRunsTheTargetInPlace checks that an empty RS_TRACE_DIR execs
// the target in the helper's own pid.
func TestTracedExecRunsTheTargetInPlace(t *testing.T) {
	root := t.TempDir()
	pidFile := filepath.Join(root, "pid")
	cmd, stderr := runTracedExec(t, []string{traceDirEnv + "="},
		"--", "/bin/sh", "-c", `printf '%s' "$$" > "$1"`, "sh", pidFile)
	want := fmt.Sprintf("%d", cmd.Process.Pid)
	if err := cmd.Wait(); err != nil {
		t.Fatalf("traced-exec: %v\n%s", err, stderr)
	}
	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("reading the target pid: %v", err)
	}
	if got := string(data); got != want {
		t.Errorf("target pid = %q, want %q: the target must keep the launcher's pid", got, want)
	}
}

// TestTracedExecStartsStrace checks the fixed options, the per-pid trace path
// and that the target arguments pass through verbatim.
func TestTracedExecStartsStrace(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	traceDir := filepath.Join(root, "trace")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the strace directory: %v", err)
	}
	if err := os.MkdirAll(traceDir, 0o700); err != nil {
		t.Fatalf("creating the trace directory: %v", err)
	}
	argsFile := filepath.Join(root, "strace.args")
	const standin = "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$RSPROBE_STRACE_ARGS\"\n"
	if err := os.WriteFile(filepath.Join(bin, "strace"), []byte(standin), 0o755); err != nil {
		t.Fatalf("writing the strace stand-in: %v", err)
	}

	target := []string{"/opt/peers", "mcp", "--agent-type", "claude-code"}
	cmd, stderr := runTracedExec(t, []string{
		traceDirEnv + "=" + traceDir,
		"PATH=" + bin + ":" + os.Getenv("PATH"),
		"RSPROBE_STRACE_ARGS=" + argsFile,
	}, append([]string{"--"}, target...)...)
	if err := cmd.Wait(); err != nil {
		t.Fatalf("traced-exec: %v\n%s", err, stderr)
	}

	data, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("reading the strace arguments: %v", err)
	}
	got := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	want := []string{
		"-D", "-I", "1", "-f", "-qq", "-xx", "-s", "1048576",
		"-e", "signal=none",
		"-e", "trace=" + traceSyscalls,
		"-o", filepath.Join(traceDir, fmt.Sprintf("%d.trace", cmd.Process.Pid)),
		"--",
	}
	want = append(want, target...)
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("strace arguments =\n%v\nwant\n%v", got, want)
	}
}

// TestTracedExecTracesSignalsWhenAsked checks that --signals drops
// signal=none, which would hide the SIGKILL mcp-toggle reads.
func TestTracedExecTracesSignalsWhenAsked(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	traceDir := filepath.Join(root, "trace")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the strace directory: %v", err)
	}
	if err := os.MkdirAll(traceDir, 0o700); err != nil {
		t.Fatalf("creating the trace directory: %v", err)
	}
	argsFile := filepath.Join(root, "strace.args")
	const standin = "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$RSPROBE_STRACE_ARGS\"\n"
	if err := os.WriteFile(filepath.Join(bin, "strace"), []byte(standin), 0o755); err != nil {
		t.Fatalf("writing the strace stand-in: %v", err)
	}

	cmd, stderr := runTracedExec(t, []string{
		traceDirEnv + "=" + traceDir,
		"PATH=" + bin + ":" + os.Getenv("PATH"),
		"RSPROBE_STRACE_ARGS=" + argsFile,
	}, "--signals", "--", "/opt/peers", "mcp")
	if err := cmd.Wait(); err != nil {
		t.Fatalf("traced-exec: %v\n%s", err, stderr)
	}

	data, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("reading the strace arguments: %v", err)
	}
	if strings.Contains(string(data), "signal=none") {
		t.Errorf("--signals still passed signal=none:\n%s", data)
	}
	// -ttt gives each line an epoch time, which mcp-toggle measures against.
	if !strings.Contains(string(data), "\n-ttt\n") {
		t.Errorf("--signals did not pass -ttt:\n%s", data)
	}
	if !strings.Contains(string(data), "-e\ntrace="+traceSyscalls+"\n") {
		t.Errorf("strace arguments lack the syscall set:\n%s", data)
	}
}

// TestTracedExecFailsWhenStraceCannotRun checks that a set RS_TRACE_DIR never
// falls back to an untraced run.
func TestTracedExecFailsWhenStraceCannotRun(t *testing.T) {
	root := t.TempDir()
	traceDir := filepath.Join(root, "trace")
	if err := os.MkdirAll(traceDir, 0o700); err != nil {
		t.Fatalf("creating the trace directory: %v", err)
	}
	emptyBin := filepath.Join(root, "empty")
	if err := os.MkdirAll(emptyBin, 0o755); err != nil {
		t.Fatalf("creating the empty PATH directory: %v", err)
	}
	cmd, stderr := runTracedExec(t, []string{
		traceDirEnv + "=" + traceDir,
		"PATH=" + emptyBin,
	}, "--", "/bin/true")
	if err := cmd.Wait(); err == nil {
		t.Fatalf("traced-exec succeeded with no strace on PATH")
	}
	if !strings.Contains(stderr.String(), "strace") {
		t.Errorf("error does not name strace: %q", stderr.String())
	}
}

// TestTracedExecFailsWhenTheTraceDirectoryIsMissing checks that a set
// RS_TRACE_DIR must name a directory.
func TestTracedExecFailsWhenTheTraceDirectoryIsMissing(t *testing.T) {
	root := t.TempDir()
	cmd, stderr := runTracedExec(t, []string{
		traceDirEnv + "=" + filepath.Join(root, "absent"),
	}, "--", "/bin/true")
	if err := cmd.Wait(); err == nil {
		t.Fatalf("traced-exec succeeded with a missing trace directory")
	}
	if !strings.Contains(stderr.String(), traceDirEnv) {
		t.Errorf("error does not name %s: %q", traceDirEnv, stderr.String())
	}
}
