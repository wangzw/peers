package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// runLib sources lib.sh in bash with R and PROBE set, as scripts_test.go does,
// and runs script with the remaining arguments as $2, $3, ...
func runLib(t *testing.T, root, script string, args ...string) (string, string, int) {
	t.Helper()
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	cmdArgs := append([]string{"-c", script, "bash", lib}, args...)
	cmd := exec.Command("bash", cmdArgs...)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	code := 0
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("running lib.sh: %v", err)
		}
		code = exitErr.ExitCode()
	}
	return stdout.String(), stderr.String(), code
}

// TestRsPrivateDirIsFreshAndPrivate checks that each call returns a new 0700
// directory under R.
func TestRsPrivateDirIsFreshAndPrivate(t *testing.T) {
	root := t.TempDir()
	stdout, stderr, code := runLib(t, root, `source "$1"; rs_private_dir "token-$PROBE"; rs_private_dir "token-$PROBE"`)
	if code != 0 {
		t.Fatalf("rs_private_dir exited %d\nstderr: %s", code, stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 2 {
		t.Fatalf("rs_private_dir printed %q, want two paths", stdout)
	}
	if lines[0] == lines[1] {
		t.Fatalf("both calls returned %q, want fresh directories", lines[0])
	}
	for _, dir := range lines {
		if !strings.HasPrefix(dir, root+string(os.PathSeparator)) {
			t.Errorf("directory %q is not under R %q", dir, root)
		}
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("inspecting %q: %v", dir, err)
		}
		if !info.IsDir() {
			t.Errorf("%q is not a directory", dir)
		}
		if perm := info.Mode().Perm(); perm != 0o700 {
			t.Errorf("%q has mode %o, want 0700", dir, perm)
		}
	}
}

// TestRsRemoveSuffixesRemovesOnlyMatchingFiles checks the success path, the
// unexpected-entry failure and the empty-argument refusal.
func TestRsRemoveSuffixesRemovesOnlyMatchingFiles(t *testing.T) {
	const script = `source "$1"; rc=0; rs_remove_suffixes "$2" .token .scan.txt || rc=$?; printf 'rc=%s\n' "$rc"`

	t.Run("only matching files", func(t *testing.T) {
		root := t.TempDir()
		dir := filepath.Join(root, "clean")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
		for _, name := range []string{"a.token", "b.scan.txt"} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("x\n"), 0o600); err != nil {
				t.Fatalf("writing %s: %v", name, err)
			}
		}
		stdout, stderr, code := runLib(t, root, script, dir)
		if code != 0 {
			t.Fatalf("the helper exited %d\nstderr: %s", code, stderr)
		}
		if got := strings.TrimSpace(stdout); got != "rc=0" {
			t.Fatalf("helper printed %q, want rc=0", got)
		}
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the directory still exists: %v", err)
		}
	})

	t.Run("unexpected file keeps the directory", func(t *testing.T) {
		root := t.TempDir()
		dir := filepath.Join(root, "other")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
		for _, name := range []string{"a.token", "c.other"} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("x\n"), 0o600); err != nil {
				t.Fatalf("writing %s: %v", name, err)
			}
		}
		stdout, stderr, code := runLib(t, root, script, dir)
		if code != 0 {
			t.Fatalf("the helper exited %d\nstderr: %s", code, stderr)
		}
		if got := strings.TrimSpace(stdout); got != "rc=1" {
			t.Fatalf("helper printed %q, want rc=1", got)
		}
		if !strings.Contains(stderr, "still holds other entries") {
			t.Errorf("stderr does not report the remaining entry: %s", stderr)
		}
		if _, err := os.Stat(filepath.Join(dir, "c.other")); err != nil {
			t.Errorf("the unexpected file was removed: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "a.token")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("a.token still exists: %v", err)
		}
	})

	t.Run("unexpected subdirectory keeps it", func(t *testing.T) {
		root := t.TempDir()
		dir := filepath.Join(root, "subdir")
		if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o700); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
		if err := os.WriteFile(filepath.Join(dir, "a.token"), []byte("x\n"), 0o600); err != nil {
			t.Fatalf("writing a.token: %v", err)
		}
		stdout, _, code := runLib(t, root, script, dir)
		if code != 0 {
			t.Fatalf("the helper exited %d", code)
		}
		if got := strings.TrimSpace(stdout); got != "rc=1" {
			t.Fatalf("helper printed %q, want rc=1", got)
		}
		if info, err := os.Stat(filepath.Join(dir, "sub")); err != nil || !info.IsDir() {
			t.Errorf("the subdirectory was removed: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "a.token")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("a.token still exists: %v", err)
		}
	})

	t.Run("empty argument", func(t *testing.T) {
		root := t.TempDir()
		stdout, stderr, code := runLib(t, root, script, "")
		if code != 0 {
			t.Fatalf("the helper exited %d\nstderr: %s", code, stderr)
		}
		if got := strings.TrimSpace(stdout); got != "rc=1" {
			t.Fatalf("helper printed %q, want rc=1", got)
		}
		if !strings.Contains(stderr, "refusing an empty directory name") {
			t.Errorf("stderr does not report the refusal: %s", stderr)
		}
	})
}

// TestRsWithholdOutMovesTheEvidence checks that withholding takes $OUT out of
// the upload path and leaves its content under $R/withheld-$PROBE.*.
func TestRsWithholdOutMovesTheEvidence(t *testing.T) {
	root := t.TempDir()
	out := filepath.Join(root, "out", "selftest")
	if err := os.MkdirAll(out, 0o700); err != nil {
		t.Fatalf("creating %s: %v", out, err)
	}
	if err := os.WriteFile(filepath.Join(out, "evidence.txt"), []byte("evidence\n"), 0o600); err != nil {
		t.Fatalf("writing the evidence: %v", err)
	}

	stdout, stderr, code := runLib(t, root, `source "$1"; rs_withhold_out`)
	if code != 0 {
		t.Fatalf("rs_withhold_out exited %d\nstderr: %s", code, stderr)
	}
	withheld := strings.TrimSpace(stdout)
	if withheld == "" {
		t.Fatalf("rs_withhold_out printed nothing")
	}
	if !strings.HasPrefix(withheld, root+string(os.PathSeparator)+"withheld-selftest.") {
		t.Errorf("withheld directory = %q, want one under R/withheld-selftest.*", withheld)
	}
	if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("$OUT still exists after withholding: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(withheld, "out", "evidence.txt"))
	if err != nil {
		t.Fatalf("reading the withheld evidence: %v", err)
	}
	if string(data) != "evidence\n" {
		t.Errorf("withheld evidence = %q, want it unchanged", data)
	}
}
