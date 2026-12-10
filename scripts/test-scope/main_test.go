package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// moduleRoot returns the repository root from this package's directory.
func moduleRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("filepath.Abs: %v", err)
	}
	return root
}

// makefileVariables returns the names of the variables the Makefile in dir
// assigns at the top level. A calling make exports its command-line overrides of
// these into every recipe, and a nested make reads them again, so a test that
// starts a nested make must drop them. An assignment is a name with =, :=, ::=,
// ?=, += or !=, optionally after leading spaces and the export, private or
// override word, or a define of a name. A line that starts with a tab is a
// recipe line and is skipped.
func makefileVariables(t *testing.T, dir string) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile: %v", err)
	}
	assign := regexp.MustCompile(`^ *(?:(?:export|private|override) +)*([A-Za-z_][A-Za-z0-9_]*) *(?:!=|\?=|\+=|::=|:=|=)`)
	define := regexp.MustCompile(`^ *(?:(?:export|private|override) +)*define +([A-Za-z_][A-Za-z0-9_]*)`)
	vars := make(map[string]bool)
	inDefine := false
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSuffix(line, "\r")
		if inDefine {
			if strings.TrimSpace(line) == "endef" {
				inDefine = false
			}
			continue
		}
		if strings.HasPrefix(line, "\t") {
			continue
		}
		if m := define.FindStringSubmatch(line); m != nil {
			vars[m[1]] = true
			inDefine = true
			continue
		}
		if m := assign.FindStringSubmatch(line); m != nil {
			vars[m[1]] = true
		}
	}
	return vars
}

// makeEnv drops the make variables a nested make would inherit and points the
// systemd ledger at a fresh file, as the e2e-shards tests do. GATE_TMP_ROOT and
// TMPDIR are a fresh directory and its subdirectory, so the gate can write its
// run directory when the checkout is mounted read-only and the guard accepts
// TMPDIR below its root.
func makeEnv(t *testing.T) []string {
	t.Helper()
	gateRoot := t.TempDir()
	tmp := filepath.Join(gateRoot, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatalf("creating the gate's temporary directory: %v", err)
	}
	makeVars := makefileVariables(t, moduleRoot(t))
	var env []string
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); name == "MAKEFLAGS" || name == "MFLAGS" || name == "MAKELEVEL" || name == "TMPDIR" || makeVars[name] {
			continue
		}
		env = append(env, kv)
	}
	return append(env,
		"GATE_TMP_ROOT="+gateRoot,
		"TMPDIR="+tmp,
		"SYSTEMD_REBUILD_LEDGER="+filepath.Join(t.TempDir(), "systemd-rebuilds.log"))
}

func makeDryRun(t *testing.T, args ...string) string {
	t.Helper()
	out, code := makeRun(t, append([]string{"-n"}, args...)...)
	if code != 0 {
		t.Fatalf("make -n %s exited %d:\n%s", strings.Join(args, " "), code, out)
	}
	return out
}

// makeRun runs make at the module root and returns its combined output and exit
// code.
func makeRun(t *testing.T, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command("make", args...)
	cmd.Dir = moduleRoot(t)
	cmd.Env = makeEnv(t)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0
	}
	var ee *exec.ExitError
	if !errors.As(err, &ee) {
		t.Fatalf("make %s: %v", strings.Join(args, " "), err)
	}
	return string(out), ee.ExitCode()
}

// unitScopeFile writes a valid scope naming one small package.
func unitScopeFile(t *testing.T) string {
	t.Helper()
	return writeScope(t, "unit ./internal/procsig\n")
}

// TestScopeTargetsRefuseBadInput checks that each scope target refuses an empty
// or relative SCOPE, a missing file, a non-empty COVER_DIR and a scope that
// fails the reader's checks, all with exit 2 before any build or test starts.
func TestScopeTargetsRefuseBadInput(t *testing.T) {
	valid := unitScopeFile(t)
	bad := writeScope(t, "run ./x\n")
	missing := filepath.Join(t.TempDir(), "absent-scope.txt")
	cover := filepath.Join(t.TempDir(), "coverage")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"empty", nil, "SCOPE is empty"},
		{"relative", []string{"SCOPE=relative.txt"}, "must name an absolute path"},
		{"missing", []string{"SCOPE=" + missing}, "does not exist"},
		{"coverage", []string{"SCOPE=" + valid, "COVER_DIR=" + cover}, "collects no coverage"},
		{"bad scope", []string{"SCOPE=" + bad}, "unknown keyword"},
	}
	for _, target := range []string{"test-scope", "e2e-scope", "check-scope"} {
		for _, tc := range cases {
			t.Run(target+"/"+tc.name, func(t *testing.T) {
				out, code := makeRun(t, append([]string{target}, tc.args...)...)
				if code != 2 {
					t.Fatalf("make %s exit = %d, want 2:\n%s", target, code, out)
				}
				if !strings.Contains(out, tc.want) {
					t.Errorf("output does not contain %q:\n%s", tc.want, out)
				}
				for _, started := range []string{"go build ./...", "go test ", "golangci-lint", "--no-print-directory lint"} {
					if strings.Contains(out, started) {
						t.Errorf("make %s started %q before the refusal:\n%s", target, started, out)
					}
				}
			})
		}
	}
}

// TestMakeCheckScopeRunsGatesInOrder checks that make -n check-scope lists the
// gates in make check's order and never runs cover-check.
func TestMakeCheckScopeRunsGatesInOrder(t *testing.T) {
	out := makeDryRun(t, "check-scope", "SCOPE="+unitScopeFile(t))
	targets := []string{"tmpdir-check", "lint", "e2e-shards-check", "proto-lint", "gen-check", "test-scope", "e2e-scope", "docs-check"}
	last := -1
	for _, target := range targets {
		idx := strings.Index(out, "--no-print-directory "+target)
		if idx < 0 {
			t.Fatalf("make -n check-scope did not run %s:\n%s", target, out)
		}
		if idx <= last {
			t.Errorf("%s runs out of order:\n%s", target, out)
		}
		last = idx
	}
	if strings.Contains(out, "cover-check") {
		t.Errorf("make -n check-scope runs cover-check:\n%s", out)
	}
}

// TestMakeScopeTargetsPassJobs checks that the scope targets pass their job
// counts to the runner, defaults included.
func TestMakeScopeTargetsPassJobs(t *testing.T) {
	scope := "SCOPE=" + unitScopeFile(t)
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"test default", []string{"test-scope", scope}, "-jobs '4'"},
		{"test raised", []string{"test-scope", scope, "TEST_JOBS=16"}, "-jobs '16'"},
		{"e2e default", []string{"e2e-scope", scope}, "-e2e-jobs '4'"},
		{"e2e raised", []string{"e2e-scope", scope, "E2E_JOBS=6"}, "-e2e-jobs '6'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := makeDryRun(t, tc.args...)
			if !strings.Contains(out, tc.want) {
				t.Errorf("make -n %s did not pass %q to the runner:\n%s", strings.Join(tc.args, " "), tc.want, out)
			}
		})
	}
}

// goWrapper puts a go that records its arguments on PATH and returns the file
// the calls are logged to, so a test can check which go commands a make target
// ran.
func goWrapper(t *testing.T) string {
	t.Helper()
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("find go: %v", err)
	}
	dir := t.TempDir()
	logPath := filepath.Join(dir, "go.log")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + logPath + "'\nexec '" + realGo + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(dir, "go"), []byte(script), 0o755); err != nil {
		t.Fatalf("write the go wrapper: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return logPath
}

// TestMakeE2EScopeNoneRunsNothing checks that a none scope makes e2e-scope say
// in one line that the scope names no test and start no go test with the e2e
// tag.
func TestMakeE2EScopeNoneRunsNothing(t *testing.T) {
	logPath := goWrapper(t)
	out, code := makeRun(t, "e2e-scope", "SCOPE="+writeScope(t, "none\n"))
	if code != 0 {
		t.Fatalf("make e2e-scope exit = %d, want 0:\n%s", code, out)
	}
	if !strings.Contains(out, "scope: none; the scope names no test") {
		t.Errorf("output lacks the none line:\n%s", out)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read the go log: %v", err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.Contains(line, "-tags e2e") {
			t.Errorf("make e2e-scope invoked go with -tags e2e: %q", line)
		}
	}
}

// TestMakeE2EScopeWithoutEntriesRunsNothing checks that a scope without an e2e
// entry prints one line and starts no go test with the e2e tag.
func TestMakeE2EScopeWithoutEntriesRunsNothing(t *testing.T) {
	logPath := goWrapper(t)
	out, code := makeRun(t, "e2e-scope", "SCOPE="+unitScopeFile(t))
	if code != 0 {
		t.Fatalf("make e2e-scope exit = %d, want 0:\n%s", code, out)
	}
	if !strings.Contains(out, "scope: no e2e entries; nothing to run") {
		t.Errorf("output lacks the no-entries line:\n%s", out)
	}
	if strings.Contains(out, "go test ") {
		t.Errorf("make e2e-scope started a go test run:\n%s", out)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read the go log: %v", err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.Contains(line, "-tags e2e") {
			t.Errorf("make e2e-scope invoked go with -tags e2e: %q", line)
		}
	}
}
