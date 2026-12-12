package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/systemtmp"
)

// resolved returns p with its symbolic links resolved, the value the guard's
// message names.
func resolved(t *testing.T, p string) string {
	t.Helper()
	r, err := filepath.EvalSymlinks(p)
	if err != nil {
		t.Fatalf("EvalSymlinks(%s): %v", p, err)
	}
	return r
}

// TestRunRefusesTemporaryDirectoryInsideRepository covers every path the guard
// must refuse. Each case fails against a guard that accepts everything.
func TestRunRefusesTemporaryDirectoryInsideRepository(t *testing.T) {
	root := t.TempDir()
	resolvedRoot := resolved(t, root)
	deep := filepath.Join(root, "a", "b", "c")
	if err := os.MkdirAll(deep, 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", deep, err)
	}
	gateSibling := filepath.Join(root, ".tmp-sibling")
	if err := os.Mkdir(gateSibling, 0o755); err != nil {
		t.Fatalf("Mkdir(%s): %v", gateSibling, err)
	}
	outside := t.TempDir()
	linkToRoot := filepath.Join(outside, "into-repository")
	if err := os.Symlink(root, linkToRoot); err != nil {
		t.Fatalf("Symlink(%s, %s): %v", linkToRoot, root, err)
	}

	tests := []struct {
		name     string
		gateRoot string
		tmpdir   string
		want     string
	}{
		{"equal to the root", "", root, resolvedRoot},
		{"below the root", "", deep, resolved(t, deep)},
		{"below the root but outside the gate root", "", filepath.Join(root, "a", ".tmp"), filepath.Join(resolvedRoot, "a", ".tmp")},
		{"sibling of the gate root", "", gateSibling, resolved(t, gateSibling)},
		{"symlink outside pointing in", "", linkToRoot, resolvedRoot},
		{"not yet created below the root", "", filepath.Join(root, "not-yet", "deeper"), filepath.Join(resolvedRoot, "not-yet", "deeper")},
		{"outside an explicitly named gate root", filepath.Join(outside, "gate-tmp"), deep, resolved(t, deep)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			code, err := run(root, tt.gateRoot, tt.tmpdir, &out)
			if err != nil {
				t.Fatalf("run(%q, %q, %q): %v", root, tt.gateRoot, tt.tmpdir, err)
			}
			if code != 1 {
				t.Fatalf("run(%q, %q, %q) = %d, want 1; output %q", root, tt.gateRoot, tt.tmpdir, code, out.String())
			}
			if !strings.Contains(out.String(), tt.want) {
				t.Errorf("message does not name the resolved directory %q: %q", tt.want, out.String())
			}
			if !strings.Contains(out.String(), resolvedRoot) {
				t.Errorf("message does not name the root %q: %q", resolvedRoot, out.String())
			}
			if !strings.Contains(out.String(), "outside the repository") {
				t.Errorf("message does not say to use a directory outside the repository: %q", out.String())
			}
			if !strings.Contains(out.String(), "gate temporary root") {
				t.Errorf("message does not name the gate temporary root: %q", out.String())
			}
		})
	}
}

// TestRunAcceptsTemporaryDirectoryOutsideRepository covers every path the guard
// must accept.
func TestRunAcceptsTemporaryDirectoryOutsideRepository(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	linkOut := filepath.Join(root, "outward")
	if err := os.Symlink(outside, linkOut); err != nil {
		t.Fatalf("Symlink(%s, %s): %v", linkOut, outside, err)
	}
	sibling := root + "-sibling"
	if err := os.Mkdir(sibling, 0o755); err != nil {
		t.Fatalf("Mkdir(%s): %v", sibling, err)
	}
	gateDir := filepath.Join(root, ".tmp")
	if err := os.MkdirAll(gateDir, 0o700); err != nil {
		t.Fatalf("MkdirAll(%s): %v", gateDir, err)
	}
	gateRun, err := os.MkdirTemp(gateDir, "tmp.*")
	if err != nil {
		t.Fatalf("MkdirTemp in the gate temporary root: %v", err)
	}
	defer func() {
		if err := os.RemoveAll(gateRun); err != nil {
			t.Errorf("RemoveAll(%s): %v", gateRun, err)
		}
	}()

	tests := []struct {
		name     string
		gateRoot string
		tmpdir   string
	}{
		{"outside the repository", "", outside},
		{"symlink inside pointing out", "", linkOut},
		{"sibling whose name extends the root's", "", sibling},
		{"unset resolves to /tmp", "", ""},
		{"the default gate root", "", filepath.Join(root, ".tmp")},
		{"a run directory under the default gate root", "", gateRun},
		{"not yet created under the default gate root", "", filepath.Join(root, ".tmp", "tmp.not-yet")},
		{"an explicitly named gate root", outside, filepath.Join(outside, "tmp.123")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			code, err := run(root, tt.gateRoot, tt.tmpdir, &out)
			if err != nil {
				t.Fatalf("run(%q, %q, %q): %v", root, tt.gateRoot, tt.tmpdir, err)
			}
			if code != 0 {
				t.Fatalf("run(%q, %q, %q) = %d, want 0; output %q", root, tt.gateRoot, tt.tmpdir, code, out.String())
			}
		})
	}
}

// TestRunRejectsUsageAndResolutionErrors covers the exit 2 cases: a missing
// root argument and a root that cannot be resolved.
func TestRunRejectsUsageAndResolutionErrors(t *testing.T) {
	var out bytes.Buffer
	if _, err := run("", "", t.TempDir(), &out); err == nil {
		t.Error("run with no root argument returned no error, want one")
	}
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := run(missing, "", t.TempDir(), &out); err == nil {
		t.Errorf("run with the unresolvable root %q returned no error, want one", missing)
	}
	loop := filepath.Join(t.TempDir(), "loop")
	if err := os.Symlink(loop, loop); err != nil {
		t.Fatalf("Symlink(%s): %v", loop, err)
	}
	if _, err := run(t.TempDir(), loop, t.TempDir(), &out); err == nil {
		t.Errorf("run with the unresolvable gate root %q returned no error, want one", loop)
	}
}

// makeBinary returns make's path, or skips the test when make is not on PATH.
func makeBinary(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("make")
	if err != nil {
		t.Skip("skipping make-level test: make is not on PATH")
	}
	return path
}

// moduleRoot walks up from the test's working directory, which go test sets to
// the package directory, to the directory holding go.mod.
func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("get current directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod above %s", dir)
		}
		dir = parent
	}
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

// makeDatabaseVariables returns the names of the variables make itself reports
// for the Makefile in dir. The database also lists the variables make defines on
// its own, so the names of an empty Makefile in a fresh directory are
// subtracted. make runs with only PATH set, because a calling make exports its
// own variables and a name such as MAKELEVEL would then appear as a difference.
func makeDatabaseVariables(t *testing.T, dir string) map[string]bool {
	t.Helper()
	makePath := makeBinary(t)
	reported := makeDatabaseNames(t, makePath, dir)
	empty := t.TempDir()
	if err := os.WriteFile(filepath.Join(empty, "Makefile"), nil, 0o644); err != nil {
		t.Fatalf("writing the empty Makefile: %v", err)
	}
	for name := range makeDatabaseNames(t, makePath, empty) {
		delete(reported, name)
	}
	return reported
}

// makeDatabaseNames returns the variable names in the Variables section of the
// database make -p prints for the Makefile in dir. A bogus goal keeps make from
// planning a real target, and -n keeps a catch-all rule from running it.
func makeDatabaseNames(t *testing.T, makePath, dir string) map[string]bool {
	t.Helper()
	cmd := exec.Command(makePath, "-p", "-n", "--no-print-directory", "-f", "Makefile", "__check_tmpdir_variables__")
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("running make -p in %s: %v", dir, err)
		}
	}
	names, ok := databaseVariableNames(out)
	if !ok {
		t.Fatalf("make -p in %s printed no # Variables section:\n%s", dir, out)
	}
	return names
}

// databaseVariableNames returns the variable names in the Variables section of a
// make -p database, and whether that section was found. The section ends at the
// next section header. An entry is a name with an assignment operator, or a
// define whose name stands alone and whose body is skipped to endef.
func databaseVariableNames(out []byte) (map[string]bool, bool) {
	assign := regexp.MustCompile(`^([^ \t=#][^ \t=]*) *(?:!=|\?=|\+=|::=|:=|=)`)
	names := make(map[string]bool)
	inSection := false
	inDefine := false
	for _, line := range strings.Split(string(out), "\n") {
		if !inSection {
			if line == "# Variables" {
				inSection = true
			}
			continue
		}
		if line == "# Pattern-specific Variable Values" || line == "# Directories" ||
			line == "# Implicit Rules" || line == "# Files" {
			break
		}
		if inDefine {
			if line == "endef" {
				inDefine = false
			}
			continue
		}
		if name, ok := strings.CutPrefix(line, "define "); ok {
			names[strings.TrimSpace(name)] = true
			inDefine = true
			continue
		}
		if m := assign.FindStringSubmatch(line); m != nil {
			names[m[1]] = true
		}
	}
	return names, inSection
}

// planDifference returns the first line where got differs from want, with both
// lines, so a failing plan comparison names the change rather than dumping both
// whole plans.
func planDifference(want, got []byte) string {
	w := strings.Split(string(want), "\n")
	g := strings.Split(string(got), "\n")
	for i := 0; i < len(w) && i < len(g); i++ {
		if w[i] != g[i] {
			return fmt.Sprintf("line %d:\n got: %s\nwant: %s", i+1, g[i], w[i])
		}
	}
	if len(w) != len(g) {
		return fmt.Sprintf("got %d lines, want %d", len(g), len(w))
	}
	return "the outputs differ only in trailing bytes"
}

// withoutCallerMakeVars drops the make flags and jobserver, the gate marker and
// every variable the root Makefile assigns, which a calling make exports from
// its command line and which would otherwise change what the started make
// plans.
func withoutCallerMakeVars(env []string, makeVars map[string]bool) []string {
	kept := make([]string, 0, len(env))
	for _, entry := range env {
		name, _, _ := strings.Cut(entry, "=")
		if name == "MAKEFLAGS" || name == "MFLAGS" || name == "MAKELEVEL" || name == "GATE_TMP_RUNNING" || makeVars[name] {
			continue
		}
		kept = append(kept, entry)
	}
	return kept
}

// makeRun builds a make command in dir with tmpdir as TMPDIR.
func makeRun(ctx context.Context, t *testing.T, makePath, dir, tmpdir string, args ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(ctx, makePath, args...)
	cmd.Dir = dir
	cmd.Env = append(withoutCallerMakeVars(os.Environ(), makefileVariables(t, dir)), "TMPDIR="+tmpdir)
	return cmd
}

// syntheticRepository writes a minimal repository that mirrors the real
// Makefile's guard wiring: tmpdir-check runs the real guard against $(CURDIR),
// and test, e2e and check start with the recursive tmpdir-check before their
// first build line. The go.mod gives that build line a module to run in. The
// make-level tests run here rather than in the checkout because make test-as-root
// mounts the checkout read-only, where a gate writing its scratch under it fails
// with EROFS; TestMakefileGatesRunTmpdirCheckFirst checks that the real Makefile
// carries this wiring.
func syntheticRepository(t *testing.T, guardModule string) string {
	t.Helper()
	dir := t.TempDir()
	gomod := "module example.com/synthetic-tmpdir\n\ngo 1.27\n"
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(gomod), 0o644); err != nil {
		t.Fatalf("writing the synthetic go.mod: %v", err)
	}
	makefile := fmt.Sprintf(`.PHONY: tmpdir-check test e2e check

GUARD_MODULE := %s

GATE_TMP_ROOT ?= $(CURDIR)/.tmp

tmpdir-check:
	go -C '$(GUARD_MODULE)' run ./scripts/check-tmpdir '$(CURDIR)' '$(GATE_TMP_ROOT)'

test:
	+$(MAKE) --no-print-directory tmpdir-check
	go build ./...

e2e:
	+$(MAKE) --no-print-directory tmpdir-check
	go build ./...

check:
	+$(MAKE) --no-print-directory tmpdir-check
	$(MAKE) --no-print-directory test
`, guardModule)
	if err := os.WriteFile(filepath.Join(dir, "Makefile"), []byte(makefile), 0o644); err != nil {
		t.Fatalf("writing the synthetic Makefile: %v", err)
	}
	return dir
}

// TestMakeTargetsRefuseRepositoryTmpdir runs each gate with a TMPDIR created
// inside the repository and checks that it is refused before any build starts.
// A TMPDIR that does not exist yet is a limit of this path: go run creates its
// work directory under TMPDIR and fails before the guard runs, so the gate still
// refuses without any work but with go's message rather than the guard's;
// TestRunRefusesTemporaryDirectoryInsideRepository keeps the guard's own
// handling of such a path.
func TestMakeTargetsRefuseRepositoryTmpdir(t *testing.T) {
	makePath := makeBinary(t)
	root := syntheticRepository(t, moduleRoot(t))
	for _, target := range []string{"test", "e2e", "check"} {
		t.Run(target, func(t *testing.T) {
			tmp, err := os.MkdirTemp(root, "inside-repository-")
			if err != nil {
				t.Fatalf("MkdirTemp(%s): %v", root, err)
			}
			defer func() {
				if err := os.RemoveAll(tmp); err != nil {
					t.Errorf("RemoveAll(%s): %v", tmp, err)
				}
			}()

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			out, err := makeRun(ctx, t, makePath, root, tmp, "--no-print-directory", target).CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("make %s did not refuse before the timeout:\n%s", target, out)
			}
			if err == nil {
				t.Fatalf("make %s with a repository TMPDIR succeeded; want the guard to refuse:\n%s", target, out)
			}
			text := string(out)
			if !strings.Contains(text, "is inside the repository") {
				t.Fatalf("make %s did not print the tmpdir guard's message:\n%s", target, text)
			}
			if strings.Contains(text, "go build ./...") {
				t.Errorf("make %s ran go build before refusing:\n%s", target, text)
			}
		})
	}
}

// TestMakeTmpdirCheckAcceptsOutsideTmpdir covers the accepted case without
// running a gate: the dry run shows the guard command and the target exits 0
// with a TMPDIR outside the repository.
func TestMakeTmpdirCheckAcceptsOutsideTmpdir(t *testing.T) {
	makePath := makeBinary(t)
	root := moduleRoot(t)
	outside := systemtmp.Dir(t)
	gateRoot := t.TempDir()

	out, err := makeRun(t.Context(), t, makePath, root, outside, "-n", "tmpdir-check", "GATE_TMP_ROOT="+gateRoot).CombinedOutput()
	if err != nil {
		t.Fatalf("make -n tmpdir-check: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "go run ./scripts/check-tmpdir") {
		t.Errorf("make -n tmpdir-check did not show the guard command:\n%s", out)
	}
	if !strings.Contains(string(out), root) {
		t.Errorf("make -n tmpdir-check did not name the repository root %q:\n%s", root, out)
	}

	out, err = makeRun(t.Context(), t, makePath, root, outside, "tmpdir-check", "GATE_TMP_ROOT="+gateRoot).CombinedOutput()
	if err != nil {
		t.Fatalf("make tmpdir-check with a TMPDIR outside the repository: %v\n%s", err, out)
	}
}

// TestMakeTmpdirCheckAcceptsGateTmpDir checks that the guard accepts a TMPDIR
// at or below the gate temporary root, which is where the wrapper puts it. It
// runs in the synthetic repository, because make test-as-root mounts the real
// checkout read-only.
func TestMakeTmpdirCheckAcceptsGateTmpDir(t *testing.T) {
	makePath := makeBinary(t)
	root := syntheticRepository(t, moduleRoot(t))
	gate := filepath.Join(root, ".tmp")
	if err := os.MkdirAll(gate, 0o700); err != nil {
		t.Fatalf("MkdirAll(%s): %v", gate, err)
	}
	dir, err := os.MkdirTemp(gate, "tmp.*")
	if err != nil {
		t.Fatalf("MkdirTemp(%s): %v", gate, err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("RemoveAll(%s): %v", dir, err)
		}
	})

	out, err := makeRun(t.Context(), t, makePath, root, dir, "tmpdir-check").CombinedOutput()
	if err != nil {
		t.Fatalf("make tmpdir-check with a TMPDIR under the gate root: %v\n%s", err, out)
	}
}

// TestMakeCheckPlanExportsGateTmpRoot checks that make -n check plans the gate
// wrapper rooted at GATE_TMP_ROOT and exporting TMPDIR from there. GATE_TMP_ROOT
// is a temporary directory, so the wrapper's executed '+' lines in the dry run
// write no scratch into the checkout.
func TestMakeCheckPlanExportsGateTmpRoot(t *testing.T) {
	makePath := makeBinary(t)
	root := moduleRoot(t)
	gateRoot := t.TempDir()
	systemTmpdir := t.TempDir()
	out, err := makeRun(t.Context(), t, makePath, root, systemTmpdir, "-n", "check", "GATE_TMP_ROOT="+gateRoot).CombinedOutput()
	if err != nil {
		t.Fatalf("make -n check: %v\n%s", err, out)
	}
	if want := "-root '" + gateRoot + "'"; !strings.Contains(string(out), want) {
		t.Errorf("make -n check does not plan the gate root %s:\n%s", want, out)
	}
	if !strings.Contains(string(out), "-env TMPDIR") {
		t.Errorf("make -n check does not plan exporting TMPDIR from the gate root:\n%s", out)
	}
	if want := "PEERS_TEST_SYSTEM_TMPDIR='" + systemTmpdir + "'"; !strings.Contains(string(out), want) {
		t.Errorf("make -n check does not plan handing the caller's TMPDIR to the tests as %s:\n%s", want, out)
	}
	if !strings.Contains(string(out), "go run ./scripts/tempdir-run") {
		t.Errorf("make -n check does not plan scripts/tempdir-run:\n%s", out)
	}
}

// TestMakeExportsGotmpdirAsTmpdir checks that make exports GOTMPDIR as the
// run's TMPDIR. testing.TempDir creates its directory under GOTMPDIR, so
// without this a test's temporary directory stays at GATE_TMP_ROOT, outside
// the git ceiling, and git discovers the checkout above a test that needs a
// directory outside every repository.
func TestMakeExportsGotmpdirAsTmpdir(t *testing.T) {
	makePath := makeBinary(t)
	root := moduleRoot(t)
	run := t.TempDir()
	// GNU make before 4.0, which macOS ships as /usr/bin/make, has no --eval;
	// a second makefile that adds the probe target works in both versions.
	probe := filepath.Join(t.TempDir(), "print-gotmpdir.mk")
	content := ".PHONY: print-gotmpdir\nprint-gotmpdir:\n\t@echo 'GOTMPDIR=$(GOTMPDIR) TMPDIR=$(TMPDIR)'\n"
	if err := os.WriteFile(probe, []byte(content), 0o644); err != nil {
		t.Fatalf("writing the probe makefile: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	out, err := makeRun(ctx, t, makePath, root, run,
		"--no-print-directory",
		"-f", filepath.Join(root, "Makefile"),
		"-f", probe,
		"print-gotmpdir").CombinedOutput()
	if err != nil {
		t.Fatalf("make print-gotmpdir: %v\n%s", err, out)
	}
	want := "GOTMPDIR=" + run + " TMPDIR=" + run
	if !strings.Contains(string(out), want) {
		t.Fatalf("make printed %q, want it to hold %q", strings.TrimSpace(string(out)), want)
	}
}

// checkPlanTargets is the order make -n check plans the gates in: the guard
// first in check and in each gate it guards. The gate wrapper and body are
// filtered out, so each gate shows as its public name followed by its guard.
var checkPlanTargets = []string{
	"tmpdir-check", "lint", "tmpdir-check", "e2e-shards-check", "tmpdir-check",
	"proto-lint", "tmpdir-check", "gen-check", "tmpdir-check", "test", "tmpdir-check",
	"sdk-check", "tmpdir-check", "e2e", "tmpdir-check", "test-conformance",
	"tmpdir-check", "cover-check", "tmpdir-check", "docs-check", "tmpdir-check",
}

// planTargets returns the targets a make -n check plan starts, in order. The
// gate wrapper (gate-NAME) and its body (_NAME) are implementation details of
// the plan, so they are left out; the guard and the public gate names stay.
func planTargets(out []byte) []string {
	var targets []string
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) >= 3 && filepath.Base(fields[0]) == "make" && fields[1] == "--no-print-directory" {
			target := fields[2]
			if strings.HasPrefix(target, "gate-") || strings.HasPrefix(target, "_") {
				continue
			}
			targets = append(targets, target)
		}
	}
	return targets
}

// TestMakeCheckPlanListsTmpdirCheckFirst checks that make -n check still plans
// every gate in order, with the guard first in check and in each gate it
// guards, and that nothing else about the plan changed.
func TestMakeCheckPlanListsTmpdirCheckFirst(t *testing.T) {
	makePath := makeBinary(t)
	root := moduleRoot(t)
	out, err := makeRun(t.Context(), t, makePath, root, t.TempDir(), "-n", "check", "GATE_TMP_ROOT="+t.TempDir()).CombinedOutput()
	if err != nil {
		t.Fatalf("make -n check: %v\n%s", err, out)
	}

	if got := planTargets(out); !reflect.DeepEqual(got, checkPlanTargets) {
		t.Fatalf("make -n check plans %v, want %v:\n%s", got, checkPlanTargets, out)
	}
	if !strings.Contains(string(out), "go build ./...") {
		t.Errorf("make -n check does not plan the test round's go build:\n%s", out)
	}
}

// TestMakeCheckPlanIgnoresCallerCoverDir checks that the plan a nested make
// prints does not depend on a variable the calling make exported from its
// command line, as make test-as-root exports an empty COVER_DIR into the test
// process.
func TestMakeCheckPlanIgnoresCallerCoverDir(t *testing.T) {
	t.Setenv("COVER_DIR", "")
	makePath := makeBinary(t)
	root := moduleRoot(t)
	out, err := makeRun(t.Context(), t, makePath, root, t.TempDir(), "-n", "check", "GATE_TMP_ROOT="+t.TempDir()).CombinedOutput()
	if err != nil {
		t.Fatalf("make -n check with COVER_DIR empty in the environment: %v\n%s", err, out)
	}
	if got := planTargets(out); !reflect.DeepEqual(got, checkPlanTargets) {
		t.Fatalf("make -n check plans %v, want %v:\n%s", got, checkPlanTargets, out)
	}
}

// TestMakeCheckPlanIgnoresCallerMakeVars checks that the plan a nested make
// prints does not change when the calling make exported any variable the root
// Makefile assigns at the top level, as make check TEST_JOBS=12 E2E_JOBS=6
// E2E_SHARD_JOBS=2 does. The names come from the Makefile, so a variable added
// later is covered without editing a list.
func TestMakeCheckPlanIgnoresCallerMakeVars(t *testing.T) {
	makePath := makeBinary(t)
	root := moduleRoot(t)
	gateRoot := t.TempDir()
	tmp := filepath.Join(gateRoot, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatalf("creating the gate's temporary directory: %v", err)
	}
	vars := makefileVariables(t, root)
	for _, name := range []string{"JOBS", "TEST_JOBS", "E2E_JOBS", "E2E_SHARD_JOBS", "SCOPE"} {
		if !vars[name] {
			t.Fatalf("the Makefile reader found no top-level %s; the plan test would not cover it", name)
		}
	}
	baseline, err := makeRun(t.Context(), t, makePath, root, tmp, "-n", "check", "GATE_TMP_ROOT="+gateRoot).CombinedOutput()
	if err != nil {
		t.Fatalf("make -n check: %v\n%s", err, baseline)
	}
	for name := range vars {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "551")
			out, err := makeRun(t.Context(), t, makePath, root, tmp, "-n", "check", "GATE_TMP_ROOT="+gateRoot).CombinedOutput()
			if err != nil {
				t.Fatalf("make -n check with %s=551 exported: %v\n%s", name, err, out)
			}
			if !bytes.Equal(out, baseline) {
				t.Errorf("a nested make inherited %s=551 from the caller's environment and planned differently:\n%s", name, planDifference(baseline, out))
			}
		})
	}
}

// TestMakefileVariablesMatchMakeDatabase checks the Makefile reader against make
// itself: every variable make reports as assigned by the Makefile must be
// recognized, so a new assignment written in a form the reader does not know
// fails here rather than leaving a leak the plan tests miss. The known names
// fail the test when make reports nothing, which would make the comparison pass
// without checking anything.
func TestMakefileVariablesMatchMakeDatabase(t *testing.T) {
	root := moduleRoot(t)
	vars := makefileVariables(t, root)
	reported := makeDatabaseVariables(t, root)
	for _, name := range []string{"JOBS", "TEST_JOBS", "E2E_JOBS", "E2E_SHARD_JOBS", "SCOPE", "scope_guard"} {
		if !reported[name] {
			t.Fatalf("make reports no top-level %s; the comparison would pass without checking anything", name)
		}
	}
	for name := range reported {
		if strings.HasPrefix(name, ".") {
			continue
		}
		if !vars[name] {
			t.Errorf("makefileVariables misses %q, which make reports as assigned by the Makefile", name)
		}
	}
}

// TestMakefileVariablesRecognizesAssignmentForms covers the forms the Makefile
// does not use today: leading spaces, the export, private and override words,
// !=, and define. It reads the fixture without running make, which keeps the
// forms the reader accepts independent of the make version the test runs under.
func TestMakefileVariablesRecognizesAssignmentForms(t *testing.T) {
	dir := t.TempDir()
	const makefile = `plain = 1
colon := 2
double ::= 3
question ?= 4
plus += 5
shell != echo six
  spaced = 7
export exported = 8
override overridden = 9
private privatevar = 10
define defined
inner = 11
endef
override define overdefined
inner2 = 12
endef
REST = 13
`
	if err := os.WriteFile(filepath.Join(dir, "Makefile"), []byte(makefile), 0o644); err != nil {
		t.Fatalf("writing the fixture Makefile: %v", err)
	}
	vars := makefileVariables(t, dir)
	for _, name := range []string{
		"plain", "colon", "double", "question", "plus", "shell", "spaced",
		"exported", "overridden", "privatevar", "defined", "overdefined", "REST",
	} {
		if !vars[name] {
			t.Errorf("makefileVariables misses %q", name)
		}
	}
	for _, name := range []string{"inner", "inner2"} {
		if vars[name] {
			t.Errorf("makefileVariables reports %q, a line inside a define body", name)
		}
	}
}

// TestMakefileGatesRunTmpdirCheckFirst checks that the real Makefile carries the
// wiring the synthetic repository mirrors, and that every wrapped target hands
// its body to gate-NAME.
func TestMakefileGatesRunTmpdirCheckFirst(t *testing.T) {
	root := moduleRoot(t)
	data, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile: %v", err)
	}
	makefile := string(data)

	phony := ""
	for _, line := range strings.Split(makefile, "\n") {
		if strings.HasPrefix(line, ".PHONY:") {
			phony = line
			break
		}
	}
	if !slices.Contains(strings.Fields(phony), "tmpdir-check") {
		t.Errorf(".PHONY does not list tmpdir-check: %q", phony)
	}

	if got, want := firstRecipeLines(t, makefile, "tmpdir-check", 2), []string{"@mkdir -p '$(GATE_TMP_ROOT)'", "GOTMPDIR='$(GATE_TMP_ROOT)' go run ./scripts/check-tmpdir '$(CURDIR)' '$(GATE_TMP_ROOT)'"}; !reflect.DeepEqual(got, want) {
		t.Errorf("tmpdir-check runs %q, want %q", got, want)
	}
	if !strings.Contains(makefile, "export GIT_CEILING_DIRECTORIES = $(TMPDIR)") {
		t.Error("the Makefile does not export GIT_CEILING_DIRECTORIES as the run directory")
	}
	const guard = "+$(MAKE) --no-print-directory tmpdir-check"
	wrapped := []string{
		"gen", "gen-check", "lint", "e2e-shards-check", "release-notes-check",
		"archive-check", "third-party-check", "vulncheck", "proto-lint", "test",
		"test-as-root", "test-realagent", "sdk-deps", "sdk-check", "sdk-vulncheck",
		"sdk-version", "sdk-prebuild", "test-conformance", "e2e", "e2e-sharded", "cover-report",
		"cover-check", "e2e-darwin", "e2e-darwin-system", "docs-check",
		"site-check", "release-check", "test-scope", "e2e-scope", "check-scope",
		"check",
	}
	scoped := map[string]bool{"test-scope": true, "e2e-scope": true, "check-scope": true}
	for _, target := range wrapped {
		lines := firstRecipeLines(t, makefile, target, 3)
		want := []string{guard, "+$(MAKE) --no-print-directory gate-" + target}
		if scoped[target] {
			want = []string{"$(call scope_guard," + target + ")"}
			want = append(want, guard, "+$(MAKE) --no-print-directory gate-"+target)
		}
		if !reflect.DeepEqual(lines, want) {
			t.Errorf("%s starts with %q, want %q", target, lines, want)
		}
		if got := firstRecipeLine(t, makefile, "_"+target); got == "" {
			t.Errorf("_%s has no recipe line", target)
		}
		for _, name := range []string{"_" + target} {
			if !slices.Contains(strings.Fields(phony), name) {
				t.Errorf(".PHONY does not list %s: %q", name, phony)
			}
		}
		if slices.Contains(strings.Fields(phony), "gate-"+target) {
			t.Errorf(".PHONY lists gate-%s, which stops the gate-%% pattern rule from matching: %q", target, phony)
		}
	}
	if !strings.Contains(makefile, "\nFORCE:\n") || !strings.Contains(makefile, "gate-%: FORCE") {
		t.Error("the gate-% pattern rule does not depend on FORCE")
	}
}

// firstRecipeLines returns up to n recipe lines of target in the Makefile text,
// skipping blank and comment lines before the first one. A recipe line starts
// with a tab.
func firstRecipeLines(t *testing.T, makefile, target string, n int) []string {
	t.Helper()
	lines := strings.Split(makefile, "\n")
	start := -1
	for i, line := range lines {
		if line == target+":" {
			start = i
			break
		}
	}
	if start < 0 {
		t.Fatalf("the Makefile has no %s target", target)
	}
	var got []string
	for _, line := range lines[start+1:] {
		if strings.HasPrefix(line, "\t") {
			got = append(got, strings.TrimPrefix(line, "\t"))
			if len(got) == n {
				return got
			}
			continue
		}
		if line != "" && !strings.HasPrefix(line, "#") {
			break
		}
	}
	return got
}

// firstRecipeLine returns the first recipe line of target in the Makefile text,
// skipping blank and comment lines before it. A recipe line starts with a tab.
func firstRecipeLine(t *testing.T, makefile, target string) string {
	t.Helper()
	lines := strings.Split(makefile, "\n")
	start := -1
	for i, line := range lines {
		if line == target+":" {
			start = i
			break
		}
	}
	if start < 0 {
		t.Fatalf("the Makefile has no %s target", target)
	}
	for _, line := range lines[start+1:] {
		if strings.HasPrefix(line, "\t") {
			return strings.TrimPrefix(line, "\t")
		}
		if line != "" && !strings.HasPrefix(line, "#") {
			break
		}
	}
	t.Fatalf("%s has no recipe line", target)
	return ""
}

// lookPath returns a tool's path, or skips the test when it is not on PATH.
func lookPath(t *testing.T, name string) string {
	t.Helper()
	p, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("skipping: %s is not on PATH", name)
	}
	return p
}

// lintGofmtFind returns the find command the root Makefile's lint gofmt step
// runs, without the surrounding $(...) and shell assignment.
func lintGofmtFind(t *testing.T, makefile string) string {
	t.Helper()
	const start = "find . -type f -name '*.go'"
	i := strings.Index(makefile, start)
	if i < 0 {
		t.Fatalf("the Makefile has no gofmt find command")
	}
	rest := makefile[i:]
	end := strings.Index(rest, `)";`)
	if end < 0 {
		t.Fatalf("the gofmt find command has no closing )\";")
	}
	return rest[:end]
}

// TestLintGofmtSkipsGateTmpDir plants an unformatted Go file under .tmp and one
// outside it, then runs the root Makefile's gofmt find. The outside file is
// listed and the planted one is not, though gofmt itself would flag it.
func TestLintGofmtSkipsGateTmpDir(t *testing.T) {
	gofmt := lookPath(t, "gofmt")
	data, err := os.ReadFile(filepath.Join(moduleRoot(t), "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile: %v", err)
	}
	expr := lintGofmtFind(t, string(data))

	dir := t.TempDir()
	const unformatted = "package x\n\nfunc  f() {}\n"
	planted := filepath.Join(dir, ".tmp", "tmp.123", "bad.go")
	if err := os.MkdirAll(filepath.Dir(planted), 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", filepath.Dir(planted), err)
	}
	outside := filepath.Join(dir, "bad.go")
	for _, p := range []string{planted, outside} {
		if err := os.WriteFile(p, []byte(unformatted), 0o644); err != nil {
			t.Fatalf("writing %s: %v", p, err)
		}
	}

	listed, err := exec.Command(gofmt, "-l", planted).Output()
	if err != nil {
		t.Fatalf("gofmt -l %s: %v", planted, err)
	}
	if strings.TrimSpace(string(listed)) == "" {
		t.Fatalf("gofmt does not flag the planted file, so the test proves nothing")
	}

	cmd := exec.Command("sh", "-c", expr)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("running the Makefile's gofmt find: %v", err)
	}
	var foundOutside, foundPlanted bool
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if !strings.HasSuffix(line, "bad.go") {
			continue
		}
		if strings.Contains(line, "/.tmp/") {
			foundPlanted = true
		} else {
			foundOutside = true
		}
	}
	if !foundOutside {
		t.Errorf("the gofmt find did not list the file outside .tmp:\n%s", out)
	}
	if foundPlanted {
		t.Errorf("the gofmt find listed the file under .tmp:\n%s", out)
	}
}

// TestBufLintSkipsGateTmpDir plants a proto that breaks buf's lint rules under
// .tmp and a valid one outside it, then runs buf lint with the root buf.yaml.
// The planted file is excluded, so lint passes; the same tree without the
// exclusion fails on it.
func TestBufLintSkipsGateTmpDir(t *testing.T) {
	buf := lookPath(t, "buf")
	root := moduleRoot(t)
	config, err := os.ReadFile(filepath.Join(root, "buf.yaml"))
	if err != nil {
		t.Fatalf("reading buf.yaml: %v", err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "buf.yaml"), config, 0o644); err != nil {
		t.Fatalf("writing buf.yaml: %v", err)
	}
	protos := map[string]string{
		"app/v1/thing.proto":            "syntax = \"proto3\";\npackage app.v1;\n\nmessage Thing {\n  string name = 1;\n}\n",
		".tmp/tmp.123/app/v1/bad.proto": "syntax = \"proto3\";\npackage broken;\n\nmessage bad_message {\n  string X = 1;\n}\n",
	}
	for rel, body := range protos {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", filepath.Dir(p), err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatalf("writing %s: %v", p, err)
		}
	}

	out, err := exec.Command(buf, "lint", dir, "--config", filepath.Join(dir, "buf.yaml")).CombinedOutput()
	if err != nil {
		t.Fatalf("buf lint with the root buf.yaml: %v\n%s", err, out)
	}

	var withoutTmp strings.Builder
	for _, line := range strings.Split(string(config), "\n") {
		if strings.TrimSpace(line) == "- .tmp" {
			continue
		}
		withoutTmp.WriteString(line)
		withoutTmp.WriteString("\n")
	}
	if err := os.WriteFile(filepath.Join(dir, "buf-no-tmp.yaml"), []byte(withoutTmp.String()), 0o644); err != nil {
		t.Fatalf("writing buf-no-tmp.yaml: %v", err)
	}
	out, err = exec.Command(buf, "lint", dir, "--config", filepath.Join(dir, "buf-no-tmp.yaml")).CombinedOutput()
	if err == nil {
		t.Fatalf("buf lint without the .tmp exclusion passed; the planted file would be invisible to the test:\n%s", out)
	}
	if !strings.Contains(string(out), ".tmp") {
		t.Errorf("buf's failure does not name the planted file:\n%s", out)
	}
}
