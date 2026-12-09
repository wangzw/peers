package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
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
	outside := t.TempDir()
	linkToRoot := filepath.Join(outside, "into-repository")
	if err := os.Symlink(root, linkToRoot); err != nil {
		t.Fatalf("Symlink(%s, %s): %v", linkToRoot, root, err)
	}

	tests := []struct {
		name   string
		tmpdir string
		want   string
	}{
		{"equal to the root", root, resolvedRoot},
		{"below the root", deep, resolved(t, deep)},
		{"symlink outside pointing in", linkToRoot, resolvedRoot},
		{"not yet created below the root", filepath.Join(root, "not-yet", "deeper"), filepath.Join(resolvedRoot, "not-yet", "deeper")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			code, err := run(root, tt.tmpdir, &out)
			if err != nil {
				t.Fatalf("run(%q, %q): %v", root, tt.tmpdir, err)
			}
			if code != 1 {
				t.Fatalf("run(%q, %q) = %d, want 1; output %q", root, tt.tmpdir, code, out.String())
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

	tests := []struct {
		name   string
		tmpdir string
	}{
		{"outside the repository", outside},
		{"symlink inside pointing out", linkOut},
		{"sibling whose name extends the root's", sibling},
		{"unset resolves to /tmp", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			code, err := run(root, tt.tmpdir, &out)
			if err != nil {
				t.Fatalf("run(%q, %q): %v", root, tt.tmpdir, err)
			}
			if code != 0 {
				t.Fatalf("run(%q, %q) = %d, want 0; output %q", root, tt.tmpdir, code, out.String())
			}
		})
	}
}

// TestRunRejectsUsageAndResolutionErrors covers the exit 2 cases: a missing
// root argument and a root that cannot be resolved.
func TestRunRejectsUsageAndResolutionErrors(t *testing.T) {
	var out bytes.Buffer
	if _, err := run("", t.TempDir(), &out); err == nil {
		t.Error("run with no root argument returned no error, want one")
	}
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := run(missing, t.TempDir(), &out); err == nil {
		t.Errorf("run with the unresolvable root %q returned no error, want one", missing)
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

// withoutCallerMakeVars drops the make flags and jobserver and the variables a
// calling make exports from its command line, which would otherwise change
// what the started make plans.
func withoutCallerMakeVars(env []string) []string {
	kept := make([]string, 0, len(env))
	for _, entry := range env {
		name, _, _ := strings.Cut(entry, "=")
		switch name {
		case "MAKEFLAGS", "MFLAGS", "MAKELEVEL",
			"COVER_DIR", "COVER_TOTAL", "COVER_PACKAGE", "COVER_INPUTS", "COVER_FORMAT",
			"E2E_TIER", "E2E_PKGS", "E2E_RUN", "JOBS":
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
	cmd.Env = append(withoutCallerMakeVars(os.Environ()), "TMPDIR="+tmpdir)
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

tmpdir-check:
	go -C '$(GUARD_MODULE)' run ./scripts/check-tmpdir '$(CURDIR)'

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
	outside := t.TempDir()

	out, err := makeRun(t.Context(), t, makePath, root, outside, "-n", "tmpdir-check").CombinedOutput()
	if err != nil {
		t.Fatalf("make -n tmpdir-check: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "go run ./scripts/check-tmpdir") {
		t.Errorf("make -n tmpdir-check did not show the guard command:\n%s", out)
	}
	if !strings.Contains(string(out), root) {
		t.Errorf("make -n tmpdir-check did not name the repository root %q:\n%s", root, out)
	}

	out, err = makeRun(t.Context(), t, makePath, root, outside, "tmpdir-check").CombinedOutput()
	if err != nil {
		t.Fatalf("make tmpdir-check with a TMPDIR outside the repository: %v\n%s", err, out)
	}
}

// checkPlanTargets is the order make -n check plans the gates in: the guard
// first in check and in each gate it guards.
var checkPlanTargets = []string{
	"tmpdir-check", "lint", "e2e-shards-check", "proto-lint", "gen-check",
	"test", "tmpdir-check", "e2e", "tmpdir-check", "cover-check", "docs-check",
}

// planTargets returns the targets a make -n check plan starts, in order.
func planTargets(out []byte) []string {
	var targets []string
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) >= 3 && filepath.Base(fields[0]) == "make" && fields[1] == "--no-print-directory" {
			targets = append(targets, fields[2])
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
	out, err := makeRun(t.Context(), t, makePath, root, t.TempDir(), "-n", "check").CombinedOutput()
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
	out, err := makeRun(t.Context(), t, makePath, root, t.TempDir(), "-n", "check").CombinedOutput()
	if err != nil {
		t.Fatalf("make -n check with COVER_DIR empty in the environment: %v\n%s", err, out)
	}
	if got := planTargets(out); !reflect.DeepEqual(got, checkPlanTargets) {
		t.Fatalf("make -n check plans %v, want %v:\n%s", got, checkPlanTargets, out)
	}
}

// TestMakefileGatesRunTmpdirCheckFirst checks that the real Makefile carries the
// wiring the synthetic repository mirrors.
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

	if got, want := firstRecipeLine(t, makefile, "tmpdir-check"), "go run ./scripts/check-tmpdir '$(CURDIR)'"; got != want {
		t.Errorf("tmpdir-check runs %q, want %q", got, want)
	}
	const guard = "+$(MAKE) --no-print-directory tmpdir-check"
	for _, target := range []string{"test", "e2e", "check"} {
		if got := firstRecipeLine(t, makefile, target); got != guard {
			t.Errorf("%s starts with %q, want %q", target, got, guard)
		}
	}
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
