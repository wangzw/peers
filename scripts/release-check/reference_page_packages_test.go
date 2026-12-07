package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// TestReleaseCheckRunsEveryReferencePageTest checks that make release-check
// runs the TestReferencePage tests of every package that defines one. The
// required packages come from the module's test files, not from the Makefile,
// and the packages release-check runs come from make's own dry run, so a
// package left out of the target fails here instead of letting a release ship
// a reference page out of line with the code.
func TestReleaseCheckRunsEveryReferencePageTest(t *testing.T) {
	root := moduleRoot(t)
	packages := modulePackages(t, root)
	importOf := make(map[string]string, len(packages))
	for importPath, dir := range packages {
		importOf[dir] = importPath
	}

	required := make(map[string]bool)
	for _, dir := range packages {
		if definesReferencePageTest(t, dir) {
			required[dir] = true
		}
	}
	if len(required) == 0 {
		t.Fatal("no package defines a TestReferencePage test, so this check verifies nothing")
	}

	run := releaseCheckPackages(t, root, packages)
	for dir := range required {
		if !run[dir] {
			t.Errorf("make release-check does not run %s, which defines a TestReferencePage test", importOf[dir])
		}
	}

	if t.Failed() {
		names := make([]string, 0, len(run))
		for dir := range run {
			names = append(names, importOf[dir])
		}
		sort.Strings(names)
		t.Logf("make -n release-check runs: %s", strings.Join(names, ", "))
	}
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

// modulePackages maps each package of the module to its directory.
func modulePackages(t *testing.T, root string) map[string]string {
	t.Helper()
	cmd := exec.Command("go", "list", "-f", "{{.ImportPath}} {{.Dir}}", "./...")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	packages := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		importPath, dir, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		packages[importPath] = dir
	}
	return packages
}

// definesReferencePageTest reports whether a package directory holds a test
// function whose name starts with TestReferencePage.
func definesReferencePageTest(t *testing.T, dir string) bool {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		t.Fatalf("glob %s: %v", dir, err)
	}
	for _, path := range matches {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		for _, line := range strings.Split(string(src), "\n") {
			if strings.HasPrefix(line, "func TestReferencePage") {
				return true
			}
		}
	}
	return false
}

// releaseCheckPackages runs make release-check in dry-run mode and returns the
// directories of the module's packages its TestReferencePage test command
// names. A name may be an import path or a path relative to the module root.
func releaseCheckPackages(t *testing.T, root string, known map[string]string) map[string]bool {
	t.Helper()
	cmd := exec.Command("make", "-n", "release-check", "VERSION=v9.9.9")
	cmd.Dir = root
	cmd.Env = withoutMakeflags(os.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n release-check: %v\n%s", err, out)
	}
	dirs := make(map[string]bool, len(known))
	for _, dir := range known {
		dirs[dir] = true
	}
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.Contains(line, "TestReferencePage") {
			continue
		}
		run := make(map[string]bool)
		for _, field := range strings.Fields(line) {
			switch {
			case known[field] != "":
				run[known[field]] = true
			case dirs[field]:
				run[field] = true
			case strings.HasPrefix(field, "./"):
				if dir := filepath.Join(root, field); dirs[dir] {
					run[dir] = true
				}
			}
		}
		return run
	}
	t.Fatalf("make -n release-check printed no command running TestReferencePage:\n%s", out)
	return nil
}

// withoutMakeflags drops the variables that would carry this make run's flags
// and jobserver into the nested make, which cannot use them.
func withoutMakeflags(env []string) []string {
	kept := make([]string, 0, len(env))
	for _, entry := range env {
		name, _, _ := strings.Cut(entry, "=")
		switch name {
		case "MAKEFLAGS", "MFLAGS", "MAKELEVEL":
			continue
		}
		kept = append(kept, entry)
	}
	return kept
}
