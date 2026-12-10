package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// closureInputs builds the inputs of the closure rule by hand.
func closureInputs(tree string, paths []string, byDir map[string]*pkgInfo, byImport map[string]string, listed []listedPackage) *inputs {
	return &inputs{
		tree:     tree,
		module:   "example.com/m",
		changes:  &changeSet{paths: paths},
		byDir:    byDir,
		byImport: byImport,
		listed:   listed,
	}
}

// TestUnitClosureIndirectDep checks that a package whose test binary depends on
// a changed package indirectly gets a whole-package entry.
func TestUnitClosureIndirectDep(t *testing.T) {
	in := closureInputs(t.TempDir(), nil,
		map[string]*pkgInfo{
			"pkg/a": {ImportPath: "example.com/m/pkg/a", Dir: "pkg/a", Name: "a"},
			"pkg/b": {ImportPath: "example.com/m/pkg/b", Dir: "pkg/b", Name: "b"},
		},
		map[string]string{"example.com/m/pkg/a": "pkg/a", "example.com/m/pkg/b": "pkg/b"},
		[]listedPackage{
			{ImportPath: "example.com/m/pkg/b.test", Deps: []string{"example.com/m/pkg/a [example.com/m/pkg/a.test]"}},
		})
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, map[string]bool{"pkg/a": true}, nil, nil)
	if got := s.Format(); !strings.Contains(got, "unit ./pkg/b ") {
		t.Fatalf("output does not select pkg/b:\n%s", got)
	}
}

// TestUnitClosureUnrelated checks that a package unrelated to the change gets
// no entry.
func TestUnitClosureUnrelated(t *testing.T) {
	in := closureInputs(t.TempDir(), nil,
		map[string]*pkgInfo{
			"pkg/a": {ImportPath: "example.com/m/pkg/a", Dir: "pkg/a"},
			"pkg/b": {ImportPath: "example.com/m/pkg/b", Dir: "pkg/b"},
		},
		map[string]string{"example.com/m/pkg/b": "pkg/b"},
		[]listedPackage{
			{ImportPath: "example.com/m/pkg/b.test", Deps: []string{"example.com/m/pkg/z"}},
		})
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, map[string]bool{"pkg/a": true}, nil, nil)
	if got := s.Format(); strings.Contains(got, "unit ./pkg/b") {
		t.Fatalf("output selects an unrelated package:\n%s", got)
	}
}

// TestUnitClosureChangedTestFile checks that a changed _test.go file selects its
// package even when nothing imports it.
func TestUnitClosureChangedTestFile(t *testing.T) {
	tree := writeTree(t, map[string]string{
		"pkg/c/c_test.go": "package c\n",
	})
	in := closureInputs(tree, []string{"pkg/c/c_test.go"},
		map[string]*pkgInfo{"pkg/c": {ImportPath: "example.com/m/pkg/c", Dir: "pkg/c"}},
		map[string]string{"example.com/m/pkg/c": "pkg/c"}, nil)
	dirs, _, testFiles := changedDirs(in)
	if !dirs["pkg/c"] || len(testFiles) != 1 {
		t.Fatalf("changedDirs = %v, %v", dirs, testFiles)
	}
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, dirs, nil, testFiles)
	if got := s.Format(); !strings.Contains(got, "unit ./pkg/c ") {
		t.Fatalf("output does not select pkg/c:\n%s", got)
	}
}

// TestUnitClosureExternalTestPackage checks that a changed external test file
// (`_test` package) counts for its directory's package.
func TestUnitClosureExternalTestPackage(t *testing.T) {
	tree := writeTree(t, map[string]string{
		"pkg/d/d_test.go": "package d_test\n",
	})
	in := closureInputs(tree, []string{"pkg/d/d_test.go"},
		map[string]*pkgInfo{"pkg/d": {ImportPath: "example.com/m/pkg/d", Dir: "pkg/d"}},
		map[string]string{"example.com/m/pkg/d": "pkg/d"}, nil)
	dirs, _, testFiles := changedDirs(in)
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, dirs, nil, testFiles)
	if got := s.Format(); !strings.Contains(got, "unit ./pkg/d ") {
		t.Fatalf("output does not select pkg/d:\n%s", got)
	}
}

// TestUnitClosureTestdata checks that a changed testdata file selects its
// package.
func TestUnitClosureTestdata(t *testing.T) {
	tree := writeTree(t, map[string]string{
		"pkg/e/testdata/sample.json": "{}\n",
	})
	in := closureInputs(tree, []string{"pkg/e/testdata/sample.json"},
		map[string]*pkgInfo{"pkg/e": {ImportPath: "example.com/m/pkg/e", Dir: "pkg/e"}},
		map[string]string{"example.com/m/pkg/e": "pkg/e"},
		[]listedPackage{{ImportPath: "example.com/m/pkg/e.test"}})
	dirs, _, _ := changedDirs(in)
	if !dirs["pkg/e"] {
		t.Fatalf("changedDirs = %v", dirs)
	}
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, dirs, nil, nil)
	if got := s.Format(); !strings.Contains(got, "unit ./pkg/e ") {
		t.Fatalf("output does not select pkg/e:\n%s", got)
	}
}

// TestUnitClosureE2ETag checks that an e2e-tagged test file gives no unit entry.
func TestUnitClosureE2ETag(t *testing.T) {
	tree := writeTree(t, map[string]string{
		"pkg/f/f_test.go": "//go:build e2e\n\npackage f\n",
	})
	in := closureInputs(tree, []string{"pkg/f/f_test.go"},
		map[string]*pkgInfo{"pkg/f": {ImportPath: "example.com/m/pkg/f", Dir: "pkg/f"}},
		map[string]string{"example.com/m/pkg/f": "pkg/f"}, nil)
	dirs, _, testFiles := changedDirs(in)
	if len(dirs) != 0 || len(testFiles) != 0 {
		t.Fatalf("changedDirs = %v, %v, want none", dirs, testFiles)
	}
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, dirs, nil, testFiles)
	if got := s.Format(); strings.Contains(got, "unit ") {
		t.Fatalf("output selects an e2e-tagged test file:\n%s", got)
	}
}

// TestUnitClosureDeletedE2EFile checks that deleting an e2e-tagged test file
// gives no unit entry, classified by the file's build tag at base.
func TestUnitClosureDeletedE2EFile(t *testing.T) {
	dir := newGitRepo(t)
	writeFile(t, dir, "test/e2e/doc.go", "package e2e\n")
	writeFile(t, dir, "test/e2e/x_test.go", "//go:build e2e\n\npackage e2e\n")
	base := commit(t, dir, "base")
	if err := os.Remove(filepath.Join(dir, "test/e2e/x_test.go")); err != nil {
		t.Fatalf("remove test file: %v", err)
	}
	head := commit(t, dir, "delete")
	in := closureInputs(dir, []string{"test/e2e/x_test.go"},
		map[string]*pkgInfo{"test/e2e": {ImportPath: "example.com/m/test/e2e", Dir: "test/e2e", Name: "e2e"}},
		map[string]string{"example.com/m/test/e2e": "test/e2e"}, nil)
	in.repo = dir
	in.changes.base = base
	in.changes.head = head
	dirs, _, testFiles := changedDirs(in)
	if len(dirs) != 0 || len(testFiles) != 0 {
		t.Fatalf("changedDirs = %v, %v, want none", dirs, testFiles)
	}
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, dirs, nil, testFiles)
	if got := s.Format(); strings.Contains(got, "unit ") {
		t.Fatalf("deleted e2e file selected a unit entry:\n%s", got)
	}
}

// TestUnitClosureDeletedUntaggedFile checks that deleting an untagged test file
// selects its package, classified by the file's build tag at base.
func TestUnitClosureDeletedUntaggedFile(t *testing.T) {
	dir := newGitRepo(t)
	writeFile(t, dir, "internal/x/x.go", "package x\n")
	writeFile(t, dir, "internal/x/a_test.go", "package x\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) {}\n")
	base := commit(t, dir, "base")
	if err := os.Remove(filepath.Join(dir, "internal/x/a_test.go")); err != nil {
		t.Fatalf("remove test file: %v", err)
	}
	head := commit(t, dir, "delete")
	in := closureInputs(dir, []string{"internal/x/a_test.go"},
		map[string]*pkgInfo{"internal/x": {ImportPath: "example.com/m/internal/x", Dir: "internal/x", Name: "x"}},
		map[string]string{"example.com/m/internal/x": "internal/x"}, nil)
	in.repo = dir
	in.changes.base = base
	in.changes.head = head
	dirs, _, testFiles := changedDirs(in)
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, dirs, nil, testFiles)
	if got := s.Format(); !strings.Contains(got, "unit ./internal/x ") {
		t.Fatalf("deleted untagged file selected no unit entry:\n%s", got)
	}
}

// TestUnitClosureFixtureModule runs the closure over a real fixture module.
func TestUnitClosureFixtureModule(t *testing.T) {
	tree := writeTree(t, map[string]string{
		"go.mod":          "module example.com/m\n\ngo 1.21\n",
		"pkg/a/a.go":      "package a\n\nfunc A() int { return 1 }\n",
		"pkg/b/b.go":      "package b\n\nimport _ \"example.com/m/pkg/a\"\n",
		"pkg/b/b_test.go": "package b\n\nimport \"testing\"\n\nfunc TestB(t *testing.T) {}\n",
		"pkg/c/c.go":      "package c\n",
	})
	listed, err := listPackages(tree)
	if err != nil {
		t.Fatalf("listPackages: %v", err)
	}
	module, err := modulePath(tree)
	if err != nil {
		t.Fatalf("modulePath: %v", err)
	}
	byDir, byImport := buildPackageMap(listed, module)
	deps, err := listTestDeps(tree)
	if err != nil {
		t.Fatalf("listTestDeps: %v", err)
	}
	in := closureInputs(tree, []string{"pkg/a/a.go"}, byDir, byImport, deps)
	dirs, _, testFiles := changedDirs(in)
	s := newSuggestion("a", "b")
	addUnitClosure(in, s, dirs, nil, testFiles)
	got := s.Format()
	if !strings.Contains(got, "unit ./pkg/b ") {
		t.Fatalf("output does not select pkg/b:\n%s", got)
	}
	if strings.Contains(got, "unit ./pkg/c") {
		t.Fatalf("output selects the unrelated pkg/c:\n%s", got)
	}
}
