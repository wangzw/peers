package main

import (
	"go/build/constraint"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// changedDirs returns the package directories the change touches that build in
// the unit round, the changed files of each, and the changed _test.go files
// among them.
func changedDirs(in *inputs) (map[string]bool, map[string][]string, []string) {
	dirs := map[string]bool{}
	files := map[string][]string{}
	add := func(dir, p string) {
		dirs[dir] = true
		files[dir] = append(files[dir], p)
	}
	var testFiles []string
	for _, p := range in.changes.paths {
		if strings.HasSuffix(p, ".go") {
			dir := path.Dir(p)
			if in.byDir[dir] == nil {
				continue
			}
			if strings.HasSuffix(p, "_test.go") {
				if requiresE2EOrDarwin(in, p) {
					continue
				}
				add(dir, p)
				testFiles = append(testFiles, p)
				continue
			}
			add(dir, p)
			continue
		}
		if in.byDir[path.Dir(p)] != nil {
			add(path.Dir(p), p)
			continue
		}
		if dir, ok := testdataPackage(p); ok && in.byDir[dir] != nil {
			add(dir, p)
		}
	}
	for dir := range files {
		sort.Strings(files[dir])
	}
	sort.Strings(testFiles)
	return dirs, files, testFiles
}

// testdataPackage returns the package directory that holds a non-Go path under
// its testdata directory.
func testdataPackage(p string) (string, bool) {
	if strings.HasPrefix(p, "testdata/") {
		return ".", true
	}
	i := strings.Index(p, "/testdata/")
	if i < 0 {
		return "", false
	}
	return p[:i], true
}

// requiresE2EOrDarwin reports whether the file at head is excluded from the
// default build context by an e2e or e2e_darwin build tag. A file deleted at
// head is classified by its content at base, so deleting an untagged test file
// still gives its package a unit entry.
func requiresE2EOrDarwin(in *inputs, rel string) bool {
	src, err := readChangeFile(in, rel)
	if err != nil {
		return false
	}
	expr := parseConstraint(src)
	if expr == nil {
		return false
	}
	return requiresTag(expr, "e2e") || requiresTag(expr, "e2e_darwin")
}

// readChangeFile returns the content of rel at head, or at base when head
// deleted it.
func readChangeFile(in *inputs, rel string) ([]byte, error) {
	src, err := os.ReadFile(filepath.Join(in.tree, filepath.FromSlash(rel)))
	if err == nil {
		return src, nil
	}
	if !os.IsNotExist(err) {
		return nil, err
	}
	return baseFile(in.repo, in.changes.base, rel)
}

// fileConstraint returns the build constraint of the file at tree, or nil.
func fileConstraint(tree, rel string) constraint.Expr {
	src, err := os.ReadFile(filepath.Join(tree, filepath.FromSlash(rel)))
	if err != nil {
		return nil
	}
	return parseConstraint(src)
}

// parseConstraint returns the build constraint in the header of a Go file.
func parseConstraint(src []byte) constraint.Expr {
	for _, raw := range strings.Split(string(src), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "//go:build ") {
			expr, err := constraint.Parse(line)
			if err != nil {
				return nil
			}
			return expr
		}
		if strings.HasPrefix(line, "// +build ") {
			expr, err := constraint.Parse(line)
			if err != nil {
				return nil
			}
			return expr
		}
		if strings.HasPrefix(line, "//") {
			continue
		}
		break
	}
	return nil
}

// requiresTag reports whether expr is true only when tag is true.
func requiresTag(expr constraint.Expr, tag string) bool {
	return !expr.Eval(func(t string) bool { return t != tag })
}

// addUnitClosure adds the unit entries for the changed packages in dirs and the
// changed test files.
func addUnitClosure(in *inputs, s *Suggestion, dirs map[string]bool, files map[string][]string, testFiles []string) {
	changedImports := map[string]string{}
	for dir := range dirs {
		if info := in.byDir[dir]; info != nil {
			changedImports[info.ImportPath] = dir
		}
	}
	for _, p := range in.listed {
		if !isTestBinary(p) {
			continue
		}
		base := strings.TrimSuffix(p.ImportPath, ".test")
		baseDir := in.byImport[base]
		if baseDir == "" {
			continue
		}
		closure := map[string]bool{base: true}
		for _, dep := range p.Deps {
			if d := normalizeImport(dep); d != "" {
				closure[d] = true
			}
		}
		var matched []string
		for imp, dir := range changedImports {
			if closure[imp] {
				matched = append(matched, dir)
			}
		}
		if len(matched) == 0 {
			continue
		}
		sort.Strings(matched)
		var reasons []string
		for _, dir := range matched {
			reasons = append(reasons, "test deps include changed package "+dir+changedFilesNote(files[dir]))
		}
		s.addPackage(UnitRound, "./"+baseDir, strings.Join(reasons, "; "))
	}
	for _, p := range testFiles {
		dir := path.Dir(p)
		if in.byDir[dir] == nil {
			continue
		}
		s.addPackage(UnitRound, "./"+dir, "changed test file "+p)
	}
}

// changedFilesNote names the changed files behind a changed package.
func changedFilesNote(files []string) string {
	if len(files) == 0 {
		return ""
	}
	return " (" + strings.Join(files, ", ") + ")"
}

// isTestBinary reports whether p is the test binary of a package.
func isTestBinary(p listedPackage) bool {
	return p.ForTest == "" && strings.HasSuffix(p.ImportPath, ".test") && !strings.Contains(p.ImportPath, " [")
}

// normalizeImport returns the base import path of a dependency, dropping the
// "[pkg.test]" suffix of a synthesized test package and the ".test" of a test
// binary.
func normalizeImport(dep string) string {
	if i := strings.Index(dep, " ["); i >= 0 {
		return dep[:i]
	}
	if strings.HasSuffix(dep, ".test") {
		return ""
	}
	return dep
}
