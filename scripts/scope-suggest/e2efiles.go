package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// addE2EFiles adds the e2e entries for changed end-to-end files, testkit
// packages and compose topology files, and returns the paths it consumed.
func addE2EFiles(in *inputs, s *Suggestion) map[string]bool {
	consumed := map[string]bool{}
	for _, p := range in.changes.paths {
		if !strings.HasPrefix(p, "test/e2e/") {
			continue
		}
		switch {
		case strings.HasSuffix(p, ".go"):
			consumed[p] = true
			addChangedE2EGoFile(in, s, p)
		case path.Dir(p) == "test/e2e/compose" && strings.HasSuffix(p, ".yaml"):
			consumed[p] = true
			addChangedCompose(in, s, p)
		}
	}
	addChangedTestkit(in, s)
	return consumed
}

// addChangedE2EGoFile adds the tests a changed Go file of an end-to-end package
// selects, or a comment for a darwin-only file. A file deleted at head is
// classified by its content at base, so a deleted TestMain file still selects
// its package.
func addChangedE2EGoFile(in *inputs, s *Suggestion, p string) {
	indexed := in.e2e.byFile[p]
	var round testRound
	var src []byte
	deleted := false
	if indexed != nil {
		round = indexed.Round
	} else {
		var err error
		src, err = readChangeFile(in, p)
		if err != nil {
			return
		}
		deleted = !existsAtHead(in.tree, p)
		round = roundOf(parseConstraint(src))
	}
	switch round {
	case roundDarwin:
		s.addComment("macOS draft-PR CI: " + p)
		return
	case roundUnit:
		return
	}
	pkg := "./" + path.Dir(p)
	if indexed != nil && indexed.HasTestMain {
		s.addPackage(E2ERound, pkg, "changed end-to-end TestMain file "+p)
		return
	}
	if deleted && hasTestMain(src) {
		s.addPackage(E2ERound, pkg, "deleted end-to-end TestMain file "+p)
		return
	}
	if indexed != nil && len(indexed.Tests) > 0 {
		for _, name := range indexed.Tests {
			s.addTest(E2ERound, pkg, name, "changed end-to-end test file "+p)
		}
		return
	}
	tests, err := helperReachedTests(in, p)
	if err != nil {
		return
	}
	for _, name := range tests {
		s.addTest(E2ERound, pkg, name, "end-to-end test reaches changed file "+p)
	}
}

// existsAtHead reports whether p is present in the exported head tree.
func existsAtHead(tree, p string) bool {
	_, err := os.Stat(filepath.Join(tree, filepath.FromSlash(p)))
	return err == nil
}

// hasTestMain reports whether src declares a TestMain function.
func hasTestMain(src []byte) bool {
	file, err := parser.ParseFile(token.NewFileSet(), "", src, parser.SkipObjectResolution)
	if err != nil {
		return false
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Recv == nil && fn.Name.Name == "TestMain" {
			return true
		}
	}
	return false
}

// addChangedCompose adds the tests that use a topology whose compose file
// changed, or a comment when no topology names it.
func addChangedCompose(in *inputs, s *Suggestion, p string) {
	file := path.Base(p)
	topo := map[string]bool{}
	for _, name := range in.e2e.topoByFile[file] {
		topo[name] = true
	}
	if len(topo) == 0 {
		s.addComment("no rule maps " + p)
		return
	}
	for _, f := range in.e2e.files {
		if f.Round != roundE2E {
			continue
		}
		for _, ref := range f.TopoRefs {
			if !topo[ref] {
				continue
			}
			for _, name := range f.Tests {
				s.addTest(E2ERound, f.Package, name, "scenario file uses harness."+ref+" whose compose file "+p+" changed")
			}
		}
	}
}

// addChangedTestkit adds the tests of the scenarios that import a changed
// test-support package other than the ones the forced-full table covers.
func addChangedTestkit(in *inputs, s *Suggestion) {
	seen := map[string]bool{}
	for _, p := range in.changes.paths {
		dir := path.Dir(p)
		switch {
		case strings.HasPrefix(dir, "internal/testkit/"):
			switch strings.TrimPrefix(dir, "internal/testkit/") {
			case "socktest", "ptytest":
				continue
			}
		case dir == "pkg/peers/peerstest":
		default:
			continue
		}
		if seen[dir] {
			continue
		}
		seen[dir] = true
		imp := in.module + "/" + dir
		for _, f := range in.e2e.files {
			if f.Round != roundE2E || !containsString(f.Imports, imp) {
				continue
			}
			for _, name := range f.Tests {
				s.addTest(E2ERound, f.Package, name, "scenario file imports changed test-support package "+dir)
			}
		}
	}
}

// helperReachedTests returns the e2e tests of p's package that reach a
// top-level declaration of p.
func helperReachedTests(in *inputs, p string) ([]string, error) {
	dir := path.Dir(p)
	decls, err := packageDecls(in.tree, dir)
	if err != nil {
		return nil, err
	}
	targets := map[string]bool{}
	for _, name := range decls[p] {
		targets[name] = true
	}
	if len(targets) == 0 {
		return nil, nil
	}
	refs := map[string][]string{}
	var tests []string
	for file := range decls {
		parsed, err := parseDeclRefs(in.tree, file)
		if err != nil {
			return nil, err
		}
		for name, refsOf := range parsed {
			refs[name] = refsOf
		}
		if f := in.e2e.byFile[file]; f != nil && f.Round == roundE2E {
			tests = append(tests, f.Tests...)
		}
	}
	sort.Strings(tests)
	var out []string
	for _, test := range tests {
		if reachesAny(test, targets, refs) {
			out = append(out, test)
		}
	}
	return out, nil
}

// reachesAny reports whether name or any declaration it reaches is in targets.
func reachesAny(name string, targets map[string]bool, refs map[string][]string) bool {
	seen := map[string]bool{}
	queue := []string{name}
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		if seen[n] {
			continue
		}
		seen[n] = true
		if targets[n] {
			return true
		}
		queue = append(queue, refs[n]...)
	}
	return false
}

// packageDecls returns the top-level names declared in each .go file of dir.
func packageDecls(tree, dir string) (map[string][]string, error) {
	entries, err := os.ReadDir(filepath.Join(tree, filepath.FromSlash(dir)))
	if err != nil {
		return nil, err
	}
	decls := map[string][]string{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		rel := path.Join(dir, entry.Name())
		names, err := topLevelNames(tree, rel)
		if err != nil {
			return nil, err
		}
		decls[rel] = names
	}
	return decls, nil
}

// topLevelNames returns the top-level declaration names of a Go file.
func topLevelNames(tree, rel string) ([]string, error) {
	src, err := os.ReadFile(filepath.Join(tree, filepath.FromSlash(rel)))
	if err != nil {
		return nil, err
	}
	file, err := parser.ParseFile(token.NewFileSet(), rel, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, d := range file.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil {
				names = append(names, d.Name.Name)
			}
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				switch spec := spec.(type) {
				case *ast.ValueSpec:
					for _, n := range spec.Names {
						names = append(names, n.Name)
					}
				case *ast.TypeSpec:
					names = append(names, spec.Name.Name)
				}
			}
		}
	}
	return names, nil
}

// parseDeclRefs returns the identifiers each top-level declaration of a Go file
// references.
func parseDeclRefs(tree, rel string) (map[string][]string, error) {
	src, err := os.ReadFile(filepath.Join(tree, filepath.FromSlash(rel)))
	if err != nil {
		return nil, err
	}
	file, err := parser.ParseFile(token.NewFileSet(), rel, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	out := map[string][]string{}
	for _, d := range file.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil {
				out[d.Name.Name] = identsIn(d)
			}
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				var name string
				switch spec := spec.(type) {
				case *ast.ValueSpec:
					if len(spec.Names) > 0 {
						name = spec.Names[0].Name
					}
				case *ast.TypeSpec:
					name = spec.Name.Name
				}
				if name != "" {
					out[name] = identsIn(spec)
				}
			}
		}
	}
	return out, nil
}

// identsIn returns every identifier name under n.
func identsIn(n ast.Node) []string {
	var names []string
	ast.Inspect(n, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok {
			names = appendUnique(names, id.Name)
		}
		return true
	})
	return names
}

// containsString reports whether list holds s.
func containsString(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}
