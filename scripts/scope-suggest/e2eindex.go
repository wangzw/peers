package main

import (
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// testRound is the round a test file builds in.
type testRound int

const (
	// roundUnit builds without the e2e tag.
	roundUnit testRound = iota
	// roundE2E builds with the e2e tag on Linux.
	roundE2E
	// roundDarwin builds only with the e2e_darwin tag or off Linux.
	roundDarwin
)

// e2eFile is one _test.go file under test/e2e.
type e2eFile struct {
	Path        string // repository-relative slash path
	Dir         string // repository-relative slash directory
	Package     string // "./" package path
	Round       testRound
	Tests       []string
	HasTestMain bool
	Imports     []string // import paths of this module and others
	TopoRefs    []string // harness selector names this file references
}

// e2eIndex indexes the end-to-end test files and the compose file each harness
// topology names.
type e2eIndex struct {
	files      []e2eFile
	byFile     map[string]*e2eFile
	byDir      map[string][]*e2eFile
	e2eTests   map[string][]string // test name in the e2e round to its packages
	topoByName map[string][]string // harness topology name to compose files
	topoByFile map[string][]string // compose file to harness topology names
}

// buildE2EIndex reads the _test.go files under test/e2e and the harness
// topologies of root.
func buildE2EIndex(root string) (*e2eIndex, error) {
	idx := &e2eIndex{
		byFile:     map[string]*e2eFile{},
		byDir:      map[string][]*e2eFile{},
		e2eTests:   map[string][]string{},
		topoByName: map[string][]string{},
		topoByFile: map[string][]string{},
	}
	base := filepath.Join(root, "test", "e2e")
	err := filepath.WalkDir(base, func(p string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		f, err := readE2ETestFile(root, filepath.ToSlash(rel))
		if err != nil {
			return err
		}
		idx.add(f)
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err := idx.buildTopologies(root); err != nil {
		return nil, err
	}
	return idx, nil
}

// add stores one file in the index.
func (idx *e2eIndex) add(f *e2eFile) {
	idx.files = append(idx.files, *f)
	stored := &idx.files[len(idx.files)-1]
	idx.byFile[f.Path] = stored
	idx.byDir[f.Dir] = append(idx.byDir[f.Dir], stored)
	if f.Round == roundE2E {
		for _, name := range f.Tests {
			idx.e2eTests[name] = appendUnique(idx.e2eTests[name], f.Package)
		}
	}
}

// readE2ETestFile parses one _test.go file at root.
func readE2ETestFile(root, rel string) (*e2eFile, error) {
	src, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		return nil, err
	}
	file, err := parser.ParseFile(token.NewFileSet(), rel, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	dir := path.Dir(rel)
	f := &e2eFile{
		Path:    rel,
		Dir:     dir,
		Package: "./" + dir,
		Round:   roundOf(parseConstraint(src)),
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil {
			continue
		}
		switch {
		case fn.Name.Name == "TestMain":
			f.HasTestMain = true
		case strings.HasPrefix(fn.Name.Name, "Test"):
			f.Tests = append(f.Tests, fn.Name.Name)
		}
	}
	sort.Strings(f.Tests)
	for _, spec := range file.Imports {
		if spec.Path == nil {
			continue
		}
		if p := strings.Trim(spec.Path.Value, `"`); p != "" {
			f.Imports = append(f.Imports, p)
		}
	}
	sort.Strings(f.Imports)
	f.TopoRefs = harnessSelectors(file)
	return f, nil
}

// roundOf returns the round a build constraint builds in.
func roundOf(expr constraint.Expr) testRound {
	if expr == nil {
		return roundUnit
	}
	if requiresTag(expr, "e2e_darwin") {
		return roundDarwin
	}
	if !requiresTag(expr, "e2e") {
		return roundUnit
	}
	if buildsLinuxE2E(expr) {
		return roundE2E
	}
	return roundDarwin
}

// buildsLinuxE2E reports whether expr is true with the e2e tag on Linux amd64.
func buildsLinuxE2E(expr constraint.Expr) bool {
	return expr.Eval(func(t string) bool {
		switch t {
		case "e2e", "linux", "amd64", "unix", "gc", "cgo":
			return true
		}
		return false
	})
}

// harnessSelectors returns the names of the harness.X selectors in file.
func harnessSelectors(file *ast.File) []string {
	var names []string
	ast.Inspect(file, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if x, ok := sel.X.(*ast.Ident); ok && x.Name == "harness" {
			names = appendUnique(names, sel.Sel.Name)
		}
		return true
	})
	sort.Strings(names)
	return names
}

// topoDecl is one harness declaration's compose files and identifier
// references.
type topoDecl struct {
	direct []string
	refs   []string
}

// buildTopologies indexes the harness topology names and their compose files.
func (idx *e2eIndex) buildTopologies(root string) error {
	dir := filepath.Join(root, "test", "e2e", "harness")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	decls := map[string]*topoDecl{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		src, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), entry.Name(), src, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, d := range file.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv != nil {
					continue
				}
				info := &topoDecl{}
				if d.Body != nil {
					collectTopology(d.Body, info)
				}
				decls[d.Name.Name] = info
			case *ast.GenDecl:
				if d.Tok != token.VAR {
					continue
				}
				for _, spec := range d.Specs {
					vs, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for _, name := range vs.Names {
						info := &topoDecl{}
						for _, v := range vs.Values {
							collectTopology(v, info)
						}
						decls[name.Name] = info
					}
				}
			}
		}
	}

	for name := range decls {
		files := sortedUnique(topoFiles(name, decls, map[string]bool{}))
		if len(files) == 0 {
			continue
		}
		for _, f := range files {
			idx.topoByName[name] = appendUnique(idx.topoByName[name], f)
			idx.topoByFile[f] = appendUnique(idx.topoByFile[f], name)
		}
	}
	for f := range idx.topoByFile {
		sort.Strings(idx.topoByFile[f])
	}
	return nil
}

// topoFiles returns the compose files the named declaration reaches through its
// own literals and the declarations it references.
func topoFiles(name string, decls map[string]*topoDecl, seen map[string]bool) []string {
	if seen[name] {
		return nil
	}
	seen[name] = true
	info := decls[name]
	if info == nil {
		return nil
	}
	out := append([]string(nil), info.direct...)
	for _, ref := range info.refs {
		out = append(out, topoFiles(ref, decls, seen)...)
	}
	return out
}

// collectTopology adds the compose files named by a Topology literal and the
// identifiers a node references.
func collectTopology(n ast.Node, info *topoDecl) {
	ast.Inspect(n, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.Ident:
			info.refs = appendUnique(info.refs, n.Name)
		case *ast.CompositeLit:
			if id, ok := n.Type.(*ast.Ident); !ok || id.Name != "Topology" {
				return true
			}
			for _, elt := range n.Elts {
				kv, ok := elt.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				key, ok := kv.Key.(*ast.Ident)
				if !ok || key.Name != "file" {
					continue
				}
				lit, ok := kv.Value.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				if f := strings.Trim(lit.Value, `"`); strings.HasSuffix(f, ".yaml") {
					info.direct = appendUnique(info.direct, f)
				}
			}
		}
		return true
	})
}
