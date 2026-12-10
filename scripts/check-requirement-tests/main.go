// Command check-requirement-tests checks that the tests a requirement cites
// exist under the name the requirement gives.
//
// It reads the E2E test line of every requirement in docs/prd/features: every
// line beginning "- **E2E test**" belongs to the nearest "### REQ-" heading
// above it, and a line with none is a finding. Only backtick code spans are
// read; everything else on the line is prose.
//
// A span is a location when it is a file path ending .go, .sh or .yml, or a
// repository directory that directly holds a _test.go file. A file name
// without "/" is read in the directory of the nearest earlier location in the
// line. A span is a test name when it is "Test" followed by identifier
// characters, optionally followed by "/" and subtest text; only the part
// before the first "/" is checked, so subtests, Fuzz, Example and Benchmark
// names are not. Every other span is ignored.
//
// A test name is looked for in, in order:
//
//   - a run of names joined only by ", ", " and " or ", and " and directly
//     followed by " in " and a location;
//   - otherwise the nearest earlier location in the line;
//   - otherwise any _test.go file of the repository.
//
// A name exists when a top-level "func <Name>(" is declared in the cited file,
// in a _test.go file directly in the cited directory, or in any _test.go file
// of the repository. Build tags are not interpreted and a cited file must exist
// in the working tree. Only a Go file declares a function, so a test name the
// line pairs with a .sh or .yml file is a finding.
//
// Each finding is one line "<prd file>:<line>: <requirement id>: <problem>",
// naming the cited name or path and the location it was looked for in. The
// program prints every finding and exits 1, and a missing docs/prd/features is
// a failure, not a skip.
package main

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/wangzw/peers/scripts/internal/reqcite"
)

const (
	prdDir     = "docs/prd/features"
	testPrefix = "- **E2E test**"
)

var reqHeading = regexp.MustCompile(`^### (REQ-[A-Za-z0-9-]+)$`)

// checker holds the repository root and caches the declarations it parses.
type checker struct {
	root     string
	decls    map[string]map[string]bool // absolute file path to top-level func names
	repo     map[string]bool            // names declared in any _test.go file
	repoDone bool
}

func main() {
	root, err := repoRoot()
	if err != nil {
		fmt.Fprintln(os.Stderr, "check-requirement-tests:", err)
		os.Exit(1)
	}
	findings, err := check(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, "check-requirement-tests:", err)
		os.Exit(1)
	}
	for _, finding := range findings {
		fmt.Println(finding)
	}
	if len(findings) > 0 {
		os.Exit(1)
	}
}

// repoRoot returns the directory of the nearest go.mod above the working
// directory.
func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("no go.mod found above the working directory")
		}
		dir = parent
	}
}

// check returns every finding for the requirements under root.
func check(root string) ([]string, error) {
	dir := filepath.Join(root, filepath.FromSlash(prdDir))
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", prdDir, err)
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			continue
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)

	c := &checker{root: root, decls: map[string]map[string]bool{}}
	var findings []string
	for _, name := range names {
		rel := path.Join(prdDir, name)
		src, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		findings = append(findings, c.file(rel, string(src))...)
	}
	return findings, nil
}

// file returns the findings of one requirements file.
func (c *checker) file(rel, src string) []string {
	var (
		findings []string
		req      string
	)
	for i, line := range strings.Split(src, "\n") {
		if m := reqHeading.FindStringSubmatch(line); m != nil {
			req = m[1]
			continue
		}
		if !strings.HasPrefix(line, testPrefix) {
			continue
		}
		findings = append(findings, c.line(rel, i+1, req, line)...)
	}
	return findings
}

// line returns the findings of one E2E test line.
func (c *checker) line(rel string, lineNo int, req, line string) []string {
	prefix := fmt.Sprintf("%s:%d: %s: ", rel, lineNo, req)
	if req == "" {
		prefix = fmt.Sprintf("%s:%d: (no requirement): ", rel, lineNo)
	}
	var findings []string
	add := func(format string, args ...any) {
		findings = append(findings, prefix+fmt.Sprintf(format, args...))
	}
	if req == "" {
		add("E2E test line has no preceding ### REQ- heading")
	}

	spans := reqcite.ParseSpans(line, c.root)

	// Check that every cited file exists, and remember the missing ones so a
	// name looked for in a missing file is not reported twice.
	missing := map[string]bool{}
	unresolved := map[int]bool{}
	for i := range spans {
		if spans[i].Kind != reqcite.File && spans[i].Kind != reqcite.Dir {
			continue
		}
		p, isDir, ok := reqcite.ResolveAt(spans, i)
		if !ok {
			unresolved[i] = true
			add("cited file %s has no earlier location to resolve against", spans[i].Text)
			continue
		}
		if isDir {
			continue
		}
		if _, err := os.Stat(filepath.Join(c.root, filepath.FromSlash(p))); err != nil {
			missing[p] = true
			add("cited file %s does not exist", p)
		}
	}

	locFor := reqcite.PairLocations(spans, line)

	for i := range spans {
		if spans[i].Kind != reqcite.Test {
			continue
		}
		name := spans[i].Text
		if k := strings.IndexByte(name, '/'); k >= 0 {
			name = name[:k]
		}
		switch locFor[i] {
		case -1:
			found, err := c.repoDeclares(name)
			if err != nil {
				return append(findings, prefix+fmt.Sprintf("check %s: %v", name, err))
			}
			if !found {
				add("%s is not declared in any _test.go file", name)
			}
		case -2:
			add("%s has no location to be looked for in", name)
		default:
			if unresolved[locFor[i]] {
				continue
			}
			p, isDir, ok := reqcite.ResolveAt(spans, locFor[i])
			if !ok {
				add("%s: cited file %s has no earlier location to resolve against", name, spans[locFor[i]].Text)
				continue
			}
			if isDir {
				found, err := c.dirDeclares(p, name)
				if err != nil {
					return append(findings, prefix+fmt.Sprintf("check %s: %v", name, err))
				}
				if !found {
					add("%s is not declared in a _test.go file in %s", name, p)
				}
				continue
			}
			if missing[p] {
				continue
			}
			if !strings.HasSuffix(p, ".go") {
				add("%s is not declared in %s", name, p)
				continue
			}
			found, err := c.fileDeclares(p, name)
			if err != nil {
				return append(findings, prefix+fmt.Sprintf("check %s: %v", name, err))
			}
			if !found {
				add("%s is not declared in %s", name, p)
			}
		}
	}
	return findings
}

// fileDeclares reports whether the file rel declares a top-level function
// named name.
func (c *checker) fileDeclares(rel, name string) (bool, error) {
	names, err := c.fileNames(filepath.Join(c.root, filepath.FromSlash(rel)))
	if err != nil {
		return false, err
	}
	return names[name], nil
}

// dirDeclares reports whether a _test.go file directly in dir declares a
// top-level function named name.
func (c *checker) dirDeclares(dir, name string) (bool, error) {
	abs := filepath.Join(c.root, filepath.FromSlash(dir))
	entries, err := os.ReadDir(abs)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		names, err := c.fileNames(filepath.Join(abs, entry.Name()))
		if err != nil {
			return false, err
		}
		if names[name] {
			return true, nil
		}
	}
	return false, nil
}

// repoDeclares reports whether any _test.go file of the repository declares a
// top-level function named name.
func (c *checker) repoDeclares(name string) (bool, error) {
	if !c.repoDone {
		names := map[string]bool{}
		err := filepath.WalkDir(c.root, func(p string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if p == c.root {
					return nil
				}
				base := entry.Name()
				if strings.HasPrefix(base, ".") || base == "node_modules" || base == "vendor" || base == "third_party" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(entry.Name(), "_test.go") {
				return nil
			}
			decls, err := c.fileNames(p)
			if err != nil {
				return err
			}
			for n := range decls {
				names[n] = true
			}
			return nil
		})
		if err != nil {
			return false, err
		}
		c.repo = names
		c.repoDone = true
	}
	return c.repo[name], nil
}

// fileNames returns the top-level function names declared in the Go file at
// the absolute path abs.
func (c *checker) fileNames(abs string) (map[string]bool, error) {
	if names, ok := c.decls[abs]; ok {
		return names, nil
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, abs, nil, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Recv == nil {
			names[fn.Name.Name] = true
		}
	}
	c.decls[abs] = names
	return names, nil
}
