package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, realLister{}))
}

// run is the whole command. It returns the process exit status so a test can
// call it directly and see the 2 a refused scope produces. go run reports any
// non-zero status as 1, so the Makefile maps a failed check to 2 itself.
func run(args []string, stdout, stderr io.Writer, l lister) int {
	fs := flag.NewFlagSet("test-scope", flag.ContinueOnError)
	fs.SetOutput(stderr)
	check := fs.Bool("check", false, "check the scope file and exit 0 or 2")
	scopePath := fs.String("scope", "", "scope file to check or run")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	file := *scopePath
	if *check && file == "" && fs.NArg() == 1 {
		file = fs.Arg(0)
	}
	if file == "" {
		fmt.Fprintln(stderr, "test-scope: no scope file: pass -scope <file> or a path after -check")
		return 2
	}
	if fs.NArg() > 0 && !(*check && *scopePath == "") {
		fmt.Fprintf(stderr, "test-scope: unexpected argument %q\n", fs.Arg(0))
		return 2
	}

	data, err := os.ReadFile(file)
	if err != nil {
		fmt.Fprintf(stderr, "test-scope: %v\n", err)
		return 2
	}

	cs, errs := checkScope(file, data, l)
	if len(errs) > 0 {
		for _, e := range errs {
			fmt.Fprintf(stderr, "test-scope: %s\n", e)
		}
		return 2
	}
	if *check {
		return 0
	}
	_ = cs
	fmt.Fprintln(stderr, "test-scope: run mode is not implemented yet")
	return 2
}

// realLister resolves packages and tests through the go tool. Dir, when set,
// is where the go commands run; an empty Dir uses the current directory.
type realLister struct {
	Dir string
}

func (l realLister) goCmd(args ...string) *exec.Cmd {
	cmd := exec.Command("go", args...)
	cmd.Dir = l.Dir
	return cmd
}

func (l realLister) unitPackages() ([]string, error) {
	mod, err := l.modulePath()
	if err != nil {
		return nil, err
	}
	plain, err := l.importPaths(nil, "./...")
	if err != nil {
		return nil, err
	}
	tagged, err := l.importPaths([]string{"-tags", "peers_testenv"}, "./...")
	if err != nil {
		return nil, err
	}
	set := map[string]bool{}
	for _, ip := range append(plain, tagged...) {
		if sp, ok := toSpelling(mod, ip); ok {
			set[sp] = true
		}
	}
	return sortedKeys(set), nil
}

func (l realLister) unitTests(pkg string) (unitTestNames, error) {
	plainFiles, err := l.testFiles(pkg, nil)
	if err != nil {
		return unitTestNames{}, err
	}
	taggedFiles, err := l.testFiles(pkg, []string{"-tags", "peers_testenv"})
	if err != nil {
		return unitTestNames{}, err
	}
	plain := parseTestNames(plainFiles)
	taggedAll := parseTestNames(taggedFiles)
	tagged := map[string]bool{}
	for name := range taggedAll {
		if !plain[name] {
			tagged[name] = true
		}
	}
	return unitTestNames{plain: plain, tagged: tagged}, nil
}

// hookTests walks every unit package and returns those with tests that need
// peers_testenv, alongside the union of their names. It is the slow path unit
// ./... takes; a scoped run reaches the same names through unitTests.
func (l realLister) hookTests() (hookSet, error) {
	sps, err := l.unitPackages()
	if err != nil {
		return hookSet{}, err
	}
	var hs hookSet
	names := map[string]bool{}
	for _, sp := range sps {
		tests, err := l.unitTests(sp)
		if err != nil {
			continue
		}
		if len(tests.tagged) == 0 {
			continue
		}
		hs.packages = append(hs.packages, sp)
		for name := range tests.tagged {
			names[name] = true
		}
	}
	sort.Strings(hs.packages)
	hs.names = sortedKeys(names)
	return hs, nil
}

func (l realLister) e2ePackages() ([]string, error) {
	mod, err := l.modulePath()
	if err != nil {
		return nil, err
	}
	ips, err := l.importPaths([]string{"-tags", "e2e"}, "./test/e2e/...")
	if err != nil {
		return nil, err
	}
	set := map[string]bool{}
	for _, ip := range ips {
		if sp, ok := toSpelling(mod, ip); ok {
			set[sp] = true
		}
	}
	return sortedKeys(set), nil
}

// e2eTests returns pkg's top-level test names built with the e2e tag. It reads
// the declarations from the test files go list reports, so a check never runs a
// package's TestMain or builds its test binary.
func (l realLister) e2eTests(pkg string) ([]string, error) {
	files, err := l.testFiles(pkg, []string{"-tags", "e2e"})
	if err != nil {
		return nil, err
	}
	return sortedKeys(parseTestNames(files)), nil
}

// modulePath returns the module path of the tree the go commands run in.
func (l realLister) modulePath() (string, error) {
	out, err := l.goCmd("list", "-m", "-f", "{{.Path}}").Output()
	if err != nil {
		return "", fmt.Errorf("go list -m: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// importPaths returns the import paths the go tool reports for patterns under
// the extra flags. -e keeps a package the tag only partly builds in the list.
func (l realLister) importPaths(extra []string, patterns ...string) ([]string, error) {
	args := append([]string{"list", "-e"}, extra...)
	args = append(args, "-f", "{{.ImportPath}}")
	args = append(args, patterns...)
	out, err := l.goCmd(args...).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("go list %s: %w: %s", strings.Join(patterns, " "), err, strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, fmt.Errorf("go list %s: %w", strings.Join(patterns, " "), err)
	}
	return strings.Fields(string(out)), nil
}

// goListPackage is the part of one package's `go list -json` output the lister
// reads: where the package is and which files hold its tests.
type goListPackage struct {
	Dir          string
	TestGoFiles  []string
	XTestGoFiles []string
}

// testFiles returns the absolute paths of pkg's test files under the extra
// flags.
func (l realLister) testFiles(pkg string, extra []string) ([]string, error) {
	args := append([]string{"list", "-e", "-json"}, extra...)
	args = append(args, pkg)
	out, err := l.goCmd(args...).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("go list %s: %w: %s", pkg, err, strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, fmt.Errorf("go list %s: %w", pkg, err)
	}
	var p goListPackage
	if err := json.Unmarshal(out, &p); err != nil {
		return nil, fmt.Errorf("go list %s: %w", pkg, err)
	}
	var files []string
	for _, name := range append(append([]string(nil), p.TestGoFiles...), p.XTestGoFiles...) {
		files = append(files, filepath.Join(p.Dir, name))
	}
	return files, nil
}

// parseTestNames returns the top-level Test functions declared in files. It
// reads the declarations without compiling, so a package whose body does not
// type-check still lists its names. TestMain is the package's harness entry
// point, not a test, and go test -list does not report it, so it is left out.
func parseTestNames(files []string) map[string]bool {
	names := map[string]bool{}
	fset := token.NewFileSet()
	for _, file := range files {
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			continue
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Name.Name == "TestMain" {
				continue
			}
			if testNamePattern.MatchString(fn.Name.Name) {
				names[fn.Name.Name] = true
			}
		}
	}
	return names
}

// toSpelling turns a module import path into the "./"-relative spelling a
// scope writes, or reports that the path is outside the module.
func toSpelling(mod, importPath string) (string, bool) {
	if importPath == mod {
		return "./", true
	}
	if strings.HasPrefix(importPath, mod+"/") {
		return "./" + strings.TrimPrefix(importPath, mod+"/"), true
	}
	return "", false
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
