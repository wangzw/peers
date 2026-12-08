// Command check-test-layout enforces the rule that the unit tests of a source
// file live in that file's test file. The rule is recorded in CLAUDE.md,
// "Tests".
//
// A test file is a *_test.go file outside the top-level test/ and third_party/
// directories, outside testdata, vendor, node_modules, dotted and underscore
// directories, and outside a nested module. A test file D/N_test.go is allowed
// when any of these holds:
//
//   - D/N.go exists.
//   - N is main, D/main.go does not exist, and the file declares TestMain and
//     no other test, benchmark, fuzz test or example.
//   - N is export, D/export.go does not exist, and the file declares no test,
//     benchmark, fuzz test or example.
//   - N is S_T, D/S.go exists, and T joins, in any order, the spellings of
//     distinct terms of the file's build constraint and of the GOOS and GOARCH
//     its file name implies.
//   - N is S_external, D/S.go exists, and the file's package clause names the
//     external test package.
//
// Every other test file is reported. A baseline file lists the test files that
// broke the rule when it was adopted; a listed file that still breaks the rule
// is exempt.
package main

import (
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// defaultBaseline is the baseline path relative to the module root.
const defaultBaseline = "scripts/check-test-layout/baseline.txt"

// violationReason is the finding text for a test file that breaks the rule.
const violationReason = "test file does not follow the <file>_test.go rule"

func main() {
	root := flag.String("root", ".", "module root to scan")
	baseline := flag.String("baseline", defaultBaseline, "baseline file relative to the root; empty disables the baseline")
	flag.Parse()
	code, err := run(*root, *baseline, os.Stderr)
	if err != nil {
		printf(os.Stderr, "check-test-layout: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// printf writes one line and ignores the error, as a closed stderr is not a
// finding.
func printf(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}

// run scans root, prints one "<path>: <reason>" line per finding to out, and
// returns the process exit code.
func run(root, baselineRel string, out io.Writer) (int, error) {
	dirs, tests, err := collect(root)
	if err != nil {
		return 0, err
	}
	sort.Strings(tests)

	findings := make(map[string]string)
	conforming := make(map[string]bool)
	for _, rel := range tests {
		ok, err := conforms(root, rel, dirs)
		if err != nil {
			return 0, err
		}
		if ok {
			conforming[rel] = true
			continue
		}
		findings[rel] = violationReason
	}
	isTestFile := make(map[string]bool, len(tests))
	for _, rel := range tests {
		isTestFile[rel] = true
	}

	if baselineRel != "" {
		if err := applyBaseline(root, baselineRel, isTestFile, conforming, findings); err != nil {
			return 0, err
		}
	}

	paths := make([]string, 0, len(findings))
	for rel := range findings {
		paths = append(paths, rel)
	}
	sort.Strings(paths)
	for _, rel := range paths {
		printf(out, "%s: %s\n", rel, findings[rel])
	}
	if len(paths) > 0 {
		return 1, nil
	}
	return 0, nil
}

// applyBaseline reads the baseline and drops the findings it lists. It writes a
// finding for every baseline entry that does not exist, names a conforming file
// or is listed twice, and for a baseline that has no entries.
func applyBaseline(root, baselineRel string, isTestFile, conforming map[string]bool, findings map[string]string) error {
	entries, exists, err := readBaseline(filepath.Join(root, filepath.FromSlash(baselineRel)))
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if len(entries) == 0 {
		findings[baselineRel] = "baseline has no entries"
		return nil
	}
	seen := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if seen[entry] {
			findings[entry] = "baseline entry is listed twice"
			continue
		}
		seen[entry] = true
		switch {
		case conforming[entry]:
			findings[entry] = "baseline entry conforms, remove it"
		case isTestFile[entry]:
			delete(findings, entry)
		case fileExists(filepath.Join(root, filepath.FromSlash(entry))):
			findings[entry] = "baseline entry is not a test file the check reads"
		default:
			findings[entry] = "baseline entry does not exist"
		}
	}
	return nil
}

// readBaseline returns the paths in the baseline file. Blank lines and lines
// starting with '#' are ignored. exists reports whether the file is present.
func readBaseline(p string) (paths []string, exists bool, err error) {
	data, err := os.ReadFile(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		paths = append(paths, line)
	}
	return paths, true, nil
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// dirInfo records the source files of one directory.
type dirInfo struct {
	sources map[string]bool
}

// collect walks root and returns the source files of every directory and the
// root-relative path of every test file the rule covers.
func collect(root string) (map[string]*dirInfo, []string, error) {
	dirs := make(map[string]*dirInfo)
	var tests []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel == "." {
				return nil
			}
			if skipDir(root, rel) {
				return filepath.SkipDir
			}
			return nil
		}
		base := path.Base(rel)
		if !strings.HasSuffix(base, ".go") {
			return nil
		}
		if strings.HasSuffix(base, "_test.go") {
			tests = append(tests, rel)
			return nil
		}
		dir := path.Dir(rel)
		di := dirs[dir]
		if di == nil {
			di = &dirInfo{sources: make(map[string]bool)}
			dirs[dir] = di
		}
		di.sources[base] = true
		return nil
	})
	return dirs, tests, err
}

// skipDir reports whether the walk leaves the directory rel alone.
func skipDir(root, rel string) bool {
	switch path.Base(rel) {
	case "testdata", "vendor", "node_modules":
		return true
	}
	base := path.Base(rel)
	if strings.HasPrefix(base, ".") || strings.HasPrefix(base, "_") {
		return true
	}
	if rel == "test" || rel == "third_party" {
		return true
	}
	return fileExists(filepath.Join(root, filepath.FromSlash(rel), "go.mod"))
}

// conforms reports whether the test file rel follows the rule.
func conforms(root, rel string, dirs map[string]*dirInfo) (bool, error) {
	n := strings.TrimSuffix(path.Base(rel), "_test.go")
	di := dirs[path.Dir(rel)]
	hasSource := func(name string) bool {
		return di != nil && di.sources[name]
	}
	if hasSource(n + ".go") {
		return true, nil
	}

	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		return false, err
	}
	f, err := parser.ParseFile(token.NewFileSet(), rel, data, parser.ParseComments)
	if err != nil {
		return false, fmt.Errorf("parse %s: %w", rel, err)
	}
	ff := fileFactsOf(f)

	if n == "main" && !hasSource("main.go") && ff.hasTestMain && !ff.hasTest {
		return true, nil
	}
	if n == "export" && !hasSource("export.go") && !ff.hasTest {
		return true, nil
	}
	if terms := fileTerms(f, path.Base(rel)); len(terms) > 0 {
		parts := strings.Split(n, "_")
		for k := 1; k < len(parts); k++ {
			if !hasSource(strings.Join(parts[:k], "_") + ".go") {
				continue
			}
			if tagsConform(parts[k:], terms) {
				return true, nil
			}
		}
	}
	if s, ok := strings.CutSuffix(n, "_external"); ok && s != "" && hasSource(s+".go") {
		pkg, err := sourcePackage(root, path.Dir(rel), s+".go")
		if err != nil {
			return false, err
		}
		if ff.pkg == pkg+"_test" {
			return true, nil
		}
	}
	return false, nil
}

// fileFacts records the declarations of a test file that go test recognizes.
type fileFacts struct {
	pkg         string
	hasTestMain bool
	hasTest     bool
}

func fileFactsOf(f *ast.File) fileFacts {
	ff := fileFacts{pkg: f.Name.Name}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Recv != nil {
			continue
		}
		name := fn.Name.Name
		if name == "TestMain" && isTestFunc(fn, "M") {
			ff.hasTestMain = true
			continue
		}
		if isTestName(name, "Test") || isTestName(name, "Benchmark") || isTestName(name, "Fuzz") || isExample(fn) {
			ff.hasTest = true
		}
	}
	return ff
}

// isTestName reports whether name is a test, benchmark, fuzz test or example
// name, as go test recognizes it: the prefix followed by a character that is
// not a lower-case letter.
func isTestName(name, prefix string) bool {
	if !strings.HasPrefix(name, prefix) {
		return false
	}
	if len(name) == len(prefix) {
		return true
	}
	r, _ := utf8.DecodeRuneInString(name[len(prefix):])
	return !unicode.IsLower(r)
}

// isTestFunc reports whether fn has the signature go test expects, where arg is
// the testing type's name: T, B, F or M.
func isTestFunc(fn *ast.FuncDecl, arg string) bool {
	if fn.Type.Results != nil && len(fn.Type.Results.List) > 0 {
		return false
	}
	params := fn.Type.Params
	if params == nil || len(params.List) != 1 || len(params.List[0].Names) > 1 {
		return false
	}
	ptr, ok := params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	if id, ok := ptr.X.(*ast.Ident); ok && id.Name == arg {
		return true
	}
	if sel, ok := ptr.X.(*ast.SelectorExpr); ok && sel.Sel.Name == arg {
		return true
	}
	return false
}

// isExample reports whether fn is an example function.
func isExample(fn *ast.FuncDecl) bool {
	if !isTestName(fn.Name.Name, "Example") {
		return false
	}
	if fn.Type.Params != nil && len(fn.Type.Params.List) != 0 {
		return false
	}
	if fn.Type.Results != nil && len(fn.Type.Results.List) != 0 {
		return false
	}
	return fn.Body != nil
}

// sourcePackage returns the package name of the file dir/name.
func sourcePackage(root, dir, name string) (string, error) {
	rel := path.Join(dir, name)
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		return "", err
	}
	f, err := parser.ParseFile(token.NewFileSet(), rel, data, 0)
	if err != nil {
		return "", fmt.Errorf("parse %s: %w", rel, err)
	}
	return f.Name.Name, nil
}

// fileTerms returns the terms of the test file's constraint: the operands of
// the top-level && of its //go:build expression, or the whole expression when
// it has no top-level &&, plus the GOOS and GOARCH its file name implies. An
// operand that is not a tag or a negated tag names no term; the rule requires
// each part of a file name's tags to name a distinct term, so a term it cannot
// spell is simply absent and does not remove the terms that can be spelled.
func fileTerms(f *ast.File, filename string) []string {
	terms := impliedPlatforms(filename)
	if expr := goBuildExpr(f); expr != nil {
		for _, op := range andOperands(expr) {
			if t, ok := tagTerm(op); ok {
				terms = append(terms, t)
			}
		}
	}
	return dedupeStrings(terms)
}

// goBuildExpr returns the file's //go:build expression, or nil. A build
// constraint counts only before the package clause, so a //go:build comment
// anywhere later in the file is ignored.
func goBuildExpr(f *ast.File) constraint.Expr {
	for _, cg := range f.Comments {
		for _, c := range cg.List {
			if c.Pos() > f.Package {
				continue
			}
			if !constraint.IsGoBuild(c.Text) {
				continue
			}
			expr, err := constraint.Parse(c.Text)
			if err != nil {
				return nil
			}
			return expr
		}
	}
	return nil
}

// andOperands returns the operands of the top-level && chain of expr: the whole
// expression when it is not an && expression.
func andOperands(expr constraint.Expr) []constraint.Expr {
	if x, ok := expr.(*constraint.AndExpr); ok {
		return append(andOperands(x.X), andOperands(x.Y)...)
	}
	return []constraint.Expr{expr}
}

// tagTerm returns the term a tag or negated tag names.
func tagTerm(expr constraint.Expr) (string, bool) {
	switch x := expr.(type) {
	case *constraint.TagExpr:
		return x.Tag, true
	case *constraint.NotExpr:
		if tag, ok := x.X.(*constraint.TagExpr); ok {
			return "!" + tag.Tag, true
		}
	}
	return "", false
}

// impliedPlatforms returns the GOOS and GOARCH a file name implies by Go's
// rules: name_GOOS, name_GOARCH, name_GOOS_GOARCH or any of these followed by
// _test.
func impliedPlatforms(filename string) []string {
	name, _, _ := strings.Cut(filename, ".")
	i := strings.Index(name, "_")
	if i < 0 {
		return nil
	}
	l := strings.Split(name[i:], "_")
	if n := len(l); n > 0 && l[n-1] == "test" {
		l = l[:n-1]
	}
	n := len(l)
	if n >= 2 && knownOS[l[n-2]] && knownArch[l[n-1]] {
		return []string{l[n-2], l[n-1]}
	}
	if n >= 1 && (knownOS[l[n-1]] || knownArch[l[n-1]]) {
		return []string{l[n-1]}
	}
	return nil
}

// tagsConform reports whether parts join, in any order, spellings of distinct
// terms.
func tagsConform(parts, terms []string) bool {
	used := make([]bool, len(terms))
	var assign func(i int) bool
	assign = func(i int) bool {
		if i == len(parts) {
			return true
		}
		for j, term := range terms {
			if used[j] || termSpelling(term) != parts[i] {
				continue
			}
			used[j] = true
			if assign(i + 1) {
				return true
			}
			used[j] = false
		}
		return false
	}
	return assign(0)
}

// termSpelling returns the file name spelling of a constraint term.
func termSpelling(term string) string {
	if name, ok := strings.CutPrefix(term, "!"); ok {
		if name == "peers_testenv" {
			return "release"
		}
		return "no" + name
	}
	if term == "peers_testenv" {
		return "testenv"
	}
	return term
}

func dedupeStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := in[:0]
	for _, s := range in {
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

// knownOS and knownArch mirror the names Go accepts as a file name's GOOS and
// GOARCH suffix. They come from Go's internal syslist table.
var (
	knownOS = map[string]bool{
		"aix": true, "android": true, "darwin": true, "dragonfly": true,
		"freebsd": true, "hurd": true, "illumos": true, "ios": true, "js": true,
		"linux": true, "nacl": true, "netbsd": true, "openbsd": true,
		"plan9": true, "solaris": true, "wasip1": true, "windows": true,
		"zos": true,
	}
	knownArch = map[string]bool{
		"386": true, "amd64": true, "amd64p32": true, "arm": true,
		"armbe": true, "arm64": true, "arm64be": true, "loong64": true,
		"mips": true, "mipsle": true, "mips64": true, "mips64le": true,
		"mips64p32": true, "mips64p32le": true, "ppc": true, "ppc64": true,
		"ppc64le": true, "riscv": true, "riscv64": true, "s390": true,
		"s390x": true, "sparc": true, "sparc64": true, "wasm": true,
	}
)
