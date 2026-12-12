// Command check-tmp-writes rejects a new hard-coded /tmp or /var/tmp write in
// test code, the end-to-end harness, scripts and the Python and TypeScript test
// files.
//
// The scan covers every Go file that is a test file, every Go file under test/,
// internal/testkit/ and scripts/, the shell scripts under scripts/ and test/
// except scripts/install.sh, which installs on users' machines, the Makefile,
// and the Python files under sdk/python/tests/ and test/conformance/drivers/
// and the TypeScript files under sdk/typescript/test/ and
// test/conformance/drivers/. It flags a host filesystem call whose path
// argument is a hard-coded /tmp or /var/tmp path: in Go os.MkdirTemp,
// os.CreateTemp, os.Create, os.WriteFile, os.Mkdir, os.MkdirAll and os.OpenFile
// and their ioutil forms; in Python the tempfile calls with a dir argument,
// open and os.open for writing, os.mkdir, os.makedirs, Path.mkdir, touch,
// write_text, write_bytes and Path.open; in TypeScript the fs mkdtemp, mkdir,
// writeFile, appendFile and createWriteStream calls and open with a write flag;
// in both a mktemp execution in a subprocess or child_process call. A mktemp
// execution in a shell script is flagged as before. The path is resolved
// through the forms a test writes it in. In Go a string literal, a
// package-level string constant, a literal-led filepath.Join or path.Join, a
// literal-led concatenation, a field of a package-level variable, a function
// parameter a caller passes such a path to, and a loop or local variable that
// holds one are followed; a path a function returns and a path in a
// package-level variable itself are not. In Python and TypeScript a string
// literal, a module-level constant, a literal-led join, resolve or
// concatenation and a local variable in the same function are followed; a path
// a function returns and a parameter a caller passes are not. A string literal
// on its own is not a finding; a path a compose file names is not scanned, and
// an argument of exec.Command("docker", "exec", ...) is a container path, not a
// host write.
//
// An intended exception carries its reason on the same line or on the line
// above:
//
//	//tmp:allow the short fallback when TMPDIR's socket path is too long
//	os.MkdirTemp("/tmp", "socktest-")
//
// The marker is //tmp:allow in Go and TypeScript, # tmp:allow in shell scripts,
// Python and the Makefile. A marker on its own line exempts the next line; a
// marker at the end of a line exempts only that line. A bare marker is a
// finding, and so is a marker that exempts nothing.
package main

import (
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const (
	goAllowPrefix    = "//tmp:allow"
	shellAllowPrefix = "# tmp:allow"
	// installScript installs on users' machines, so it is out of scope.
	installScript = "scripts/install.sh"
)

// finalLine is the summary printed after the findings.
const finalLine = "a hard-coded /tmp or /var/tmp write may not appear in tests, the harness or scripts. Write run scratch under TMPDIR with t.TempDir, os.MkdirTemp(\"\", ...), socktest or systemtmp; an intended exception carries //tmp:allow <reason> (or # tmp:allow <reason> in shell scripts, Python and the Makefile) on the same line or the line above."

// skipDirs are root-relative directories the rule leaves alone.
var skipDirs = []string{
	".git", ".claude", ".workflow", ".tmp", ".site-build", ".cover", "dist",
	"docs", "third_party", "vendor",
	"sdk/python/dist", "sdk/python/htmlcov",
	"sdk/typescript/dist", "sdk/typescript/build", "sdk/typescript/prebuilds",
	"sdk/typescript/coverage",
	"scripts/check-tmp-writes",
}

// skipNames are directory names the rule leaves alone at any depth.
var skipNames = map[string]bool{
	"node_modules": true,
	".venv":        true,
	"__pycache__":  true,
}

// skipRel reports whether rel is under a skipped directory.
func skipRel(rel string) bool {
	for _, skip := range skipDirs {
		if rel == skip || strings.HasPrefix(rel, skip+"/") {
			return true
		}
	}
	for _, part := range strings.Split(rel, "/") {
		if skipNames[part] {
			return true
		}
	}
	return false
}

// finding is one hard-coded temporary path written by a host filesystem call,
// or a marker that exempts no call.
type finding struct {
	file string
	line int
	call string
	path string
}

func main() {
	root := flag.String("root", ".", "directory to scan from")
	flag.Parse()
	findings, err := scan(*root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "check-tmp-writes: %v\n", err)
		os.Exit(2)
	}
	if len(findings) == 0 {
		os.Exit(0)
	}
	for _, f := range findings {
		fmt.Fprintf(os.Stderr, "%s:%d: %s(%q)\n", f.file, f.line, f.call, f.path)
	}
	fmt.Fprintf(os.Stderr, "check-tmp-writes: %d finding(s); %s\n", len(findings), finalLine)
	os.Exit(1)
}

// source is one file the scan reads.
type source struct {
	rel, path string
}

// scan walks root and returns every unexempted hard-coded temporary write.
func scan(root string) ([]finding, error) {
	var goFiles, shellFiles, scriptFiles []source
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
			if p == root {
				return nil
			}
			if skipRel(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		switch {
		case strings.HasSuffix(rel, ".go") && goInScope(rel):
			goFiles = append(goFiles, source{rel: rel, path: p})
		case strings.HasSuffix(rel, ".sh") && underAny(rel, "scripts", "test") && rel != installScript:
			shellFiles = append(shellFiles, source{rel: rel, path: p})
		case rel == "Makefile":
			shellFiles = append(shellFiles, source{rel: rel, path: p})
		case strings.HasSuffix(rel, ".py") && pyInScope(rel):
			scriptFiles = append(scriptFiles, source{rel: rel, path: p})
		case strings.HasSuffix(rel, ".ts") && tsInScope(rel):
			scriptFiles = append(scriptFiles, source{rel: rel, path: p})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var findings []finding
	byDir := map[string][]source{}
	for _, f := range goFiles {
		dir := filepath.Dir(f.rel)
		byDir[dir] = append(byDir[dir], f)
	}
	for _, files := range byDir {
		shared, err := packageConstants(files)
		if err != nil {
			return nil, err
		}
		for _, f := range files {
			src, err := os.ReadFile(f.path)
			if err != nil {
				return nil, err
			}
			got, err := analyzeGoFile(f.rel, src, shared[f.rel])
			if err != nil {
				return nil, err
			}
			findings = append(findings, got...)
		}
	}
	for _, f := range shellFiles {
		src, err := os.ReadFile(f.path)
		if err != nil {
			return nil, err
		}
		findings = append(findings, analyzeShell(f.rel, src)...)
	}
	for _, f := range scriptFiles {
		src, err := os.ReadFile(f.path)
		if err != nil {
			return nil, err
		}
		if strings.HasSuffix(f.rel, ".py") {
			findings = append(findings, analyzePython(f.rel, src)...)
		} else {
			findings = append(findings, analyzeTypeScript(f.rel, src)...)
		}
	}
	return findings, nil
}

// pyInScope reports whether a Python file is an SDK or conformance test file.
func pyInScope(rel string) bool {
	return underAny(rel, "sdk/python/tests", "test/conformance/drivers")
}

// tsInScope reports whether a TypeScript file is an SDK or conformance test
// file.
func tsInScope(rel string) bool {
	return underAny(rel, "sdk/typescript/test", "test/conformance/drivers")
}

// packageConstants returns the string constants each file of a directory can
// see from its own package, so a constant declared in one file resolves in
// another.
func packageConstants(files []source) (map[string]map[string]string, error) {
	names := map[string]string{}
	byPackage := map[string]map[string]string{}
	for _, f := range files {
		src, err := os.ReadFile(f.path)
		if err != nil {
			return nil, err
		}
		file, err := parser.ParseFile(token.NewFileSet(), f.rel, src, 0)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f.rel, err)
		}
		name := file.Name.Name
		names[f.rel] = name
		if byPackage[name] == nil {
			byPackage[name] = map[string]string{}
		}
		for _, decl := range file.Decls {
			if d, ok := decl.(*ast.GenDecl); ok && d.Tok == token.CONST {
				collectConstants(d, byPackage[name])
			}
		}
	}
	shared := map[string]map[string]string{}
	for _, f := range files {
		shared[f.rel] = byPackage[names[f.rel]]
	}
	return shared, nil
}

// goInScope reports whether a Go file is test code, harness code or a script.
func goInScope(rel string) bool {
	if strings.HasSuffix(rel, "_test.go") {
		return true
	}
	return underAny(rel, "test", "internal/testkit", "scripts")
}

func underAny(rel string, dirs ...string) bool {
	for _, dir := range dirs {
		if rel == dir || strings.HasPrefix(rel, dir+"/") {
			return true
		}
	}
	return false
}

// goAnalyzer resolves the temporary paths one Go file writes.
type goAnalyzer struct {
	fset   *token.FileSet
	name   string
	source []byte
	file   *ast.File

	consts       map[string]string
	funcParams   map[string][]string
	tempParams   map[string]map[string]bool
	tempLocals   []tempLocal
	tempFields   map[string]bool
	tempRanges   []tempRange
	markers      []*goMarker
	findingsList []finding
}

// tempLocal is an assignment to a local variable. Its scope is the block that
// holds a definition, the statement header that declares it, or the whole
// function body for an assignment to an existing variable, so a later
// non-temporary assignment wins and a shadowed name is judged by its own scope.
type tempLocal struct {
	name       string
	assign     token.Pos
	funcPos    token.Pos
	start, end token.Pos
	temporary  bool
}

// tempRange is a loop variable and the body it is in scope for. It is
// temporary when the ranged expression is a list that holds a temporary path.
type tempRange struct {
	pos        token.Pos
	start, end token.Pos
	names      map[string]bool
	temporary  bool
}

// goMarker is a //tmp:allow comment and the line it covers.
type goMarker struct {
	comment *ast.Comment
	line    int
	cover   int
	reason  string
	used    bool
}

// analyzeGo returns the findings of one Go file on its own.
func analyzeGo(name string, src []byte) ([]finding, error) {
	return analyzeGoFile(name, src, nil)
}

// analyzeGoFile returns the findings of one Go file, with the constants of its
// package declared in other files in shared.
func analyzeGoFile(name string, src []byte, shared map[string]string) ([]finding, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	consts := map[string]string{}
	for key, value := range shared {
		consts[key] = value
	}
	a := &goAnalyzer{
		fset:       fset,
		name:       name,
		source:     src,
		file:       file,
		consts:     consts,
		funcParams: map[string][]string{},
		tempParams: map[string]map[string]bool{},
		tempFields: map[string]bool{},
	}
	a.collect()
	a.inspect()
	return a.findings(), nil
}

// collect records the values a write's argument can be resolved through.
func (a *goAnalyzer) collect() {
	for _, decl := range a.file.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			if d.Tok == token.CONST {
				a.collectConsts(d)
			}
		case *ast.FuncDecl:
			a.funcParams[d.Name.Name] = paramNames(d.Type.Params)
		}
	}
	for _, decl := range a.file.Decls {
		if d, ok := decl.(*ast.GenDecl); ok && d.Tok == token.VAR {
			a.collectVarFields(d)
		}
	}
	ast.Inspect(a.file, func(n ast.Node) bool {
		if stmt, ok := n.(*ast.RangeStmt); ok {
			a.collectRange(stmt)
		}
		return true
	})
	ast.Inspect(a.file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		ident, ok := call.Fun.(*ast.Ident)
		if !ok {
			return true
		}
		params, ok := a.funcParams[ident.Name]
		if !ok {
			return true
		}
		for i, arg := range call.Args {
			if i >= len(params) {
				break
			}
			if _, temp, ok := a.resolveStatic(arg); ok && temp {
				if a.tempParams[ident.Name] == nil {
					a.tempParams[ident.Name] = map[string]bool{}
				}
				a.tempParams[ident.Name][params[i]] = true
			}
		}
		return true
	})
	ast.Inspect(a.file, func(n ast.Node) bool {
		switch stmt := n.(type) {
		case *ast.AssignStmt:
			if stmt.Tok != token.DEFINE && stmt.Tok != token.ASSIGN {
				return true
			}
			if len(stmt.Lhs) != len(stmt.Rhs) {
				return true
			}
			for i, value := range stmt.Rhs {
				a.recordTempLocal(stmt.Lhs[i], value, stmt.Pos(), stmt.Tok == token.DEFINE)
			}
		case *ast.ValueSpec:
			if len(stmt.Values) != len(stmt.Names) {
				return true
			}
			for i, value := range stmt.Values {
				a.recordTempLocal(stmt.Names[i], value, value.Pos(), true)
			}
		}
		return true
	})
}

// recordTempLocal records an assignment to a local variable, temporary or not,
// within the block that defines it or the function that assigns it.
func (a *goAnalyzer) recordTempLocal(lhs ast.Expr, value ast.Expr, pos token.Pos, blockScoped bool) {
	ident, ok := lhs.(*ast.Ident)
	if !ok || ident.Name == "_" {
		return
	}
	decl := a.enclosingFunc(pos)
	if decl == nil || decl.Body == nil {
		return
	}
	start, end := decl.Body.Pos(), decl.Body.End()
	if blockScoped {
		start, end = a.definitionScope(pos)
	}
	_, temporary, _ := a.resolve(value, pos)
	a.tempLocals = append(a.tempLocals, tempLocal{
		name:      ident.Name,
		assign:    pos,
		funcPos:   decl.Pos(),
		start:     start,
		end:       end,
		temporary: temporary,
	})
}

// definitionScope returns the scope of a definition at pos: the body of the
// smallest block that holds it, or the statement whose header declares it.
func (a *goAnalyzer) definitionScope(pos token.Pos) (token.Pos, token.Pos) {
	start, end := pos, pos
	found := false
	consider := func(s, e token.Pos) {
		if pos < s || pos >= e {
			return
		}
		if !found || e-s < end-start {
			start, end = s, e
			found = true
		}
	}
	ast.Inspect(a.file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.BlockStmt:
			consider(node.Pos(), node.End())
		case *ast.IfStmt:
			consider(node.Pos(), node.End())
		case *ast.ForStmt:
			consider(node.Pos(), node.End())
		case *ast.SwitchStmt:
			consider(node.Pos(), node.End())
		case *ast.TypeSwitchStmt:
			consider(node.Pos(), node.End())
		case *ast.CaseClause:
			consider(node.Pos(), node.End())
		case *ast.CommClause:
			consider(node.Pos(), node.End())
		}
		return true
	})
	return start, end
}

// collectConsts records the single-string constants of a file.
func (a *goAnalyzer) collectConsts(d *ast.GenDecl) {
	collectConstants(d, a.consts)
}

// collectConstants records the single-string constants d defines into into.
func collectConstants(d *ast.GenDecl, into map[string]string) {
	for _, spec := range d.Specs {
		vs, ok := spec.(*ast.ValueSpec)
		if !ok {
			continue
		}
		for i, name := range vs.Names {
			if len(vs.Values) == len(vs.Names) {
				if value, ok := stringLiteral(vs.Values[i]); ok {
					into[name.Name] = value
				}
				continue
			}
			if len(vs.Values) == 1 {
				if value, ok := stringLiteral(vs.Values[0]); ok {
					into[name.Name] = value
				}
			}
		}
	}
}

// collectVarFields records the fields a package-level variable initializes with
// a temporary path, so a method that writes through the field is flagged.
func (a *goAnalyzer) collectVarFields(d *ast.GenDecl) {
	for _, spec := range d.Specs {
		vs, ok := spec.(*ast.ValueSpec)
		if !ok {
			continue
		}
		for _, value := range vs.Values {
			ast.Inspect(value, func(n ast.Node) bool {
				lit, ok := n.(*ast.CompositeLit)
				if !ok {
					return true
				}
				for _, elt := range lit.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					key, ok := kv.Key.(*ast.Ident)
					if !ok {
						continue
					}
					if _, temp, ok := a.resolveStatic(kv.Value); ok && temp {
						a.tempFields[key.Name] = true
					}
				}
				return true
			})
		}
	}
}

// paramNames returns the names of a field list in argument order, with an empty
// name for an unnamed parameter.
func paramNames(fields *ast.FieldList) []string {
	if fields == nil {
		return nil
	}
	var names []string
	for _, field := range fields.List {
		if len(field.Names) == 0 {
			names = append(names, "")
			continue
		}
		for _, name := range field.Names {
			names = append(names, name.Name)
		}
	}
	return names
}

// collectRange records a loop variable that is in scope in the loop body.
func (a *goAnalyzer) collectRange(stmt *ast.RangeStmt) {
	if stmt.Body == nil {
		return
	}
	names := map[string]bool{}
	add := func(expr ast.Expr) {
		if ident, ok := expr.(*ast.Ident); ok && ident.Name != "_" {
			names[ident.Name] = true
		}
	}
	add(stmt.Key)
	add(stmt.Value)
	if len(names) == 0 {
		return
	}
	temporary := false
	if lit, ok := stmt.X.(*ast.CompositeLit); ok {
		for _, elt := range lit.Elts {
			if _, temp, ok := a.resolveStatic(elt); ok && temp {
				temporary = true
				break
			}
		}
	}
	a.tempRanges = append(a.tempRanges, tempRange{
		pos:       stmt.Pos(),
		start:     stmt.Body.Pos(),
		end:       stmt.Body.End(),
		names:     names,
		temporary: temporary,
	})
}

// resolveStatic resolves expr without a source position, so function parameters
// and loop variables do not count.
func (a *goAnalyzer) resolveStatic(expr ast.Expr) (string, bool, bool) {
	return a.resolve(expr, token.NoPos)
}

// resolve returns the path expr names, whether it is a temporary path, and
// whether it was resolved at all.
func (a *goAnalyzer) resolve(expr ast.Expr, pos token.Pos) (string, bool, bool) {
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return a.resolve(e.X, pos)
	case *ast.BasicLit:
		value, ok := stringLiteral(e)
		if !ok {
			return "", false, false
		}
		return value, isTemporaryRoot(value), true
	case *ast.Ident:
		if value, ok := a.consts[e.Name]; ok {
			return value, isTemporaryRoot(value), true
		}
		if pos.IsValid() && a.localTemporary(e.Name, pos) {
			return e.Name, true, true
		}
		return "", false, false
	case *ast.SelectorExpr:
		if pos.IsValid() && a.tempFields[e.Sel.Name] {
			return e.Sel.Name, true, true
		}
		return "", false, false
	case *ast.CallExpr:
		if isJoinCall(e) && len(e.Args) > 0 {
			if value, temp, ok := a.resolve(e.Args[0], pos); ok && temp {
				return value + string(filepath.Separator) + "...", true, true
			}
		}
		return "", false, false
	case *ast.BinaryExpr:
		if e.Op == token.ADD {
			if value, temp, ok := a.resolve(e.X, pos); ok && temp {
				return value + "...", true, true
			}
		}
	}
	return "", false, false
}

// isJoinCall reports whether call is filepath.Join or path.Join.
func isJoinCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Join" {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && (ident.Name == "filepath" || ident.Name == "path")
}

// binding is one declaration of a name and the scope it covers.
type binding struct {
	name       string
	decl       token.Pos
	start, end token.Pos
	temporary  bool
}

// localTemporary reports whether name at pos is bound to a temporary path by
// the innermost declaration in scope there.
func (a *goAnalyzer) localTemporary(name string, pos token.Pos) bool {
	decl := a.enclosingFunc(pos)
	if decl == nil || decl.Body == nil {
		return false
	}
	var best binding
	found := false
	consider := func(b binding) {
		if b.name != name || b.decl >= pos || pos < b.start || pos >= b.end {
			return
		}
		if !found || b.decl > best.decl {
			best = b
			found = true
		}
	}
	if a.tempParams[decl.Name.Name][name] {
		consider(binding{name: name, decl: decl.Pos(), start: decl.Body.Pos(), end: decl.Body.End(), temporary: true})
	}
	for _, local := range a.tempLocals {
		if local.funcPos == decl.Pos() {
			consider(binding{name: local.name, decl: local.assign, start: local.start, end: local.end, temporary: local.temporary})
		}
	}
	for _, r := range a.tempRanges {
		if r.names[name] {
			consider(binding{name: name, decl: r.pos, start: r.start, end: r.end, temporary: r.temporary})
		}
	}
	return found && best.temporary
}

// enclosingFunc returns the function whose body holds pos.
func (a *goAnalyzer) enclosingFunc(pos token.Pos) *ast.FuncDecl {
	for _, decl := range a.file.Decls {
		fd, ok := decl.(*ast.FuncDecl)
		if !ok || fd.Body == nil {
			continue
		}
		if pos >= fd.Pos() && pos < fd.End() {
			return fd
		}
	}
	return nil
}

// inspect records a finding for every watched call not exempted by a marker,
// then records the markers that exempted nothing.
func (a *goAnalyzer) inspect() {
	a.collectMarkers()
	ast.Inspect(a.file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		callee, path, ok := a.temporaryWrite(call)
		if !ok {
			return true
		}
		line := a.fset.Position(call.Pos()).Line
		if a.exempt(line) {
			return true
		}
		a.findingsList = append(a.findingsList, finding{file: a.name, line: line, call: callee, path: path})
		return true
	})
}

// findings returns the calls and markers the file reports.
func (a *goAnalyzer) findings() []finding {
	out := a.findingsList
	for _, m := range a.markers {
		switch {
		case m.reason == "":
			out = append(out, finding{file: a.name, line: m.line, call: "marker has no reason", path: strings.TrimSpace(m.comment.Text)})
		case !m.used:
			out = append(out, finding{file: a.name, line: m.line, call: "marker exempts nothing", path: strings.TrimSpace(m.comment.Text)})
		}
	}
	return out
}

// collectMarkers records every //tmp:allow comment with its covered line.
func (a *goAnalyzer) collectMarkers() {
	for _, group := range a.file.Comments {
		for _, c := range group.List {
			reason, ok := goMarkerReason(c.Text)
			if !ok {
				continue
			}
			end := a.fset.Position(c.End()).Line
			m := &goMarker{comment: c, line: a.fset.Position(c.Pos()).Line, cover: end, reason: reason}
			if standaloneComment(a.fset, a.source, c) {
				m.cover = end + 1
			}
			a.markers = append(a.markers, m)
		}
	}
}

// exempt reports whether a marker with a reason covers line, marking every such
// marker used.
func (a *goAnalyzer) exempt(line int) bool {
	used := false
	for _, m := range a.markers {
		if m.cover == line && m.reason != "" {
			m.used = true
			used = true
		}
	}
	return used
}

// temporaryWrite reports the callee and the temporary path when call is a host
// filesystem call writing under /tmp or /var/tmp.
func (a *goAnalyzer) temporaryWrite(call *ast.CallExpr) (callee, path string, ok bool) {
	sel, isSel := call.Fun.(*ast.SelectorExpr)
	if !isSel {
		return "", "", false
	}
	pkg, isIdent := sel.X.(*ast.Ident)
	if !isIdent {
		return "", "", false
	}
	name := sel.Sel.Name
	switch pkg.Name {
	case "os", "ioutil":
		switch name {
		case "MkdirTemp", "CreateTemp", "Create", "WriteFile", "Mkdir", "MkdirAll", "OpenFile", "TempDir", "TempFile":
			if len(call.Args) > 0 {
				if value, temp, resolved := a.resolve(call.Args[0], call.Pos()); resolved && temp {
					return pkg.Name + "." + name, value, true
				}
			}
		}
	case "exec":
		if name != "Command" && name != "CommandContext" {
			return "", "", false
		}
		first := 0
		if name == "CommandContext" {
			first = 1
		}
		if len(call.Args) <= first {
			return "", "", false
		}
		if lit, ok := stringLiteral(call.Args[first]); !ok || lit != "mktemp" {
			return "", "", false
		}
		for _, arg := range call.Args[first+1:] {
			if value, temp, resolved := a.resolve(arg, call.Pos()); resolved && temp {
				return "exec." + name + " mktemp", value, true
			}
		}
	}
	return "", "", false
}

// stringLiteral returns the unquoted value of a string literal expression.
func stringLiteral(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	value, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}
	return value, true
}

// isTemporaryRoot reports whether p is /tmp, /var/tmp or a path below one.
func isTemporaryRoot(p string) bool {
	for _, root := range []string{"/tmp", "/var/tmp"} {
		if p == root || strings.HasPrefix(p, root+"/") {
			return true
		}
	}
	return false
}

// goMarkerReason returns the reason after a //tmp:allow comment and whether
// text is marker-shaped. The marker must be followed by a separator, so a
// longer word that begins with the prefix is not a marker; an empty reason is
// marker-shaped but does not exempt.
func goMarkerReason(text string) (string, bool) {
	rest, ok := strings.CutPrefix(text, goAllowPrefix)
	if !ok {
		return "", false
	}
	if rest != "" && rest[0] != ' ' && rest[0] != '\t' {
		return "", false
	}
	return strings.TrimSpace(rest), true
}

// standaloneComment reports whether only whitespace precedes c on its first
// line, so the marker governs the following line rather than its own.
func standaloneComment(fset *token.FileSet, source []byte, c *ast.Comment) bool {
	offset := fset.Position(c.Pos()).Offset
	if offset < 0 || offset > len(source) {
		return false
	}
	start := offset
	for start > 0 && source[start-1] != '\n' {
		start--
	}
	return strings.TrimSpace(string(source[start:offset])) == ""
}

// shellLine is one logical line: a line and the lines continued into it.
type shellLine struct {
	text  string
	start int
}

// analyzeShell returns the findings of one shell script or Makefile.
func analyzeShell(name string, src []byte) []finding {
	lines := logicalShellLines(string(src))
	var markers []*shellMarker
	for _, line := range lines {
		start := shellCommentStart(line.text)
		if start < 0 {
			continue
		}
		text := line.text[start:]
		reason, ok := shellMarkerReason(text)
		if !ok {
			continue
		}
		m := &shellMarker{line: line.start, cover: line.start, text: text, reason: reason}
		if strings.TrimSpace(line.text[:start]) == "" {
			m.cover = line.start + 1
		}
		markers = append(markers, m)
	}
	var findings []finding
	for _, line := range lines {
		if strings.TrimSpace(line.text) == "" {
			continue
		}
		if start := shellCommentStart(line.text); start >= 0 && strings.TrimSpace(line.text[:start]) == "" {
			continue
		}
		if !mentionsMktemp(line.text) {
			continue
		}
		path, ok := temporaryArgument(line.text)
		if !ok {
			continue
		}
		if exemptShell(markers, line.start) {
			continue
		}
		findings = append(findings, finding{file: name, line: line.start, call: "mktemp", path: path})
	}
	for _, m := range markers {
		switch {
		case m.reason == "":
			findings = append(findings, finding{file: name, line: m.line, call: "marker has no reason", path: strings.TrimSpace(m.text)})
		case !m.used:
			findings = append(findings, finding{file: name, line: m.line, call: "marker exempts nothing", path: strings.TrimSpace(m.text)})
		}
	}
	return findings
}

// logicalShellLines joins lines that end with an odd number of backslashes into
// the line they continue, keeping the first line's number.
func logicalShellLines(src string) []shellLine {
	lines := strings.Split(src, "\n")
	var out []shellLine
	for i := 0; i < len(lines); i++ {
		text := lines[i]
		start := i + 1
		for continuedShellLine(text) && i+1 < len(lines) {
			i++
			text = strings.TrimSuffix(strings.TrimRight(text, " \t"), "\\") + " " + lines[i]
		}
		out = append(out, shellLine{text: text, start: start})
	}
	return out
}

// continuedShellLine reports whether line ends with an unescaped backslash
// outside a comment.
func continuedShellLine(line string) bool {
	if shellCommentStart(line) >= 0 {
		return false
	}
	trimmed := strings.TrimRight(line, " \t")
	backslashes := 0
	for i := len(trimmed) - 1; i >= 0 && trimmed[i] == '\\'; i-- {
		backslashes++
	}
	return backslashes%2 == 1
}

// shellMarker is a # tmp:allow comment and the line it covers.
type shellMarker struct {
	line   int
	cover  int
	text   string
	reason string
	used   bool
}

// exemptShell reports whether a marker with a reason covers line, marking every
// such marker used.
func exemptShell(markers []*shellMarker, line int) bool {
	used := false
	for _, m := range markers {
		if m.cover == line && m.reason != "" {
			m.used = true
			used = true
		}
	}
	return used
}

// shellCommentStart returns the byte index where a shell comment begins, or -1
// when the line has none. A # inside quotes does not begin a comment.
func shellCommentStart(line string) int {
	var quote byte
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '#':
			if i == 0 || line[i-1] == ' ' || line[i-1] == '\t' {
				return i
			}
		}
	}
	return -1
}

// shellMarkerReason returns the reason after a # tmp:allow comment and whether
// text is marker-shaped; an empty reason does not exempt.
func shellMarkerReason(text string) (string, bool) {
	rest, ok := strings.CutPrefix(text, shellAllowPrefix)
	if !ok {
		return "", false
	}
	if rest != "" && rest[0] != ' ' && rest[0] != '\t' {
		return "", false
	}
	return strings.TrimSpace(rest), true
}

// mentionsMktemp reports whether line invokes mktemp as a command word.
func mentionsMktemp(line string) bool {
	for i := 0; i < len(line); {
		j := strings.Index(line[i:], "mktemp")
		if j < 0 {
			return false
		}
		start := i + j
		end := start + len("mktemp")
		before := start == 0 || !isWordByte(line[start-1])
		after := end == len(line) || !isWordByte(line[end])
		if before && after {
			return true
		}
		i = end
	}
	return false
}

func isWordByte(b byte) bool {
	return b == '_' || (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

// temporaryArgument returns the first temporary path on line: a word under /tmp
// or /var/tmp, the value of --tmpdir, or the value of a TMPDIR assignment.
func temporaryArgument(line string) (string, bool) {
	fields := strings.Fields(line)
	for i := 0; i < len(fields); i++ {
		word := stripShellWord(fields[i])
		if isTemporaryRoot(word) {
			return word, true
		}
		if value, ok := strings.CutPrefix(word, "--tmpdir="); ok {
			value = stripShellWord(value)
			if isTemporaryRoot(value) {
				return value, true
			}
		}
		if value, ok := strings.CutPrefix(word, "TMPDIR="); ok {
			value = stripShellWord(value)
			if isTemporaryRoot(value) {
				return value, true
			}
		}
	}
	return "", false
}

// stripShellWord removes the quotes and leading command-substitution marks from
// one shell word.
func stripShellWord(field string) string {
	word := strings.Trim(field, `"'`)
	for strings.HasPrefix(word, "(") || strings.HasPrefix(word, "`") {
		word = strings.TrimLeft(word, "(`")
	}
	return word
}

// The Python and TypeScript scanners are lexical: strings are replaced by
// stringMarker and comments by spaces, so call detection sees only code while
// offsets still name the original bytes.

// stringMarker stands in for a byte of a string literal in a masked source. It
// is not whitespace, so an argument that is one string keeps its extent.
const stringMarker = byte(1)

// codeComment is one comment span.
type codeComment struct {
	start, end int
	text       string
}

// lexedSource is a source with strings and comments masked out.
type lexedSource struct {
	source   string
	masked   string
	comments []codeComment
}

// codeLineAt returns the 1-based line of offset.
func codeLineAt(text string, offset int) int {
	if offset > len(text) {
		offset = len(text)
	}
	return 1 + strings.Count(text[:offset], "\n")
}

// maskPython masks the strings and comments of a Python source.
func maskPython(src string) lexedSource {
	masked := []byte(src)
	blank := func(start, end int, with byte) {
		for k := start; k < end && k < len(masked); k++ {
			if masked[k] != '\n' {
				masked[k] = with
			}
		}
	}
	var comments []codeComment
	for i := 0; i < len(src); {
		switch src[i] {
		case '#':
			j := i
			for j < len(src) && src[j] != '\n' {
				j++
			}
			comments = append(comments, codeComment{start: i, end: j, text: src[i:j]})
			blank(i, j, ' ')
			i = j
		case '"', '\'':
			j := scanPythonString(src, i)
			blank(i, j, stringMarker)
			i = j
		default:
			i++
		}
	}
	return lexedSource{source: src, masked: string(masked), comments: comments}
}

// scanPythonString returns the index just past the Python string at src[i].
func scanPythonString(src string, i int) int {
	q := src[i]
	if i+2 < len(src) && src[i+1] == q && src[i+2] == q {
		for j := i + 3; j < len(src); j++ {
			if src[j] == '\\' {
				j++
				continue
			}
			if src[j] == q && j+2 < len(src) && src[j+1] == q && src[j+2] == q {
				return j + 3
			}
		}
		return len(src)
	}
	for j := i + 1; j < len(src); j++ {
		switch src[j] {
		case '\\':
			j++
		case q:
			return j + 1
		case '\n':
			return j
		}
	}
	return len(src)
}

// maskTypeScript masks the strings and comments of a TypeScript source.
func maskTypeScript(src string) lexedSource {
	masked := []byte(src)
	blank := func(start, end int, with byte) {
		for k := start; k < end && k < len(masked); k++ {
			if masked[k] != '\n' {
				masked[k] = with
			}
		}
	}
	var comments []codeComment
	for i := 0; i < len(src); {
		switch {
		case src[i] == '/' && i+1 < len(src) && src[i+1] == '/':
			j := i
			for j < len(src) && src[j] != '\n' {
				j++
			}
			comments = append(comments, codeComment{start: i, end: j, text: src[i:j]})
			blank(i, j, ' ')
			i = j
		case src[i] == '/' && i+1 < len(src) && src[i+1] == '*':
			j := i + 2
			for j+1 < len(src) && (src[j] != '*' || src[j+1] != '/') {
				j++
			}
			if j+1 < len(src) {
				j += 2
			} else {
				j = len(src)
			}
			comments = append(comments, codeComment{start: i, end: j, text: src[i:j]})
			blank(i, j, ' ')
			i = j
		case src[i] == '"' || src[i] == '\'' || src[i] == '`':
			j := scanTSString(src, i)
			blank(i, j, stringMarker)
			i = j
		default:
			i++
		}
	}
	return lexedSource{source: src, masked: string(masked), comments: comments}
}

// scanTSString returns the index just past the TypeScript string at src[i].
func scanTSString(src string, i int) int {
	q := src[i]
	for j := i + 1; j < len(src); j++ {
		switch src[j] {
		case '\\':
			j++
		case q:
			return j + 1
		case '\n':
			if q != '`' {
				return j
			}
		}
	}
	return len(src)
}

// parsedArg is one call argument span and its Python keyword name.
type parsedArg struct {
	keyword    string
	start, end int
}

// parsedCall is one call expression: its callee, receiver and arguments.
type parsedCall struct {
	callee                     string
	fn, receiver               string
	start                      int
	receiverStart, receiverEnd int
	openParen, closeParen      int
	args                       []parsedArg
	line                       int
}

// parseCalls returns every call expression in the masked source.
func parseCalls(lex *lexedSource, python bool) []parsedCall {
	src, masked := lex.source, lex.masked
	var calls []parsedCall
	for i := 0; i < len(masked); {
		if !identStart(masked[i]) {
			i++
			continue
		}
		segments, starts, ends, next := readDotted(masked, i)
		open := skipInline(masked, next)
		if open >= len(masked) || masked[open] != '(' {
			i = ends[0]
			continue
		}
		close := matchBracket(masked, open, '(', ')')
		if close < 0 {
			i = ends[0]
			continue
		}
		call := parsedCall{
			callee:     strings.Join(segments, "."),
			fn:         segments[len(segments)-1],
			start:      i,
			openParen:  open,
			closeParen: close,
			line:       codeLineAt(src, i),
			args:       splitArgs(lex, open, close, python),
		}
		if back, ok := receiverExprStart(masked, i); ok {
			call.receiverStart = back
			call.receiverEnd = ends[len(ends)-1]
			if len(segments) > 1 {
				call.receiverEnd = ends[len(ends)-2]
			} else {
				call.receiverEnd = receiverEndBeforeDot(masked, i)
			}
			call.receiver = cleanReceiver(src[call.receiverStart:call.receiverEnd])
		} else if len(segments) > 1 {
			call.receiver = strings.Join(segments[:len(segments)-1], ".")
			call.receiverStart = starts[0]
			call.receiverEnd = ends[len(ends)-2]
		}
		calls = append(calls, call)
		i = open + 1
	}
	return calls
}

// readDotted reads an identifier chain at masked[i].
func readDotted(masked string, i int) ([]string, []int, []int, int) {
	var segments []string
	var starts, ends []int
	for {
		j := i
		for j < len(masked) && isIdentPart(masked[j]) {
			j++
		}
		segments = append(segments, masked[i:j])
		starts = append(starts, i)
		ends = append(ends, j)
		dot := skipInline(masked, j)
		if dot < len(masked) && masked[dot] == '.' {
			next := skipInline(masked, dot+1)
			if next < len(masked) && identStart(masked[next]) {
				i = next
				continue
			}
		}
		return segments, starts, ends, j
	}
}

// receiverExprStart returns where the expression before a member access starts.
func receiverExprStart(masked string, identStart int) (int, bool) {
	j := identStart - 1
	for j >= 0 && (masked[j] == ' ' || masked[j] == '\t') {
		j--
	}
	if j < 0 || masked[j] != '.' {
		return 0, false
	}
	j--
	for j >= 0 && (masked[j] == ' ' || masked[j] == '\t') {
		j--
	}
	if j < 0 {
		return 0, false
	}
	if masked[j] == ')' || masked[j] == ']' || masked[j] == '}' {
		open := matchBracketBackward(masked, j)
		if open < 0 {
			return 0, false
		}
		j = open - 1
	}
	for j >= 0 {
		c := masked[j]
		if isIdentPart(c) || c == '.' || c == ' ' || c == '\t' {
			j--
			continue
		}
		break
	}
	return j + 1, true
}

// cleanReceiver trims a receiver expression of surrounding spaces and a
// trailing member dot.
func cleanReceiver(s string) string {
	return strings.TrimRight(strings.TrimSpace(s), ".")
}

// receiverEndBeforeDot returns the end of the receiver expression before the
// member dot that precedes identStart.
func receiverEndBeforeDot(masked string, identStart int) int {
	j := identStart - 1
	for j >= 0 && (masked[j] == ' ' || masked[j] == '\t') {
		j--
	}
	if j >= 0 && masked[j] == '.' {
		j--
	}
	for j >= 0 && (masked[j] == ' ' || masked[j] == '\t') {
		j--
	}
	return j + 1
}

// matchBracket returns the index of the bracket matching the one at masked[i].
func matchBracket(masked string, i int, open, close byte) int {
	depth := 0
	for ; i < len(masked); i++ {
		switch masked[i] {
		case open:
			depth++
		case close:
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// matchBracketBackward returns the index of the opening bracket matching the
// closing one at masked[i].
func matchBracketBackward(masked string, i int) int {
	var open byte
	switch masked[i] {
	case ')':
		open = '('
	case ']':
		open = '['
	case '}':
		open = '{'
	default:
		return -1
	}
	closing := masked[i]
	depth := 0
	for ; i >= 0; i-- {
		switch masked[i] {
		case closing:
			depth++
		case open:
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// splitArgs splits the call's arguments at top-level commas.
func splitArgs(lex *lexedSource, open, close int, python bool) []parsedArg {
	masked := lex.masked
	var args []parsedArg
	depth := 0
	start := open + 1
	flush := func(end int) {
		s, e := trimCodeSpan(lex.source, start, end)
		if s >= e {
			return
		}
		arg := parsedArg{start: s, end: e}
		if python {
			arg.keyword = keywordName(masked[s:e])
		}
		args = append(args, arg)
	}
	for i := open + 1; i < close; i++ {
		switch masked[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',':
			if depth == 0 {
				flush(i)
				start = i + 1
			}
		}
	}
	flush(close)
	return args
}

// keywordName returns the keyword of a Python `name=value` argument.
func keywordName(masked string) string {
	for i := 0; i < len(masked); i++ {
		if masked[i] != '=' {
			continue
		}
		var prev, next byte
		if i > 0 {
			prev = masked[i-1]
		}
		if i+1 < len(masked) {
			next = masked[i+1]
		}
		if next == '=' || prev == '=' || prev == '!' || prev == '<' || prev == '>' || prev == ':' {
			continue
		}
		name := strings.TrimSpace(masked[:i])
		if isIdentifier(name) {
			return name
		}
		return ""
	}
	return ""
}

// positionalArg returns the index-th argument that is not a keyword argument.
func positionalArg(c parsedCall, index int) (parsedArg, bool) {
	n := 0
	for _, a := range c.args {
		if a.keyword != "" {
			continue
		}
		if n == index {
			return a, true
		}
		n++
	}
	return parsedArg{}, false
}

// keywordArg returns the argument with the given Python keyword name.
func keywordArg(c parsedCall, name string) (parsedArg, bool) {
	for _, a := range c.args {
		if a.keyword == name {
			return a, true
		}
	}
	return parsedArg{}, false
}

// keywordValueSpan returns the value span of a Python keyword argument.
func keywordValueSpan(lex *lexedSource, a parsedArg) (int, int) {
	masked := lex.masked[a.start:a.end]
	for i := 0; i < len(masked); i++ {
		if masked[i] != '=' {
			continue
		}
		var prev, next byte
		if i > 0 {
			prev = masked[i-1]
		}
		if i+1 < len(masked) {
			next = masked[i+1]
		}
		if next == '=' || prev == '=' || prev == '!' || prev == '<' || prev == '>' || prev == ':' {
			continue
		}
		return trimCodeSpan(lex.source, a.start+i+1, a.end)
	}
	return a.start, a.end
}

// trimCodeSpan trims whitespace from a span of src.
func trimCodeSpan(src string, start, end int) (int, int) {
	if end > len(src) {
		end = len(src)
	}
	for start < end && (src[start] == ' ' || src[start] == '\t' || src[start] == '\n' || src[start] == '\r') {
		start++
	}
	for end > start && (src[end-1] == ' ' || src[end-1] == '\t' || src[end-1] == '\n' || src[end-1] == '\r') {
		end--
	}
	return start, end
}

// identStart reports whether c can start an identifier.
func identStart(c byte) bool {
	return c == '_' || c == '$' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// isIdentPart reports whether c can appear in an identifier.
func isIdentPart(c byte) bool {
	return identStart(c) || c >= '0' && c <= '9'
}

// isIdentifier reports whether s is a single identifier.
func isIdentifier(s string) bool {
	if s == "" || !identStart(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isIdentPart(s[i]) {
			return false
		}
	}
	return true
}

// skipInline skips spaces and tabs.
func skipInline(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	return i
}

// lineSpan is one logical line.
type lineSpan struct {
	start, end int
}

// pythonLogicalLines groups Python physical lines joined by brackets or a
// trailing backslash.
func pythonLogicalLines(src string) []lineSpan {
	var out []lineSpan
	start, depth := 0, 0
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch c {
		case '"', '\'':
			if i+2 < len(src) && src[i+1] == c && src[i+2] == c {
				i = scanPythonString(src, i) - 1
				continue
			}
			for j := i + 1; j < len(src); j++ {
				if src[j] == '\\' {
					j++
					continue
				}
				if src[j] == c {
					i = j
					break
				}
				if src[j] == '\n' {
					i = j - 1
					break
				}
			}
		case '#':
			for i < len(src) && src[i] != '\n' {
				i++
			}
			i--
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
		case '\\':
			if i+1 < len(src) && src[i+1] == '\n' {
				i++
			}
		case '\n':
			if depth == 0 {
				out = append(out, lineSpan{start: start, end: i})
				start = i + 1
			}
		}
	}
	if start < len(src) {
		out = append(out, lineSpan{start: start, end: len(src)})
	}
	return out
}

// tsLogicalLines groups TypeScript physical lines joined by brackets.
func tsLogicalLines(src string) []lineSpan {
	var out []lineSpan
	start, depth := 0, 0
	for i := 0; i < len(src); i++ {
		switch {
		case src[i] == '"' || src[i] == '\'' || src[i] == '`':
			i = scanTSString(src, i) - 1
		case src[i] == '/' && i+1 < len(src) && src[i+1] == '/':
			for i < len(src) && src[i] != '\n' {
				i++
			}
			i--
		case src[i] == '/' && i+1 < len(src) && src[i+1] == '*':
			i += 2
			for i+1 < len(src) && (src[i] != '*' || src[i+1] != '/') {
				i++
			}
			i++
		case src[i] == '(' || src[i] == '[':
			depth++
		case src[i] == ')' || src[i] == ']':
			if depth > 0 {
				depth--
			}
		case src[i] == '\n':
			if depth == 0 {
				out = append(out, lineSpan{start: start, end: i})
				start = i + 1
			}
		}
	}
	if start < len(src) {
		out = append(out, lineSpan{start: start, end: len(src)})
	}
	return out
}

// findAssignment parses `name = value` in raw, returning the value span.
func findAssignment(raw string, python bool) (string, int, int, bool) {
	quote := byte(0)
	depth := 0
	eq := -1
	limit := len(raw)
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if quote != 0 {
			if c == '\\' {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		if python && c == '#' {
			limit = i
			break
		}
		if !python && c == '/' && i+1 < len(raw) && (raw[i+1] == '/' || raw[i+1] == '*') {
			limit = i
			break
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
		case '=':
			if depth != 0 {
				continue
			}
			var prev, next byte
			if i > 0 {
				prev = raw[i-1]
			}
			if i+1 < len(raw) {
				next = raw[i+1]
			}
			if strings.IndexByte("=!<>+-*/%&|^:", prev) >= 0 || next == '=' || (!python && next == '>') {
				continue
			}
			if eq < 0 {
				eq = i
			}
		}
	}
	if eq < 0 || eq >= limit {
		return "", 0, 0, false
	}
	left := strings.TrimSpace(raw[:eq])
	if k := strings.IndexByte(left, ':'); k >= 0 {
		left = strings.TrimSpace(left[:k])
	}
	if !python {
		for _, kw := range []string{"const ", "let ", "var "} {
			if strings.HasPrefix(left, kw) {
				left = strings.TrimSpace(left[len(kw):])
				break
			}
		}
	}
	if !isIdentifier(left) {
		return "", 0, 0, false
	}
	valueStart := eq + 1
	for valueStart < limit && (raw[valueStart] == ' ' || raw[valueStart] == '\t') {
		valueStart++
	}
	valueEnd := limit
	for valueEnd > valueStart {
		last := raw[valueEnd-1]
		if last != ' ' && last != '\t' && last != '\n' && last != '\r' && (python || last != ';') {
			break
		}
		valueEnd--
	}
	if valueStart >= valueEnd {
		return "", 0, 0, false
	}
	return left, valueStart, valueEnd, true
}

// functionRange is one function body.
type functionRange struct {
	start, end int
}

// enclosingFuncIndex returns the innermost function holding pos, or -1.
func enclosingFuncIndex(funcs []functionRange, pos int) int {
	best := -1
	for i, f := range funcs {
		if pos < f.start || pos >= f.end {
			continue
		}
		if best < 0 || f.end-f.start < funcs[best].end-funcs[best].start {
			best = i
		}
	}
	return best
}

// indentWidth returns the indentation width of a line.
func indentWidth(line string) int {
	width := 0
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case ' ':
			width++
		case '\t':
			width += 8
		default:
			return width
		}
	}
	return width
}

// pythonFunctions returns the Python function body ranges.
func pythonFunctions(src string) []functionRange {
	lines := pythonLogicalLines(src)
	var funcs []functionRange
	for _, line := range lines {
		text := strings.TrimSpace(src[line.start:line.end])
		if !strings.HasPrefix(text, "def ") && !strings.HasPrefix(text, "async def ") {
			continue
		}
		indent := indentWidth(src[line.start:line.end])
		end := len(src)
		for _, other := range lines {
			if other.start <= line.start {
				continue
			}
			otext := src[other.start:other.end]
			if strings.TrimSpace(otext) == "" {
				continue
			}
			if indentWidth(otext) <= indent {
				end = other.start
				break
			}
		}
		funcs = append(funcs, functionRange{start: line.start, end: end})
	}
	return funcs
}

// tsFunctions returns the TypeScript function and arrow body ranges.
func tsFunctions(lex *lexedSource) []functionRange {
	masked := lex.masked
	var funcs []functionRange
	for i := 0; i < len(masked); i++ {
		if strings.HasPrefix(masked[i:], "function") && !isIdentPart(byteAt(masked, i-1)) && !isIdentPart(byteAt(masked, i+len("function"))) {
			j := skipInline(masked, i+len("function"))
			if j < len(masked) && identStart(masked[j]) {
				for j < len(masked) && isIdentPart(masked[j]) {
					j++
				}
				j = skipInline(masked, j)
			}
			if j < len(masked) && masked[j] == '(' {
				if close := matchBracket(masked, j, '(', ')'); close >= 0 {
					if body := skipInline(masked, close+1); body < len(masked) && masked[body] == '{' {
						if end := matchBracket(masked, body, '{', '}'); end >= 0 {
							funcs = append(funcs, functionRange{start: i, end: end + 1})
						}
					}
				}
			}
		}
		if strings.HasPrefix(masked[i:], "=>") {
			j := skipInline(masked, i+2)
			if j < len(masked) && masked[j] == '{' {
				if end := matchBracket(masked, j, '{', '}'); end >= 0 {
					funcs = append(funcs, functionRange{start: i, end: end + 1})
				}
			} else {
				end := j
				for end < len(masked) && masked[end] != '\n' {
					end++
				}
				funcs = append(funcs, functionRange{start: i, end: end})
			}
		}
	}
	return funcs
}

// byteAt returns s[i], or 0 when i is out of range.
func byteAt(s string, i int) byte {
	if i < 0 || i >= len(s) {
		return 0
	}
	return s[i]
}

// codeAssign is one assignment whose value may name a temporary path.
type codeAssign struct {
	name     string
	at       int
	scope    int
	value    string
	temp     bool
	resolved bool
}

// pythonAssignments collects the module-level and function-local assignments.
func pythonAssignments(lex *lexedSource, funcs []functionRange) []codeAssign {
	var out []codeAssign
	for _, line := range pythonLogicalLines(lex.source) {
		name, valueStart, valueEnd, ok := findAssignment(lex.source[line.start:line.end], true)
		if !ok {
			continue
		}
		scope := -1
		if indentWidth(lex.source[line.start:line.end]) > 0 {
			scope = enclosingFuncIndex(funcs, line.start)
			if scope < 0 {
				continue
			}
		}
		value, temp, resolved := resolveCode(lex, line.start+valueStart, line.start+valueEnd, line.start, funcs, out, true)
		out = append(out, codeAssign{name: name, at: line.start, scope: scope, value: value, temp: temp, resolved: resolved})
	}
	return out
}

// tsAssignments collects the module-level and function-local assignments.
func tsAssignments(lex *lexedSource, funcs []functionRange) []codeAssign {
	var out []codeAssign
	for _, line := range tsLogicalLines(lex.source) {
		name, valueStart, valueEnd, ok := findAssignment(lex.source[line.start:line.end], false)
		if !ok {
			continue
		}
		scope := -1
		if indentWidth(lex.source[line.start:line.end]) > 0 {
			scope = enclosingFuncIndex(funcs, line.start)
			if scope < 0 {
				continue
			}
		}
		value, temp, resolved := resolveCode(lex, line.start+valueStart, line.start+valueEnd, line.start, funcs, out, false)
		out = append(out, codeAssign{name: name, at: line.start, scope: scope, value: value, temp: temp, resolved: resolved})
	}
	return out
}

// lookupAssign returns the latest assignment of name visible at pos.
func lookupAssign(name string, pos int, funcs []functionRange, assigns []codeAssign) (codeAssign, bool) {
	scope := enclosingFuncIndex(funcs, pos)
	best := -1
	for i, a := range assigns {
		if a.name != name || a.at >= pos {
			continue
		}
		if a.scope != -1 && a.scope != scope {
			continue
		}
		if best < 0 || a.at > assigns[best].at {
			best = i
		}
	}
	if best < 0 {
		return codeAssign{}, false
	}
	return assigns[best], true
}

// resolveCode resolves the path an expression names.
func resolveCode(lex *lexedSource, start, end, pos int, funcs []functionRange, assigns []codeAssign, python bool) (string, bool, bool) {
	start, end = trimCodeSpan(lex.source, start, end)
	if start >= end {
		return "", false, false
	}
	raw := lex.source[start:end]
	masked := lex.masked[start:end]
	if masked[0] == '(' {
		if close := matchBracket(masked, 0, '(', ')'); close == len(masked)-1 {
			return resolveCode(lex, start+1, start+close, pos, funcs, assigns, python)
		}
	}
	if value, temp, ok := stringSpanValue(raw, python); ok {
		return value, temp, true
	}
	if isIdentifier(raw) {
		if a, ok := lookupAssign(raw, pos, funcs, assigns); ok {
			return a.value, a.temp, a.resolved
		}
		return "", false, false
	}
	if callee, args, ok := parseWholeCall(masked); ok {
		switch callee {
		case "os.path.join", "path.join", "path.resolve", "pathlib.Path", "Path":
			if len(args) > 0 {
				return resolveCode(lex, start+args[0][0], start+args[0][1], pos, funcs, assigns, python)
			}
		}
	}
	for _, suffix := range []string{".resolve()", ".absolute()"} {
		if strings.HasSuffix(strings.TrimSpace(masked), suffix) {
			base := len(strings.TrimSpace(masked)) - len(suffix)
			return resolveCode(lex, start, start+base, pos, funcs, assigns, python)
		}
	}
	if i := topLevelOp(masked, '/'); i >= 0 {
		return resolveCode(lex, start, start+i, pos, funcs, assigns, python)
	}
	if i := topLevelOp(masked, '+'); i >= 0 {
		return resolveCode(lex, start, start+i, pos, funcs, assigns, python)
	}
	return "", false, false
}

// parseWholeCall parses an expression that is exactly one call.
func parseWholeCall(masked string) (string, [][2]int, bool) {
	open := strings.IndexByte(masked, '(')
	if open < 0 {
		return "", nil, false
	}
	callee := strings.TrimSpace(masked[:open])
	if !isDotted(callee) {
		return "", nil, false
	}
	close := matchBracket(masked, open, '(', ')')
	if close < 0 || strings.TrimSpace(masked[close+1:]) != "" {
		return "", nil, false
	}
	return callee, splitArgSpans(masked, open, close), true
}

// splitArgSpans splits the arguments of a call at top-level commas.
func splitArgSpans(masked string, open, close int) [][2]int {
	var args [][2]int
	depth := 0
	start := open + 1
	for i := open + 1; i < close; i++ {
		switch masked[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',':
			if depth == 0 {
				args = append(args, [2]int{start, i})
				start = i + 1
			}
		}
	}
	args = append(args, [2]int{start, close})
	return args
}

// isDotted reports whether s is an identifier chain.
func isDotted(s string) bool {
	if s == "" {
		return false
	}
	for _, part := range strings.Split(s, ".") {
		if !isIdentifier(strings.TrimSpace(part)) {
			return false
		}
	}
	return true
}

// topLevelOp returns the index of the first binary operator at bracket depth 0.
func topLevelOp(masked string, op byte) int {
	depth := 0
	for i := 0; i < len(masked); i++ {
		c := masked[i]
		switch c {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
		}
		if depth != 0 || c != op {
			continue
		}
		var prev, next byte
		if i > 0 {
			prev = masked[i-1]
		}
		if i+1 < len(masked) {
			next = masked[i+1]
		}
		if op == '/' && (prev == '/' || next == '/' || next == '=') {
			continue
		}
		if op == '+' && (prev == '+' || next == '+' || next == '=') {
			continue
		}
		return i
	}
	return -1
}

// stringSpanValue returns the value of a string literal expression.
func stringSpanValue(raw string, python bool) (string, bool, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false, false
	}
	i := 0
	fstring := false
	if python {
		for i < len(raw) && strings.IndexByte("rRbBuUfF", raw[i]) >= 0 {
			if raw[i] == 'f' || raw[i] == 'F' {
				fstring = true
			}
			i++
		}
	}
	if i >= len(raw) {
		return "", false, false
	}
	q := raw[i]
	if q != '\'' && q != '"' && (python || q != '`') {
		return "", false, false
	}
	triple := i+2 < len(raw) && raw[i+1] == q && raw[i+2] == q
	start := i + 1
	if triple {
		start = i + 3
	}
	end := -1
	for j := start; j < len(raw); j++ {
		if raw[j] == '\\' {
			j++
			continue
		}
		if raw[j] != q {
			continue
		}
		if triple {
			if j+2 < len(raw) && raw[j+1] == q && raw[j+2] == q {
				end = j
				break
			}
			continue
		}
		end = j
		break
	}
	if end < 0 {
		return "", false, false
	}
	rest := raw[end+1:]
	if triple {
		rest = raw[end+3:]
	}
	if strings.TrimSpace(rest) != "" {
		return "", false, false
	}
	content := raw[start:end]
	switch {
	case python && fstring:
		prefix := fstringPrefix(content)
		return prefix, isTemporaryRoot(prefix), true
	case !python && q == '`':
		prefix := templatePrefix(content)
		return prefix, isTemporaryRoot(prefix), true
	default:
		value := unescapeCode(content)
		return value, isTemporaryRoot(value), true
	}
}

// fstringPrefix returns the literal text of an f-string before its first
// substitution.
func fstringPrefix(content string) string {
	var b strings.Builder
	for i := 0; i < len(content); i++ {
		c := content[i]
		if c == '\\' && i+1 < len(content) {
			b.WriteByte(content[i+1])
			i++
			continue
		}
		if c == '{' {
			if i+1 < len(content) && content[i+1] == '{' {
				b.WriteByte('{')
				i++
				continue
			}
			break
		}
		b.WriteByte(c)
	}
	return b.String()
}

// templatePrefix returns the literal text of a template literal before its
// first substitution.
func templatePrefix(content string) string {
	var b strings.Builder
	for i := 0; i < len(content); i++ {
		c := content[i]
		if c == '\\' && i+1 < len(content) {
			b.WriteByte(content[i+1])
			i++
			continue
		}
		if c == '$' && i+1 < len(content) && content[i+1] == '{' {
			break
		}
		b.WriteByte(c)
	}
	return b.String()
}

// unescapeCode decodes the common escapes of a string literal.
func unescapeCode(content string) string {
	var b strings.Builder
	for i := 0; i < len(content); i++ {
		if content[i] != '\\' || i+1 >= len(content) {
			b.WriteByte(content[i])
			continue
		}
		i++
		switch content[i] {
		case 'n':
			b.WriteByte('\n')
		case 't':
			b.WriteByte('\t')
		case 'r':
			b.WriteByte('\r')
		default:
			b.WriteByte(content[i])
		}
	}
	return b.String()
}

// codeMarker is a temporary-path exemption comment.
type codeMarker struct {
	line, cover  int
	text, reason string
	used         bool
}

// collectCodeMarkers records every marker comment with the line it covers.
func collectCodeMarkers(lex *lexedSource, python bool) []*codeMarker {
	var markers []*codeMarker
	for _, c := range lex.comments {
		reason, ok := codeMarkerReason(c.text, python)
		if !ok {
			continue
		}
		line := codeLineAt(lex.source, c.start)
		cover := line
		if onlySpaceBefore(lex.source, c.start) {
			cover = line + 1
		}
		markers = append(markers, &codeMarker{line: line, cover: cover, text: c.text, reason: reason})
	}
	return markers
}

// codeMarkerReason returns the reason after a marker and whether text is one.
// A Python marker is # tmp:allow and a TypeScript marker is //tmp:allow; the
// space after the comment marker may be present or absent.
func codeMarkerReason(text string, python bool) (string, bool) {
	var body string
	switch {
	case python && strings.HasPrefix(text, "#"):
		body = strings.TrimSpace(text[1:])
	case !python && strings.HasPrefix(text, "//"):
		body = strings.TrimSpace(text[2:])
	default:
		return "", false
	}
	rest, ok := strings.CutPrefix(body, "tmp:allow")
	if !ok {
		return "", false
	}
	if rest != "" && rest[0] != ' ' && rest[0] != '\t' {
		return "", false
	}
	return strings.TrimSpace(rest), true
}

// onlySpaceBefore reports whether only whitespace precedes off on its line.
func onlySpaceBefore(src string, off int) bool {
	start := off
	for start > 0 && src[start-1] != '\n' {
		start--
	}
	return strings.TrimSpace(src[start:off]) == ""
}

// exemptCode reports whether a marker with a reason covers line.
func exemptCode(markers []*codeMarker, line int) bool {
	used := false
	for _, m := range markers {
		if m.cover == line && m.reason != "" {
			m.used = true
			used = true
		}
	}
	return used
}

// codeMarkerFindings returns the bare and unused markers of a file.
func codeMarkerFindings(name string, markers []*codeMarker) []finding {
	var out []finding
	for _, m := range markers {
		switch {
		case m.reason == "":
			out = append(out, finding{file: name, line: m.line, call: "marker has no reason", path: strings.TrimSpace(m.text)})
		case !m.used:
			out = append(out, finding{file: name, line: m.line, call: "marker exempts nothing", path: strings.TrimSpace(m.text)})
		}
	}
	return out
}

// analyzePython returns the findings of one Python file.
func analyzePython(name string, src []byte) []finding {
	lex := maskPython(string(src))
	calls := parseCalls(&lex, true)
	funcs := pythonFunctions(lex.source)
	assigns := pythonAssignments(&lex, funcs)
	markers := collectCodeMarkers(&lex, true)
	var out []finding
	for _, c := range calls {
		callName, path, ok := pythonWrite(&lex, c, funcs, assigns)
		if !ok {
			continue
		}
		if exemptCode(markers, c.line) {
			continue
		}
		out = append(out, finding{file: name, line: c.line, call: callName, path: path})
	}
	return append(out, codeMarkerFindings(name, markers)...)
}

// pythonWrite reports the callee and path when the call writes a temporary
// path.
func pythonWrite(lex *lexedSource, c parsedCall, funcs []functionRange, assigns []codeAssign) (string, string, bool) {
	resolve := func(start, end int) (string, bool, bool) {
		return resolveCode(lex, start, end, c.start, funcs, assigns, true)
	}
	switch {
	case isTempfileCall(c):
		if a, ok := keywordArg(c, "dir"); ok {
			start, end := keywordValueSpan(lex, a)
			if value, temp, ok := resolve(start, end); ok && temp {
				return c.callee, value, true
			}
		}
	case c.callee == "os.open":
		path, ok := positionalArg(c, 0)
		if !ok {
			return "", "", false
		}
		flags := pythonArgText(lex, c, 1, "flags")
		if strings.Contains(flags, "O_CREAT") || strings.Contains(flags, "O_WRONLY") || strings.Contains(flags, "O_RDWR") {
			if value, temp, ok := resolve(path.start, path.end); ok && temp {
				return c.callee, value, true
			}
		}
	case c.fn == "open" && c.receiver == "":
		path, ok := positionalArg(c, 0)
		if !ok {
			return "", "", false
		}
		if mode, ok := pythonLiteral(lex, c, 1, "mode"); ok && hasWriteMode(mode) {
			if value, temp, ok := resolve(path.start, path.end); ok && temp {
				return c.callee, value, true
			}
		}
	case c.fn == "open" && c.receiver != "" && c.receiver != "os":
		if mode, ok := pythonLiteral(lex, c, 0, "mode"); ok && hasWriteMode(mode) {
			if value, temp, ok := resolve(c.receiverStart, c.receiverEnd); ok && temp {
				return c.callee, value, true
			}
		}
	case c.callee == "os.mkdir" || c.callee == "os.makedirs":
		if path, ok := positionalArg(c, 0); ok {
			if value, temp, ok := resolve(path.start, path.end); ok && temp {
				return c.callee, value, true
			}
		}
	case c.fn == "mkdir" || c.fn == "touch" || c.fn == "write_text" || c.fn == "write_bytes":
		if c.receiver != "" && c.receiver != "os" {
			if value, temp, ok := resolve(c.receiverStart, c.receiverEnd); ok && temp {
				return c.callee, value, true
			}
		}
	case isPythonSubprocess(c):
		if path, ok := pythonMktemp(lex, c, funcs, assigns); ok {
			return c.callee + " mktemp", path, true
		}
	}
	return "", "", false
}

// isTempfileCall reports whether c is one of the tempfile calls with a dir
// argument.
func isTempfileCall(c parsedCall) bool {
	switch c.fn {
	case "mkdtemp", "mkstemp", "TemporaryDirectory", "NamedTemporaryFile", "TemporaryFile":
		return c.receiver == "" || c.receiver == "tempfile" || strings.HasSuffix(c.receiver, ".tempfile")
	}
	return false
}

// pythonArgText returns the raw text of a positional or keyword argument.
func pythonArgText(lex *lexedSource, c parsedCall, index int, keyword string) string {
	var start, end int
	if keyword != "" {
		if a, ok := keywordArg(c, keyword); ok {
			start, end := keywordValueSpan(lex, a)
			return strings.TrimSpace(lex.source[start:end])
		}
	}
	if a, ok := positionalArg(c, index); ok {
		start, end = a.start, a.end
		return strings.TrimSpace(lex.source[start:end])
	}
	return ""
}

// pythonLiteral returns the value of an argument that is a string literal.
func pythonLiteral(lex *lexedSource, c parsedCall, index int, keyword string) (string, bool) {
	text := pythonArgText(lex, c, index, keyword)
	if text == "" {
		return "", false
	}
	value, _, ok := stringSpanValue(text, true)
	return value, ok
}

// hasWriteMode reports whether a mode opens a file for writing.
func hasWriteMode(mode string) bool {
	return strings.ContainsAny(mode, "wax+")
}

// isPythonSubprocess reports whether c runs a subprocess.
func isPythonSubprocess(c parsedCall) bool {
	if c.receiver == "subprocess" || strings.HasPrefix(c.callee, "subprocess.") {
		return true
	}
	if c.callee == "os.system" || c.callee == "os.popen" {
		return true
	}
	return strings.HasPrefix(c.callee, "asyncio.create_subprocess")
}

// pythonMktemp returns a temporary path when c runs mktemp.
func pythonMktemp(lex *lexedSource, c parsedCall, funcs []functionRange, assigns []codeAssign) (string, bool) {
	a, ok := positionalArg(c, 0)
	if !ok {
		return "", false
	}
	called, calledOK := pythonMktempList(lex, a, funcs, assigns, c.start)
	if calledOK {
		return called, true
	}
	raw := strings.TrimSpace(lex.source[a.start:a.end])
	value, _, ok := stringSpanValue(raw, true)
	if ok && strings.Contains(value, "mktemp") {
		return temporaryWordIn(value)
	}
	return "", false
}

// pythonMktempList returns a temporary path when a list argument runs mktemp.
func pythonMktempList(lex *lexedSource, a parsedArg, funcs []functionRange, assigns []codeAssign, pos int) (string, bool) {
	raw := strings.TrimSpace(lex.source[a.start:a.end])
	if !strings.HasPrefix(raw, "[") && !strings.HasPrefix(raw, "(") {
		return "", false
	}
	hasMktemp := false
	path := ""
	for _, span := range listElementSpans(lex.masked, a.start, a.end) {
		start, end := trimCodeSpan(lex.source, span[0], span[1])
		if start >= end {
			continue
		}
		text := lex.source[start:end]
		if value, _, ok := stringSpanValue(text, true); ok && value == "mktemp" {
			hasMktemp = true
			continue
		}
		if value, temp, ok := resolveCode(lex, start, end, pos, funcs, assigns, true); ok && temp {
			path = value
		}
	}
	return path, hasMktemp && path != ""
}

// listElementSpans splits a list literal's elements.
func listElementSpans(masked string, start, end int) [][2]int {
	open := strings.IndexByte(masked[start:end], '[')
	close := strings.LastIndexByte(masked[start:end], ']')
	if open < 0 || close < 0 {
		open = strings.IndexByte(masked[start:end], '(')
		close = strings.LastIndexByte(masked[start:end], ')')
	}
	if open < 0 || close < 0 || open >= close {
		return nil
	}
	var spans [][2]int
	depth := 0
	elementStart := start + open + 1
	for i := elementStart; i < start+close; i++ {
		switch masked[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',':
			if depth == 0 {
				spans = append(spans, [2]int{elementStart, i})
				elementStart = i + 1
			}
		}
	}
	spans = append(spans, [2]int{elementStart, start + close})
	return spans
}

// temporaryWordIn returns the first temporary path word in a command string.
func temporaryWordIn(command string) (string, bool) {
	for _, word := range strings.Fields(command) {
		word = stripShellWord(word)
		if isTemporaryRoot(word) {
			return word, true
		}
	}
	return "", false
}

// tsBindings records the names a TypeScript file imports from fs and
// child_process.
type tsBindings struct {
	fsNamespaces    map[string]bool
	fsFunctions     map[string]string
	childNamespaces map[string]bool
	childFunctions  map[string]string
}

// tsImportPattern matches an ES import statement on the masked source: no
// semicolon may appear in the clause, and the module is a masked string.
var tsImportPattern = regexp.MustCompile(`(?s)\bimport\s+([^;]*?)\s+from\s+(\x01+)`)

// tsRequirePattern matches a require call on the masked source.
var tsRequirePattern = regexp.MustCompile(`(?s)\b(?:const|let|var)\s+([^;]*?)=\s*require\(\s*(\x01+)\s*\)`)

// tsImportEqualsPattern matches the TypeScript `import name = require(...)`
// form.
var tsImportEqualsPattern = regexp.MustCompile(`(?s)\bimport\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*require\(\s*(\x01+)\s*\)`)

// tsImportMatch is one import or require statement.
type tsImportMatch struct {
	clause string
	module string
}

// tsImports returns the imports and requires of a masked TypeScript source.
func tsImports(src, masked string) []tsImportMatch {
	var out []tsImportMatch
	collect := func(re *regexp.Regexp) {
		for pos := 0; pos < len(masked); {
			loc := re.FindStringSubmatchIndex(masked[pos:])
			if loc == nil {
				return
			}
			start := pos + loc[0]
			clause := masked[pos+loc[2] : pos+loc[3]]
			if !singleStatementClause(clause) {
				pos = start + 1
				continue
			}
			module, _, ok := stringSpanValue(src[pos+loc[4]:pos+loc[5]], false)
			if ok {
				out = append(out, tsImportMatch{clause: strings.TrimSpace(clause), module: module})
			}
			pos += loc[1]
		}
	}
	collect(tsImportPattern)
	collect(tsRequirePattern)
	collect(tsImportEqualsPattern)
	return out
}

// topLevelComma returns the first comma outside brackets, or -1.
func topLevelComma(s string) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// singleStatementClause reports whether a clause stays within one statement.
func singleStatementClause(clause string) bool {
	for _, word := range []string{"import", "const", "let", "var"} {
		if containsWord(clause, word) {
			return false
		}
	}
	return true
}

// containsWord reports whether s holds word as a whole identifier.
func containsWord(s, word string) bool {
	for i := 0; i+len(word) <= len(s); i++ {
		if !strings.HasPrefix(s[i:], word) {
			continue
		}
		if i > 0 && isIdentPart(s[i-1]) {
			continue
		}
		if end := i + len(word); end < len(s) && isIdentPart(s[end]) {
			continue
		}
		return true
	}
	return false
}

// collectTSBindings reads the import and require statements of a masked source.
func collectTSBindings(lex *lexedSource) tsBindings {
	b := tsBindings{
		fsNamespaces:    map[string]bool{},
		fsFunctions:     map[string]string{},
		childNamespaces: map[string]bool{},
		childFunctions:  map[string]string{},
	}
	for _, m := range tsImports(lex.source, lex.masked) {
		addTSBinding(&b, m.module, m.clause)
	}
	return b
}

// addTSBinding records one import clause for module.
func addTSBinding(b *tsBindings, module, clause string) {
	clause = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(clause), "type "))
	fs := module == "fs" || module == "node:fs" || module == "fs/promises" || module == "node:fs/promises"
	child := module == "child_process" || module == "node:child_process"
	if !fs && !child {
		return
	}
	namespace := func(name string) {
		if fs {
			b.fsNamespaces[name] = true
		}
		if child {
			b.childNamespaces[name] = true
		}
	}
	function := func(original, local string) {
		if fs {
			b.fsFunctions[local] = original
		}
		if child {
			b.childFunctions[local] = original
		}
	}
	clause = strings.TrimSpace(clause)
	if i := topLevelComma(clause); i >= 0 {
		first := strings.TrimSpace(clause[:i])
		rest := strings.TrimSpace(clause[i+1:])
		if isIdentifier(first) {
			namespace(first)
		}
		addTSBinding(b, module, rest)
		return
	}
	switch {
	case strings.HasPrefix(clause, "* as "):
		namespace(strings.TrimSpace(strings.TrimPrefix(clause, "* as ")))
	case strings.HasPrefix(clause, "{"):
		inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(clause, "{"), "}"))
		for _, item := range strings.Split(inner, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			parts := strings.Fields(item)
			switch {
			case len(parts) == 1:
				function(parts[0], parts[0])
			case len(parts) == 3 && parts[1] == "as":
				function(parts[0], parts[2])
			}
		}
	default:
		namespace(clause)
	}
}

// analyzeTypeScript returns the findings of one TypeScript file.
func analyzeTypeScript(name string, src []byte) []finding {
	lex := maskTypeScript(string(src))
	calls := parseCalls(&lex, false)
	bindings := collectTSBindings(&lex)
	funcs := tsFunctions(&lex)
	assigns := tsAssignments(&lex, funcs)
	markers := collectCodeMarkers(&lex, false)
	var out []finding
	for _, c := range calls {
		callName, path, ok := tsWrite(&lex, c, bindings, funcs, assigns)
		if !ok {
			continue
		}
		if exemptCode(markers, c.line) {
			continue
		}
		out = append(out, finding{file: name, line: c.line, call: callName, path: path})
	}
	return append(out, codeMarkerFindings(name, markers)...)
}

// tsWrite reports the callee and path when the call writes a temporary path.
func tsWrite(lex *lexedSource, c parsedCall, b tsBindings, funcs []functionRange, assigns []codeAssign) (string, string, bool) {
	kind, fn, ok := tsCallFunction(c, b)
	if !ok {
		return "", "", false
	}
	resolve := func(a parsedArg) (string, bool, bool) {
		return resolveCode(lex, a.start, a.end, c.start, funcs, assigns, false)
	}
	if kind == "fs" {
		switch fn {
		case "mkdtemp", "mkdtempSync", "mkdir", "mkdirSync", "writeFile", "writeFileSync",
			"appendFile", "appendFileSync", "createWriteStream":
			if a, ok := positionalArg(c, 0); ok {
				if value, temp, ok := resolve(a); ok && temp {
					return c.callee, value, true
				}
			}
		case "open", "openSync":
			a, ok := positionalArg(c, 0)
			if !ok {
				return "", "", false
			}
			flags, ok := positionalArg(c, 1)
			if !ok || !tsWriteFlag(lex.source[flags.start:flags.end]) {
				return "", "", false
			}
			if value, temp, ok := resolve(a); ok && temp {
				return c.callee, value, true
			}
		}
	}
	if kind == "child" {
		if path, ok := tsMktemp(lex, c, fn, funcs, assigns); ok {
			return c.callee + " mktemp", path, true
		}
	}
	return "", "", false
}

// tsCallFunction returns the imported fs or child_process function c calls.
func tsCallFunction(c parsedCall, b tsBindings) (string, string, bool) {
	if c.receiver != "" {
		parts := strings.Split(c.receiver, ".")
		first := parts[0]
		if b.fsNamespaces[first] && (len(parts) == 1 || strings.Join(parts[1:], ".") == "promises") {
			return "fs", c.fn, true
		}
		if b.childNamespaces[first] {
			return "child", c.fn, true
		}
		return "", "", false
	}
	if orig, ok := b.fsFunctions[c.fn]; ok {
		return "fs", orig, true
	}
	if orig, ok := b.childFunctions[c.fn]; ok {
		return "child", orig, true
	}
	return "", "", false
}

// tsWriteFlag reports whether a flags argument opens a file for writing.
func tsWriteFlag(flags string) bool {
	flags = strings.TrimSpace(flags)
	if value, _, ok := stringSpanValue(flags, false); ok {
		return hasWriteMode(value)
	}
	return strings.Contains(flags, "O_CREAT") || strings.Contains(flags, "O_WRONLY") || strings.Contains(flags, "O_RDWR")
}

// tsMktemp returns a temporary path when c runs mktemp.
func tsMktemp(lex *lexedSource, c parsedCall, fn string, funcs []functionRange, assigns []codeAssign) (string, bool) {
	a, ok := positionalArg(c, 0)
	if !ok {
		return "", false
	}
	switch fn {
	case "exec", "execSync":
		raw := strings.TrimSpace(lex.source[a.start:a.end])
		if value, _, ok := stringSpanValue(raw, false); ok && strings.Contains(value, "mktemp") {
			return temporaryWordIn(value)
		}
	case "execFile", "execFileSync", "spawn", "spawnSync":
		raw := strings.TrimSpace(lex.source[a.start:a.end])
		value, _, ok := stringSpanValue(raw, false)
		if !ok || value != "mktemp" {
			return "", false
		}
		second, ok := positionalArg(c, 1)
		if !ok {
			return "", false
		}
		return tsListTempPath(lex, second, funcs, assigns, c.start)
	}
	return "", false
}

// tsListTempPath returns the first temporary path among a list's elements.
func tsListTempPath(lex *lexedSource, a parsedArg, funcs []functionRange, assigns []codeAssign, pos int) (string, bool) {
	for _, span := range listElementSpans(lex.masked, a.start, a.end) {
		start, end := trimCodeSpan(lex.source, span[0], span[1])
		if start >= end {
			continue
		}
		if value, temp, ok := resolveCode(lex, start, end, pos, funcs, assigns, false); ok && temp {
			return value, true
		}
	}
	return "", false
}
