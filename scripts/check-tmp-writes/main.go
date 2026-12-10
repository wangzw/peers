// Command check-tmp-writes rejects a new hard-coded /tmp or /var/tmp write in
// test code, the end-to-end harness and scripts.
//
// The scan covers every Go file that is a test file, every Go file under test/,
// internal/testkit/ and scripts/, the shell scripts under scripts/ and test/
// except scripts/install.sh, which installs on users' machines, and the
// Makefile. It flags a host filesystem call whose path argument is a hard-coded
// /tmp or /var/tmp path: os.MkdirTemp, os.CreateTemp, os.Create, os.WriteFile,
// os.Mkdir, os.MkdirAll and os.OpenFile, and their ioutil forms, and a mktemp
// execution whose argument is such a path. The path is resolved through the
// forms a test writes it in: a string literal, a package-level string constant,
// a literal-led filepath.Join or path.Join, a literal-led concatenation, a
// field of a package-level variable, a function parameter a caller passes such
// a path to, and a loop or local variable that holds one. A path a function
// returns and a path in a package-level variable itself are not followed. A
// string literal on its own is not a finding; a path a compose file names is
// not scanned, and an argument of exec.Command("docker", "exec", ...) is a
// container path, not a host write.
//
// An intended exception carries its reason on the same line or on the line
// above:
//
//	//tmp:allow the short fallback when TMPDIR's socket path is too long
//	os.MkdirTemp("/tmp", "socktest-")
//
// The marker is //tmp:allow in Go and # tmp:allow in shell scripts and the
// Makefile. A marker on its own line exempts the next line; a marker at the end
// of a line exempts only that line. A bare marker is a finding, and so is a
// marker that exempts nothing.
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
const finalLine = "a hard-coded /tmp or /var/tmp write may not appear in tests, the harness or scripts. Write run scratch under TMPDIR with t.TempDir, os.MkdirTemp(\"\", ...), socktest or systemtmp; an intended exception carries //tmp:allow <reason> (or # tmp:allow <reason>) on the same line or the line above."

// skipDirs are root-relative directories the rule leaves alone.
var skipDirs = []string{
	".git", ".claude", ".workflow", ".tmp", ".site-build", ".cover", "dist",
	"docs", "third_party", "vendor", "node_modules",
	"scripts/check-tmp-writes",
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
	var goFiles, shellFiles []source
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
			for _, skip := range skipDirs {
				if rel == skip || strings.HasPrefix(rel, skip+"/") {
					return filepath.SkipDir
				}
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
	return findings, nil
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
