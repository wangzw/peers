// Command checkdials rejects a raw TCP dial in the product's own code. Every
// TCP connection a Broker makes to another Broker or to a relay goes through
// netdial.DialContext in internal/netdial, so that a test build can hand the
// dial to a user-space proxy; a dial that bypasses it cannot be reached by the
// end-to-end tests.
//
// The scan covers the Go files under internal/ and cmd/peers and of every root
// package that are not test files, excluding internal/netdial and
// internal/testkit. A root package is a package at the repository root outside
// cmd, internal, scripts, test and third_party. It cannot import
// internal/netdial, so any TCP dial or HTTP form in it is flagged unless a
// marker exempts it: a root package takes the connections it needs from its
// caller. The walk skips dot and underscore directories, testdata and
// directories with their own go.mod. The scan flags net.Dial, net.DialTimeout
// and net.DialTCP; Dial and DialContext on a net.Dialer value, whether written
// as a composite literal, held in a variable, parameter or struct field
// declared in the package, or promoted from an embedded dialer, directly or
// through a chain of embedded structs; tls.Dial and tls.DialWithDialer; and
// Dial and DialContext on a tls.Dialer value. A dial function used as a value,
// such as `var dial = net.Dial`, a dot-imported `Dial`, or a method expression
// such as `(*net.Dialer).DialContext`, is flagged too. A grpc.NewClient,
// grpc.Dial or grpc.DialContext call is flagged unless it passes
// grpc.WithContextDialer or names a target beginning with unix:.
//
// A call whose network argument is the literal "unix" is exempt: it dials a
// local socket, not a TCP connection. Any other direct dial that is genuinely
// intended is exempt with a comment on the same line or on its own line above
// the call:
//
//	//netdial:allow probes whether this test's own socket is listening
//	net.DialTimeout("tcp", address, timeout)
//
// The reason after the marker is required; a bare //netdial:allow is not an
// exemption. A marker alone on its line exempts the next line; a marker at the
// end of a line exempts only that line.
//
// The check also covers HTTP clients in product code: it flags a use of
// http.DefaultTransport or http.DefaultClient, a call to or use of http.Get,
// http.Post, http.Head or http.PostForm, an http.Transport without a
// DialContext taken from netdial.DialContext, and an http.Client without a
// Transport or built with new, which uses http.DefaultTransport. Its HTTP rules
// do not scan internal/update, which holds the HTTP clients of updates and the
// release check.
package main

import (
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	// allowPrefix marks a comment that exempts one direct dial.
	allowPrefix = "//netdial:allow"
	// excludedNetdial is skipped because it is the one package that dials.
	excludedNetdial = "internal/netdial"
	// excludedTestkit is test support, not product code.
	excludedTestkit = "internal/testkit"
	// excludedUpdate keeps its HTTP clients outside the HTTP rules.
	excludedUpdate = "internal/update"
	// httpImport is the client package the HTTP rules cover.
	httpImport = "net/http"
	// netdialImport is the package every product dial goes through.
	netdialImport = "github.com/wangzw/peers/internal/netdial"
)

// skipDirs holds directory names that are not project source.
var skipDirs = map[string]bool{
	".git":         true,
	".claude":      true,
	"third_party":  true,
	"vendor":       true,
	"node_modules": true,
}

// httpPackageRefs names the net/http identifiers that open connections outside
// netdial: the shared client and transport and the package-level request
// functions.
var httpPackageRefs = map[string]bool{
	"DefaultTransport": true,
	"DefaultClient":    true,
	"Get":              true,
	"Post":             true,
	"Head":             true,
	"PostForm":         true,
}

func main() {
	root := flag.String("root", ".", "directory to scan from")
	flag.Parse()
	if err := run(*root); err != nil {
		fmt.Fprintf(os.Stderr, "checkdials: %v\n", err)
		os.Exit(1)
	}
}

// run scans root and returns an error naming every direct dial it found.
func run(root string) error {
	violations, err := scan(root)
	if err != nil {
		return err
	}
	if len(violations) == 0 {
		return nil
	}
	for _, v := range violations {
		fmt.Fprintln(os.Stderr, v)
	}
	return fmt.Errorf("%d dial finding(s); use netdial.DialContext, or exempt an intended call with //netdial:allow <reason>", len(violations))
}

// parsedFile is one file the scan checks, kept with its source and relative
// name.
type parsedFile struct {
	name   string
	source []byte
	file   *ast.File
}

// scan returns one message for every direct TCP dial under root. Files are
// grouped by package directory, because a dialer-typed struct field may be
// declared in one file and used in another file of the same package.
func scan(root string) ([]string, error) {
	fset := token.NewFileSet()
	groups := make(map[string][]parsedFile)
	var order []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(root, p)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if p == root {
				return nil
			}
			name := d.Name()
			if skipDirs[name] || rel == excludedNetdial || rel == excludedTestkit {
				return filepath.SkipDir
			}
			if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata" {
				return filepath.SkipDir
			}
			if rel == "scripts" || rel == "test" || hasGoMod(p) {
				return filepath.SkipDir
			}
			return nil
		}
		if !inScope(rel) || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		source, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("read %s: %w", rel, err)
		}
		file, err := parser.ParseFile(fset, p, source, parser.ParseComments)
		if err != nil {
			return fmt.Errorf("parse %s: %w", rel, err)
		}
		dir := path.Dir(rel)
		if len(groups[dir]) == 0 {
			order = append(order, dir)
		}
		groups[dir] = append(groups[dir], parsedFile{name: rel, source: source, file: file})
		return nil
	})
	if err != nil {
		return nil, err
	}
	var violations []string
	for _, dir := range order {
		files := groups[dir]
		dialers := packageDialersOf(files)
		for _, pf := range files {
			violations = append(violations, checkFile(fset, pf.name, pf.source, pf.file, dialers)...)
		}
	}
	return violations, nil
}

// inScope reports whether rel is one of the trees this check owns.
func inScope(rel string) bool {
	if rel == "cmd/peers" || strings.HasPrefix(rel, "cmd/peers/") {
		return true
	}
	if strings.HasPrefix(rel, "internal/") {
		return true
	}
	first, _, ok := strings.Cut(rel, "/")
	return ok && isRootDir(first)
}

// isRootDir reports whether name is the first directory of a root package.
func isRootDir(name string) bool {
	switch name {
	case "cmd", "internal", "scripts", "test", "third_party", "testdata":
		return false
	}
	return !strings.HasPrefix(name, ".") && !strings.HasPrefix(name, "_")
}

// hasGoMod reports whether dir holds a go.mod file, so its packages belong to
// another module.
func hasGoMod(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "go.mod"))
	return err == nil
}

// checkFile returns one message for every direct TCP dial in file. A dial is a
// call to a dial function, dialer method or gRPC client, a method value taken
// from a dialer, or a dial function used as a value; the last two are what an
// assignment such as `dial = net.Dial` or `dial = (&net.Dialer{}).DialContext`
// holds before it is called.
func checkFile(fset *token.FileSet, name string, source []byte, file *ast.File, dialers packageDialers) []string {
	imports := importsOf(file)
	tracker := newDialerTracker(imports)
	tracker.fields = dialers.fields
	tracker.embedded = dialers.embedded
	tracker.collect(file)

	allowed := allowLines(fset, source, file)
	var out []string
	record := func(pos token.Pos, directive string) {
		position := fset.Position(pos)
		if allowed[position.Line] {
			return
		}
		out = append(out, fmt.Sprintf("%s:%d: direct %s call; use netdial.DialContext or exempt it with //netdial:allow <reason>",
			name, position.Line, directive))
	}
	recordHTTP := func(pos token.Pos, found string) {
		position := fset.Position(pos)
		if allowed[position.Line] {
			return
		}
		out = append(out, fmt.Sprintf("%s:%d: %s; use netdial.DialContext or exempt it with //netdial:allow <reason>",
			name, position.Line, found))
	}

	// A selector that is a call's function is handled by the call, so its
	// network argument or context dialer can exempt it; skip it in the
	// value pass. An identifier that is a call's function is not a value
	// either, even when a dot import makes it look like a dial function.
	handled := make(map[ast.Expr]bool)
	callFuns := make(map[*ast.Ident]bool)
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if ident, isIdent := call.Fun.(*ast.Ident); isIdent {
			callFuns[ident] = true
		}
		if directive, ok := classifyGRPC(call, imports); ok {
			record(call.Pos(), directive)
			return true
		}
		directive, network, ok := classify(call, imports, tracker)
		if !ok {
			return true
		}
		if sel, isSelector := call.Fun.(*ast.SelectorExpr); isSelector {
			handled[sel] = true
		}
		if isUnixLiteral(network) {
			return true
		}
		record(call.Pos(), directive)
		return true
	})

	// A selector's Sel is the method or function it names, never a value on its
	// own, so the identifier pass below skips it.
	selectorSels := make(map[*ast.Ident]bool)
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.SelectorExpr:
			selectorSels[node.Sel] = true
			if handled[node] {
				return true
			}
			if ident, ok := node.X.(*ast.Ident); ok {
				if imports.isPackage(ident, "net") {
					switch node.Sel.Name {
					case "Dial", "DialTimeout", "DialTCP":
						record(node.Pos(), "net."+node.Sel.Name)
						return true
					}
				}
				if imports.isPackage(ident, "crypto/tls") {
					switch node.Sel.Name {
					case "Dial", "DialWithDialer":
						record(node.Pos(), "tls."+node.Sel.Name)
						return true
					}
				}
			}
			// A method expression such as (*net.Dialer).DialContext names a
			// dialer type rather than a value, but it is still a dial method
			// value.
			if tracker.isDialer(node.X) || tracker.isDialerType(node.X) {
				switch node.Sel.Name {
				case "Dial", "DialContext":
					record(node.Pos(), "Dialer."+node.Sel.Name)
				}
			}
		case *ast.Ident:
			if callFuns[node] || selectorSels[node] {
				return true
			}
			if directive, ok := dotDialValue(node, imports); ok {
				record(node.Pos(), directive)
			}
		}
		return true
	})

	if !strings.HasPrefix(name, excludedUpdate+"/") {
		for _, finding := range httpFindings(file, imports) {
			recordHTTP(finding.pos, finding.msg)
		}
	}
	return out
}

// dotDialValue reports whether ident names a dial function a dot import brought
// into the file's namespace, and what to call it in a message.
func dotDialValue(ident *ast.Ident, imports fileImports) (string, bool) {
	if imports.dot["net"] {
		switch ident.Name {
		case "Dial", "DialTimeout", "DialTCP":
			return "net." + ident.Name, true
		}
	}
	if imports.dot["crypto/tls"] {
		switch ident.Name {
		case "Dial", "DialWithDialer":
			return "tls." + ident.Name, true
		}
	}
	return "", false
}

// fileImports maps a file's local names to import paths and records dot
// imports, so a package selector is recognized however it is named.
type fileImports struct {
	aliases map[string]string
	dot     map[string]bool
}

func importsOf(file *ast.File) fileImports {
	imports := fileImports{aliases: make(map[string]string), dot: make(map[string]bool)}
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		local := path.Base(importPath)
		if spec.Name != nil {
			local = spec.Name.Name
		}
		switch local {
		case "_":
			continue
		case ".":
			imports.dot[importPath] = true
		default:
			imports.aliases[local] = importPath
		}
	}
	return imports
}

// isPackage reports whether ident names importPath in this file.
func (f fileImports) isPackage(ident *ast.Ident, importPath string) bool {
	resolved, ok := f.aliases[ident.Name]
	return ok && resolved == importPath
}

// uses reports whether the file imports importPath under any name, including a
// dot import.
func (f fileImports) uses(importPath string) bool {
	if f.dot[importPath] {
		return true
	}
	for _, resolved := range f.aliases {
		if resolved == importPath {
			return true
		}
	}
	return false
}

// httpFinding is one HTTP form that opens a connection outside netdial.
type httpFinding struct {
	pos token.Pos
	msg string
}

// httpFindings returns every HTTP form in file that reaches the network without
// a netdial.DialContext. The forms are recognized syntactically through the
// file's import of net/http, under any local name or a dot import.
func httpFindings(file *ast.File, imports fileImports) []httpFinding {
	if !imports.uses(httpImport) {
		return nil
	}
	var out []httpFinding
	add := func(pos token.Pos, msg string) {
		out = append(out, httpFinding{pos: pos, msg: msg})
	}
	// A selector's Sel is the field or function it names, never a value on its
	// own, so the dot-import pass below skips it.
	selectorSels := make(map[*ast.Ident]bool)
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.SelectorExpr:
			selectorSels[node.Sel] = true
			if ident, ok := node.X.(*ast.Ident); ok && imports.isPackage(ident, httpImport) && httpPackageRefs[node.Sel.Name] {
				add(node.Pos(), "use of http."+node.Sel.Name)
			}
		case *ast.CompositeLit:
			checkHTTPComposite(node, imports, add)
		case *ast.CallExpr:
			checkHTTPNew(node, imports, add)
		case *ast.ValueSpec:
			checkHTTPValueSpec(node, imports, add)
		case *ast.AssignStmt:
			checkHTTPAssign(node, imports, add)
		case *ast.Ident:
			if selectorSels[node] {
				return true
			}
			if imports.dot[httpImport] && httpPackageRefs[node.Name] {
				add(node.Pos(), "use of http."+node.Name)
			}
		}
		return true
	})
	return out
}

// checkHTTPComposite reports an http.Transport literal without a netdial
// DialContext and an http.Client literal without a Transport, or with a nil one.
func checkHTTPComposite(lit *ast.CompositeLit, imports fileImports, add func(token.Pos, string)) {
	switch {
	case isHTTPType(lit.Type, imports, "Transport"):
		if !transportDialsThroughNetdial(lit, imports) {
			add(lit.Pos(), "http.Transport without a netdial DialContext")
		}
	case isHTTPType(lit.Type, imports, "Client"):
		transport, ok := literalField(lit, "Transport")
		if !ok || isNilIdent(transport) {
			add(lit.Pos(), "http.Client without a Transport")
		}
	}
}

// checkHTTPNew reports new(http.Transport), whose DialContext is nil, and
// new(http.Client), which uses http.DefaultTransport.
func checkHTTPNew(call *ast.CallExpr, imports fileImports, add func(token.Pos, string)) {
	ident, ok := call.Fun.(*ast.Ident)
	if !ok || ident.Name != "new" || len(call.Args) != 1 {
		return
	}
	switch {
	case isHTTPType(call.Args[0], imports, "Transport"):
		add(call.Pos(), "new(http.Transport) without a netdial DialContext")
	case isHTTPType(call.Args[0], imports, "Client"):
		add(call.Pos(), "new(http.Client) without a Transport")
	}
}

// checkHTTPValueSpec reports a var of type http.Transport or http.Client
// without an initializer, whose DialContext is nil or whose Transport falls back
// to http.DefaultTransport.
func checkHTTPValueSpec(spec *ast.ValueSpec, imports fileImports, add func(token.Pos, string)) {
	if spec.Type == nil || len(spec.Values) != 0 {
		return
	}
	switch {
	case isHTTPType(spec.Type, imports, "Transport"):
		add(spec.Pos(), "var http.Transport without a netdial DialContext")
	case isHTTPType(spec.Type, imports, "Client"):
		add(spec.Pos(), "var http.Client without a Transport")
	}
}

// checkHTTPAssign reports an assignment to a DialContext field whose value does
// not come from netdial.
func checkHTTPAssign(stmt *ast.AssignStmt, imports fileImports, add func(token.Pos, string)) {
	if len(stmt.Lhs) != len(stmt.Rhs) {
		return
	}
	for i, lhs := range stmt.Lhs {
		sel, ok := lhs.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "DialContext" {
			continue
		}
		if !netdialDialContext(stmt.Rhs[i], imports) {
			add(stmt.Pos(), "assignment to DialContext is not from netdial")
		}
	}
}

// isHTTPType reports whether expr names the net/http type name, through an
// import under any local name or a dot import.
func isHTTPType(expr ast.Expr, imports fileImports, name string) bool {
	switch e := expr.(type) {
	case *ast.SelectorExpr:
		ident, ok := e.X.(*ast.Ident)
		return ok && e.Sel.Name == name && imports.isPackage(ident, httpImport)
	case *ast.Ident:
		return e.Name == name && imports.dot[httpImport]
	}
	return false
}

// transportDialsThroughNetdial reports whether lit sets DialContext to a value
// that comes from netdial.
func transportDialsThroughNetdial(lit *ast.CompositeLit, imports fileImports) bool {
	value, ok := literalField(lit, "DialContext")
	return ok && netdialDialContext(value, imports)
}

// literalField returns the value of the named keyed field of lit.
func literalField(lit *ast.CompositeLit, name string) (ast.Expr, bool) {
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		key, ok := kv.Key.(*ast.Ident)
		if ok && key.Name == name {
			return kv.Value, true
		}
	}
	return nil, false
}

// isNilIdent reports whether expr is the identifier nil.
func isNilIdent(expr ast.Expr) bool {
	ident, ok := expr.(*ast.Ident)
	return ok && ident.Name == "nil"
}

// netdialDialContext reports whether expr is a DialContext value that comes from
// netdial: netdial.DialContext under any local name or a dot import, or a
// function literal that calls it.
func netdialDialContext(expr ast.Expr, imports fileImports) bool {
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return netdialDialContext(e.X, imports)
	case *ast.SelectorExpr:
		ident, ok := e.X.(*ast.Ident)
		return ok && e.Sel.Name == "DialContext" && imports.isPackage(ident, netdialImport)
	case *ast.Ident:
		return e.Name == "DialContext" && imports.dot[netdialImport]
	case *ast.FuncLit:
		return funcLitDialsThroughNetdial(e, imports)
	}
	return false
}

// funcLitDialsThroughNetdial reports whether lit's body calls
// netdial.DialContext, so a transport can wrap the context before dialing.
func funcLitDialsThroughNetdial(lit *ast.FuncLit, imports fileImports) bool {
	found := false
	ast.Inspect(lit.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch fun := call.Fun.(type) {
		case *ast.SelectorExpr:
			ident, ok := fun.X.(*ast.Ident)
			if ok && fun.Sel.Name == "DialContext" && imports.isPackage(ident, netdialImport) {
				found = true
			}
		case *ast.Ident:
			if fun.Name == "DialContext" && imports.dot[netdialImport] {
				found = true
			}
		}
		return true
	})
	return found
}

// classify reports whether call is a direct dial, what to call it in a
// message, and the expression holding its network argument.
func classify(call *ast.CallExpr, imports fileImports, tracker *dialerTracker) (string, ast.Expr, bool) {
	switch fun := call.Fun.(type) {
	case *ast.SelectorExpr:
		if ident, ok := fun.X.(*ast.Ident); ok {
			if imports.isPackage(ident, "net") {
				switch fun.Sel.Name {
				case "Dial", "DialTimeout", "DialTCP":
					return "net." + fun.Sel.Name, arg(call, 0), true
				}
			}
			if imports.isPackage(ident, "crypto/tls") {
				switch fun.Sel.Name {
				case "Dial":
					return "tls.Dial", arg(call, 0), true
				case "DialWithDialer":
					return "tls.DialWithDialer", arg(call, 1), true
				}
			}
		}
		if tracker.isDialer(fun.X) {
			switch fun.Sel.Name {
			case "Dial":
				return "Dialer.Dial", arg(call, 0), true
			case "DialContext":
				return "Dialer.DialContext", arg(call, 1), true
			}
		}
	case *ast.Ident:
		if imports.dot["net"] {
			switch fun.Name {
			case "Dial", "DialTimeout", "DialTCP":
				return "net." + fun.Name, arg(call, 0), true
			}
		}
		if imports.dot["crypto/tls"] {
			switch fun.Name {
			case "Dial":
				return "tls.Dial", arg(call, 0), true
			case "DialWithDialer":
				return "tls.DialWithDialer", arg(call, 1), true
			}
		}
	}
	return "", nil, false
}

// grpcImport is the gRPC client package, which opens its own TCP connections.
const grpcImport = "google.golang.org/grpc"

// classifyGRPC reports whether call opens a gRPC client connection without a
// context dialer of its own and to a target other than a unix address.
func classifyGRPC(call *ast.CallExpr, imports fileImports) (string, bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	ident, ok := sel.X.(*ast.Ident)
	if !ok || !imports.isPackage(ident, grpcImport) {
		return "", false
	}
	var targetIndex int
	switch sel.Sel.Name {
	case "NewClient", "Dial":
		targetIndex = 0
	case "DialContext":
		targetIndex = 1
	default:
		return "", false
	}
	if hasContextDialer(call, imports) {
		return "", false
	}
	if isUnixURL(arg(call, targetIndex)) {
		return "", false
	}
	return "grpc." + sel.Sel.Name, true
}

// hasContextDialer reports whether call passes grpc.WithContextDialer as one of
// its options.
func hasContextDialer(call *ast.CallExpr, imports fileImports) bool {
	for _, option := range call.Args {
		optionCall, ok := option.(*ast.CallExpr)
		if !ok {
			continue
		}
		sel, ok := optionCall.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "WithContextDialer" {
			continue
		}
		ident, ok := sel.X.(*ast.Ident)
		if ok && imports.isPackage(ident, grpcImport) {
			return true
		}
	}
	return false
}

// isUnixURL reports whether expr is the string literal of a unix target.
func isUnixURL(expr ast.Expr) bool {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return false
	}
	value, err := strconv.Unquote(lit.Value)
	return err == nil && strings.HasPrefix(value, "unix:")
}

// arg returns call.Args[i], or nil when the call has fewer arguments.
func arg(call *ast.CallExpr, i int) ast.Expr {
	if i < 0 || i >= len(call.Args) {
		return nil
	}
	return call.Args[i]
}

// isUnixLiteral reports whether expr is the string literal "unix".
func isUnixLiteral(expr ast.Expr) bool {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return false
	}
	value, err := strconv.Unquote(lit.Value)
	return err == nil && value == "unix"
}

// allowLines returns the call lines a //netdial:allow comment covers. A marker
// alone on its line covers the line after it; a marker trailing a call covers
// only that call's line. A marker without a reason covers nothing.
func allowLines(fset *token.FileSet, source []byte, file *ast.File) map[int]bool {
	lines := make(map[int]bool)
	for _, group := range file.Comments {
		for _, c := range group.List {
			if !hasAllowReason(c.Text) {
				continue
			}
			end := fset.Position(c.End()).Line
			if standaloneComment(fset, source, c) {
				lines[end+1] = true
				continue
			}
			lines[end] = true
		}
	}
	return lines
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

// hasAllowReason reports whether text is a //netdial:allow comment with a
// non-empty reason. The reason is required, so the marker alone is not an
// exemption.
func hasAllowReason(text string) bool {
	rest, ok := strings.CutPrefix(text, allowPrefix)
	if !ok {
		return false
	}
	if rest != "" && rest[0] != ' ' && rest[0] != '\t' {
		return false
	}
	return strings.TrimSpace(rest) != ""
}

// dialerTracker records the identifiers that hold a net.Dialer or tls.Dialer
// value, and the struct fields and type names that expose one. The identifiers
// are collected per file; the fields and the type names of structs that embed a
// dialer, directly or through a chain of embedded structs, are collected across
// the package, because either may be declared in one file and used in another.
// Without type information, a name declared with a dialer type or built from one
// is treated as a dialer wherever it appears.
type dialerTracker struct {
	imports  fileImports
	names    map[string]bool
	fields   map[string]bool
	embedded map[string]bool
}

func newDialerTracker(imports fileImports) *dialerTracker {
	return &dialerTracker{
		imports:  imports,
		names:    make(map[string]bool),
		fields:   make(map[string]bool),
		embedded: make(map[string]bool),
	}
}

// packageDialers holds the dialer names collected across every file of one
// package, since a field or an embedded type may be declared in one file and
// used in another. fields holds field names of dialer type; embedded holds the
// type names of structs that embed a dialer anonymously, whose Dial and
// DialContext are promoted to the struct.
type packageDialers struct {
	fields   map[string]bool
	embedded map[string]bool
}

// packageDialersOf collects the dialer field names and embedded dialer type
// names across every file of one package. A struct may embed a struct declared
// later in the same file or in another file, so every struct is collected first
// and the embedding chains are resolved to a fixed point: a type that embeds a
// dialer type, directly or through any number of embedded structs, is itself a
// dialer type. An anonymous embedded dialer is also recorded as a field named
// after its type; so is a named field of a struct that promotes a dialer's
// methods.
func packageDialersOf(files []parsedFile) packageDialers {
	dialers := packageDialers{
		fields:   make(map[string]bool),
		embedded: make(map[string]bool),
	}
	type structDecl struct {
		tracker *dialerTracker
		spec    *ast.TypeSpec
	}
	var structs []structDecl
	for _, pf := range files {
		tracker := newDialerTracker(importsOf(pf.file))
		tracker.fields = dialers.fields
		tracker.embedded = dialers.embedded
		ast.Inspect(pf.file, func(n ast.Node) bool {
			spec, ok := n.(*ast.TypeSpec)
			if !ok {
				return true
			}
			if _, ok := spec.Type.(*ast.StructType); ok {
				structs = append(structs, structDecl{tracker: tracker, spec: spec})
			}
			return true
		})
	}
	for resolved := false; !resolved; {
		resolved = true
		for _, decl := range structs {
			if decl.tracker.recordStructDialer(decl.spec) {
				resolved = false
			}
		}
	}
	return dialers
}

// recordStructDialer records the fields of spec's struct that expose a dialer
// and, for each anonymous embedded dialer, the name of the struct type that
// embeds it. It reports whether it added a name, so the caller resolves
// embedding chains declared in any order by iterating to a fixed point.
func (t *dialerTracker) recordStructDialer(spec *ast.TypeSpec) bool {
	structType, ok := spec.Type.(*ast.StructType)
	if !ok {
		return false
	}
	changed := false
	for _, field := range structType.Fields.List {
		if !t.isDialerType(field.Type) {
			continue
		}
		if len(field.Names) == 0 {
			changed = addSet(t.fields, embeddedFieldName(field.Type)) || changed
			changed = addSet(t.embedded, spec.Name.Name) || changed
			continue
		}
		for _, name := range field.Names {
			changed = addSet(t.fields, name.Name) || changed
		}
	}
	return changed
}

// embeddedFieldName is the name an anonymous embedded field is reached by: the
// name of the type it embeds.
func embeddedFieldName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return embeddedFieldName(e.X)
	case *ast.ParenExpr:
		return embeddedFieldName(e.X)
	case *ast.SelectorExpr:
		return e.Sel.Name
	case *ast.Ident:
		return e.Name
	}
	return ""
}

// addSet adds name to set and reports whether it was absent.
func addSet(set map[string]bool, name string) bool {
	if name == "" || set[name] {
		return false
	}
	set[name] = true
	return true
}

// collect records every dialer-typed declaration in file except struct fields,
// which the caller collects for the whole package.
func (t *dialerTracker) collect(file *ast.File) {
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.ValueSpec:
			t.addValueSpec(node)
		case *ast.FuncDecl:
			t.addParams(node.Recv)
			t.addParams(node.Type.Params)
		case *ast.FuncLit:
			t.addParams(node.Type.Params)
		case *ast.AssignStmt:
			t.addAssign(node)
		}
		return true
	})
}

// addValueSpec records var names whose declared type is a dialer, or whose
// initializer builds one.
func (t *dialerTracker) addValueSpec(spec *ast.ValueSpec) {
	if spec.Type != nil {
		if t.isDialerType(spec.Type) {
			for _, name := range spec.Names {
				t.addName(name)
			}
		}
		return
	}
	if len(spec.Values) != len(spec.Names) {
		return
	}
	for i, name := range spec.Names {
		if t.isDialerValue(spec.Values[i]) {
			t.addName(name)
		}
	}
}

// addParams records parameters whose type is a dialer.
func (t *dialerTracker) addParams(params *ast.FieldList) {
	if params == nil {
		return
	}
	for _, field := range params.List {
		if t.isDialerType(field.Type) {
			for _, name := range field.Names {
				t.addName(name)
			}
		}
	}
}

// addAssign records a short variable declaration or assignment whose
// initializer builds a dialer.
func (t *dialerTracker) addAssign(stmt *ast.AssignStmt) {
	if len(stmt.Lhs) != len(stmt.Rhs) {
		return
	}
	for i, lhs := range stmt.Lhs {
		ident, ok := lhs.(*ast.Ident)
		if !ok {
			continue
		}
		if t.isDialerValue(stmt.Rhs[i]) {
			t.addName(ident)
		}
	}
}

func (t *dialerTracker) addName(ident *ast.Ident) {
	if ident.Name != "_" {
		t.names[ident.Name] = true
	}
}

// isDialer reports whether expr is a net.Dialer or tls.Dialer value.
func (t *dialerTracker) isDialer(expr ast.Expr) bool {
	switch e := expr.(type) {
	case *ast.Ident:
		return t.names[e.Name]
	case *ast.ParenExpr:
		return t.isDialer(e.X)
	case *ast.SelectorExpr:
		return t.fields[e.Sel.Name]
	}
	return t.isDialerValue(expr)
}

// isDialerType reports whether expr names net.Dialer or tls.Dialer, through
// pointers and parentheses.
func (t *dialerTracker) isDialerType(expr ast.Expr) bool {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return t.isDialerType(e.X)
	case *ast.ParenExpr:
		return t.isDialerType(e.X)
	case *ast.SelectorExpr:
		ident, ok := e.X.(*ast.Ident)
		if !ok || e.Sel.Name != "Dialer" {
			return false
		}
		return t.imports.isPackage(ident, "net") || t.imports.isPackage(ident, "crypto/tls")
	case *ast.Ident:
		if t.embedded[e.Name] {
			return true
		}
		if e.Name != "Dialer" {
			return false
		}
		return t.imports.dot["net"] || t.imports.dot["crypto/tls"]
	}
	return false
}

// isDialerValue reports whether expr constructs a dialer: a composite literal,
// its address, or new(net.Dialer).
func (t *dialerTracker) isDialerValue(expr ast.Expr) bool {
	switch e := expr.(type) {
	case *ast.UnaryExpr:
		return e.Op == token.AND && t.isDialerValue(e.X)
	case *ast.ParenExpr:
		return t.isDialerValue(e.X)
	case *ast.CompositeLit:
		return t.isDialerType(e.Type)
	case *ast.CallExpr:
		ident, ok := e.Fun.(*ast.Ident)
		if !ok || ident.Name != "new" || len(e.Args) != 1 {
			return false
		}
		return t.isDialerType(e.Args[0])
	}
	return false
}
