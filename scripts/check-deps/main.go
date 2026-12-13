// Command check-deps enforces the module dependency direction recorded in the
// module dependency graph of docs/design/architecture.md.
//
// It asks the Go toolchain for the imports of every package of the module and
// fails when a package imports another project package that the graph does not
// allow. Standard-library, third-party and third_party/ imports are ignored,
// and so are imports of tooling outside the module graph (scripts, test).
//
// A package under pkg/ is a node named by its path below pkg/: pkg/relay is
// the node relayserver, and its subpackages are relayaddr, relayproto and
// relayws. It may import no package under internal/, its test files and
// internal/testkit included. A Go package may not sit in a top-level
// directory other than cmd, internal, pkg, scripts, test and third_party:
// reusable packages go under pkg/.
//
// pkg/peers/peerstest is test support: any package's test files may import it,
// no non-test file may, and its own imports are checked against the graph.
// internal/testkit is itself imported only by test files, so its own files may
// import peerstest.
//
// A package under internal/<module>/<pb> counts as part of <module>, because
// the generated protobuf packages live in such subdirectories. deliverpb under
// internal/broker is a node of its own, because it depends on localpb. The
// local interface's proto package, localpb, is reusable and sits under pkg/ at
// pkg/peers/localpb as the node localpb; mcpserver and other callers reach it
// there without importing the broker package.
//
// The file-transfer engine, pkg/peers/internal/transfer, is part of the sdk
// node. Only pkg/peers itself imports it: Go's internal-directory rule would
// also let pkg/peers/peerstest, pkg/peers/localclient and pkg/peers/envelope
// import it, and this check forbids them. The engine imports no project
// package other than pkg/peers/localpb and pkg/macacl, its test files keeping
// the general permission to import pkg/peers/peerstest.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

const modulePath = "github.com/wangzw/peers"

// testkitNode is the graph node of internal/testkit, the shared test support
// package. It is not part of the dependency graph and may only be imported
// from test files.
const testkitNode = "testkit"

// peerstestNode is the graph node of pkg/peers/peerstest, the public fake
// Local server. Like the testkit it is test support that any package's test
// files may import and no non-test file may, but its own imports are checked
// against the graph. The testkit is itself imported only by test files, so its
// own files may import peerstest.
const peerstestNode = "peerstest"

// The project packages the transfer-engine rules below name by path.
const (
	sdkPkg       = modulePath + "/pkg/peers"
	localpbPkg   = modulePath + "/pkg/peers/localpb"
	envelopePkg  = modulePath + "/pkg/peers/envelope"
	peerstestPkg = modulePath + "/pkg/peers/peerstest"
	transferPkg  = modulePath + "/pkg/peers/internal/transfer"
	macaclPkg    = modulePath + "/pkg/macacl"
)

// allowed maps each package in the module graph to the project packages it may
// import. A package absent from this map may import no project package at all.
var allowed = map[string][]string{
	"cmd":         {"broker", "mcpserver", "localclient", "chat", "config", "service", "update", "relay", "relayaddr", "progname"},
	"mcpserver":   {"localpb", "localclient", "sdk", "adapter", "inbox", "envelope", "relayaddr", "netdial", "procsig"},
	"sdk":         {"localpb", "localclient", "envelope", "macacl"},
	"adapter":     nil,
	"broker":      {"topic", "directory", "link", "pairing", "config", "accountdb", "localpb", "deliverpb", "procsig", "envelope", "update", "runlog", "relayclient", "relayproto", "relayaddr", "progname"},
	"deliverpb":   {"localpb"},
	"topic":       {"link", "envelope"},
	"directory":   {"link", "pairing", "config", "relayaddr"},
	"link":        {"pairing", "config", "relayclient", "relayaddr", "netdial"},
	"pairing":     {"config", "relayaddr"},
	"config":      {"accountdb", "relayaddr", "relayproto", "macacl"},
	"localclient": {"localpb"},
	"service":     {"config", "accountdb", "procsig", "progname"},
	"update":      {"service", "config", "procsig", "progname"},
	"runlog":      nil,
	"inbox":       {"envelope"},
	"chat":        {"envelope", "adapter", "sdk", "localclient", "localpb"},
	"accountdb":   nil,
	"procsig":     nil,
	"netdial":     nil,
	"progname":    nil,
	"localpb":     nil,
	"envelope":    nil,
	"macacl":      nil,
	"peerstest":   {"localpb"},
	"relayaddr":   nil,
	"relayproto":  {"relayaddr"},
	"relayws":     nil,
	"relayserver": {"relayproto", "relayaddr", "relayws"},
	"relay":       {"relayproto", "relayserver", "relayaddr", "accountdb", "update", "runlog", "procsig", "macacl"},
	"relayclient": {"relayproto", "relayws", "config", "relayaddr", "netdial"},
}

// pkgNodes maps each reusable package's path below pkg/ to its module node. A
// package under pkg/ takes the node of the longest entry that equals its path
// below pkg/ or is a parent of it, so pkg/relay/relayproto/sub is relayproto.
var pkgNodes = []struct {
	prefix string
	node   string
}{
	{"relay", "relayserver"},
	{"relay/relayaddr", "relayaddr"},
	{"relay/relayproto", "relayproto"},
	{"relay/relayws", "relayws"},
	{"peers", "sdk"},
	{"peers/internal/transfer", "sdk"},
	{"peers/localpb", "localpb"},
	{"peers/envelope", "envelope"},
	{"peers/peerstest", "peerstest"},
	{"peers/localclient", "localclient"},
	{"macacl", "macacl"},
}

// packageInfo holds the imports of one package as reported by go list.
type packageInfo struct {
	ImportPath   string
	Imports      []string
	TestImports  []string
	XTestImports []string
}

func main() {
	// The flags configure the go list subprocess, not this binary: the checker
	// itself always runs on the host, and cross-configuration is applied to the
	// package loading it asks the Go toolchain for.
	goos := flag.String("goos", "", "GOOS for the go list subprocess; empty keeps the host GOOS")
	tags := flag.String("tags", "", "build tags for the go list subprocess; empty means none")
	flag.Parse()
	if err := run(*goos, *tags); err != nil {
		fmt.Fprintf(os.Stderr, "check-deps: %v\n", err)
		os.Exit(1)
	}
}

func run(goos, tags string) error {
	args := []string{"list", "-e"}
	if tags != "" {
		args = append(args, "-tags", tags)
	}
	// -e keeps go list quiet when ./... matches no packages yet; an empty
	// result is a pass, not a failure.
	args = append(args,
		"-f", `{{.ImportPath}}|{{join .Imports " "}}|{{join .TestImports " "}}|{{join .XTestImports " "}}`,
		"./...")

	cmd := exec.Command("go", args...)
	cmd.Stderr = os.Stderr
	if goos != "" {
		cmd.Env = envWith("GOOS", goos)
	}
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("go list failed: %w", err)
	}

	packages, err := parsePackages(out)
	if err != nil {
		return fmt.Errorf("reading go list output: %w", err)
	}

	violations, checked := checkPackages(packages)

	if checked == 0 {
		fmt.Println("check-deps: no packages in the module graph yet; nothing to check")
		return nil
	}
	if len(violations) > 0 {
		for _, v := range violations {
			fmt.Fprintf(os.Stderr, "check-deps: %s\n", v)
		}
		return fmt.Errorf("%d dependency-direction violation(s)", len(violations))
	}
	fmt.Printf("check-deps: dependency direction is clean across %d packages\n", checked)
	return nil
}

// envWith returns the current environment with key set to value. An existing
// entry for key is replaced rather than duplicated, so the requested value also
// takes effect when the host environment already sets the variable.
func envWith(key, value string) []string {
	env := os.Environ()
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	for _, entry := range env {
		if !strings.HasPrefix(entry, prefix) {
			out = append(out, entry)
		}
	}
	return append(out, prefix+value)
}

// parsePackages parses the pipe-separated lines printed by go list. Lines that
// do not name a package inside the module (the placeholder such as
// "./internal/..." printed for an unmatched pattern) are skipped.
func parsePackages(out []byte) ([]packageInfo, error) {
	var packages []packageInfo
	scanner := bufio.NewScanner(strings.NewReader(string(out)))
	// Import lists can grow past bufio's default token size.
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "|", 4)
		if len(parts) != 4 {
			continue
		}
		importPath := strings.TrimSpace(parts[0])
		if !strings.HasPrefix(importPath, modulePath+"/") {
			continue
		}
		packages = append(packages, packageInfo{
			ImportPath:   importPath,
			Imports:      strings.Fields(parts[1]),
			TestImports:  strings.Fields(parts[2]),
			XTestImports: strings.Fields(parts[3]),
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return packages, nil
}

// checkPackages returns the violations among packages and the number of
// packages that belong to the module graph. A pkg/ node name that a package
// under internal/ or cmd/ also uses is a violation, as is a package under
// pkg/ that matches no node and a package in a disallowed top-level directory.
func checkPackages(packages []packageInfo) ([]string, int) {
	type nodeOwner struct {
		path  string
		class string
	}
	owners := make(map[string]nodeOwner)
	checked := 0
	var violations []string
	for _, pkg := range packages {
		if strayTopLevel(pkg.ImportPath) {
			violations = append(violations, fmt.Sprintf(
				"%s sits in a top-level directory other than cmd, internal, pkg, scripts, test and third_party; move a reusable package under pkg/",
				pkg.ImportPath))
			continue
		}
		node, ok := nodeOf(pkg.ImportPath)
		if !ok {
			if underPkg(pkg.ImportPath) {
				violations = append(violations, fmt.Sprintf(
					"%s is a package under pkg/ that matches no module node", pkg.ImportPath))
			}
			// A package outside the module graph (tooling or tests).
			continue
		}
		checked++
		ownerClass := class(pkg.ImportPath)
		if prev, seen := owners[node]; seen && (prev.class == "pkg") != (ownerClass == "pkg") {
			pkgPath, otherPath := prev.path, pkg.ImportPath
			if prev.class != "pkg" {
				pkgPath, otherPath = pkg.ImportPath, prev.path
			}
			violations = append(violations, fmt.Sprintf(
				"%s: pkg/ node %q is also a node under internal/ or cmd/ (%s)",
				pkgPath, node, otherPath))
		} else if !seen {
			owners[node] = nodeOwner{path: pkg.ImportPath, class: ownerClass}
		}
		violations = append(violations, checkPackage(pkg)...)
	}
	return violations, checked
}

// checkPackage returns the violations among one package's normal and test
// imports. The same edge rules apply to both; test imports only relax the ban
// on importing testkit, and a package under pkg/ has no such exception.
func checkPackage(pkg packageInfo) []string {
	from, ok := nodeOf(pkg.ImportPath)
	if !ok {
		return nil
	}
	pkgImport := underPkg(pkg.ImportPath)
	var violations []string
	for _, imported := range pkg.Imports {
		violations = append(violations, checkImport(pkg.ImportPath, from, pkgImport, imported, false)...)
	}
	for _, imported := range pkg.TestImports {
		violations = append(violations, checkImport(pkg.ImportPath, from, pkgImport, imported, true)...)
	}
	for _, imported := range pkg.XTestImports {
		violations = append(violations, checkImport(pkg.ImportPath, from, pkgImport, imported, true)...)
	}
	return violations
}

// checkImport applies checkEdge to one import and renders a violation message.
func checkImport(importer, from string, pkgImport bool, imported string, isTest bool) []string {
	if pkgImport && underInternal(imported) {
		return []string{fmt.Sprintf(
			"%s imports %s (package under pkg/): a package under pkg/ may import nothing under internal/",
			importer, imported)}
	}
	if imported == transferPkg && importer != transferPkg && importer != sdkPkg {
		return []string{fmt.Sprintf(
			"%s imports %s: only %s may import the file-transfer engine",
			importer, imported, sdkPkg)}
	}
	if importer == transferPkg {
		return checkTransferImport(imported, isTest)
	}
	to, ok := nodeOf(imported)
	if !ok {
		return nil
	}
	if err := checkEdge(from, to, isTest); err != nil {
		return []string{fmt.Sprintf(
			"%s imports %s (%s -> %s): %v", importer, imported, from, to, err)}
	}
	return nil
}

// checkTransferImport reports whether the transfer engine may import imported:
// among project packages only itself, localpb, envelope and macacl, and
// peerstest from its test files.
func checkTransferImport(imported string, isTest bool) []string {
	if imported == transferPkg || imported == localpbPkg || imported == envelopePkg || imported == macaclPkg {
		return nil
	}
	if isTest && imported == peerstestPkg {
		return nil
	}
	if _, ok := nodeOf(imported); !ok {
		return nil
	}
	return []string{fmt.Sprintf(
		"%s imports %s: the file-transfer engine imports no project package other than %s, %s or %s, and peerstest from its tests",
		transferPkg, imported, localpbPkg, envelopePkg, macaclPkg)}
}

// checkEdge reports whether from may import to. A package may always import
// its own package. testkit may only be imported by test code, and test support
// code itself is outside the graph.
func checkEdge(from, to string, isTest bool) error {
	if from == to {
		return nil
	}
	if from == testkitNode {
		// Test support code is not part of the module dependency graph. It also
		// wraps peerstest for its importers, so it may import that test support.
		return nil
	}
	if to == testkitNode {
		if isTest {
			return nil
		}
		return fmt.Errorf("internal/testkit may only be imported from test files")
	}
	if to == peerstestNode {
		if isTest {
			return nil
		}
		return fmt.Errorf("pkg/peers/peerstest may only be imported from test files")
	}
	if isAllowed(from, to) {
		return nil
	}
	return fmt.Errorf("not an edge in the module dependency graph of docs/design/architecture.md")
}

// nodeOf returns the module-graph node that owns a project package. A package
// under pkg/ takes the node of its path below pkg/. Packages outside the graph
// (tooling, test, third_party) report ok == false.
func nodeOf(importPath string) (string, bool) {
	rel, ok := strings.CutPrefix(importPath, modulePath+"/")
	if !ok {
		return "", false
	}
	parts := strings.Split(rel, "/")
	switch parts[0] {
	case "internal":
		if len(parts) < 2 {
			return "", false
		}
		if parts[1] == "broker" && len(parts) >= 3 {
			switch parts[2] {
			case "deliverpb":
				return "deliverpb", true
			}
		}
		return parts[1], true
	case "cmd":
		return "cmd", true
	case "pkg":
		if len(parts) < 2 {
			return "", false
		}
		return pkgNode(strings.Join(parts[1:], "/"))
	}
	return "", false
}

// pkgNode returns the node of a path below pkg/, taking the longest entry of
// pkgNodes that equals the path or is a parent of it.
func pkgNode(rel string) (string, bool) {
	node, best := "", -1
	for _, entry := range pkgNodes {
		if rel == entry.prefix || strings.HasPrefix(rel, entry.prefix+"/") {
			if len(entry.prefix) > best {
				best, node = len(entry.prefix), entry.node
			}
		}
	}
	return node, best >= 0
}

// class returns the top-level directory of a project package.
func class(importPath string) string {
	rel, _ := strings.CutPrefix(importPath, modulePath+"/")
	return strings.SplitN(rel, "/", 2)[0]
}

// underPkg reports whether importPath is a package under pkg/.
func underPkg(importPath string) bool {
	rest, ok := strings.CutPrefix(importPath, modulePath+"/pkg")
	return ok && (rest == "" || strings.HasPrefix(rest, "/"))
}

// strayTopLevel reports whether importPath sits in a top-level directory other
// than the allowed ones. go list skips testdata, dot and underscore
// directories, so they never reach here.
func strayTopLevel(importPath string) bool {
	switch class(importPath) {
	case "cmd", "internal", "pkg", "scripts", "test", "third_party":
		return false
	}
	return true
}

// underInternal reports whether importPath is a package under internal/.
func underInternal(importPath string) bool {
	rest, ok := strings.CutPrefix(importPath, modulePath+"/internal")
	return ok && (rest == "" || strings.HasPrefix(rest, "/"))
}

func isAllowed(from, to string) bool {
	for _, candidate := range allowed[from] {
		if candidate == to {
			return true
		}
	}
	return false
}
