//go:build !e2e

// This file runs only without the e2e build tag, so the root guard is a unit
// test that make test runs without docker and the e2e shards do not run it.

package syscontainer

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// rootGuardAccountArgs maps a call that runs a process as an account to the
// index of its account argument.
var rootGuardAccountArgs = map[string]int{
	"syscontainer.Command":             0,
	"syscontainer.RunAs":               1,
	"syscontainer.NewSession":          1,
	"syscontainer.StartUserBroker":     1,
	"syscontainer.StartUserBrokerPath": 2,
	"syscontainer.StartChat":           1,
	"syscontainer.StartTestAdapter":    1,
	"runCommandAs":                     1,
	"runWithEnv":                       1,
	"mustRun":                          1,
	"runID":                            1,
}

// rootGuardRootOnlyCalls always run as root.
var rootGuardRootOnlyCalls = map[string]bool{
	"syscontainer.StartSystemBroker":    true,
	"syscontainer.StartSystemBrokerEnv": true,
	"syscontainer.StartSystemService":   true,
}

// TestRootGuardTree runs the root guard over the real e2e tree. A violation is
// a run whose account the host does not control, a requirement id that does not
// exist, or a root or another-account use inside a run that is not AsRoot.
func TestRootGuardTree(t *testing.T) {
	root := rootGuardModuleRoot(t)
	prd := rootGuardRequirementIDs(t, filepath.Join(root, "docs", "prd"))
	dirReq, err := rootGuardDirRequirement(filepath.Join(root, "test", "e2e", "system", ".rootreq"))
	if err != nil {
		t.Fatalf("%v", err)
	}
	if !prd[dirReq] {
		t.Errorf("test/e2e/system/.rootreq cites %q, which has no ### REQ-... heading under docs/prd", dirReq)
	}
	files := rootGuardReadTree(t, root)
	for _, finding := range rootGuardFindings(files, prd, dirReq) {
		t.Errorf("%s", finding)
	}
}

// TestRootGuardRejects checks the guard's refusals with fixtures.
func TestRootGuardRejects(t *testing.T) {
	prd := map[string]bool{"REQ-broker-config-118": true}
	const header = `package e2e

import (
	"os"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)
`
	cases := []struct {
		name   string
		header string
		body   string
		want   string
	}{
		{
			name: "AsRoot with a non-literal argument",
			body: `func TestX(t *testing.T) {
	id := "REQ-broker-config-118"
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot(id))
}`,
			want: "AsRoot needs a string literal",
		},
		{
			name: "unknown requirement",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-999"))
}`,
			want: "no ### REQ-... heading",
		},
		{
			name: "AsRoot twice",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"), syscontainer.AsRoot("REQ-broker-config-118"))
}`,
			want: "AsRoot given more than once",
		},
		{
			name: "AsRoot with AsUser",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"), syscontainer.AsUser("other"))
}`,
			want: "AsUser and AsRoot",
		},
		{
			name: "user run with RunAs root",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	syscontainer.RunAs(t, "root", nil, "--help")
}`,
			want: `runs a process as "root"`,
		},
		{
			name: "user run with another account",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	syscontainer.NewSession(t, "other", "s")
}`,
			want: `runs a process as "other"`,
		},
		{
			name: "user run starting the system Broker",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	syscontainer.StartSystemBroker(t, "")
}`,
			want: "always runs as root",
		},
		{
			name: "user run with sudo",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	syscontainer.RunAs(t, "peer", nil, "sudo", "true")
}`,
			want: "runs sudo",
		},
		{
			name: "user run chowning to root",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	_ = os.Chown("/tmp/x", 0, 0)
}`,
			want: "chowns to uid 0",
		},
		{
			name: "AsUser names root",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("root"))
}`,
			want: "AsUser names root",
		},
		{
			name: "AsUser gid zero",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:0"))
}`,
			want: "AsUser needs a valid account spec",
		},
		{
			name: "AsUser signed zero",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("+0"))
}`,
			want: "AsUser needs a valid account spec",
		},
		{
			name: "AsUser uid zero digits",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("00"))
}`,
			want: "AsUser names root",
		},
		{
			name: "AsUser gid zero digits",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:00"))
}`,
			want: "AsUser needs a valid account spec",
		},
		{
			name: "AsUser gid names root",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:root"))
}`,
			want: "AsUser gid names root",
		},
		{
			name: "syscontainer imported twice",
			header: `package e2e

import (
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)
`,
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
}`,
			want: "more than once",
		},
		{
			name: "AsRoot stored in a variable",
			body: `func TestX(t *testing.T) {
	asRoot := syscontainer.AsRoot
	syscontainer.Run(t, syscontainer.Systemd, asRoot("REQ-broker-config-999"))
}`,
			want: "used as a value",
		},
		{
			name: "AsRoot call between parentheses",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, (syscontainer.AsRoot)("REQ-broker-config-999"))
}`,
			want: "no ### REQ-... heading",
		},
		{
			name: "user run with runCommandAs root",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	runCommandAs(t, "root", "id")
}`,
			want: `runs a process as "root"`,
		},
		{
			name: "user run with runWithEnv root",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	runWithEnv(t, "root", nil, "id")
}`,
			want: `runs a process as "root"`,
		},
		{
			name: "user run with mustRun root",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	mustRun(t, "root", nil, "id")
}`,
			want: `runs a process as "root"`,
		},
		{
			name: "forwarded options without AsRoot run root in the helper",
			body: `func runIn(t *testing.T, opts ...syscontainer.RunOption) {
	syscontainer.Run(t, syscontainer.Systemd, opts...)
	runCommandAs(t, "root", "id")
}

func TestX(t *testing.T) {
	runIn(t)
}`,
			want: `runs a process as "root"`,
		},
		{
			name: "Run in a method",
			body: `type runner struct{}

func (runner) start(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
}

func TestX(t *testing.T) {}`,
			want: "outside any top-level test",
		},
		{
			name: "Run in a package-level function variable",
			body: `var start = func(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
}

func TestX(t *testing.T) {}`,
			want: "outside any top-level test",
		},
		{
			name: "Run used as a function value",
			body: `func TestX(t *testing.T) {
	start := syscontainer.Run
	start(t, syscontainer.Systemd)
}`,
			want: "used as a value",
		},
		{
			name: "aliased syscontainer import",
			header: `package e2e

import (
	"testing"

	sc "github.com/wangzw/peers/test/e2e/syscontainer"
)
`,
			body: `func TestX(t *testing.T) {
	sc.Run(t, sc.Systemd)
}`,
			want: `imports github.com/wangzw/peers/test/e2e/syscontainer as "sc"`,
		},
		{
			name: "dot syscontainer import",
			header: `package e2e

import (
	"testing"

	. "github.com/wangzw/peers/test/e2e/syscontainer"
)
`,
			body: `func TestX(t *testing.T) {
	Run(t, Systemd)
}`,
			want: "with a dot",
		},
		{
			name: "Run with RoleOptions",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd,
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")))
}`,
			want: "Run does not accept RoleOptions",
		},
		{
			name: "RoleOptions holding WaitTCP",
			body: `func TestX(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.WaitTCP("release:1", "release")))
}`,
			want: "RoleOptions must not hold WaitTCP",
		},
		{
			name: "RoleOptions holding RunHostname",
			body: `func TestX(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.RunHostname("hostA")))
}`,
			want: "RoleOptions must not hold RunHostname",
		},
		{
			name: "RoleOptions holding another RoleOptions",
			body: `func TestX(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleA,
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other"))))
}`,
			want: "RoleOptions must not hold another RoleOptions",
		},
		{
			name: "role names an account while the shared options do",
			body: `func TestX(t *testing.T) {
	syscontainer.RunPairTest(t, opts, syscontainer.AsUser("peer"),
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("other")))
}`,
			want: "names an account while the shared options name one too",
		},
		{
			name: "RoleOptions used as a value",
			body: `func TestX(t *testing.T) {
	roleOpt := syscontainer.RoleOptions
	_ = roleOpt
}`,
			want: "used as a value",
		},
		{
			name: "RunAccountPair used as a value",
			body: `func TestX(t *testing.T) {
	start := syscontainer.RunAccountPair
	_ = start
}`,
			want: "used as a value",
		},
		{
			name: "RunHostname used as a value",
			body: `func TestX(t *testing.T) {
	hostname := syscontainer.RunHostname
	_ = hostname
}`,
			want: "used as a value",
		},
		{
			name: "RoleOptions in a variable",
			body: `func TestX(t *testing.T) {
	ro := syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunPairTest(t, opts, ro)
}`,
			want: "RoleOptions must be passed directly to RunPairTest or RunAccountPair",
		},
		{
			name: "RoleOptions through a helper",
			body: `func pairIn(t *testing.T, opts ...syscontainer.RunOption) {
	syscontainer.RunPairTest(t, e2ePairOptions, opts...)
}

func TestX(t *testing.T) {
	pairIn(t, syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsRoot("REQ-broker-config-118")))
}`,
			want: "RoleOptions must be passed directly to RunPairTest or RunAccountPair",
		},
		{
			name: "role split uses an account outside the roles",
			body: `func TestX(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
		syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
	runCommandAs(t, "alice", "id")
}`,
			want: `runs a process as "alice"`,
		},
		{
			name: "role split with a root use but no root role",
			body: `func TestX(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
		syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
	runCommandAs(t, "root", "id")
}`,
			want: `runs a process as "root"`,
		},
		{
			name: "RoleOptions with a role other than A or B",
			body: `func TestX(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleC, syscontainer.AsUser("peer")))
}`,
			want: "RoleOptions needs RoleA or RoleB",
		},
		{
			name: "RoleOptions given more than once for one role",
			body: `func TestX(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("other")))
}`,
			want: "RoleOptions given more than once for RoleA",
		},
		{
			name: "RoleOptions whose option list comes from a variable",
			body: `func TestX(t *testing.T) {
	roleOpts := []syscontainer.RunOption{syscontainer.AsRoot("REQ-broker-config-118")}
	syscontainer.RunPairTest(t, e2ePairOptions,
		syscontainer.RoleOptions(syscontainer.RoleA, roleOpts...),
		syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
}`,
			want: "RoleOptions must hold its options directly",
		},
		{
			name: "RoleOptions holding an option built outside the call",
			body: `func TestX(t *testing.T) {
	asRoot := syscontainer.AsRoot("REQ-broker-config-118")
	syscontainer.RunPairTest(t, e2ePairOptions,
		syscontainer.RoleOptions(syscontainer.RoleA, asRoot),
		syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
}`,
			want: "RoleOptions must hold its options directly",
		},
		{
			name: "runInstallScriptAs with sudo",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	runInstallScriptAs(t, "peer", nil, "/", "sudo", "-n", "true")
}`,
			want: "runs sudo",
		},
		{
			name: "runWithAnswer with sudo",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	runWithAnswer(t, "peer", nil, "/", "sudo", "-n", "true")
}`,
			want: "runs sudo",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := header
			if tc.header != "" {
				src = tc.header
			}
			files := map[string][]byte{"test/e2e/system/x_test.go": []byte(src + tc.body)}
			findings := rootGuardFindings(files, prd, "REQ-broker-config-118")
			if len(findings) == 0 {
				t.Fatalf("the guard accepted %s", tc.name)
			}
			joined := strings.Join(findings, "\n")
			if !strings.Contains(joined, tc.want) {
				t.Fatalf("findings = %q, want one containing %q", joined, tc.want)
			}
		})
	}
}

// TestRootGuardAccepts checks that the guard leaves a correctly marked tree
// alone.
func TestRootGuardAccepts(t *testing.T) {
	src := `package e2e

import (
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

func TestUser(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	syscontainer.RunAs(t, "peer", nil, "--help")
}

func TestPrintedSudo(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	out := "run this with sudo peers service status"
	if !strings.Contains(out, "sudo peers") {
		t.Fatalf("printed output %q does not carry the sudo hint", out)
	}
	if strings.HasPrefix(out, "sudo") {
		t.Fatalf("printed output starts with sudo: %q", out)
	}
}

func TestRoot(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "service", "install")
	syscontainer.NewSession(t, "other", "s")
}

// runIn forwards its options to the run, as remoteInstallRunInContainer does.
func runIn(t *testing.T, opts ...syscontainer.RunOption) {
	syscontainer.Run(t, syscontainer.Systemd, opts...)
	runCommandAs(t, "root", "id")
}

func TestForwarded(t *testing.T) {
	runIn(t, syscontainer.AsRoot("REQ-broker-config-118"))
}

func TestAccountPair(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
		syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
	runCommandAs(t, "peer", "id")
	runCommandAs(t, "other", "id")
}

func TestRootRole(t *testing.T) {
	syscontainer.RunAccountPair(t, syscontainer.Plain, opts,
		syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsRoot("REQ-broker-config-118")),
		syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("peer")))
	runCommandAs(t, "root", "id")
}

func TestHostname(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.RunHostname("hostA"))
}
`
	files := map[string][]byte{"test/e2e/system/x_test.go": []byte(src)}
	findings := rootGuardFindings(files, map[string]bool{"REQ-broker-config-118": true}, "REQ-broker-config-118")
	for _, finding := range findings {
		t.Errorf("%s", finding)
	}
}

// TestRootGuardRejectsUnreachedAcrossPackages checks that a Run inside another
// package's helper, which no top-level test reaches, is reported rather than
// silently skipped.
func TestRootGuardRejectsUnreachedAcrossPackages(t *testing.T) {
	helper := `package other

import "github.com/wangzw/peers/test/e2e/syscontainer"

func Start(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
}
`
	systemTest := `package e2e

import "testing"

func TestX(t *testing.T) {}
`
	files := map[string][]byte{
		"test/e2e/other/helper.go":  []byte(helper),
		"test/e2e/system/x_test.go": []byte(systemTest),
	}
	findings := rootGuardFindings(files, map[string]bool{"REQ-broker-config-118": true}, "REQ-broker-config-118")
	joined := strings.Join(findings, "\n")
	if !strings.Contains(joined, "outside any top-level test") || !strings.Contains(joined, "test/e2e/other/helper.go") {
		t.Fatalf("findings = %q, want an unreached Run reported in test/e2e/other/helper.go", joined)
	}
}

// rootGuardModuleRoot walks up from this file to the module root.
func rootGuardModuleRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod above %s", filepath.Dir(file))
		}
		dir = parent
	}
}

// rootGuardRequirementIDs returns every REQ id that has a "### REQ-..." heading
// under dir.
func rootGuardRequirementIDs(t *testing.T, dir string) map[string]bool {
	t.Helper()
	ids := map[string]bool{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".md") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && fields[0] == "###" && strings.HasPrefix(fields[1], "REQ-") {
				ids[fields[1]] = true
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("reading requirements under %s: %v", dir, err)
	}
	return ids
}

// rootGuardDirRequirement reads the id on the first line of a .rootreq file.
func rootGuardDirRequirement(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading %s: %w", path, err)
	}
	fields := strings.Fields(string(data))
	if len(fields) == 0 {
		return "", fmt.Errorf("%s is empty; it must name a requirement", path)
	}
	return fields[0], nil
}

// rootGuardReadTree reads every Go file under test/e2e, keyed by its path
// relative to the module root.
func rootGuardReadTree(t *testing.T, root string) map[string][]byte {
	t.Helper()
	base := filepath.Join(root, "test", "e2e")
	files := map[string][]byte{}
	err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(rel)] = data
		return nil
	})
	if err != nil {
		t.Fatalf("reading %s: %v", base, err)
	}
	return files
}

// rootGuardFindings checks the given files. prdIDs holds the requirements that
// exist under docs/prd, and dirReq is the id test/e2e/system/.rootreq cites.
func rootGuardFindings(files map[string][]byte, prdIDs map[string]bool, dirReq string) []string {
	g := &guard{
		fset:       token.NewFileSet(),
		packages:   map[string]*guardPackage{},
		prdIDs:     prdIDs,
		dirReq:     dirReq,
		runAtFile:  map[*ast.CallExpr]string{},
		reached:    map[*ast.CallExpr]bool{},
		asts:       map[string]*ast.File{},
		fileImport: map[string]string{},
		callFuns:   map[ast.Expr]bool{},
	}
	g.parse(files)
	g.check()
	sort.Strings(g.findings)
	out := g.findings[:0]
	for i, finding := range g.findings {
		if i > 0 && finding == g.findings[i-1] {
			continue
		}
		out = append(out, finding)
	}
	return out
}

// syscontainerImportPath is the import whose Run calls the guard attributes.
const syscontainerImportPath = "github.com/wangzw/peers/test/e2e/syscontainer"

type guard struct {
	fset     *token.FileSet
	packages map[string]*guardPackage
	prdIDs   map[string]bool
	dirReq   string
	findings []string

	// runAtFile records the file of every Run or RunPairTest call so the guard
	// can report a call that no top-level test reaches.
	runAtFile map[*ast.CallExpr]string
	reached   map[*ast.CallExpr]bool
	// asts and fileImport let the guard scan every file independently of the
	// package helpers a test happens to reach.
	asts       map[string]*ast.File
	fileImport map[string]string
	// callFuns marks the Fun of a Run, RunPairTest, AsRoot or AsUser call, so a
	// bare selector that is not one can be reported as a value use.
	callFuns map[ast.Expr]bool
}

type guardPackage struct {
	dir      string
	funcs    map[string]*ast.FuncDecl
	funcFile map[string]string
	tests    []*guardTest
}

type guardTest struct {
	decl *ast.FuncDecl
	file string
	pkg  *guardPackage
}

type guardChoice struct {
	kind    string // "", "user", "root"
	account string
	req     string
}

type guardRun struct {
	file string
	line int
	// choices holds one choice per role of a pair run that names RoleOptions:
	// index 0 is RoleA and index 1 is RoleB. A pair run without RoleOptions, and
	// every other run, holds one choice that applies to every role.
	choices []guardChoice
	call    *ast.CallExpr
}

type guardUse struct {
	file    string
	line    int
	kind    string // "account", "rootonly", "sudo", "chown"
	account string
}

func (g *guard) parse(files map[string][]byte) {
	for path, src := range files {
		file, err := parser.ParseFile(g.fset, path, src, parser.ParseComments)
		if err != nil {
			g.add(path, 0, "parsing: %v", err)
			continue
		}
		g.asts[path] = file
		g.recordImport(path, file)
		dir := filepath.Dir(path)
		pkg := g.packages[dir]
		if pkg == nil {
			pkg = &guardPackage{dir: dir, funcs: map[string]*ast.FuncDecl{}, funcFile: map[string]string{}}
			g.packages[dir] = pkg
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Body == nil {
				continue
			}
			pkg.funcs[fn.Name.Name] = fn
			pkg.funcFile[fn.Name.Name] = path
			if strings.HasPrefix(fn.Name.Name, "Test") && fn.Name.Name != "TestMain" {
				pkg.tests = append(pkg.tests, &guardTest{decl: fn, file: path, pkg: pkg})
			}
		}
	}
}

func (g *guard) check() {
	g.scanAll()
	for _, pkg := range g.packages {
		for _, test := range pkg.tests {
			g.checkTest(test)
		}
	}
	for call, file := range g.runAtFile {
		if !g.reached[call] {
			g.add(file, g.fset.Position(call.Pos()).Line, "syscontainer.Run is called outside any top-level test")
		}
	}
}

// scanAll inspects every file independently of the helpers a test reaches: it
// records every Run or RunPairTest call so an unreached call is reported,
// reports a Run, RunPairTest, AsRoot or AsUser selector used as a value the
// guard cannot follow (a call whose Fun is parenthesized counts as a call),
// validates every AsRoot and AsUser option at any position, and rejects a dot or
// alias import the guard cannot attribute.
func (g *guard) scanAll() {
	for path, file := range g.asts {
		alias := g.fileImport[path]
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.CallExpr:
				name := rootGuardCallName(node.Fun)
				if isGuardedCallName(name, alias) {
					if sel, ok := unwrapParens(node.Fun).(*ast.SelectorExpr); ok {
						g.callFuns[sel] = true
					}
					if name == alias+".Run" || name == alias+".RunPairTest" {
						if _, ok := g.runAtFile[node]; !ok {
							g.runAtFile[node] = path
						}
					}
				}
				switch name {
				case "syscontainer.AsRoot", "syscontainer.AsUser":
					g.checkOptionLiteral(node, path, g.fset.Position(node.Pos()).Line)
				}
			case *ast.SelectorExpr:
				if alias == "" {
					return true
				}
				id, ok := node.X.(*ast.Ident)
				if !ok || id.Name != alias || !isGuardedSelector(node.Sel.Name) || g.callFuns[node] {
					return true
				}
				g.add(path, g.fset.Position(node.Pos()).Line,
					"syscontainer.%s is used as a value, so the root guard cannot attribute it", node.Sel.Name)
			}
			return true
		})
	}
}

func isGuardedSelector(fn string) bool {
	switch fn {
	case "Run", "RunPairTest", "RunAccountPair", "AsRoot", "AsUser", "RoleOptions", "RunHostname":
		return true
	}
	return false
}

func isGuardedCallName(name, alias string) bool {
	if alias == "" {
		return false
	}
	for _, fn := range []string{"Run", "RunPairTest", "RunAccountPair", "AsRoot", "AsUser", "RoleOptions", "RunHostname"} {
		if name == alias+"."+fn {
			return true
		}
	}
	return false
}

func unwrapParens(e ast.Expr) ast.Expr {
	for {
		p, ok := e.(*ast.ParenExpr)
		if !ok {
			return e
		}
		e = p.X
	}
}

// recordImport handles every syscontainer import in a file: it rejects a dot or
// alias import the guard cannot attribute and reports a second import of the
// same path.
func (g *guard) recordImport(path string, file *ast.File) {
	seen := 0
	for _, imp := range file.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != syscontainerImportPath {
			continue
		}
		seen++
		line := g.fset.Position(imp.Pos()).Line
		if seen > 1 {
			g.add(path, line, "imports %s more than once", syscontainerImportPath)
			continue
		}
		local := "syscontainer"
		if imp.Name != nil {
			local = imp.Name.Name
		}
		switch local {
		case ".":
			g.add(path, line, "imports %s with a dot; the root guard cannot attribute Run calls", syscontainerImportPath)
		case "syscontainer":
			g.fileImport[path] = local
		default:
			g.add(path, line, "imports %s as %q; the root guard cannot attribute Run calls", syscontainerImportPath, local)
			g.fileImport[path] = local
		}
	}
}

func (g *guard) checkTest(test *guardTest) {
	var runs []guardRun
	var uses []guardUse
	g.walkFunction(test.pkg, test.decl, test.file, guardChoice{}, nil, map[string]bool{}, &runs, &uses)
	if len(runs) == 0 {
		return
	}
	for _, run := range runs {
		g.reached[run.call] = true
	}

	var rootSeen bool
	roleSplit := false
	accounts := map[string]bool{}
	for _, run := range runs {
		if len(run.choices) > 1 {
			roleSplit = true
		}
		for _, ch := range run.choices {
			switch ch.kind {
			case "root":
				rootSeen = true
			case "user":
				if ch.account != "" {
					accounts[ch.account] = true
				}
			default:
				// A run with no direct or forwarded choice runs as the runtime
				// default, "peer".
				accounts["peer"] = true
			}
		}
	}
	// Roles of one pair run name different ordinary accounts; only a test whose
	// every run names a single account is "more than one ordinary account".
	if len(accounts) > 1 && !roleSplit {
		g.add(test.file, g.line(test.decl), "%s runs as more than one ordinary account", test.decl.Name.Name)
	}
	if rootSeen {
		return
	}
	for _, use := range uses {
		switch use.kind {
		case "account":
			if !guardAccountsMatchAny(accounts, use.account) {
				g.add(use.file, use.line, "%s: runs a process as %q while the run is not AsRoot", test.decl.Name.Name, use.account)
			}
		default:
			g.add(use.file, use.line, "%s: %s", test.decl.Name.Name, rootGuardUseMessage(use.kind))
		}
	}
}

// guardAccountsMatchAny reports whether a use names any account the test's runs
// take.
func guardAccountsMatchAny(own map[string]bool, use string) bool {
	for account := range own {
		if guardAccountsMatch(account, use) {
			return true
		}
	}
	return false
}

// guardAccountsMatch reports whether a use names the run's own account. A
// numeric uid:gid spec cannot be compared to a name without NSS on the host, so
// a numeric run accepts a non-root name use and compares another numeric spec by
// uid; a named run compares names.
func guardAccountsMatch(own, use string) bool {
	if own == use {
		return true
	}
	ownUID, ownNumeric := numericSpecUID(own)
	useUID, useNumeric := numericSpecUID(use)
	switch {
	case ownNumeric && useNumeric:
		return ownUID == useUID
	case ownNumeric:
		return !accountSpecIsRoot(use)
	default:
		return false
	}
}

func numericSpecUID(spec string) (uint32, bool) {
	uid, _, _ := strings.Cut(spec, ":")
	n, err := strconv.ParseUint(uid, 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(n), true
}

func rootGuardUseMessage(kind string) string {
	switch kind {
	case "rootonly":
		return "starts a process that always runs as root"
	case "sudo":
		return "runs sudo"
	case "chown":
		return "chowns to uid 0"
	}
	return kind
}

func (g *guard) walkFunction(pkg *guardPackage, fn *ast.FuncDecl, file string, inherited guardChoice, bindings map[string]string, visited map[string]bool, runs *[]guardRun, uses *[]guardUse) {
	if fn.Body == nil {
		return
	}
	key := fn.Name.Name + "|" + inherited.kind + "|" + inherited.account + "|" + guardBindingKey(bindings)
	if visited[key] {
		return
	}
	visited[key] = true
	skips := guardSkipRanges(fn, bindings)

	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if n == nil {
			return true
		}
		if guardInRanges(n.Pos(), n.End(), skips) {
			return false
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		pos := g.fset.Position(call.Pos())
		name := rootGuardCallName(call.Fun)

		switch name {
		case "syscontainer.Run", "syscontainer.RunPairTest", "syscontainer.RunAccountPair":
			g.runAtFile[call] = file
			// Run and RunPairTest carry their options from the third argument;
			// RunAccountPair carries them from the fourth.
			optStart := 2
			if name == "syscontainer.RunAccountPair" {
				optStart = 3
			}
			var optArgs []ast.Expr
			if len(call.Args) > optStart {
				optArgs = call.Args[optStart:]
			}
			choices, errs := g.runChoices(name, optArgs, inherited)
			for _, e := range errs {
				g.add(file, pos.Line, "%s", e)
			}
			*runs = append(*runs, guardRun{file: file, line: pos.Line, choices: choices, call: call})
		default:
			if idx, ok := rootGuardAccountArgs[name]; ok {
				if account, ok := rootGuardStringArg(call, idx); ok {
					*uses = append(*uses, guardUse{file: file, line: pos.Line, kind: "account", account: account})
				}
			}
			if rootGuardRootOnlyCalls[name] {
				*uses = append(*uses, guardUse{file: file, line: pos.Line, kind: "rootonly"})
			}
			if kind := rootGuardSudoOrChown(call); kind != "" {
				*uses = append(*uses, guardUse{file: file, line: pos.Line, kind: kind})
			}
			if id, ok := call.Fun.(*ast.Ident); ok {
				if next := pkg.funcs[id.Name]; next != nil && next != fn {
					child := inherited
					if direct, errs := g.callOptions(call.Args); direct != nil {
						child = *direct
						for _, e := range errs {
							g.add(file, pos.Line, "%s", e)
						}
					}
					g.walkFunction(pkg, next, pkg.funcFile[id.Name], child, guardBindings(next, call.Args, bindings), visited, runs, uses)
				}
			}
		}
		return true
	})
}

// callOptions reads AsRoot and AsUser from an option list. It returns nil when
// no option is a direct call (the run then defaults or forwards), and reports
// duplicates and combinations.
func (g *guard) callOptions(args []ast.Expr) (*guardChoice, []string) {
	var errs []string
	var rootCount, userCount int
	choice := guardChoice{}
	for _, arg := range args {
		call, ok := arg.(*ast.CallExpr)
		if !ok {
			continue
		}
		switch rootGuardCallName(call.Fun) {
		case "syscontainer.AsRoot":
			rootCount++
			choice.kind = "root"
			choice.req, _ = rootGuardStringArg(call, 0)
		case "syscontainer.AsUser":
			userCount++
			choice.kind = "user"
			choice.account, _ = rootGuardStringArg(call, 0)
		}
	}
	if rootCount > 1 {
		errs = append(errs, "AsRoot given more than once")
	}
	if userCount > 1 {
		errs = append(errs, "AsUser given more than once")
	}
	if rootCount > 0 && userCount > 0 {
		errs = append(errs, "AsUser and AsRoot cannot be combined")
	}
	if rootCount == 0 && userCount == 0 {
		return nil, errs
	}
	return &choice, errs
}

// runChoices resolves the choices a run makes: one per role when the run is a
// pair run that names RoleOptions, and one otherwise.
func (g *guard) runChoices(name string, optArgs []ast.Expr, inherited guardChoice) ([]guardChoice, []string) {
	var errs []string
	var sharedArgs []ast.Expr
	type roleSpec struct {
		role   string
		choice *guardChoice
	}
	var specs []roleSpec
	for _, arg := range optArgs {
		call, ok := unwrapParens(arg).(*ast.CallExpr)
		if !ok {
			sharedArgs = append(sharedArgs, arg)
			continue
		}
		role, opts, isRole := roleOptionsCall(call)
		if !isRole {
			sharedArgs = append(sharedArgs, arg)
			continue
		}
		if role != "RoleA" && role != "RoleB" {
			errs = append(errs, "RoleOptions needs RoleA or RoleB")
		}
		if roleOptionsIndirect(call, opts) {
			errs = append(errs, "RoleOptions must hold its options directly, not a variable or a call that builds one")
		}
		errs = append(errs, roleOptionRefusals(opts)...)
		choice, e := g.callOptions(opts)
		errs = append(errs, e...)
		specs = append(specs, roleSpec{role: role, choice: choice})
	}

	shared, e := g.callOptions(sharedArgs)
	errs = append(errs, e...)
	base := inherited
	switch {
	case shared != nil:
		base = *shared
	case !rootGuardForwardsOptions(sharedArgs):
		base = guardChoice{kind: "user", account: "peer"}
	}

	// A pair run must name RoleOptions directly: a RoleOptions held in a variable
	// or forwarded through a helper hides a root role from the guard.
	if (name == "syscontainer.RunPairTest" || name == "syscontainer.RunAccountPair") &&
		rootGuardForwardsOptions(optArgs) {
		errs = append(errs, "RoleOptions must be passed directly to RunPairTest or RunAccountPair")
	}

	if len(specs) == 0 {
		return []guardChoice{base}, errs
	}
	if name == "syscontainer.Run" {
		errs = append(errs, "Run does not accept RoleOptions")
		return []guardChoice{base}, errs
	}

	choices := []guardChoice{base, base}
	seen := map[string]bool{}
	for _, spec := range specs {
		if seen[spec.role] {
			errs = append(errs, "RoleOptions given more than once for "+spec.role)
			continue
		}
		seen[spec.role] = true
		idx := -1
		switch spec.role {
		case "RoleA":
			idx = 0
		case "RoleB":
			idx = 1
		}
		if idx < 0 {
			continue
		}
		if spec.choice != nil {
			if shared != nil {
				errs = append(errs, "role "+spec.role+" names an account while the shared options name one too")
			}
			choices[idx] = *spec.choice
		}
	}
	return choices, errs
}

// roleOptionsCall reads a RoleOptions call: its role name and its option args.
func roleOptionsCall(call *ast.CallExpr) (role string, opts []ast.Expr, ok bool) {
	if rootGuardCallName(call.Fun) != "syscontainer.RoleOptions" || len(call.Args) == 0 {
		return "", nil, false
	}
	if sel, ok := unwrapParens(call.Args[0]).(*ast.SelectorExpr); ok {
		role = sel.Sel.Name
	}
	return role, call.Args[1:], true
}

// roleOptionsIndirect reports whether a RoleOptions call's option list is not a
// direct list of option constructors: an ellipsis, a variable, an index or a
// helper call hides the account a role names, so the guard cannot follow it and
// the role would resolve to the default account.
func roleOptionsIndirect(call *ast.CallExpr, opts []ast.Expr) bool {
	if call.Ellipsis.IsValid() {
		return true
	}
	for _, arg := range opts {
		c, ok := unwrapParens(arg).(*ast.CallExpr)
		if !ok {
			return true
		}
		switch rootGuardCallName(c.Fun) {
		case "syscontainer.AsUser", "syscontainer.AsRoot", "syscontainer.RunEnv",
			"syscontainer.WaitTCP", "syscontainer.RunHostname", "syscontainer.RoleOptions":
		default:
			return true
		}
	}
	return false
}

// roleOptionRefusals reports the option kinds a role's RoleOptions may not hold.
func roleOptionRefusals(opts []ast.Expr) []string {
	var errs []string
	for _, arg := range opts {
		call, ok := unwrapParens(arg).(*ast.CallExpr)
		if !ok {
			continue
		}
		switch rootGuardCallName(call.Fun) {
		case "syscontainer.WaitTCP":
			errs = append(errs, "RoleOptions must not hold WaitTCP")
		case "syscontainer.RunHostname":
			errs = append(errs, "RoleOptions must not hold RunHostname")
		case "syscontainer.RoleOptions":
			errs = append(errs, "RoleOptions must not hold another RoleOptions")
		}
	}
	return errs
}

// checkOptionLiteral validates an AsRoot or AsUser call wherever it appears.
func (g *guard) checkOptionLiteral(call *ast.CallExpr, file string, line int) {
	name := rootGuardCallName(call.Fun)
	value, ok := rootGuardStringArg(call, 0)
	if !ok {
		g.add(file, line, "%s needs a string literal", name)
		return
	}
	switch name {
	case "syscontainer.AsRoot":
		if !requirementID.MatchString(value) {
			g.add(file, line, "AsRoot needs a requirement id of the form REQ-<area>-<nnn>, got %q", value)
		} else if !g.prdIDs[value] {
			g.add(file, line, "AsRoot cites %q, which has no ### REQ-... heading under docs/prd", value)
		}
	case "syscontainer.AsUser":
		parsed, err := parseAccountSpec(value)
		if err != nil {
			g.add(file, line, "AsUser needs a valid account spec, got %q: %v", value, err)
		} else if accountSpecIsRoot(value) {
			g.add(file, line, "AsUser names root, which only AsRoot may do")
		} else if parsed.hasGID && parsed.gidPart == "root" {
			g.add(file, line, "AsUser gid names root, which is gid 0")
		}
	}
}

// rootGuardStringArg returns the string literal argument at idx.
func rootGuardStringArg(call *ast.CallExpr, idx int) (string, bool) {
	if idx >= len(call.Args) {
		return "", false
	}
	lit, ok := call.Args[idx].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	value, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}
	return value, true
}

// guardBindings binds a callee's string parameters from the string literals a
// call site passes, so a helper that branches on an account is walked only
// along the branch the test's argument selects.
func guardBindings(fn *ast.FuncDecl, args []ast.Expr, current map[string]string) map[string]string {
	var params []string
	for _, field := range fn.Type.Params.List {
		for _, name := range field.Names {
			params = append(params, name.Name)
		}
	}
	bindings := map[string]string{}
	for i, arg := range args {
		if i >= len(params) {
			break
		}
		if lit, ok := arg.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			if value, err := strconv.Unquote(lit.Value); err == nil {
				bindings[params[i]] = value
			}
			continue
		}
		if ident, ok := arg.(*ast.Ident); ok {
			if value, ok := current[ident.Name]; ok {
				bindings[params[i]] = value
			}
		}
	}
	return bindings
}

func guardBindingKey(bindings map[string]string) string {
	keys := make([]string, 0, len(bindings))
	for k := range bindings {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(bindings[k])
		b.WriteByte('|')
	}
	return b.String()
}

type guardRange struct{ from, to token.Pos }

// guardSkipRanges returns the branches of fn that its bound arguments make
// impossible, such as the "account == \"root\"" branch of a helper called with
// "peer".
func guardSkipRanges(fn *ast.FuncDecl, bindings map[string]string) []guardRange {
	if len(bindings) == 0 || fn.Body == nil {
		return nil
	}
	var ranges []guardRange
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		ifStmt, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		name, op, want, ok := guardCondition(ifStmt.Cond)
		if !ok {
			return true
		}
		have, ok := bindings[name]
		if !ok {
			return true
		}
		equal := have == want
		takeBody := (op == "==") == equal
		if takeBody {
			if ifStmt.Else != nil {
				ranges = append(ranges, guardRange{ifStmt.Else.Pos(), ifStmt.Else.End()})
			}
			return true
		}
		ranges = append(ranges, guardRange{ifStmt.Body.Pos(), ifStmt.Body.End()})
		return true
	})
	return ranges
}

// guardCondition reads "name == literal" or "name != literal".
func guardCondition(cond ast.Expr) (name, op, value string, ok bool) {
	binary, ok := cond.(*ast.BinaryExpr)
	if !ok || (binary.Op != token.EQL && binary.Op != token.NEQ) {
		return "", "", "", false
	}
	ident, ok := binary.X.(*ast.Ident)
	if !ok {
		return "", "", "", false
	}
	lit, ok := binary.Y.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", "", "", false
	}
	value, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", "", "", false
	}
	if binary.Op == token.EQL {
		return ident.Name, "==", value, true
	}
	return ident.Name, "!=", value, true
}

func guardInRanges(pos, end token.Pos, ranges []guardRange) bool {
	for _, r := range ranges {
		if pos >= r.from && end <= r.to {
			return true
		}
	}
	return false
}

// rootGuardSudoOrChown reports a sudo program among the literal arguments of a
// call, or a chown to uid 0 in any call. A call that only prints or compares
// text, such as strings.Contains(stdout, "sudo peers …") or t.Fatalf("run sudo
// …"), names sudo as data rather than as a program to run, so its arguments are
// left alone; every other call is checked as a run whose literal arguments may
// hold the program.
func rootGuardSudoOrChown(call *ast.CallExpr) string {
	name := rootGuardCallName(call.Fun)
	if name == "os.Chown" || name == "unix.Chown" {
		if len(call.Args) >= 3 {
			if lit, ok := call.Args[1].(*ast.BasicLit); ok && lit.Value == "0" {
				return "chown"
			}
		}
	}
	if rootGuardTextCall(call) {
		return ""
	}
	for _, arg := range call.Args {
		lit, ok := arg.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			continue
		}
		value, err := strconv.Unquote(lit.Value)
		if err != nil {
			continue
		}
		if value == "sudo" || strings.HasPrefix(value, "sudo ") {
			return "sudo"
		}
	}
	return ""
}

// rootGuardTextCall reports a call that prints or compares text: the strings and
// fmt packages, and the testing.T log, error, fatal and skip families. A sudo
// command among its arguments is a string the test reports or matches, not a
// program it runs.
func rootGuardTextCall(call *ast.CallExpr) bool {
	name := rootGuardCallName(call.Fun)
	if strings.HasPrefix(name, "strings.") || strings.HasPrefix(name, "fmt.") {
		return true
	}
	sel, ok := unwrapParens(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	switch sel.Sel.Name {
	case "Log", "Logf", "Error", "Errorf", "Fatal", "Fatalf", "Skip", "Skipf":
		return true
	}
	return false
}

// rootGuardForwardsOptions reports whether a Run call forwards options it
// received, as a slice expansion or a bare identifier does.
func rootGuardForwardsOptions(args []ast.Expr) bool {
	for _, arg := range args {
		if id, ok := arg.(*ast.Ident); ok && id.Name != "nil" {
			return true
		}
		if call, ok := arg.(*ast.CallExpr); ok && call.Ellipsis.IsValid() {
			return true
		}
	}
	return false
}

// rootGuardCallName returns "pkg.Func" for a selector call and "Func" for a
// plain identifier, after peeling parentheses. Anything else returns "".
func rootGuardCallName(fun ast.Expr) string {
	switch f := fun.(type) {
	case *ast.ParenExpr:
		return rootGuardCallName(f.X)
	case *ast.SelectorExpr:
		if id, ok := f.X.(*ast.Ident); ok {
			return id.Name + "." + f.Sel.Name
		}
		return f.Sel.Name
	case *ast.Ident:
		return f.Name
	}
	return ""
}

// add records a finding.
func (g *guard) add(file string, line int, format string, args ...any) {
	g.findings = append(g.findings, fmt.Sprintf("%s:%d: %s", file, line, fmt.Sprintf(format, args...)))
}

// line reports the line of fn's declaration.
func (g *guard) line(fn *ast.FuncDecl) int {
	return g.fset.Position(fn.Pos()).Line
}
