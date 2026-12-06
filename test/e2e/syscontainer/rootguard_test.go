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
	"path"
	"path/filepath"
	"regexp"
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
	external := rootGuardExternalTests(t, root)
	files := rootGuardReadTree(t, root)
	for _, finding := range rootGuardFindings(files, prd, external) {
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
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := header
			if tc.header != "" {
				src = tc.header
			}
			files := map[string][]byte{"test/e2e/system/x_test.go": []byte(src + tc.body)}
			findings := rootGuardFindings(files, prd, nil)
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
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

func TestUser(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	syscontainer.RunAs(t, "peer", nil, "--help")
}

func TestRoot(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "service", "install")
	syscontainer.NewSession(t, "other", "s")
}

// runIn forwards its options to the run, as remoteInstallRunInContainer does.
func runIn(t *testing.T, opts ...syscontainer.RunOption) {
	syscontainer.Run(t, syscontainer.Systemd, opts...)
	runCommandAs(t, "root", "service", "install")
}

func TestForwarded(t *testing.T) {
	runIn(t, syscontainer.AsRoot("REQ-broker-config-118"))
}
`
	files := map[string][]byte{"test/e2e/system/x_test.go": []byte(src)}
	findings := rootGuardFindings(files, map[string]bool{"REQ-broker-config-118": true}, nil)
	for _, finding := range findings {
		t.Errorf("%s", finding)
	}
}

// TestRootGuardRootBehaviour checks that a root run must reach a behaviour a
// requirement says runs as root, and that each form is recognised.
func TestRootGuardRootBehaviour(t *testing.T) {
	const header = `package e2e

import (
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

`
	prd := map[string]bool{"REQ-broker-config-118": true}
	accept := []struct {
		name string
		body string
	}{
		{"rootonly", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.StartSystemBroker(t, "")
}`},
		{"service-install", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "service", "install")
}`},
		{"service-run-relay", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "service", "run", "--relay")
}`},
		{"update", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "update")
}`},
		{"uninstall", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "uninstall")
}`},
		{"install-script", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "sh", "install.sh")
}`},
		{"bound-helper", `func runAs(t *testing.T, account string, verbs ...string) {
	syscontainer.RunAs(t, account, nil, verbs...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runAs(t, "root", "service", "install")
}`},
		{"variadic-helper", `func installService(t *testing.T, verbs ...string) {
	syscontainer.RunAs(t, "root", nil, verbs...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	installService(t, "service", "install")
}`},
		{"diruser-install", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "diruser", nil, "sh", "install.sh", "--system")
}`},
		{"diruser-uninstall", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "diruser", nil, "uninstall")
}`},
	}
	for _, tc := range accept {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			files := map[string][]byte{"test/e2e/system/x_test.go": []byte(header + tc.body)}
			for _, finding := range rootGuardFindings(files, prd, nil) {
				t.Errorf("%s", finding)
			}
		})
	}

	reject := []struct {
		name string
		body string
	}{
		{"switch-only", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.NewSession(t, "other", "s")
}`},
		{"service-status", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "service", "status")
}`},
		{"version", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "--version")
}`},
		{"install-as-peer", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "peer", nil, "service", "install")
}`},
	}
	for _, tc := range reject {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			files := map[string][]byte{"test/e2e/system/x_test.go": []byte(header + tc.body)}
			joined := strings.Join(rootGuardFindings(files, prd, nil), "\n")
			if !strings.Contains(joined, "reaches no behaviour") {
				t.Fatalf("findings = %q, want a no-root-behaviour finding", joined)
			}
		})
	}

	binary := func(wantPass string) map[string][]byte {
		return map[string][]byte{"test/e2e/system/x_test.go": []byte(header + `func TestX(t *testing.T) {
	syscontainer.RunTestBinary(t, syscontainer.Plain, "bin", "TestExternal", ` + wantPass + `, syscontainer.AsRoot("REQ-broker-config-118"))
}`)}
	}
	t.Run("accept/run-test-binary", func(t *testing.T) {
		external := map[string]map[string]bool{"TestExternal": {"REQ-broker-config-118": true}}
		for _, finding := range rootGuardFindings(binary(`[]string{"TestExternal"}`), prd, external) {
			t.Errorf("%s", finding)
		}
	})
	t.Run("reject/run-test-binary-unannotated", func(t *testing.T) {
		joined := strings.Join(rootGuardFindings(binary(`[]string{"TestExternal"}`), prd, nil), "\n")
		if !strings.Contains(joined, "does not name a test") {
			t.Fatalf("findings = %q, want an unannotated RunTestBinary finding", joined)
		}
	})
	t.Run("reject/run-test-binary-wrong-id", func(t *testing.T) {
		external := map[string]map[string]bool{"TestExternal": {"REQ-broker-config-096": true}}
		joined := strings.Join(rootGuardFindings(binary(`[]string{"TestExternal"}`), prd, external), "\n")
		if !strings.Contains(joined, "does not name a test") {
			t.Fatalf("findings = %q, want an id mismatch finding", joined)
		}
	})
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
	findings := rootGuardFindings(files, map[string]bool{"REQ-broker-config-118": true}, nil)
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

// rootGuardReqID matches a requirement id in a //rootreq:file marker.
var rootGuardReqID = regexp.MustCompile(`REQ-[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*-[0-9]{3,}`)

// rootGuardTestFunc matches a top-level test function declaration.
var rootGuardTestFunc = regexp.MustCompile(`(?m)^func (Test[A-Za-z0-9_]*)\(`)

// rootGuardExternalTests maps every top-level test outside test/e2e to the
// requirement ids its file declares with //rootreq:file, so a RunTestBinary
// wantPass list can be checked.
func rootGuardExternalTests(t *testing.T, root string) map[string]map[string]bool {
	t.Helper()
	out := map[string]map[string]bool{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel == "." {
				return nil
			}
			if rel == "test/e2e" || strings.HasPrefix(rel, "test/e2e/") || rootGuardSkipDir(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, ".go") {
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		ids := rootGuardFileMarkerIDs(data)
		if len(ids) == 0 {
			return nil
		}
		for _, match := range rootGuardTestFunc.FindAllSubmatch(data, -1) {
			out[string(match[1])] = ids
		}
		return nil
	})
	if err != nil {
		t.Fatalf("reading tests outside test/e2e: %v", err)
	}
	return out
}

// rootGuardSkipDir reports a directory the external-test walk leaves alone.
func rootGuardSkipDir(rel string) bool {
	switch rel {
	case ".git", ".claude", ".workflow", ".site-build", "third_party", "vendor", "node_modules", "testdata":
		return true
	}
	return false
}

// rootGuardFileMarkerIDs returns the ids a file's //rootreq:file markers name.
func rootGuardFileMarkerIDs(data []byte) map[string]bool {
	ids := map[string]bool{}
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "//rootreq:file") {
			continue
		}
		for _, id := range rootGuardReqID.FindAllString(trimmed, -1) {
			ids[id] = true
		}
	}
	return ids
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
// exist under docs/prd, and external maps a test outside test/e2e to the ids its
// file declares with //rootreq:file.
func rootGuardFindings(files map[string][]byte, prdIDs map[string]bool, external map[string]map[string]bool) []string {
	g := &guard{
		fset:          token.NewFileSet(),
		packages:      map[string]*guardPackage{},
		prdIDs:        prdIDs,
		externalTests: external,
		runAtFile:     map[*ast.CallExpr]string{},
		reached:       map[*ast.CallExpr]bool{},
		asts:          map[string]*ast.File{},
		fileImport:    map[string]string{},
		callFuns:      map[ast.Expr]bool{},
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
	findings []string

	// externalTests maps a top-level test outside test/e2e to the requirement
	// ids its file declares with //rootreq:file, for the RunTestBinary case.
	externalTests map[string]map[string]bool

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

// guardBindings binds a callee's scalar string parameters and string variadic
// parameters from the arguments a call site passes.
type guardBindings struct {
	values map[string]string
	lists  map[string][]string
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
	file   string
	line   int
	choice guardChoice
	call   *ast.CallExpr
}

type guardUse struct {
	file    string
	line    int
	kind    string // "account", "rootonly", "sudo", "chown"
	account string
	verbs   []string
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
	return fn == "Run" || fn == "RunPairTest" || fn == "AsRoot" || fn == "AsUser"
}

func isGuardedCallName(name, alias string) bool {
	if alias == "" {
		return false
	}
	for _, fn := range []string{"Run", "RunPairTest", "AsRoot", "AsUser"} {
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
	g.walkFunction(test.pkg, test.decl, test.file, guardChoice{}, guardBindings{}, map[string]bool{}, &runs, &uses)
	if len(runs) == 0 {
		return
	}
	for _, run := range runs {
		g.reached[run.call] = true
	}

	var rootSeen bool
	rootReq := ""
	own := "peer"
	accounts := map[string]bool{}
	for _, run := range runs {
		switch run.choice.kind {
		case "root":
			rootSeen = true
			if run.choice.req != "" {
				rootReq = run.choice.req
			}
		case "user":
			if run.choice.account != "" {
				own = run.choice.account
				accounts[run.choice.account] = true
			}
		}
	}
	if len(accounts) > 1 {
		g.add(test.file, g.line(test.decl), "%s runs as more than one ordinary account", test.decl.Name.Name)
	}
	if rootSeen {
		if !rootBehaviourReached(uses) {
			g.add(test.file, g.line(test.decl), "%s: AsRoot(%q) reaches no behaviour a requirement says runs as root", test.decl.Name.Name, rootReq)
		}
		return
	}
	for _, use := range uses {
		switch use.kind {
		case "account":
			if !guardAccountsMatch(own, use.account) {
				g.add(use.file, use.line, "%s: runs a process as %q while the run is not AsRoot", test.decl.Name.Name, use.account)
			}
		default:
			g.add(use.file, use.line, "%s: %s", test.decl.Name.Name, rootGuardUseMessage(use.kind))
		}
	}
}

// rootBehaviourReached reports whether a root run reaches a behaviour a
// requirement says runs as root: a root-only call, a root command run as root,
// or a system-level install or uninstall run as the image's sudo account.
func rootBehaviourReached(uses []guardUse) bool {
	for _, use := range uses {
		switch use.kind {
		case "rootonly":
			return true
		case "account":
			switch use.account {
			case "root":
				if rootServiceVerbs(use.verbs) {
					return true
				}
			case "diruser":
				if diruserVerbs(use.verbs) {
					return true
				}
			}
		}
	}
	return false
}

// rootServiceVerbs reports whether a root command runs a service or an update
// the requirement says runs as root.
func rootServiceVerbs(verbs []string) bool {
	for i, verb := range verbs {
		switch path.Base(verb) {
		case "install.sh", "uninstall", "update":
			return true
		case "service":
			if i+1 < len(verbs) {
				switch verbs[i+1] {
				case "install", "start", "stop", "restart", "remove", "run":
					return true
				}
			}
		}
	}
	return false
}

// diruserVerbs reports whether the image's sudo account runs a system-level
// install or uninstall.
func diruserVerbs(verbs []string) bool {
	for _, verb := range verbs {
		switch path.Base(verb) {
		case "install.sh", "remote-install.sh", "uninstall":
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

func (g *guard) walkFunction(pkg *guardPackage, fn *ast.FuncDecl, file string, inherited guardChoice, bindings guardBindings, visited map[string]bool, runs *[]guardRun, uses *[]guardUse) {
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
		case "syscontainer.Run", "syscontainer.RunPairTest":
			g.runAtFile[call] = file
			choice := inherited
			direct, errs := g.callOptions(call.Args[2:])
			for _, e := range errs {
				g.add(file, pos.Line, "%s", e)
			}
			switch {
			case direct != nil:
				choice = *direct
			case !rootGuardForwardsOptions(call.Args[2:]):
				choice = guardChoice{kind: "user", account: "peer"}
			}
			*runs = append(*runs, guardRun{file: file, line: pos.Line, choice: choice, call: call})
		case "syscontainer.RunTestBinary":
			choice := inherited
			direct, errs := g.callOptions(call.Args)
			for _, e := range errs {
				g.add(file, pos.Line, "%s", e)
			}
			if direct != nil {
				choice = *direct
			}
			*runs = append(*runs, guardRun{file: file, line: pos.Line, choice: choice, call: call})
			if choice.kind == "root" {
				if g.testBinaryAnnotated(call, choice.req) {
					*uses = append(*uses, guardUse{file: file, line: pos.Line, kind: "rootonly"})
				} else {
					g.add(file, pos.Line, "RunTestBinary with AsRoot(%q) does not name a test whose file's rootfile marker cites it", choice.req)
				}
			}
		default:
			if idx, ok := rootGuardAccountArgs[name]; ok && idx < len(call.Args) {
				if account, ok := guardAccountValue(call.Args[idx], bindings); ok {
					verbs := guardStringsFrom(call.Args, idx+1, bindings)
					*uses = append(*uses, guardUse{file: file, line: pos.Line, kind: "account", account: account, verbs: verbs})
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
					g.walkFunction(pkg, next, pkg.funcFile[id.Name], child, guardBindingsOf(next, call.Args, bindings), visited, runs, uses)
				}
			}
		}
		return true
	})
}

// testBinaryAnnotated reports whether every test in a RunTestBinary wantPass
// list lives in a Go file outside test/e2e whose //rootreq:file names id.
func (g *guard) testBinaryAnnotated(call *ast.CallExpr, id string) bool {
	if len(call.Args) < 5 {
		return false
	}
	lit, ok := call.Args[4].(*ast.CompositeLit)
	if !ok {
		return false
	}
	var names []string
	for _, el := range lit.Elts {
		value, ok := guardStringLiteral(el)
		if !ok {
			return false
		}
		names = append(names, value)
	}
	if len(names) == 0 {
		return false
	}
	for _, name := range names {
		ids := g.externalTests[name]
		if ids == nil || !ids[id] {
			return false
		}
	}
	return true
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

// guardBindingsOf binds a callee's scalar string parameters and string variadic
// parameters from the string literals a call site passes, so a helper that
// branches on an account is walked only along the branch the test's argument
// selects.
func guardBindingsOf(fn *ast.FuncDecl, args []ast.Expr, current guardBindings) guardBindings {
	names, variadic := guardParamNames(fn)
	out := guardBindings{values: map[string]string{}, lists: map[string][]string{}}
	for i, name := range names {
		if i >= len(args) {
			break
		}
		if variadic && i == len(names)-1 {
			if list, ok := guardLiteralList(args[i:]); ok {
				out.lists[name] = list
			} else if id, ok := args[i].(*ast.Ident); ok {
				if list, ok := current.lists[id.Name]; ok {
					out.lists[name] = list
				}
			}
			continue
		}
		if value, ok := guardStringLiteral(args[i]); ok {
			out.values[name] = value
			continue
		}
		if id, ok := args[i].(*ast.Ident); ok {
			if value, ok := current.values[id.Name]; ok {
				out.values[name] = value
			}
		}
	}
	return out
}

// guardParamNames returns a function's parameter names and whether its last
// parameter is variadic.
func guardParamNames(fn *ast.FuncDecl) ([]string, bool) {
	var names []string
	fields := fn.Type.Params.List
	for _, field := range fields {
		for _, name := range field.Names {
			names = append(names, name.Name)
		}
	}
	variadic := false
	if len(fields) > 0 {
		_, variadic = fields[len(fields)-1].Type.(*ast.Ellipsis)
	}
	return names, variadic
}

// guardLiteralList reads a run of string literals as a variadic argument.
func guardLiteralList(args []ast.Expr) ([]string, bool) {
	var out []string
	for _, arg := range args {
		value, ok := guardStringLiteral(arg)
		if !ok {
			return nil, false
		}
		out = append(out, value)
	}
	return out, true
}

// guardStringLiteral returns a string literal's value.
func guardStringLiteral(e ast.Expr) (string, bool) {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	value, err := strconv.Unquote(lit.Value)
	return value, err == nil
}

// guardAccountValue resolves an account argument, a literal or a parameter a
// call site bound to one.
func guardAccountValue(arg ast.Expr, bindings guardBindings) (string, bool) {
	if value, ok := guardStringLiteral(arg); ok {
		return value, true
	}
	if id, ok := arg.(*ast.Ident); ok {
		if value, ok := bindings.values[id.Name]; ok {
			return value, true
		}
	}
	return "", false
}

// guardStringsFrom reads the string words after the account argument, including
// a variadic parameter bound to string literals where it is expanded.
func guardStringsFrom(args []ast.Expr, start int, bindings guardBindings) []string {
	var out []string
	for i := start; i < len(args); i++ {
		if value, ok := guardStringLiteral(args[i]); ok {
			out = append(out, value)
			continue
		}
		id, ok := args[i].(*ast.Ident)
		if !ok || id.Name == "nil" {
			continue
		}
		if value, ok := bindings.values[id.Name]; ok {
			out = append(out, value)
			continue
		}
		if list, ok := bindings.lists[id.Name]; ok {
			out = append(out, list...)
		}
	}
	return out
}

func guardBindingKey(bindings guardBindings) string {
	var b strings.Builder
	write := func(name, value string) {
		b.WriteString(name)
		b.WriteByte('=')
		b.WriteString(value)
		b.WriteByte('|')
	}
	keys := make([]string, 0, len(bindings.values))
	for k := range bindings.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		write(k, bindings.values[k])
	}
	listKeys := make([]string, 0, len(bindings.lists))
	for k := range bindings.lists {
		listKeys = append(listKeys, k)
	}
	sort.Strings(listKeys)
	for _, k := range listKeys {
		write(k, strings.Join(bindings.lists[k], "\x00"))
	}
	return b.String()
}

type guardRange struct{ from, to token.Pos }

// guardSkipRanges returns the branches of fn that its bound arguments make
// impossible, such as the "account == \"root\"" branch of a helper called with
// "peer".
func guardSkipRanges(fn *ast.FuncDecl, bindings guardBindings) []guardRange {
	if len(bindings.values) == 0 || fn.Body == nil {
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
		have, ok := bindings.values[name]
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

// rootGuardSudoOrChown reports a sudo argument or a chown to uid 0 in a call.
func rootGuardSudoOrChown(call *ast.CallExpr) string {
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
	if name := rootGuardCallName(call.Fun); name == "os.Chown" || name == "unix.Chown" {
		if len(call.Args) >= 3 {
			if lit, ok := call.Args[1].(*ast.BasicLit); ok && lit.Value == "0" {
				return "chown"
			}
		}
	}
	return ""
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
