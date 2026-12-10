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

// guardAccountArgs is the position of an account argument in a call that runs a
// process as that account, and the position where the program and its arguments
// begin. A negative program position means the call runs no program of its own.
// An account counts only at a position registered here, or when a same-package
// helper's parameter bound at the call site flows to one.
type guardAccountArgs struct {
	account int
	program int
	// programIsArg marks a call whose program-position word is the first
	// argument to the client binary, not the executable. syscontainer.RunAs
	// runs the client as peers, so a peers-broker or peers-relay word there is
	// an argument to peers (an unknown command), not a service the run starts.
	programIsArg bool
}

// rootGuardAccountArgs maps a call that runs a process as an account to the
// positions of its account and its program arguments. An entry whose name has
// no package qualifier names a helper of test/e2e/system, so it counts only in
// that package; a same-named function elsewhere is not such a call.
var rootGuardAccountArgs = map[string]guardAccountArgs{
	"syscontainer.Command":             {account: 0, program: 2},
	"syscontainer.CommandProgram":      {account: 0, program: 3},
	"syscontainer.RunAs":               {account: 1, program: 3, programIsArg: true},
	"syscontainer.RunAsProgram":        {account: 1, program: 3},
	"syscontainer.NewSession":          {account: 1, program: -1},
	"syscontainer.StartUserBroker":     {account: 1, program: 2},
	"syscontainer.StartUserBrokerPath": {account: 2, program: 4},
	"syscontainer.StartChat":           {account: 1, program: 3},
	"syscontainer.StartTestAdapter":    {account: 1, program: -1},
	"runCommandAs":                     {account: 1, program: 2},
	"runWithEnv":                       {account: 1, program: 3},
	"mustRun":                          {account: 1, program: 3},
	"runID":                            {account: 1, program: -1},
	"runInstallScriptAs":               {account: 1, program: 4},
	"runInstallScriptWithTerminal":     {account: 1, program: 5},
	"runWithAnswer":                    {account: 1, program: 4},
}

// rootGuardAccountTableApplies reports whether the table entry for name applies
// in file. A name without a package qualifier names a helper the test/e2e/system
// package defines; the same name in another package is a different function.
func rootGuardAccountTableApplies(name, file string) bool {
	if strings.Contains(name, ".") {
		return true
	}
	return path.Dir(file) == "test/e2e/system"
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

// TestRootGuardTreeSkipsTmpDir checks that the external-test walk does not
// collect a test planted under .tmp.
func TestRootGuardTreeSkipsTmpDir(t *testing.T) {
	root := t.TempDir()
	plant := func(rel, name string) {
		t.Helper()
		file := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		src := "//rootreq:file REQ-broker-config-118\npackage e2e\n\nimport \"testing\"\n\nfunc " + name + "(t *testing.T) {}\n"
		if err := os.WriteFile(file, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	plant(".tmp/tmp.123/go-build456/plant_test.go", "TestPlantedUnderTmp")
	plant("pkg/planted/plant_test.go", "TestPlantedOutsideTmp")

	external := rootGuardExternalTests(t, root)
	if _, ok := external["TestPlantedUnderTmp"]; ok {
		t.Errorf("the external-test walk collected TestPlantedUnderTmp from .tmp")
	}
	if _, ok := external["TestPlantedOutsideTmp"]; !ok {
		t.Errorf("the external-test walk did not collect TestPlantedOutsideTmp outside .tmp, so the fixture is not collectible")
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
			name: "user run starting peers-broker as root",
			body: `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd)
	syscontainer.RunAsProgram(t, "root", nil, "peers-broker", "run")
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
	out := "run this with sudo peers-broker status"
	if !strings.Contains(out, "sudo peers") {
		t.Fatalf("printed output %q does not carry the sudo hint", out)
	}
	if strings.HasPrefix(out, "sudo") {
		t.Fatalf("printed output starts with sudo: %q", out)
	}
}

func TestRoot(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAsProgram(t, "root", nil, "peers-broker", "install")
	syscontainer.NewSession(t, "other", "s")
}

// runIn forwards its options to the run, as remoteInstallRunInContainer does.
func runIn(t *testing.T, opts ...syscontainer.RunOption) {
	syscontainer.Run(t, syscontainer.Systemd, opts...)
	runCommandAs(t, "root", "peers-broker", "install")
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
	runCommandAs(t, "root", "peers-broker", "install")
}

func TestHostname(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.RunHostname("hostA"))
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
	syscontainer.RunAsProgram(t, "root", nil, "peers-broker", "install")
}`},
		{"service-run-relay", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAsProgram(t, "root", nil, "peers-relay", "run")
}`},
		{"service-run-broker", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAsProgram(t, "root", nil, "peers-broker", "run")
}`},
		{"peers-relay-install", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAsProgram(t, "root", nil, "peers-relay", "install")
}`},
		{"relay-config-set", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.Command("root", nil, "/usr/local/bin/peers-relay", "config", "set", "relay.max_connections", "2048")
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
		{"bound-helper", `func runAs(t *testing.T, account string, prog string, verbs ...string) {
	syscontainer.RunAsProgram(t, account, nil, prog, verbs...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runAs(t, "root", "peers-broker", "install")
}`},
		{"variadic-helper", `func installService(t *testing.T, prog string, verbs ...string) {
	syscontainer.RunAsProgram(t, "root", nil, prog, verbs...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	installService(t, "peers-broker", "install")
}`},
		{"diruser-install", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "diruser", nil, "sh", "install.sh", "--system")
}`},
		{"diruser-uninstall", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "diruser", nil, "uninstall")
}`},
		{"install-script-path", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "sh", "/opt/install.sh")
}`},
		{"const-account", `const installAccount = "diruser"

func runInstallScriptAs(t *testing.T, account string, env []string, dir, name string, verbs ...string) {
	syscontainer.Command(account, env, name, verbs...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runInstallScriptAs(t, installAccount, nil, "/", "sh", "./install.sh", "--system")
}`},
		{"local-account", `func runInstallScriptAs(t *testing.T, account string, env []string, dir, name string, verbs ...string) {
	syscontainer.Command(account, env, name, verbs...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	runInstallScriptAs(t, account, nil, "/", "sh", "./install.sh", "--system")
}`},
		{"script-join-helper", `func runInstallScript(t *testing.T, name string, args ...string) {
	inner := name + " " + strings.Join(args, " ") + " </dev/null"
	syscontainer.RunAs(t, "root", nil, "script", "-q", "-e", "-c", inner, "/dev/null")
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runInstallScript(t, "sh", "install.sh")
}`},
		{"named-subtest", `func reqSystem(t *testing.T) {
	syscontainer.RunAsProgram(t, "root", nil, "peers-broker", "install")
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	t.Run("system", reqSystem)
}`},
		{"call-return-const", `const installScript = "/opt/install.sh"

func downloadScript(t *testing.T, base string) string {
	t.Helper()
	_ = base
	return installScript
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	script := downloadScript(t, "b")
	syscontainer.RunAs(t, "root", nil, "sh", script)
}`},
		{"unknown-helper-root-args", `func startTraced(t *testing.T, account string, argv []string, socket string) {
	t.Helper()
	_ = socket
	_ = syscontainer.Command(account, nil, "strace", argv...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	startTraced(t, "root", []string{"peers-broker", "run"}, "/tmp/s")
}`},
		// A local whose address is taken, whose element is assigned, or whose
		// element a copy fills can hold any value by the time it is used.
		{"address-of-unrelated", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	var buf []byte
	_ = (&buf)
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh", "--system")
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
		{"stale-service-install", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "service", "install")
}`},
		{"peers-broker-as-client-arg", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "peers-broker", "run")
}`},
		{"service-status", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "service", "status")
}`},
		{"relay-config-get", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.Command("root", nil, "/usr/local/bin/peers-relay", "config", "get", "relay.max_connections")
}`},
		{"version", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "--version")
}`},
		{"install-as-peer", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "peer", nil, "peers-broker", "install")
}`},
		{"diruser-user-level", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "diruser", nil, "sh", "install.sh", "--user")
}`},
		{"chown-update-basename", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "root", nil, "chown", "peer", "/tmp/update")
}`},
		{"script-loop-helper", `func runInstallScript(t *testing.T, name string, args ...string) {
	inner := name
	for _, arg := range args {
		inner += " " + arg
	}
	syscontainer.RunAs(t, "root", nil, "script", "-q", "-e", "-c", inner, "/dev/null")
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runInstallScript(t, "sh", "install.sh")
}`},
		{"script-join-indexed", `func runInstallScript(t *testing.T, name string, args ...string) {
	inner := name + " " + strings.Join([]string{args[0]}, " ")
	syscontainer.RunAs(t, "root", nil, "script", "-q", "-e", "-c", inner, "/dev/null")
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runInstallScript(t, "sh", "install.sh")
}`},
		{"script-join-unrelated", `func runInstallScript(t *testing.T, name string, args ...string) {
	other := []string{"x"}
	inner := name + " " + strings.Join(other, " ") + " " + args[0]
	syscontainer.RunAs(t, "root", nil, "script", "-q", "-e", "-c", inner, "/dev/null")
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runInstallScript(t, "sh", "install.sh")
}`},
		{"branch-reassign-account", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	if len("x") > 0 {
		account = "peer"
	}
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh")
}`},
		{"account-in-a-log", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	syscontainer.RunAs(t, "peer", nil, "service", "status")
	t.Logf("%s ran %s %s", "root", "service", "install")
}`},
		{"account-in-sprintf", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	want := fmt.Sprintf("%s %s", "diruser", "install.sh")
	_ = want
}`},
		{"helper-ignores-account", `func startTraced(t *testing.T, account string, argv []string, socket string) {
	t.Helper()
	_ = socket
	_ = account
	_ = syscontainer.Command("peer", nil, "strace", argv...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	startTraced(t, "root", []string{"service", "run"}, "/tmp/s")
}`},
		{"self-append-user", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	argv := []string{"sh", "./install.sh"}
	if len("x") > 0 {
		argv = append(argv, "--user")
	}
	syscontainer.RunAs(t, "diruser", nil, argv...)
}`},
		{"multi-assign-second-value", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	if len("x") > 0 {
		account, err = pick()
	}
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh")
}`},
		{"range-assign-account", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	for _, account = range []string{"peer"} {
	}
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh")
}`},
		{"param-reassign", `func runAs(t *testing.T, account string, verbs ...string) {
	account = "peer"
	syscontainer.RunAs(t, account, nil, verbs...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runAs(t, "root", "peers-broker", "install")
}`},
		{"diruser-range-user", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	for _, level := range []string{"--user"} {
		syscontainer.RunAs(t, "diruser", nil, "sh", "./install.sh", level)
	}
}`},
		{"diruser-unresolved-first-value", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	argv := []string{"sh", dynamicPart()}
	argv = append(argv, "./install.sh")
	syscontainer.RunAs(t, "diruser", nil, argv...)
}`},
		{"closure-reassign-account", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	rewrite := func() { account = "peer" }
	rewrite()
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh")
}`},
		{"range-define-account", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	for _, account := range []string{"peer"} {
	}
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh")
}`},
		{"subtest-redeclare-account", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	t.Run("x", func(t *testing.T) {
		account := "peer"
		_ = account
	})
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh")
}`},
		{"runid-args-not-program", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runID(t, "root", "service", "install")
}`},
		{"pointer-write", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	p := &account
	*p = "peer"
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh", "--system")
}`},
		{"address-helper", `func setAccount(p *string) {
	*p = "peer"
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	setAccount(&account)
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh", "--system")
}`},
		{"element-assign", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	argv := []string{"sh", "./install.sh", "--system"}
	argv[2] = "--user"
	syscontainer.RunAs(t, "diruser", nil, argv...)
}`},
		{"copy-into-element", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	argv := []string{"sh", "./install.sh", "--system"}
	copy(argv[2:], []string{"--user"})
	syscontainer.RunAs(t, "diruser", nil, argv...)
}`},
		{"pointer-in-func-literal", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	p := &account
	func() { *p = "peer" }()
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh", "--system")
}`},
		{"parameter-pointer", `func runAs(t *testing.T, account string, verbs ...string) {
	p := &account
	*p = "peer"
	syscontainer.RunAs(t, account, nil, verbs...)
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runAs(t, "root", "peers-broker", "install")
}`},
		{"pointer-write-in-func-literal", `func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	account := "diruser"
	func() { p := &account; *p = "peer" }()
	syscontainer.RunAs(t, account, nil, "sh", "./install.sh", "--system")
}`},
		// The script -c operand is bound once and then rewritten through a
		// pointer, so the helper no longer builds the install command.
		{"script-operand-pointer", `func runInstallScript(t *testing.T, name string, args ...string) {
	inner := name + " " + strings.Join(args, " ") + " </dev/null"
	p := &inner
	*p = "true"
	syscontainer.RunAs(t, "root", nil, "script", "-q", "-e", "-c", inner, "/dev/null")
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runInstallScript(t, "sh", "install.sh")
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

	// A table entry whose name has no package qualifier names a helper the
	// test/e2e/system package defines, so a same-named function in another
	// package is not treated as that call.
	t.Run("reject/bare-table-entry-outside-system", func(t *testing.T) {
		body := `package other

import (
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

func runCommandAs(t *testing.T, account, name string, args ...string) {
	_, _, _ = account, name, args
}

func TestX(t *testing.T) {
	syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
	runCommandAs(t, "root", "service", "install")
}`
		files := map[string][]byte{"test/e2e/other/x_test.go": []byte(body)}
		joined := strings.Join(rootGuardFindings(files, prd, nil), "\n")
		if !strings.Contains(joined, "reaches no behaviour") {
			t.Fatalf("findings = %q, want a no-root-behaviour finding", joined)
		}
	})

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
	case ".git", ".claude", ".workflow", ".site-build", ".tmp", "third_party", "vendor", "node_modules", "testdata":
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
	consts   map[string]string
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
	verbs   []string
	// programIsArg carries guardAccountArgs.programIsArg: verbs[0] is an
	// argument to the client binary, not the executable.
	programIsArg bool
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
			pkg = &guardPackage{dir: dir, funcs: map[string]*ast.FuncDecl{}, funcFile: map[string]string{}, consts: map[string]string{}}
			g.packages[dir] = pkg
		}
		for _, decl := range file.Decls {
			if gen, ok := decl.(*ast.GenDecl); ok && gen.Tok == token.CONST {
				for _, spec := range gen.Specs {
					vs, ok := spec.(*ast.ValueSpec)
					if !ok || len(vs.Names) != len(vs.Values) {
						continue
					}
					for i, name := range vs.Names {
						if value, ok := guardConstValue(vs.Values[i]); ok {
							pkg.consts[name.Name] = value
						}
					}
				}
				continue
			}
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
	g.walkFunction(test.pkg, test.decl, test.file, guardChoice{}, guardBindings{}, map[string]bool{}, &runs, &uses)
	if len(runs) == 0 {
		return
	}
	for _, run := range runs {
		g.reached[run.call] = true
	}

	var rootSeen bool
	roleSplit := false
	rootReq := ""
	accounts := map[string]bool{}
	for _, run := range runs {
		if len(run.choices) > 1 {
			roleSplit = true
		}
		for _, ch := range run.choices {
			switch ch.kind {
			case "root":
				rootSeen = true
				if ch.req != "" {
					rootReq = ch.req
				}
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
		if !rootBehaviourReached(uses) {
			g.add(test.file, g.line(test.decl), "%s: AsRoot(%q) reaches no behaviour a requirement says runs as root", test.decl.Name.Name, rootReq)
		}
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
				if rootServiceVerbs(use.verbs, use.programIsArg) {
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
// the requirement says runs as root. The service's program name, peers-broker
// or peers-relay, is followed by the verb; install.sh is a script path and
// matches by base name; update and uninstall are exact command words, so an
// argument such as /tmp/update is not a root command. peers-relay config set
// writes the system-level relay's configuration file as root (REQ-relay-116);
// a config command that only reads reaches no root behaviour. A program name
// that is only an argument to the client binary (programIsArg, as
// syscontainer.RunAs passes it) names no service: peers has no peers-broker or
// peers-relay command, so such a run reaches no root behaviour.
func rootServiceVerbs(verbs []string, programIsArg bool) bool {
	for i, verb := range verbs {
		switch {
		case verb == "uninstall" || verb == "update":
			return true
		case path.Base(verb) == "install.sh":
			return true
		case !programIsArg && (path.Base(verb) == "peers-broker" || path.Base(verb) == "peers-relay"):
			if i+1 < len(verbs) {
				switch verbs[i+1] {
				case "install", "start", "stop", "restart", "remove", "run":
					return true
				case "config":
					if path.Base(verb) == "peers-relay" && i+2 < len(verbs) && verbs[i+2] == "set" {
						return true
					}
				}
			}
		}
	}
	return false
}

// guardUnresolvedWord stands in for a word the guard cannot resolve, so a word
// list keeps that word's position. It matches no command, flag or base name.
const guardUnresolvedWord = "\x00unresolved"

// diruserVerbs reports whether the image's sudo account runs a system-level
// install or uninstall. install.sh and the remote install script match by base
// name; --user selects a user-level install, which runs no root behaviour. An
// unresolved word could be that --user, so its presence leaves the run
// unproven rather than counting it as a system install.
func diruserVerbs(verbs []string) bool {
	userLevel := false
	for _, verb := range verbs {
		if verb == guardUnresolvedWord {
			return false
		}
		if verb == "--user" {
			userLevel = true
		}
	}
	for _, verb := range verbs {
		switch {
		case path.Base(verb) == "install.sh" || path.Base(verb) == "remote-install.sh":
			if !userLevel {
				return true
			}
		case verb == "uninstall":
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
	bindings = guardMergeLocals(pkg, fn, bindings)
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
		case "syscontainer.RunTestBinary":
			choices, errs := g.runChoices(name, call.Args, inherited)
			for _, e := range errs {
				g.add(file, pos.Line, "%s", e)
			}
			*runs = append(*runs, guardRun{file: file, line: pos.Line, choices: choices, call: call})
			for _, ch := range choices {
				if ch.kind == "root" {
					if g.testBinaryAnnotated(call, ch.req) {
						*uses = append(*uses, guardUse{file: file, line: pos.Line, kind: "rootonly"})
					} else {
						g.add(file, pos.Line, "RunTestBinary with AsRoot(%q) does not name a test whose file's rootfile marker cites it", ch.req)
					}
				}
			}
		default:
			if positions, ok := rootGuardAccountArgs[name]; ok && rootGuardAccountTableApplies(name, file) && positions.account < len(call.Args) {
				if account, ok := guardAccountValue(call.Args[positions.account], pkg, bindings); ok {
					var verbs []string
					if positions.program >= 0 {
						verbs = guardStringsFrom(fn, call.Args, positions.program, pkg, bindings)
					}
					*uses = append(*uses, guardUse{file: file, line: pos.Line, kind: "account", account: account, verbs: verbs, programIsArg: positions.programIsArg})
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
					g.walkFunction(pkg, next, pkg.funcFile[id.Name], child, guardBindingsOf(next, call.Args, bindings, pkg), visited, runs, uses)
				}
			}
			if next, ok := guardSubtestFunc(pkg, call, fn); ok {
				g.walkFunction(pkg, next, pkg.funcFile[next.Name.Name], inherited, guardBindingsOf(next, call.Args, bindings, pkg), visited, runs, uses)
			}
		}
		return true
	})
}

// guardSubtestFunc returns the same-package function a t.Run or b.Run registers
// as its subtest, so the guard follows a named subtest as it follows a function
// literal. The first argument must be a string literal and the second an
// identifier naming a function of the package.
func guardSubtestFunc(pkg *guardPackage, call *ast.CallExpr, current *ast.FuncDecl) (*ast.FuncDecl, bool) {
	if len(call.Args) != 2 || !strings.HasSuffix(rootGuardCallName(call.Fun), ".Run") {
		return nil, false
	}
	if _, ok := guardStringLiteral(call.Args[0]); !ok {
		return nil, false
	}
	id, ok := call.Args[1].(*ast.Ident)
	if !ok {
		return nil, false
	}
	next := pkg.funcs[id.Name]
	if next == nil || next == current || next.Body == nil {
		return nil, false
	}
	return next, true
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

// guardBindingsOf binds a callee's scalar string parameters and string variadic
// parameters from the string values a call site passes, so a helper that
// branches on an account is walked only along the branch the test's argument
// selects. A call-site argument may be a literal, a parameter bound here, a
// package constant or a single-assignment local.
func guardBindingsOf(fn *ast.FuncDecl, args []ast.Expr, current guardBindings, pkg *guardPackage) guardBindings {
	names, variadic := guardParamNames(fn)
	out := guardBindings{values: map[string]string{}, lists: map[string][]string{}}
	for i, name := range names {
		if i >= len(args) {
			break
		}
		if variadic && i == len(names)-1 {
			if list, ok := guardStringArgsFrom(args[i:], pkg, current); ok {
				out.lists[name] = list
			} else if id, ok := args[i].(*ast.Ident); ok {
				if list, ok := current.lists[id.Name]; ok {
					out.lists[name] = list
				}
			}
			continue
		}
		if value, ok := guardStringExpr(args[i], pkg, current); ok {
			out.values[name] = value
			continue
		}
		if list, ok := guardListExpr(args[i], pkg, current); ok {
			out.lists[name] = list
			continue
		}
		if id, ok := args[i].(*ast.Ident); ok {
			if value, ok := current.values[id.Name]; ok {
				out.values[name] = value
				continue
			}
			if list, ok := current.lists[id.Name]; ok {
				out.lists[name] = list
			}
		}
	}
	return out
}

// guardMergeLocals resolves a function's string locals and []string locals and
// adds them to the bindings, so a call-site argument that is such a local
// resolves to its value. A parameter the helper assigns no longer holds the
// call-site value, so its binding is dropped and no local value replaces it.
func guardMergeLocals(pkg *guardPackage, fn *ast.FuncDecl, bindings guardBindings) guardBindings {
	values, lists, reassigned := guardFunctionLocals(pkg, fn, bindings)
	out := guardBindings{values: map[string]string{}, lists: map[string][]string{}}
	for k, v := range bindings.values {
		out.values[k] = v
	}
	for k, v := range bindings.lists {
		out.lists[k] = v
	}
	for name := range reassigned {
		delete(out.values, name)
		delete(out.lists, name)
	}
	for k, v := range values {
		if _, ok := out.values[k]; !ok {
			out.values[k] = v
		}
	}
	for k, v := range lists {
		if _, ok := out.lists[k]; !ok {
			out.lists[k] = v
		}
	}
	return out
}

// guardFunctionLocals returns the function's string locals, []string locals and
// the parameters it assigns. A local resolves when every assignment on the path
// is the first value or a self-append such as x = append(x, ...), whose appended
// words join the list; any other assignment, a second value, a multiple
// assignment of another shape, a range assignment or an element that does not
// resolve leaves the variable unresolved. A function literal, a range that
// declares a name with :=, or a function literal's parameter shadows an outer
// variable of the same name, and the guard resolves locals by name, so that
// outer variable is unresolved too. The words are resolved against the bindings
// the call site gave, so an append of a []string parameter reads the words the
// caller passed.
func guardFunctionLocals(pkg *guardPackage, fn *ast.FuncDecl, bindings guardBindings) (map[string]string, map[string][]string, map[string]bool) {
	if fn.Body == nil {
		return nil, nil, nil
	}
	paramNames, _ := guardParamNames(fn)
	params := make(map[string]bool, len(paramNames))
	for _, name := range paramNames {
		params[name] = true
	}
	counts := map[string]int{}
	first := map[string]ast.Expr{}
	appends := map[string][][]ast.Expr{}
	unresolved := map[string]bool{}
	reassignedParam := map[string]bool{}
	var rangeDefines []string
	record := func(name string, value ast.Expr) {
		counts[name]++
		if params[name] {
			reassignedParam[name] = true
		}
		if counts[name] == 1 {
			first[name] = value
			return
		}
		if guardSelfAppend(name, value) {
			call := value.(*ast.CallExpr)
			appends[name] = append(appends[name], call.Args[1:])
			return
		}
		unresolved[name] = true
	}
	// markAssigned counts an assignment the guard cannot read as one value.
	markAssigned := func(name string) {
		counts[name]++
		if params[name] {
			reassignedParam[name] = true
		}
		unresolved[name] = true
	}
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.AssignStmt:
			if len(x.Lhs) == len(x.Rhs) {
				for i, lhs := range x.Lhs {
					if id, ok := lhs.(*ast.Ident); ok {
						record(id.Name, x.Rhs[i])
					}
				}
				return true
			}
			for _, lhs := range x.Lhs {
				if id, ok := lhs.(*ast.Ident); ok {
					markAssigned(id.Name)
				}
			}
		case *ast.RangeStmt:
			if id, ok := x.Key.(*ast.Ident); ok {
				if x.Tok == token.ASSIGN {
					markAssigned(id.Name)
				} else {
					rangeDefines = append(rangeDefines, id.Name)
				}
			}
			if id, ok := x.Value.(*ast.Ident); ok {
				if x.Tok == token.ASSIGN {
					markAssigned(id.Name)
				} else {
					rangeDefines = append(rangeDefines, id.Name)
				}
			}
		case *ast.DeclStmt:
			gen, ok := x.Decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.VAR {
				return true
			}
			for _, spec := range gen.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				if len(vs.Names) != len(vs.Values) {
					for _, name := range vs.Names {
						markAssigned(name.Name)
					}
					continue
				}
				for i, name := range vs.Names {
					record(name.Name, vs.Values[i])
				}
			}
		}
		return true
	})
	// The names bound at the function's own scope are the outer variables a
	// nested scope can shadow.
	outer := map[string]bool{}
	for name := range params {
		outer[name] = true
	}
	for name := range counts {
		outer[name] = true
	}
	for _, name := range rangeDefines {
		if outer[name] {
			markAssigned(name)
		}
	}
	guardMarkShadowed(fn.Body, outer, markAssigned)
	// A local read through a pointer or an element can hold any value, so it
	// stays unresolved even when its own assignment is the first value.
	guardMarkMutatedThrough(fn.Body, markAssigned)
	values := map[string]string{}
	lists := map[string][]string{}
	for name := range counts {
		if params[name] || unresolved[name] {
			continue
		}
		value := first[name]
		if v, ok := guardStringExpr(value, pkg, bindings); ok {
			values[name] = v
			continue
		}
		list, ok := guardListExpr(value, pkg, bindings)
		if !ok {
			// The first value may hold a word the guard cannot resolve, such as a
			// call result. Its position becomes one unresolved word, and the
			// appended words join after it, so a caller that treats an unknown
			// word as significant still sees that one could be among them.
			if len(appends[name]) == 0 {
				continue
			}
			list, ok = []string{guardUnresolvedWord}, true
		}
		for _, extra := range appends[name] {
			for _, el := range extra {
				words, resolved := guardAppendWords(el, pkg, bindings)
				if !resolved {
					ok = false
					break
				}
				list = append(list, words...)
			}
			if !ok {
				break
			}
		}
		if ok {
			lists[name] = list
		}
	}
	return values, lists, reassignedParam
}

// guardMarkMutatedThrough marks each name whose address is taken, whose element
// is assigned or updated, or that is the destination of copy, at any depth,
// function literals included.
func guardMarkMutatedThrough(body *ast.BlockStmt, mark func(string)) {
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.UnaryExpr:
			if x.Op == token.AND {
				if id, ok := unwrapParens(x.X).(*ast.Ident); ok {
					mark(id.Name)
				}
			}
		case *ast.AssignStmt:
			for _, lhs := range x.Lhs {
				guardMarkElement(lhs, mark)
			}
		case *ast.IncDecStmt:
			guardMarkElement(x.X, mark)
		case *ast.CallExpr:
			if rootGuardCallName(x.Fun) == "copy" && len(x.Args) > 0 {
				if id, ok := guardBaseIdent(x.Args[0]); ok {
					mark(id.Name)
				}
			}
		}
		return true
	})
}

// guardMarkElement marks the base name of an indexed assignment target.
func guardMarkElement(e ast.Expr, mark func(string)) {
	idx, ok := unwrapParens(e).(*ast.IndexExpr)
	if !ok {
		return
	}
	if id, ok := guardBaseIdent(idx.X); ok {
		mark(id.Name)
	}
}

// guardBaseIdent returns the name an identifier, element or slice expression
// is rooted at.
func guardBaseIdent(e ast.Expr) (*ast.Ident, bool) {
	switch x := unwrapParens(e).(type) {
	case *ast.Ident:
		return x, true
	case *ast.IndexExpr:
		return guardBaseIdent(x.X)
	case *ast.SliceExpr:
		return guardBaseIdent(x.X)
	}
	return nil, false
}

// guardMarkShadowed marks each outer name that a function literal declares,
// assigns, ranges over or takes as a parameter. The guard resolves a local by
// name without scopes, so once a nested scope names the same variable it cannot
// tell which binding a later use means, and the outer one is left unresolved.
func guardMarkShadowed(body *ast.BlockStmt, outer map[string]bool, mark func(string)) {
	ast.Inspect(body, func(n ast.Node) bool {
		lit, ok := n.(*ast.FuncLit)
		if !ok {
			return true
		}
		guardMarkDeclaredNames(lit, outer, mark)
		return false
	})
}

// guardMarkDeclaredNames marks every outer name node declares, assigns, ranges
// over or takes as a function-literal parameter, at any depth.
func guardMarkDeclaredNames(node ast.Node, outer map[string]bool, mark func(string)) {
	ast.Inspect(node, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			for _, lhs := range x.Lhs {
				if id, ok := lhs.(*ast.Ident); ok && outer[id.Name] {
					mark(id.Name)
				}
			}
		case *ast.DeclStmt:
			gen, ok := x.Decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.VAR {
				return true
			}
			for _, spec := range gen.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for _, name := range vs.Names {
					if outer[name.Name] {
						mark(name.Name)
					}
				}
			}
		case *ast.RangeStmt:
			if id, ok := x.Key.(*ast.Ident); ok && outer[id.Name] {
				mark(id.Name)
			}
			if id, ok := x.Value.(*ast.Ident); ok && outer[id.Name] {
				mark(id.Name)
			}
		case *ast.FuncLit:
			for _, field := range x.Type.Params.List {
				for _, name := range field.Names {
					if outer[name.Name] {
						mark(name.Name)
					}
				}
			}
		}
		return true
	})
}

// guardAppendWords reads one element of an append: a slice the guard resolves
// contributes all its words, and a scalar string contributes one.
func guardAppendWords(e ast.Expr, pkg *guardPackage, bindings guardBindings) ([]string, bool) {
	if list, ok := guardListExpr(e, pkg, bindings); ok {
		return list, true
	}
	if value, ok := guardStringExpr(e, pkg, bindings); ok {
		return []string{value}, true
	}
	return nil, false
}

// guardSelfAppend reports whether value is append(name, ...), an extension of a
// slice variable by itself rather than a replacement of its value.
func guardSelfAppend(name string, value ast.Expr) bool {
	call, ok := value.(*ast.CallExpr)
	if !ok {
		return false
	}
	id, ok := call.Fun.(*ast.Ident)
	if !ok || id.Name != "append" || len(call.Args) == 0 {
		return false
	}
	base, ok := call.Args[0].(*ast.Ident)
	return ok && base.Name == name
}

// guardStringExpr resolves a string expression: a literal, a concatenation of
// literals, a parameter bound at the call site, or a package constant.
func guardStringExpr(e ast.Expr, pkg *guardPackage, bindings guardBindings) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			value, err := strconv.Unquote(x.Value)
			return value, err == nil
		}
	case *ast.ParenExpr:
		return guardStringExpr(x.X, pkg, bindings)
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			left, ok := guardStringExpr(x.X, pkg, bindings)
			if !ok {
				return "", false
			}
			right, ok := guardStringExpr(x.Y, pkg, bindings)
			if !ok {
				return "", false
			}
			return left + right, true
		}
	case *ast.Ident:
		if value, ok := bindings.values[x.Name]; ok {
			return value, true
		}
		if pkg != nil {
			if value, ok := pkg.consts[x.Name]; ok {
				return value, true
			}
		}
	case *ast.CallExpr:
		// A call to a same-package function whose every return is a string
		// constant or literal resolves to that value, so a helper that returns a
		// script path or an account is followed as the literal it returns.
		if id, ok := x.Fun.(*ast.Ident); ok && pkg != nil {
			if fn := pkg.funcs[id.Name]; fn != nil {
				if value, ok := guardFunctionReturnString(fn, pkg); ok {
					return value, true
				}
			}
		}
	}
	return "", false
}

// guardFunctionReturnString resolves a call to a same-package function every
// return of which is a string constant or literal, all to the same value. A
// function with no return, a non-string return or two different returns does
// not resolve.
func guardFunctionReturnString(fn *ast.FuncDecl, pkg *guardPackage) (string, bool) {
	if fn == nil || fn.Body == nil {
		return "", false
	}
	value := ""
	found := false
	ok := true
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if !ok {
			return false
		}
		ret, isRet := n.(*ast.ReturnStmt)
		if !isRet {
			return true
		}
		if len(ret.Results) != 1 {
			ok = false
			return false
		}
		v, resolved := guardReturnConst(ret.Results[0], pkg)
		if !resolved || found && v != value {
			ok = false
			return false
		}
		value = v
		found = true
		return true
	})
	return value, ok && found
}

// guardReturnConst resolves a return expression that is a string literal, a
// concatenation of them or a package constant.
func guardReturnConst(e ast.Expr, pkg *guardPackage) (string, bool) {
	if value, ok := guardConstValue(e); ok {
		return value, true
	}
	if id, ok := e.(*ast.Ident); ok && pkg != nil {
		if value, ok := pkg.consts[id.Name]; ok {
			return value, true
		}
	}
	return "", false
}

// guardListExpr resolves a []string expression: a composite literal of string
// values, an append whose first argument is such a literal, or a variadic local
// bound to one.
func guardListExpr(e ast.Expr, pkg *guardPackage, bindings guardBindings) ([]string, bool) {
	switch x := e.(type) {
	case *ast.CompositeLit:
		var out []string
		for _, el := range x.Elts {
			if kv, ok := el.(*ast.KeyValueExpr); ok {
				el = kv.Value
			}
			value, ok := guardStringExpr(el, pkg, bindings)
			if !ok {
				return nil, false
			}
			out = append(out, value)
		}
		return out, true
	case *ast.ParenExpr:
		return guardListExpr(x.X, pkg, bindings)
	case *ast.CallExpr:
		if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "append" && len(x.Args) > 0 {
			base, ok := guardListExpr(x.Args[0], pkg, bindings)
			if !ok {
				return nil, false
			}
			for _, el := range x.Args[1:] {
				words, ok := guardAppendWords(el, pkg, bindings)
				if !ok {
					return nil, false
				}
				base = append(base, words...)
			}
			return base, true
		}
	case *ast.Ident:
		if list, ok := bindings.lists[x.Name]; ok {
			return list, true
		}
	}
	return nil, false
}

// guardConstValue resolves a package constant's value: a string literal or a
// concatenation of them.
func guardConstValue(e ast.Expr) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			value, err := strconv.Unquote(x.Value)
			return value, err == nil
		}
	case *ast.ParenExpr:
		return guardConstValue(x.X)
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			left, ok := guardConstValue(x.X)
			if !ok {
				return "", false
			}
			right, ok := guardConstValue(x.Y)
			if !ok {
				return "", false
			}
			return left + right, true
		}
	}
	return "", false
}

// guardStringArgsFrom reads a run of string-valued arguments, as a variadic
// argument list.
func guardStringArgsFrom(args []ast.Expr, pkg *guardPackage, bindings guardBindings) ([]string, bool) {
	var out []string
	for _, arg := range args {
		value, ok := guardStringExpr(arg, pkg, bindings)
		if !ok {
			return nil, false
		}
		out = append(out, value)
	}
	return out, true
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

// guardStringLiteral returns a string literal's value.
func guardStringLiteral(e ast.Expr) (string, bool) {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	value, err := strconv.Unquote(lit.Value)
	return value, err == nil
}

// guardAccountValue resolves an account argument: a literal, a parameter a call
// site bound to one, a package constant or a single-assignment local.
func guardAccountValue(arg ast.Expr, pkg *guardPackage, bindings guardBindings) (string, bool) {
	return guardStringExpr(arg, pkg, bindings)
}

// guardStringsFrom reads the string words after the account argument, including
// a variadic parameter bound to string literals where it is expanded. A word the
// guard cannot resolve keeps its position as guardUnresolvedWord, so a caller
// that treats any unknown word as significant still sees that one exists.
func guardStringsFrom(fn *ast.FuncDecl, args []ast.Expr, start int, pkg *guardPackage, bindings guardBindings) []string {
	var out []string
	for i := start; i < len(args); i++ {
		if value, ok := guardStringExpr(args[i], pkg, bindings); ok {
			out = append(out, value)
			continue
		}
		if id, ok := args[i].(*ast.Ident); ok {
			if id.Name == "nil" {
				continue
			}
			if list, ok := bindings.lists[id.Name]; ok {
				out = append(out, list...)
				continue
			}
		} else if list, ok := guardListExpr(args[i], pkg, bindings); ok {
			// A []string literal in the argument list contributes its words, so a
			// call such as helper(t, "root", []string{"service", "run"}) is read.
			out = append(out, list...)
			continue
		}
		out = append(out, guardUnresolvedWord)
	}
	out = append(out, guardScriptInnerWords(fn, args, start, pkg, bindings)...)
	return out
}

// guardScriptInnerWords returns the words a helper carries into a `script -c
// <operand>` command it builds from its variadic parameter, so a helper that
// runs an install script under script(1) still reaches the behaviour that
// script performs. The words count only when the operand is a local variable of
// the helper assigned once whose value is a join call or concatenation taking
// that variadic parameter, as `inner := name + " " + strings.Join(args, " ")`
// does. Any other operand the guard cannot resolve yields nothing, so the run
// is reported rather than accepted on every variadic word the helper holds.
func guardScriptInnerWords(fn *ast.FuncDecl, args []ast.Expr, start int, pkg *guardPackage, bindings guardBindings) []string {
	for i := start; i < len(args); i++ {
		prog, ok := guardStringExpr(args[i], pkg, bindings)
		if !ok || path.Base(prog) != "script" {
			continue
		}
		for j := i + 1; j+1 < len(args); j++ {
			flag, ok := guardStringExpr(args[j], pkg, bindings)
			if !ok || !strings.HasPrefix(flag, "-") {
				break
			}
			if !strings.Contains(flag, "c") {
				continue
			}
			return guardScriptJoinOperand(fn, args[j+1], pkg, bindings)
		}
	}
	return nil
}

// guardScriptJoinOperand returns the variadic words a `script -c` operand's
// value is built from: the operand must be an identifier the guard cannot
// resolve to a literal, bound once in fn to a join expression that takes fn's
// variadic parameter. A resolved operand and every other identifier yield
// nothing.
func guardScriptJoinOperand(fn *ast.FuncDecl, operand ast.Expr, pkg *guardPackage, bindings guardBindings) []string {
	if _, ok := guardStringExpr(operand, pkg, bindings); ok {
		return nil
	}
	id, ok := operand.(*ast.Ident)
	if !ok || fn == nil || fn.Body == nil {
		return nil
	}
	names, variadic := guardParamNames(fn)
	if !variadic || len(names) == 0 {
		return nil
	}
	variadicName := names[len(names)-1]
	list, ok := bindings.lists[variadicName]
	if !ok {
		return nil
	}
	value, ok := guardSingleAssignment(fn.Body, id.Name)
	if !ok || !guardJoinReadsVariadic(value, variadicName) {
		return nil
	}
	return list
}

// guardSingleAssignment returns the value a name is assigned once in body,
// whether by :=, = or a var declaration, and reports false when it is assigned
// more than once, or a function literal or a range declares the same name or
// takes it as a parameter, because that shadows the outer binding the guard
// follows by name.
func guardSingleAssignment(body *ast.BlockStmt, name string) (ast.Expr, bool) {
	mutated := false
	guardMarkMutatedThrough(body, func(n string) {
		if n == name {
			mutated = true
		}
	})
	if mutated {
		return nil, false
	}
	var value ast.Expr
	count := 0
	record := func(lhs []ast.Expr, rhs []ast.Expr) {
		for i, l := range lhs {
			id, ok := l.(*ast.Ident)
			if !ok || id.Name != name {
				continue
			}
			count++
			if len(lhs) == len(rhs) {
				value = rhs[i]
			} else {
				value = nil
			}
		}
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			if guardFuncLitDeclares(x, name) {
				count++
			}
			return false
		case *ast.AssignStmt:
			record(x.Lhs, x.Rhs)
		case *ast.RangeStmt:
			if id, ok := x.Key.(*ast.Ident); ok && id.Name == name {
				count++
			}
			if id, ok := x.Value.(*ast.Ident); ok && id.Name == name {
				count++
			}
		case *ast.DeclStmt:
			gen, ok := x.Decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.VAR {
				return true
			}
			for _, spec := range gen.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				lhs := make([]ast.Expr, len(vs.Names))
				for i, n := range vs.Names {
					lhs[i] = n
				}
				record(lhs, vs.Values)
			}
		}
		return true
	})
	if count != 1 || value == nil {
		return nil, false
	}
	return value, true
}

// guardFuncLitDeclares reports whether lit declares, assigns, ranges over or
// takes as a parameter the named variable.
func guardFuncLitDeclares(lit *ast.FuncLit, name string) bool {
	found := false
	guardMarkDeclaredNames(lit, map[string]bool{name: true}, func(string) { found = true })
	return found
}

// guardJoinReadsVariadic reports whether e builds a shell command from the whole
// variadic parameter: a strings.Join or fmt.Sprintf call one of whose arguments
// reads that parameter as a whole. A join of an unrelated value, or one that
// reads only an element such as args[0], does not count.
func guardJoinReadsVariadic(e ast.Expr, name string) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		if found {
			return false
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch rootGuardCallName(call.Fun) {
		case "strings.Join", "Join":
			if len(call.Args) > 0 && guardWholeVariadic(call.Args[0], name) {
				found = true
			}
		case "fmt.Sprintf", "Sprintf":
			for _, arg := range call.Args[1:] {
				if guardWholeVariadic(arg, name) {
					found = true
				}
			}
		}
		return true
	})
	return found
}

// guardWholeVariadic reports whether e reads the whole variadic identifier, not
// an element of it: the identifier itself, or a call such as append(...) or a
// helper invoked with a ... expansion of it. An indexed or sliced element,
// args[0], does not count.
func guardWholeVariadic(e ast.Expr, name string) bool {
	switch x := e.(type) {
	case *ast.ParenExpr:
		return guardWholeVariadic(x.X, name)
	case *ast.Ident:
		return x.Name == name
	case *ast.BinaryExpr:
		return guardWholeVariadic(x.X, name) || guardWholeVariadic(x.Y, name)
	case *ast.CallExpr:
		for _, arg := range x.Args {
			if guardWholeVariadic(arg, name) {
				return true
			}
		}
	case *ast.CompositeLit:
		for _, el := range x.Elts {
			if kv, ok := el.(*ast.KeyValueExpr); ok {
				el = kv.Value
			}
			if guardWholeVariadic(el, name) {
				return true
			}
		}
	}
	return false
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
