package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// testPlanOptions are the defaults make passes today.
func testPlanOptions() planOptions {
	return planOptions{UnitJobs: 4, E2EJobs: 4, E2ETimeout: "70m", Tier: "gate"}
}

func TestWholePackageEntryGetsNoRun(t *testing.T) {
	cs := &checkedScope{
		unitWhole:         []string{"./a"},
		unitWholeHasPlain: map[string]bool{"./a": true},
	}
	unit, _, _ := buildPlan(cs, testPlanOptions())
	if len(unit.invocations) != 1 {
		t.Fatalf("unit invocations = %d, want 1", len(unit.invocations))
	}
	inv := unit.invocations[0]
	if slicesContains(inv.Args, "-run") {
		t.Errorf("whole-package invocation has -run: %v", inv.Args)
	}
	if strings.Join(inv.Packages, " ") != "./a" {
		t.Errorf("packages = %v", inv.Packages)
	}
	if len(inv.Expectations) != 1 || inv.Expectations[0] != (expectation{pkg: "./a"}) {
		t.Errorf("expectations = %+v", inv.Expectations)
	}
}

func TestNamedRegexSplitsUnderBudget(t *testing.T) {
	const total = 1000
	pad := strings.Repeat("x", 90)
	names := make([]string, total)
	plain := map[string]bool{}
	for i := 0; i < total; i++ {
		name := fmt.Sprintf("Test%04d%s", i, pad)
		names[i] = name
		plain[name] = true
	}
	cs := &checkedScope{
		unitNamed: map[string][]string{"./p": names},
		unitPlain: map[string]map[string]bool{"./p": plain},
	}
	unit, _, _ := buildPlan(cs, testPlanOptions())
	if len(unit.invocations) < 2 {
		t.Fatalf("invocations = %d, want the names to split", len(unit.invocations))
	}
	seen := map[string]bool{}
	for _, inv := range unit.invocations {
		expr := argValue(inv.Args, "-run")
		if expr == "" {
			t.Fatalf("named invocation has no -run: %v", inv.Args)
		}
		if len(expr) > runRegexBudget {
			t.Errorf("regex length %d exceeds the %d budget", len(expr), runRegexBudget)
		}
		if !strings.HasPrefix(expr, "^(") || !strings.HasSuffix(expr, ")$") {
			t.Errorf("regex is not anchored: %q", expr)
		}
		re, err := regexp.Compile(expr)
		if err != nil {
			t.Fatalf("regex %q: %v", expr, err)
		}
		for _, name := range names {
			if re.MatchString(name) {
				seen[name] = true
			}
		}
	}
	if len(seen) != total {
		t.Errorf("union of the regexes selects %d names, want %d", len(seen), total)
	}
}

func TestTestenvNamesOnlyHookTestsOfScopePackages(t *testing.T) {
	cs := &checkedScope{
		testenvPkgs:  []string{"./b"},
		testenvNames: []string{"TestHook1", "TestHook2"},
	}
	_, testenv, _ := buildPlan(cs, testPlanOptions())
	if len(testenv.invocations) != 1 {
		t.Fatalf("testenv invocations = %d, want 1", len(testenv.invocations))
	}
	inv := testenv.invocations[0]
	if !inv.Tempdir {
		t.Error("testenv invocation does not run under tempdir-run")
	}
	if got := argValue(inv.Args, "-run"); got != "^(TestHook1|TestHook2)$" {
		t.Errorf("-run = %q, want the two hook names", got)
	}
	if strings.Join(inv.Packages, " ") != "./b" {
		t.Errorf("packages = %v", inv.Packages)
	}
}

func TestTestenvOmittedWhenNoHookTestInScope(t *testing.T) {
	cs := &checkedScope{unitWhole: []string{"./a"}, unitWholeHasPlain: map[string]bool{"./a": true}}
	_, testenv, _ := buildPlan(cs, testPlanOptions())
	if len(testenv.invocations) != 0 {
		t.Errorf("testenv invocations = %d, want 0", len(testenv.invocations))
	}
}

// TestTestenvNamedCountsEachPackageName checks the testenv invocation line
// counts named tests the way the summary does: one per package that declares the
// name, not one per distinct name.
func TestTestenvNamedCountsEachPackageName(t *testing.T) {
	cs := &checkedScope{
		testenvPkgs:  []string{"./b", "./c"},
		testenvNames: []string{"TestHook"},
		testenvNamed: map[string][]string{"./b": {"TestHook"}, "./c": {"TestHook"}},
		importOf:     map[string]string{},
	}
	_, testenv, _ := buildPlan(cs, testPlanOptions())
	if len(testenv.invocations) != 1 {
		t.Fatalf("testenv invocations = %d, want 1", len(testenv.invocations))
	}
	if got := testenv.invocations[0].Named; got != 2 {
		t.Errorf("testenv call line names %d tests, want 2 (one per package)", got)
	}
}

func TestNamedFullTierE2ETestIsNotSkipped(t *testing.T) {
	cs := &checkedScope{e2eNamed: map[string][]string{"./test/e2e": {"TestTopFull"}}}
	opts := testPlanOptions()
	opts.FullTier = []string{"TestTopFull", "TestOtherFull"}
	_, _, e2e := buildPlan(cs, opts)
	if len(e2e.invocations) != 1 {
		t.Fatalf("e2e invocations = %d, want 1", len(e2e.invocations))
	}
	inv := e2e.invocations[0]
	if slicesContains(inv.Args, "-skip") {
		t.Errorf("named invocation carries -skip: %v", inv.Args)
	}
	if got := argValue(inv.Args, "-run"); got != "^(TestTopFull)$" {
		t.Errorf("-run = %q, want TestTopFull", got)
	}
}

func TestWholeE2ESkipFollowsTier(t *testing.T) {
	cs := &checkedScope{
		e2eWhole: []string{"./test/e2e"},
		e2eNamed: map[string][]string{"./test/e2e/system": {"TestNamed"}},
	}
	opts := testPlanOptions()
	opts.FullTier = []string{"TestFull", "TestNamed"}

	_, _, gate := buildPlan(cs, opts)
	whole := gate.invocations[0]
	if got := argValue(whole.Args, "-skip"); got != "^(TestFull)$" {
		t.Errorf("gate -skip = %q, want just TestFull (the scope names TestNamed)", got)
	}
	if got := whole.Named; got != 0 {
		t.Errorf("whole invocation Named = %d, want 0 (TestNamed is in another package)", got)
	}

	opts.Tier = "full"
	_, _, full := buildPlan(cs, opts)
	if slicesContains(full.invocations[0].Args, "-skip") {
		t.Errorf("full tier carries -skip: %v", full.invocations[0].Args)
	}
}

func TestSameNameCollisionReportedOnInvocation(t *testing.T) {
	cs := &checkedScope{
		unitNamed: map[string][]string{"./a": {"TestX"}, "./b": {"TestY"}},
		unitPlain: map[string]map[string]bool{
			"./a": {"TestX": true},
			"./b": {"TestX": true, "TestY": true},
		},
	}
	unit, _, _ := buildPlan(cs, testPlanOptions())
	if len(unit.invocations) != 1 {
		t.Fatalf("unit invocations = %d, want 1", len(unit.invocations))
	}
	if got := unit.invocations[0].SameNameNote; !strings.Contains(got, "./b TestX") {
		t.Errorf("same-name note = %q, want it to name ./b TestX", got)
	}
}

func TestUnitAllRunsEverythingAndExpectsATest(t *testing.T) {
	cs := &checkedScope{
		unitAll:      true,
		testenvPkgs:  []string{"./b"},
		testenvNames: []string{"TestHook"},
	}
	unit, testenv, _ := buildPlan(cs, testPlanOptions())
	if !unit.minOne {
		t.Error("unit ./... does not require at least one test")
	}
	if got := strings.Join(unit.invocations[0].Packages, " "); got != "./..." {
		t.Errorf("unit packages = %q", got)
	}
	if slicesContains(unit.invocations[0].Args, "-run") {
		t.Errorf("unit ./... carries -run: %v", unit.invocations[0].Args)
	}
	if len(testenv.invocations) != 1 || strings.Join(testenv.invocations[0].Packages, " ") != "./b" {
		t.Errorf("testenv = %+v", testenv.invocations)
	}
}

// TestPlanFlagsMatchMake checks that the planned unit, testenv and e2e flags
// equal the ones make -n test and make -n e2e print today, apart from -run,
// -skip and the package list, so a later change to one side is caught.
func TestPlanFlagsMatchMake(t *testing.T) {
	unitLine, testenvLine := makeTestCommands(t)
	e2eLine := makeE2ECommand(t)

	cs := &checkedScope{
		unitAll:      true,
		testenvPkgs:  []string{"./b"},
		testenvNames: []string{"TestHook"},
		e2eWhole:     []string{"./test/e2e/..."},
	}
	opts := testPlanOptions()
	unit, testenv, e2e := buildPlan(cs, opts)

	if got, want := flagSignature(unit.invocations[0].Args), flagSignature(dryRunTokens(unitLine)); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("unit flags:\n got %v\nwant %v", got, want)
	}
	if got, want := flagSignature(testenv.invocations[0].Args), flagSignature(dryRunTokens(testenvLine)); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("testenv flags:\n got %v\nwant %v", got, want)
	}
	if got, want := flagSignature(e2e.invocations[0].Args), flagSignature(dryRunTokens(e2eLine)); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("e2e flags:\n got %v\nwant %v", got, want)
	}
}

// TestWholeE2EPackageNamedFullTierTestRuns checks that a named full-tier test
// of a package that also has a whole-package entry runs in that package's
// invocation: its -skip leaves the name out and the expectation names it, and
// no second invocation duplicates the package.
func TestWholeE2EPackageNamedFullTierTestRuns(t *testing.T) {
	cs := &checkedScope{
		e2eWhole:    []string{"./test/e2e"},
		e2eNamed:    map[string][]string{"./test/e2e": {"TestTopFull"}},
		importOf:    map[string]string{},
		e2eDeclared: map[string]map[string]bool{"./test/e2e": {"TestTop": true, "TestTopFull": true}},
	}
	opts := testPlanOptions()
	opts.FullTier = []string{"TestTopFull", "TestOther"}
	_, _, e2e := buildPlan(cs, opts)
	if len(e2e.invocations) != 1 {
		t.Fatalf("e2e invocations = %d, want 1 (the whole package runs its named test)", len(e2e.invocations))
	}
	inv := e2e.invocations[0]
	if got := argValue(inv.Args, "-skip"); got != "^(TestOther)$" {
		t.Errorf("-skip = %q, want TestTopFull left out of the full-tier skip", got)
	}
	if got := inv.Named; got != 1 {
		t.Errorf("whole invocation Named = %d, want 1 (the named test it also expects)", got)
	}
	want := []expectation{{pkg: "./test/e2e"}, {pkg: "./test/e2e", test: "TestTopFull"}}
	if len(inv.Expectations) != len(want) {
		t.Fatalf("expectations = %+v, want %+v", inv.Expectations, want)
	}
	for i := range want {
		if inv.Expectations[i] != want[i] {
			t.Errorf("expectation %d = %+v, want %+v", i, inv.Expectations[i], want[i])
		}
	}
}

// TestChunkNamedCountsTheWholeFrame checks the regex frame is "^(" plus ")$", 4
// bytes: two names whose regex is one byte over the budget must split, which a
// 3-byte frame would keep whole and over the limit.
func TestChunkNamedCountsTheWholeFrame(t *testing.T) {
	name := func(c string) string { return "Test" + strings.Repeat(c, 32762) }
	pairs := []namedPair{{pkg: "./p", name: name("a")}, {pkg: "./p", name: name("b")}}
	if got := len(runRegex([]string{pairs[0].name, pairs[1].name})); got != runRegexBudget+1 {
		t.Fatalf("the two names' regex is %d bytes, want the budget plus one (%d)", got, runRegexBudget+1)
	}
	chunks := chunkNamed(pairs)
	if len(chunks) != 2 {
		t.Fatalf("chunks = %d, want 2; the frame is 4 bytes", len(chunks))
	}
	for _, chunk := range chunks {
		names := make([]string, len(chunk))
		for i, p := range chunk {
			names[i] = p.name
		}
		if n := len(runRegex(names)); n > runRegexBudget {
			t.Errorf("a chunk's regex is %d bytes, over the %d budget", n, runRegexBudget)
		}
	}
}

// TestRunRegexMatchesE2EShards compares the copied runRegex and fullTierMinus
// with scripts/e2e-shards' -skip output, so the copy cannot drift.
func TestRunRegexMatchesE2EShards(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "e2e-shards", "e2e-full-tier.txt"))
	if err != nil {
		t.Fatalf("read the full-tier list: %v", err)
	}
	var names []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if fields := strings.Fields(line); len(fields) == 2 {
			names = append(names, fields[1])
		}
	}

	cmd := exec.Command("go", "run", "./scripts/e2e-shards", "-print", "skip")
	cmd.Dir = filepath.Join("..", "..")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go run ./scripts/e2e-shards -print skip: %v", err)
	}
	want := strings.TrimSpace(string(out))
	if got := runRegex(names); got != want {
		t.Errorf("runRegex of the full-tier names:\n got %q\nwant %q from e2e-shards", got, want)
	}
	if got := runRegex(fullTierMinus(names, nil)); got != want {
		t.Errorf("runRegex(fullTierMinus(names, nil)):\n got %q\nwant %q from e2e-shards", got, want)
	}
}

// --- helpers ---

func slicesContains(items []string, want string) bool {
	for _, item := range items {
		if item == want {
			return true
		}
	}
	return false
}

func argValue(args []string, flag string) string {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag {
			return args[i+1]
		}
	}
	return ""
}

// flagSignature keeps the flag tokens a go test command carries and drops -run,
// -skip and the package arguments. The value flags keep their value.
func flagSignature(tokens []string) []string {
	valueFlags := map[string]bool{"-p": true, "-parallel": true, "-timeout": true, "-tags": true}
	var flags []string
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		switch {
		case tok == "-run" || tok == "-skip":
			i++ // drop the flag and its regex
		case valueFlags[tok] && i+1 < len(tokens):
			flags = append(flags, tok, tokens[i+1])
			i++
		case strings.HasPrefix(tok, "-"):
			flags = append(flags, tok)
		}
	}
	sort.Strings(flags)
	return flags
}

// dryRunTokens returns the tokens of the go test command in one make -n line.
func dryRunTokens(line string) []string {
	i := strings.Index(line, "go test ")
	if i < 0 {
		return nil
	}
	rest := line[i+len("go test "):]
	for _, end := range []string{" |", " >"} {
		if j := strings.Index(rest, end); j >= 0 {
			rest = rest[:j]
		}
	}
	return strings.Fields(rest)
}

// makeTestCommands returns make -n test's unit and testenv go test lines.
func makeTestCommands(t *testing.T) (unit, testenv string) {
	t.Helper()
	out := makeDryRun(t, "test", "COVER_DIR=")
	for _, line := range strings.Split(out, "\n") {
		if !strings.Contains(line, "go test ") || !strings.Contains(line, "-json") {
			continue
		}
		if strings.Contains(line, "-tags peers_testenv") {
			testenv = line
		} else {
			unit = line
		}
	}
	if unit == "" || testenv == "" {
		t.Fatalf("make -n test did not print both rounds:\n%s", out)
	}
	return unit, testenv
}

func makeE2ECommand(t *testing.T) string {
	t.Helper()
	out := makeDryRun(t, "e2e", "COVER_DIR=")
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "go test ") && strings.Contains(line, "-json") && strings.Contains(line, "-tags e2e") {
			return line
		}
	}
	t.Fatalf("make -n e2e did not print the go test command:\n%s", out)
	return ""
}
