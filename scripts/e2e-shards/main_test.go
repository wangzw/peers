package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

func fixture() ([]shard, []string, map[string][]string) {
	const (
		top    = "example.com/peers/test/e2e"
		helper = "example.com/peers/test/e2e/harness"
		system = "example.com/peers/test/e2e/system"
	)
	shards := []shard{
		{name: "top-a", packages: []string{top}, tests: []string{"TestA"}},
		{name: "top-b", packages: []string{top, helper}, tests: []string{"TestB", "TestC"}},
		{name: "system", packages: []string{system}},
	}
	all := []string{top, helper, system}
	tests := map[string][]string{
		top:    {"TestA", "TestB", "TestC"},
		helper: {"TestHelper"},
		system: {"TestSystem"},
	}
	return shards, all, tests
}

func TestParseTable(t *testing.T) {
	got, err := parseTable(`
# a comment
shard a ./test/e2e -- TestA TestB
shard b ./test/e2e/harness
`)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("shards = %d, want 2", len(got))
	}
	if got[0].name != "a" || strings.Join(got[0].packages, " ") != "./test/e2e" ||
		strings.Join(got[0].tests, " ") != "TestA TestB" {
		t.Errorf("first shard = %+v", got[0])
	}
	if got[1].name != "b" || strings.Join(got[1].packages, " ") != "./test/e2e/harness" || len(got[1].tests) != 0 {
		t.Errorf("second shard = %+v", got[1])
	}
}

func TestParseTableRejectsDuplicates(t *testing.T) {
	for name, text := range map[string]string{
		"shard": "shard a ./test/e2e\nshard a ./test/e2e/system",
		"test":  "shard a ./test/e2e -- TestA\nshard b ./test/e2e -- TestA",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseTable(text); err == nil {
				t.Fatal("parseTable accepted a duplicate")
			}
		})
	}
}

func TestRunRegex(t *testing.T) {
	if got := runRegex(nil); got != "" {
		t.Errorf("runRegex(nil) = %q, want empty", got)
	}
	if got, want := runRegex([]string{"TestB", "TestA", "TestB"}), "^(TestA|TestB)$"; got != want {
		t.Errorf("runRegex = %q, want %q", got, want)
	}
}

// TestRunRegexExcludesLongerNameFromSplitPackage guards the split path against
// a prefix match: the package holds TestS1 and TestS10, the shard names only
// TestS1, and the -run regex it produces must not also select TestS10.
func TestRunRegexExcludesLongerNameFromSplitPackage(t *testing.T) {
	const system = "example.com/peers/test/e2e/system"
	owners := map[string][]string{system: {"system", "system-b"}}
	names, err := runNamesFor(shard{name: "system", packages: []string{system}, tests: []string{"TestS1"}}, owners, func(string) ([]string, error) {
		return []string{"TestS1", "TestS10"}, nil
	})
	if err != nil {
		t.Fatalf("runNamesFor: %v", err)
	}
	if got, want := runRegex(names), "^(TestS1)$"; got != want {
		t.Fatalf("runRegex = %q, want %q", got, want)
	}
	re := compile(names)
	if re == nil {
		t.Fatal("compile returned nil")
	}
	if !re.MatchString("TestS1") {
		t.Error("run regex does not match TestS1")
	}
	if re.MatchString("TestS10") {
		t.Error("run regex matches TestS10, which the shard did not name")
	}
}

func TestVerifyAcceptsCompleteAssignment(t *testing.T) {
	shards, all, tests := fixture()
	if err := verify(shards, all, tests); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

func TestVerifyRejectsUnassignedTest(t *testing.T) {
	shards, all, tests := fixture()
	shards[1].tests = []string{"TestB"}
	err := verify(shards, all, tests)
	if err == nil || !strings.Contains(err.Error(), "TestC is assigned to no shard") {
		t.Fatalf("verify error = %v, want an unassigned TestC", err)
	}
}

func TestVerifyRejectsTestAssignedTwice(t *testing.T) {
	shards, all, tests := fixture()
	shards[0].tests = []string{"TestA", "TestB"}
	err := verify(shards, all, tests)
	if err == nil || !strings.Contains(err.Error(), "TestB is assigned to top-a, top-b") {
		t.Fatalf("verify error = %v, want TestB assigned twice", err)
	}
}

func TestVerifyRejectsHelperNameCollision(t *testing.T) {
	shards, all, tests := fixture()
	tests["example.com/peers/test/e2e/harness"] = []string{"TestHelper", "TestA"}
	err := verify(shards, all, tests)
	if err == nil || !strings.Contains(err.Error(), "TestA is assigned to top-a, top-b") {
		t.Fatalf("verify error = %v, want a collision on TestA", err)
	}
}

func TestVerifyRejectsUnknownDeclaredTest(t *testing.T) {
	shards, all, tests := fixture()
	shards[0].tests = []string{"TestA", "TestMissing"}
	err := verify(shards, all, tests)
	if err == nil || !strings.Contains(err.Error(), "declares TestMissing") {
		t.Fatalf("verify error = %v, want an unknown declared test", err)
	}
}

func TestVerifyRejectsUnassignedPackage(t *testing.T) {
	shards, all, tests := fixture()
	all = append(all, "example.com/peers/test/e2e/ctl")
	tests["example.com/peers/test/e2e/ctl"] = []string{"TestCtl"}
	err := verify(shards, all, tests)
	if err == nil || !strings.Contains(err.Error(), "package example.com/peers/test/e2e/ctl is assigned to no shard") {
		t.Fatalf("verify error = %v, want an unassigned package", err)
	}
}

func TestVerifyRejectsSharedHelperPackage(t *testing.T) {
	shards, all, tests := fixture()
	shards[2].packages = []string{
		"example.com/peers/test/e2e/system",
		"example.com/peers/test/e2e/harness",
	}
	// Listing the harness in two shards splits it, so its tests must be named
	// where they run. Neither shard names TestHelper, so it drops out.
	err := verify(shards, all, tests)
	if err == nil || !strings.Contains(err.Error(), "TestHelper is assigned to no shard") {
		t.Fatalf("verify error = %v, want TestHelper assigned to no shard", err)
	}
}

// splitFixture assigns the system package to two shards by test name, the way
// a shard table splits a package to shorten the critical path.
func splitFixture() ([]shard, []string, map[string][]string) {
	const (
		top    = "example.com/peers/test/e2e"
		system = "example.com/peers/test/e2e/system"
	)
	shards := []shard{
		{name: "top-a", packages: []string{top}, tests: []string{"TestA"}},
		{name: "top-b", packages: []string{top}, tests: []string{"TestB"}},
		{name: "system", packages: []string{system}, tests: []string{"TestS1"}},
		{name: "system-b", packages: []string{system}, tests: []string{"TestS2"}},
	}
	all := []string{top, system}
	tests := map[string][]string{
		top:    {"TestA", "TestB"},
		system: {"TestS1", "TestS2", "TestS3"},
	}
	return shards, all, tests
}

func TestVerifyAcceptsSplitPackage(t *testing.T) {
	shards, all, tests := splitFixture()
	tests["example.com/peers/test/e2e/system"] = []string{"TestS1", "TestS2"}
	if err := verify(shards, all, tests); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

func TestVerifyRejectsTestMissingFromSplitPackage(t *testing.T) {
	shards, all, tests := splitFixture()
	err := verify(shards, all, tests)
	if err == nil || !strings.Contains(err.Error(), "TestS3 is assigned to no shard") {
		t.Fatalf("verify error = %v, want an unassigned TestS3", err)
	}
}

func TestRunNamesForWholePackage(t *testing.T) {
	const system = "example.com/peers/test/e2e/system"
	owners := map[string][]string{system: {"system"}}
	names, err := runNamesFor(shard{name: "system", packages: []string{system}}, owners, func(pkg string) ([]string, error) {
		if pkg != system {
			t.Fatalf("runNamesFor listed %s", pkg)
		}
		return []string{"TestS1", "TestS2"}, nil
	})
	if err != nil {
		t.Fatalf("runNamesFor: %v", err)
	}
	if got := strings.Join(names, " "); got != "TestS1 TestS2" {
		t.Fatalf("names = %q, want TestS1 TestS2", got)
	}
}

func TestRunNamesForSplitPackage(t *testing.T) {
	const system = "example.com/peers/test/e2e/system"
	owners := map[string][]string{system: {"system", "system-b"}}
	names, err := runNamesFor(shard{name: "system", packages: []string{system}, tests: []string{"TestS1"}}, owners, func(string) ([]string, error) {
		return []string{"TestS1", "TestS2"}, nil
	})
	if err != nil {
		t.Fatalf("runNamesFor: %v", err)
	}
	if got := strings.Join(names, " "); got != "TestS1" {
		t.Fatalf("names = %q, want only the declared TestS1", got)
	}
}

// makefileVariables returns the names of the variables the Makefile in dir
// assigns at the top level. A calling make exports its command-line overrides of
// these into every recipe, and a nested make reads them again, so a test that
// starts a nested make must drop them. An assignment is a name with =, :=, ::=,
// ?=, += or !=, optionally after leading spaces and the export, private or
// override word, or a define of a name. A line that starts with a tab is a
// recipe line and is skipped.
func makefileVariables(t *testing.T, dir string) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile: %v", err)
	}
	assign := regexp.MustCompile(`^ *(?:(?:export|private|override) +)*([A-Za-z_][A-Za-z0-9_]*) *(?:!=|\?=|\+=|::=|:=|=)`)
	define := regexp.MustCompile(`^ *(?:(?:export|private|override) +)*define +([A-Za-z_][A-Za-z0-9_]*)`)
	vars := make(map[string]bool)
	inDefine := false
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSuffix(line, "\r")
		if inDefine {
			if strings.TrimSpace(line) == "endef" {
				inDefine = false
			}
			continue
		}
		if strings.HasPrefix(line, "\t") {
			continue
		}
		if m := define.FindStringSubmatch(line); m != nil {
			vars[m[1]] = true
			inDefine = true
			continue
		}
		if m := assign.FindStringSubmatch(line); m != nil {
			vars[m[1]] = true
		}
	}
	return vars
}

// TestMakefileVariablesRecognizesAssignmentForms covers the forms the Makefile
// does not use today: leading spaces, the export, private and override words,
// !=, and define. It reads the fixture without running make, which keeps the
// forms the reader accepts independent of the make version the test runs under.
func TestMakefileVariablesRecognizesAssignmentForms(t *testing.T) {
	dir := t.TempDir()
	const makefile = `plain = 1
colon := 2
double ::= 3
question ?= 4
plus += 5
shell != echo six
  spaced = 7
export exported = 8
override overridden = 9
private privatevar = 10
define defined
inner = 11
endef
override define overdefined
inner2 = 12
endef
REST = 13
`
	if err := os.WriteFile(filepath.Join(dir, "Makefile"), []byte(makefile), 0o644); err != nil {
		t.Fatalf("writing the fixture Makefile: %v", err)
	}
	vars := makefileVariables(t, dir)
	for _, name := range []string{
		"plain", "colon", "double", "question", "plus", "shell", "spaced",
		"exported", "overridden", "privatevar", "defined", "overdefined", "REST",
	} {
		if !vars[name] {
			t.Errorf("makefileVariables misses %q", name)
		}
	}
	for _, name := range []string{"inner", "inner2"} {
		if vars[name] {
			t.Errorf("makefileVariables reports %q, a line inside a define body", name)
		}
	}
}

// makeEnv returns extraEnv layered over the test process's environment, with
// the make variables a nested make would otherwise inherit dropped: GNU make
// exports its command line into every recipe, and ?= yields to the environment.
// SYSTEMD_REBUILD_LEDGER points at a fresh file under the test's temporary
// directory unless extraEnv sets it, so no make -n run can empty the ledger of
// a gate running on the host. GATE_TMP_ROOT and TMPDIR are a fresh directory
// and its subdirectory, so the gate can write its run directory when the
// checkout is mounted read-only and the guard accepts TMPDIR below its root.
func makeEnv(t *testing.T, extraEnv []string) []string {
	t.Helper()
	ledger := false
	for _, kv := range extraEnv {
		if name, _, _ := strings.Cut(kv, "="); name == "SYSTEMD_REBUILD_LEDGER" {
			ledger = true
		}
	}
	if !ledger {
		extraEnv = append([]string{"SYSTEMD_REBUILD_LEDGER=" + filepath.Join(t.TempDir(), "systemd-rebuilds.log")}, extraEnv...)
	}
	overridden := map[string]bool{}
	for _, kv := range extraEnv {
		name, _, _ := strings.Cut(kv, "=")
		overridden[name] = true
	}
	if !overridden["GATE_TMP_ROOT"] || !overridden["TMPDIR"] {
		gateRoot := t.TempDir()
		tmp := filepath.Join(gateRoot, "tmp")
		if err := os.MkdirAll(tmp, 0o755); err != nil {
			t.Fatalf("creating the gate's temporary directory: %v", err)
		}
		if !overridden["GATE_TMP_ROOT"] {
			extraEnv = append(extraEnv, "GATE_TMP_ROOT="+gateRoot)
			overridden["GATE_TMP_ROOT"] = true
		}
		if !overridden["TMPDIR"] {
			extraEnv = append(extraEnv, "TMPDIR="+tmp)
			overridden["TMPDIR"] = true
		}
	}
	makeVars := makefileVariables(t, moduleRoot(t))
	env := make([]string, 0, len(os.Environ())+len(extraEnv))
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if overridden[name] || name == "MAKEFLAGS" || name == "MFLAGS" || name == "MAKELEVEL" || makeVars[name] {
			continue
		}
		env = append(env, kv)
	}
	return append(env, extraEnv...)
}

// makeDryRun runs make -n at the module root and returns its combined output.
func makeDryRun(t *testing.T, extraEnv []string, args ...string) string {
	t.Helper()
	cmd := exec.Command("make", append([]string{"-n"}, args...)...)
	cmd.Dir = moduleRoot(t)
	cmd.Env = makeEnv(t, extraEnv)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// makeRun runs make at the module root and returns its combined output and
// exit code.
func makeRun(t *testing.T, extraEnv []string, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command("make", args...)
	cmd.Dir = moduleRoot(t)
	cmd.Env = makeEnv(t, extraEnv)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("make %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out), exit.ExitCode()
}

// goTestLines returns the lines of a make -n output that run an instrumented
// go test. A line without -json is a build-only or residue-cleanup run, which
// takes no job count.
func goTestLines(t *testing.T, out string) []string {
	t.Helper()
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "go test ") && strings.Contains(line, "-json") {
			lines = append(lines, line)
		}
	}
	return lines
}

// TestMakeTestUsesTestJobs checks that both go test rounds of make test take
// their -p and -parallel from TEST_JOBS, which defaults to JOBS and yields to
// it, and that go vet keeps its own settings.
func TestMakeTestUsesTestJobs(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "default", args: []string{"test"}, want: "-p 4 -parallel 4"},
		{name: "jobs", args: []string{"test", "JOBS=8"}, want: "-p 8 -parallel 8"},
		{name: "test jobs", args: []string{"test", "TEST_JOBS=16"}, want: "-p 16 -parallel 16"},
		{name: "test jobs over jobs", args: []string{"test", "JOBS=8", "TEST_JOBS=16"}, want: "-p 16 -parallel 16"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := makeDryRun(t, nil, tc.args...)
			lines := goTestLines(t, out)
			if len(lines) != 2 {
				t.Fatalf("make -n %s printed %d go test commands, want the unit and testenv rounds:\n%s", strings.Join(tc.args, " "), len(lines), out)
			}
			for _, line := range lines {
				if !strings.Contains(line, tc.want) {
					t.Errorf("go test command does not contain %q:\n%s", tc.want, line)
				}
			}
			for _, line := range strings.Split(out, "\n") {
				if strings.Contains(line, "go vet ") && (strings.Contains(line, "-p ") || strings.Contains(line, "-parallel")) {
					t.Errorf("go vet took a job count:\n%s", line)
				}
			}
		})
	}
}

// TestMakeE2EUsesE2EJobs checks that make e2e takes its -p and -parallel from
// E2E_JOBS, which defaults to JOBS and yields to it.
func TestMakeE2EUsesE2EJobs(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "default", args: []string{"e2e"}, want: "-p 4 -parallel 4"},
		{name: "jobs", args: []string{"e2e", "JOBS=8"}, want: "-p 8 -parallel 8"},
		{name: "e2e jobs over jobs", args: []string{"e2e", "JOBS=8", "E2E_JOBS=6"}, want: "-p 6 -parallel 6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := makeDryRun(t, nil, tc.args...)
			lines := goTestLines(t, out)
			if len(lines) != 1 {
				t.Fatalf("make -n %s printed %d go test commands, want the e2e run:\n%s", strings.Join(tc.args, " "), len(lines), out)
			}
			if !strings.Contains(lines[0], tc.want) {
				t.Errorf("go test command does not contain %q:\n%s", tc.want, lines[0])
			}
		})
	}
}

// TestMakeE2EPassesShardSelectionFromEnvironment checks that the E2E_PKGS and
// E2E_RUN values CI exports reach make e2e unchanged.
func TestMakeE2EPassesShardSelectionFromEnvironment(t *testing.T) {
	// The value carries no trailing $: GNU make 3.81, which the macOS runners
	// use, re-expands an environment variable in the recipe, so a trailing $ is
	// eaten before the recipe reads it. This test needs only the wiring.
	env := []string{"E2E_PKGS=./test/e2e/system ./test/e2e/ctl", "E2E_RUN=^TestUsage"}
	out := makeDryRun(t, env, "e2e", "JOBS=4")
	if !strings.Contains(out, `runarg="-run '^TestUsage'"`) {
		t.Errorf("make -n e2e did not use E2E_RUN as the -run value:\n%s", out)
	}
	lines := goTestLines(t, out)
	if len(lines) != 1 {
		t.Fatalf("make -n e2e printed %d go test commands, want the e2e run:\n%s", len(lines), out)
	}
	if !strings.Contains(lines[0], " ./test/e2e/system ./test/e2e/ctl ") {
		t.Errorf("go test command does not run E2E_PKGS:\n%s", lines[0])
	}
}

// TestMakeE2EShardSelection checks that make -n e2e with E2E_SHARD prints the
// shard lookup the recipe runs at run time.
func TestMakeE2EShardSelection(t *testing.T) {
	out := makeDryRun(t, nil, "e2e", "E2E_SHARD=top-a")
	if !strings.Contains(out, "-shard 'top-a' -print packages") {
		t.Errorf("make -n e2e did not print the shard's package lookup:\n%s", out)
	}
	if !strings.Contains(out, "-shard 'top-a' -print run") {
		t.Errorf("make -n e2e did not print the shard's -run lookup:\n%s", out)
	}
}

// TestMakeE2EUnknownShardFails checks that an unknown shard name ends the run
// before any test starts, with the tool's message and no e2e report line.
func TestMakeE2EUnknownShardFails(t *testing.T) {
	out, code := makeRun(t, nil, "e2e", "E2E_SHARD=no-such-shard", "COVER_DIR=")
	if code == 0 {
		t.Fatalf("make e2e E2E_SHARD=no-such-shard succeeded:\n%s", out)
	}
	if !strings.Contains(out, "no shard named") {
		t.Errorf("make e2e did not print the tool's message:\n%s", out)
	}
	if strings.Contains(out, "e2e: ") {
		t.Errorf("make e2e printed an e2e report line:\n%s", out)
	}
}

// TestMakeE2ERefusesShardWithOtherSelection checks that E2E_SHARD cannot be
// combined with E2E_RUN or with a caller-set E2E_PKGS, and that the guard runs
// before any test.
func TestMakeE2ERefusesShardWithOtherSelection(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "run", args: []string{"e2e", "E2E_SHARD=top-a", "E2E_RUN=x", "COVER_DIR="}},
		{name: "packages", args: []string{"e2e", "E2E_SHARD=top-a", "E2E_PKGS=./test/e2e", "COVER_DIR="}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code := makeRun(t, nil, tc.args...)
			if code != 2 {
				t.Fatalf("make %s exit code = %d, want 2:\n%s", strings.Join(tc.args, " "), code, out)
			}
			if !strings.Contains(out, "cannot be combined") {
				t.Errorf("make %s did not print the guard's message:\n%s", strings.Join(tc.args, " "), out)
			}
			if strings.Contains(out, "go test") {
				t.Errorf("make %s started go test:\n%s", strings.Join(tc.args, " "), out)
			}
		})
	}
}

// coverEntries returns the names of the entries of dir in sorted order, or
// "absent" when dir does not exist.
func coverEntries(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return "absent"
	}
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	sort.Strings(names)
	return strings.Join(names, " ")
}

// TestMakeCheckWithoutShardJobsRunsThePlainGate checks that make -n check with
// no variables prints no shard exec, runs the e2e step as one make e2e, and has
// the same go test commands as the standalone test and e2e targets.
func TestMakeCheckWithoutShardJobsRunsThePlainGate(t *testing.T) {
	root := moduleRoot(t)
	cover := filepath.Join(root, ".cover")
	before := coverEntries(t, cover)

	out := makeDryRun(t, nil, "check")
	if strings.Contains(out, "-exec -jobs") {
		t.Errorf("make -n check printed a shard exec:\n%s", out)
	}
	if strings.Contains(out, "e2e-sharded") {
		t.Errorf("make -n check ran the sharded target:\n%s", out)
	}

	want := append(
		goTestLines(t, makeDryRun(t, nil, "test", "COVER_DIR="+cover)),
		goTestLines(t, makeDryRun(t, nil, "e2e", "COVER_DIR="+cover))...,
	)
	got := goTestLines(t, out)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("make -n check runs different go test commands than test and e2e:\ngot:\n%s\nwant:\n%s",
			strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if after := coverEntries(t, cover); after != before {
		t.Errorf("make -n check changed %s: %q, then %q", cover, before, after)
	}
}

// TestMakeCheckShardJobsRunsEveryShard checks that E2E_SHARD_JOBS makes make
// -n check run every shard through the tool with the job counts it was given,
// a dry-run e2e block per shard, and no coverage written.
func TestMakeCheckShardJobsRunsEveryShard(t *testing.T) {
	root := moduleRoot(t)
	cover := filepath.Join(root, ".cover")
	before := coverEntries(t, cover)

	shards, err := parseTable(tableText)
	if err != nil {
		t.Fatalf("parse table: %v", err)
	}

	out := makeDryRun(t, nil, "check", "E2E_SHARD_JOBS=3", "E2E_JOBS=6", "TEST_JOBS=16")
	if !strings.Contains(out, "-exec -jobs '3'") {
		t.Errorf("make -n check did not run the tool with -jobs 3:\n%s", out)
	}
	if !strings.Contains(out, fmt.Sprintf("-jobs '3' -cover-dir '%s'", filepath.Join(cover, "e2e"))) {
		t.Errorf("make -n check did not pass the coverage directory:\n%s", out)
	}

	testLines := 0
	for _, line := range goTestLines(t, out) {
		switch {
		case strings.Contains(line, "-tags e2e"):
			if !strings.Contains(line, "-p 6 -parallel 6") {
				t.Errorf("e2e go test does not take E2E_JOBS:\n%s", line)
			}
		default:
			testLines++
			if !strings.Contains(line, "-p 16 -parallel 16") {
				t.Errorf("test go test does not take TEST_JOBS:\n%s", line)
			}
		}
	}
	if testLines != 2 {
		t.Errorf("make -n check printed %d test go test commands, want the unit and testenv rounds", testLines)
	}
	if want := len(goTestLines(t, out)) - 2; want != len(shards) {
		t.Errorf("make -n check printed %d e2e go test commands, want %d shards", want, len(shards))
	}

	for _, s := range shards {
		if !strings.Contains(out, "e2e-shards: start "+s.name) {
			t.Errorf("make -n check did not start shard %s:\n%s", s.name, out)
		}
		if !strings.Contains(out, fmt.Sprintf("coverdir='%s';", filepath.Join(cover, "e2e", s.name))) {
			t.Errorf("shard %s does not write to its own coverage directory:\n%s", s.name, out)
		}
	}
	if after := coverEntries(t, cover); after != before {
		t.Errorf("make -n check changed %s: %q, then %q", cover, before, after)
	}
}

// TestMakeCheckDryRunKeepsTheSystemdRebuildLedger checks that make -n check
// leaves a ledger it did not write alone. The e2e-sharded run line holds
// $(MAKE), so make -n executes it; the ledger may only be touched by a line
// that holds no $(MAKE).
func TestMakeCheckDryRunKeepsTheSystemdRebuildLedger(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "plain", args: []string{"check"}},
		{name: "sharded", args: []string{"check", "E2E_SHARD_JOBS=3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ledger := filepath.Join(t.TempDir(), "systemd-rebuilds.log")
			const content = "top-a: rebuilt after a boot timeout\n"
			if err := os.WriteFile(ledger, []byte(content), 0o644); err != nil {
				t.Fatalf("write the ledger: %v", err)
			}
			out := makeDryRun(t, []string{"SYSTEMD_REBUILD_LEDGER=" + ledger}, tc.args...)
			got, err := os.ReadFile(ledger)
			if err != nil {
				t.Fatalf("read the ledger: %v", err)
			}
			if string(got) != content {
				t.Errorf("make -n %s changed the ledger: %q, want %q\n%s",
					strings.Join(tc.args, " "), got, content, out)
			}
		})
	}
}

// TestMakeCheckRejectsInvalidShardJobs checks that check rejects an
// E2E_SHARD_JOBS that is set but not a positive integer before any gate runs.
func TestMakeCheckRejectsInvalidShardJobs(t *testing.T) {
	for _, value := range []string{"0", "abc", "-1"} {
		t.Run(value, func(t *testing.T) {
			out, code := makeRun(t, nil, "check", "E2E_SHARD_JOBS="+value)
			if code != 2 {
				t.Fatalf("make check E2E_SHARD_JOBS=%s exit code = %d, want 2:\n%s", value, code, out)
			}
			if !strings.Contains(out, "E2E_SHARD_JOBS") {
				t.Errorf("make check did not name E2E_SHARD_JOBS:\n%s", out)
			}
			if strings.Contains(out, "golangci-lint") || strings.Contains(out, "go test") {
				t.Errorf("make check ran a gate before the guard:\n%s", out)
			}
		})
	}
}

// TestMakeE2EShardedGuards checks that e2e-sharded rejects its caller-set
// selection and an unset or invalid E2E_SHARD_JOBS before starting anything.
func TestMakeE2EShardedGuards(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "run", args: []string{"e2e-sharded", "E2E_SHARD_JOBS=2", "E2E_RUN=x", "COVER_DIR="}},
		{name: "packages", args: []string{"e2e-sharded", "E2E_SHARD_JOBS=2", "E2E_PKGS=./test/e2e", "COVER_DIR="}},
		{name: "shard", args: []string{"e2e-sharded", "E2E_SHARD_JOBS=2", "E2E_SHARD=top-a", "COVER_DIR="}},
		{name: "jobs unset", args: []string{"e2e-sharded", "COVER_DIR="}},
		{name: "jobs zero", args: []string{"e2e-sharded", "E2E_SHARD_JOBS=0", "COVER_DIR="}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code := makeRun(t, nil, tc.args...)
			if code != 2 {
				t.Fatalf("make %s exit code = %d, want 2:\n%s", strings.Join(tc.args, " "), code, out)
			}
			if strings.Contains(out, "go test") || strings.Contains(out, "e2e-shards: start") {
				t.Errorf("make %s started a shard:\n%s", strings.Join(tc.args, " "), out)
			}
		})
	}
}

func TestRunNamesForRejectsUnknownDeclaredTest(t *testing.T) {
	const system = "example.com/peers/test/e2e/system"
	owners := map[string][]string{system: {"system", "system-b"}}
	_, err := runNamesFor(shard{name: "system", packages: []string{system}, tests: []string{"TestMissing"}}, owners, func(string) ([]string, error) {
		return []string{"TestS1"}, nil
	})
	if err == nil || !strings.Contains(err.Error(), "declares TestMissing") {
		t.Fatalf("runNamesFor error = %v, want an unknown declared test", err)
	}
}

func TestParseFullTier(t *testing.T) {
	got, err := parseFullTier(`
# a comment
./test/e2e TestA
./test/e2e/system TestS1
`)
	if err != nil {
		t.Fatalf("parseFullTier: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("entries = %d, want 2", len(got))
	}
	if got[0].pkg != "./test/e2e" || got[0].test != "TestA" {
		t.Errorf("first entry = %+v", got[0])
	}
	if got[1].pkg != "./test/e2e/system" || got[1].test != "TestS1" {
		t.Errorf("second entry = %+v", got[1])
	}
}

func TestParseFullTierRejects(t *testing.T) {
	for name, text := range map[string]string{
		"malformed":     "./test/e2e TestA extra",
		"empty package": "TestA",
		"duplicate":     "./test/e2e TestA\n./test/e2e TestA",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseFullTier(text); err == nil {
				t.Fatalf("parseFullTier accepted %q", text)
			}
		})
	}
}

// fakeImports resolves the package spellings a full-tier list uses to import
// paths without running the go tool.
func fakeImports(m map[string][]string) func(string) ([]string, error) {
	return func(pkg string) ([]string, error) {
		ps, ok := m[pkg]
		if !ok {
			return nil, fmt.Errorf("no import paths for %s", pkg)
		}
		return ps, nil
	}
}

func TestVerifyFullTierAccepts(t *testing.T) {
	shards, all, tests := fixture()
	importsOf := fakeImports(map[string][]string{"./test/e2e": {"example.com/peers/test/e2e"}})
	// TestC leaves TestB in top-b's half of the split top-level package, so
	// every shard still runs a test.
	if err := verifyFullTier([]fullTierEntry{{pkg: "./test/e2e", test: "TestC"}}, shards, all, tests, importsOf); err != nil {
		t.Fatalf("verifyFullTier: %v", err)
	}
}

func TestVerifyFullTierRejectsPackageOutsideE2E(t *testing.T) {
	shards, all, tests := fixture()
	err := verifyFullTier([]fullTierEntry{{pkg: "./internal/foo", test: "TestA"}}, shards, all, tests, fakeImports(nil))
	if err == nil || !strings.Contains(err.Error(), "not under ./test/e2e/...") {
		t.Fatalf("verifyFullTier error = %v, want a package outside ./test/e2e/...", err)
	}
}

func TestVerifyFullTierRejectsUnknownTest(t *testing.T) {
	shards, all, tests := fixture()
	importsOf := fakeImports(map[string][]string{"./test/e2e": {"example.com/peers/test/e2e"}})
	err := verifyFullTier([]fullTierEntry{{pkg: "./test/e2e", test: "TestMissing"}}, shards, all, tests, importsOf)
	if err == nil || !strings.Contains(err.Error(), "is not a top-level test of") {
		t.Fatalf("verifyFullTier error = %v, want a name that is not a test of its package", err)
	}
}

func TestVerifyFullTierRejectsNameInAnotherPackage(t *testing.T) {
	shards, all, tests := fixture()
	tests["example.com/peers/test/e2e/harness"] = []string{"TestHelper", "TestA"}
	importsOf := fakeImports(map[string][]string{"./test/e2e/harness": {"example.com/peers/test/e2e/harness"}})
	err := verifyFullTier([]fullTierEntry{{pkg: "./test/e2e/harness", test: "TestA"}}, shards, all, tests, importsOf)
	if err == nil || !strings.Contains(err.Error(), "also a top-level test of") {
		t.Fatalf("verifyFullTier error = %v, want a name declared in another package", err)
	}
}

func TestVerifyFullTierRejectsShardWhoseTestsAreAllFullTier(t *testing.T) {
	shards, all, tests := fixture()
	importsOf := fakeImports(map[string][]string{"./test/e2e/system": {"example.com/peers/test/e2e/system"}})
	err := verifyFullTier([]fullTierEntry{{pkg: "./test/e2e/system", test: "TestSystem"}}, shards, all, tests, importsOf)
	if err == nil || !strings.Contains(err.Error(), "would run no test") {
		t.Fatalf("verifyFullTier error = %v, want a shard whose selected tests are all full-tier", err)
	}
}

// TestEmbeddedFullTierList checks the list embedded in the binary: it parses,
// holds the 76 names the necessity report selects, and the -skip regex that
// -print skip prints matches each of them and no test the shard table names
// outside the list.
func TestEmbeddedFullTierList(t *testing.T) {
	entries, err := parseFullTier(fullTierText)
	if err != nil {
		t.Fatalf("parseFullTier: %v", err)
	}
	if len(entries) != 76 {
		t.Fatalf("full-tier list has %d entries, want 76", len(entries))
	}
	shards, err := parseTable(tableText)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.test
	}
	if got, want := fullTierRegex(entries), runRegex(names); got != want {
		t.Fatalf("fullTierRegex = %q, want %q", got, want)
	}
	re := compile(names)
	if re == nil {
		t.Fatal("the full-tier -skip regex is empty")
	}
	listed := map[string]bool{}
	for _, e := range entries {
		listed[e.test] = true
		if !re.MatchString(e.test) {
			t.Errorf("skip regex does not match listed %s", e.test)
		}
	}
	inTable := map[string]bool{}
	for _, s := range shards {
		for _, name := range s.tests {
			inTable[name] = true
			if listed[name] {
				continue
			}
			if re.MatchString(name) {
				t.Errorf("skip regex matches %s, which the full-tier list does not name", name)
			}
		}
	}
	for _, e := range entries {
		if !inTable[e.test] {
			t.Errorf("%s %s is full-tier but the shard table assigns it to no shard", e.pkg, e.test)
		}
	}
}

// TestWorkflowMatrixMatchesTable checks that the CI e2e job matrix names every
// shard in the table and no other name.
func TestWorkflowMatrixMatchesTable(t *testing.T) {
	shards, err := parseTable(tableText)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	path := filepath.Join(moduleRoot(t), ".github", "workflows", "ci.yml")
	if err := verifyWorkflowMatrix(shards, path); err != nil {
		t.Fatalf("verifyWorkflowMatrix: %v", err)
	}
}

// TestCheckRejectsWorkflowMatrixMismatch checks that a CI matrix missing a
// shard or naming an unknown shard fails the check.
func TestCheckRejectsWorkflowMatrixMismatch(t *testing.T) {
	shards, err := parseTable(tableText)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	names := shardNames(shards)
	duplicateNames := append(append([]string(nil), names...), names[0])
	for name, workflow := range map[string]string{
		"missing":    "      matrix:\n        shard: [top-a, top-b]\n",
		"unexpected": "      matrix:\n        shard: [top-a, top-b, extra-shard]\n",
		"duplicate":  "      matrix:\n        shard: [" + strings.Join(duplicateNames, ", ") + "]\n",
		"none":       "      matrix:\n        other: [top-a]\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ci.yml")
			if err := os.WriteFile(path, []byte(workflow), 0o644); err != nil {
				t.Fatalf("writing workflow: %v", err)
			}
			if err := verifyWorkflowMatrix(shards, path); err == nil {
				t.Fatal("verifyWorkflowMatrix accepted a mismatched workflow")
			}
		})
	}
}

// runMake runs make in dir and returns its combined output and exit code. A
// non-zero exit is returned as a code, not a test failure, so a test can assert
// the guard's exit 2. The make variables the root Makefile assigns are dropped
// so the run sees its defaults and the values each test passes. GATE_TMP_ROOT
// and TMPDIR are a fresh directory and its subdirectory, so the gate can write
// its run directory when the checkout is mounted read-only and the guard
// accepts TMPDIR below its root.
func runMake(t *testing.T, dir string, extra map[string]string, args ...string) (string, int) {
	t.Helper()
	makeVars := makefileVariables(t, dir)
	var env []string
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); k == "MAKEFLAGS" || k == "MFLAGS" || k == "MAKELEVEL" || k == "TMPDIR" || makeVars[k] {
			continue
		}
		env = append(env, kv)
	}
	gateRoot := t.TempDir()
	tmp := filepath.Join(gateRoot, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatalf("creating the gate's temporary directory: %v", err)
	}
	if _, ok := extra["GATE_TMP_ROOT"]; !ok {
		env = append(env, "GATE_TMP_ROOT="+gateRoot)
	}
	if _, ok := extra["TMPDIR"]; !ok {
		env = append(env, "TMPDIR="+tmp)
	}
	for k, v := range extra {
		env = append(env, k+"="+v)
	}
	cmd := exec.Command("make", append([]string{"-C", dir}, args...)...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0
	}
	var ee *exec.ExitError
	if !errors.As(err, &ee) {
		t.Fatalf("make %v: %v", args, err)
	}
	return string(out), ee.ExitCode()
}

// moduleRoot returns the repository root from this package's directory.
func moduleRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("filepath.Abs: %v", err)
	}
	return root
}

func TestMakeCheckRunsGateTier(t *testing.T) {
	out, code := runMake(t, moduleRoot(t), nil, "-n", "check")
	if code != 0 {
		t.Fatalf("make -n check exited %d:\n%s", code, out)
	}
	if !strings.Contains(out, "E2E_TIER='gate'") {
		t.Errorf("make -n check does not pass the gate tier to the e2e step:\n%s", out)
	}
	if !strings.Contains(out, "tier='gate'") {
		t.Errorf("make -n check does not print the e2e recipe's gate tier:\n%s", out)
	}
}

func TestMakeCheckFullTierOverride(t *testing.T) {
	out, code := runMake(t, moduleRoot(t), nil, "-n", "check", "E2E_TIER=full")
	if code != 0 {
		t.Fatalf("make -n check E2E_TIER=full exited %d:\n%s", code, out)
	}
	if !strings.Contains(out, "E2E_TIER='full'") || !strings.Contains(out, "tier='full'") {
		t.Errorf("make -n check E2E_TIER=full does not print the full tier:\n%s", out)
	}
}

// TestMakeCheckShardedPassesGateTier checks that make check hands the gate tier
// to the shard runner, so every shard's make e2e runs the gate tier rather than
// the E2E_TIER ?= full default.
func TestMakeCheckShardedPassesGateTier(t *testing.T) {
	out := makeDryRun(t, nil, "check", "E2E_SHARD_JOBS=3")
	shards, err := parseTable(tableText)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	for _, s := range shards {
		start := strings.Index(out, "e2e-shards: end "+s.name+" ")
		if start < 0 {
			t.Errorf("make -n check E2E_SHARD_JOBS=3 printed no block for shard %s:\n%s", s.name, out)
			continue
		}
		block := out[start:]
		if next := strings.Index(block[1:], "\ne2e-shards: end "); next >= 0 {
			block = block[:1+next]
		}
		if !strings.Contains(block, "tier='gate'") {
			t.Errorf("shard %s does not run the gate tier:\n%s", s.name, block)
		}
	}
}

func TestMakeE2EDefaultsToFullTier(t *testing.T) {
	ciEnv := map[string]string{
		"E2E_PKGS": "./test/e2e/relayreg",
		"E2E_RUN":  "^(TestREQBrokerConfig076_NoKeyInOutput)$",
	}
	for _, args := range [][]string{
		{"-n", "e2e"},
		{"-n", "e2e", "JOBS=4"},
	} {
		out, code := runMake(t, moduleRoot(t), ciEnv, args...)
		if code != 0 {
			t.Fatalf("make %v exited %d:\n%s", args, code, out)
		}
		if !strings.Contains(out, "tier='full'") {
			t.Errorf("make %v does not print the full tier:\n%s", args, out)
		}
	}
}

func TestMakeRejectsUnknownTier(t *testing.T) {
	for _, c := range []struct {
		target string
		guard  string
	}{
		{"e2e", "e2e: E2E_TIER must be full or gate"},
		{"check", "check: E2E_TIER must be full or gate"},
	} {
		out, code := runMake(t, moduleRoot(t), nil, c.target, "E2E_TIER=x")
		if code != 2 {
			t.Errorf("make %s E2E_TIER=x exited %d, want 2:\n%s", c.target, code, out)
			continue
		}
		if !strings.Contains(out, c.guard) {
			t.Errorf("make %s E2E_TIER=x exited 2 without the %q guard message:\n%s", c.target, c.guard, out)
		}
		if strings.Contains(out, "go test") {
			t.Errorf("make %s E2E_TIER=x exited 2 after starting a go test run:\n%s", c.target, out)
		}
		if c.target == "check" && strings.Contains(out, "--no-print-directory lint") {
			t.Errorf("make check E2E_TIER=x exited 2 after starting the lint gate:\n%s", out)
		}
	}
}

// e2eModulePath is the import path prefix of the packages the shard table
// names, used to resolve a table spelling such as ./test/e2e without the go
// tool.
const e2eModulePath = "github.com/wangzw/peers"

func mustParseDurations(t *testing.T, text string) durationRecord {
	t.Helper()
	rec, err := parseDurations(text)
	if err != nil {
		t.Fatalf("parseDurations: %v", err)
	}
	return rec
}

func TestParseDurations(t *testing.T) {
	rec := mustParseDurations(t, `
# a comment

p TestA 1.5
p TestB 2.50
fixed a 3.25
serial p TestB
`)
	if got := rec.tests[testKey{pkg: "p", test: "TestA"}]; got != 1.5 {
		t.Errorf("TestA = %v, want 1.5", got)
	}
	if got := rec.tests[testKey{pkg: "p", test: "TestB"}]; got != 2.5 {
		t.Errorf("TestB = %v, want 2.5", got)
	}
	if got := rec.fixed["a"]; got != 3.25 {
		t.Errorf("fixed a = %v, want 3.25", got)
	}
	if !rec.serial[testKey{pkg: "p", test: "TestB"}] {
		t.Error("TestB is not marked serial")
	}
}

func TestParseDurationsRejectsBadLines(t *testing.T) {
	for name, text := range map[string]string{
		"two fields":          "p TestA",
		"four fields":         "p TestA 1.0 extra",
		"not a number":        "p TestA soon",
		"negative duration":   "p TestA -1",
		"NaN duration":        "p TestA NaN",
		"infinite duration":   "p TestA Inf",
		"duplicate test":      "p TestA 1\np TestA 2",
		"duplicate fixed":     "fixed a 1\nfixed a 2",
		"negative fixed":      "fixed a -2",
		"serial listed twice": "p TestA 1\nserial p TestA\nserial p TestA",
		"serial without test": "serial p TestA",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseDurations(text); err == nil {
				t.Fatalf("parseDurations accepted %q", text)
			}
		})
	}
}

// recordedTests returns testsOf backed by the record itself, so a test over
// the embedded table needs no go tool.
func recordedTests(rec durationRecord) func(string) ([]string, error) {
	return func(pkg string) ([]string, error) {
		var ts []string
		for k := range rec.tests {
			if k.pkg == pkg {
				ts = append(ts, k.test)
			}
		}
		sort.Strings(ts)
		return ts, nil
	}
}

// resolveSpellings replaces a table package spelling with the import path the
// go tool reports for it. Every spelling in the table names one directory.
func resolveSpellings(patterns ...string) ([]string, error) {
	ps := make([]string, len(patterns))
	for i, p := range patterns {
		ps[i] = e2eModulePath + strings.TrimPrefix(p, ".")
	}
	return ps, nil
}

// recordedFullTier resolves the embedded full-tier list against the record's
// packages.
func recordedFullTier(t *testing.T, rec durationRecord) map[testKey]bool {
	t.Helper()
	entries, err := parseFullTier(fullTierText)
	if err != nil {
		t.Fatalf("parseFullTier: %v", err)
	}
	testsByPkg := map[string][]string{}
	for k := range rec.tests {
		testsByPkg[k.pkg] = append(testsByPkg[k.pkg], k.test)
	}
	keys, err := fullTierKeys(entries, testsByPkg, resolveSpellings)
	if err != nil {
		t.Fatalf("fullTierKeys: %v", err)
	}
	return keys
}

// resolveTableShards parses a table and replaces its package spellings with
// import paths.
func resolveTableShards(t *testing.T, text string) []shard {
	t.Helper()
	shards, err := parseTable(text)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	out := make([]shard, len(shards))
	for i, s := range shards {
		ps, err := resolveSpellings(s.packages...)
		if err != nil {
			t.Fatalf("resolve %s: %v", s.name, err)
		}
		out[i] = shard{name: s.name, packages: ps, tests: s.tests}
	}
	return out
}

func TestBalanceSmallTable(t *testing.T) {
	rec := mustParseDurations(t, `
p TestA 4
p TestB 8
p TestSerial 10
q TestC 6
fixed a 1
fixed b 2
serial p TestSerial
`)
	shards := []shard{
		{name: "a", packages: []string{"p"}, tests: []string{"TestA", "TestSerial"}},
		{name: "b", packages: []string{"p", "q"}, tests: []string{"TestB"}},
	}
	times, err := balance(shards, rec, recordedTests(rec), nil, 4)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	// a has one parallel test, so its effective parallelism is 1: fixed 1 +
	// TestA 4 + TestSerial 10 in full.
	// b has two parallel tests, so its effective parallelism is 2: fixed 2 +
	// TestB 8/2 + TestC 6/2 (a whole package).
	want := map[string]shardTime{
		"a": {name: "a", gate: 15, full: 15},
		"b": {name: "b", gate: 9, full: 9},
	}
	if len(times) != len(want) {
		t.Fatalf("shard times = %+v, want %d entries", times, len(want))
	}
	for _, got := range times {
		if got != want[got.name] {
			t.Errorf("%s = %+v, want %+v", got.name, got, want[got.name])
		}
	}
	name, slowest, mean := summarize(times, true)
	if name != "a" || slowest != 15 || mean != 12 {
		t.Errorf("summarize = %q %v %v, want a 15 12", name, slowest, mean)
	}
	if got, want := slowest/mean, 1.25; got != want {
		t.Errorf("ratio = %v, want %v", got, want)
	}

	// A full-tier serial test leaves the gate column but stays in the full one.
	// Its removal leaves one parallel test in a, so the effective parallelism
	// is still 1.
	fullTier := map[testKey]bool{{pkg: "p", test: "TestSerial"}: true}
	times, err = balance(shards, rec, recordedTests(rec), fullTier, 4)
	if err != nil {
		t.Fatalf("balance with a full-tier test: %v", err)
	}
	if got := times[0]; got.gate != 5 || got.full != 15 {
		t.Errorf("shard a with TestSerial full-tier = %+v, want gate 5 and full 15", got)
	}
}

func TestBalanceRejectsMissingDuration(t *testing.T) {
	rec := mustParseDurations(t, "p TestA 1\nfixed a 1\n")
	shards := []shard{{name: "a", packages: []string{"p"}}}
	_, err := balance(shards, rec, func(string) ([]string, error) {
		return []string{"TestA", "TestNew"}, nil
	}, nil, 4)
	if err == nil || !strings.Contains(err.Error(), "TestNew has no measured duration") {
		t.Fatalf("balance error = %v, want a missing duration for TestNew", err)
	}
}

// TestBalanceOriginMainTableFails is the rebalance's failing evidence: the
// table at origin/main, scored against the measured record, leaves the slowest
// shard over 1.25 times the mean. The record is refreshed and this fixture
// updated whenever the table's tests change.
func TestBalanceOriginMainTableFails(t *testing.T) {
	data, err := os.ReadFile("testdata/e2e-shards-before-490.txt")
	if err != nil {
		t.Fatalf("reading the origin/main table: %v", err)
	}
	rec := mustParseDurations(t, durationsText)
	times, err := balance(resolveTableShards(t, string(data)), rec, recordedTests(rec), recordedFullTier(t, rec), balanceParallel)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	name, slowest, mean := summarize(times, false)
	t.Logf("the origin/main table's slowest shard %s is %.1fs against a mean of %.1fs (ratio %.2f)", name, slowest, mean, slowest/mean)
	if slowest <= balanceRatio*mean {
		t.Errorf("the origin/main table's slowest shard %s is %.1fs against a mean of %.1fs (ratio %.2f); the balance test would not catch the imbalance it exists to catch",
			name, slowest, mean, slowest/mean)
	}
}

// TestBalanceTablePasses checks the reassigned table against the record: the
// slowest shard's full-tier time stays within balanceRatio times the mean, and
// every shard stays inside the CI budget. The ratio is on the full tier because
// the CI shards run every test; make check runs the gate tier and the record
// reports it too.
func TestBalanceTablePasses(t *testing.T) {
	rec := mustParseDurations(t, durationsText)
	times, err := balance(resolveTableShards(t, tableText), rec, recordedTests(rec), recordedFullTier(t, rec), balanceParallel)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	name, slowest, mean := summarize(times, false)
	t.Logf("the table's slowest full-tier shard %s is %.1fs against a mean of %.1fs (ratio %.2f)", name, slowest, mean, slowest/mean)
	if slowest > balanceRatio*mean {
		var b strings.Builder
		for _, s := range times {
			fmt.Fprintf(&b, "\n  %s gate %.1fs full %.1fs", s.name, s.gate, s.full)
		}
		t.Errorf("slowest shard %s takes %.1fs, over %.2f times the mean %.1fs:%s", name, slowest, balanceRatio, mean, b.String())
	}
	if slowest > balanceBudget {
		t.Errorf("shard %s takes %.1fs with the full tier, over the %.0fs budget", name, slowest, balanceBudget)
	}
}

// TestCheckRejectsAnAssignedTestWithoutADuration builds the check with a
// duration record that drops one assigned test's duration and its serial mark,
// and runs -check against the tree. The check must fail and name the test, so a
// test added to the table without a measurement cannot leave the record behind
// until the next -balance. The overlay keeps the tree's record untouched.
func TestCheckRejectsAnAssignedTestWithoutADuration(t *testing.T) {
	root := moduleRoot(t)
	const (
		pkg  = "github.com/wangzw/peers/test/e2e/ctl"
		name = "TestCtlConnClosed"
	)
	source, err := os.ReadFile(filepath.Join(root, "scripts/e2e-shards/e2e-durations.txt"))
	if err != nil {
		t.Fatalf("reading the duration record: %v", err)
	}
	kept := make([]string, 0, len(source))
	for _, line := range strings.Split(string(source), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 3 && ((fields[0] == pkg && fields[1] == name) ||
			(fields[0] == "serial" && fields[1] == pkg && fields[2] == name)) {
			continue
		}
		kept = append(kept, line)
	}
	dir := t.TempDir()
	durations := filepath.Join(dir, "e2e-durations.txt")
	if err := os.WriteFile(durations, []byte(strings.Join(kept, "\n")), 0o644); err != nil {
		t.Fatalf("writing the altered record: %v", err)
	}
	overlayJSON, err := json.Marshal(map[string]map[string]string{
		"Replace": {filepath.Join(root, "scripts/e2e-shards/e2e-durations.txt"): durations},
	})
	if err != nil {
		t.Fatalf("encoding the overlay: %v", err)
	}
	overlay := filepath.Join(dir, "overlay.json")
	if err := os.WriteFile(overlay, overlayJSON, 0o644); err != nil {
		t.Fatalf("writing the overlay: %v", err)
	}
	bin := filepath.Join(dir, "e2e-shards")
	build := exec.Command("go", "build", "-overlay", overlay, "-o", bin, "./scripts/e2e-shards")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the check with the altered record: %v\n%s", err, out)
	}
	check := exec.Command(bin, "-check")
	check.Dir = root
	out, err := check.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) {
		if err == nil {
			t.Fatalf("-check exited 0 with no duration for %s %s:\n%s", pkg, name, out)
		}
		t.Fatalf("running -check: %v", err)
	}
	if want := pkg + " " + name + " has no measured duration"; !strings.Contains(string(out), want) {
		t.Errorf("-check exited %d without %q:\n%s", ee.ExitCode(), want, out)
	}
}

// TestCheckEnumeratesLinuxTestsUnderDarwinGOOS runs -check with GOOS=darwin in
// its environment and expects it to pass. The end-to-end tests run only on
// Linux, and the table names tests whose files carry a linux build constraint,
// so a check that enumerated with the host's GOOS failed on macOS before it
// could verify anything else. The check must list the Linux test set whatever
// GOOS it inherits.
func TestCheckEnumeratesLinuxTestsUnderDarwinGOOS(t *testing.T) {
	root := moduleRoot(t)
	dir := t.TempDir()
	bin := filepath.Join(dir, "e2e-shards")
	build := exec.Command("go", "build", "-o", bin, "./scripts/e2e-shards")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the check: %v\n%s", err, out)
	}
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GOOS=") {
			continue
		}
		env = append(env, kv)
	}
	cmd := exec.Command(bin, "-check")
	cmd.Dir = root
	cmd.Env = append(env, "GOOS=darwin")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("-check exited %v with GOOS=darwin in its environment:\n%s", err, out)
	}
	if !strings.Contains(string(out), "e2e-shards: ok:") {
		t.Errorf("-check with GOOS=darwin printed no ok line:\n%s", out)
	}
}
