package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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

// moduleRoot walks up from the test's working directory to the directory that
// holds go.mod.
func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("get current directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod above %s", dir)
		}
		dir = parent
	}
}

// makeEnv returns the test process's environment with extraEnv added in place
// of any value already set, and the make variables a nested make cannot use
// dropped.
func makeEnv(extraEnv []string) []string {
	overridden := map[string]bool{}
	for _, kv := range extraEnv {
		name, _, _ := strings.Cut(kv, "=")
		overridden[name] = true
	}
	env := make([]string, 0, len(os.Environ())+len(extraEnv))
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		switch {
		case name == "MAKEFLAGS", name == "MFLAGS", name == "MAKELEVEL":
			continue
		case overridden[name]:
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
	cmd.Env = makeEnv(extraEnv)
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
	cmd.Env = makeEnv(extraEnv)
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
	env := []string{"E2E_PKGS=./test/e2e/system ./test/e2e/ctl", "E2E_RUN=^TestUsage$"}
	out := makeDryRun(t, env, "e2e", "JOBS=4")
	if !strings.Contains(out, `runarg="-run '^TestUsage$'"`) {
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
// holds the 75 names the necessity report selects, and the -skip regex that
// -print skip prints matches each of them and no test the shard table names
// outside the list.
func TestEmbeddedFullTierList(t *testing.T) {
	entries, err := parseFullTier(fullTierText)
	if err != nil {
		t.Fatalf("parseFullTier: %v", err)
	}
	if len(entries) != 75 {
		t.Fatalf("full-tier list has %d entries, want 75", len(entries))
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

// makeDropEnv removes variables that would change a dry run, so each test sees
// the defaults and the values it passes.
var makeDropEnv = map[string]bool{
	"MAKEFLAGS": true,
	"MAKELEVEL": true,
	"E2E_TIER":  true,
	"COVER_DIR": true,
	"E2E_PKGS":  true,
	"E2E_RUN":   true,
}

// runMake runs make in dir and returns its combined output and exit code. A
// non-zero exit is returned as a code, not a test failure, so a test can assert
// the guard's exit 2.
func runMake(t *testing.T, dir string, extra map[string]string, args ...string) (string, int) {
	t.Helper()
	var env []string
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); makeDropEnv[k] {
			continue
		}
		env = append(env, kv)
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
