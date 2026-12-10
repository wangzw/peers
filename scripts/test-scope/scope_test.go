package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeLister resolves scope names from fixed tables, so the reader's checks run
// without the go tool.
type fakeLister struct {
	unitPkgs []string
	unit     map[string]unitTestNames
	hooks    hookSet
	e2ePkgs  []string
	e2e      map[string][]string
}

func (f fakeLister) unitPackages() ([]string, error) { return f.unitPkgs, nil }
func (f fakeLister) unitTests(pkg string) (unitTestNames, error) {
	return f.unit[pkg], nil
}
func (f fakeLister) hookTests() (hookSet, error)           { return f.hooks, nil }
func (f fakeLister) e2ePackages() ([]string, error)        { return f.e2ePkgs, nil }
func (f fakeLister) e2eTests(pkg string) ([]string, error) { return f.e2e[pkg], nil }

// newFakeLister builds a lister for two unit packages and one e2e package.
func newFakeLister() fakeLister {
	return fakeLister{
		unitPkgs: []string{"./a", "./b"},
		unit: map[string]unitTestNames{
			"./a": {plain: map[string]bool{"TestA": true, "TestB": true}, tagged: map[string]bool{}},
			"./b": {plain: map[string]bool{"TestC": true}, tagged: map[string]bool{"TestHook": true}},
		},
		hooks: hookSet{
			packages: []string{"./b"},
			names:    []string{"TestHook"},
		},
		e2ePkgs: []string{"./test/e2e", "./test/e2e/system"},
		e2e: map[string][]string{
			"./test/e2e":        {"TestTop", "TestTopFull"},
			"./test/e2e/system": {"TestSystem"},
		},
	}
}

func writeScope(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scope.txt")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write scope: %v", err)
	}
	return path
}

func checkFake(t *testing.T, l lister, content string) (*checkedScope, []string) {
	t.Helper()
	return checkScope("scope.txt", []byte(content), l)
}

func TestParseCommentsAndTrailingComments(t *testing.T) {
	cs, errs := checkFake(t, newFakeLister(), `# a header comment
  # an indented comment

unit ./a TestA   # why A
e2e ./test/e2e TestTop # why top
`)
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if got := strings.Join(cs.unitNamed["./a"], " "); got != "TestA" {
		t.Errorf("unit ./a names = %q, want TestA", got)
	}
	if got := strings.Join(cs.e2eNamed["./test/e2e"], " "); got != "TestTop" {
		t.Errorf("e2e names = %q, want TestTop", got)
	}
}

func TestUnionOfRepeatedPackages(t *testing.T) {
	cs, errs := checkFake(t, newFakeLister(), `unit ./a TestA
unit ./a TestB
`)
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if got := strings.Join(cs.unitNamed["./a"], " "); got != "TestA TestB" {
		t.Errorf("names = %q, want TestA TestB", got)
	}
}

func TestWholePackageAbsorbsNamedEntries(t *testing.T) {
	cs, errs := checkFake(t, newFakeLister(), `unit ./a TestA
unit ./a
`)
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if len(cs.unitWhole) != 1 || cs.unitWhole[0] != "./a" {
		t.Errorf("unitWhole = %v, want [./a]", cs.unitWhole)
	}
	if _, ok := cs.unitNamed["./a"]; ok {
		t.Errorf("unitNamed[./a] = %v, want absorbed", cs.unitNamed["./a"])
	}
}

func TestUnitAll(t *testing.T) {
	cs, errs := checkFake(t, newFakeLister(), "unit ./...\n")
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if !cs.unitAll {
		t.Error("unitAll is false")
	}
	if got := strings.Join(cs.testenvPkgs, " "); got != "./b" {
		t.Errorf("testenvPkgs = %q, want the hook package ./b", got)
	}
	if got := strings.Join(cs.testenvNames, " "); got != "TestHook" {
		t.Errorf("testenvNames = %q, want TestHook", got)
	}
}

func TestTaggedOnlyNameRunsInTestenvRound(t *testing.T) {
	cs, errs := checkFake(t, newFakeLister(), "unit ./b TestHook\n")
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if got := cs.unitNamed["./b"]; len(got) != 0 {
		t.Errorf("unitNamed[./b] = %v, want empty (the name needs peers_testenv)", got)
	}
	if got := strings.Join(cs.testenvNamed["./b"], " "); got != "TestHook" {
		t.Errorf("testenvNamed[./b] = %q, want TestHook", got)
	}
	if got := strings.Join(cs.testenvPkgs, " "); got != "./b" {
		t.Errorf("testenvPkgs = %q, want ./b", got)
	}
}

// TestCheckRejectsEachError checks every I1 error exits 2 through the command
// and names the file and line.
func TestCheckRejectsEachError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
		want    string
	}{
		{"unknown keyword", "run ./a\n", "scope.txt:1: unknown keyword"},
		{"ellipsis package", "unit ./.../x\n", `package "./.../x" may not use ...; only "unit ./..." is allowed`},
		{"unit all with names", "unit ./... TestA\n", "unit ./... takes no test names"},
		{"path without dot slash", "unit internal/a\n", "scope.txt:1: package \"internal/a\" must start with ./"},
		{"unknown unit package", "unit ./missing\n", "scope.txt:1: package ./missing is not a package of the unit round"},
		{"unknown unit name", "unit ./a TestMissing\n", "scope.txt:1: test TestMissing is not a top-level test of ./a"},
		{"malformed name", "unit ./a testlower\n", "scope.txt:1: malformed test name"},
		{"unknown e2e package", "e2e ./test/missing\n", "scope.txt:1: package ./test/missing is not a package of the e2e round"},
		{"unknown e2e name", "e2e ./test/e2e TestMissing\n", "scope.txt:1: test TestMissing is not a top-level test of ./test/e2e"},
		{"empty file", "# only a comment\n\n", "scope.txt:1: empty scope file"},
		{"full", "full\n", "scope.txt:1: full scope"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeScope(t, tc.content)
			var stderr bytes.Buffer
			code := run([]string{"-check", path}, &bytes.Buffer{}, &stderr, newFakeLister())
			if code != 2 {
				t.Fatalf("run -check exit = %d, want 2; stderr:\n%s", code, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("stderr does not contain %q:\n%s", tc.want, stderr.String())
			}
		})
	}
}

// TestCheckReportsAllErrorsTogether checks two bad lines both reach the output.
func TestCheckReportsAllErrorsTogether(t *testing.T) {
	_, errs := checkFake(t, newFakeLister(), "unit ./missing1\nunit ./missing2\n")
	if len(errs) != 2 {
		t.Fatalf("errors = %d, want 2: %v", len(errs), errs)
	}
}

func TestCheckAcceptsCleanScope(t *testing.T) {
	path := writeScope(t, "unit ./a TestA\ne2e ./test/e2e TestTop\n")
	var stderr bytes.Buffer
	if code := run([]string{"-check", path}, &bytes.Buffer{}, &stderr, newFakeLister()); code != 0 {
		t.Fatalf("run -check exit = %d, want 0; stderr:\n%s", code, stderr.String())
	}
}

// TestRealListerReadsNamesWithoutCompiling reads a testdata module whose package
// does not type-check. go list still lists the test files and go/parser still
// reads the declarations, so the names are available without a build.
func TestRealListerReadsNamesWithoutCompiling(t *testing.T) {
	l := realLister{Dir: filepath.Join("testdata", "mod")}
	got, err := l.unitTests("./foo")
	if err != nil {
		t.Fatalf("unitTests: %v", err)
	}
	for _, name := range []string{"TestGood", "TestBroken"} {
		if !got.plain[name] {
			t.Errorf("plain names = %v, missing %s", sortedKeys(got.plain), name)
		}
	}
	if got.plain["TestMain"] {
		t.Errorf("plain names = %v, TestMain is not a test", sortedKeys(got.plain))
	}
}

// TestRealListerAssignsTaggedOnlyName checks that a test declared only under
// peers_testenv lands in the tagged set, not the plain one.
func TestRealListerAssignsTaggedOnlyName(t *testing.T) {
	l := realLister{Dir: filepath.Join("testdata", "mod")}
	got, err := l.unitTests("./foo")
	if err != nil {
		t.Fatalf("unitTests: %v", err)
	}
	if !got.tagged["TestTaggedHook"] {
		t.Errorf("tagged names = %v, missing TestTaggedHook", sortedKeys(got.tagged))
	}
	if got.plain["TestTaggedHook"] {
		t.Error("TestTaggedHook is in the plain set; it needs peers_testenv")
	}
}

// TestRealListerReadsE2ENamesWithoutRunningTestMain checks that e2e names are
// read from the files go list reports without building and running the test
// binary, whose TestMain writes a marker.
func TestRealListerReadsE2ENamesWithoutRunningTestMain(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "testmain-ran")
	t.Setenv("SCOPE_TEST_MAIN_MARKER", marker)
	l := realLister{Dir: filepath.Join("testdata", "mod")}
	names, err := l.e2eTests("./bar")
	if err != nil {
		t.Fatalf("e2eTests: %v", err)
	}
	found := false
	for _, name := range names {
		if name == "TestBar" {
			found = true
		}
		if name == "TestMain" {
			t.Errorf("e2eTests = %v, TestMain is not a test", names)
		}
	}
	if !found {
		t.Errorf("e2eTests = %v, missing TestBar", names)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Error("e2eTests ran the package's TestMain; it must read names without running a test binary")
	}
}

// TestWholeE2EPackageKeepsNamedEntries checks that a named e2e test of a
// package that also has a whole-package entry stays selected, so the whole
// invocation's -skip can leave a full-tier name out and still expect it.
func TestWholeE2EPackageKeepsNamedEntries(t *testing.T) {
	cs, errs := checkFake(t, newFakeLister(), "e2e ./test/e2e\ne2e ./test/e2e TestTopFull\n")
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if len(cs.e2eWhole) != 1 || cs.e2eWhole[0] != "./test/e2e" {
		t.Errorf("e2eWhole = %v, want [./test/e2e]", cs.e2eWhole)
	}
	if got := strings.Join(cs.e2eNamed["./test/e2e"], " "); got != "TestTopFull" {
		t.Errorf("e2eNamed[./test/e2e] = %q, want TestTopFull kept", got)
	}
}
