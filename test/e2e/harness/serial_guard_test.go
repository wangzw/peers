package harness

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// TestTopLevelE2ETestsRunInParallel requires every top-level test of test/e2e
// to call t.Parallel, unless serialGuardExpected records why it stays serial.
func TestTopLevelE2ETestsRunInParallel(t *testing.T) {
	root, err := repositoryRoot()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "test", "e2e")
	parallel, serial, err := topLevelTestParallelism(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(parallel)+len(serial) < 100 {
		t.Fatalf("found %d top-level tests in %s, want at least 100; the walk is not seeing test/e2e", len(parallel)+len(serial), dir)
	}

	problems := serialGuardProblems(parallel, serial, serialGuardExpected)
	for _, problem := range problems {
		t.Error(problem)
	}
	if len(problems) > 0 {
		t.Errorf("%d top-level test parallelism problems; every top-level test of test/e2e runs in parallel unless serialGuardExpected records why it stays serial", len(problems))
	}
	t.Logf("checked %d top-level tests: %d parallel, %d serial", len(parallel)+len(serial), len(parallel), len(serial))
}

// serialGuardProblems returns one message per problem with the record of serial
// tests: a serial test with no record, a record whose test calls t.Parallel, a
// record whose test does not exist, and a record with an empty reason.
func serialGuardProblems(parallel, serial []string, expected map[string]string) []string {
	declared := make(map[string]string, len(parallel)+len(serial))
	for _, name := range parallel {
		declared[name] = "parallel"
	}
	for _, name := range serial {
		declared[name] = "serial"
	}

	var problems []string
	serialNames := append([]string(nil), serial...)
	sort.Strings(serialNames)
	for _, name := range serialNames {
		if _, ok := expected[name]; !ok {
			problems = append(problems, fmt.Sprintf("%s calls no t.Parallel; add t.Parallel() as its first statement, or record it in serialGuardExpected with the reason it stays serial", name))
		}
	}

	expectedNames := make([]string, 0, len(expected))
	for name := range expected {
		expectedNames = append(expectedNames, name)
	}
	sort.Strings(expectedNames)
	for _, name := range expectedNames {
		if strings.TrimSpace(expected[name]) == "" {
			problems = append(problems, fmt.Sprintf("serialGuardExpected records %s with an empty reason", name))
		}
		switch declared[name] {
		case "parallel":
			problems = append(problems, fmt.Sprintf("serialGuardExpected records %s, but it calls t.Parallel; remove the entry", name))
		case "serial":
		case "":
			problems = append(problems, fmt.Sprintf("serialGuardExpected records %s, but no top-level test of that name exists; remove the entry", name))
		}
	}
	return problems
}

// serialGuardProblemMentions reports whether some problem contains every part.
func serialGuardProblemMentions(problems []string, parts ...string) bool {
	for _, problem := range problems {
		matches := true
		for _, part := range parts {
			if !strings.Contains(problem, part) {
				matches = false
				break
			}
		}
		if matches {
			return true
		}
	}
	return false
}

// TestSerialGuardProblemsReportsUnrecordedSerial checks that a serial test
// missing from the table is reported.
func TestSerialGuardProblemsReportsUnrecordedSerial(t *testing.T) {
	problems := serialGuardProblems(nil, []string{"TestSerialFixture"}, nil)
	if !serialGuardProblemMentions(problems, "TestSerialFixture", "calls no t.Parallel") {
		t.Fatalf("no problem names the unrecorded serial test: %v", problems)
	}
}

// TestSerialGuardProblemsRejectsAParallelEntry checks that an entry for a test
// that calls t.Parallel is reported.
func TestSerialGuardProblemsRejectsAParallelEntry(t *testing.T) {
	problems := serialGuardProblems([]string{"TestParallelFixture"}, nil, map[string]string{"TestParallelFixture": "a reason"})
	if !serialGuardProblemMentions(problems, "TestParallelFixture", "calls t.Parallel", "remove the entry") {
		t.Fatalf("no problem names the parallel entry: %v", problems)
	}
}

// TestSerialGuardProblemsRejectsAStaleEntry checks that an entry naming no
// top-level test is reported.
func TestSerialGuardProblemsRejectsAStaleEntry(t *testing.T) {
	problems := serialGuardProblems(nil, nil, map[string]string{"TestMissingFixture": "a reason"})
	if !serialGuardProblemMentions(problems, "TestMissingFixture", "no top-level test of that name exists") {
		t.Fatalf("no problem names the stale entry: %v", problems)
	}
}

// TestSerialGuardProblemsRejectsAnEmptyReason checks that a recorded test with
// an empty reason is reported.
func TestSerialGuardProblemsRejectsAnEmptyReason(t *testing.T) {
	problems := serialGuardProblems(nil, []string{"TestSerialFixture"}, map[string]string{"TestSerialFixture": "  "})
	if !serialGuardProblemMentions(problems, "TestSerialFixture", "empty reason") {
		t.Fatalf("no problem reports the empty reason: %v", problems)
	}
}

// TestSerialGuardProblemsAcceptsARecordedSerialTest checks that a serial test
// with a reason has no problem.
func TestSerialGuardProblemsAcceptsARecordedSerialTest(t *testing.T) {
	problems := serialGuardProblems(nil, []string{"TestSerialFixture"}, map[string]string{"TestSerialFixture": "a reason"})
	if len(problems) != 0 {
		t.Fatalf("problems = %v, want none", problems)
	}
}

// serialGuardExpected records every top-level test of test/e2e that stays
// serial, with the reason it cannot run beside the package's other tests.
var serialGuardExpected = map[string]string{
	"TestLinkGraceRedial": "its assertions measure redial waits to a 10 ms and a 100 ms tolerance, which load from other tests perturbs",
}

// topLevelTestParallelism returns the names of the top-level tests in dir that
// call t.Parallel and those that do not.
func topLevelTestParallelism(dir string) (parallel, serial []string, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, entry.Name()), nil, 0)
		if err != nil {
			return nil, nil, err
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			param, ok := topLevelTestFunc(fn)
			if !ok {
				continue
			}
			if topLevelCallsParallel(fn.Body, param) {
				parallel = append(parallel, fn.Name.Name)
			} else {
				serial = append(serial, fn.Name.Name)
			}
		}
	}
	return parallel, serial, nil
}

// topLevelTestFunc reports whether fn is a top-level test and returns its
// *testing.T parameter name.
func topLevelTestFunc(fn *ast.FuncDecl) (string, bool) {
	if fn.Recv != nil || fn.Body == nil || fn.Name.Name == "TestMain" {
		return "", false
	}
	rest, ok := strings.CutPrefix(fn.Name.Name, "Test")
	if !ok || rest == "" {
		return "", false
	}
	if first, _ := utf8.DecodeRuneInString(rest); unicode.IsLower(first) {
		return "", false
	}
	if fn.Type.Params == nil || len(fn.Type.Params.List) != 1 {
		return "", false
	}
	field := fn.Type.Params.List[0]
	if len(field.Names) != 1 {
		return "", false
	}
	star, ok := field.Type.(*ast.StarExpr)
	if !ok {
		return "", false
	}
	selector, ok := star.X.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "T" {
		return "", false
	}
	pkg, ok := selector.X.(*ast.Ident)
	if !ok || pkg.Name != "testing" {
		return "", false
	}
	if fn.Type.Results != nil && len(fn.Type.Results.List) != 0 {
		return "", false
	}
	return field.Names[0].Name, true
}

// topLevelCallsParallel reports whether body has a top-level call of the
// testing.T method Parallel on the test's own receiver.
func topLevelCallsParallel(body *ast.BlockStmt, param string) bool {
	for _, stmt := range body.List {
		expr, ok := stmt.(*ast.ExprStmt)
		if !ok {
			continue
		}
		call, ok := expr.X.(*ast.CallExpr)
		if !ok || len(call.Args) != 0 {
			continue
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "Parallel" {
			continue
		}
		if receiver, ok := selector.X.(*ast.Ident); ok && receiver.Name == param {
			return true
		}
	}
	return false
}
