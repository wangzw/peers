package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func goFindings(t *testing.T, src string) []finding {
	t.Helper()
	got, err := analyzeGo("case_test.go", []byte(src))
	if err != nil {
		t.Fatalf("analyzeGo: %v", err)
	}
	return got
}

func shellFindings(src string) []finding {
	return analyzeShell("case.sh", []byte(src))
}

// TestGoHostWritesUnderTmpAreFlagged checks every watched call with a literal
// path.
func TestGoHostWritesUnderTmpAreFlagged(t *testing.T) {
	calls := []string{
		`os.MkdirTemp("/tmp", "x-")`,
		`os.CreateTemp("/tmp", "x-")`,
		`os.WriteFile("/tmp/x", data, 0o600)`,
		`os.Mkdir("/tmp/x", 0o700)`,
		`os.MkdirAll("/tmp/x/y", 0o700)`,
		`os.OpenFile("/tmp/x", os.O_CREATE, 0o600)`,
		`ioutil.TempDir("/tmp", "x-")`,
		`ioutil.TempFile("/tmp", "x-")`,
		`os.MkdirAll("/var/tmp/x", 0o700)`,
	}
	for _, call := range calls {
		src := "package p\n\nfunc f() { " + call + " }\n"
		if got := goFindings(t, src); len(got) != 1 {
			t.Errorf("%s produced %v, want one finding", call, got)
		}
	}
}

// TestGoNonTemporaryAndIndirectWritesAreNotFlagged checks calls whose path is
// not temporary or not resolved.
func TestGoNonTemporaryAndIndirectWritesAreNotFlagged(t *testing.T) {
	src := `package p

func f(dir string) {
	os.MkdirTemp("", "x-")
	os.MkdirTemp(dir, "x-")
	os.WriteFile("/etc/x", data, 0o600)
	os.MkdirAll("/tmpdir/x", 0o700)
	const path = "/tmp/x"
	_ = path
	exec.Command("docker", "exec", "c", "cat", "/tmp/x")
	exec.Command("mktemp", "-d", "$R/x")
}
`
	if got := goFindings(t, src); len(got) != 0 {
		t.Fatalf("findings = %v, want none", got)
	}
}

// TestGoConstantPathIsFlagged checks that a path in a package constant is
// resolved.
func TestGoConstantPathIsFlagged(t *testing.T) {
	src := `package p

const stateDir = "/tmp/.state"

func f() { os.MkdirAll(stateDir, 0o700) }
`
	got := goFindings(t, src)
	if len(got) != 1 || got[0].path != "/tmp/.state" {
		t.Fatalf("findings = %v, want one under /tmp/.state", got)
	}
}

// TestGoJoinPathIsFlagged checks that a literal-led filepath.Join or path.Join
// is resolved.
func TestGoJoinPathIsFlagged(t *testing.T) {
	for _, call := range []string{
		`os.MkdirAll(filepath.Join("/tmp", "x"), 0o700)`,
		`os.MkdirAll(path.Join("/tmp", "x"), 0o700)`,
	} {
		src := "package p\n\nfunc f() { " + call + " }\n"
		if got := goFindings(t, src); len(got) != 1 {
			t.Errorf("%s produced %v, want one finding", call, got)
		}
	}
}

// TestGoCreatePathIsFlagged checks that os.Create on a temporary path is a
// write.
func TestGoCreatePathIsFlagged(t *testing.T) {
	src := "package p\n\nfunc f() { os.Create(\"/tmp/x\") }\n"
	if got := goFindings(t, src); len(got) != 1 {
		t.Fatalf("findings = %v, want one", got)
	}
}

// TestGoPackageFieldPathIsFlagged checks that a field a package-level variable
// initializes with a temporary path is followed through a selector.
func TestGoPackageFieldPathIsFlagged(t *testing.T) {
	src := `package p

type store struct{ dir string }

var defaultStore = store{dir: "/tmp/.state"}

func f(s store) { os.MkdirAll(s.dir, 0o700) }
`
	if got := goFindings(t, src); len(got) != 1 {
		t.Fatalf("findings = %v, want one", got)
	}
}

// TestGoConcatenatedPathIsFlagged checks that a literal-led concatenation is
// resolved.
func TestGoConcatenatedPathIsFlagged(t *testing.T) {
	src := "package p\n\nfunc f() { os.MkdirAll(\"/tmp\"+name, 0o700) }\n"
	if got := goFindings(t, src); len(got) != 1 {
		t.Fatalf("findings = %v, want one", got)
	}
}

// TestGoRangeElementPathIsFlagged checks that a loop variable over a list that
// holds a temporary path is followed.
func TestGoRangeElementPathIsFlagged(t *testing.T) {
	src := `package p

func f() {
	for _, root := range []string{os.TempDir(), "/tmp"} {
		if err := os.Mkdir(root, 0o755); err != nil {
			return
		}
	}
}
`
	if got := goFindings(t, src); len(got) != 1 {
		t.Fatalf("findings = %v, want one", got)
	}
}

// TestGoLocalVariablePathIsFlagged checks that a local variable assigned a
// temporary path is followed.
func TestGoLocalVariablePathIsFlagged(t *testing.T) {
	src := `package p

func f() {
	for _, root := range []string{os.TempDir(), "/tmp"} {
		dir := filepath.Join(root, "sub")
		if err := os.Mkdir(dir, 0o755); err != nil {
			return
		}
	}
}
`
	if got := goFindings(t, src); len(got) != 1 {
		t.Fatalf("findings = %v, want one", got)
	}
}

// TestGoReassignedLocalIsNotFlagged checks that a later non-temporary
// assignment clears a local variable's temporary path.
func TestGoReassignedLocalIsNotFlagged(t *testing.T) {
	src := `package p

func f() {
	dir := "/tmp/x"
	dir = os.TempDir()
	os.MkdirAll(dir, 0o700)
}
`
	if got := goFindings(t, src); len(got) != 0 {
		t.Fatalf("findings = %v, want none", got)
	}
}

// TestGoShadowedLocalIsNotFlagged checks that a temporary definition in an
// inner block does not decide a use after that block.
func TestGoShadowedLocalIsNotFlagged(t *testing.T) {
	src := `package p

func f() {
	dir := os.TempDir()
	{
		dir := "/tmp/x"
		os.MkdirAll(dir, 0o700)
	}
	os.MkdirAll(dir, 0o700)
}
`
	got := goFindings(t, src)
	if len(got) != 1 {
		t.Fatalf("findings = %v, want only the use inside the block", got)
	}
}

// TestGoRangeVariableShadowsAnOuterLocal checks that a loop variable decides
// the uses in its body even when an outer variable has the same name.
func TestGoRangeVariableShadowsAnOuterLocal(t *testing.T) {
	src := `package p

func f() {
	dir := t.TempDir()
	for _, dir := range []string{"/tmp/a"} {
		os.MkdirAll(dir, 0o700)
	}
	_ = dir
}
`
	got := goFindings(t, src)
	if len(got) != 1 {
		t.Fatalf("findings = %v, want the loop variable's use", got)
	}
}

// TestGoIfInitScopeDoesNotLeak checks that a variable declared in an if header
// decides only the uses inside the if.
func TestGoIfInitScopeDoesNotLeak(t *testing.T) {
	src := `package p

func f() {
	dir := os.TempDir()
	if dir := "/tmp/x"; dir != "" {
		os.MkdirAll(dir, 0o700)
	}
	os.MkdirAll(dir, 0o700)
}
`
	got := goFindings(t, src)
	if len(got) != 1 {
		t.Fatalf("findings = %v, want only the use inside the if", got)
	}
}

// TestGoSameNameMethodsAreSeparate checks that the locals of two methods that
// share a name do not leak into each other.
func TestGoSameNameMethodsAreSeparate(t *testing.T) {
	src := `package p

type a struct{}
type b struct{}

func (a) setup() {
	dir := "/tmp/x"
	_ = dir
}

func (b) setup() {
	dir := os.TempDir()
	os.MkdirAll(dir, 0o700)
}
`
	if got := goFindings(t, src); len(got) != 0 {
		t.Fatalf("findings = %v, want none", got)
	}
}

// TestGoParameterPathIsFlagged checks that a parameter a caller passes a
// temporary path to is followed.
func TestGoParameterPathIsFlagged(t *testing.T) {
	src := `package p

func create(base string) { os.MkdirTemp(base, "x-") }

func f() { create("/tmp") }
`
	if got := goFindings(t, src); len(got) != 1 {
		t.Fatalf("findings = %v, want one", got)
	}
}

// TestGoMktempExecutionIsFlagged checks that a mktemp execution carrying a
// temporary path is flagged.
func TestGoMktempExecutionIsFlagged(t *testing.T) {
	src := `package p

func f() {
	exec.Command("mktemp", "-d", "/tmp/x")
	exec.CommandContext(ctx, "mktemp", "/var/tmp/x")
}
`
	if got := goFindings(t, src); len(got) != 2 {
		t.Fatalf("findings = %v, want two", got)
	}
}

// TestGoMarkerExemptsALine checks that a trailing marker or a marker on the
// line above exempts its call.
func TestGoMarkerExemptsALine(t *testing.T) {
	trailing := "package p\n\nfunc f() { os.MkdirTemp(\"/tmp\", \"x-\") } //tmp:allow the socket fallback\n"
	if got := goFindings(t, trailing); len(got) != 0 {
		t.Fatalf("trailing marker produced %v, want none", got)
	}
	above := "package p\n\nfunc f() {\n\t//tmp:allow the socket fallback\n\tos.MkdirTemp(\"/tmp\", \"x-\")\n}\n"
	if got := goFindings(t, above); len(got) != 0 {
		t.Fatalf("marker above produced %v, want none", got)
	}
}

// TestGoMarkerWithoutAReasonDoesNotExempt checks that a bare marker neither
// exempts its call nor passes silently.
func TestGoMarkerWithoutAReasonDoesNotExempt(t *testing.T) {
	src := "package p\n\nfunc f() {\n\t//tmp:allow\n\tos.MkdirTemp(\"/tmp\", \"x-\")\n}\n"
	got := goFindings(t, src)
	calls, bare := 0, 0
	for _, f := range got {
		switch f.call {
		case "os.MkdirTemp":
			calls++
		case "marker has no reason":
			bare++
		}
	}
	if calls != 1 || bare != 1 || len(got) != 2 {
		t.Fatalf("findings = %v, want the call and one bare marker", got)
	}
}

// TestGoBareMarkerWithNoCallIsAFinding checks that a bare marker is reported
// even when no call follows it.
func TestGoBareMarkerWithNoCallIsAFinding(t *testing.T) {
	src := "package p\n\nfunc f() {\n\t//tmp:allow\n\t_ = 1\n}\n"
	got := goFindings(t, src)
	if len(got) != 1 || got[0].call != "marker has no reason" {
		t.Fatalf("findings = %v, want one marker with no reason", got)
	}
}

// TestGoMarkerWithoutASeparatorDoesNotExempt checks that a longer word after
// the prefix is not a marker.
func TestGoMarkerWithoutASeparatorDoesNotExempt(t *testing.T) {
	src := "package p\n\nfunc f() { os.MkdirTemp(\"/tmp\", \"x-\") } //tmp:allowance measured separately\n"
	if got := goFindings(t, src); len(got) != 1 {
		t.Fatalf("findings = %v, want the longer word not to exempt", got)
	}
}

// TestGoMarkerInsideAStringLiteralDoesNotExempt checks that a marker inside a
// string literal is not a comment.
func TestGoMarkerInsideAStringLiteralDoesNotExempt(t *testing.T) {
	src := "package p\n\nfunc f() {\n\t_ = \"//tmp:allow inside a string\"\n\tos.MkdirTemp(\"/tmp\", \"x-\")\n}\n"
	if got := goFindings(t, src); len(got) != 1 {
		t.Fatalf("findings = %v, want the string literal not to exempt", got)
	}
}

// TestGoMarkerThatExemptsNothingIsAFinding checks that a marker with a reason
// and no call is reported.
func TestGoMarkerThatExemptsNothingIsAFinding(t *testing.T) {
	src := "package p\n\nfunc f() {\n\t//tmp:allow no call below\n\t_ = 1\n}\n"
	got := goFindings(t, src)
	if len(got) != 1 || got[0].call != "marker exempts nothing" {
		t.Fatalf("findings = %v, want one marker that exempts nothing", got)
	}
}

// TestGoMarkerExemptsOnlyItsOwnLine checks that a trailing marker does not
// exempt the next line.
func TestGoMarkerExemptsOnlyItsOwnLine(t *testing.T) {
	src := `package p

func f() {
	os.MkdirTemp("/tmp", "a-") //tmp:allow exempt
	os.MkdirTemp("/tmp", "b-")
}
`
	got := goFindings(t, src)
	if len(got) != 1 || got[0].path != "/tmp" {
		t.Fatalf("findings = %v, want only the second call", got)
	}
}

// TestGoParseErrorIsReported checks that an unparsable Go file is an error.
func TestGoParseErrorIsReported(t *testing.T) {
	if _, err := analyzeGo("broken_test.go", []byte("package p\n\nfunc f( {\n")); err == nil {
		t.Fatal("analyzeGo accepted unparsable source")
	}
}

// TestShellMktempWithTemporaryPathIsFlagged checks that mktemp with a
// temporary path is flagged.
func TestShellMktempWithTemporaryPathIsFlagged(t *testing.T) {
	for _, line := range []string{
		`mktemp /tmp/peers-XXXXXX`,
		`stage="$(mktemp -d "/tmp/x.XXXXXX")"`,
		`mktemp -d /var/tmp/x.XXXXXX`,
	} {
		if got := shellFindings(line); len(got) != 1 {
			t.Errorf("%q produced %v, want one finding", line, got)
		}
	}
}

// TestShellMktempUnderTmpdirOrRunDirIsNotFlagged checks that mktemp under
// TMPDIR, a run directory or a comment is not flagged.
func TestShellMktempUnderTmpdirOrRunDirIsNotFlagged(t *testing.T) {
	for _, line := range []string{
		`mktemp -d`,
		`tmp="$(mktemp -d "${TMPDIR:-/tmp}/x.XXXXXX")"`,
		`tmp="$(mktemp -d "$R/x.XXXXXX")"`,
		`# mktemp /tmp/x`,
	} {
		if got := shellFindings(line); len(got) != 0 {
			t.Errorf("%q produced %v, want none", line, got)
		}
	}
}

// TestShellMarkerExemptsALine checks that a trailing marker or a marker on the
// line above exempts its command.
func TestShellMarkerExemptsALine(t *testing.T) {
	if got := shellFindings(`stage=$(mktemp /tmp/x) # tmp:allow a root-owned staging file`); len(got) != 0 {
		t.Fatalf("trailing marker produced %v, want none", got)
	}
	above := "# tmp:allow a root-owned staging file\nstage=$(mktemp /tmp/x)\n"
	if got := shellFindings(above); len(got) != 0 {
		t.Fatalf("marker above produced %v, want none", got)
	}
}

// TestShellMarkerWithoutAReasonDoesNotExempt checks that a bare shell marker
// neither exempts its command nor passes silently.
func TestShellMarkerWithoutAReasonDoesNotExempt(t *testing.T) {
	got := shellFindings("# tmp:allow\nstage=$(mktemp /tmp/x)\n")
	calls, bare := 0, 0
	for _, f := range got {
		switch f.call {
		case "mktemp":
			calls++
		case "marker has no reason":
			bare++
		}
	}
	if calls != 1 || bare != 1 || len(got) != 2 {
		t.Fatalf("findings = %v, want the call and one bare marker", got)
	}
}

// TestShellTmpdirFormsAreFlagged checks that --tmpdir and a TMPDIR assignment
// name the temporary root.
func TestShellTmpdirFormsAreFlagged(t *testing.T) {
	for _, line := range []string{
		`mktemp --tmpdir=/tmp x.XXXXXX`,
		`mktemp --tmpdir /tmp x.XXXXXX`,
		`TMPDIR=/tmp mktemp -d`,
	} {
		if got := shellFindings(line); len(got) != 1 {
			t.Errorf("%q produced %v, want one finding", line, got)
		}
	}
}

// TestShellContinuedMktempIsFlagged checks that a command split across lines is
// judged as one.
func TestShellContinuedMktempIsFlagged(t *testing.T) {
	got := shellFindings("stage=$(mktemp -d \\\n  /tmp/x.XXXXXX)\n")
	if len(got) != 1 || got[0].line != 1 {
		t.Fatalf("findings = %v, want one finding on the first line", got)
	}
}

// TestShellCommentEndingInBackslashDoesNotContinue checks that a backslash at
// the end of a comment does not swallow the next command.
func TestShellCommentEndingInBackslashDoesNotContinue(t *testing.T) {
	got := shellFindings("# a comment \\\nmktemp /tmp/x\n")
	if len(got) != 1 {
		t.Fatalf("findings = %v, want the command on the next line", got)
	}
}

// TestShellMarkerInsideAStringDoesNotExempt checks that a marker inside a
// quoted string is not a comment.
func TestShellMarkerInsideAStringDoesNotExempt(t *testing.T) {
	line := `tmp="$(mktemp /tmp/x)"; echo "# tmp:allow once installed"`
	if got := shellFindings(line); len(got) != 1 {
		t.Fatalf("findings = %v, want the quoted marker not to exempt", got)
	}
}

// TestShellBareMarkerWithNoCommandIsAFinding checks that a bare marker is
// reported even when no command follows it.
func TestShellBareMarkerWithNoCommandIsAFinding(t *testing.T) {
	got := shellFindings("# tmp:allow\n")
	if len(got) != 1 || got[0].call != "marker has no reason" {
		t.Fatalf("findings = %v, want one marker with no reason", got)
	}
}

// TestShellMarkerThatExemptsNothingIsAFinding checks that a shell marker with
// a reason and no command is reported.
func TestShellMarkerThatExemptsNothingIsAFinding(t *testing.T) {
	got := shellFindings("# tmp:allow no command below\n")
	if len(got) != 1 || got[0].call != "marker exempts nothing" {
		t.Fatalf("findings = %v, want one marker that exempts nothing", got)
	}
}

// TestScanCoversTestHarnessAndScripts checks which files the scan covers and
// which of its skip rules leave a file alone.
func TestScanCoversTestHarnessAndScripts(t *testing.T) {
	root := t.TempDir()
	write := func(rel, body string) {
		t.Helper()
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("creating %s: %v", rel, err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}
	write("internal/pkg/unit_test.go", "package pkg\nfunc f() { os.MkdirTemp(\"/tmp\", \"x-\") }\n")
	write("internal/pkg/unit.go", "package pkg\nfunc g() { os.MkdirTemp(\"/tmp\", \"x-\") }\n")
	write("test/e2e/harness.go", "package e2e\nfunc h() { os.MkdirTemp(\"/var/tmp\", \"x-\") }\n")
	write("scripts/thing.sh", "mktemp /tmp/x.XXXXXX\n")
	write("Makefile", "x:\n\tmktemp /tmp/x.XXXXXX\n")
	write("docs/x_test.go", "package docs\nfunc f() { os.MkdirTemp(\"/tmp\", \"x-\") }\n")
	write("scripts/install.sh", "mktemp /tmp/x.XXXXXX\n")
	write(".tmp/run/x_test.go", "package run\nfunc f() { os.MkdirTemp(\"/tmp\", \"x-\") }\n")

	got, err := scan(root)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	counts := map[string]int{}
	for _, f := range got {
		counts[f.file]++
	}
	want := map[string]int{
		"internal/pkg/unit_test.go": 1,
		"test/e2e/harness.go":       1,
		"scripts/thing.sh":          1,
		"Makefile":                  1,
	}
	for file, n := range want {
		if counts[file] != n {
			t.Errorf("%s produced %d findings, want %d", file, counts[file], n)
		}
		delete(counts, file)
	}
	for file, n := range counts {
		t.Errorf("%s produced %d findings, want it left alone", file, n)
	}
}

// TestScanResolvesConstantsAcrossPackageFiles checks that a constant declared
// in one file resolves in another file of the same package, not another package.
func TestScanResolvesConstantsAcrossPackageFiles(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"test/e2e/state.go":            "package e2e\n\nconst stateDir = \"/tmp/.state\"\n",
		"test/e2e/state_test.go":       "package e2e\n\nfunc f() { os.MkdirAll(stateDir, 0o700) }\n",
		"test/e2e/other/other_test.go": "package other\n\nfunc g() { os.MkdirAll(stateDir, 0o700) }\n",
	}
	for rel, body := range files {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("creating %s: %v", rel, err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}

	got, err := scan(root)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(got) != 1 || got[0].file != "test/e2e/state_test.go" {
		t.Fatalf("findings = %v, want only the write that resolves the package constant", got)
	}
}

// TestScanSkipsTmp checks that a file under .tmp is left alone while the same
// file outside it is reported.
func TestScanSkipsTmp(t *testing.T) {
	root := t.TempDir()
	const body = "package p\n\nfunc f() { os.MkdirTemp(\"/tmp\", \"x-\") }\n"
	for _, rel := range []string{"pkg/x_test.go", ".tmp/run/x_test.go"} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("creating %s: %v", rel, err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}

	got, err := scan(root)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(got) != 1 || got[0].file != "pkg/x_test.go" {
		t.Fatalf("findings = %v, want only the file outside .tmp", got)
	}
}

// TestScanReportsAParseError checks that scan reports an unparsable file it
// meets.
func TestScanReportsAParseError(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "broken_test.go")
	if err := os.WriteFile(path, []byte("package p\n\nfunc f( {\n"), 0o644); err != nil {
		t.Fatalf("writing the broken file: %v", err)
	}
	if _, err := scan(root); err == nil || !strings.Contains(err.Error(), "broken_test.go") {
		t.Fatalf("scan error = %v, want it to name broken_test.go", err)
	}
}
