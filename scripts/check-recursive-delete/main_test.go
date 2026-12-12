package main

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// checkerBin is the built program, so the exit statuses and the final line can
// be tested.
var checkerBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "check-recursive-delete-bin.")
	if err != nil {
		_, _ = os.Stderr.WriteString("check-recursive-delete tests: cannot create a build directory: " + err.Error() + "\n")
		os.Exit(1)
	}
	checkerBin = filepath.Join(dir, "check-recursive-delete")
	build := exec.Command("go", "build", "-o", checkerBin, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		_, _ = os.Stderr.WriteString("check-recursive-delete tests: building the program failed: " + err.Error() + "\n")
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func shellFindings(script string) []finding {
	return analyzeText("case.sh", script, 1)
}

func TestRecursiveFlagSpellings(t *testing.T) {
	findings := []string{
		"rm -rf $x", "rm -r $x", "rm -R $x", "rm -fr $x", "rm -Rf $x",
		"rm -fR $x", "rm -rfv $x", "rm -r -f $x", "rm -f -r $x",
		"rm --recursive $x", "rm -rf -- $x",
	}
	for _, script := range findings {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
	accepted := []string{
		"rm -f $x", "rm $x", "rmdir $x", "git rm -r $x", "git rm -rf $x",
		"docker rm -f $x", "docker volume rm -f $x", "docker compose rm -f $x",
		"rm -rf /fixed", "rm -rf /fixed/path",
	}
	for _, script := range accepted {
		if got := shellFindings(script); len(got) != 0 {
			t.Errorf("%q produced %v, want no finding", script, got)
		}
	}
	if got := shellFindings("rm -rf"); len(got) != 1 || got[0].reason != "no path" {
		t.Errorf("rm -rf produced %v, want one no-path finding", got)
	}
}

func TestOperandComposition(t *testing.T) {
	cases := []struct {
		script string
		reason string
	}{
		{"rm -rf $x", "variable"},
		{"rm -rf \"$x\"", "variable"},
		{"rm -rf ${x}", "variable"},
		{"rm -rf ${x:?}", "variable"},
		{"rm -rf \"$(cmd)\"", "command substitution"},
		{"rm -rf \"`cmd`\"", "command substitution"},
		{"rm -rf ~", "tilde"},
		{"rm -rf ~/x", "tilde"},
		{"rm -rf *", "glob"},
		{"rm -rf ?", "glob"},
		{"rm -rf [ab]", "glob"},
		{"rm -rf {a,b}", "glob"},
		{"rm -rf out", "relative path"},
		{"rm -rf ./out", "relative path"},
	}
	for _, tc := range cases {
		got := shellFindings(tc.script)
		if len(got) != 1 {
			t.Errorf("%q produced %v, want one finding", tc.script, got)
			continue
		}
		if got[0].reason != tc.reason {
			t.Errorf("%q reason = %q, want %q", tc.script, got[0].reason, tc.reason)
		}
	}
}

func TestShellWrappers(t *testing.T) {
	findings := []string{
		"sudo rm -rf $x",
		"sudo -u root rm -rf $x",
		"doas rm -rf $x",
		"env FOO=bar rm -rf $x",
		"command rm -rf $x",
		"exec rm -rf $x",
		"nice -n 5 rm -rf $x",
		"nohup rm -rf $x",
		"time rm -rf $x",
		"timeout 5 rm -rf $x",
		"timeout -s TERM 5 rm -rf $x",
		"docker exec c rm -rf $x",
		"docker compose exec c rm -rf $x",
		"/bin/rm -rf $x",
		"/usr/bin/rm -rf $x",
		`\rm -rf $x`,
	}
	for _, script := range findings {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
	for _, script := range []string{
		"echo rm -rf $x",
		"printf '%s' 'rm -rf $x'",
		"docker run c rm -rf $x",
	} {
		if got := shellFindings(script); len(got) != 0 {
			t.Errorf("%q produced %v, want no finding", script, got)
		}
	}
}

func TestTrapShellAndEval(t *testing.T) {
	findings := []string{
		"trap 'rm -rf $x' EXIT",
		"trap 'rm -rf $x' HUP INT TERM",
		"sh -c 'rm -rf $x'",
		"bash -ec 'rm -rf $x'",
		"eval rm -rf $x",
		"echo \"$(rm -rf $x)\"",
	}
	for _, script := range findings {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
	for _, script := range []string{
		"sh -c 'rm -f $x'",
		"trap cleanup EXIT",
	} {
		if got := shellFindings(script); len(got) != 0 {
			t.Errorf("%q produced %v, want no finding", script, got)
		}
	}
}

func TestFindAndXargs(t *testing.T) {
	findings := []string{
		"xargs rm -rf",
		"xargs -n 1 rm -rf {}",
		"find /a -exec rm -rf {} +",
		"find /a -execdir rm -rf {} +",
		"find /a -ok rm -rf {} +",
		"find /a -exec rm -rf /fixed {} +",
		"find $d -delete",
		"find . -delete",
		"find /a -name \"$p\" -delete",
	}
	for _, script := range findings {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
	xargsFindings := []string{
		"xargs -o rm -rf",
		"xargs -0 rm -rf",
		"xargs -J % rm -rf % /x",
	}
	for _, script := range xargsFindings {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
	for _, script := range []string{
		"find /a -name x -delete",
		"find /a /b -type f -delete",
		"xargs rm -f",
	} {
		if got := shellFindings(script); len(got) != 0 {
			t.Errorf("%q produced %v, want no finding", script, got)
		}
	}
}

func TestMakefileKinds(t *testing.T) {
	const text = `# comment rm -rf $x
COVER_ROUND_PREP_ON = rm -rf "$(COVER_DIR)/$(1)"
all:
	@rm -rf "$$tmp"
	@rm -rf /fixed
	@echo ok; \
	rm -rf "$$continued"
define body
rm -rf $(DIR)
endef
`
	got, err := scanMakefile("Makefile", []byte(text))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	want := map[int]string{2: "variable", 4: "variable", 7: "variable", 9: "variable"}
	byLine := map[int]string{}
	for _, f := range got {
		byLine[f.line] = f.reason
	}
	for line, reason := range want {
		if byLine[line] != reason {
			t.Errorf("line %d: reason = %q, want %q (findings: %v)", line, byLine[line], reason, got)
		}
	}
	if _, ok := byLine[5]; ok {
		t.Errorf("the fixed-path recipe was reported: %v", got)
	}
	if _, ok := byLine[1]; ok {
		t.Errorf("the comment was reported: %v", got)
	}
}

func TestWorkflowRunBlocks(t *testing.T) {
	const doc = `name: x
on: push
jobs:
  a:
    steps:
      - name: one
        run: |
          echo start
          rm -rf "$X"
      - name: two
        shell: python
        run: |
          rm -rf "$Y"
      - name: three
        run: rm -rf "$Z"
      - name: four
        run: rm -rf /fixed
`
	got, err := scanWorkflow(".github/workflows/x.yml", []byte(doc))
	if err != nil {
		t.Fatalf("scanWorkflow: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("findings = %v, want two", got)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{9, 15} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
	if lines[13] {
		t.Errorf("the python step was reported: %v", got)
	}
}

func TestComposeCommands(t *testing.T) {
	const doc = `services:
  a:
    command: rm -rf "$X"
    entrypoint:
      - sh
      - -c
      - rm -rf "$Y"
  b:
    healthcheck:
      test: ["CMD-SHELL", "rm -rf \"$Z\""]
  c:
    command: rm -rf /fixed
`
	got, err := scanCompose("compose.yaml", []byte(doc))
	if err != nil {
		t.Fatalf("scanCompose: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("findings = %v, want three", got)
	}
}

func TestComposeHealthcheckWithOnlyTheShellKeyword(t *testing.T) {
	const doc = `services:
  a:
    healthcheck:
      test: ["CMD-SHELL"]
`
	got, err := scanCompose("compose.yaml", []byte(doc))
	if err != nil {
		t.Fatalf("scanCompose: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("findings = %v, want none", got)
	}
}

func TestDockerfileInstructions(t *testing.T) {
	const doc = `FROM debian
RUN apt-get update \
 && rm -rf /var/lib/apt/lists/*
RUN rm -rf "$X"
RUN rm -rf /fixed
CMD ["rm", "-rf", "$Y"]
HEALTHCHECK CMD rm -rf "$Z"
`
	got, err := scanDockerfile("Dockerfile", []byte(doc))
	if err != nil {
		t.Fatalf("scanDockerfile: %v", err)
	}
	want := map[int]string{3: "glob", 4: "variable", 6: "variable", 7: "variable"}
	byLine := map[int]string{}
	for _, f := range got {
		byLine[f.line] = f.reason
	}
	for line, reason := range want {
		if byLine[line] != reason {
			t.Errorf("line %d: reason = %q, want %q (findings: %v)", line, byLine[line], reason, got)
		}
	}
	if _, ok := byLine[5]; ok {
		t.Errorf("the fixed-path RUN was reported: %v", got)
	}
}

func TestGoCalls(t *testing.T) {
	const src = `package x

func f(ctx context.Context, path string, xs []string) {
	_ = exec.Command("rm", "-rf", path)
	_ = exec.CommandContext(ctx, "rm", "-rf", path)
	_ = sudo("rm", "-rf", path)
	_ = exec.Command("rm", "-rf", "/fixed")
	_ = exec.Command("sh", "-c", "rm -rf $x")
	_ = exec.Command("sh", "-c", "rm -rf /fixed")
	_ = exec.Command("rm", "-rf", "out")
	args := []string{"rm", "-rf", path}
	_ = append([]string{"rm", "-rf"}, xs...)
	_ = exec.Command("git", "rm", "-r", "x")
	_ = exec.Command("docker", "rm", "-f", "x")
	_ = runGit(t, dir, "rm", "-rf", "x")
	_, _ = args, x
}
`
	got, err := scanGoFile("x_test.go", []byte(src))
	if err != nil {
		t.Fatalf("scanGoFile: %v", err)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{4, 5, 6, 8, 10, 11, 12} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
	for _, line := range []int{7, 9, 13, 14, 15} {
		if lines[line] {
			t.Errorf("line %d was reported: %v", line, got)
		}
	}
}

func TestLineNumbers(t *testing.T) {
	parts := []physLine{
		{line: 1, text: "echo start; \\"},
		{line: 2, text: "rm -rf \"$x\""},
	}
	got := analyzeShellParts("x.sh", parts)
	if len(got) != 1 || got[0].line != 2 {
		t.Fatalf("findings = %v, want one on line 2", got)
	}
}

func TestShellCommandStartKeywords(t *testing.T) {
	findings := []string{
		`if ! rm -rf "$d"; then echo failed; fi`,
		`if rm -rf "$d"; then :; fi`,
		`elif rm -rf "$d"; then :`,
		`while rm -rf "$d"; do :; done`,
		`until rm -rf "$d"; do :; done`,
		`function cleanup { rm -rf "$tmp"; }`,
		`cleanup() { rm -rf "$tmp"; }`,
	}
	for _, script := range findings {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
	if got := shellFindings(`if rm -f "$d"; then :; fi`); len(got) != 0 {
		t.Errorf("a non-recursive rm under if produced %v", got)
	}
}

func TestGoShellScriptWithComposedPart(t *testing.T) {
	const src = `package x

import "os/exec"

func f(dir, name string) {
	_ = exec.Command("sh", "-c", "rm -rf "+dir+"/cache")
	_ = exec.Command("bash", "-c", fmt.Sprintf("rm -rf /tmp/%s", name))
	_ = exec.Command("sh", "-c", "rm -rf /fixed")
	_ = exec.Command("sh", "-c", "echo "+name)
}
`
	got, err := scanGoFile("x.go", []byte(src))
	if err != nil {
		t.Fatalf("scanGoFile: %v", err)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{6, 7} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
	for _, line := range []int{8, 9} {
		if lines[line] {
			t.Errorf("line %d was reported: %v", line, got)
		}
	}
}

func TestGoWrapperOptionArguments(t *testing.T) {
	const src = `package x

import "os/exec"

func f(dir, ctr, p string) {
	_ = exec.Command("sudo", "-u", "root", "rm", "-rf", dir)
	_ = exec.Command("timeout", "-s", "KILL", "30", "rm", "-rf", dir)
	_ = exec.Command("nice", "-n", "5", "rm", "-rf", dir)
	_ = exec.Command("docker", "exec", "-u", "root", ctr, "rm", "-rf", "/x/"+p)
}
`
	got, err := scanGoFile("x.go", []byte(src))
	if err != nil {
		t.Fatalf("scanGoFile: %v", err)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{6, 7, 8, 9} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
}

func TestMakefileDefineBodyAndRecipePrefixes(t *testing.T) {
	const text = "define clean-dir\n\t@rm -rf $(1)\nendef\nall:\n\t -rm -rf $(1)\n\t @rm -rf \"$(DIR)\"\n"
	got, err := scanMakefile("Makefile", []byte(text))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{2, 5, 6} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
}

func TestMakefileAssignmentForms(t *testing.T) {
	lines := []string{
		`override CLEAN := rm -rf "$(OUT)"`,
		`export CLEAN = rm -rf $(OUT)`,
		`JUNK != rm -rf $(TMP)`,
		`X ::= rm -rf $(TMP)`,
		`X := $(shell rm -rf $(BUILD))`,
		`clean: ; rm -rf $(BUILD)`,
		`t: VAR := rm -rf $(X)`,
	}
	for i, line := range lines {
		got, err := scanMakefile("Makefile", []byte(line+"\n"))
		if err != nil {
			t.Fatalf("scanMakefile %q: %v", line, err)
		}
		if len(got) == 0 {
			t.Errorf("line %d (%q) produced no finding", i+1, line)
		}
	}
}

func TestMakefileTargetSpecificDoubleColonVariable(t *testing.T) {
	lines := []string{
		`t:: VAR = rm -rf $(X)`,
		`t:: VAR := rm -rf $(X)`,
	}
	for i, line := range lines {
		got, err := scanMakefile("Makefile", []byte(line+"\n"))
		if err != nil {
			t.Fatalf("scanMakefile %q: %v", line, err)
		}
		if len(got) == 0 {
			t.Errorf("line %d (%q) produced no finding", i+1, line)
			continue
		}
		for _, f := range got {
			if f.reason != "variable" {
				t.Errorf("%q: reason = %q, want variable (findings: %v)", line, f.reason, got)
			}
		}
	}
}

func TestMakefileComposedForms(t *testing.T) {
	const text = "A := rm -rf ${DIR}\nB := rm -rf $(call fn)\n"
	got, err := scanMakefile("Makefile", []byte(text))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{1, 2} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
}

func TestMakefileColonInValueIsNotARuleColon(t *testing.T) {
	lines := []string{
		`CLEAN = rm -rf $(TMP) || echo "failed: x"`,
		`CLEAN := rm -rf $(OBJS:.o=.d)`,
		`X = rm -rf $(D) && curl https://h`,
	}
	for i, line := range lines {
		got, err := scanMakefile("Makefile", []byte(line+"\n"))
		if err != nil {
			t.Fatalf("scanMakefile %q: %v", line, err)
		}
		if len(got) == 0 {
			t.Errorf("line %d (%q) produced no finding", i+1, line)
		}
	}
}

func TestRecipeContinuationKeepsLeadingOptionHyphens(t *testing.T) {
	cases := map[string]string{
		"rm":                  "clean:\n\trm \\\n\t  -rf \"$(OUT)\"\n",
		"find":                "clean:\n\tfind \"$(DIR)\" -name x \\\n\t    -delete\n",
		"long option":         "clean:\n\trm \\\n\t  --recursive \"$(OUT)\"\n",
		"define continuation": "define clean\nrm \\\n  -rf $(OUT)\nendef\n",
	}
	for name, text := range cases {
		got, err := scanMakefile("Makefile", []byte(text))
		if err != nil {
			t.Fatalf("%s: scanMakefile: %v", name, err)
		}
		if len(got) == 0 {
			t.Errorf("%s (%q) produced no finding", name, text)
		}
	}
	got, err := scanMakefile("Makefile", []byte("clean:\n\trm \\\n\t  -rf /fixed\n"))
	if err != nil {
		t.Fatalf("fixed continuation: scanMakefile: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("a fixed path after a continuation produced %v, want no finding", got)
	}
}

func TestMakefileVariableReason(t *testing.T) {
	got, err := scanMakefile("Makefile", []byte("X = rm -rf \"$(COVER_DIR)/a\"\n"))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("findings = %v, want one", got)
	}
	if got[0].reason != "variable" {
		t.Errorf("reason = %q, want variable", got[0].reason)
	}
}

func TestDockerfileEdgeCases(t *testing.T) {
	const doc = "FROM x\n" +
		"RUN apt-get update \\\n" +
		"    # tidy\n" +
		"\n" +
		" && rm -rf \"$X\"\n" +
		"HEALTHCHECK --interval=5s CMD rm -rf \"$Z\"\n" +
		"RUN --mount=type=cache,target=/c rm -rf \"$X\"\n" +
		"RUN <<EOF\n" +
		"rm -rf \"$X\"\n" +
		"EOF\n"
	got, err := scanDockerfile("Dockerfile", []byte(doc))
	if err != nil {
		t.Fatalf("scanDockerfile: %v", err)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{5, 6, 7, 9} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
}

func TestFindAndXargsShellScripts(t *testing.T) {
	scripts := []string{
		`find "$d" -mindepth 1 -exec sh -c 'rm -rf "$1"' _ {} \;`,
		`printf '%s\n' "$d" | xargs -I{} sh -c 'rm -rf "{}"'`,
	}
	for _, script := range scripts {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
}

func TestHeredocBodyDoesNotSwallowFollowingCommands(t *testing.T) {
	parts := []physLine{
		{line: 1, text: "cat <<EOF"},
		{line: 2, text: "it's done"},
		{line: 3, text: "EOF"},
		{line: 4, text: `rm -rf "$x"`},
	}
	got := analyzeShellParts("x.sh", parts)
	if len(got) != 1 || got[0].line != 4 {
		t.Fatalf("findings = %v, want one on line 4", got)
	}
}

func TestHeredocLookalikeBeforeRealHeredoc(t *testing.T) {
	cases := []struct{ name, line string }{
		{"double quotes", `echo "see <<EOF"`},
		{"single quotes", `echo 'see <<EOF'`},
		{"arithmetic expansion", `echo $((1<<3))`},
		{"arithmetic command", `(( x << 2 ))`},
	}
	for _, tc := range cases {
		parts := []physLine{
			{line: 1, text: tc.line},
			{line: 2, text: "cat <<END"},
			{line: 3, text: "it's done"},
			{line: 4, text: "END"},
			{line: 5, text: `rm -rf "$x"`},
		}
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 5 {
			t.Errorf("%s (%q): findings = %v, want one on line 5", tc.name, tc.line, got)
		}
	}
}

func TestHeredocQuoteStateCarriesAcrossLines(t *testing.T) {
	cases := map[string][]physLine{
		"double quote spans the newline": {
			{line: 1, text: `msg="first`},
			{line: 2, text: `second"; cat <<EOF`},
			{line: 3, text: `it's done`},
			{line: 4, text: "EOF"},
			{line: 5, text: `rm -rf "$x"`},
		},
		"backslash continuation": {
			{line: 1, text: `echo "a \`},
			{line: 2, text: `b" && cat <<EOF`},
			{line: 3, text: `it's done`},
			{line: 4, text: "EOF"},
			{line: 5, text: `rm -rf "$x"`},
		},
	}
	for name, parts := range cases {
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 5 {
			t.Errorf("%s: findings = %v, want one on line 5", name, got)
		}
	}
}

// A quote that only the tokenizer resolves must not leave the heredoc detector
// thinking a string is still open. A comment is skipped whole, and a command
// substitution or a backtick inside double quotes carries its own quotes; in
// all of these the apostrophe in "it's" closes before the newline, so the
// heredoc on line 2 starts normally and its body does not swallow line 5.
func TestHeredocAfterQuoteStateThatOnlyTheTokenizerResolves(t *testing.T) {
	cases := []struct{ name, first string }{
		{"a comment's apostrophe", "# don't"},
		{"an inline comment's apostrophe", "true # don't"},
		{"a command substitution with nested quotes", `v="$(echo "it's")"`},
		{"a backtick with nested quotes", "v=\"`echo \"it's\"`\""},
	}
	for _, tc := range cases {
		parts := []physLine{
			{line: 1, text: tc.first},
			{line: 2, text: "cat <<EOF"},
			{line: 3, text: "it's done"},
			{line: 4, text: "EOF"},
			{line: 5, text: `rm -rf "$x"`},
		}
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 5 {
			t.Errorf("%s (%q): findings = %v, want exactly one on line 5", tc.name, tc.first, got)
		}
	}
}

func TestWorkflowHeredocAfterCommentWithApostrophe(t *testing.T) {
	const doc = "name: x\n" +
		"on: push\n" +
		"jobs:\n" +
		"  j:\n" +
		"    runs-on: ubuntu-latest\n" +
		"    steps:\n" +
		"      - run: |\n" +
		"          # don't\n" +
		"          cat <<EOF\n" +
		"          it's done\n" +
		"          EOF\n" +
		"          rm -rf \"$x\"\n"
	got, err := scanWorkflow("w.yml", []byte(doc))
	if err != nil {
		t.Fatalf("scanWorkflow: %v", err)
	}
	if len(got) != 1 || got[0].line != 12 {
		t.Fatalf("findings = %v, want exactly one on line 12", got)
	}
}

func TestDockerfileHeredocLookalikesDoNotSwallowCommands(t *testing.T) {
	const doc = "FROM x\n" +
		"RUN echo \"see <<EOF\"\n" +
		"RUN rm -rf \"$X\"\n" +
		"RUN echo $((1<<3))\n" +
		"RUN rm -rf \"$Y\"\n"
	got, err := scanDockerfile("Dockerfile", []byte(doc))
	if err != nil {
		t.Fatalf("scanDockerfile: %v", err)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{3, 5} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
}

func TestRedirectionsAndFindPreOptionsAreClean(t *testing.T) {
	clean := []string{
		`sudo rm -rf /var/lib/peers/relay 2>/dev/null || true`,
		`rm -rf /fixed >/dev/null`,
		`rm -rf /fixed 2>&1`,
		`find -L /fixed -name x -delete`,
		`find -H /fixed /other -name x -delete`,
	}
	for _, script := range clean {
		if got := shellFindings(script); len(got) != 0 {
			t.Errorf("%q produced %v, want no finding", script, got)
		}
	}
}

func TestRareSpellings(t *testing.T) {
	scripts := []string{
		`rm --r "$x"`,
		`rm --rec "$x"`,
		`docker compose -f c.yaml exec svc rm -rf "$x"`,
	}
	for _, script := range scripts {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
}

func TestGoComposedOperands(t *testing.T) {
	const src = `package x

import "os/exec"

const target = "/a"

func f(path string, xs []string) {
	_ = exec.Command("rm", "-rf", target)
	_ = exec.Command("rm", "-rf", "/a"+"/b")
	_ = exec.Command("rm", "-rf", filepath.Join("/a", "b"))
	_ = append([]string{"rm", "-rf", "/fixed"}, xs...)
	_ = exec.Command("rm", "-rf", path)
	_ = exec.Command("grep", "rm", "-rf", path)
	_ = []string{"grep", "rm"}
	_ = runGit(t, dir, "rm", "-rf", "x")
}
`
	got, err := scanGoFile("x.go", []byte(src))
	if err != nil {
		t.Fatalf("scanGoFile: %v", err)
	}
	lines := map[int]bool{}
	for _, f := range got {
		lines[f.line] = true
	}
	for _, line := range []int{8, 9, 10, 11, 12} {
		if !lines[line] {
			t.Errorf("no finding on line %d (findings: %v)", line, got)
		}
	}
	for _, line := range []int{13, 14, 15} {
		if lines[line] {
			t.Errorf("line %d was reported: %v", line, got)
		}
	}
}

func TestPackageJSONScripts(t *testing.T) {
	const doc = `{
  "name": "x",
  "scripts": {
    "clean": "rm -rf dist",
    "variable": "rm -rf \"$DIR\"",
    "fixed": "rm -rf /fixed",
    "nested": "echo start && rm -r \"$OUT\""
  },
  "dependencies": {
    "x": "1"
  }
}
`
	got, err := scanPackageJSON("package.json", []byte(doc))
	if err != nil {
		t.Fatalf("scanPackageJSON: %v", err)
	}
	want := map[int]string{4: "relative path", 5: "variable", 7: "variable"}
	byLine := map[int]string{}
	for _, f := range got {
		byLine[f.line] = f.reason
	}
	for line, reason := range want {
		if byLine[line] != reason {
			t.Errorf("line %d: reason = %q, want %q (findings: %v)", line, byLine[line], reason, got)
		}
	}
	if len(got) != len(want) {
		t.Errorf("findings = %v, want %d", got, len(want))
	}
}

func TestPackageJSONWithoutScriptsOrScriptValueIsNotAString(t *testing.T) {
	got, err := scanPackageJSON("package.json", []byte(`{"name": "x"}`))
	if err != nil || len(got) != 0 {
		t.Fatalf("scanPackageJSON with no scripts = %v, %v; want no finding", got, err)
	}
	_, err = scanPackageJSON("package.json", []byte(`{"scripts": {"clean": ["rm", "-rf", "dist"]}}`))
	if err == nil || !strings.Contains(err.Error(), "package.json") {
		t.Errorf("a non-string script = %v, want an error naming package.json", err)
	}
	_, err = scanPackageJSON("package.json", []byte(`{"scripts": `))
	if err == nil || !strings.Contains(err.Error(), "package.json") {
		t.Errorf("invalid JSON = %v, want an error naming package.json", err)
	}
}

func TestPyprojectHatchScripts(t *testing.T) {
	const doc = `[tool.hatch.envs.default.scripts]
clean = "rm -rf dist"
variable = ["rm -rf \"$DIR\"", "rm -f x"]
fixed = "rm -rf /fixed"
literal = 'rm -rf "$OUT"'
multi = """rm -r "$MULTI" """

[tool.hatch.envs.default.env-vars]
x = "y"

[project.scripts]
peers = "peers.cli:main"
`
	got, err := scanPyproject("pyproject.toml", []byte(doc))
	if err != nil {
		t.Fatalf("scanPyproject: %v", err)
	}
	want := map[int]string{2: "relative path", 3: "variable", 5: "variable", 6: "variable"}
	byLine := map[int]string{}
	for _, f := range got {
		byLine[f.line] = f.reason
	}
	for line, reason := range want {
		if byLine[line] != reason {
			t.Errorf("line %d: reason = %q, want %q (findings: %v)", line, byLine[line], reason, got)
		}
	}
	if len(got) != len(want) {
		t.Errorf("findings = %v, want %d", got, len(want))
	}
}

func TestPyprojectHatchDottedKeys(t *testing.T) {
	cases := []struct {
		name string
		doc  string
		line int
	}{
		{"env-table", "[tool.hatch.envs.default]\nscripts.clean = \"rm -rf dist\"\n", 2},
		{"envs-table", "[tool.hatch.envs]\ndefault.scripts.var = \"rm -rf \\\"$DIR\\\"\"\n", 2},
		{"top-level", "tool.hatch.envs.default.scripts.top = \"rm -rf dist\"\n", 1},
		{"tool-table", "[tool]\nhatch.envs.default.scripts.deep = \"rm -rf dist\"\n", 2},
		{"inline-table", "[tool.hatch.envs.default]\nscripts = {clean = \"rm -rf dist\", fixed = \"rm -f x\"}\n", 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := scanPyproject("pyproject.toml", []byte(tc.doc))
			if err != nil {
				t.Fatalf("scanPyproject: %v", err)
			}
			if len(got) != 1 || got[0].line != tc.line {
				t.Fatalf("findings = %v, want one at line %d", got, tc.line)
			}
		})
	}
}

func TestPyprojectHatchInlineTables(t *testing.T) {
	cases := []struct {
		name string
		doc  string
		line int
	}{
		{"envs-inline", "[tool.hatch.envs]\ndefault = {scripts = {clean = \"rm -rf dist\"}}\n", 2},
		{"hatch-inline", "[tool.hatch]\nenvs = {default = {scripts = {clean = \"rm -rf dist\"}}}\n", 2},
		{"top-inline", "tool = {hatch = {envs = {default = {scripts = {clean = \"rm -rf dist\"}}}}}\n", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := scanPyproject("pyproject.toml", []byte(tc.doc))
			if err != nil {
				t.Fatalf("scanPyproject: %v", err)
			}
			if len(got) != 1 || got[0].line != tc.line {
				t.Fatalf("findings = %v, want one at line %d", got, tc.line)
			}
		})
	}
	const nested = "[tool.hatch.envs.default.scripts]\nclean.x = \"rm -rf dist\"\n"
	if _, err := scanPyproject("pyproject.toml", []byte(nested)); err == nil || !strings.Contains(err.Error(), "pyproject.toml") {
		t.Fatalf("a nested script key = %v, want an error naming pyproject.toml", err)
	}
}

func TestPyprojectUnsupportedScriptsForm(t *testing.T) {
	const envArray = `[tool.hatch.envs.default]
scripts = ["rm -rf dist"]
`
	if _, err := scanPyproject("pyproject.toml", []byte(envArray)); err == nil || !strings.Contains(err.Error(), "pyproject.toml") {
		t.Errorf("an inline scripts value = %v, want an error naming pyproject.toml", err)
	}
	const notACommand = `[tool.hatch.envs.default.scripts]
clean = 5
`
	if _, err := scanPyproject("pyproject.toml", []byte(notACommand)); err == nil || !strings.Contains(err.Error(), "pyproject.toml") {
		t.Errorf("a non-string script = %v, want an error naming pyproject.toml", err)
	}
}

func TestSDKSkipDirectoriesAreNotScanned(t *testing.T) {
	root := t.TempDir()
	const body = "all:\n\t@rm -rf $(X)\n"
	files := map[string]string{
		"a/node_modules/b/Makefile":              body,
		"a/.venv/b/Makefile":                     body,
		"a/__pycache__/b/Makefile":               body,
		"sdk/python/.venv/lib/Makefile":          body,
		"sdk/typescript/node_modules/x/Makefile": body,
		"sdk/python/dist/Makefile":               body,
		"sdk/python/htmlcov/Makefile":            body,
		"sdk/typescript/dist/Makefile":           body,
		"sdk/typescript/build/Makefile":          body,
		"sdk/typescript/prebuilds/Makefile":      body,
		"sdk/typescript/coverage/Makefile":       body,
		"sdk/typescript/src/Makefile":            body,
	}
	for rel, text := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("creating the parent of %s: %v", rel, err)
		}
		if err := os.WriteFile(full, []byte(text), 0o600); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}
	n, err := run(root, io.Discard)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if n != 1 {
		t.Errorf("findings = %d, want 1 (only sdk/typescript/src/Makefile)", n)
	}
}

func TestScanOneDispatchesByFileName(t *testing.T) {
	root := t.TempDir()
	cases := []struct{ rel, body string }{
		{"sub/extra.mk", "all:\n\t@rm -rf $(X)\n"},
		{"sub/GNUmakefile", "all:\n\t@rm -rf $(X)\n"},
		{"sub/Dockerfile.test", "RUN rm -rf $X\n"},
		{"sub/app.Dockerfile", "RUN rm -rf $X\n"},
		{".github/actions/build/action.yml", "name: a\nruns:\n  using: composite\n  steps:\n    - run: rm -rf \"$X\"\n      shell: bash\n"},
		{"scripts/tool", "#!/bin/sh\nrm -rf \"$x\"\n"},
		{"test/tool", "#!/bin/sh\nrm -rf \"$x\"\n"},
		{"deploy/compose.yaml", "x-base:\n  command: rm -rf \"$X\"\n"},
		{"deploy/compose/app.yaml", "x-base:\n  command: rm -rf \"$X\"\n"},
		{"deploy/services.yml", "services:\n  a:\n    command: rm -rf \"$X\"\n"},
		{"sdk/typescript/package.json", "{\"scripts\": {\"clean\": \"rm -rf dist\"}}\n"},
		{"sdk/python/pyproject.toml", "[tool.hatch.envs.default.scripts]\nclean = \"rm -rf dist\"\n"},
	}
	for _, tc := range cases {
		full := filepath.Join(root, filepath.FromSlash(tc.rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("creating the parent of %s: %v", tc.rel, err)
		}
		if err := os.WriteFile(full, []byte(tc.body), 0o600); err != nil {
			t.Fatalf("writing %s: %v", tc.rel, err)
		}
		got, err := scanOne(tc.rel, full)
		if err != nil {
			t.Fatalf("scanOne(%s): %v", tc.rel, err)
		}
		if len(got) == 0 {
			t.Errorf("%s produced no finding", tc.rel)
		}
	}
}

func TestSkipDirectoriesAreNotScanned(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"docs/x.sh":                           "rm -rf \"$x\"\n",
		"scripts/check-recursive-delete/y.sh": "rm -rf \"$x\"\n",
		".tmp/tmp.123/TestSomething/001/z.sh": "rm -rf \"$x\"\n",
		"keep.sh":                             "rm -rf \"$x\"\n",
	}
	for rel, body := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("creating the parent of %s: %v", rel, err)
		}
		if err := os.WriteFile(full, []byte(body), 0o600); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}
	n, err := run(root, io.Discard)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if n != 1 {
		t.Errorf("findings = %d, want 1 (only keep.sh)", n)
	}
}

func TestExitStatusAndFinalLine(t *testing.T) {
	bad := t.TempDir()
	if err := os.WriteFile(filepath.Join(bad, "bad.sh"), []byte("rm -rf \"$x\"\n"), 0o600); err != nil {
		t.Fatalf("writing the fixture: %v", err)
	}
	stdout, stderr, code := runChecker(t, bad)
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr: %s", code, stderr)
	}
	if stdout != "" {
		t.Errorf("stdout = %q, want findings on stderr", stdout)
	}
	if !strings.Contains(stderr, "bad.sh:1: variable:") {
		t.Errorf("stderr does not carry the finding: %s", stderr)
	}
	if !strings.Contains(stderr, "check-recursive-delete: 1 finding(s);") || !strings.Contains(stderr, "There is no exemption.") {
		t.Errorf("stderr does not carry the final line: %s", stderr)
	}

	clean := t.TempDir()
	if err := os.WriteFile(filepath.Join(clean, "good.sh"), []byte("rm -rf /fixed\n"), 0o600); err != nil {
		t.Fatalf("writing the fixture: %v", err)
	}
	stdout, stderr, code = runChecker(t, clean)
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("clean tree: exit %d, stdout %q, stderr %q; want 0 and no output", code, stdout, stderr)
	}
}

func TestErrorExitsOneWithThePrefixedMessage(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "x.go"), []byte("package x\n\nfunc f( {\n"), 0o600); err != nil {
		t.Fatalf("writing the fixture: %v", err)
	}
	stdout, stderr, code := runChecker(t, root)
	if code != 1 {
		t.Fatalf("exit = %d, want 1\nstderr: %s", code, stderr)
	}
	if stdout != "" {
		t.Errorf("stdout = %q, want nothing", stdout)
	}
	if !strings.HasPrefix(stderr, "check-recursive-delete: ") {
		t.Errorf("stderr = %q, want the check-recursive-delete prefix", stderr)
	}
	if !strings.Contains(stderr, "x.go") {
		t.Errorf("stderr does not name the unparseable file: %s", stderr)
	}
}

func runChecker(t *testing.T, root string) (string, string, int) {
	t.Helper()
	cmd := exec.Command(checkerBin, "-root", root)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	code := 0
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("running the checker: %v", err)
		}
		code = exitErr.ExitCode()
	}
	return stdout.String(), stderr.String(), code
}

func TestMakefilePrivateModifier(t *testing.T) {
	const text = "private X = rm -rf $(D)\n" +
		"t: private VAR = rm -rf $(X)\n" +
		"override private X := rm -rf $(D)\n" +
		"private X = rm -rf /fixed\n"
	got, err := scanMakefile("Makefile", []byte(text))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	byLine := map[int]string{}
	for _, f := range got {
		byLine[f.line] = f.reason
	}
	for _, line := range []int{1, 2, 3} {
		if byLine[line] != "variable" {
			t.Errorf("line %d: reason = %q, want variable (findings: %v)", line, byLine[line], got)
		}
	}
	if _, ok := byLine[4]; ok {
		t.Errorf("the fixed path was reported: %v", got)
	}
}

func TestMakefileModifiedDefine(t *testing.T) {
	for _, keyword := range []string{"export define", "override define", "private define"} {
		text := keyword + " body\nrm -rf $(DIR)\nendef\n"
		got, err := scanMakefile("Makefile", []byte(text))
		if err != nil {
			t.Fatalf("%s: scanMakefile: %v", keyword, err)
		}
		if len(got) != 1 || got[0].line != 2 {
			t.Errorf("%s: findings = %v, want exactly one on line 2", keyword, got)
		}
	}
}

func TestMakefileAssignmentContinuation(t *testing.T) {
	found := "CLEAN = rm \\\n-rf $(D)\n"
	got, err := scanMakefile("Makefile", []byte(found))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	if len(got) == 0 {
		t.Errorf("%q produced no finding", found)
	}
	clean := "CLEAN = rm -rf \\\n/fixed\n"
	got, err = scanMakefile("Makefile", []byte(clean))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("%q produced %v, want no finding", clean, got)
	}
}

func TestMakefileTripleColonAssignment(t *testing.T) {
	found := "X :::= rm -rf $(D)\n"
	got, err := scanMakefile("Makefile", []byte(found))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	if len(got) == 0 {
		t.Errorf("%q produced no finding", found)
	}
	clean := "X :::= rm -rf /fixed\n"
	got, err = scanMakefile("Makefile", []byte(clean))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("%q produced %v, want no finding", clean, got)
	}
}

func TestTwoHeredocsOnOneLine(t *testing.T) {
	parts := []physLine{
		{line: 1, text: "cat <<A <<B"},
		{line: 2, text: "a"},
		{line: 3, text: "A"},
		{line: 4, text: "it's"},
		{line: 5, text: "B"},
		{line: 6, text: `rm -rf "$x"`},
	}
	got := analyzeShellParts("x.sh", parts)
	if len(got) != 1 || got[0].line != 6 {
		t.Fatalf("findings = %v, want exactly one on line 6", got)
	}
}

func TestDoubleQuotedArithmeticDoesNotHideFollowingCommands(t *testing.T) {
	for _, first := range []string{
		`echo "$((n+1))"`,
		`echo "$((n<<2))"`,
		`echo "n=$((n+1))" >> "$GITHUB_OUTPUT"`,
	} {
		parts := []physLine{
			{line: 1, text: first},
			{line: 2, text: `rm -rf "$x"`},
			{line: 3, text: `echo "(done)"`},
		}
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 2 || got[0].reason != "variable" {
			t.Errorf("%q: findings = %v, want exactly one variable on line 2", first, got)
		}
	}
}

func TestBacktickSubstitutionSkipsQuotedHeredocLookalikes(t *testing.T) {
	cases := map[string]string{
		"quoted heredoc lookalike":     `  grep '<<EOF' f`,
		"quoted here-string lookalike": `  echo '\<<<EOF'`,
	}
	for name, second := range cases {
		parts := []physLine{
			{line: 1, text: "out=\"`\n"},
			{line: 2, text: second},
			{line: 3, text: `  rm -rf "$tmp"`},
			{line: 4, text: "`\""},
		}
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 3 || got[0].reason != "variable" {
			t.Errorf("%s: findings = %v, want exactly one variable on line 3", name, got)
		}
	}
}

func TestQuotedHeredocDelimiterBodyIsPhysical(t *testing.T) {
	for _, delim := range []string{"'EOF'", `"EOF"`} {
		parts := []physLine{
			{line: 1, text: "cat > out <<" + delim},
			{line: 2, text: `it's \`},
			{line: 3, text: "EOF"},
			{line: 4, text: `rm -rf "$x"`},
		}
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 4 {
			t.Errorf("delimiter %s: findings = %v, want exactly one on line 4", delim, got)
		}
	}
}

func TestBackslashQuotedHeredocDelimiter(t *testing.T) {
	for _, op := range []string{"<<\\EOF", "<<-\\EOF"} {
		parts := []physLine{
			{line: 1, text: "cat " + op},
			{line: 2, text: "it's done"},
			{line: 3, text: "EOF"},
			{line: 4, text: `rm -rf "$x"`},
		}
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 4 {
			t.Errorf("operator %s: findings = %v, want exactly one on line 4", op, got)
		}
	}
}

func TestDoubleParenArithmeticForms(t *testing.T) {
	findings := []string{
		`((cd /tmp && rm -rf "$x"); echo done)`,
		`n=$(( $(find "$d" -delete -print | wc -l) ))`,
	}
	for _, script := range findings {
		if got := shellFindings(script); len(got) == 0 {
			t.Errorf("%q produced no finding", script)
		}
	}
	if got := shellFindings(`(( x << 2 ))`); len(got) != 0 {
		t.Errorf("plain arithmetic produced %v, want no finding", got)
	}
	keywords := map[string]string{
		"for":   `for((i=1;i<<2;)); do :; done`,
		"while": `while((i=1;i<<2;)); do :; done`,
		"until": `until((i=1;i<<2;)); do :; done`,
		"if":    `if((i=1;i<<2;)); then :; fi`,
	}
	for name, first := range keywords {
		parts := []physLine{
			{line: 1, text: first},
			{line: 2, text: `rm -rf "$x"`},
		}
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 2 {
			t.Errorf("%s arithmetic: findings = %v, want exactly one on line 2", name, got)
		}
	}
}

func TestDoubleParenWithoutSecondCloseIsSubshell(t *testing.T) {
	cases := map[string][]physLine{
		"subshell": {
			{line: 1, text: "((cat <<EOF"},
			{line: 2, text: "it's done"},
			{line: 3, text: "EOF"},
			{line: 4, text: `rm -rf "$x"); echo done)`},
		},
		"command substitution": {
			{line: 1, text: "n=$((cat <<EOF"},
			{line: 2, text: "it's done"},
			{line: 3, text: "EOF"},
			{line: 4, text: `rm -rf "$x"); echo done)`},
		},
	}
	for name, parts := range cases {
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 4 {
			t.Errorf("%s: findings = %v, want exactly one on line 4", name, got)
		}
	}
}

func TestDockerfileArithmeticKeyword(t *testing.T) {
	const doc = "FROM x\n" +
		"RUN for((i=1;i<<2;)); do :; done\n" +
		"RUN rm -rf \"$X\"\n"
	got, err := scanDockerfile("Dockerfile", []byte(doc))
	if err != nil {
		t.Fatalf("scanDockerfile: %v", err)
	}
	if len(got) != 1 || got[0].line != 3 {
		t.Fatalf("findings = %v, want exactly one on line 3", got)
	}
}

func TestDockerfileArithmeticKeywords(t *testing.T) {
	for _, first := range []string{
		"RUN while((i=1;i<<2;)); do :; done",
		"RUN until((i=1;i<<2;)); do :; done",
		"RUN if((i=1;i<<2;)); then :; fi",
		"RUN for i in 1 2; do((i<<2)); done",
		"RUN if true; then((i<<2)); fi",
		"RUN if false; then :; else((i<<2)); fi",
		"RUN if false; then :; elif((i<<2)); then :; fi",
	} {
		doc := "FROM x\n" + first + "\nRUN rm -rf \"$X\"\n"
		got, err := scanDockerfile("Dockerfile", []byte(doc))
		if err != nil {
			t.Fatalf("%q: scanDockerfile: %v", first, err)
		}
		if len(got) != 1 || got[0].line != 3 {
			t.Errorf("%q: findings = %v, want exactly one on line 3", first, got)
		}
	}
}

func TestHeredocLookalikesInsideCommandSubstitution(t *testing.T) {
	forms := []struct {
		name  string
		open  string
		close string
	}{
		{"command substitution", `out="$(` + "\n", `)"`},
		{"backtick substitution", "out=\"`\n", "`\""},
	}
	cases := map[string]string{
		"shift":           "  n=$((1 << 20))",
		"bare arithmetic": "  (( n = 1 << 20 ))",
		"here-string":     "  tr a-z A-Z <<< abc",
	}
	for _, form := range forms {
		for name, second := range cases {
			parts := []physLine{
				{line: 1, text: form.open},
				{line: 2, text: second},
				{line: 3, text: `  rm -rf $tmp`},
				{line: 4, text: form.close},
			}
			got := analyzeShellParts("x.sh", parts)
			if len(got) != 1 || got[0].line != 3 {
				t.Errorf("%s %s: findings = %v, want exactly one on line 3", form.name, name, got)
			}
		}
	}
}

func TestKeywordArithmeticInsideCommandSubstitution(t *testing.T) {
	forms := []struct {
		name  string
		open  string
		close string
	}{
		{"command substitution", `out="$(` + "\n", `)"`},
		{"backtick substitution", "out=\"`\n", "`\""},
	}
	keywords := map[string]string{
		"for":   `  for((i=0;i<<2;i++)); do :; done`,
		"while": `  while((i=0;i<<2;i++)); do :; done`,
		"until": `  until((i=0;i<<2;i++)); do :; done`,
		"if":    `  if((i=0;i<<2;i++)); then :; fi`,
		"do":    `  for i in 1 2; do((i<<2)); done`,
		"then":  `  if true; then((i<<2)); fi`,
		"else":  `  if false; then :; else((i<<2)); fi`,
		"elif":  `  if false; then :; elif((i<<2)); then :; fi`,
	}
	for _, form := range forms {
		for name, first := range keywords {
			parts := []physLine{
				{line: 1, text: form.open},
				{line: 2, text: first},
				{line: 3, text: `  rm -rf $tmp`},
				{line: 4, text: form.close},
			}
			got := analyzeShellParts("x.sh", parts)
			if len(got) != 1 || got[0].line != 3 {
				t.Errorf("%s %s: findings = %v, want exactly one on line 3", form.name, name, got)
			}
		}
	}
}

func TestEscapedLessThanBeforeHeredoc(t *testing.T) {
	parts := []physLine{
		{line: 1, text: `cat \<<<EOF`},
		{line: 2, text: "it's done"},
		{line: 3, text: "EOF"},
		{line: 4, text: `rm -rf "$x"`},
	}
	got := analyzeShellParts("x.sh", parts)
	if len(got) != 1 || got[0].line != 4 {
		t.Fatalf("findings = %v, want exactly one on line 4", got)
	}
}

func TestUnquotedHeredocDelimiterJoinsContinuations(t *testing.T) {
	parts := []physLine{
		{line: 1, text: "cat <<EOF"},
		{line: 2, text: `foo \`},
		{line: 3, text: "EOF"},
		{line: 4, text: "it's prose"},
		{line: 5, text: "EOF"},
		{line: 6, text: `rm -rf "$x"`},
	}
	got := analyzeShellParts("x.sh", parts)
	if len(got) != 1 || got[0].line != 6 {
		t.Fatalf("findings = %v, want exactly one on line 6", got)
	}
}

func TestMakefilePrivateVariableName(t *testing.T) {
	const text = "private = rm -rf $(D)\n" +
		"private := rm -rf $(D)\n"
	got, err := scanMakefile("Makefile", []byte(text))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	byLine := map[int]string{}
	for _, f := range got {
		byLine[f.line] = f.reason
	}
	for _, line := range []int{1, 2} {
		if byLine[line] != "variable" {
			t.Errorf("line %d: reason = %q, want variable (findings: %v)", line, byLine[line], got)
		}
	}
	if len(got) != 2 {
		t.Errorf("findings = %v, want exactly one on each of lines 1 and 2", got)
	}
}

func TestMakefileVariableNamedDefine(t *testing.T) {
	const text = "export define = rm -rf $(D)\n" +
		"override define := rm -rf $(D)\n" +
		"private define = rm -rf $(D)\n" +
		"export define = rm -rf /fixed\n"
	got, err := scanMakefile("Makefile", []byte(text))
	if err != nil {
		t.Fatalf("scanMakefile: %v", err)
	}
	byLine := map[int]string{}
	for _, f := range got {
		byLine[f.line] = f.reason
	}
	for _, line := range []int{1, 2, 3} {
		if byLine[line] != "variable" {
			t.Errorf("line %d: reason = %q, want variable (findings: %v)", line, byLine[line], got)
		}
	}
	if len(got) != 3 {
		t.Errorf("findings = %v, want one on each of lines 1, 2 and 3", got)
	}
}

func TestDockerfileEvenBackslashContinuation(t *testing.T) {
	for _, slashes := range []string{`\\`, `\\\\`} {
		doc := "FROM debian\n" +
			"RUN rm -rf /fixed" + slashes + "\n" +
			"    \"$X\"\n"
		got, err := scanDockerfile("Dockerfile", []byte(doc))
		if err != nil {
			t.Fatalf("%s: scanDockerfile: %v", slashes, err)
		}
		if len(got) != 1 || got[0].line != 3 || got[0].reason != "variable" {
			t.Errorf("%s: findings = %v, want exactly one variable on line 3", slashes, got)
		}
	}
	const clean = "FROM debian\n" +
		"RUN rm -rf /fixed\\\\\n" +
		"    /fixed2\n"
	got, err := scanDockerfile("Dockerfile", []byte(clean))
	if err != nil {
		t.Fatalf("fixed continuation: scanDockerfile: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("a fixed path after an even-backslash continuation produced %v, want no finding", got)
	}
}

func TestHeredocOperatorSplitByContinuation(t *testing.T) {
	cases := []struct {
		name   string
		first  string
		second string
	}{
		{"operator after the <<", `cat <<\`, "EOF"},
		{"space before the continuation", `cat << \`, "EOF"},
		{"the two < split by a continuation", `cat <\`, "<EOF"},
	}
	for _, tc := range cases {
		parts := []physLine{
			{line: 1, text: tc.first},
			{line: 2, text: tc.second},
			{line: 3, text: "it's done"},
			{line: 4, text: "EOF"},
			{line: 5, text: `rm -rf "$x"`},
		}
		got := analyzeShellParts("x.sh", parts)
		if len(got) != 1 || got[0].line != 5 || got[0].reason != "variable" {
			t.Errorf("%s: findings = %v, want exactly one variable on line 5", tc.name, got)
		}
	}
}

func TestMakefileDefineDirectiveWithOperator(t *testing.T) {
	for _, head := range []string{"define clean =", "define clean :="} {
		text := head + "\nrm -rf $(1)\nendef\n"
		got, err := scanMakefile("Makefile", []byte(text))
		if err != nil {
			t.Fatalf("%s: scanMakefile: %v", head, err)
		}
		if len(got) != 1 || got[0].line != 2 || got[0].reason != "variable" {
			t.Errorf("%s: findings = %v, want exactly one variable on line 2", head, got)
		}
	}
}
