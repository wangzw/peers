package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseTable(t *testing.T) {
	parts, err := parseTable(`
# a comment
part 1 example.com/peers/internal/broker example.com/peers/internal/link  # 45.9s
part 2 example.com/peers/test/e2e/node
part 2 example.com/peers/scripts/installscript  # 176.5s
`)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	if len(parts) != 2 || parts[0].name != "1" || parts[1].name != "2" {
		t.Fatalf("parts = %+v, want parts 1 and 2", parts)
	}
	if got, want := strings.Join(parts[0].packages, " "), "example.com/peers/internal/broker example.com/peers/internal/link"; got != want {
		t.Errorf("part 1 packages = %q, want %q", got, want)
	}
	if got, want := strings.Join(parts[1].packages, " "), "example.com/peers/test/e2e/node example.com/peers/scripts/installscript"; got != want {
		t.Errorf("part 2 packages = %q, want %q", got, want)
	}
}

func TestParseTableRejects(t *testing.T) {
	for name, text := range map[string]string{
		"no part 2":             "part 1 example.com/a",
		"part with no packages": "part 1 example.com/a\npart 2",
		"unknown part":          "part 1 example.com/a\npart 3 example.com/b",
		"package in both":       "part 1 example.com/a\npart 2 example.com/a",
		"package twice":         "part 1 example.com/a example.com/a\npart 2 example.com/b",
		"not a part line":       "part 1 example.com/a\nshard 2 example.com/b",
	} {
		if _, err := parseTable(text); err == nil {
			t.Errorf("%s: parseTable accepted %q", name, text)
		}
	}
}

func TestVerifyAcceptsEveryPackageOnce(t *testing.T) {
	parts := []part{
		{name: "1", packages: []string{"example.com/a", "example.com/c"}},
		{name: "2", packages: []string{"example.com/b"}},
	}
	if err := verify(parts, []string{"example.com/a", "example.com/b", "example.com/c"}); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

// TestVerifyRejectsUnassignedPackage plants a package that go list reports but
// the table assigns to no part, which is the new package the split must not
// silently drop from the macOS gate.
func TestVerifyRejectsUnassignedPackage(t *testing.T) {
	parts := []part{
		{name: "1", packages: []string{"example.com/a"}},
		{name: "2", packages: []string{"example.com/b"}},
	}
	err := verify(parts, []string{"example.com/a", "example.com/b", "example.com/new"})
	if err == nil {
		t.Fatal("verify accepted a package assigned to no part")
	}
	if !strings.Contains(err.Error(), "example.com/new is assigned to no part") {
		t.Errorf("verify error = %v, want it to name example.com/new", err)
	}
}

func TestVerifyRejectsUnknownPackage(t *testing.T) {
	parts := []part{
		{name: "1", packages: []string{"example.com/a", "example.com/gone"}},
		{name: "2", packages: []string{"example.com/b"}},
	}
	err := verify(parts, []string{"example.com/a", "example.com/b"})
	if err == nil {
		t.Fatal("verify accepted a package that go list does not report")
	}
	if !strings.Contains(err.Error(), "example.com/gone") {
		t.Errorf("verify error = %v, want it to name example.com/gone", err)
	}
}

func TestFindPart(t *testing.T) {
	parts := []part{
		{name: "1", packages: []string{"example.com/a"}},
		{name: "2", packages: []string{"example.com/b"}},
	}
	got, err := findPart(parts, "2")
	if err != nil {
		t.Fatalf("findPart: %v", err)
	}
	if strings.Join(got.packages, " ") != "example.com/b" {
		t.Errorf("part 2 = %+v", got)
	}
	if _, err := findPart(parts, "3"); err == nil {
		t.Error("findPart accepted a part that is not in the table")
	}
}

// TestVerifyHookPackagesRejectsUnassigned plants a package with peers_testenv
// tests that no part owns: the testenv round runs only the hook packages of
// its part, so the package's hook tests would run nowhere.
func TestVerifyHookPackagesRejectsUnassigned(t *testing.T) {
	parts := []part{
		{name: "1", packages: []string{"example.com/a"}},
		{name: "2", packages: []string{"example.com/b"}},
	}
	err := verifyHookPackages(parts, []string{"example.com/a", "example.com/hook"})
	if err == nil {
		t.Fatal("verifyHookPackages accepted a hook package assigned to no part")
	}
	if !strings.Contains(err.Error(), "example.com/hook") {
		t.Errorf("verifyHookPackages error = %v, want it to name example.com/hook", err)
	}
}

func TestVerifyHookPackagesRejectsSplit(t *testing.T) {
	parts := []part{
		{name: "1", packages: []string{"example.com/hook"}},
		{name: "2", packages: []string{"example.com/hook"}},
	}
	err := verifyHookPackages(parts, []string{"example.com/hook"})
	if err == nil {
		t.Fatal("verifyHookPackages accepted a hook package in both parts")
	}
	if !strings.Contains(err.Error(), "example.com/hook") {
		t.Errorf("verifyHookPackages error = %v, want it to name example.com/hook", err)
	}
}

func TestVerifyHookPackagesAcceptsOneOwner(t *testing.T) {
	parts := []part{
		{name: "1", packages: []string{"example.com/a", "example.com/hook"}},
		{name: "2", packages: []string{"example.com/b"}},
	}
	if err := verifyHookPackages(parts, []string{"example.com/hook"}); err != nil {
		t.Fatalf("verifyHookPackages: %v", err)
	}
}

func TestChangedPackages(t *testing.T) {
	const plain = "example.com/a|a.go|a_test.go\n" +
		"example.com/b|b.go|b_test.go\n"
	const tagged = "example.com/a|a.go|a_test.go\n" +
		"example.com/b|b.go|b_test.go b_hook_test.go\n" +
		"example.com/c|hook.go|c_test.go\n"
	got := changedPackages(plain, tagged)
	if want := "example.com/b example.com/c"; strings.Join(got, " ") != want {
		t.Errorf("changedPackages = %q, want %q", strings.Join(got, " "), want)
	}
}

// TestEmbeddedTableCoversEveryGoPackage runs the check against the packages
// the module has, so a package added without a part in the table fails here
// and in make lint. It also checks that every package with peers_testenv tests
// has exactly one owner, since each part runs only its own hook packages.
func TestEmbeddedTableCoversEveryGoPackage(t *testing.T) {
	parts, err := parseTable(tableText)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	root := moduleRoot(t)
	packages, err := goPackages(root)
	if err != nil {
		t.Fatalf("goPackages: %v", err)
	}
	if err := verify(parts, packages); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if len(packages) < 100 {
		t.Errorf("go list reported %d packages; the table was measured over the whole module", len(packages))
	}
	hooks, err := hookPackages(root)
	if err != nil {
		t.Fatalf("hookPackages: %v", err)
	}
	if len(hooks) == 0 {
		t.Fatal("found no peers_testenv packages; the discovery is broken")
	}
	if err := verifyHookPackages(parts, hooks); err != nil {
		t.Fatalf("verifyHookPackages: %v", err)
	}
}

// TestMakeTestUsesTestPackages checks that the unit and peers_testenv rounds
// of make test run the packages TEST_PKGS names, and every package when it is
// unset, and that TEST_KQUEUE=0 skips the darwin kqueue round. The coverage
// case runs the same dry run with COVER_DIR set, whose instrumentation and
// -args -test.gocoverdir follow the packages, as in CI.
func TestMakeTestUsesTestPackages(t *testing.T) {
	root := moduleRoot(t)
	for _, tc := range []struct {
		name  string
		extra []string
	}{
		{name: "plain"},
		{name: "coverage", extra: []string{"COVER_DIR=" + filepath.Join(t.TempDir(), "cover")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"test", "TEST_PKGS=example.com/a example.com/b"}, tc.extra...)
			out := makeDryRun(t, root, args...)
			line := unitTestLine(t, out)
			if !strings.Contains(line, " example.com/a example.com/b") {
				t.Errorf("unit go test line = %q, want it to run the TEST_PKGS value", line)
			}
			if strings.Contains(line, "./...") {
				t.Errorf("unit go test line = %q, want no ./... when TEST_PKGS is set", line)
			}
			for _, line := range strings.Split(out, "\n") {
				if !strings.Contains(line, "go list -e ") {
					continue
				}
				if strings.Contains(line, "./...") {
					t.Errorf("peers_testenv discovery line = %q, want no ./... when TEST_PKGS is set", line)
				}
				if !strings.Contains(line, "example.com/a example.com/b") {
					t.Errorf("peers_testenv discovery line = %q, want the TEST_PKGS value", line)
				}
			}
		})
	}

	out := makeDryRun(t, root, "test")
	line := unitTestLine(t, out)
	if !strings.Contains(line, "./...") {
		t.Errorf("unit go test line = %q, want ./... when TEST_PKGS is unset", line)
	}

	out = makeDryRun(t, root, "test", "TEST_KQUEUE=0")
	if !strings.Contains(out, "TEST_KQUEUE is '0'") {
		t.Errorf("make -n output does not skip the kqueue round when TEST_KQUEUE is 0:\n%s", out)
	}
}

// unitTestLine returns the make -n line that runs the unit round's go test.
func unitTestLine(t *testing.T, out string) string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "go test ") && strings.Contains(line, "-json") && !strings.Contains(line, "-tags peers_testenv") {
			return line
		}
	}
	t.Fatalf("no unit go test line in make -n output:\n%s", out)
	return ""
}

// moduleRoot returns the directory holding go.mod, found from the package
// directory upwards.
func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("os.Getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the package directory")
		}
		dir = parent
	}
}

// makeDryRun runs make -n at dir. The variables the gate exports into the test
// process are dropped so the run sees the Makefile's defaults and the values
// each call passes; TMPDIR is a fresh subdirectory of its own gate root.
func makeDryRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	gateRoot := t.TempDir()
	tmp := filepath.Join(gateRoot, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatalf("creating the gate's temporary directory: %v", err)
	}
	cmd := exec.Command("make", append([]string{"-n"}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(filteredEnv(), "TMPDIR="+tmp, "GATE_TMP_ROOT="+gateRoot)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// filteredEnv returns the test process's environment without the variables a
// calling make exports and the gate sets, so a nested make takes its defaults.
func filteredEnv() []string {
	drop := map[string]bool{
		"MAKEFLAGS": true, "MFLAGS": true, "MAKELEVEL": true,
		"JOBS": true, "TEST_JOBS": true, "TEST_PKGS": true,
		"TMPDIR": true, "GATE_TMP_ROOT": true, "GATE_TMP_RUNNING": true,
		"GOTMPDIR": true, "GIT_CEILING_DIRECTORIES": true,
	}
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if !drop[name] {
			env = append(env, kv)
		}
	}
	return env
}
