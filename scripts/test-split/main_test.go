package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestParseTable(t *testing.T) {
	tbl, err := parseTable(`
# a comment
part linux 1 example.com/peers/internal/broker example.com/peers/internal/link  # 45.9s
part linux 2 example.com/peers/test/e2e/node
part macos 1 example.com/peers/test/e2e/node
part macos 2 example.com/peers/internal/broker example.com/peers/internal/link
part macos 3 example.com/peers/internal/chat
`)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	for platform, want := range map[string]int{"linux": 2, "macos": 3} {
		parts, ok := tbl[platform]
		if !ok || len(parts) != want {
			t.Fatalf("%s parts = %+v, want %d parts", platform, parts, want)
		}
		for i, part := range parts {
			if name := strconv.Itoa(i + 1); part.name != name {
				t.Errorf("%s part %d is named %q, want %q", platform, i+1, part.name, name)
			}
		}
	}
	if got, want := strings.Join(tbl["linux"][0].packages, " "), "example.com/peers/internal/broker example.com/peers/internal/link"; got != want {
		t.Errorf("linux part 1 packages = %q, want %q", got, want)
	}
	if got, want := strings.Join(tbl["linux"][1].packages, " "), "example.com/peers/test/e2e/node"; got != want {
		t.Errorf("linux part 2 packages = %q, want %q", got, want)
	}
	if got, want := strings.Join(tbl["macos"][1].packages, " "), "example.com/peers/internal/broker example.com/peers/internal/link"; got != want {
		t.Errorf("macos part 2 packages = %q, want %q", got, want)
	}
	if got, want := strings.Join(tbl["macos"][2].packages, " "), "example.com/peers/internal/chat"; got != want {
		t.Errorf("macos part 3 packages = %q, want %q", got, want)
	}
}

func TestParseTableRejects(t *testing.T) {
	for name, text := range map[string]string{
		"no linux part 2":       "part linux 1 example.com/a\npart macos 1 example.com/a\npart macos 2 example.com/b",
		"no macos parts":        "part linux 1 example.com/a\npart linux 2 example.com/b",
		"part with no packages": "part linux 1 example.com/a\npart linux 2\npart macos 1 example.com/a\npart macos 2 example.com/b",
		"unknown platform":      "part windows 1 example.com/a\npart macos 1 example.com/a\npart macos 2 example.com/b",
		"gap in parts":          "part linux 1 example.com/a\npart linux 3 example.com/b\npart macos 1 example.com/a\npart macos 2 example.com/b",
		"leading zero part":     "part linux 01 example.com/a\npart linux 2 example.com/b\npart macos 1 example.com/a\npart macos 2 example.com/b",
		"package in both parts": "part linux 1 example.com/a\npart linux 2 example.com/a\npart macos 1 example.com/a\npart macos 2 example.com/b",
		"package twice":         "part linux 1 example.com/a example.com/a\npart linux 2 example.com/b\npart macos 1 example.com/a\npart macos 2 example.com/b",
		"not a part line":       "part linux 1 example.com/a\nshard linux 2 example.com/b\npart macos 1 example.com/a\npart macos 2 example.com/b",
	} {
		if _, err := parseTable(text); err == nil {
			t.Errorf("%s: parseTable accepted %q", name, text)
		}
	}
}

// TestParseTableAllowsDifferentPartsPerPlatform checks that a package may sit
// in part 1 on one platform and part 2 on the other: the platforms are
// balanced independently.
func TestParseTableAllowsDifferentPartsPerPlatform(t *testing.T) {
	tbl, err := parseTable(`
part linux 1 example.com/a
part linux 2 example.com/b
part macos 1 example.com/b
part macos 2 example.com/a
`)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	if got := strings.Join(tbl["linux"][0].packages, " "); got != "example.com/a" {
		t.Errorf("linux part 1 = %q, want example.com/a", got)
	}
	if got := strings.Join(tbl["macos"][0].packages, " "); got != "example.com/b" {
		t.Errorf("macos part 1 = %q, want example.com/b", got)
	}
}

// sampleTable is a table whose two platforms cover the same three packages.
func sampleTable(linux1, linux2, macos1, macos2 []string) table {
	return table{
		"linux": {{name: "1", packages: linux1}, {name: "2", packages: linux2}},
		"macos": {{name: "1", packages: macos1}, {name: "2", packages: macos2}},
	}
}

func TestVerifyAcceptsEveryPackageOnce(t *testing.T) {
	tbl := sampleTable(
		[]string{"example.com/a", "example.com/c"},
		[]string{"example.com/b"},
		[]string{"example.com/a"},
		[]string{"example.com/b", "example.com/c"},
	)
	if err := verify(tbl, []string{"example.com/a", "example.com/b", "example.com/c"}); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

// TestVerifyRejectsUnassignedPackage plants a package that go list reports but
// one platform's table assigns to no part, which is the new package the split
// must not silently drop from that platform's gate.
func TestVerifyRejectsUnassignedPackage(t *testing.T) {
	tbl := sampleTable(
		[]string{"example.com/a"},
		[]string{"example.com/b"},
		[]string{"example.com/a", "example.com/new"},
		[]string{"example.com/b"},
	)
	err := verify(tbl, []string{"example.com/a", "example.com/b", "example.com/new"})
	if err == nil {
		t.Fatal("verify accepted a package assigned to no part of platform linux")
	}
	if !strings.Contains(err.Error(), "example.com/new is assigned to no part of platform linux") {
		t.Errorf("verify error = %v, want it to name example.com/new and platform linux", err)
	}
}

// TestVerifyRejectsPackageInBothParts plants a package in both parts of one
// platform while the other platform covers it once.
func TestVerifyRejectsPackageInBothParts(t *testing.T) {
	tbl := sampleTable(
		[]string{"example.com/a", "example.com/b"},
		[]string{"example.com/b"},
		[]string{"example.com/a"},
		[]string{"example.com/b"},
	)
	err := verify(tbl, []string{"example.com/a", "example.com/b"})
	if err == nil {
		t.Fatal("verify accepted a package assigned to both parts of platform linux")
	}
	if !strings.Contains(err.Error(), "example.com/b is assigned to parts 1 and 2 of platform linux") {
		t.Errorf("verify error = %v, want it to name example.com/b and platform linux", err)
	}
}

func TestVerifyRejectsUnknownPackage(t *testing.T) {
	tbl := sampleTable(
		[]string{"example.com/a", "example.com/gone"},
		[]string{"example.com/b"},
		[]string{"example.com/a"},
		[]string{"example.com/b"},
	)
	err := verify(tbl, []string{"example.com/a", "example.com/b"})
	if err == nil {
		t.Fatal("verify accepted a package that go list does not report")
	}
	if !strings.Contains(err.Error(), "example.com/gone") {
		t.Errorf("verify error = %v, want it to name example.com/gone", err)
	}
}

func TestFindPart(t *testing.T) {
	tbl := table{
		"linux": {{name: "1", packages: []string{"example.com/a"}}, {name: "2", packages: []string{"example.com/b"}}},
		"macos": {{name: "1", packages: []string{"example.com/c"}}, {name: "2", packages: []string{"example.com/d"}}},
	}
	got, err := findPart(tbl, "linux", "2")
	if err != nil {
		t.Fatalf("findPart: %v", err)
	}
	if strings.Join(got.packages, " ") != "example.com/b" {
		t.Errorf("linux part 2 = %+v", got)
	}
	got, err = findPart(tbl, "macos", "1")
	if err != nil {
		t.Fatalf("findPart: %v", err)
	}
	if strings.Join(got.packages, " ") != "example.com/c" {
		t.Errorf("macos part 1 = %+v", got)
	}
	if _, err := findPart(tbl, "linux", "3"); err == nil {
		t.Error("findPart accepted a part that is not in the table")
	}
	if _, err := findPart(tbl, "windows", "1"); err == nil {
		t.Error("findPart accepted a platform that is not in the table")
	}
}

// TestVerifyHookPackagesRejectsUnassigned plants a package with peers_testenv
// tests that one platform's parts do not own: the testenv round runs only the
// hook packages of its part, so the package's hook tests would run nowhere.
func TestVerifyHookPackagesRejectsUnassigned(t *testing.T) {
	tbl := sampleTable(
		[]string{"example.com/a"},
		[]string{"example.com/b"},
		[]string{"example.com/a", "example.com/hook"},
		[]string{"example.com/b"},
	)
	err := verifyHookPackages(tbl, []string{"example.com/a", "example.com/hook"})
	if err == nil {
		t.Fatal("verifyHookPackages accepted a hook package assigned to no part of platform linux")
	}
	if !strings.Contains(err.Error(), "example.com/hook") || !strings.Contains(err.Error(), "platform linux") {
		t.Errorf("verifyHookPackages error = %v, want it to name example.com/hook and platform linux", err)
	}
}

func TestVerifyHookPackagesRejectsSplit(t *testing.T) {
	tbl := sampleTable(
		[]string{"example.com/hook"},
		[]string{"example.com/hook"},
		[]string{"example.com/hook"},
		[]string{"example.com/b"},
	)
	err := verifyHookPackages(tbl, []string{"example.com/hook"})
	if err == nil {
		t.Fatal("verifyHookPackages accepted a hook package in both parts")
	}
	if !strings.Contains(err.Error(), "example.com/hook") {
		t.Errorf("verifyHookPackages error = %v, want it to name example.com/hook", err)
	}
}

func TestVerifyHookPackagesAcceptsOneOwner(t *testing.T) {
	tbl := sampleTable(
		[]string{"example.com/a", "example.com/hook"},
		[]string{"example.com/b"},
		[]string{"example.com/a"},
		[]string{"example.com/b", "example.com/hook"},
	)
	if err := verifyHookPackages(tbl, []string{"example.com/hook"}); err != nil {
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
// has exactly one owner on each platform, since each part runs only its own
// hook packages.
func TestEmbeddedTableCoversEveryGoPackage(t *testing.T) {
	tbl, err := parseTable(tableText)
	if err != nil {
		t.Fatalf("parseTable: %v", err)
	}
	root := moduleRoot(t)
	packages, err := goPackages(root)
	if err != nil {
		t.Fatalf("goPackages: %v", err)
	}
	if err := verify(tbl, packages); err != nil {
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
	if err := verifyHookPackages(tbl, hooks); err != nil {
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

// TestMakeTestAsRootUsesTestPackages checks that make test-as-root passes
// TEST_PKGS into the container's make, so a Linux root part runs only its own
// packages, and that the default still names every package.
func TestMakeTestAsRootUsesTestPackages(t *testing.T) {
	root := moduleRoot(t)
	out := makeDryRun(t, root, "test-as-root", "TEST_PKGS=example.com/a example.com/b")
	if !strings.Contains(out, "make -C "+root+" test JOBS=4 COVER_DIR= TEST_PKGS='example.com/a example.com/b'") {
		t.Errorf("test-as-root dry run does not pass TEST_PKGS into the container:\n%s", out)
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
