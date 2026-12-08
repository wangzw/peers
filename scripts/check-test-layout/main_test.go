package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// runCheck runs the checker on root and returns its exit code and output.
func runCheck(t *testing.T, root, baseline string) (int, string) {
	t.Helper()
	var out bytes.Buffer
	code, err := run(root, baseline, &out)
	if err != nil {
		t.Fatalf("run(%s): %v", root, err)
	}
	return code, out.String()
}

// writeFile writes root/rel with the given body.
func writeFile(t *testing.T, root, rel, body string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
	}
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}

const testBody = "package foo\n\nimport \"testing\"\n\nfunc TestSomething(t *testing.T) {}\n"

// TestConformsToSourceName covers form (a): D/N.go exists.
func TestConformsToSourceName(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "pkg/foo.go", "package foo\n")
	writeFile(t, root, "pkg/foo_test.go", testBody)
	if code, out := runCheck(t, root, ""); code != 0 || out != "" {
		t.Fatalf("code=%d out=%q, want 0 and empty", code, out)
	}
}

// TestNameMatchingSourceConformsWhateverItsConstraint covers a test file named
// after a source file whose own build constraint differs.
func TestNameMatchingSourceConformsWhateverItsConstraint(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "pkg/bar.go", "package foo\n")
	writeFile(t, root, "pkg/bar_test.go", "//go:build windows\n\npackage foo\n\nimport \"testing\"\n\nfunc TestBar(t *testing.T) {}\n")
	if code, out := runCheck(t, root, ""); code != 0 || out != "" {
		t.Fatalf("code=%d out=%q, want 0 and empty", code, out)
	}
}

// TestMainTestFile covers form (b) and the failure it guards.
func TestMainTestFile(t *testing.T) {
	cases := []struct {
		name   string
		mainGo bool
		body   string
		want   int
	}{
		{
			name: "TestMainOnly",
			body: "package foo\n\nimport \"testing\"\n\nfunc TestMain(m *testing.M) { m.Run() }\n\nfunc helper() {}\n",
			want: 0,
		},
		{
			name: "HelperOnlyNoTestMain",
			body: "package foo\n\nfunc helper() {}\n",
			want: 1,
		},
		{
			name: "WrongTestMainSignature",
			body: "package foo\n\nimport \"testing\"\n\nfunc TestMain(t *testing.T) {}\n",
			want: 1,
		},
		{
			name: "WithTest",
			body: "package foo\n\nimport \"testing\"\n\nfunc TestMain(m *testing.M) { m.Run() }\n\nfunc TestThing(t *testing.T) {}\n",
			want: 1,
		},
		{
			name: "WithBenchmark",
			body: "package foo\n\nimport \"testing\"\n\nfunc TestMain(m *testing.M) { m.Run() }\n\nfunc BenchmarkThing(b *testing.B) {}\n",
			want: 1,
		},
		{
			name: "WithFuzz",
			body: "package foo\n\nimport \"testing\"\n\nfunc TestMain(m *testing.M) { m.Run() }\n\nfunc FuzzThing(f *testing.F) {}\n",
			want: 1,
		},
		{
			name: "WithExample",
			body: "package foo\n\nimport \"testing\"\n\nfunc TestMain(m *testing.M) { m.Run() }\n\nfunc ExampleThing() {}\n",
			want: 1,
		},
		{
			name:   "WithMainGo",
			mainGo: true,
			body:   "package foo\n\nimport \"testing\"\n\nfunc TestThing(t *testing.T) {}\n",
			want:   0,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			if c.mainGo {
				writeFile(t, root, "pkg/main.go", "package foo\n")
			}
			writeFile(t, root, "pkg/main_test.go", c.body)
			if code, out := runCheck(t, root, ""); code != c.want {
				t.Fatalf("code=%d out=%q, want %d", code, out, c.want)
			}
		})
	}
}

// TestExportTestFile covers form (c) and the failure it guards.
func TestExportTestFile(t *testing.T) {
	cases := []struct {
		name     string
		exportGo bool
		body     string
		want     int
	}{
		{
			name: "TestOnlyExports",
			body: "package foo\n\nfunc Exported() int { return 1 }\n",
			want: 0,
		},
		{
			name: "LowercaseNameIsNotATest",
			body: "package foo\n\nfunc Testdata() {}\n",
			want: 0,
		},
		{
			name: "WithTest",
			body: "package foo\n\nimport \"testing\"\n\nfunc TestThing(t *testing.T) {}\n",
			want: 1,
		},
		{
			name: "WithBenchmark",
			body: "package foo\n\nimport \"testing\"\n\nfunc BenchmarkThing(b *testing.B) {}\n",
			want: 1,
		},
		{
			name:     "WithExportGo",
			exportGo: true,
			body:     "package foo\n\nimport \"testing\"\n\nfunc TestThing(t *testing.T) {}\n",
			want:     0,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			if c.exportGo {
				writeFile(t, root, "pkg/export.go", "package foo\n")
			}
			writeFile(t, root, "pkg/export_test.go", c.body)
			if code, out := runCheck(t, root, ""); code != c.want {
				t.Fatalf("code=%d out=%q, want %d", code, out, c.want)
			}
		})
	}
}

// TestBuildTagForms covers form (d).
func TestBuildTagForms(t *testing.T) {
	cases := []struct {
		name  string
		file  string
		build string
		want  int
	}{
		{name: "Testenv", file: "foo_testenv_test.go", build: "//go:build peers_testenv\n\n", want: 0},
		{name: "Release", file: "foo_release_test.go", build: "//go:build !peers_testenv\n\n", want: 0},
		{name: "NoTag", file: "foo_nomytag_test.go", build: "//go:build !mytag\n\n", want: 0},
		{name: "Tag", file: "foo_mytag_test.go", build: "//go:build mytag\n\n", want: 0},
		{name: "GOOSFromName", file: "foo_linux_test.go", build: "", want: 0},
		{name: "TwoPartsReleaseFirst", file: "foo_release_linux_test.go", build: "//go:build !peers_testenv\n\n", want: 0},
		{name: "TwoPartsLinuxFirst", file: "foo_linux_release_test.go", build: "//go:build !peers_testenv && linux\n\n", want: 0},
		{name: "BothPlatformTerms", file: "foo_linux_amd64_test.go", build: "//go:build linux && amd64\n\n", want: 0},
		{name: "DuplicateTerm", file: "foo_linux_test.go", build: "//go:build linux\n\n", want: 0},
		{name: "TermNotInConstraint", file: "foo_release_test.go", build: "//go:build linux\n\n", want: 1},
		{name: "SameTermTwice", file: "foo_linux_linux_test.go", build: "//go:build linux\n\n", want: 1},
		{name: "UnknownTag", file: "foo_bar_test.go", build: "//go:build linux\n\n", want: 1},
		{name: "AndWithOrOperand", file: "foo_testenv_test.go", build: "//go:build peers_testenv && (linux || darwin)\n\n", want: 0},
		{name: "OrExpressionWithImpliedGOOS", file: "foo_linux_test.go", build: "//go:build a || b\n\n", want: 0},
		{name: "OrExpressionNoSpellableTerm", file: "foo_testenv_test.go", build: "//go:build peers_testenv || foo\n\n", want: 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			writeFile(t, root, "pkg/foo.go", "package foo\n")
			writeFile(t, root, "pkg/"+c.file, c.build+"package foo\n\nimport \"testing\"\n\nfunc TestFoo(t *testing.T) {}\n")
			if code, out := runCheck(t, root, ""); code != c.want {
				t.Fatalf("code=%d out=%q, want %d", code, out, c.want)
			}
		})
	}
}

// TestBuildTagSourceForms covers form (d)'s source file requirement and a
// multi-part source name.
func TestBuildTagSourceForms(t *testing.T) {
	cases := []struct {
		name   string
		source string
		file   string
		build  string
		want   int
	}{
		{name: "MissingSource", file: "bar_linux_test.go", want: 1},
		{name: "UnderscoreSourceName", source: "run_wait.go", file: "run_wait_release_test.go", build: "//go:build !peers_testenv\n\n", want: 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			if c.source != "" {
				writeFile(t, root, "pkg/"+c.source, "package foo\n")
			}
			writeFile(t, root, "pkg/"+c.file, c.build+"package foo\n\nimport \"testing\"\n\nfunc TestFoo(t *testing.T) {}\n")
			if code, out := runCheck(t, root, ""); code != c.want {
				t.Fatalf("code=%d out=%q, want %d", code, out, c.want)
			}
		})
	}
}

// TestBuildLineAfterPackage covers that only a //go:build line before the
// package clause is a build constraint.
func TestBuildLineAfterPackage(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "pkg/x.go", "package foo\n")
	body := "package foo\n\nimport \"testing\"\n\nfunc TestFoo(t *testing.T) {\n\t//go:build foo\n}\n"
	writeFile(t, root, "pkg/x_foo_test.go", body)
	if code, out := runCheck(t, root, ""); code != 1 {
		t.Fatalf("code=%d out=%q, want 1", code, out)
	}
}

// TestFindingsSorted covers that findings are printed in sorted path order
// rather than in map order.
func TestFindingsSorted(t *testing.T) {
	root := t.TempDir()
	unsorted := []string{"x", "f", "p", "b", "w", "k", "e", "t", "a", "q", "d", "m", "c", "u", "g", "s", "o", "i", "v", "l", "r", "j", "h", "n"}
	for _, name := range unsorted {
		writeFile(t, root, "pkg/"+name+"_test.go", testBody)
	}
	code, out := runCheck(t, root, "")
	if code != 1 {
		t.Fatalf("code=%d, want 1", code)
	}
	got := strings.Split(strings.TrimSpace(out), "\n")
	want := make([]string, 0, len(unsorted))
	for name := 'a'; name <= 'x'; name++ {
		want = append(want, "pkg/"+string(name)+"_test.go: "+violationReason)
	}
	if len(got) != len(want) {
		t.Fatalf("got %d lines, want %d: %q", len(got), len(want), out)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d = %q, want %q (full output %q)", i, got[i], want[i], out)
		}
	}
}

// TestExternalPackageForm covers form (e).
func TestExternalPackageForm(t *testing.T) {
	cases := []struct {
		name string
		src  bool
		pkg  string
		want int
	}{
		{name: "ExternalPackage", src: true, pkg: "foo_test", want: 0},
		{name: "InternalPackage", src: true, pkg: "foo", want: 1},
		{name: "NoSource", src: false, pkg: "foo_test", want: 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			if c.src {
				writeFile(t, root, "pkg/foo.go", "package foo\n")
			}
			writeFile(t, root, "pkg/foo_external_test.go", "package "+c.pkg+"\n\nimport \"testing\"\n\nfunc TestFoo(t *testing.T) {}\n")
			if code, out := runCheck(t, root, ""); code != c.want {
				t.Fatalf("code=%d out=%q, want %d", code, out, c.want)
			}
		})
	}
}

// TestSkippedDirectories covers every directory kind the walk leaves alone.
func TestSkippedDirectories(t *testing.T) {
	root := t.TempDir()
	violator := "package x\n\nimport \"testing\"\n\nfunc TestX(t *testing.T) {}\n"
	for _, rel := range []string{
		"test/x_test.go",
		"third_party/x_test.go",
		"a/testdata/x_test.go",
		"a/vendor/x_test.go",
		"a/node_modules/x_test.go",
		"a/.hidden/x_test.go",
		"a/_under/x_test.go",
	} {
		writeFile(t, root, rel, violator)
	}
	writeFile(t, root, "mod/go.mod", "module mod\n")
	writeFile(t, root, "mod/x_test.go", violator)
	// A nested directory named test or third_party is not the top-level one.
	writeFile(t, root, "a/test/x_test.go", violator)
	writeFile(t, root, "a/third_party/x_test.go", violator)

	code, out := runCheck(t, root, "")
	if code != 1 {
		t.Fatalf("code=%d out=%q, want 1", code, out)
	}
	for _, want := range []string{"a/test/x_test.go:", "a/third_party/x_test.go:"} {
		if !strings.Contains(out, want) {
			t.Fatalf("out=%q, want the nested %s finding", out, want)
		}
	}
	if got := strings.Count(strings.TrimSpace(out), "\n") + 1; got != 2 {
		t.Fatalf("out=%q, want exactly two findings", out)
	}
}

// TestBaseline covers a listed violator passing and every baseline failure.
func TestBaseline(t *testing.T) {
	tree := func(t *testing.T) string {
		t.Helper()
		root := t.TempDir()
		writeFile(t, root, "pkg/good.go", "package foo\n")
		writeFile(t, root, "pkg/good_test.go", testBody)
		writeFile(t, root, "pkg/bad_test.go", testBody)
		return root
	}

	t.Run("ListedViolatorPasses", func(t *testing.T) {
		root := tree(t)
		writeFile(t, root, "baseline.txt", "pkg/bad_test.go\n")
		if code, out := runCheck(t, root, "baseline.txt"); code != 0 || out != "" {
			t.Fatalf("code=%d out=%q, want 0 and empty", code, out)
		}
	})

	t.Run("MissingEntry", func(t *testing.T) {
		root := tree(t)
		writeFile(t, root, "baseline.txt", "pkg/bad_test.go\npkg/missing_test.go\n")
		code, out := runCheck(t, root, "baseline.txt")
		if code != 1 || !strings.Contains(out, "pkg/missing_test.go: baseline entry does not exist") {
			t.Fatalf("code=%d out=%q", code, out)
		}
	})

	t.Run("ConformingEntry", func(t *testing.T) {
		root := tree(t)
		writeFile(t, root, "baseline.txt", "pkg/bad_test.go\npkg/good_test.go\n")
		code, out := runCheck(t, root, "baseline.txt")
		if code != 1 || !strings.Contains(out, "pkg/good_test.go: baseline entry conforms, remove it") {
			t.Fatalf("code=%d out=%q", code, out)
		}
	})

	t.Run("DuplicateEntry", func(t *testing.T) {
		root := tree(t)
		writeFile(t, root, "baseline.txt", "pkg/bad_test.go\npkg/bad_test.go\n")
		code, out := runCheck(t, root, "baseline.txt")
		if code != 1 || !strings.Contains(out, "pkg/bad_test.go: baseline entry is listed twice") {
			t.Fatalf("code=%d out=%q", code, out)
		}
	})

	t.Run("NonTestEntry", func(t *testing.T) {
		root := tree(t)
		writeFile(t, root, "baseline.txt", "pkg/bad_test.go\npkg/good.go\n")
		code, out := runCheck(t, root, "baseline.txt")
		if code != 1 || !strings.Contains(out, "pkg/good.go: baseline entry is not a test file the check reads") {
			t.Fatalf("code=%d out=%q", code, out)
		}
	})

	t.Run("EmptyBaseline", func(t *testing.T) {
		root := tree(t)
		writeFile(t, root, "baseline.txt", "# nothing yet\n\n")
		code, out := runCheck(t, root, "baseline.txt")
		if code != 1 || !strings.Contains(out, "baseline.txt: baseline has no entries") {
			t.Fatalf("code=%d out=%q", code, out)
		}
	})

	t.Run("NoBaselineFile", func(t *testing.T) {
		root := tree(t)
		code, out := runCheck(t, root, "baseline.txt")
		if code != 1 || !strings.Contains(out, "pkg/bad_test.go:") {
			t.Fatalf("code=%d out=%q, want the violator reported", code, out)
		}
	})
}

// TestOwnTestFileConforms checks that the checker's own test file follows the
// rule it enforces: main_test.go sits beside main.go.
func TestOwnTestFileConforms(t *testing.T) {
	if code, out := runCheck(t, ".", ""); code != 0 || out != "" {
		t.Fatalf("code=%d out=%q, want 0 and empty", code, out)
	}
}
