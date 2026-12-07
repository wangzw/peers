package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// writeTree creates a temporary tree holding files, keyed by slash path.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, body := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}
	return root
}

// goFile returns a Go test file in package pkg declaring the named functions.
func goFile(pkg string, funcs ...string) string {
	var b strings.Builder
	b.WriteString("package " + pkg + "\n\n")
	if len(funcs) > 0 {
		b.WriteString("import \"testing\"\n\n")
	}
	for _, fn := range funcs {
		b.WriteString("func " + fn + "(t *testing.T) {}\n")
	}
	return b.String()
}

// prdFile returns a requirements file with one requirement whose E2E test line
// is e2e.
func prdFile(req, e2e string) string {
	return "### " + req + "\n\n- **E2E test**: " + e2e + "\n"
}

func TestCitationRules(t *testing.T) {
	const prdPath = "docs/prd/features/prd-x.md"
	cases := []struct {
		name  string
		files map[string]string
		want  []string
	}{
		{
			name: "name missing from the cited file while a sibling defines it",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`pkg/a_test.go` `TestInB`"),
				"pkg/a_test.go": goFile("pkg", "TestInA"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestInB is not declared in pkg/a_test.go"},
		},
		{
			name: "in form passes",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`TestInB` in `pkg/b_test.go`"),
				"pkg/a_test.go": goFile("pkg", "TestInA"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
		},
		{
			name: "in form fails by the same rule",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`TestInA` in `pkg/b_test.go`"),
				"pkg/a_test.go": goFile("pkg", "TestInA"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestInA is not declared in pkg/b_test.go"},
		},
		{
			name: "a run of names followed by in and a location passes",
			files: map[string]string{
				prdPath:           prdFile("REQ-x-001", "`TestInA` and `TestInB` in `pkg/mix_test.go`"),
				"pkg/mix_test.go": goFile("pkg", "TestInA", "TestInB"),
			},
		},
		{
			name: "a run of names followed by in and a location fails by the same rule",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`TestInA` and `TestInB` in `pkg/b_test.go`"),
				"pkg/a_test.go": goFile("pkg", "TestInA"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestInA is not declared in pkg/b_test.go"},
		},
		{
			name: "nearest earlier location passes",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`pkg/b_test.go` `TestInB`"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
		},
		{
			name: "nearest earlier location fails by the same rule",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`pkg/b_test.go` `TestInA`"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestInA is not declared in pkg/b_test.go"},
		},
		{
			name: "directory location passes",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`TestInB` in `pkg`"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
		},
		{
			name: "directory location fails by the same rule",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`TestGone` in `pkg`"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestGone is not declared in a _test.go file in pkg"},
		},
		{
			name: "a directory as the nearest earlier location passes",
			files: map[string]string{
				prdPath:               prdFile("REQ-x-001", "`pkg/sub` `TestInSub`"),
				"pkg/sub/sub_test.go": goFile("sub", "TestInSub"),
			},
		},
		{
			name: "a directory as the nearest earlier location fails by the same rule",
			files: map[string]string{
				prdPath:                   prdFile("REQ-x-001", "`pkg/sub` `TestOnlyOther`"),
				"pkg/sub/sub_test.go":     goFile("sub", "TestInSub"),
				"pkg/other/other_test.go": goFile("other", "TestOnlyOther"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestOnlyOther is not declared in a _test.go file in pkg/sub"},
		},
		{
			name: "a directory location does not read its subdirectories",
			files: map[string]string{
				prdPath:               prdFile("REQ-x-001", "`pkg` `TestInSub`"),
				"pkg/a_test.go":       goFile("pkg", "TestInA"),
				"pkg/sub/sub_test.go": goFile("sub", "TestInSub"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestInSub is not declared in a _test.go file in pkg"},
		},
		{
			name: "a run joined by ', and' followed by in and a location fails by the same rule",
			files: map[string]string{
				prdPath:                   prdFile("REQ-x-001", "`TestInOther`, `TestInA`, and `TestInB` in `pkg/mix_test.go`"),
				"pkg/mix_test.go":         goFile("pkg", "TestInA", "TestInB"),
				"pkg/other/other_test.go": goFile("other", "TestInOther"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestInOther is not declared in pkg/mix_test.go"},
		},
		{
			name: "a test name paired with a non-Go file fails",
			files: map[string]string{
				prdPath:            prdFile("REQ-x-001", "`scripts/probe.sh` `TestInA`"),
				"scripts/probe.sh": "#!/bin/sh\n",
			},
			want: []string{prdPath + ":3: REQ-x-001: TestInA is not declared in scripts/probe.sh"},
		},
		{
			name: "a bare file name with no earlier location fails",
			files: map[string]string{
				prdPath:       prdFile("REQ-x-001", "`api_test.go` `TestInA`"),
				"api_test.go": goFile("root", "TestInA"),
			},
			want: []string{prdPath + ":3: REQ-x-001: cited file api_test.go has no earlier location to resolve against"},
		},
		{
			name: "a name defined only in a dot-directory is not found",
			files: map[string]string{
				prdPath:                  prdFile("REQ-x-001", "`TestHiddenOnly`"),
				".hidden/hidden_test.go": goFile("hidden", "TestHiddenOnly"),
				"pkg/plain_test.go":      goFile("pkg", "TestPlain"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestHiddenOnly is not declared in any _test.go file"},
		},
		{
			name: "a bare file name is read in the directory of the earlier location",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`pkg/a_test.go` `TestInA`; unit test `TestInB` in `b_test.go`"),
				"pkg/a_test.go": goFile("pkg", "TestInA"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
		},
		{
			name: "a bare file name looks in that earlier directory only",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`pkg/a_test.go` `TestInA`; unit test `TestInA` in `b_test.go`"),
				"pkg/a_test.go": goFile("pkg", "TestInA"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestInA is not declared in pkg/b_test.go"},
		},
		{
			name: "a subtest suffix is ignored and the function is required",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`pkg/a_test.go` `TestInA/some case`"),
				"pkg/a_test.go": goFile("pkg", "TestInA"),
			},
		},
		{
			name: "a subtest suffix does not excuse a missing function",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`pkg/a_test.go` `TestGone/some case`"),
				"pkg/a_test.go": goFile("pkg", "TestInA"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestGone is not declared in pkg/a_test.go"},
		},
		{
			name: "a name without a location passes when any _test.go file defines it",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`TestInB`"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
		},
		{
			name: "a name without a location fails when no _test.go file defines it",
			files: map[string]string{
				prdPath:         prdFile("REQ-x-001", "`TestNowhere`"),
				"pkg/b_test.go": goFile("pkg", "TestInB"),
			},
			want: []string{prdPath + ":3: REQ-x-001: TestNowhere is not declared in any _test.go file"},
		},
		{
			name: "a cited file that does not exist fails",
			files: map[string]string{
				prdPath: prdFile("REQ-x-001", "`pkg/missing_test.go` `TestInA`"),
			},
			want: []string{prdPath + ":3: REQ-x-001: cited file pkg/missing_test.go does not exist"},
		},
		{
			name: "a line that cites nothing passes",
			files: map[string]string{
				prdPath: prdFile("REQ-x-001", "Not implemented"),
			},
		},
		{
			name: "a line before any requirement heading fails",
			files: map[string]string{
				prdPath: "- **E2E test**: Not implemented\n",
			},
			want: []string{prdPath + ":1: (no requirement): E2E test line has no preceding ### REQ- heading"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := writeTree(t, tc.files)
			got, err := check(root)
			if err != nil {
				t.Fatalf("check: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("findings = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestFindingNamesFileLineRequirementAndName pins the finding format.
func TestFindingNamesFileLineRequirementAndName(t *testing.T) {
	root := writeTree(t, map[string]string{
		"docs/prd/features/prd-y.md": "# Title\n\n### REQ-y-007\n\n- **E2E test**: `pkg/a_test.go` `TestGone`\n",
		"pkg/a_test.go":              goFile("pkg", "TestInA"),
	})
	got, err := check(root)
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	want := []string{"docs/prd/features/prd-y.md:5: REQ-y-007: TestGone is not declared in pkg/a_test.go"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("findings = %q, want %q", got, want)
	}
}

// TestMissingRequirementsDirectoryFails checks that a missing docs/prd/features
// is a failure, not a skip.
func TestMissingRequirementsDirectoryFails(t *testing.T) {
	if _, err := check(t.TempDir()); err == nil {
		t.Fatal("check succeeded with no docs/prd/features")
	}
}

// TestRequirementsCiteExistingTests runs the check on the repository and
// requires no findings.
func TestRequirementsCiteExistingTests(t *testing.T) {
	root, err := repoRoot()
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	findings, err := check(root)
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	for _, finding := range findings {
		t.Errorf("%s", finding)
	}
}
