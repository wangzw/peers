package reqcite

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

// TestRequirementsResolveEachCitationForm checks that the reader resolves a
// name after a file, a run followed by " in ", the nearest earlier location, a
// directory, and the whole repository.
func TestRequirementsResolveEachCitationForm(t *testing.T) {
	root := writeTree(t, map[string]string{
		"docs/prd/features/prd-x.md": "### REQ-x-001\n\n" +
			"- **E2E test**: `pkg/a_test.go` `TestInA`\n" +
			"### REQ-x-002\n\n" +
			"- **E2E test**: `TestInA` and `TestInB` in `test/e2e/b_test.go`\n" +
			"### REQ-x-003\n\n" +
			"- **E2E test**: `pkg` `TestInA`\n" +
			"### REQ-x-004\n\n" +
			"- **E2E test**: `TestRepoWide`\n" +
			"### REQ-x-005\n\n" +
			"- **E2E test**: `pkg/a_test.go` `TestInA/subtest`\n",
		"pkg/a_test.go":           goFile("pkg", "TestInA"),
		"test/e2e/b_test.go":      goFile("e2e", "TestInA", "TestInB", "TestRepoWide"),
		"docs/prd/features/extra": "",
	})
	got, err := Requirements(root)
	if err != nil {
		t.Fatalf("Requirements: %v", err)
	}
	want := []Requirement{
		{ID: "REQ-x-001", Tests: []Citation{{Name: "TestInA", Path: "pkg/a_test.go"}}},
		{ID: "REQ-x-002", Tests: []Citation{{Name: "TestInA", Path: "test/e2e/b_test.go"}, {Name: "TestInB", Path: "test/e2e/b_test.go"}}},
		{ID: "REQ-x-003", Tests: []Citation{{Name: "TestInA", Path: "pkg", Dir: true}}},
		{ID: "REQ-x-004", Tests: []Citation{{Name: "TestRepoWide", Repo: true}}},
		{ID: "REQ-x-005", Tests: []Citation{{Name: "TestInA", Path: "pkg/a_test.go"}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Requirements = %+v, want %+v", got, want)
	}
}

// TestRequirementsCollectScriptCitations checks that .sh and .yml citations are
// returned separately from test names.
func TestRequirementsCollectScriptCitations(t *testing.T) {
	root := writeTree(t, map[string]string{
		"docs/prd/features/prd-y.md":   prdFile("REQ-y-001", "`test/realsession/probes/p.sh` (run through `.github/workflows/real-session.yml`)"),
		"test/realsession/probes/p.sh": "# probe\n",
	})
	got, err := Requirements(root)
	if err != nil {
		t.Fatalf("Requirements: %v", err)
	}
	want := []Requirement{{
		ID:     "REQ-y-001",
		Shells: []string{"test/realsession/probes/p.sh"},
		YAMLs:  []string{".github/workflows/real-session.yml"},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Requirements = %+v, want %+v", got, want)
	}
}

// TestRequirementsIgnoreLinesWithoutHeading checks that an E2E test line before
// any heading is not read, since it belongs to no requirement.
func TestRequirementsIgnoreLinesWithoutHeading(t *testing.T) {
	root := writeTree(t, map[string]string{
		"docs/prd/features/prd-z.md": "- **E2E test**: `TestOrphan`\n### REQ-z-001\n\n- **E2E test**: Not implemented\n",
	})
	got, err := Requirements(root)
	if err != nil {
		t.Fatalf("Requirements: %v", err)
	}
	want := []Requirement{{ID: "REQ-z-001"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Requirements = %+v, want %+v", got, want)
	}
}
