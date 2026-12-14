package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// readerSample returns a path that matches a reader pattern.
func readerSample(pattern string) string {
	if strings.HasSuffix(pattern, "/**") {
		return strings.TrimSuffix(pattern, "**") + "sample.md"
	}
	parts := strings.Split(pattern, "/")
	for i := range parts {
		if parts[i] == "*" {
			parts[i] = "en"
		}
	}
	return strings.Join(parts, "/")
}

// TestReaderRowsGiveTheirEntries checks that every expected reader row exists
// and contributes the entries it names, so a removed row fails.
func TestReaderRowsGiveTheirEntries(t *testing.T) {
	root := repoRoot(t)
	idx, err := buildE2EIndex(root)
	if err != nil {
		t.Fatalf("buildE2EIndex: %v", err)
	}
	want := []struct {
		pattern string
		entries []string
	}{
		{"docs/site/content/*/docs/reference/cli.md", []string{"unit ./cmd/peers TestReferencePageCLI", "unit ./cmd/peers TestReferencePageCLIFixtures"}},
		{"docs/site/content/*/docs/reference/mcp-tools.md", []string{"unit ./internal/mcpserver TestReferencePageTools"}},
		{"docs/site/content/*/docs/reference/project-config.md", []string{"unit ./internal/adapter TestReferencePageProjectKeys"}},
		{"docs/site/content/*/docs/reference/configuration.md", []string{"unit ./internal/config TestReferencePageConfiguration"}},
		{"docs/site/content/*/docs/reference/relay-configuration.md", []string{"unit ./internal/relay TestReferencePageRelayConfiguration"}},
		{"docs/site/content/en/docs/reference/files.md", []string{"unit ./cmd/peers TestRelayStatusJSONRecordMembersMatchStatusRecordPage"}},
		{"test/conformance/testdata/notice-quoting.json", []string{"unit ./pkg/peers/envelope TestNoticeQuotingVectors"}},
		{"test/conformance/testdata/file-transfer-sealing.json", []string{
			"unit ./pkg/peers/internal/transfer TestSealingVectors",
			"unit ./internal/testkit/transfertest TestSealingVectors",
		}},
		{"docs/prd/features/**", []string{"unit ./scripts/check-requirement-tests #", "unit ./test/e2e/syscontainer TestRootGuardTree"}},
		{"docs/site/content/*/docs/guides/run-relay.md", []string{"e2e ./test/e2e/relayreg TestREQRelay095_PerConnectionMemory", "e2e ./test/e2e/system TestREQRelay104_RemovedKeysInServiceStatus"}},
		{"scripts/install.sh", []string{"unit ./scripts/installscript #", "unit ./scripts/remoteinstall #", "e2e ./test/e2e/system TestREQBrokerConfig041_UserInstallScript"}},
		{"scripts/remote-install.sh", []string{"unit ./scripts/installscript #", "unit ./scripts/remoteinstall #"}},
	}
	for _, w := range want {
		found := false
		for _, r := range readerRules {
			if r.pattern != w.pattern {
				continue
			}
			found = true
			in := &inputs{tree: root, e2e: idx, changes: &changeSet{paths: []string{readerSample(w.pattern)}}}
			s := newSuggestion("a", "b")
			addReaders(in, s)
			got := s.Format()
			for _, entry := range w.entries {
				if !strings.Contains(got, entry) {
					t.Errorf("%s does not give %q:\n%s", w.pattern, entry, got)
				}
			}
		}
		if !found {
			t.Errorf("reader table has no row for %q", w.pattern)
		}
	}
}

// TestReaderInstallScriptSelectsHelperReachedTests checks that an install.sh
// change selects tests that only reach a helper file, such as those of
// update_command_test.go through self_update_test.go.
func TestReaderInstallScriptSelectsHelperReachedTests(t *testing.T) {
	root := repoRoot(t)
	idx, err := buildE2EIndex(root)
	if err != nil {
		t.Fatalf("buildE2EIndex: %v", err)
	}
	in := &inputs{tree: root, e2e: idx, changes: &changeSet{paths: []string{"scripts/install.sh"}}}
	s := newSuggestion("a", "b")
	addReaders(in, s)
	got := s.Format()
	if !strings.Contains(got, "e2e ./test/e2e/system TestREQUpdate028_NonRootRefusedOnSystemInstallation") {
		t.Fatalf("install.sh does not select update_command_test.go's tests:\n%s", got)
	}
}

// TestReaderDocsOnlyHasNoE2ELine checks that a design document and a guide other
// than run-relay.md select no e2e test.
func TestReaderDocsOnlyHasNoE2ELine(t *testing.T) {
	in := &inputs{tree: repoRoot(t), changes: &changeSet{paths: []string{
		"docs/design/modules/design-broker.md",
		"docs/site/content/en/docs/guides/install.md",
	}}}
	s := newSuggestion("a", "b")
	addReaders(in, s)
	if got := s.Format(); strings.Contains(got, "e2e ") {
		t.Fatalf("docs-only diff selects an e2e test:\n%s", got)
	}
}

// TestReaderEntriesExistInProject checks that every package and test the table
// names exists.
func TestReaderEntriesExistInProject(t *testing.T) {
	root := repoRoot(t)
	for _, r := range readerRules {
		for _, spec := range r.specs {
			dir := strings.TrimPrefix(spec.pkg, "./")
			info, err := os.Stat(filepath.Join(root, filepath.FromSlash(dir)))
			if err != nil || !info.IsDir() {
				t.Errorf("%s names package %q, which does not exist", r.pattern, spec.pkg)
				continue
			}
			if spec.test != "" && !testDeclaredInDir(root, dir, spec.test) {
				t.Errorf("%s names %q in %q, which does not declare it", r.pattern, spec.test, spec.pkg)
			}
		}
		for _, file := range r.files {
			if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(file))); err != nil {
				t.Errorf("%s names file %q, which does not exist", r.pattern, file)
			}
		}
	}
}

// TestReaderPagesHaveRows checks that every literal page name passed to
// refpage.Read in a test file has a reader row.
func TestReaderPagesHaveRows(t *testing.T) {
	root := repoRoot(t)
	err := filepath.WalkDir(root, func(p string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			base := entry.Name()
			if p != root && (base == "third_party" || base == "testdata" || strings.HasPrefix(base, ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		pages, err := refpagePages(p)
		if err != nil {
			return err
		}
		for _, page := range pages {
			if !hasReferenceRow(page) {
				t.Errorf("%s reads reference page %q, which has no reader row", p, page)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
}

// refpagePages returns the literal page names a test file passes to
// refpage.Read.
func refpagePages(path string) ([]string, error) {
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var pages []string
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) < 3 {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		x, ok := sel.X.(*ast.Ident)
		if !ok || x.Name != "refpage" || sel.Sel.Name != "Read" {
			return true
		}
		lit, ok := call.Args[2].(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		pages = appendUnique(pages, strings.Trim(lit.Value, `"`))
		return true
	})
	return pages, nil
}
