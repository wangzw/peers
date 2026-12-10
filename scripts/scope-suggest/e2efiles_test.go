package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// e2eFilesTree is a fixture tree for the changed end-to-end file rules.
func e2eFilesTree() map[string]string {
	return map[string]string{
		"test/e2e/harness/topology.go": `package harness

type Topology struct{ file string }

func relayTopo() Topology { return Topology{file: "relay.yaml"} }

func TopoRelay() Topology { return relayTopo() }
`,
		"test/e2e/system/a_test.go": `//go:build e2e

package e2e

import (
	"testing"

	"example.com/m/internal/testkit/relaytest"
	"example.com/m/pkg/peers/peerstest"
	"example.com/m/test/e2e/harness"
)

func TestA(t *testing.T) {
	helperOne()
	_ = harness.TopoRelay()
	_ = relaytest.Run
	_ = peerstest.SocketPath
}
`,
		"test/e2e/system/b_test.go": `//go:build e2e

package e2e

import "testing"

func TestB(t *testing.T) {}
`,
		"test/e2e/system/helper_test.go": `//go:build e2e

package e2e

func helperOne() {}
`,
		"test/e2e/system/main_test.go": `//go:build e2e

package e2e

import "testing"

func TestMain(m *testing.M) {}
`,
	}
}

// e2eFilesInputs builds inputs with an index over tree.
func e2eFilesInputs(t *testing.T, tree string, paths []string) *inputs {
	t.Helper()
	idx, err := buildE2EIndex(tree)
	if err != nil {
		t.Fatalf("buildE2EIndex: %v", err)
	}
	return &inputs{
		tree:     tree,
		module:   "example.com/m",
		changes:  &changeSet{paths: paths},
		byDir:    map[string]*pkgInfo{},
		byImport: map[string]string{},
		e2e:      idx,
	}
}

// TestE2EFileChangedTestFile checks that a changed e2e test file gives its own
// tests and not those of an untouched file.
func TestE2EFileChangedTestFile(t *testing.T) {
	tree := writeTree(t, e2eFilesTree())
	in := e2eFilesInputs(t, tree, []string{"test/e2e/system/a_test.go"})
	s := newSuggestion("a", "b")
	addE2EFiles(in, s)
	got := s.Format()
	if !strings.Contains(got, "e2e ./test/e2e/system TestA ") {
		t.Fatalf("TestA not selected:\n%s", got)
	}
	if strings.Contains(got, "TestB") {
		t.Fatalf("untouched TestB selected:\n%s", got)
	}
}

// TestE2EFileHelperSelectsReachingTests checks that a changed helper file
// selects only the tests that reach it.
func TestE2EFileHelperSelectsReachingTests(t *testing.T) {
	tree := writeTree(t, e2eFilesTree())
	in := e2eFilesInputs(t, tree, []string{"test/e2e/system/helper_test.go"})
	s := newSuggestion("a", "b")
	addE2EFiles(in, s)
	got := s.Format()
	if !strings.Contains(got, "TestA") {
		t.Fatalf("TestA not selected:\n%s", got)
	}
	if strings.Contains(got, "TestB") {
		t.Fatalf("TestB does not reach the helper but was selected:\n%s", got)
	}
}

// TestE2EFileTestMainWholePackage checks that a changed TestMain file selects
// the whole package.
func TestE2EFileTestMainWholePackage(t *testing.T) {
	tree := writeTree(t, e2eFilesTree())
	in := e2eFilesInputs(t, tree, []string{"test/e2e/system/main_test.go"})
	s := newSuggestion("a", "b")
	addE2EFiles(in, s)
	got := s.Format()
	if !strings.Contains(got, "e2e ./test/e2e/system #") {
		t.Fatalf("whole package not selected:\n%s", got)
	}
}

// TestTestkitChangeSelectsImporters checks that a changed testkit package
// selects the scenario tests that import it.
func TestTestkitChangeSelectsImporters(t *testing.T) {
	tree := writeTree(t, e2eFilesTree())
	in := e2eFilesInputs(t, tree, []string{"internal/testkit/relaytest/run.go"})
	s := newSuggestion("a", "b")
	addE2EFiles(in, s)
	got := s.Format()
	if !strings.Contains(got, "TestA") {
		t.Fatalf("importer's test not selected:\n%s", got)
	}
	if strings.Contains(got, "TestB") {
		t.Fatalf("non-importer's test selected:\n%s", got)
	}
}

// TestPeerstestChangeSelectsImporters checks that a changed peerstest file
// selects the scenario tests that import it.
func TestPeerstestChangeSelectsImporters(t *testing.T) {
	tree := writeTree(t, e2eFilesTree())
	in := e2eFilesInputs(t, tree, []string{"pkg/peers/peerstest/agent.go"})
	s := newSuggestion("a", "b")
	addE2EFiles(in, s)
	got := s.Format()
	if !strings.Contains(got, "TestA") {
		t.Fatalf("importer's test not selected:\n%s", got)
	}
	if strings.Contains(got, "TestB") {
		t.Fatalf("non-importer's test selected:\n%s", got)
	}
}

// TestTopologyChangeSelectsUsers checks that a changed compose topology file
// selects the tests that use a topology naming it.
func TestTopologyChangeSelectsUsers(t *testing.T) {
	tree := writeTree(t, e2eFilesTree())
	in := e2eFilesInputs(t, tree, []string{"test/e2e/compose/relay.yaml"})
	s := newSuggestion("a", "b")
	addE2EFiles(in, s)
	got := s.Format()
	if !strings.Contains(got, "TestA") {
		t.Fatalf("topology user's test not selected:\n%s", got)
	}
	if strings.Contains(got, "TestB") {
		t.Fatalf("test that uses no topology selected:\n%s", got)
	}
}

// TestTopologyUnmappedComposeComment checks that a compose file no topology
// names gets a comment.
func TestTopologyUnmappedComposeComment(t *testing.T) {
	tree := writeTree(t, e2eFilesTree())
	in := e2eFilesInputs(t, tree, []string{"test/e2e/compose/other.yaml"})
	s := newSuggestion("a", "b")
	addE2EFiles(in, s)
	if got := s.Format(); !strings.Contains(got, "# no rule maps test/e2e/compose/other.yaml") {
		t.Fatalf("no comment for an unmapped compose file:\n%s", got)
	}
}

// TestE2EFileDeletedGivesNothing checks that a deleted e2e test file gives no
// entry.
func TestE2EFileDeletedGivesNothing(t *testing.T) {
	tree := writeTree(t, e2eFilesTree())
	in := e2eFilesInputs(t, tree, []string{"test/e2e/system/gone_test.go"})
	s := newSuggestion("a", "b")
	addE2EFiles(in, s)
	if got := s.Format(); strings.Contains(got, "e2e ") {
		t.Fatalf("deleted file selected tests:\n%s", got)
	}
}

// TestE2EFileDeletedTestMainSelectsPackage checks that a TestMain file deleted
// at head is classified by its content at base, so its package still gets an
// e2e entry.
func TestE2EFileDeletedTestMainSelectsPackage(t *testing.T) {
	repo := newGitRepo(t)
	for rel, body := range e2eFilesTree() {
		writeFile(t, repo, rel, body)
	}
	base := commit(t, repo, "base")
	if err := os.Remove(filepath.Join(repo, filepath.FromSlash("test/e2e/system/main_test.go"))); err != nil {
		t.Fatalf("remove fixture file: %v", err)
	}
	head := commit(t, repo, "delete the TestMain file")
	tree, err := exportTree(repo, head)
	if err != nil {
		t.Fatalf("exportTree: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tree) })
	idx, err := buildE2EIndex(tree)
	if err != nil {
		t.Fatalf("buildE2EIndex: %v", err)
	}
	in := &inputs{
		repo:     repo,
		module:   "example.com/m",
		changes:  &changeSet{base: base, head: head, paths: []string{"test/e2e/system/main_test.go"}},
		tree:     tree,
		byDir:    map[string]*pkgInfo{},
		byImport: map[string]string{},
		e2e:      idx,
	}
	s := newSuggestion(base, head)
	addE2EFiles(in, s)
	got := s.Format()
	if !strings.Contains(got, "e2e ./test/e2e/system # deleted end-to-end TestMain file test/e2e/system/main_test.go") {
		t.Fatalf("deleted TestMain file did not select its package:\n%s", got)
	}
}
