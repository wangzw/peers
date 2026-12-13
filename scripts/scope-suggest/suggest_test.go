package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// assemblyFixture returns the files of the fixture repository used by the
// assembly tests.
func assemblyFixture() map[string]string {
	return map[string]string{
		"go.mod":                                    "module example.com/fixture\n\ngo 1.21\n",
		"internal/broker/broker.go":                 "package broker\n\nfunc Run() {}\n",
		"internal/broker/broker_test.go":            "package broker\n\nimport \"testing\"\n\nfunc TestUnitBroker(t *testing.T) {}\n",
		"internal/chat/chat.go":                     "package chat\n",
		"internal/netdial/dial.go":                  "package netdial\n",
		"pkg/relay/relay.go":                        "package relay\n",
		"test/e2e/broker_test.go":                   "//go:build e2e\n\npackage e2e\n\nimport \"testing\"\n\nfunc TestREQBrokerConfig039_X(t *testing.T) {}\n",
		"test/e2e/relay_test.go":                    "//go:build e2e\n\npackage e2e\n\nimport \"testing\"\n\nfunc TestREQRelay095_PerConnectionMemory(t *testing.T) {}\n",
		"test/e2e/system/relay_test.go":             "//go:build e2e\n\npackage e2e\n\nimport \"testing\"\n\nfunc TestREQRelay104_RemovedKeysInServiceStatus(t *testing.T) {}\n",
		"docs/design/README.md":                     "| Module | Document |\n|---|---|\n| `broker` | [broker](modules/design-broker.md) |\n| `relayserver` | [relayserver](modules/design-relayserver.md) |\n",
		"docs/design/modules/design-broker.md":      "Ids `REQ-broker-config-039` and `REQ-broker-095`.\n",
		"docs/design/modules/design-relayserver.md": "`REQ-relay-001`\n",
		"docs/prd/features/prd-broker.md": `### REQ-broker-config-039

- **E2E test**: ` + "`test/e2e/broker_test.go` `TestREQBrokerConfig039_X`" + `

### REQ-broker-095

- **E2E test**: ` + "`test/e2e/relay_test.go` `TestREQRelay095_PerConnectionMemory`" + `
`,
		"docs/site/content/en/docs/guides/run-relay.md": "Run the relay.\n",
		"Makefile":  "all:\n\t@true\n",
		"README.md": "# fixture\n",
	}
}

// fixtureRepo writes the fixture and commits it, returning the repository and
// the base commit.
func fixtureRepo(t *testing.T) (string, string) {
	t.Helper()
	dir := newGitRepo(t)
	for rel, body := range assemblyFixture() {
		writeFile(t, dir, rel, body)
	}
	return dir, commit(t, dir, "base")
}

// TestAssemblyForcedFull checks that a forced-full change gives only the full
// line.
func TestAssemblyForcedFull(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "Makefile", "all:\n\t@echo changed\n")
	head := commit(t, dir, "makefile")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[1], "full # Makefile matches Makefile") {
		t.Fatalf("forced-full output = %q", text)
	}
}

// TestAssemblyForcedFullBeforeGoList checks that a forced-full change whose
// module graph the local cache cannot satisfy still writes the full line, since
// the full decision comes before any go list.
func TestAssemblyForcedFullBeforeGoList(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "go.mod", "module example.com/fixture\n\ngo 1.21\n\nrequire example.com/absent v0.0.0\n")
	writeFile(t, dir, "internal/chat/chat.go", "package chat\n\nimport _ \"example.com/absent\"\n")
	head := commit(t, dir, "gomod")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[1], "full # go.mod matches go.mod") {
		t.Fatalf("forced-full output = %q", text)
	}
}

// TestAssemblySinglePackage checks that a single-package change gives its unit
// closure and its requirement tests.
func TestAssemblySinglePackage(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "internal/broker/broker.go", "package broker\n\nfunc Run() { _ = 1 }\n")
	head := commit(t, dir, "broker")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	for _, want := range []string{
		"unit ./internal/broker #",
		"e2e ./test/e2e TestREQBrokerConfig039_X",
		"e2e ./test/e2e TestREQRelay095_PerConnectionMemory",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("output lacks %q:\n%s", want, text)
		}
	}
}

// TestAssemblyDocsOnly checks that a design-document change selects no e2e
// test, is accounted by docs-check, and writes none since it reaches no test.
func TestAssemblyDocsOnly(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "docs/design/modules/design-broker.md", "Ids `REQ-broker-config-039` and `REQ-broker-095`, revised.\n")
	head := commit(t, dir, "docs")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	if strings.Contains(text, "e2e ") || strings.Contains(text, "unit ") {
		t.Fatalf("docs-only diff selects a test:\n%s", text)
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) < 2 || lines[1] != "none" {
		t.Fatalf("docs-only diff does not write none:\n%s", text)
	}
	if !strings.Contains(text, "docs-check: docs/design/modules/design-broker.md") {
		t.Fatalf("docs path not accounted:\n%s", text)
	}
}

// TestAssemblyRunRelay checks that a run-relay guide change selects its two e2e
// tests.
func TestAssemblyRunRelay(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "docs/site/content/en/docs/guides/run-relay.md", "Run the relay carefully.\n")
	head := commit(t, dir, "guide")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	for _, want := range []string{
		"e2e ./test/e2e/relayreg TestREQRelay095_PerConnectionMemory",
		"e2e ./test/e2e/system TestREQRelay104_RemovedKeysInServiceStatus",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("output lacks %q:\n%s", want, text)
		}
	}
}

// TestAssemblyEveryPathAccounted checks that every changed path appears in a
// reason or a comment.
func TestAssemblyEveryPathAccounted(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "internal/broker/broker.go", "package broker\n\nfunc Run() { _ = 2 }\n")
	writeFile(t, dir, "internal/chat/chat.go", "package chat\n\n// changed\n")
	writeFile(t, dir, "README.md", "# fixture changed\n")
	writeFile(t, dir, "test/e2e/compose/other.yaml", "services: {}\n")
	writeFile(t, dir, "scripts/e2e-shards/e2e-shards.txt", "# shard table\n")
	writeFile(t, dir, "docs/prd/features/prd-broker.md", "### REQ-broker-config-039\n\n- **E2E test**: Not implemented\n")
	head := commit(t, dir, "mix")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	for _, p := range []string{
		"internal/broker/broker.go",
		"internal/chat/chat.go",
		"README.md",
		"test/e2e/compose/other.yaml",
		"scripts/e2e-shards/e2e-shards.txt",
		"docs/prd/features/prd-broker.md",
	} {
		if !strings.Contains(text, p) {
			t.Errorf("path %q is not accounted for:\n%s", p, text)
		}
	}
}

// TestAssemblySuffixPathsAccounted checks that a changed root README.md is
// accounted for even though an entry's reason names cmd/peers/README.md, which
// ends the same way.
func TestAssemblySuffixPathsAccounted(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "cmd/peers/peers.go", "package main\n\nfunc main() {}\n")
	writeFile(t, dir, "cmd/peers/peers_test.go", "package main\n\nimport \"testing\"\n\nfunc TestMainPackage(t *testing.T) {}\n")
	writeFile(t, dir, "cmd/peers/README.md", "# peers\n")
	writeFile(t, dir, "README.md", "# fixture changed\n")
	head := commit(t, dir, "readmes")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	if !strings.Contains(text, "test deps include changed package cmd/peers (cmd/peers/README.md") {
		t.Fatalf("the reason does not name cmd/peers/README.md:\n%s", text)
	}
	if !strings.Contains(text, "no rule maps README.md") {
		t.Fatalf("root README.md is not accounted for by its whole path:\n%s", text)
	}
}

// TestConformancePathSuggestions checks that a changed path under
// test/conformance/ asks for the conformance suite.
func TestConformancePathSuggestions(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "test/conformance/testdata/names.json", "[{\"name\":\"worker\",\"error\":\"\"}]\n")
	head := commit(t, dir, "conformance vectors")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	if !strings.Contains(text, "make test-conformance: test/conformance/testdata/names.json") {
		t.Fatalf("a changed conformance path does not ask for the suite:\n%s", text)
	}
}

// TestPythonSDKPathSuggestions checks that a changed path under sdk/python/
// asks for the SDK's checks and the Python conformance leg, and that a path
// elsewhere keeps its own line.
func TestPythonSDKPathSuggestions(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "sdk/python/src/peers/thing.py", "value = 1\n")
	writeFile(t, dir, "sdk/python/tests/test_thing.py", "value = 1\n")
	writeFile(t, dir, "README.md", "# fixture changed\n")
	head := commit(t, dir, "python sdk")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	for _, want := range []string{
		"make sdk-check",
		"make test-conformance CONFORMANCE_LANGUAGES=python",
		"sdk/python/src/peers/thing.py",
		"sdk/python/tests/test_thing.py",
		"no rule maps README.md",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the suggestion does not name %q:\n%s", want, text)
		}
	}
}

// TestTypeScriptSDKPathSuggestions checks that a changed path under
// sdk/typescript/ asks for the SDK's checks and the TypeScript conformance leg,
// and that a path elsewhere keeps its own line.
func TestTypeScriptSDKPathSuggestions(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "sdk/typescript/src/thing.ts", "export const value = 1;\n")
	writeFile(t, dir, "sdk/typescript/test/thing.test.ts", "test('thing', () => {});\n")
	writeFile(t, dir, "README.md", "# fixture changed\n")
	head := commit(t, dir, "typescript sdk")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	for _, want := range []string{
		"make sdk-check",
		"make test-conformance CONFORMANCE_LANGUAGES=typescript",
		"sdk/typescript/src/thing.ts",
		"sdk/typescript/test/thing.test.ts",
		"no rule maps README.md",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the suggestion does not name %q:\n%s", want, text)
		}
	}
}

// TestAssemblyDeterministic checks that two runs over the same diff give
// identical output.
func TestAssemblyDeterministic(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "internal/broker/broker.go", "package broker\n\nfunc Run() { _ = 3 }\n")
	head := commit(t, dir, "broker")
	first, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	second, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	if first != second {
		t.Fatalf("two runs differ:\n%s\n---\n%s", first, second)
	}
}

// exportHead exports the tree at rev for the scope reader to resolve packages
// in, removing it when the test ends.
func exportHead(t *testing.T, repo, rev string) string {
	t.Helper()
	tree, err := exportTree(repo, rev)
	if err != nil {
		t.Fatalf("export tree: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tree) })
	return tree
}

// runScopeReader builds the test-scope reader from the project module and runs
// it in its checking mode over the scope text, with tree as the module whose
// packages and tests it resolves. The reader is built in the project module so
// its own imports resolve there; it lists packages in tree.
func runScopeReader(t *testing.T, tree, scopeText string) (int, string) {
	t.Helper()
	root := repoRoot(t)
	bin := filepath.Join(t.TempDir(), "test-scope")
	buildCtx, buildCancel := context.WithTimeout(context.Background(), commandTimeout)
	defer buildCancel()
	build := exec.CommandContext(buildCtx, "go", "build", "-o", bin, "./scripts/test-scope")
	build.Dir = root
	build.WaitDelay = commandWaitDelay
	build.Env = append(os.Environ(), "GOTOOLCHAIN=local", "GOPROXY=off", "GOFLAGS=-mod=readonly")
	if out, err := build.CombinedOutput(); err != nil {
		if buildCtx.Err() == context.DeadlineExceeded {
			t.Fatalf("build scope reader: timed out after %s", commandTimeout)
		}
		t.Fatalf("build scope reader: %v\n%s", err, out)
	}
	scopePath := filepath.Join(t.TempDir(), "scope.txt")
	if err := os.WriteFile(scopePath, []byte(scopeText), 0o644); err != nil {
		t.Fatalf("write scope: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-check", "-scope", scopePath)
	cmd.Dir = tree
	cmd.WaitDelay = commandWaitDelay
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local", "GOPROXY=off", "GOFLAGS=-mod=readonly")
	out, err := cmd.CombinedOutput()
	if err == nil {
		return 0, string(out)
	}
	if ctx.Err() == context.DeadlineExceeded {
		t.Fatalf("run scope reader: timed out after %s", commandTimeout)
	}
	if exitErr, ok := err.(*exec.ExitError); ok {
		return exitErr.ExitCode(), string(out)
	}
	t.Fatalf("run scope reader: %v\n%s", err, out)
	return 0, ""
}

// TestCrossCheckScopeReader checks that the scope reader accepts the scope
// written for a change set that yields unit and e2e entries.
func TestCrossCheckScopeReader(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "internal/broker/broker.go", "package broker\n\nfunc Run() { _ = 4 }\n")
	head := commit(t, dir, "broker")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	if !strings.Contains(text, "unit ./internal/broker") || !strings.Contains(text, "e2e ./test/e2e ") {
		t.Fatalf("the change set yields no unit and e2e entries:\n%s", text)
	}
	code, out := runScopeReader(t, exportHead(t, dir, head), text)
	if code != 0 {
		t.Fatalf("scope reader refused the scope (exit %d):\n%s\n--- scope ---\n%s", code, out, text)
	}
}

// TestCrossCheckScopeReaderNone checks that the scope reader accepts the none
// line the tool writes for a docs-only diff.
func TestCrossCheckScopeReaderNone(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "docs/design/modules/design-broker.md", "Ids `REQ-broker-config-039` and `REQ-broker-095`, revised.\n")
	head := commit(t, dir, "docs")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) < 2 || lines[1] != "none" {
		t.Fatalf("docs-only diff does not write none:\n%s", text)
	}
	code, out := runScopeReader(t, exportHead(t, dir, head), text)
	if code != 0 {
		t.Fatalf("scope reader refused the none scope (exit %d):\n%s\n--- scope ---\n%s", code, out, text)
	}
}

// TestCrossCheckScopeReaderRefusesFull checks that the scope reader refuses the
// full line the tool writes, since a full segment runs make check instead.
func TestCrossCheckScopeReaderRefusesFull(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "Makefile", "all:\n\t@echo changed\n")
	head := commit(t, dir, "makefile")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	if !strings.Contains(text, "\nfull # ") {
		t.Fatalf("the change set yields no full line:\n%s", text)
	}
	code, out := runScopeReader(t, exportHead(t, dir, head), text)
	if code == 0 || !strings.Contains(out, "full scope") {
		t.Fatalf("scope reader accepted or misread the full line (exit %d):\n%s\n--- scope ---\n%s", code, out, text)
	}
}
