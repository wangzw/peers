package main

import (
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
// test and is accounted by docs-check.
func TestAssemblyDocsOnly(t *testing.T) {
	dir, base := fixtureRepo(t)
	writeFile(t, dir, "docs/design/modules/design-broker.md", "Ids `REQ-broker-config-039` and `REQ-broker-095`, revised.\n")
	head := commit(t, dir, "docs")
	text, err := suggest(dir, base, head)
	if err != nil {
		t.Fatalf("suggest: %v", err)
	}
	if strings.Contains(text, "e2e ") {
		t.Fatalf("docs-only diff selects an e2e test:\n%s", text)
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
