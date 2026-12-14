package main

import (
	"os"
	"path"
	"path/filepath"
	"strings"
)

// readerSpec is one entry a document or input file contributes.
type readerSpec struct {
	round Round
	pkg   string
	test  string // empty runs the whole package
}

// readerRule maps a path pattern to the entries its readers need. files lists
// end-to-end test files whose top-level tests the pattern selects.
type readerRule struct {
	pattern string
	specs   []readerSpec
	files   []string
}

// readerRules is the document and input-file reader table.
var readerRules = []readerRule{
	{
		pattern: "docs/site/content/*/docs/reference/cli.md",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./cmd/peers", test: "TestReferencePageCLI"},
			{round: UnitRound, pkg: "./cmd/peers", test: "TestReferencePageCLIFixtures"},
		},
	},
	{
		pattern: "docs/site/content/*/docs/reference/mcp-tools.md",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./internal/mcpserver", test: "TestReferencePageTools"},
			{round: UnitRound, pkg: "./internal/mcpserver", test: "TestReferencePageToolsFixtures"},
		},
	},
	{
		pattern: "docs/site/content/*/docs/reference/project-config.md",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./internal/adapter", test: "TestReferencePageProjectKeys"},
			{round: UnitRound, pkg: "./internal/adapter", test: "TestReferencePageProjectConfigYAMLKeys"},
			{round: UnitRound, pkg: "./internal/adapter", test: "TestReferencePageProjectKeyFixtures"},
		},
	},
	{
		pattern: "docs/site/content/*/docs/reference/configuration.md",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./internal/config", test: "TestReferencePageConfiguration"},
			{round: UnitRound, pkg: "./internal/config", test: "TestReferencePageConfigurationFixtures"},
		},
	},
	{
		pattern: "docs/site/content/*/docs/reference/relay-configuration.md",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./internal/relay", test: "TestReferencePageRelayConfiguration"},
			{round: UnitRound, pkg: "./internal/relay", test: "TestReferencePageRelayConfigurationFixtures"},
		},
	},
	{
		pattern: "docs/site/content/en/docs/reference/files.md",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./cmd/peers", test: "TestRelayStatusJSONRecordMembersMatchStatusRecordPage"},
		},
	},
	{
		pattern: "test/conformance/testdata/notice-quoting.json",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./pkg/peers/envelope", test: "TestNoticeQuotingVectors"},
		},
	},
	{
		pattern: "test/conformance/testdata/file-transfer-sealing.json",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./pkg/peers/internal/transfer", test: "TestSealingVectors"},
			{round: UnitRound, pkg: "./internal/testkit/transfertest", test: "TestSealingVectors"},
		},
	},
	{
		pattern: "docs/prd/features/**",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./scripts/check-requirement-tests"},
			{round: UnitRound, pkg: "./test/e2e/syscontainer", test: "TestRootGuardTree"},
		},
	},
	{
		pattern: "docs/site/content/*/docs/guides/run-relay.md",
		specs: []readerSpec{
			{round: E2ERound, pkg: "./test/e2e/relayreg", test: "TestREQRelay095_PerConnectionMemory"},
			{round: E2ERound, pkg: "./test/e2e/system", test: "TestREQRelay104_RemovedKeysInServiceStatus"},
		},
	},
	{
		pattern: "scripts/install.sh",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./scripts/installscript"},
			{round: UnitRound, pkg: "./scripts/remoteinstall"},
		},
		files: []string{
			"test/e2e/system/install_script_test.go",
			"test/e2e/system/remote_install_test.go",
			"test/e2e/system/admin_group_test.go",
			"test/e2e/system/install_no_service_manager_test.go",
			"test/e2e/system/self_update_test.go",
		},
	},
	{
		pattern: "scripts/remote-install.sh",
		specs: []readerSpec{
			{round: UnitRound, pkg: "./scripts/installscript"},
			{round: UnitRound, pkg: "./scripts/remoteinstall"},
		},
		files: []string{
			"test/e2e/system/install_script_test.go",
			"test/e2e/system/remote_install_test.go",
			"test/e2e/system/admin_group_test.go",
			"test/e2e/system/install_no_service_manager_test.go",
			"test/e2e/system/self_update_test.go",
		},
	},
}

// addReaders adds the entries the readers of a changed document or input file
// need, and returns the paths it consumed.
func addReaders(in *inputs, s *Suggestion) map[string]bool {
	consumed := map[string]bool{}
	for _, p := range in.changes.paths {
		for _, r := range readerRules {
			if !matchReader(r.pattern, p) {
				continue
			}
			consumed[p] = true
			reason := "document reader " + p
			for _, spec := range r.specs {
				if spec.test == "" {
					s.addPackage(spec.round, spec.pkg, reason)
				} else {
					s.addTest(spec.round, spec.pkg, spec.test, reason)
				}
			}
			for _, file := range r.files {
				names, err := helperReachedTests(in, file)
				if err != nil {
					continue
				}
				pkg := "./" + path.Dir(file)
				for _, name := range names {
					s.addTest(E2ERound, pkg, name, reason)
				}
			}
			break
		}
	}
	return consumed
}

// matchReader reports whether path p matches a reader pattern, where "*"
// matches one segment and a trailing "/**" matches every path under the prefix.
func matchReader(pattern, p string) bool {
	if strings.HasSuffix(pattern, "/**") {
		return strings.HasPrefix(p, strings.TrimSuffix(pattern, "**"))
	}
	ps := strings.Split(pattern, "/")
	qs := strings.Split(p, "/")
	if len(ps) != len(qs) {
		return false
	}
	for i := range ps {
		if ps[i] != "*" && ps[i] != qs[i] {
			return false
		}
	}
	return true
}

// hasReferenceRow reports whether a reference page has a reader rule.
func hasReferenceRow(page string) bool {
	for _, r := range readerRules {
		if !strings.Contains(r.pattern, "/docs/reference/") {
			continue
		}
		if strings.TrimSuffix(path.Base(r.pattern), ".md") == page {
			return true
		}
	}
	return false
}

// topLevelTestNames returns the top-level Test functions of a Go file, without
// TestMain.
func topLevelTestNames(tree, rel string) ([]string, error) {
	names, err := topLevelNames(tree, rel)
	if err != nil {
		return nil, err
	}
	var tests []string
	for _, name := range names {
		if strings.HasPrefix(name, "Test") && name != "TestMain" {
			tests = append(tests, name)
		}
	}
	return tests, nil
}

// testDeclaredInDir reports whether a _test.go file directly in dir declares a
// top-level function named name.
func testDeclaredInDir(tree, dir, name string) bool {
	entries, err := os.ReadDir(filepath.Join(tree, filepath.FromSlash(dir)))
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		names, err := topLevelNames(tree, path.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		if containsString(names, name) {
			return true
		}
	}
	return false
}
