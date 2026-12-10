package main

import (
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// TestFullTableRules checks that every forced-full rule matches a sample path
// and produces a full line naming that path and its pattern.
func TestFullTableRules(t *testing.T) {
	samples := map[string]string{
		"Makefile":                                       "Makefile",
		"go.mod":                                         "go.mod",
		"go.sum":                                         "go.sum",
		".golangci.yml":                                  ".golangci.yml",
		"buf.yaml":                                       "buf.yaml",
		"buf.gen.yaml":                                   "buf.gen.yaml",
		"third_party/**":                                 "third_party/x/y.go",
		".github/workflows/**":                           ".github/workflows/ci.yml",
		".github/actions/**":                             ".github/actions/x/action.yml",
		"**/*.proto":                                     "pkg/peers/localpb/local.proto",
		"test/e2e/harness/**":                            "test/e2e/harness/x.go",
		"test/e2e/node/**":                               "test/e2e/node/x.go",
		"test/e2e/syscontainer/**":                       "test/e2e/syscontainer/x.go",
		"test/e2e/ctl/**":                                "test/e2e/ctl/x.go",
		"test/e2e/cmd/e2e-node/**":                       "test/e2e/cmd/e2e-node/main.go",
		"test/e2e/fakepeer/**":                           "test/e2e/fakepeer/x.go",
		"test/e2e/compose/Dockerfile":                    "test/e2e/compose/Dockerfile",
		"test/e2e/compose/account/**":                    "test/e2e/compose/account/Dockerfile",
		"test/e2e/compose/system/**":                     "test/e2e/compose/system/Dockerfile",
		"internal/testkit/socktest/**":                   "internal/testkit/socktest/x.go",
		"pkg/peers/peerstest/socket.go":                  "pkg/peers/peerstest/socket.go",
		"internal/testkit/ptytest/**":                    "internal/testkit/ptytest/x.go",
		"scripts/testreport/**":                          "scripts/testreport/main.go",
		"scripts/tempdir-run/**":                         "scripts/tempdir-run/main.go",
		"scripts/check-tmpdir/**":                        "scripts/check-tmpdir/main.go",
		"scripts/coverreport/**":                         "scripts/coverreport/main.go",
		"scripts/e2e-shards/*.go":                        "scripts/e2e-shards/main.go",
		"internal/netdial/dialproxy_testenv.go":          "internal/netdial/dialproxy_testenv.go",
		"internal/config/routes_netdir_testenv_linux.go": "internal/config/routes_netdir_testenv_linux.go",
		"scripts/test-scope/**":                          "scripts/test-scope/main.go",
		"scripts/scope-suggest/**":                       "scripts/scope-suggest/main.go",
	}
	patterns := make([]string, 0, len(samples))
	for pattern := range samples {
		patterns = append(patterns, pattern)
	}
	sort.Strings(patterns)
	for _, pattern := range patterns {
		sample := samples[pattern]
		var rule *fullRule
		for i := range fullRules {
			if fullRules[i].pattern == pattern {
				rule = &fullRules[i]
				break
			}
		}
		if rule == nil {
			t.Errorf("no rule for sample %q (pattern %q)", sample, pattern)
			continue
		}
		if !rule.match(sample, "") {
			t.Errorf("rule %q does not match its sample %q", pattern, sample)
		}
		if got := fullPattern(sample, ""); got != pattern {
			t.Errorf("fullPattern(%q) = %q, want %q", sample, got, pattern)
		}
		s := newSuggestion("a", "b")
		s.addFull(sample + " matches " + pattern)
		if got, want := s.Format(), "# scope-suggest -base a -head b\nfull # "+sample+" matches "+pattern+"\n"; got != want {
			t.Errorf("full line = %q, want %q", got, want)
		}
	}
}

// TestFullSkipsShardTables checks that the e2e-shards .txt tables do not force
// the full suite.
func TestFullSkipsShardTables(t *testing.T) {
	for _, p := range []string{"scripts/e2e-shards/e2e-shards.txt", "scripts/e2e-shards/e2e-full-tier.txt"} {
		if pattern := fullPattern(p, ""); pattern != "" {
			t.Errorf("fullPattern(%q) = %q, want no match", p, pattern)
		}
	}
}

// TestFullProtoNeighbor checks that a file next to a .proto file forces the
// full suite.
func TestFullProtoNeighbor(t *testing.T) {
	tree := t.TempDir()
	writeFile(t, tree, "internal/x/pb/x.proto", "syntax = \"proto3\";\n")
	if pattern := fullPattern("internal/x/pb/x.pb.go", tree); pattern != "**/*.proto" {
		t.Fatalf("fullPattern = %q, want %q", pattern, "**/*.proto")
	}
	if pattern := fullPattern("internal/x/other.go", tree); pattern != "" {
		t.Fatalf("fullPattern = %q, want no match", pattern)
	}
}

// TestFullListPrintsEveryRow checks that -list-full prints each pattern.
func TestFullListPrintsEveryRow(t *testing.T) {
	table := listFullTable()
	for _, r := range fullRules {
		if !strings.Contains(table, r.pattern) {
			t.Errorf("-list-full omits %q", r.pattern)
		}
	}
}

// TestFullPatternsExistInTree checks that every forced-full pattern except the
// scope tools matches at least one file of the repository.
func TestFullPatternsExistInTree(t *testing.T) {
	root := repoRoot(t)
	var files []string
	err := filepath.WalkDir(root, func(p string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			base := entry.Name()
			if p != root && (strings.HasPrefix(base, ".") && base != ".github" || base == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	for _, r := range fullRules {
		if r.pattern == "scripts/test-scope/**" {
			continue
		}
		found := false
		for _, f := range files {
			if r.match(f, root) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("rule %q matches no existing file", r.pattern)
		}
	}
}
