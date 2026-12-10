package main

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// fullRule is one forced-full path pattern: a prefix, an exact path or the
// protobuf rule, with the reason it forces the full suite.
type fullRule struct {
	pattern string
	reason  string
	match   func(p, tree string) bool
}

// exact matches one repository path.
func exact(p string) func(string, string) bool {
	return func(q, _ string) bool { return q == p }
}

// within matches every path under dir, given with its trailing slash.
func within(dir string) func(string, string) bool {
	return func(q, _ string) bool { return strings.HasPrefix(q, dir) }
}

// fullRules is the forced-full path table. A change to any matching path makes
// the segment run the full suite, so no scope entry is suggested.
var fullRules = []fullRule{
	{"Makefile", "the make targets and their flags", exact("Makefile")},
	{"go.mod", "the module graph", exact("go.mod")},
	{"go.sum", "the module graph", exact("go.sum")},
	{".golangci.yml", "the lint configuration", exact(".golangci.yml")},
	{"buf.yaml", "the protobuf generation configuration", exact("buf.yaml")},
	{"buf.gen.yaml", "the protobuf generation configuration", exact("buf.gen.yaml")},
	{"third_party/**", "vendored dependency source", within("third_party/")},
	{".github/workflows/**", "CI workflows", within(".github/workflows/")},
	{".github/actions/**", "CI actions", within(".github/actions/")},
	{"**/*.proto", "protobuf definitions and their generated packages", protoMatch},
	{"test/e2e/harness/**", "the end-to-end harness", within("test/e2e/harness/")},
	{"test/e2e/node/**", "the end-to-end node driver", within("test/e2e/node/")},
	{"test/e2e/syscontainer/**", "the end-to-end system container driver", within("test/e2e/syscontainer/")},
	{"test/e2e/ctl/**", "the end-to-end control client", within("test/e2e/ctl/")},
	{"test/e2e/cmd/e2e-node/**", "the end-to-end node program", within("test/e2e/cmd/e2e-node/")},
	{"test/e2e/fakepeer/**", "the end-to-end fake peer", within("test/e2e/fakepeer/")},
	{"test/e2e/compose/Dockerfile", "a shared container image", exact("test/e2e/compose/Dockerfile")},
	{"test/e2e/compose/account/**", "a shared container image", within("test/e2e/compose/account/")},
	{"test/e2e/compose/system/**", "a shared container image", within("test/e2e/compose/system/")},
	{"internal/testkit/socktest/**", "shared test support built into the harness", within("internal/testkit/socktest/")},
	{"pkg/peers/peerstest/socket.go", "shared test support built into the harness", exact("pkg/peers/peerstest/socket.go")},
	{"internal/testkit/ptytest/**", "shared test support built into the harness", within("internal/testkit/ptytest/")},
	{"scripts/testreport/**", "a script a gate runs", within("scripts/testreport/")},
	{"scripts/tempdir-run/**", "a script a gate runs", within("scripts/tempdir-run/")},
	{"scripts/check-tmpdir/**", "a script a gate runs", within("scripts/check-tmpdir/")},
	{"scripts/coverreport/**", "a script a gate runs", within("scripts/coverreport/")},
	{"scripts/e2e-shards/*.go", "a script a gate runs", e2eShardsGo},
	{"internal/netdial/dialproxy_testenv.go", "a testenv hook the harness depends on", exact("internal/netdial/dialproxy_testenv.go")},
	{"internal/config/routes_netdir_testenv_linux.go", "a testenv hook the harness depends on", exact("internal/config/routes_netdir_testenv_linux.go")},
	{"scripts/test-scope/**", "the scope tools", within("scripts/test-scope/")},
	{"scripts/scope-suggest/**", "the scope tools", within("scripts/scope-suggest/")},
}

// protoMatch matches a .proto file and every file in a directory that holds one
// at tree.
func protoMatch(p, tree string) bool {
	if strings.HasSuffix(p, ".proto") {
		return true
	}
	return dirHoldsProto(tree, path.Dir(p))
}

// dirHoldsProto reports whether dir in tree directly holds a .proto file.
func dirHoldsProto(tree, dir string) bool {
	entries, err := os.ReadDir(filepath.Join(tree, filepath.FromSlash(dir)))
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".proto") {
			return true
		}
	}
	return false
}

// e2eShardsGo matches the Go files of scripts/e2e-shards, not its .txt tables.
func e2eShardsGo(p, _ string) bool {
	return strings.HasPrefix(p, "scripts/e2e-shards/") && strings.HasSuffix(p, ".go")
}

// fullPattern returns the pattern of the first forced-full rule that matches p,
// and the empty string when none does.
func fullPattern(p, tree string) string {
	for _, r := range fullRules {
		if r.match(p, tree) {
			return r.pattern
		}
	}
	return ""
}

// listFullTable returns the forced-full table, one pattern and reason per line.
func listFullTable() string {
	var b strings.Builder
	for _, r := range fullRules {
		fmt.Fprintf(&b, "%-50s %s\n", r.pattern, r.reason)
	}
	return b.String()
}
