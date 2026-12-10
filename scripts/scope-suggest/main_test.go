package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// repoRoot returns the module root above the test's working directory.
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod above the working directory")
		}
		dir = parent
	}
}

// writeFile writes one file under root, creating its directory.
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

// writeTree writes a tree of files under a temporary directory.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, body := range files {
		writeFile(t, root, rel, body)
	}
	return root
}

// newGitRepo initializes a fixture repository with a fixed identity and no
// dependence on the project repository's history or configuration.
func newGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_AUTHOR_NAME", "Scope Test")
	t.Setenv("GIT_AUTHOR_EMAIL", "scope@example.com")
	t.Setenv("GIT_COMMITTER_NAME", "Scope Test")
	t.Setenv("GIT_COMMITTER_EMAIL", "scope@example.com")
	t.Setenv("GIT_AUTHOR_DATE", "2026-01-01T00:00:00Z")
	t.Setenv("GIT_COMMITTER_DATE", "2026-01-01T00:00:00Z")
	gitCmd(t, dir, "init", "-q")
	return dir
}

// gitCmd runs a git command in dir and returns its output.
func gitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// commit stages everything in dir and commits it, returning the commit id.
func commit(t *testing.T, dir, msg string) string {
	t.Helper()
	gitCmd(t, dir, "add", "-A")
	gitCmd(t, dir, "commit", "-q", "-m", msg)
	return strings.TrimSpace(gitCmd(t, dir, "rev-parse", "HEAD"))
}

// runTool runs the tool and returns its exit code and streams.
func runTool(t *testing.T, dir string, args ...string) (int, string, string) {
	t.Helper()
	old, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("chdir %s: %v", dir, err)
	}
	defer func() {
		if err := os.Chdir(old); err != nil {
			t.Fatalf("chdir back: %v", err)
		}
	}()
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

// fixtureModule returns a minimal Go module tree body.
func fixtureModule() map[string]string {
	return map[string]string{
		"go.mod":                     "module example.com/fixture\n\ngo 1.21\n",
		"pkg/a/a.go":                 "package a\n\nfunc A() int { return 1 }\n",
		"pkg/b/b.go":                 "package b\n\nimport _ \"example.com/fixture/pkg/a\"\n",
		"pkg/b/b_test.go":            "package b\n\nimport \"testing\"\n\nfunc TestB(t *testing.T) {}\n",
		"docs/prd/features/prd-x.md": "### REQ-x-001\n\n- **E2E test**: Not implemented\n",
	}
}

// TestFlagUnknownExitsTwo checks that an unknown flag is a usage error.
func TestFlagUnknownExitsTwo(t *testing.T) {
	code, _, stderr := runTool(t, t.TempDir(), "-nope")
	if code != 2 {
		t.Fatalf("exit = %d, want 2", code)
	}
	if strings.Count(strings.TrimSuffix(stderr, "\n"), "\n") != 0 {
		t.Fatalf("stderr is not one line: %q", stderr)
	}
}

// TestFlagMissingRevisionsExitsTwo checks that -base and -head are required.
func TestFlagMissingRevisionsExitsTwo(t *testing.T) {
	code, _, stderr := runTool(t, t.TempDir(), "-base", "HEAD")
	if code != 2 || !strings.Contains(stderr, "required") {
		t.Fatalf("exit = %d, stderr = %q", code, stderr)
	}
}

// TestExitOTakesFile checks that -o writes the file and nothing to standard
// output.
func TestExitOTakesFile(t *testing.T) {
	dir := newGitRepo(t)
	for rel, body := range fixtureModule() {
		writeFile(t, dir, rel, body)
	}
	base := commit(t, dir, "one")
	writeFile(t, dir, "pkg/a/a.go", "package a\n\nfunc A() int { return 2 }\n")
	head := commit(t, dir, "two")
	out := filepath.Join(t.TempDir(), "scope.txt")
	code, stdout, stderr := runTool(t, dir, "-base", base, "-head", head, "-o", out)
	if code != 0 || stdout != "" {
		t.Fatalf("exit = %d, stdout = %q, stderr = %q", code, stdout, stderr)
	}
	body, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read scope: %v", err)
	}
	if !strings.HasPrefix(string(body), "# scope-suggest -base ") {
		t.Fatalf("scope file has no header:\n%s", body)
	}
}
