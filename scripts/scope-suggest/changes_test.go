package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestExitUnknownRevision checks that an unknown revision exits 2 with one line
// on standard error.
func TestExitUnknownRevision(t *testing.T) {
	dir := newGitRepo(t)
	for rel, body := range fixtureModule() {
		writeFile(t, dir, rel, body)
	}
	commit(t, dir, "one")
	code, stdout, stderr := runTool(t, dir, "-base", "nosuchrev", "-head", "HEAD")
	if code != 2 || stdout != "" {
		t.Fatalf("exit = %d, stdout = %q, want exit 2 and empty stdout", code, stdout)
	}
	if strings.Count(strings.TrimSuffix(stderr, "\n"), "\n") != 0 {
		t.Fatalf("stderr is not one line: %q", stderr)
	}
}

// TestChangeRenamedFileShowsBothPaths checks that a rename appears as a
// deletion and an addition.
func TestChangeRenamedFileShowsBothPaths(t *testing.T) {
	dir := newGitRepo(t)
	for rel, body := range fixtureModule() {
		writeFile(t, dir, rel, body)
	}
	writeFile(t, dir, "pkg/b/old_test.go", "package b\n\nimport \"testing\"\n\nfunc TestOld(t *testing.T) {}\n")
	base := commit(t, dir, "one")
	gitCmd(t, dir, "mv", "pkg/b/old_test.go", "pkg/b/new_test.go")
	head := commit(t, dir, "rename")
	code, stdout, stderr := runTool(t, dir, "-base", base, "-head", head)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr)
	}
	if !strings.Contains(stdout, "pkg/b/old_test.go") || !strings.Contains(stdout, "pkg/b/new_test.go") {
		t.Fatalf("output omits a rename side:\n%s", stdout)
	}
}

// TestHeadTreeReadNotWorkingTree checks that the rules read the tree at head even
// when the working tree holds an uncommitted change.
func TestHeadTreeReadNotWorkingTree(t *testing.T) {
	dir := newGitRepo(t)
	for rel, body := range fixtureModule() {
		writeFile(t, dir, rel, body)
	}
	writeFile(t, dir, "pkg/pb/p.proto", "syntax = \"proto3\";\n")
	writeFile(t, dir, "pkg/pb/p.pb.go", "package pb\n")
	base := commit(t, dir, "one")
	writeFile(t, dir, "pkg/pb/p.pb.go", "package pb\n\n// changed\n")
	head := commit(t, dir, "two")
	// Remove the proto from the working tree only; it stays in head's tree.
	if err := os.Remove(filepath.Join(dir, "pkg/pb/p.proto")); err != nil {
		t.Fatalf("remove proto: %v", err)
	}
	code, stdout, stderr := runTool(t, dir, "-base", base, "-head", head)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr)
	}
	if !strings.Contains(stdout, "full # ") {
		t.Fatalf("head tree not read:\n%s", stdout)
	}
}

// TestExitGoListFailure checks that a module graph the local cache cannot
// satisfy is an error.
func TestExitGoListFailure(t *testing.T) {
	dir := newGitRepo(t)
	writeFile(t, dir, "go.mod", "module example.com/missing\n\ngo 1.21\n\nrequire example.com/absent v0.0.1\n")
	writeFile(t, dir, "main.go", "package main\n\nimport _ \"example.com/absent\"\n\nfunc main() {}\n")
	base := commit(t, dir, "one")
	writeFile(t, dir, "main.go", "package main\n\nimport _ \"example.com/absent\"\n\nfunc main() {}\n\n// x\n")
	head := commit(t, dir, "two")
	code, _, stderr := runTool(t, dir, "-base", base, "-head", head)
	if code != 2 {
		t.Fatalf("exit = %d, stderr = %q, want 2", code, stderr)
	}
}

// TestExitLeavesNoTemporaryTree checks that a run removes its exported tree.
func TestExitLeavesNoTemporaryTree(t *testing.T) {
	dir := newGitRepo(t)
	for rel, body := range fixtureModule() {
		writeFile(t, dir, rel, body)
	}
	base := commit(t, dir, "one")
	writeFile(t, dir, "pkg/a/a.go", "package a\n\nfunc A() int { return 3 }\n")
	head := commit(t, dir, "two")
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	code, _, stderr := runTool(t, dir, "-base", base, "-head", head)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr)
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatalf("read TMPDIR: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "scope-suggest-") {
			t.Fatalf("temporary tree %q was left behind", entry.Name())
		}
	}
}

// shortTimeout sets commandTimeout to a short duration for the test, restoring
// it when the test ends.
func shortTimeout(t *testing.T) {
	t.Helper()
	old := commandTimeout
	commandTimeout = 100 * time.Millisecond
	t.Cleanup(func() { commandTimeout = old })
}

// fakeCommand writes an executable named name that sleeps in place, so a
// command started from it exceeds a short timeout without leaving a child
// holding its output pipe open.
func fakeCommand(t *testing.T, dir, name string) {
	t.Helper()
	body := "#!/bin/sh\nexec sleep 30\n"
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
		t.Fatalf("write fake %s: %v", name, err)
	}
}

// TestRunGitTimeout checks that a hung git command is a timeout error.
func TestRunGitTimeout(t *testing.T) {
	shortTimeout(t)
	dir := t.TempDir()
	fakeCommand(t, dir, "git")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	_, err := runGit(t.TempDir(), "rev-parse", "HEAD")
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("runGit error = %v, want a timeout", err)
	}
}

// TestRunGitWaitDelay checks that runGit returns once the wait delay passes even
// when a descendant of the command still holds the output pipe open.
func TestRunGitWaitDelay(t *testing.T) {
	oldDelay := commandWaitDelay
	commandWaitDelay = 200 * time.Millisecond
	t.Cleanup(func() { commandWaitDelay = oldDelay })
	dir := t.TempDir()
	body := "#!/bin/sh\nsleep 3 &\nexit 0\n"
	p := filepath.Join(dir, "git")
	if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
		t.Fatalf("write fake git: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	start := time.Now()
	_, err := runGit(t.TempDir(), "rev-parse", "HEAD")
	if err == nil {
		t.Fatalf("runGit returned no error although a descendant held the output pipe")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("runGit waited %s on the output pipe", elapsed)
	}
}

// TestGoListTimeout checks that a hung go list command is a timeout error.
func TestGoListTimeout(t *testing.T) {
	shortTimeout(t)
	dir := t.TempDir()
	fakeCommand(t, dir, "go")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	_, err := goList(t.TempDir(), "-e", "-json", "./...")
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("goList error = %v, want a timeout", err)
	}
}

// TestTimeoutExitsTwoAndRemovesTree checks that a go list timeout exits 2 with
// one line after the exported tree was removed.
func TestTimeoutExitsTwoAndRemovesTree(t *testing.T) {
	dir := newGitRepo(t)
	for rel, body := range fixtureModule() {
		writeFile(t, dir, rel, body)
	}
	base := commit(t, dir, "one")
	writeFile(t, dir, "pkg/a/a.go", "package a\n\nfunc A() int { return 4 }\n")
	head := commit(t, dir, "two")
	fakeDir := t.TempDir()
	fakeCommand(t, fakeDir, "go")
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	// The tree is exported by a real git archive, so the timeout must cover it;
	// the fake go list sleeps far longer and is the command that times out.
	oldTimeout := commandTimeout
	commandTimeout = 2 * time.Second
	t.Cleanup(func() { commandTimeout = oldTimeout })
	code, stdout, stderr := runTool(t, dir, "-base", base, "-head", head)
	if code != 2 || stdout != "" {
		t.Fatalf("exit = %d, stdout = %q, want exit 2", code, stdout)
	}
	if strings.Count(strings.TrimSuffix(stderr, "\n"), "\n") != 0 {
		t.Fatalf("stderr is not one line: %q", stderr)
	}
	if !strings.Contains(stderr, "timed out") || !strings.Contains(stderr, "go list") {
		t.Fatalf("stderr = %q, want a go list timeout", stderr)
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatalf("read TMPDIR: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "scope-suggest-") {
			t.Fatalf("temporary tree %q was left behind", entry.Name())
		}
	}
}
