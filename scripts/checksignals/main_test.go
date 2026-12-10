package main

import (
	"os"
	"path/filepath"
	"testing"
)

// writeGo writes a Go source file at rel under root.
func writeGo(t *testing.T, root, rel, src string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
	}
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}

const killSrc = `package x

import "syscall"

func kill(p int) { _ = syscall.Kill(p, syscall.SIGTERM) }
`

// .workflow is gitignored but holds scratch copies of the repository, so a
// signal call under a .workflow directory is not reported.
func TestWorkflowDirectoryIsSkipped(t *testing.T) {
	root := t.TempDir()
	writeGo(t, root, ".workflow/scratch/copy/x.go", killSrc)

	if err := run(root); err != nil {
		t.Fatalf("run saw a signal call under .workflow: %v", err)
	}
}

// .tmp holds the gate's temporary directories, so a signal call a test's
// scratch copy carries is not reported.
func TestTmpDirectoryIsSkipped(t *testing.T) {
	root := t.TempDir()
	writeGo(t, root, ".tmp/tmp.123/TestSomething/001/x.go", killSrc)

	if err := run(root); err != nil {
		t.Fatalf("run saw a signal call under .tmp: %v", err)
	}
}

// TestViolationOutsideWorkflowIsReported keeps the skip narrow: a direct call
// anywhere else is still reported.
func TestViolationOutsideWorkflowIsReported(t *testing.T) {
	root := t.TempDir()
	writeGo(t, root, "internal/x/x.go", killSrc)

	if err := run(root); err == nil {
		t.Fatal("run reported no finding for a direct signal call outside .workflow")
	}
}
