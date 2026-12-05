package relay

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// assertNoTempFiles checks that dir holds no temporary file the writer leaves
// for name.
func assertNoTempFiles(t *testing.T, dir, name string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	prefix := "." + name + "."
	for _, entry := range entries {
		n := entry.Name()
		if strings.HasPrefix(n, prefix) && strings.HasSuffix(n, ".tmp") {
			t.Fatalf("%s holds the temporary file %s", dir, n)
		}
	}
}

// TestWriteFileAtomicReplacesContent checks that the writer replaces an
// existing file with mode 0600 and leaves no temporary file behind.
func TestWriteFileAtomicReplacesContent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "target")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatalf("write the target: %v", err)
	}
	if err := writeFileAtomic(path, []byte("new")); err != nil {
		t.Fatalf("write the target atomically: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the target: %v", err)
	}
	if string(data) != "new" {
		t.Fatalf("target holds %q, want %q", data, "new")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat the target: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("target mode is %04o, want 0600", perm)
	}
	assertNoTempFiles(t, dir, "target")
}

// TestWriteFileAtomicMissingDirectory checks that a failed write names the
// target and creates nothing.
func TestWriteFileAtomicMissingDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "missing", "target")
	err := writeFileAtomic(path, []byte("x"))
	if err == nil {
		t.Fatal("writing into a missing directory succeeded")
	}
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("error %q does not name %s", err, path)
	}
}

// TestAtomicWriteTempFileMissingDirectory checks that a failed temporary write
// names the target and creates nothing.
func TestAtomicWriteTempFileMissingDirectory(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "missing")
	_, err := writeTempFile(target, "usage.json", []byte("x"))
	if err == nil {
		t.Fatal("writing into a missing directory succeeded")
	}
	if !strings.Contains(err.Error(), filepath.Join(target, "usage.json")) {
		t.Fatalf("error %q does not name the target", err)
	}
}

// TestWriteFileAtomicRenameFailure checks that a failed rename removes the
// temporary file and names the target.
func TestWriteFileAtomicRenameFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "target")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("create the target directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(path, "inner"), []byte("x"), 0o600); err != nil {
		t.Fatalf("write into the target directory: %v", err)
	}
	err := writeFileAtomic(path, []byte("x"))
	if err == nil {
		t.Fatal("replacing a directory succeeded")
	}
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("error %q does not name %s", err, path)
	}
	assertNoTempFiles(t, dir, "target")
}

// TestAtomicRemoveTempFiles checks that only the named target's temporary
// files are removed.
func TestAtomicRemoveTempFiles(t *testing.T) {
	dir := t.TempDir()
	mine := filepath.Join(dir, ".usage.json.0123abcd.tmp")
	backup := filepath.Join(dir, ".usage.json.bak.0123abcd.tmp")
	real := filepath.Join(dir, "usage.json")
	for _, path := range []string{mine, backup, real} {
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	removeTempFiles(dir, "usage.json")
	if _, err := os.Stat(mine); !os.IsNotExist(err) {
		t.Fatalf("%s was not removed", mine)
	}
	for _, path := range []string{backup, real} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s was removed: %v", path, err)
		}
	}
}
