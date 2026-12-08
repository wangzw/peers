package pairing

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// TestAtomicWriteFailureAndSyncErrorLogged checks that atomicWrite returns a write
// failure but keeps the file when only the directory sync fails.
func TestAtomicWriteFailureAndSyncErrorLogged(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	failing := &peerTestOps{fileOps: realFileOps{}}
	failing.set(false, true, false)
	err := atomicWrite(failing, filepath.Join(dir, "unwritten.json"), []byte("x"), 0o600)
	if err == nil || err.Error() != "injected write failure" {
		t.Fatalf("atomicWrite with a failing WriteFile = %v, want the injected write failure", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "unwritten.json")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("file after a failed write = %v, want it absent", statErr)
	}

	syncFail := &peerTestOps{fileOps: realFileOps{}}
	syncFail.set(false, false, true)
	committed := filepath.Join(dir, "committed.json")
	if err := atomicWrite(syncFail, committed, []byte("y"), 0o600); err != nil {
		t.Fatalf("atomicWrite with a failing SyncDir = %v, want nil", err)
	}
	data, err := os.ReadFile(committed)
	if err != nil || string(data) != "y" {
		t.Fatalf("content after a sync failure = %q, %v, want y", data, err)
	}
}

// TestRealFileOpsAndReadErrors checks that the real file operations surface
// filesystem errors and that readFileOrNotExist handles present, missing and
// directory paths.
func TestRealFileOpsAndReadErrors(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ops := realFileOps{}
	if err := ops.WriteFile(filepath.Join(dir, "missing", "x"), []byte("a"), 0o600); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("WriteFile into a missing directory = %v, want fs.ErrNotExist", err)
	}
	if err := ops.SyncDir(filepath.Join(dir, "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("SyncDir of a missing directory = %v, want fs.ErrNotExist", err)
	}

	present := filepath.Join(dir, "f")
	if err := os.WriteFile(present, []byte("v"), 0o600); err != nil {
		t.Fatalf("prepare file: %v", err)
	}
	data, missing, err := readFileOrNotExist(ops, present)
	if err != nil || missing || string(data) != "v" {
		t.Fatalf("readFileOrNotExist(present) = %q, missing=%v, err=%v, want v, false, nil", data, missing, err)
	}
	if _, missing, err := readFileOrNotExist(ops, filepath.Join(dir, "absent")); err != nil || !missing {
		t.Fatalf("readFileOrNotExist(absent) = missing=%v, err=%v, want missing=true, err=nil", missing, err)
	}
	if _, missing, err := readFileOrNotExist(ops, dir); !errors.Is(err, syscall.EISDIR) || missing {
		t.Fatalf("readFileOrNotExist(directory) = missing=%v, err=%v, want EISDIR", missing, err)
	}
}
