package pairing

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// TestWriteIfChanged checks that writeIfChanged leaves the file untouched when
// the content is unchanged and replaces it when it differs.
func TestWriteIfChanged(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "table.json")
	ops := &peerTestOps{fileOps: realFileOps{}}

	if err := writeIfChanged(ops, path, []byte("a"), []byte("a"), 0o600); err != nil {
		t.Fatalf("writeIfChanged with equal content = %v, want nil", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("file after equal content = %v, want it absent", err)
	}

	if err := writeIfChanged(ops, path, []byte("a"), []byte("b"), 0o600); err != nil {
		t.Fatalf("writeIfChanged with changed content = %v, want nil", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "b" {
		t.Fatalf("content after a write = %q, %v, want b", data, err)
	}

	// Equal content must still write nothing, even when a write would fail.
	failing := &peerTestOps{fileOps: realFileOps{}}
	failing.set(false, true, false)
	if err := writeIfChanged(failing, path, []byte("b"), []byte("b"), 0o600); err != nil {
		t.Fatalf("writeIfChanged with equal content and a failing WriteFile = %v, want nil", err)
	}
}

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

// TestNewMemoryPeerTableKeepsEntriesWithoutFile checks that a table with no
// file keeps entries in memory through put, an observed alias and remove, and
// performs no file operation.
func TestNewMemoryPeerTableKeepsEntriesWithoutFile(t *testing.T) {
	table := newMemoryPeerTable(noFileOps{t})
	fp, pub := hsKey(t)
	entry := peerEntry{
		fingerprint: fp,
		publicKey:   pub,
		alias:       "peer",
		role:        RoleAcceptor,
		pairedAt:    time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC),
	}
	if _, err := table.put(entry); err != nil {
		t.Fatalf("put on an in-memory table = %v, want nil", err)
	}
	if got, ok := table.get(fp); !ok || got.alias != "peer" {
		t.Fatalf("get after put = %+v, %v, want the entry", got, ok)
	}

	if err := table.observeAlias(fp, "renamed"); err != nil {
		t.Fatalf("observeAlias on an in-memory table = %v, want nil", err)
	}
	if got, ok := table.get(fp); !ok || got.alias != "renamed" {
		t.Fatalf("get after observeAlias = %+v, %v, want the renamed entry", got, ok)
	}

	if _, existed, err := table.remove(fp); err != nil || !existed {
		t.Fatalf("remove on an in-memory table = existed=%v, err=%v, want true, nil", existed, err)
	}
	if _, ok := table.get(fp); ok {
		t.Fatal("the entry survived remove")
	}
}
