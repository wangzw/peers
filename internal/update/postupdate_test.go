package update

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// assertNoRollbackFiles fails when dir holds a leftover rollback link.
func assertNoRollbackFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the target directory: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".peers-rollback-") {
			t.Errorf("rollback file %q was left behind", entry.Name())
		}
	}
}

// TestBackupTargetHardLinksTheTarget checks that the rollback name is a hard
// link to the target, so it keeps the old inode without copying it.
func TestBackupTargetHardLinksTheTarget(t *testing.T) {
	target, before := newTarget(t, []byte("original binary"), 0o750)

	backup, err := backupTarget(target)
	if err != nil {
		t.Fatalf("backupTarget() error = %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(backup) })
	if !strings.HasPrefix(filepath.Base(backup), ".peers-rollback-") {
		t.Errorf("backup name = %q, want the rollback prefix", backup)
	}
	got, err := os.Stat(backup)
	if err != nil {
		t.Fatalf("stat the backup: %v", err)
	}
	if !os.SameFile(before, got) {
		t.Error("the backup is not the target's inode")
	}
}

// TestBackupTargetRejectsAMissingDirectory checks that a target in a missing
// directory is reported and leaves no reserved name behind.
func TestBackupTargetRejectsAMissingDirectory(t *testing.T) {
	target := filepath.Join(t.TempDir(), "missing", binaryName)

	_, err := backupTarget(target)
	if err == nil {
		t.Fatal("backupTarget() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "reserving a rollback name") {
		t.Errorf("backupTarget() error = %v, want it to report the reservation", err)
	}
}

// TestBackupTargetRejectsAMissingTarget checks that a target that does not
// exist is reported and the reserved name is removed again.
func TestBackupTargetRejectsAMissingTarget(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, binaryName)

	_, err := backupTarget(target)
	if err == nil {
		t.Fatal("backupTarget() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "saving a rollback copy") {
		t.Errorf("backupTarget() error = %v, want it to report the hard link", err)
	}
	assertNoRollbackFiles(t, dir)
}

// TestRestoreTargetReportsAMissingBackup checks that a rollback without its
// backup file is reported and leaves the target as it was.
func TestRestoreTargetReportsAMissingBackup(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, binaryName)
	original := []byte("installed binary")
	if err := os.WriteFile(target, original, 0o755); err != nil {
		t.Fatalf("writing the target: %v", err)
	}
	backup := filepath.Join(dir, ".peers-rollback-absent")

	err := restoreTarget(backup, target)
	if err == nil {
		t.Fatal("restoreTarget() = nil, want an error")
	}
	for _, want := range []string{"restoring", target} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("restoreTarget() error = %v, want it to contain %q", err, want)
		}
	}
	got, readErr := os.ReadFile(target)
	if readErr != nil {
		t.Fatalf("reading the target: %v", readErr)
	}
	if !bytes.Equal(got, original) {
		t.Errorf("target content = %q, want the original %q", got, original)
	}
}
