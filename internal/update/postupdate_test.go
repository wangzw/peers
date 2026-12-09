package update

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestLeftoverFilesListsRollbackStagedAndProbeFiles checks that the lister
// returns the rollback links, staged files and write probes an earlier update
// left, ignores a directory and a symbolic link with matching names, and leaves
// other names alone.
func TestLeftoverFilesListsRollbackStagedAndProbeFiles(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, binaryName)
	want := []string{
		filepath.Join(dir, ".peers-rollback-planted"),
		filepath.Join(dir, ".peers-update-1234"),
		filepath.Join(dir, ".peers-update-check-5678"),
	}
	for _, path := range want {
		if err := os.WriteFile(path, []byte("leftover"), 0o600); err != nil {
			t.Fatalf("planting %s: %v", path, err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, ".peers-rollback-a-directory"), 0o700); err != nil {
		t.Fatalf("creating the directory entry: %v", err)
	}
	if err := os.Symlink("nonexistent", filepath.Join(dir, ".peers-rollback-sym")); err != nil {
		t.Fatalf("creating the symbolic link entry: %v", err)
	}
	for _, name := range []string{".peers-update-abc", ".peers-update-check", ".peers-config-1", ".peers-install-1", "peers-old"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("other"), 0o600); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}

	got, err := leftoverFiles(target)
	if err != nil {
		t.Fatalf("leftoverFiles() error = %v", err)
	}
	if !slices.Equal(got, want) {
		t.Errorf("leftoverFiles() = %v, want %v", got, want)
	}
}

// TestIsRollbackLink checks that only a rollback link is reported as one.
func TestIsRollbackLink(t *testing.T) {
	if !isRollbackLink(filepath.Join("dir", rollbackLinkPrefix+"1")) {
		t.Error("isRollbackLink(a rollback link) = false")
	}
	if isRollbackLink(filepath.Join("dir", ".peers-update-123")) {
		t.Error("isRollbackLink(a staged file) = true")
	}
}

// TestRemoveIfPresentTreatsAVanishedFileAsRemoved checks that a leftover or
// probe another update's sweep already removed counts as removed, while a real
// removal failure is reported.
func TestRemoveIfPresentTreatsAVanishedFileAsRemoved(t *testing.T) {
	for _, name := range []string{rollbackLinkPrefix + "gone", ".peers-update-check-1"} {
		if err := removeIfPresent(filepath.Join(t.TempDir(), name)); err != nil {
			t.Errorf("removeIfPresent(a missing %s) = %v, want nil", name, err)
		}
	}

	nonEmpty := filepath.Join(t.TempDir(), rollbackLinkPrefix+"dir")
	if err := os.Mkdir(nonEmpty, 0o700); err != nil {
		t.Fatalf("creating %s: %v", nonEmpty, err)
	}
	if err := os.WriteFile(filepath.Join(nonEmpty, "child"), []byte("x"), 0o600); err != nil {
		t.Fatalf("writing the child: %v", err)
	}
	if err := removeIfPresent(nonEmpty); err == nil {
		t.Error("removeIfPresent(a non-empty directory) = nil, want an error")
	}
}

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
