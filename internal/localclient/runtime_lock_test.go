package localclient

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// TestAccountLockHeldUnlockedFile reports the lock as held while this process
// holds it and free for an unlocked or missing lock file.
func TestAccountLockHeldUnlockedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "broker.lock")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("writing the lock file: %v", err)
	}
	if accountLockHeld(dir) {
		t.Fatal("accountLockHeld reported an unlocked file as held")
	}
	if accountLockHeld(filepath.Join(t.TempDir(), "missing")) {
		t.Fatal("accountLockHeld reported a missing lock file as held")
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("opening the lock file: %v", err)
	}
	defer func() { _ = f.Close() }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("locking the file: %v", err)
	}
	if !accountLockHeld(dir) {
		t.Fatal("accountLockHeld reported a held lock as free")
	}
}
