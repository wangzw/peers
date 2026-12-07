package syscontainer

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

// TestHeldAccountLock checks that the probe names the path whose lock another
// open file description holds and no path that is free or missing.
func TestHeldAccountLock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "broker.lock")
	if held := heldAccountLock([]string{path}); held != "" {
		t.Fatalf("a missing lock file is reported as held: %q", held)
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("opening %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("taking the lock: %v", err)
	}
	if held := heldAccountLock([]string{path}); held != path {
		t.Fatalf("heldAccountLock = %q, want %q", held, path)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_UN); err != nil {
		t.Fatalf("releasing the lock: %v", err)
	}
	if held := heldAccountLock([]string{path}); held != "" {
		t.Fatalf("a released lock is reported as held: %q", held)
	}

	other := filepath.Join(dir, "other.lock")
	g, err := os.OpenFile(other, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("opening %s: %v", other, err)
	}
	defer func() { _ = g.Close() }()
	if err := unix.Flock(int(g.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("taking the lock: %v", err)
	}
	if held := heldAccountLock([]string{path, other}); held != other {
		t.Fatalf("heldAccountLock = %q, want %q", held, other)
	}
}

// TestAccountLockPaths checks the candidate paths of the account lock.
func TestAccountLockPaths(t *testing.T) {
	want := []string{"/tmp/peers-1234/broker.lock", "/run/user/1234/peers/broker.lock"}
	if got := accountLockPaths(1234); !slices.Equal(got, want) {
		t.Fatalf("accountLockPaths(1234) = %v, want %v", got, want)
	}
}
