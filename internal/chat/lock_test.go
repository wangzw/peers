package chat

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// TestTryLockRun checks that tryLockRun refuses a held run.lock with errLocked
// and succeeds once the holder releases it.
func TestTryLockRun(t *testing.T) {
	dir := t.TempDir()
	first, err := tryLockRun(dir)
	if err != nil {
		t.Fatalf("tryLockRun: %v", err)
	}
	second, err := tryLockRun(dir)
	if !errors.Is(err, errLocked) {
		t.Fatalf("second tryLockRun = %v, want errLocked", err)
	}
	if second != nil {
		t.Fatalf("second tryLockRun returned a lock while the first was held")
	}
	if err := first.release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	third, err := tryLockRun(dir)
	if err != nil {
		t.Fatalf("tryLockRun after release: %v", err)
	}
	if err := third.release(); err != nil {
		t.Fatalf("release: %v", err)
	}
}

// TestLockIndexWaits checks that lockIndex blocks while another open file holds
// index.lock and returns after the holder releases it.
func TestLockIndexWaits(t *testing.T) {
	dir := t.TempDir()
	held, err := lockIndex(dir)
	if err != nil {
		t.Fatalf("lockIndex: %v", err)
	}
	acquired := make(chan error, 1)
	go func() {
		l, err := lockIndex(dir)
		if err == nil {
			err = l.release()
		}
		acquired <- err
	}()
	select {
	case err := <-acquired:
		t.Fatalf("lockIndex returned while the lock was held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := held.release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	select {
	case err := <-acquired:
		if err != nil {
			t.Fatalf("lockIndex after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("lockIndex did not return after the lock was released")
	}
}

// TestLockFilesHaveMode0600 checks that both lock files are created with
// exactly 0600 under a restrictive umask.
func TestLockFilesHaveMode0600(t *testing.T) {
	chatDir := t.TempDir()
	sessionDir := t.TempDir()
	withUmask(t, 0o277)

	index, err := lockIndex(chatDir)
	if err != nil {
		t.Fatalf("lockIndex: %v", err)
	}
	mustPerm(t, filepath.Join(chatDir, "index.lock"), 0o600)
	if err := index.release(); err != nil {
		t.Fatalf("release: %v", err)
	}

	run, err := tryLockRun(sessionDir)
	if err != nil {
		t.Fatalf("tryLockRun: %v", err)
	}
	mustPerm(t, filepath.Join(sessionDir, "run.lock"), 0o600)
	if err := run.release(); err != nil {
		t.Fatalf("release: %v", err)
	}
}

// TestFileLockReleaseIsIdempotent checks that releasing a lock twice is safe.
func TestFileLockReleaseIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	l, err := tryLockRun(dir)
	if err != nil {
		t.Fatalf("tryLockRun: %v", err)
	}
	if err := l.release(); err != nil {
		t.Fatalf("first release: %v", err)
	}
	if err := l.release(); err != nil {
		t.Fatalf("second release: %v", err)
	}
	var nilLock *fileLock
	if err := nilLock.release(); err != nil {
		t.Fatalf("nil release: %v", err)
	}
}
