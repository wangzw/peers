package transfer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// strayPartName is a part-file name no transfer of this process created.
func strayPartName() string {
	return partPrefix + strings.Repeat("a", nameLen)
}

// TestCleanupOnOpen checks that opening a directory deletes an unregistered,
// unlocked part file and keeps other files.
func TestCleanupOnOpen(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(work, ".peers-received")
	mustMkdir(t, dir, 0o700)
	stray := filepath.Join(dir, strayPartName())
	if err := os.WriteFile(stray, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write stray part file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "data"), []byte("keep"), 0o600); err != nil {
		t.Fatalf("write data: %v", err)
	}
	d, err := OpenReceiveDir(Policy{}, work, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	if _, err := os.Stat(stray); !os.IsNotExist(err) {
		t.Fatalf("stray part file still exists: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "data")); err != nil {
		t.Fatalf("data file is gone: %v", err)
	}
}

// TestCleanupBeforeScan checks that a reservation's scan deletes an
// unregistered part file.
func TestCleanupBeforeScan(t *testing.T) {
	d := testReceiveDir(t)
	stray := filepath.Join(d.Path(), strayPartName())
	if err := os.WriteFile(stray, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write stray part file: %v", err)
	}
	r, err := d.Reserve(1<<20, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	r.Release()
	if _, err := os.Stat(stray); !os.IsNotExist(err) {
		t.Fatalf("stray part file still exists after a scan: %v", err)
	}
}

// TestCleanupLockedStays checks that a part file locked by another
// descriptor stays.
func TestCleanupLockedStays(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(work, ".peers-received")
	mustMkdir(t, dir, 0o700)
	stray := filepath.Join(dir, strayPartName())
	if err := os.WriteFile(stray, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write stray part file: %v", err)
	}
	f, err := os.OpenFile(stray, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open stray: %v", err)
	}
	defer func() { _ = f.Close() }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		t.Fatalf("flock: %v", err)
	}
	d, err := OpenReceiveDir(Policy{}, work, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	if _, err := os.Stat(stray); err != nil {
		t.Fatalf("a locked part file was deleted: %v", err)
	}
}

// TestCleanupRegisteredStays checks that a registered inode is kept even
// when its lock could be taken.
func TestCleanupRegisteredStays(t *testing.T) {
	d := testReceiveDir(t)
	stray := filepath.Join(d.Path(), strayPartName())
	if err := os.WriteFile(stray, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write stray part file: %v", err)
	}
	st, err := statRecvAt(d.dirFD(), strayPartName())
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	id := fileID{dev: st.dev, ino: st.ino}
	if err := cleanupParts(d.dirFD(), map[fileID]bool{id: true}); err != nil {
		t.Fatalf("cleanupParts: %v", err)
	}
	if _, err := os.Stat(stray); err != nil {
		t.Fatalf("a registered part file was deleted: %v", err)
	}
	if err := cleanupParts(d.dirFD(), nil); err != nil {
		t.Fatalf("cleanupParts: %v", err)
	}
	if _, err := os.Stat(stray); !os.IsNotExist(err) {
		t.Fatalf("an unregistered part file survived: %v", err)
	}
}

// TestCleanupKeepsOtherNames checks the names the cleanup leaves alone and
// deletes a file that only matches the prefix.
func TestCleanupKeepsOtherNames(t *testing.T) {
	d := testReceiveDir(t)
	keep := []string{"data", ".hidden", ".peers-part"}
	for _, name := range keep {
		if err := os.WriteFile(filepath.Join(d.Path(), name), []byte("x"), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	shortPart := ".peers-part-" + strings.Repeat("a", 3)
	if err := os.WriteFile(filepath.Join(d.Path(), shortPart), []byte("x"), 0o600); err != nil {
		t.Fatalf("write %s: %v", shortPart, err)
	}
	if err := d.cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	for _, name := range keep {
		if _, err := os.Stat(filepath.Join(d.Path(), name)); err != nil {
			t.Fatalf("%s is gone: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(d.Path(), shortPart)); !os.IsNotExist(err) {
		t.Fatalf("a file matching .peers-part-* survived: %v", err)
	}
	dirName := partPrefix + strings.Repeat("b", nameLen)
	if err := os.Mkdir(filepath.Join(d.Path(), dirName), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := d.cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if info, err := os.Stat(filepath.Join(d.Path(), dirName)); err != nil || !info.IsDir() {
		t.Fatalf("a directory named like a part file was deleted: %v", err)
	}
}

// TestCleanupKeepsLivePartOfProcess checks that a second opening of the same
// directory keeps this process's live part file.
func TestCleanupKeepsLivePartOfProcess(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 1<<20)
	defer func() { _ = p.Abort() }()
	again, err := OpenReceiveDir(Policy{ReceiveDir: d.Path()}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = again.Close() }()
	if _, err := os.Stat(filepath.Join(d.Path(), p.name)); err != nil {
		t.Fatalf("the process's live part file was deleted: %v", err)
	}
}

// TestCleanupFIFOName checks that a FIFO named like a part file neither blocks
// the cleanup nor is deleted, and that a writer blocked opening it stays
// blocked.
func TestCleanupFIFOName(t *testing.T) {
	d := testReceiveDir(t)
	name := partPrefix + strings.Repeat("f", nameLen)
	path := filepath.Join(d.Path(), name)
	if err := unix.Mkfifo(path, 0o600); err != nil {
		t.Skipf("cannot create a FIFO: %v", err)
	}
	writer := make(chan error, 1)
	go func() {
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err == nil {
			_ = f.Close()
		}
		writer <- err
	}()
	time.Sleep(100 * time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- d.cleanup() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("cleanup: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup blocked on a FIFO named like a part file")
	}
	select {
	case err := <-writer:
		t.Fatalf("the blocked writer returned after cleanup: %v", err)
	case <-time.After(time.Second):
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the FIFO was removed: %v", err)
	}
	reader, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	_ = reader.Close()
	if err := <-writer; err != nil {
		t.Fatalf("the writer returned %v after a reader opened the FIFO", err)
	}
}
