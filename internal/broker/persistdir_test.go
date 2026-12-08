package broker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// newPersistDir returns a fresh persistence directory with mode 0700; t.TempDir
// itself is 0775 in some environments.
func newPersistDir(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "persist")
	if err := os.Mkdir(p, 0o700); err != nil {
		t.Fatalf("mkdir persistence dir: %v", err)
	}
	return p
}

func wantPersistDirUnusable(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatal("err = nil, want an unusable error")
	}
	if !errors.Is(err, ErrPersistDirUnusable) {
		t.Fatalf("err = %v, want it to match ErrPersistDirUnusable", err)
	}
	if errors.Is(err, ErrPersistDirInUse) {
		t.Fatalf("err = %v, also matches ErrPersistDirInUse", err)
	}
	return err.Error()
}

// TestPersistDirCreatesMissing checks that a missing persistence directory is
// created with mode 0700 and its lock with mode 0600 holding this pid.
func TestPersistDirCreatesMissing(t *testing.T) {
	p := filepath.Join(t.TempDir(), "persist")
	lock, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("openPersistDir: %v", err)
	}
	defer lock.Release()

	fi, err := os.Stat(p)
	if err != nil {
		t.Fatalf("stat P: %v", err)
	}
	if got := fi.Mode().Perm(); got != 0o700 {
		t.Errorf("P mode = %o, want 700", got)
	}
	lockPath := filepath.Join(p, "lock")
	lfi, err := os.Stat(lockPath)
	if err != nil {
		t.Fatalf("stat lock: %v", err)
	}
	if got := lfi.Mode().Perm(); got != 0o600 {
		t.Errorf("lock mode = %o, want 600", got)
	}
	data, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatalf("read lock: %v", err)
	}
	if got, want := strings.TrimSpace(string(data)), strconv.Itoa(os.Getpid()); got != want {
		t.Errorf("lock pid = %q, want %q", got, want)
	}
}

// TestPersistDirCreatesMissingParentFails checks that a missing parent is
// refused.
func TestPersistDirCreatesMissingParentFails(t *testing.T) {
	p := filepath.Join(t.TempDir(), "absent", "persist")
	_, err := openPersistDir(p, "", "")
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "cannot be created") {
		t.Errorf("error = %q, want it to name the failed creation", msg)
	}
}

// TestPersistDirRefusesSymbolicLink checks that P itself being a symbolic link
// is refused.
func TestPersistDirRefusesSymbolicLink(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	if err := os.Mkdir(real, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	_, err := openPersistDir(link, "", "")
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "is a symbolic link") {
		t.Errorf("error = %q, want it to name the symbolic link", msg)
	}
}

// TestPersistDirRefusesNotDirectory checks that a regular file at P is refused.
func TestPersistDirRefusesNotDirectory(t *testing.T) {
	p := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := openPersistDir(p, "", "")
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "is not a directory") {
		t.Errorf("error = %q, want it to say P is not a directory", msg)
	}
}

// TestPersistDirRefusesGroupOrOtherBits checks that a group or other permission
// bit is refused, naming P and its mode.
func TestPersistDirRefusesGroupOrOtherBits(t *testing.T) {
	p := filepath.Join(t.TempDir(), "persist")
	if err := os.Mkdir(p, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o750); err != nil {
		t.Fatal(err)
	}
	_, err := openPersistDir(p, "", "")
	msg := wantPersistDirUnusable(t, err)
	for _, want := range []string{"has mode", "group or others", p} {
		if !strings.Contains(msg, want) {
			t.Errorf("error = %q, want it to contain %q", msg, want)
		}
	}
}

// TestPersistDirRefusesAnotherOwner checks that a directory owned by a different
// uid than the session's is refused. The session's uid is stubbed so the test
// needs no root and passes under any account.
func TestPersistDirRefusesAnotherOwner(t *testing.T) {
	p := newPersistDir(t)
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatalf("stat P: %v", err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("P has no file identity")
	}
	old := persistDirEuid
	persistDirEuid = func() int { return int(st.Uid) + 1 }
	t.Cleanup(func() { persistDirEuid = old })

	_, err = openPersistDir(p, "", "")
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "owned by uid") || !strings.Contains(msg, "not by this session's uid") {
		t.Errorf("error = %q, want it to name the other owner", msg)
	}
}

// TestPersistDirRefusesDataDirectory checks the system and user data directory
// refusals by file identity, whatever the spelling.
func TestPersistDirRefusesDataDirectory(t *testing.T) {
	t.Run("the system Broker's data directory", func(t *testing.T) {
		dataDir := newPersistDir(t)
		_, err := openPersistDir(dataDir, dataDir, "")
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "system Broker's data directory") {
			t.Errorf("error = %q, want it to name the system Broker", msg)
		}
	})

	t.Run("the user Broker's data directory", func(t *testing.T) {
		dataDir := newPersistDir(t)
		_, err := openPersistDir(dataDir, "", dataDir)
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "user Broker's data directory") {
			t.Errorf("error = %q, want it to name the user Broker", msg)
		}
	})

	t.Run("another spelling of the data directory", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		if err := os.Mkdir(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		spelling := filepath.Join(root, "data", "..", "data")
		_, err := openPersistDir(spelling, dataDir, "")
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "system Broker's data directory") {
			t.Errorf("error = %q, want the same directory refused", msg)
		}
	})

	t.Run("a symlinked parent resolving to the data directory", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		if err := os.Mkdir(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(root, "link")
		if err := os.Symlink(root, link); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(link, "data")
		_, err := openPersistDir(p, dataDir, "")
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "system Broker's data directory") {
			t.Errorf("error = %q, want the resolved directory refused", msg)
		}
	})

	t.Run("a data directory that does not exist matches nothing", func(t *testing.T) {
		p := newPersistDir(t)
		absent := filepath.Join(t.TempDir(), "absent")
		lock, err := openPersistDir(p, absent, absent)
		if err != nil {
			t.Fatalf("openPersistDir: %v", err)
		}
		lock.Release()
	})

	t.Run("an empty data directory is not compared", func(t *testing.T) {
		p := newPersistDir(t)
		lock, err := openPersistDir(p, "", "")
		if err != nil {
			t.Fatalf("openPersistDir: %v", err)
		}
		lock.Release()
	})
}

// TestPersistDirLockHeldWithPid checks that a held lock is refused naming the
// holder's pid.
func TestPersistDirLockHeldWithPid(t *testing.T) {
	p := newPersistDir(t)
	first, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("first openPersistDir: %v", err)
	}
	defer first.Release()

	_, err = openPersistDir(p, "", "")
	if err == nil || !errors.Is(err, ErrPersistDirInUse) {
		t.Fatalf("err = %v, want ErrPersistDirInUse", err)
	}
	want := fmt.Sprintf("the persistence directory %s is in use by the embedded Broker of MCP server process %d; start this session with another persistence directory or none", p, os.Getpid())
	if got := err.Error(); got != want {
		t.Fatalf("error = %q, want %q", got, want)
	}
}

// TestPersistDirLockHeldWithoutPid checks the pidless in-use text when the lock
// file holds no pid.
func TestPersistDirLockHeldWithoutPid(t *testing.T) {
	p := newPersistDir(t)
	lockPath := filepath.Join(p, "lock")
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("open lock: %v", err)
	}
	defer func() { _ = f.Close() }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("flock: %v", err)
	}

	_, err = openPersistDir(p, "", "")
	if err == nil || !errors.Is(err, ErrPersistDirInUse) {
		t.Fatalf("err = %v, want ErrPersistDirInUse", err)
	}
	want := fmt.Sprintf("the persistence directory %s is in use by another MCP server process; start this session with another persistence directory or none", p)
	if got := err.Error(); got != want {
		t.Fatalf("error = %q, want %q", got, want)
	}
}

// TestPersistDirStalePidOverwritten checks that the next holder replaces a stale
// pid longer than any real one, leaving exactly its own pid and a newline.
func TestPersistDirStalePidOverwritten(t *testing.T) {
	p := newPersistDir(t)
	lock, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("openPersistDir: %v", err)
	}
	lock.Release()

	lockPath := filepath.Join(p, "lock")
	if err := os.WriteFile(lockPath, []byte(strings.Repeat("9", 12)+"\n"), 0o600); err != nil {
		t.Fatalf("write stale pid: %v", err)
	}
	next, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("second openPersistDir: %v", err)
	}
	defer next.Release()

	data, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatalf("read lock: %v", err)
	}
	if got, want := string(data), strconv.Itoa(os.Getpid())+"\n"; got != want {
		t.Errorf("lock content = %q, want exactly %q", got, want)
	}
}

// TestPersistDirLockSymlinkRefused checks that a lock path that is a symbolic
// link is refused and its target is left unchanged.
func TestPersistDirLockSymlinkRefused(t *testing.T) {
	p := newPersistDir(t)
	target := filepath.Join(t.TempDir(), "lock-target")
	const content = "not the lock\n"
	if err := os.WriteFile(target, []byte(content), 0o600); err != nil {
		t.Fatalf("writing the link target: %v", err)
	}
	if err := os.Symlink(target, filepath.Join(p, "lock")); err != nil {
		t.Fatalf("creating the symbolic link: %v", err)
	}

	_, err := openPersistDir(p, "", "")
	if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "cannot open or lock") {
		t.Errorf("error = %q, want it to name the lock it cannot open", msg)
	}
	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("reading the link target: %v", err)
	}
	if string(data) != content {
		t.Errorf("the link target changed: %q, want %q", data, content)
	}
}

// TestPersistDirRelease checks that releasing frees the lock, is safe twice and
// leaves the lock file in place.
func TestPersistDirRelease(t *testing.T) {
	p := newPersistDir(t)
	lock, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("openPersistDir: %v", err)
	}
	lock.Release()
	lock.Release()

	again, err := openPersistDir(p, "", "")
	if err != nil {
		t.Fatalf("openPersistDir after release: %v", err)
	}
	again.Release()

	if _, err := os.Stat(filepath.Join(p, "lock")); err != nil {
		t.Errorf("the lock file was removed: %v", err)
	}
}
