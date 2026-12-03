package localclient

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const eventTimeout = 30 * time.Second

// TestSystemPeerUIDRejectsNonUnixConn rejects a connection that is not a Unix
// socket.
func TestSystemPeerUIDRejectsNonUnixConn(t *testing.T) {
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	defer func() { _ = server.Close() }()

	if _, err := systemPeerUID(client); err == nil || !strings.Contains(err.Error(), "not a Unix socket") {
		t.Fatalf("systemPeerUID(pipe) error = %v, want it to reject a non-Unix connection", err)
	}
}

// TestPeerUIDFromFDRejectsBadDescriptor reports EBADF for a bad descriptor and
// the account for a real socket.
func TestPeerUIDFromFDRejectsBadDescriptor(t *testing.T) {
	if _, err := peerUIDFromFD(-1); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("peerUIDFromFD(-1) = %v, want EBADF", err)
	}

	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	defer func() {
		_ = syscall.Close(fds[0])
		_ = syscall.Close(fds[1])
	}()
	uid, err := peerUIDFromFD(fds[0])
	if err != nil {
		t.Fatalf("peerUIDFromFD(socket) = %v, want nil", err)
	}
	if uid != uint32(os.Geteuid()) {
		t.Fatalf("peerUIDFromFD(socket) = %d, want %d", uid, os.Geteuid())
	}
}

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

// TestRuntimeDirCandidatesRoot gives root only the system runtime directory.
func TestRuntimeDirCandidatesRoot(t *testing.T) {
	got := runtimeDirCandidates(0)
	want := []string{systemRuntimeDir(runtime.GOOS)}
	if len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("runtimeDirCandidates(0) = %v, want %v", got, want)
	}
}

// TestRuntimeDirCandidatesKeepsPreferredAfterFallback selects a usable fallback
// first and keeps the occupied preferred directory after it.
func TestRuntimeDirCandidatesKeepsPreferredAfterFallback(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root has a single runtime directory")
	}
	preferred := filepath.Join(t.TempDir(), "preferred-file")
	if err := os.WriteFile(preferred, nil, 0o600); err != nil {
		t.Fatalf("writing the occupied preferred path: %v", err)
	}
	base := t.TempDir()
	if err := os.Chmod(base, 0o700); err != nil {
		t.Fatalf("chmod base: %v", err)
	}

	oldPreferred, oldBase := preferredRuntimeDir, fallbackRuntimeBase
	preferredRuntimeDir = func(int) (string, error) { return preferred, nil }
	fallbackRuntimeBase = func(int) (string, error) { return base, nil }
	t.Cleanup(func() { preferredRuntimeDir, fallbackRuntimeBase = oldPreferred, oldBase })

	if !fallbackBaseUsable(base, os.Geteuid()) {
		t.Fatal("fallbackBaseUsable rejected the fallback directory this test relies on")
	}
	got := runtimeDirCandidates(os.Geteuid())
	want := []string{filepath.Join(base, "peers"), preferred}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("runtimeDirCandidates = %v, want %v", got, want)
	}
}

// TestFallbackBaseUsableRejectsNonDirectory rejects a regular file and accepts a
// usable directory.
func TestFallbackBaseUsableRejectsNonDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("writing the non-directory: %v", err)
	}
	if fallbackBaseUsable(path, os.Geteuid()) {
		t.Fatal("fallbackBaseUsable accepted a regular file")
	}
	base := t.TempDir()
	if err := os.Chmod(base, 0o700); err != nil {
		t.Fatalf("chmod base: %v", err)
	}
	if !fallbackBaseUsable(base, os.Geteuid()) {
		t.Fatal("fallbackBaseUsable rejected a usable directory")
	}
}

// TestFallbackBaseUsableRejectsForeignOwner rejects a directory owned by another
// account and accepts the same directory when this account owns it.
func TestFallbackBaseUsableRejectsForeignOwner(t *testing.T) {
	base := t.TempDir()
	if err := os.Chmod(base, 0o700); err != nil {
		t.Fatalf("chmod base: %v", err)
	}
	if fallbackBaseUsable(base, os.Geteuid()+1) {
		t.Fatal("fallbackBaseUsable accepted a directory owned by another account")
	}
	if !fallbackBaseUsable(base, os.Geteuid()) {
		t.Fatal("fallbackBaseUsable rejected a directory owned by this account")
	}
}

// TestDarwinFallbackBaseRejectsEmptyOutput reports an empty getconf answer.
func TestDarwinFallbackBaseRejectsEmptyOutput(t *testing.T) {
	const euid = 987654
	fallbackBaseCache.mu.Lock()
	delete(fallbackBaseCache.dirs, euid)
	fallbackBaseCache.mu.Unlock()
	t.Cleanup(func() {
		fallbackBaseCache.mu.Lock()
		delete(fallbackBaseCache.dirs, euid)
		fallbackBaseCache.mu.Unlock()
	})

	old := getconfOutput
	getconfOutput = func(context.Context) ([]byte, error) { return []byte("  \n"), nil }
	t.Cleanup(func() { getconfOutput = old })

	_, err := darwinFallbackBase(euid)
	if err == nil || !strings.Contains(err.Error(), "empty per-user temporary directory") {
		t.Fatalf("darwinFallbackBase error = %v, want the empty-output failure", err)
	}
}
