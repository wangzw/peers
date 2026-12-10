package peerstest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// MaxSocketPath is the longest Unix socket path, in bytes, that binds on both
// linux and darwin.
const MaxSocketPath = 103

// MaxSocketName is the longest file name a caller may join to the directory
// SocketDir returns.
const MaxSocketName = 24

// maxDirLen is the longest directory path that leaves room for a separator and
// a MaxSocketName-long file name within MaxSocketPath.
const maxDirLen = MaxSocketPath - 1 - MaxSocketName

// fits reports whether dir leaves room for a separator and a MaxSocketName-long
// file name within MaxSocketPath.
func fits(dir string) bool {
	return len(dir) <= maxDirLen
}

// SocketDir returns the absolute path of a new private directory (mode 0700)
// that is removed in tb's cleanup. A MaxSocketName-long file name joined to the
// result fits MaxSocketPath. The directory is created under os.TempDir(), or
// under /tmp when that path is too long or cannot be created; SocketDir fatals
// when neither fits. It is safe to call from parallel tests.
func SocketDir(tb testing.TB) string {
	tb.Helper()
	tmp := os.TempDir()
	dir, err := socketDir(tmp)
	if err == nil {
		tb.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	first := err
	dir, err = socketDir("/tmp")
	if err != nil {
		tb.Fatalf("peerstest: no temporary directory fits %d bytes: TMPDIR %q is %d bytes (%v); /tmp: %v",
			maxDirLen, tmp, len(tmp), first, err)
	}
	tb.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// socketDir creates a directory under base that fits. A directory that does not
// fit is removed and its path reported in the error.
func socketDir(base string) (string, error) {
	dir, err := os.MkdirTemp(base, "peerstest-")
	if err != nil {
		return "", fmt.Errorf("creating a temporary directory under %s: %w", base, err)
	}
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	if !fits(dir) {
		_ = os.RemoveAll(dir)
		return dir, fmt.Errorf("temporary directory %q is %d bytes, over the %d-byte limit", dir, len(dir), maxDirLen)
	}
	return dir, nil
}

// SocketFile returns filepath.Join(SocketDir(tb), name), a socket path within
// MaxSocketPath. It fatals when name is empty, is "." or "..", is longer than
// MaxSocketName, or contains a path separator.
func SocketFile(tb testing.TB, name string) string {
	tb.Helper()
	if name == "" || name == "." || name == ".." {
		tb.Fatalf("peerstest: socket name %q names no file", name)
	}
	if len(name) > MaxSocketName {
		tb.Fatalf("peerstest: socket name %q is %d bytes, over the %d-byte limit", name, len(name), MaxSocketName)
	}
	if strings.ContainsRune(name, filepath.Separator) {
		tb.Fatalf("peerstest: socket name %q contains a path separator", name)
	}
	return filepath.Join(SocketDir(tb), name)
}

// SocketPath returns a short socket path in a fresh directory removed at
// cleanup; the path stays below the Unix socket limit of 108 bytes on Linux and
// 104 bytes on macOS.
func SocketPath(t testing.TB) string {
	t.Helper()
	return SocketFile(t, "broker.sock")
}
