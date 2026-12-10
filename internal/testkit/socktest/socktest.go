// Package socktest provides temporary directories and the socket paths within
// them, with names that fit the sun_path limit on every supported platform.
// Dir and Path delegate to pkg/peers/peerstest.
package socktest

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// MaxPath is the longest Unix socket path, in bytes, that binds on both linux
// and darwin.
const MaxPath = peerstest.MaxSocketPath

// MaxName is the longest file name a caller may join to the directory Dir
// returns.
const MaxName = peerstest.MaxSocketName

// maxDirLen is the longest directory path that leaves room for a separator and
// a MaxName-long file name within MaxPath.
const maxDirLen = MaxPath - 1 - MaxName

// shortBase is the directory a socket directory falls back to when the process
// temporary directory's path would leave no room for the socket. It is /tmp
// rather than os.TempDir because macOS puts the latter under /var/folders,
// often too long for a socket.
const shortBase = "/tmp"

// errTooLong reports that a candidate directory leaves no room for the socket
// path it must hold; only this failure falls back to shortBase.
var errTooLong = errors.New("temporary directory leaves no room for the socket path")

// fits reports whether dir leaves room for a separator and a MaxName-long file
// name within MaxPath.
func fits(dir string) bool {
	return leavesRoom(dir, strings.Repeat("x", MaxName))
}

// leavesRoom reports whether joining rel to dir stays within MaxPath.
func leavesRoom(dir, rel string) bool {
	return len(filepath.Join(dir, rel)) <= MaxPath
}

// Dir returns the absolute path of a new private directory (mode 0700) that is
// removed in tb's cleanup. A MaxName-long file name joined to the result fits
// MaxPath.
func Dir(tb testing.TB) string {
	tb.Helper()
	return peerstest.SocketDir(tb)
}

// DirRel returns the absolute path of a new private directory (mode 0700) that
// is removed in tb's cleanup, such that filepath.Join(dir, rel) fits MaxPath.
// The directory is created under os.TempDir(); only when that path would be too
// long is one created under /tmp instead, and DirRel fatals when neither fits.
// A failure to create the directory under os.TempDir is fatal and is not
// retried elsewhere. It is safe to call from parallel tests.
func DirRel(tb testing.TB, prefix, rel string) string {
	tb.Helper()
	tmp := os.TempDir()
	dir, err := socketDir(tmp, prefix, rel)
	if err == nil {
		tb.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	if !errors.Is(err, errTooLong) {
		tb.Fatalf("socktest: creating a temporary directory under %s: %v", tmp, err)
	}
	first := dir
	dir, err = socketDir(shortBase, prefix, rel)
	if err != nil {
		tb.Fatalf("socktest: no temporary directory holds %q within %d bytes: TMPDIR %s was too long (%s); %s: %v",
			rel, MaxPath, tmp, first, shortBase, err)
	}
	tb.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// socketDir creates a directory under base with prefix that leaves room for
// rel. A directory that does not leave room is removed and the returned error
// wraps errTooLong with its path.
func socketDir(base, prefix, rel string) (string, error) {
	//tmp:allow the short fallback when TMPDIR's socket path is too long
	dir, err := os.MkdirTemp(base, prefix)
	if err != nil {
		return "", fmt.Errorf("creating a temporary directory under %s: %w", base, err)
	}
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	if !leavesRoom(dir, rel) {
		path := filepath.Join(dir, rel)
		_ = os.RemoveAll(dir)
		return dir, fmt.Errorf("%w: %q leaves a %d-byte path", errTooLong, path, len(path))
	}
	return dir, nil
}

// Path returns filepath.Join(Dir(tb), name), a socket path within MaxPath. It
// fatals when name is empty, is "." or "..", is longer than MaxName, or
// contains a path separator.
func Path(tb testing.TB, name string) string {
	tb.Helper()
	return peerstest.SocketFile(tb, name)
}
