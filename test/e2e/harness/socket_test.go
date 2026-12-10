package harness

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

// maxSocketPathBytes is the largest path a Unix socket can be bound to. The
// kernel's sun_path field is 104 bytes on macOS and 108 on Linux, both
// including the terminating NUL, so the macOS limit is the portable one.
const maxSocketPathBytes = socktest.MaxPath

// newSocketTempDir returns a private directory that is removed at cleanup and
// whose socketName child fits the socket path limit. It is created under the
// run's temporary directory, and only a path that would be too long falls back
// to a short system directory.
func newSocketTempDir(t *testing.T, socketName string) string {
	t.Helper()
	return socktest.DirRel(t, "ape2e-", socketName)
}

// TestNewSocketTempDirUsesTmpdirForAShortPath checks that a socket path that
// fits leaves the directory under TMPDIR.
func TestNewSocketTempDirUsesTmpdirForAShortPath(t *testing.T) {
	// Base at most 62 bytes, so the "ape2e-" prefix, MkdirTemp's suffix and
	// "/ctl.sock" still leave the result within the limit.
	base := socktest.DirRel(t, "ape2e-base-", strings.Repeat("x", 40))
	t.Setenv("TMPDIR", base)

	dir := newSocketTempDir(t, "ctl.sock")
	if got := filepath.Dir(dir); got != base {
		t.Fatalf("newSocketTempDir() = %q, want a directory directly under TMPDIR %q", dir, base)
	}
	if socket := filepath.Join(dir, "ctl.sock"); len(socket) > maxSocketPathBytes {
		t.Fatalf("socket path = %q, %d bytes, over %d", socket, len(socket), maxSocketPathBytes)
	}
}

// TestNewSocketTempDirFallsBackToAShortDir checks that a TMPDIR whose socket
// path would be too long makes the directory fall back to a short one.
func TestNewSocketTempDirFallsBackToAShortDir(t *testing.T) {
	longBase := t.TempDir()
	for len(filepath.Join(longBase, "ctl.sock")) <= maxSocketPathBytes {
		longBase = filepath.Join(longBase, strings.Repeat("d", 40))
		if err := os.Mkdir(longBase, 0o755); err != nil {
			t.Fatalf("creating the long base: %v", err)
		}
	}
	t.Setenv("TMPDIR", longBase)

	dir := newSocketTempDir(t, "ctl.sock")
	if strings.HasPrefix(dir, longBase+string(filepath.Separator)) {
		t.Fatalf("directory = %q, want it outside the long TMPDIR %q", dir, longBase)
	}
	if socket := filepath.Join(dir, "ctl.sock"); len(socket) > maxSocketPathBytes {
		t.Fatalf("socket path = %q, %d bytes, over %d", socket, len(socket), maxSocketPathBytes)
	}
}
