package peerstest

import (
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fatalCaseEnv carries the name the child process of TestSocketFileRejectsBadNames
// passes to SocketFile.
const fatalCaseEnv = "PEERSTEST_PATH_FATAL_CASE"

// TestSocketDirCreatesDirectoryUnderTempDir checks that SocketDir builds a 0700
// directory directly under TMPDIR and removes it at cleanup.
func TestSocketDirCreatesDirectoryUnderTempDir(t *testing.T) {
	base := shortTempRoot(t)
	t.Setenv("TMPDIR", base)

	var dir string
	t.Run("create", func(t *testing.T) {
		dir = SocketDir(t)
		if got := filepath.Dir(dir); got != base {
			t.Fatalf("SocketDir() = %q, want a directory directly under TMPDIR %q", dir, base)
		}
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat %s: %v", dir, err)
		}
		if got := info.Mode().Perm(); got != 0o700 {
			t.Fatalf("%s mode = %#o, want 0700", dir, got)
		}
		if got := len(filepath.Join(dir, strings.Repeat("x", MaxSocketName))); got > MaxSocketPath {
			t.Fatalf("SocketDir() = %q leaves a %d-byte socket path, over %d", dir, got, MaxSocketPath)
		}
	})
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat %s after cleanup: err = %v, want the directory removed", dir, err)
	}
}

// TestSocketDirFallsBackToTmpForLongTempDir checks that a TMPDIR too long for a
// socket path makes SocketDir use /tmp instead.
func TestSocketDirFallsBackToTmpForLongTempDir(t *testing.T) {
	base := longTempRoot(t, "x")
	t.Setenv("TMPDIR", base)

	dir := SocketDir(t)
	if strings.HasPrefix(dir, base+string(filepath.Separator)) {
		t.Fatalf("SocketDir() = %q, want a directory outside the long TMPDIR %q", dir, base)
	}
	if !strings.HasPrefix(dir, "/tmp"+string(filepath.Separator)) {
		t.Fatalf("SocketDir() = %q, want a directory under /tmp", dir)
	}
	if len(dir) > maxDirLen {
		t.Fatalf("fallback directory %q is %d bytes, over the %d-byte limit", dir, len(dir), maxDirLen)
	}
	if got := len(filepath.Join(dir, strings.Repeat("x", MaxSocketName))); got > MaxSocketPath {
		t.Fatalf("fallback SocketDir() = %q leaves a %d-byte socket path, over %d", dir, got, MaxSocketPath)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Fatalf("%s mode = %#o, want 0700", dir, got)
	}
}

// TestSocketFileBindsSocketWithMaxNameUnderLongTempDir checks that a
// MaxSocketName-long socket name under a long TMPDIR still yields a path that
// binds.
func TestSocketFileBindsSocketWithMaxNameUnderLongTempDir(t *testing.T) {
	base := longTempRoot(t, "t")
	t.Setenv("TMPDIR", base)

	name := strings.Repeat("x", MaxSocketName)
	path := SocketFile(t, name)
	if len(path) > MaxSocketPath {
		t.Fatalf("SocketFile() = %q is %d bytes, over %d", path, len(path), MaxSocketPath)
	}
	if got := filepath.Base(path); got != name {
		t.Fatalf("SocketFile() base = %q, want %q", got, name)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listening on %q (%d bytes): %v", path, len(path), err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the listener: %v", err)
	}
}

// TestSocketFileRejectsBadNames checks that SocketFile fatals on a name that
// names no file, is too long, or contains a path separator.
func TestSocketFileRejectsBadNames(t *testing.T) {
	if name, ok := os.LookupEnv(fatalCaseEnv); ok {
		SocketFile(t, name)
		return
	}
	t.Run("empty", func(t *testing.T) {
		out := runPathFatalChild(t, "")
		if want := `socket name "" names no file`; !strings.Contains(out, want) {
			t.Fatalf("child output does not contain %q:\n%s", want, out)
		}
	})
	t.Run("dot", func(t *testing.T) {
		out := runPathFatalChild(t, ".")
		if want := `socket name "." names no file`; !strings.Contains(out, want) {
			t.Fatalf("child output does not contain %q:\n%s", want, out)
		}
	})
	t.Run("dotdot", func(t *testing.T) {
		out := runPathFatalChild(t, "..")
		if want := `socket name ".." names no file`; !strings.Contains(out, want) {
			t.Fatalf("child output does not contain %q:\n%s", want, out)
		}
	})
	t.Run("long", func(t *testing.T) {
		name := strings.Repeat("x", MaxSocketName+1)
		out := runPathFatalChild(t, name)
		want := "socket name " + strconv.Quote(name) + " is 25 bytes, over the 24-byte limit"
		if !strings.Contains(out, want) {
			t.Fatalf("child output does not contain %q:\n%s", want, out)
		}
	})
	t.Run("separator", func(t *testing.T) {
		out := runPathFatalChild(t, "a/b")
		if want := `socket name "a/b" contains a path separator`; !strings.Contains(out, want) {
			t.Fatalf("child output does not contain %q:\n%s", want, out)
		}
	})
}

// TestSocketPath checks that SocketPath stays short and uses a fresh directory.
func TestSocketPath(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	if len(path) >= 100 {
		t.Fatalf("socket path %q is %d bytes, want fewer than 100", path, len(path))
	}
	base := filepath.Base(filepath.Dir(path))
	if !strings.HasPrefix(base, "peerstest-") {
		t.Fatalf("socket directory %q does not start with peerstest-", base)
	}
}

// TestFitsBoundary checks that exactly maxDirLen bytes fit and one more does
// not, so moving the bound by one fails here.
func TestFitsBoundary(t *testing.T) {
	for _, tc := range []struct {
		size int
		want bool
	}{
		{78, true},
		{79, false},
	} {
		dir := strings.Repeat("x", tc.size)
		if got := fits(dir); got != tc.want {
			t.Fatalf("fits(%d-byte directory) = %v, want %v", tc.size, got, tc.want)
		}
	}
}

// TestSocketDirSupportsConcurrentCalls checks that concurrent SocketDir calls
// each return a distinct directory.
func TestSocketDirSupportsConcurrentCalls(t *testing.T) {
	base := shortTempRoot(t)
	t.Setenv("TMPDIR", base)

	const calls = 4
	dirs := make([]string, calls)
	var wg sync.WaitGroup
	wg.Add(calls)
	for i := range dirs {
		go func() {
			defer wg.Done()
			dirs[i] = SocketDir(t)
		}()
	}
	wg.Wait()

	seen := make(map[string]struct{}, calls)
	for i, dir := range dirs {
		if dir == "" {
			t.Fatalf("concurrent call %d returned no path", i)
		}
		if _, ok := seen[dir]; ok {
			t.Fatalf("concurrent call %d reused %q", i, dir)
		}
		seen[dir] = struct{}{}
	}
}

// runPathFatalChild runs TestSocketFileRejectsBadNames in a fresh process of
// this test binary with name as the case, and returns its combined output. A
// fatal call cannot be observed in the calling process, so the child must fail.
func runPathFatalChild(t *testing.T, name string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSocketFileRejectsBadNames$", "-test.count=1")
	cmd.Env = append(os.Environ(), fatalCaseEnv+"="+name)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("child calling SocketFile(%q) succeeded, want a fatal failure:\n%s", name, out)
	}
	return string(out)
}

// shortTempRoot returns a directory under /tmp removed at cleanup. Tests use it
// as TMPDIR so they do not depend on the host's TMPDIR, which CI may set to a
// long path.
func shortTempRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "st-") //tmp:allow a short TMPDIR independent of the host's, which CI may set long
	if err != nil {
		t.Fatalf("creating a short temporary directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// longTempRoot returns an existing directory whose absolute path alone exceeds
// maxDirLen, inside a unique temporary root under /tmp, so a directory created
// within it cannot fit a socket path.
func longTempRoot(t *testing.T, fill string) string {
	t.Helper()
	parent, err := os.MkdirTemp("/tmp", "lt-") //tmp:allow the unique parent of a path that must exceed the socket limit
	if err != nil {
		t.Fatalf("creating the long temporary root: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(parent) })
	dir := filepath.Join(parent, strings.Repeat(fill, maxDirLen))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating a long temporary directory: %v", err)
	}
	if len(dir) <= maxDirLen {
		t.Fatalf("long temporary directory %q is %d bytes, want more than %d", dir, len(dir), maxDirLen)
	}
	return dir
}
