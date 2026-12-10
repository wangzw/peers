package socktest

import (
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// fatalCaseEnv carries the name the child process of TestPathRejectsBadNames
// passes to Path.
const fatalCaseEnv = "SOCKTEST_PATH_FATAL_CASE"

// TestDir checks that Dir returns an existing directory.
func TestDir(t *testing.T) {
	dir := Dir(t)
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", dir)
	}
}

// TestPath checks that Path joins a name under the directory Dir returns.
func TestPath(t *testing.T) {
	path := Path(t, "broker.sock")
	if got, want := filepath.Base(path), "broker.sock"; got != want {
		t.Fatalf("Path base = %q, want %q", got, want)
	}
}

// TestMaxPath checks that MaxPath is the 103-byte path limit.
func TestMaxPath(t *testing.T) {
	if MaxPath != 103 {
		t.Fatalf("MaxPath = %d, want 103", MaxPath)
	}
}

// TestMaxName checks that MaxName is the 24-byte name limit.
func TestMaxName(t *testing.T) {
	if MaxName != 24 {
		t.Fatalf("MaxName = %d, want 24", MaxName)
	}
}

// TestDirCreatesDirectoryUnderTempDir checks that Dir builds a 0700 directory
// directly under TMPDIR and removes it at cleanup.
func TestDirCreatesDirectoryUnderTempDir(t *testing.T) {
	base := shortTempRoot(t)
	t.Setenv("TMPDIR", base)

	var dir string
	t.Run("create", func(t *testing.T) {
		dir = Dir(t)
		if got := filepath.Dir(dir); got != base {
			t.Fatalf("Dir() = %q, want a directory directly under TMPDIR %q", dir, base)
		}
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat %s: %v", dir, err)
		}
		if got := info.Mode().Perm(); got != 0o700 {
			t.Fatalf("%s mode = %#o, want 0700", dir, got)
		}
		if got := len(filepath.Join(dir, strings.Repeat("x", MaxName))); got > MaxPath {
			t.Fatalf("Dir() = %q leaves a %d-byte socket path, over %d", dir, got, MaxPath)
		}
	})
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat %s after cleanup: err = %v, want the directory removed", dir, err)
	}
}

// TestDirFallsBackToTmpForLongTempDir checks that a TMPDIR too long for a
// socket path makes Dir use /tmp instead.
func TestDirFallsBackToTmpForLongTempDir(t *testing.T) {
	base := longTempRoot(t, "x")
	t.Setenv("TMPDIR", base)

	dir := Dir(t)
	if strings.HasPrefix(dir, base+string(filepath.Separator)) {
		t.Fatalf("Dir() = %q, want a directory outside the long TMPDIR %q", dir, base)
	}
	if !strings.HasPrefix(dir, "/tmp"+string(filepath.Separator)) {
		t.Fatalf("Dir() = %q, want a directory under /tmp", dir)
	}
	if len(dir) > maxDirLen {
		t.Fatalf("fallback directory %q is %d bytes, over the %d-byte limit", dir, len(dir), maxDirLen)
	}
	if got := len(filepath.Join(dir, strings.Repeat("x", MaxName))); got > MaxPath {
		t.Fatalf("fallback Dir() = %q leaves a %d-byte socket path, over %d", dir, got, MaxPath)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Fatalf("%s mode = %#o, want 0700", dir, got)
	}
}

// TestDirRelUsesTempDirWhenThePathFits checks that a relative path that fits
// keeps the directory under TMPDIR.
func TestDirRelUsesTempDirWhenThePathFits(t *testing.T) {
	base := shortTempRoot(t)
	t.Setenv("TMPDIR", base)

	dir := DirRel(t, "d-", filepath.Join("account", "broker.sock"))
	if got := filepath.Dir(dir); got != base {
		t.Fatalf("DirRel() = %q, want a directory directly under TMPDIR %q", dir, base)
	}
	if got := len(filepath.Join(dir, "account", "broker.sock")); got > MaxPath {
		t.Fatalf("DirRel() leaves a %d-byte socket path, over %d", got, MaxPath)
	}
}

// TestDirRelFallsBackOnlyWhenThePathIsTooLong checks that a relative path that
// cannot fit makes DirRel fall back to /tmp.
func TestDirRelFallsBackOnlyWhenThePathIsTooLong(t *testing.T) {
	base := longTempRoot(t, "x")
	t.Setenv("TMPDIR", base)

	rel := strings.Repeat("x", 40)
	dir := DirRel(t, "d-", rel)
	if strings.HasPrefix(dir, base+string(filepath.Separator)) {
		t.Fatalf("DirRel() = %q, want a directory outside the long TMPDIR %q", dir, base)
	}
	if !strings.HasPrefix(dir, "/tmp"+string(filepath.Separator)) {
		t.Fatalf("DirRel() = %q, want a directory under /tmp", dir)
	}
	if got := len(filepath.Join(dir, rel)); got > MaxPath {
		t.Fatalf("fallback DirRel() leaves a %d-byte path, over %d", got, MaxPath)
	}
}

// dirFatalCaseEnv carries the case a child of
// TestDirRelDoesNotFallBackWhenCreationFails runs.
const dirFatalCaseEnv = "SOCKTEST_DIR_FATAL_CASE"

// TestDirRelDoesNotFallBackWhenCreationFails checks that a TMPDIR under which
// MkdirTemp fails is fatal rather than retried under /tmp.
func TestDirRelDoesNotFallBackWhenCreationFails(t *testing.T) {
	if os.Getenv(dirFatalCaseEnv) == "create" {
		DirRel(t, "d-", "sock.sock")
		t.Fatal("DirRel succeeded under a TMPDIR that is not a directory")
	}
	file := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatalf("writing the stand-in TMPDIR: %v", err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestDirRelDoesNotFallBackWhenCreationFails$", "-test.count=1")
	cmd.Env = append(os.Environ(), dirFatalCaseEnv+"=create", "TMPDIR="+file)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("the child succeeded, want a fatal failure:\n%s", out)
	}
	if want := "creating a temporary directory under " + file; !strings.Contains(string(out), want) {
		t.Fatalf("the child failed without naming the creation failure %q:\n%s", want, out)
	}
	if strings.Contains(string(out), "no temporary directory holds") {
		t.Fatalf("DirRel fell back to /tmp after a creation failure:\n%s", out)
	}
}

// TestPathBindsSocketWithMaxNameUnderLongTempDir checks that a MaxName-long
// socket name under a long TMPDIR still yields a path that binds.
func TestPathBindsSocketWithMaxNameUnderLongTempDir(t *testing.T) {
	base := longTempRoot(t, "t")
	t.Setenv("TMPDIR", base)

	name := strings.Repeat("x", MaxName)
	path := Path(t, name)
	if len(path) > MaxPath {
		t.Fatalf("Path() = %q is %d bytes, over %d", path, len(path), MaxPath)
	}
	if got := filepath.Base(path); got != name {
		t.Fatalf("Path() base = %q, want %q", got, name)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listening on %q (%d bytes): %v", path, len(path), err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the listener: %v", err)
	}
}

// TestPathRejectsBadNames checks that Path fatals on a name that names no file,
// is too long, or contains a path separator.
func TestPathRejectsBadNames(t *testing.T) {
	if name, ok := os.LookupEnv(fatalCaseEnv); ok {
		Path(t, name)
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
		name := strings.Repeat("x", MaxName+1)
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

// TestDirSupportsConcurrentCalls checks that concurrent Dir calls each return a
// distinct directory.
func TestDirSupportsConcurrentCalls(t *testing.T) {
	base := shortTempRoot(t)
	t.Setenv("TMPDIR", base)

	const calls = 4
	dirs := make([]string, calls)
	var wg sync.WaitGroup
	wg.Add(calls)
	for i := range dirs {
		go func() {
			defer wg.Done()
			dirs[i] = Dir(t)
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

// runPathFatalChild runs TestPathRejectsBadNames in a fresh process of this
// test binary with name as the case, and returns its combined output. A fatal
// call cannot be observed in the calling process, so the child must fail.
func runPathFatalChild(t *testing.T, name string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestPathRejectsBadNames$", "-test.count=1")
	cmd.Env = append(os.Environ(), fatalCaseEnv+"="+name)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("child calling Path(%q) succeeded, want a fatal failure:\n%s", name, out)
	}
	return string(out)
}

// tempSuffixLen is the longest random suffix os.MkdirTemp appends: a uint32 in
// decimal.
const tempSuffixLen = 10

// socketDirUnder returns the directory Dir creates under root, with the longest
// suffix MkdirTemp can append.
func socketDirUnder(root string) string {
	return filepath.Join(root, "peerstest-"+strings.Repeat("0", tempSuffixLen))
}

// shortTempRoot returns a directory under TMPDIR, or under the short fallback
// when the directory Dir creates under it would not fit the socket path, and
// removes it at cleanup. A creation failure other than a path too long is fatal.
func shortTempRoot(t *testing.T) string {
	t.Helper()
	for _, base := range []string{os.TempDir(), shortBase} {
		//tmp:allow the short fallback when TMPDIR's socket path is too long
		dir, err := os.MkdirTemp(base, "st-")
		if err != nil {
			if errors.Is(err, syscall.ENAMETOOLONG) {
				continue
			}
			t.Fatalf("creating a short temporary directory under %s: %v", base, err)
		}
		if !fits(socketDirUnder(dir)) {
			_ = os.RemoveAll(dir)
			continue
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	t.Fatalf("no temporary root leaves room for a socket directory under it")
	return ""
}

// fixedTempRoot returns a directory of exactly size bytes under TMPDIR, or
// under the short fallback when TMPDIR cannot hold it, removed at cleanup.
func fixedTempRoot(t *testing.T, size int) string {
	t.Helper()
	for _, base := range []string{os.TempDir(), shortBase} {
		//tmp:allow the short fallback when TMPDIR cannot hold the fixed length
		dir, err := os.MkdirTemp(base, "st-")
		if err != nil {
			if errors.Is(err, syscall.ENAMETOOLONG) {
				continue
			}
			t.Fatalf("creating a base under %s: %v", base, err)
		}
		if len(dir)+1 >= size {
			_ = os.RemoveAll(dir)
			continue
		}
		fixed := filepath.Join(dir, strings.Repeat("x", size-len(dir)-1))
		if err := os.Mkdir(fixed, 0o700); err != nil {
			t.Fatalf("creating the %d-byte directory: %v", size, err)
		}
		if len(fixed) != size {
			t.Fatalf("%q is %d bytes, want %d", fixed, len(fixed), size)
		}
		t.Cleanup(func() {
			_ = os.Remove(fixed)
			_ = os.Remove(dir)
		})
		return fixed
	}
	t.Fatalf("no temporary root holds a %d-byte directory", size)
	return ""
}

// TestShortTempRootFallsBackForA50ByteTMPDIR checks that a TMPDIR whose
// socket directory would exceed the socket path makes shortTempRoot choose the
// short fallback, and that Dir then stays under the fallback.
func TestShortTempRootFallsBackForA50ByteTMPDIR(t *testing.T) {
	fixed := fixedTempRoot(t, 50)
	t.Setenv("TMPDIR", fixed)

	base := shortTempRoot(t)
	if strings.HasPrefix(base, fixed+string(filepath.Separator)) {
		t.Fatalf("shortTempRoot() = %q, want it to reject the 50-byte TMPDIR %q", base, fixed)
	}
	t.Setenv("TMPDIR", base)
	dir := Dir(t)
	if got := filepath.Dir(dir); got != base {
		t.Fatalf("Dir() = %q, want a directory directly under the short base %q", dir, base)
	}
}

// longTempRoot returns an existing directory whose absolute path alone exceeds
// maxDirLen, so a directory created within it cannot fit a socket path.
func longTempRoot(t *testing.T, fill string) string {
	t.Helper()
	parent := t.TempDir()
	dir := filepath.Join(parent, strings.Repeat(fill, maxDirLen))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating a long temporary directory: %v", err)
	}
	if len(dir) <= maxDirLen {
		t.Fatalf("long temporary directory %q is %d bytes, want more than %d", dir, len(dir), maxDirLen)
	}
	return dir
}
