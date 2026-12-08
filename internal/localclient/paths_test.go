package localclient

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestUserSocketPath checks the user socket path for an account and that no
// environment variable changes it.
func TestUserSocketPath(t *testing.T) {
	const want = "/tmp/peers-1001/broker.sock"
	if got := userSocketPath(1001); got != want {
		t.Fatalf("userSocketPath(1001) = %q, want %q", got, want)
	}

	t.Setenv("TMPDIR", "/elsewhere/tmp")
	t.Setenv("XDG_RUNTIME_DIR", "/elsewhere/xdg")
	t.Setenv("PEERS_TEST_RUNTIME_ROOT", "/elsewhere/test")
	if got := userSocketPath(1001); got != want {
		t.Fatalf("userSocketPath(1001) with environment overrides = %q, want %q", got, want)
	}
}

// TestSystemRuntimeDir checks the system runtime directory per platform.
func TestSystemRuntimeDir(t *testing.T) {
	cases := []struct{ goos, want string }{
		{"linux", "/run/peers"},
		{"darwin", "/var/run/peers"},
		{"freebsd", "/run/peers"},
	}
	for _, c := range cases {
		if got := systemRuntimeDir(c.goos); got != c.want {
			t.Errorf("systemRuntimeDir(%q) = %q, want %q", c.goos, got, c.want)
		}
	}
}

// TestSystemSocketPath checks that the system socket path follows the user path
// of root and the runtime directory seam.
func TestSystemSocketPath(t *testing.T) {
	if got, want := systemSocketPath(), userSocketPath(0); got != want {
		t.Fatalf("systemSocketPath() = %q, want userSocketPath(0) = %q", got, want)
	}
	want := filepath.Join(systemRuntimeDir(runtime.GOOS), "broker.sock")
	if got := systemSocketPath(); got != want {
		t.Fatalf("systemSocketPath() = %q, want %q", got, want)
	}

	t.Setenv("TMPDIR", "/elsewhere/tmp")
	t.Setenv("XDG_RUNTIME_DIR", "/elsewhere/xdg")
	t.Setenv("PEERS_TEST_RUNTIME_ROOT", "/elsewhere/test")
	if got, want := systemSocketPath(), userSocketPath(0); got != want {
		t.Fatalf("systemSocketPath() with environment overrides = %q, want %q", got, want)
	}

	orig := runtimeDir
	t.Cleanup(func() { runtimeDir = orig })
	runtimeDir = func(euid int) string { return "/r/" + strconv.Itoa(euid) }
	if got, want := userSocketPath(5), "/r/5/broker.sock"; got != want {
		t.Fatalf("userSocketPath(5) with replaced runtimeDir = %q, want %q", got, want)
	}
	if got, want := systemSocketPath(), "/r/0/broker.sock"; got != want {
		t.Fatalf("systemSocketPath() with replaced runtimeDir = %q, want %q", got, want)
	}
}

func resetFallbackBaseCache() {
	fallbackBaseCache.mu.Lock()
	fallbackBaseCache.dirs = make(map[int]string)
	fallbackBaseCache.mu.Unlock()
}

// TestDefaultFallbackRuntimeBasePerPlatform checks the platform branch of the
// fallback base: the logind directory on Linux and the getconf directory on
// macOS.
func TestDefaultFallbackRuntimeBasePerPlatform(t *testing.T) {
	if runtime.GOOS != "darwin" {
		got, err := defaultFallbackRuntimeBase(1234)
		if err != nil {
			t.Fatalf("defaultFallbackRuntimeBase: %v", err)
		}
		if want := "/run/user/1234"; got != want {
			t.Errorf("defaultFallbackRuntimeBase(1234) = %q, want %q", got, want)
		}
		return
	}

	resetFallbackBaseCache()
	got, err := defaultFallbackRuntimeBase(os.Geteuid())
	if err != nil {
		t.Fatalf("defaultFallbackRuntimeBase: %v", err)
	}
	if !filepath.IsAbs(got) {
		t.Errorf("defaultFallbackRuntimeBase = %q, want an absolute path", got)
	}
	info, err := os.Lstat(got)
	if err != nil {
		t.Fatalf("Lstat %s: %v", got, err)
	}
	if !info.IsDir() {
		t.Errorf("%s is not a directory", got)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != os.Geteuid() {
		t.Errorf("%s is not owned by uid %d", got, os.Geteuid())
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		t.Errorf("%s mode = %04o, want no group or other access", got, perm)
	}
}

// TestDarwinFallbackBaseCachesGetconf covers the in-process cache: the second
// lookup reuses the first result instead of starting getconf again.
func TestDarwinFallbackBaseCachesGetconf(t *testing.T) {
	resetFallbackBaseCache()
	oldOutput := getconfOutput
	t.Cleanup(func() {
		getconfOutput = oldOutput
		resetFallbackBaseCache()
	})

	calls := 0
	getconfOutput = func(context.Context) ([]byte, error) {
		calls++
		return []byte("/var/folders/xy/T\n"), nil
	}

	first, err := darwinFallbackBase(7001)
	if err != nil {
		t.Fatalf("darwinFallbackBase: %v", err)
	}
	second, err := darwinFallbackBase(7001)
	if err != nil {
		t.Fatalf("darwinFallbackBase (second): %v", err)
	}
	if first != "/var/folders/xy/T" || second != first {
		t.Errorf("results = %q and %q, want %q", first, second, "/var/folders/xy/T")
	}
	if calls != 1 {
		t.Errorf("getconf ran %d times for two lookups, want 1", calls)
	}
}

// TestDarwinFallbackBaseTimesOut covers the context deadline: a stalled
// getconf returns a deadline error instead of blocking the lookup.
func TestDarwinFallbackBaseTimesOut(t *testing.T) {
	resetFallbackBaseCache()
	oldOutput, oldTimeout := getconfOutput, fallbackBaseProbeTimeout
	t.Cleanup(func() {
		getconfOutput = oldOutput
		fallbackBaseProbeTimeout = oldTimeout
		resetFallbackBaseCache()
	})
	fallbackBaseProbeTimeout = 25 * time.Millisecond
	const deadlineBound = time.Second
	deadlines := make(chan time.Duration, 1)
	getconfOutput = func(ctx context.Context) ([]byte, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			deadlines <- -1
			return nil, errors.New("the getconf context has no deadline")
		}
		remaining := time.Until(deadline)
		deadlines <- remaining
		if remaining > deadlineBound {
			return nil, errors.New("the getconf probe timeout was not applied")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}

	_, err := darwinFallbackBase(7002)
	if err == nil {
		t.Fatal("darwinFallbackBase succeeded with a stalled getconf")
	}
	var got time.Duration
	select {
	case got = <-deadlines:
	default:
		t.Fatal("getconf was not called")
	}
	if got < 0 || got > deadlineBound {
		t.Fatalf("getconf context deadline was %v away, want about the %s probe timeout", got, fallbackBaseProbeTimeout)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want context.DeadlineExceeded", err)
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

// runtimeFallbackCases is the location-rule scenario table, duplicated in
// internal/config; the two packages implement the rule separately and must
// agree.
var runtimeFallbackCases = []struct {
	name         string
	setup        func(t *testing.T, preferred, fallback string)
	wantFallback bool
}{
	{
		name:  "preferred directory is absent",
		setup: func(t *testing.T, preferred, fallback string) {},
	},
	{
		name: "preferred directory is a symbolic link",
		setup: func(t *testing.T, preferred, fallback string) {
			target := filepath.Join(filepath.Dir(preferred), "target")
			mkdir(t, target, 0o700)
			symlink(t, target, preferred)
			mkdir(t, fallback, 0o700)
		},
		wantFallback: true,
	},
	{
		name: "preferred path is a regular file",
		setup: func(t *testing.T, preferred, fallback string) {
			writeFile(t, preferred)
			mkdir(t, fallback, 0o700)
		},
		wantFallback: true,
	},
	{
		name: "preferred is occupied and the fallback base is missing",
		setup: func(t *testing.T, preferred, fallback string) {
			target := filepath.Join(filepath.Dir(preferred), "target")
			mkdir(t, target, 0o700)
			symlink(t, target, preferred)
		},
	},
	{
		name: "preferred is occupied and the fallback base is accessible by group",
		setup: func(t *testing.T, preferred, fallback string) {
			target := filepath.Join(filepath.Dir(preferred), "target")
			mkdir(t, target, 0o700)
			symlink(t, target, preferred)
			mkdir(t, fallback, 0o700)
			if err := os.Chmod(fallback, 0o750); err != nil {
				t.Fatal(err)
			}
		},
	},
	{
		name: "preferred is occupied and the fallback base is usable",
		setup: func(t *testing.T, preferred, fallback string) {
			target := filepath.Join(filepath.Dir(preferred), "target")
			mkdir(t, target, 0o700)
			symlink(t, target, preferred)
			mkdir(t, fallback, 0o700)
		},
		wantFallback: true,
	},
}

func withRuntimeDirs(t *testing.T, preferred, fallback string) {
	t.Helper()
	oldPreferred := preferredRuntimeDir
	oldFallback := fallbackRuntimeBase
	preferredRuntimeDir = func(int) (string, error) { return preferred, nil }
	fallbackRuntimeBase = func(int) (string, error) { return fallback, nil }
	t.Cleanup(func() {
		preferredRuntimeDir = oldPreferred
		fallbackRuntimeBase = oldFallback
	})
}

func mkdir(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(path, mode); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

func symlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink %s: %v", link, err)
	}
}

func writeFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("occupied"), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// TestRuntimeDirTreatsAnotherAccountsDirectoryAsOccupied checks that a directory
// owned by another account counts as occupied and the fallback location is used.
func TestRuntimeDirTreatsAnotherAccountsDirectoryAsOccupied(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the fallback rule applies to non-root accounts")
	}
	info, err := os.Lstat("/")
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		t.Skipf("/ is not a plain directory on this platform")
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(st.Uid) == os.Geteuid() {
		t.Skip("/ is not owned by another account on this platform")
	}
	if !runtimeDirOccupied("/", os.Geteuid()) {
		t.Error("runtimeDirOccupied treated another account's directory as free")
	}

	base := t.TempDir()
	fallback := filepath.Join(base, "fallback")
	mkdir(t, fallback, 0o700)
	withRuntimeDirs(t, "/", fallback)
	if want, got := filepath.Join(fallback, "peers"), runtimeDir(os.Geteuid()); got != want {
		t.Errorf("runtimeDir() = %q, want the fallback %q", got, want)
	}
}

// TestRuntimeDirFallbackTable pins where the local client looks for the Broker's
// local socket, per the shared scenarios.
func TestRuntimeDirFallbackTable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the fallback rule applies to non-root accounts")
	}
	for _, tc := range runtimeFallbackCases {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			preferred := filepath.Join(base, "preferred")
			fallback := filepath.Join(base, "fallback")
			tc.setup(t, preferred, fallback)
			withRuntimeDirs(t, preferred, fallback)

			want := preferred
			if tc.wantFallback {
				want = filepath.Join(fallback, "peers")
			}
			if got := runtimeDir(os.Geteuid()); got != want {
				t.Errorf("runtimeDir() = %q, want %q", got, want)
			}
		})
	}
}
