package config

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestResolvePaths checks the path set for each deployment mode and the errors
// for a missing or empty home directory and an unknown mode.
func TestResolvePaths(t *testing.T) {
	base := t.TempDir()
	homeErr := errors.New("no home")
	wantRoot := "/run/peers"
	if runtime.GOOS == "darwin" {
		wantRoot = "/var/run/peers"
	}

	tests := []struct {
		name    string
		mode    Mode
		home    string
		homeErr error
		euid    int
		want    PathSet
		wantErr bool
	}{
		{
			name: "user mode uses the home directory",
			mode: ModeUser,
			home: base,
			euid: 1000,
			want: PathSet{
				RuntimeDir: runtimeDirPath(1000),
				ConfigFile: filepath.Join(base, ".peers", "config.yaml"),
				RelaysFile: filepath.Join(base, ".peers", "relays.yaml"),
				DataDir:    filepath.Join(base, ".peers"),
				StateDir:   filepath.Join(base, ".peers", "state"),
				AuditLog:   filepath.Join(base, ".peers", "state", "audit.log"),
			},
		},
		{
			name: "system mode uses fixed paths",
			mode: ModeSystem,
			euid: 0,
			want: PathSet{
				RuntimeDir: wantRoot,
				ConfigFile: "/etc/peers/config.yaml",
				RelaysFile: "/etc/peers/relays.yaml",
				DataDir:    "/var/lib/peers",
				StateDir:   "/var/lib/peers/state",
				AuditLog:   "/var/log/peers/audit.log",
			},
		},
		{
			name:    "home lookup failure",
			mode:    ModeUser,
			homeErr: homeErr,
			euid:    1000,
			wantErr: true,
		},
		{
			name:    "empty home directory",
			mode:    ModeUser,
			home:    "",
			euid:    1000,
			wantErr: true,
		},
		{
			name:    "unknown mode",
			mode:    Mode(99),
			euid:    1000,
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &core{
				mode: tc.mode,
				euid: func() int { return tc.euid },
				homeDir: func() (string, error) {
					return tc.home, tc.homeErr
				},
			}
			got, err := c.resolvePaths()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolvePaths() = %+v, want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolvePaths() error = %v", err)
			}
			if got != tc.want {
				t.Fatalf("resolvePaths() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// withHomeDirSource replaces the home-directory lookup for one test.
func withHomeDirSource(t *testing.T, src func() (string, error)) {
	t.Helper()
	old := homeDirSource
	homeDirSource = src
	t.Cleanup(func() { homeDirSource = old })
}

// TestBrokerDataDirs checks BrokerDataDirs without Load and while an embedded
// configuration is loaded: the system directory is fixed, the user directory
// follows the home lookup, and a failed or empty home leaves the user directory
// empty with the lookup's error.
func TestBrokerDataDirs(t *testing.T) {
	const wantSystem = "/var/lib/peers"
	installCoreForTest(t, nil)

	home := t.TempDir()
	withHomeDirSource(t, func() (string, error) { return home, nil })
	wantUser := filepath.Join(home, ".peers")

	check := func(t *testing.T) {
		t.Helper()
		system, user, err := BrokerDataDirs()
		if err != nil {
			t.Fatalf("BrokerDataDirs() error = %v", err)
		}
		if system != wantSystem {
			t.Errorf("system = %q, want %q", system, wantSystem)
		}
		if user != wantUser {
			t.Errorf("user = %q, want %q", user, wantUser)
		}
	}

	t.Run("without Load", check)

	t.Run("while an embedded configuration is loaded", func(t *testing.T) {
		if err := LoadEmbedded(EmbeddedOptions{Logger: slog.New(&recordHandler{})}); err != nil {
			t.Fatalf("LoadEmbedded() error = %v", err)
		}
		t.Cleanup(Close)
		check(t)
	})

	for _, tc := range []struct {
		name string
		src  func() (string, error)
	}{
		{name: "home lookup failure", src: func() (string, error) { return "", errors.New("no home") }},
		{name: "empty home directory", src: func() (string, error) { return "", nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withHomeDirSource(t, tc.src)
			_, wantErr := userHomeDir(tc.src)

			system, user, err := BrokerDataDirs()
			if system != wantSystem {
				t.Errorf("system = %q, want %q", system, wantSystem)
			}
			if user != "" {
				t.Errorf("user = %q, want empty", user)
			}
			if err == nil || err.Error() != wantErr.Error() {
				t.Errorf("err = %v, want %v", err, wantErr)
			}
		})
	}
}

// TestRuntimeDirPath checks the runtime directory path for root and a non-root
// account.
func TestRuntimeDirPath(t *testing.T) {
	wantRoot := "/run/peers"
	if runtime.GOOS == "darwin" {
		wantRoot = "/var/run/peers"
	}
	if got := runtimeDirPath(0); got != wantRoot {
		t.Errorf("runtimeDirPath(0) = %q, want %q", got, wantRoot)
	}
	if got := runtimeDirPath(1000); got != "/tmp/peers-1000" {
		t.Errorf("runtimeDirPath(1000) = %q, want /tmp/peers-1000", got)
	}
}

// TestREQBrokerConfig013_AccountLockPathDependsOnAccount checks that the account
// lock path depends only on the account.
func TestREQBrokerConfig013_AccountLockPathDependsOnAccount(t *testing.T) {
	first := accountLockPath(1000)
	second := accountLockPath(1000)
	other := accountLockPath(1001)

	if first != second {
		t.Fatalf("accountLockPath is not deterministic: %q != %q", first, second)
	}
	if first == other {
		t.Fatalf("accountLockPath(1000) and accountLockPath(1001) are both %q", first)
	}
	if filepath.Base(first) != "broker.lock" {
		t.Fatalf("accountLockPath(1000) = %q, want a broker.lock path", first)
	}
	if first != filepath.Join(runtimeDirPath(1000), "broker.lock") {
		t.Fatalf("accountLockPath(1000) = %q, want it under the runtime directory", first)
	}
}

// TestCheckRuntimeDir_NonRootPermissionRule checks the runtime permission rule
// for a non-root account.
func TestCheckRuntimeDir_NonRootPermissionRule(t *testing.T) {
	tests := []struct {
		perm    os.FileMode
		wantErr bool
	}{
		{0o700, false},
		{0o500, false},
		{0o750, true},
		{0o710, true},
		{0o701, true},
		{0o755, true},
	}
	for _, tc := range tests {
		err := checkDirPermission(tc.perm, 1000, permRuntime)
		if tc.wantErr && err == nil {
			t.Errorf("checkDirPermission(%#o, non-root, runtime) = nil, want an error", tc.perm)
		}
		if !tc.wantErr && err != nil {
			t.Errorf("checkDirPermission(%#o, non-root, runtime) = %v, want nil", tc.perm, err)
		}
	}
}

// TestCheckRuntimeDir_RootPermissionRule checks the runtime permission rule for
// root.
func TestCheckRuntimeDir_RootPermissionRule(t *testing.T) {
	tests := []struct {
		perm    os.FileMode
		wantErr bool
	}{
		{0o755, false},
		{0o750, false},
		{0o700, false},
		{0o775, true},
		{0o757, true},
		{0o777, true},
	}
	for _, tc := range tests {
		err := checkDirPermission(tc.perm, 0, permRuntime)
		if tc.wantErr && err == nil {
			t.Errorf("checkDirPermission(%#o, root, runtime) = nil, want an error", tc.perm)
		}
		if !tc.wantErr && err != nil {
			t.Errorf("checkDirPermission(%#o, root, runtime) = %v, want nil", tc.perm, err)
		}
	}
}

// TestCheckRuntimeDir_DataAndSharedRules checks the private and shared
// directory permission rules.
func TestCheckRuntimeDir_DataAndSharedRules(t *testing.T) {
	if err := checkDirPermission(0o700, 1000, permData); err != nil {
		t.Errorf("private directory 0700 rejected: %v", err)
	}
	if err := checkDirPermission(0o750, 1000, permData); err == nil {
		t.Error("private directory 0750 accepted, want a rejection")
	}
	if err := checkDirPermission(0o755, 0, permShared); err != nil {
		t.Errorf("shared directory 0755 rejected: %v", err)
	}
	if err := checkDirPermission(0o775, 0, permShared); err == nil {
		t.Error("shared directory 0775 accepted, want a rejection")
	}
}

// TestCheckRuntimeDir_RejectsWrongOwner checks that validateDir refuses a
// directory owned by another account.
func TestCheckRuntimeDir_RejectsWrongOwner(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	other := 1
	if os.Geteuid() == 1 {
		other = 2
	}
	if other == os.Geteuid() {
		other = os.Geteuid() + 1
	}
	if err := validateDir(dir, other, permRuntime); err == nil {
		t.Fatalf("validateDir accepted a directory owned by uid %d, asked for %d", os.Geteuid(), other)
	} else if !strings.Contains(err.Error(), "owned by uid") {
		t.Fatalf("validateDir error = %v, want it to name the owner mismatch", err)
	}
}

// TestCheckRuntimeDir_RejectsSymlink checks that validateDir refuses a symbolic
// link.
func TestCheckRuntimeDir_RejectsSymlink(t *testing.T) {
	base := t.TempDir()
	real := filepath.Join(base, "real")
	if err := os.Mkdir(real, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	if err := validateDir(link, os.Geteuid(), permRuntime); err == nil {
		t.Fatal("validateDir accepted a symbolic link")
	} else if !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("validateDir error = %v, want it to mention a symbolic link", err)
	}
}

// TestCheckRuntimeDir_RejectsNonDirectory checks that validateDir refuses a
// regular file.
func TestCheckRuntimeDir_RejectsNonDirectory(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := validateDir(file, os.Geteuid(), permRuntime); err == nil {
		t.Fatal("validateDir accepted a regular file")
	} else if !strings.Contains(err.Error(), "not a directory") {
		t.Fatalf("validateDir error = %v, want it to mention that it is not a directory", err)
	}
}

// TestCheckRuntimeDir_CreatesAndChecksDirectory checks that ensureDir creates a
// private directory and then refuses one readable by group or other.
func TestCheckRuntimeDir_CreatesAndChecksDirectory(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "runtime")
	if err := ensureDir(dir, 0o700, os.Geteuid(), permData); err != nil {
		t.Fatalf("ensureDir() error = %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("new private directory has mode %#o, want no group or other bits", info.Mode().Perm())
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ensureDir(dir, 0o700, os.Geteuid(), permData); err == nil {
		t.Fatal("ensureDir accepted a directory readable by group and other")
	}
}

func withTemporaryRuntimeRoot(t *testing.T, root string) {
	t.Helper()
	old := runtimeRoot
	runtimeRoot = func(int) string { return root }
	t.Cleanup(func() { runtimeRoot = old })
}

// TestAccountLockTemporaryRoot checks that CheckRuntimeDir creates the runtime
// directory under a temporary root and that AccountLock reports the lock path
// beneath it.
func TestAccountLockTemporaryRoot(t *testing.T) {
	_ = takeAccountInitErr()
	root := filepath.Join(t.TempDir(), "runtime")
	withTemporaryRuntimeRoot(t, root)

	if err := CheckRuntimeDir(); err != nil {
		t.Fatalf("CheckRuntimeDir() error = %v", err)
	}
	info, err := os.Lstat(root)
	if err != nil {
		t.Fatalf("lstat %s: %v", root, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", root)
	}
	if got, want := AccountLock(), filepath.Join(root, "broker.lock"); got != want {
		t.Fatalf("AccountLock() = %q, want %q", got, want)
	}
	if err := takeAccountInitErr(); err != nil {
		t.Fatalf("AccountLock recorded an error for a valid temporary root: %v", err)
	}
}

// TestAccountLockRuntimeDirFailureIsRemembered checks that AccountLock still
// returns the lock path and remembers a runtime-directory creation failure for
// the next Load.
func TestAccountLockRuntimeDirFailureIsRemembered(t *testing.T) {
	_ = takeAccountInitErr()
	blocker := filepath.Join(t.TempDir(), "blocker")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(blocker, "runtime")
	withTemporaryRuntimeRoot(t, root)

	if err := CheckRuntimeDir(); err == nil {
		t.Fatal("CheckRuntimeDir() under a regular file returned no error")
	}

	if got, want := AccountLock(), filepath.Join(root, "broker.lock"); got != want {
		t.Fatalf("AccountLock() = %q, want %q even when the directory cannot be created", got, want)
	}
	err := takeAccountInitErr()
	if err == nil {
		t.Fatal("AccountLock did not remember the runtime-directory failure")
	}
	if !strings.Contains(err.Error(), "cannot create") {
		t.Fatalf("remembered error = %v, want it to name the failed directory creation", err)
	}
	if second := takeAccountInitErr(); second != nil {
		t.Fatalf("the remembered error is not consumed once: %v", second)
	}
}

// TestAccountLockRuntimeDirPermissionFailureIsRemembered checks that AccountLock
// remembers a runtime-directory permission failure for the next Load.
func TestAccountLockRuntimeDirPermissionFailureIsRemembered(t *testing.T) {
	_ = takeAccountInitErr()
	root := filepath.Join(t.TempDir(), "runtime")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	forbidden := os.FileMode(0o750)
	if os.Geteuid() == 0 {
		forbidden = 0o777
	}
	if err := os.Chmod(root, forbidden); err != nil {
		t.Fatal(err)
	}
	withTemporaryRuntimeRoot(t, root)

	if err := CheckRuntimeDir(); err == nil {
		t.Fatalf("CheckRuntimeDir() accepted a runtime directory with mode %#o", forbidden)
	}
	if got, want := AccountLock(), filepath.Join(root, "broker.lock"); got != want {
		t.Fatalf("AccountLock() = %q, want %q", got, want)
	}
	if err := takeAccountInitErr(); err == nil {
		t.Fatal("AccountLock did not remember the permission failure")
	}
}

// withZeroUmask clears the process umask for the test and restores it when the
// test ends. Tests must not run in parallel while the umask is cleared.
func withZeroUmask(t *testing.T) {
	t.Helper()
	old := syscall.Umask(0)
	t.Cleanup(func() { syscall.Umask(old) })
}

// withDirOwner makes the directory-owner lookup report owner for every entry.
func withDirOwner(t *testing.T, owner int) {
	t.Helper()
	old := dirOwnerUID
	dirOwnerUID = func(os.FileInfo) (int, bool) { return owner, true }
	t.Cleanup(func() { dirOwnerUID = old })
}

// assertDirMode checks that path is a directory whose permission bits are want.
func assertDirMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", path)
	}
	if perm := info.Mode().Perm(); perm != want {
		t.Fatalf("%s mode = %#o, want %#o", path, perm, want)
	}
}

// TestResolvePathsOccupiedRuntimeDirWithoutFallback checks that a runtime
// directory held by another account with no usable fallback is an error.
func TestResolvePathsOccupiedRuntimeDirWithoutFallback(t *testing.T) {
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	target := filepath.Join(base, "target")
	mkdir(t, target, 0o700)
	symlink(t, target, preferred)
	missingBase := filepath.Join(base, "missing")

	oldRoot, oldFallback := runtimeRoot, runtimeFallbackBase
	runtimeRoot = func(int) string { return preferred }
	runtimeFallbackBase = func(int) (string, error) { return missingBase, nil }
	t.Cleanup(func() {
		runtimeRoot = oldRoot
		runtimeFallbackBase = oldFallback
	})

	c := &core{
		mode:    ModeUser,
		euid:    func() int { return 1000 },
		homeDir: func() (string, error) { return base, nil },
	}
	paths, err := c.resolvePaths()
	if err == nil {
		t.Fatalf("resolvePaths() = %+v, want an error", paths)
	}
	if !strings.Contains(err.Error(), "no other runtime directory is available") {
		t.Fatalf("error = %v, want it to say no other runtime directory is available", err)
	}
}

// TestDarwinFallbackBaseRejectsEmptyOutput checks that an empty getconf answer
// is an error and yields no fallback base.
func TestDarwinFallbackBaseRejectsEmptyOutput(t *testing.T) {
	resetFallbackBaseCache()
	old := getconfOutput
	getconfOutput = func(context.Context) ([]byte, error) { return []byte("  \n"), nil }
	t.Cleanup(func() {
		getconfOutput = old
		resetFallbackBaseCache()
	})

	dir, err := darwinFallbackBase(7100)
	if err == nil {
		t.Fatalf("an empty getconf answer was accepted as %q", dir)
	}
	if dir != "" {
		t.Fatalf("darwinFallbackBase returned %q with an error, want an empty string", dir)
	}
	if !strings.Contains(err.Error(), "empty") {
		t.Fatalf("error = %v, want it to name the empty answer", err)
	}
}

// TestUsableFallbackBaseRejectsUnsafeBases checks that a symbolic link, a
// regular file and a directory owned by another account are refused as a
// fallback base while a private directory is accepted.
func TestUsableFallbackBaseRejectsUnsafeBases(t *testing.T) {
	euid := os.Geteuid()
	base := t.TempDir()

	target := filepath.Join(base, "target")
	mkdir(t, target, 0o700)
	link := filepath.Join(base, "link")
	symlink(t, target, link)
	if usableFallbackBase(link, euid) {
		t.Error("a symbolic link was accepted as a fallback base")
	}

	file := filepath.Join(base, "file")
	writeFile(t, file)
	if usableFallbackBase(file, euid) {
		t.Error("a regular file was accepted as a fallback base")
	}

	other := filepath.Join(base, "other")
	mkdir(t, other, 0o700)
	if usableFallbackBase(other, euid+1) {
		t.Errorf("a directory owned by uid %d was accepted for uid %d", euid, euid+1)
	}

	good := filepath.Join(base, "good")
	mkdir(t, good, 0o700)
	if !usableFallbackBase(good, euid) {
		t.Error("a private directory owned by this account was refused")
	}
}

// withCandidatesSeams replaces the two runtime-directory seams for one test.
func withCandidatesSeams(t *testing.T, preferred, fallbackBase string, fallbackErr error) {
	t.Helper()
	oldRoot, oldFallback := runtimeRoot, runtimeFallbackBase
	runtimeRoot = func(int) string { return preferred }
	runtimeFallbackBase = func(int) (string, error) {
		if fallbackErr != nil {
			return "", fallbackErr
		}
		return fallbackBase, nil
	}
	t.Cleanup(func() {
		runtimeRoot = oldRoot
		runtimeFallbackBase = oldFallback
	})
}

// TestRuntimeDirCandidates covers the list of runtime directories a Broker may
// run in: root has one, a user has the preferred one plus the fallback, an
// unavailable fallback leaves only the preferred one, and a fallback equal to
// the preferred one is not repeated.
func TestRuntimeDirCandidates(t *testing.T) {
	const userEUID = 1001
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	fallbackBase := filepath.Join(base, "fallback")

	t.Run("root has only the preferred directory", func(t *testing.T) {
		withCandidatesSeams(t, preferred, fallbackBase, nil)
		if got := runtimeDirCandidates(0); !slices.Equal(got, []string{preferred}) {
			t.Fatalf("runtimeDirCandidates(0) = %v, want [%s]", got, preferred)
		}
	})

	t.Run("a user has the preferred and the fallback directory", func(t *testing.T) {
		withCandidatesSeams(t, preferred, fallbackBase, nil)
		want := []string{preferred, filepath.Join(fallbackBase, "peers")}
		if got := runtimeDirCandidates(userEUID); !slices.Equal(got, want) {
			t.Fatalf("runtimeDirCandidates(%d) = %v, want %v", userEUID, got, want)
		}
	})

	t.Run("an unavailable fallback leaves only the preferred directory", func(t *testing.T) {
		withCandidatesSeams(t, preferred, "", errors.New("no base"))
		if got := runtimeDirCandidates(userEUID); !slices.Equal(got, []string{preferred}) {
			t.Fatalf("runtimeDirCandidates(%d) = %v, want [%s]", userEUID, got, preferred)
		}
	})

	t.Run("a fallback equal to the preferred is not repeated", func(t *testing.T) {
		same := filepath.Join(fallbackBase, "peers")
		withCandidatesSeams(t, same, fallbackBase, nil)
		if got := runtimeDirCandidates(userEUID); !slices.Equal(got, []string{same}) {
			t.Fatalf("runtimeDirCandidates(%d) = %v, want [%s]", userEUID, got, same)
		}
	})
}

// TestAccountLockCandidatesExportedEntry checks the exported list: one
// broker.lock path per runtime directory the account's Broker may use.
func TestAccountLockCandidatesExportedEntry(t *testing.T) {
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	fallbackBase := filepath.Join(base, "fallback")
	withCandidatesSeams(t, preferred, fallbackBase, nil)

	want := []string{filepath.Join(preferred, "broker.lock")}
	if os.Geteuid() != 0 {
		want = append(want, filepath.Join(fallbackBase, "peers", "broker.lock"))
	}
	if got := AccountLockCandidates(); !slices.Equal(got, want) {
		t.Fatalf("AccountLockCandidates() = %v, want %v", got, want)
	}
}

// TestRuntimeDirExportedEntry checks the exported runtime-directory lookup for
// both a user account and root.
func TestRuntimeDirExportedEntry(t *testing.T) {
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	withCandidatesSeams(t, preferred, filepath.Join(base, "fallback"), nil)

	if got := RuntimeDir(1001); got != preferred {
		t.Fatalf("RuntimeDir(1001) = %q, want %q", got, preferred)
	}
	if got := RuntimeDir(0); got != preferred {
		t.Fatalf("RuntimeDir(0) = %q, want %q", got, preferred)
	}
}

// TestValidateDirReportsInspectFailure covers the first check: a path that
// cannot be inspected is an error naming the path.
func TestValidateDirReportsInspectFailure(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	err := validateDir(missing, os.Geteuid(), permRuntime)
	if err == nil {
		t.Fatal("validateDir accepted a path that does not exist")
	}
	if !strings.Contains(err.Error(), "cannot inspect") {
		t.Fatalf("error = %v, want it to name the failed inspection", err)
	}
}

// TestValidateDirReportsOpenFailure checks that a directory this account cannot
// open is an error.
func TestValidateDirReportsOpenFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can open a mode-0000 directory")
	}
	dir := filepath.Join(t.TempDir(), "closed")
	if err := os.Mkdir(dir, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	err := validateDir(dir, os.Geteuid(), permRuntime)
	if err == nil {
		t.Fatal("validateDir accepted a directory it cannot open")
	}
	if !strings.Contains(err.Error(), "cannot open") {
		t.Fatalf("error = %v, want it to name the failed open", err)
	}
}

// TestEnsureRuntimeDirRootMode checks that root's runtime directory is created
// with mode 0755.
func TestEnsureRuntimeDirRootMode(t *testing.T) {
	withZeroUmask(t)
	withDirOwner(t, 0)
	base := t.TempDir()
	preferred := filepath.Join(base, "runtime")

	oldRoot := runtimeRoot
	runtimeRoot = func(int) string { return preferred }
	t.Cleanup(func() { runtimeRoot = oldRoot })

	got, err := ensureRuntimeDir(0)
	if err != nil {
		t.Fatalf("ensureRuntimeDir(0): %v", err)
	}
	if got != preferred {
		t.Fatalf("ensureRuntimeDir(0) = %q, want %q", got, preferred)
	}
	assertDirMode(t, preferred, 0o755)
}

// TestEnsureRuntimeDirRootModeUnderTightUmask checks that root's runtime
// directory gets mode 0755 under a umask of 027.
func TestEnsureRuntimeDirRootModeUnderTightUmask(t *testing.T) {
	old := syscall.Umask(0o027)
	t.Cleanup(func() { syscall.Umask(old) })
	withDirOwner(t, 0)
	base := t.TempDir()
	preferred := filepath.Join(base, "runtime")

	oldRoot := runtimeRoot
	runtimeRoot = func(int) string { return preferred }
	t.Cleanup(func() { runtimeRoot = oldRoot })

	got, err := ensureRuntimeDir(0)
	if err != nil {
		t.Fatalf("ensureRuntimeDir(0): %v", err)
	}
	if got != preferred {
		t.Fatalf("ensureRuntimeDir(0) = %q, want %q", got, preferred)
	}
	assertDirMode(t, preferred, 0o755)
}

// TestEnsureDirDoesNotFollowASwappedSymlink checks that a symbolic link another
// account puts at the path after the creation and before the mode is set is
// neither followed nor changed: ensureDir refuses it and its target keeps its
// mode.
func TestEnsureDirDoesNotFollowASwappedSymlink(t *testing.T) {
	base := t.TempDir()
	path := filepath.Join(base, "created")
	target := filepath.Join(base, "target")
	mkdir(t, target, 0o750)

	old := afterDirCreate
	afterDirCreate = func(string) {
		if err := os.Remove(path); err != nil {
			t.Fatalf("remove the created directory: %v", err)
		}
		symlink(t, target, path)
	}
	t.Cleanup(func() { afterDirCreate = old })

	err := ensureDir(path, 0o755, os.Geteuid(), permShared)
	if err == nil {
		t.Fatal("ensureDir accepted a symbolic link placed at the path")
	}
	if !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("error = %v, want it to name the symbolic link", err)
	}
	assertDirMode(t, target, 0o750)
}

// TestPrepareDataDirsModesUnderUmask checks that a directory prepareDataDirs
// creates gets its required mode whatever the process umask: the system
// /etc/peers and /var/log/peers with 0755, the system data directory with 0700,
// and the user data directory with 0700. A directory that already exists keeps
// the mode it had.
func TestPrepareDataDirsModesUnderUmask(t *testing.T) {
	systemPaths := func(base string) PathSet {
		dataDir := filepath.Join(base, "var", "lib", "peers")
		return PathSet{
			ConfigFile: filepath.Join(base, "etc", "peers", "config.yaml"),
			DataDir:    dataDir,
			StateDir:   filepath.Join(dataDir, "state"),
			AuditLog:   filepath.Join(base, "var", "log", "peers", "audit.log"),
		}
	}

	for _, mask := range []int{0o027, 0o077} {
		t.Run(fmt.Sprintf("umask %03o", mask), func(t *testing.T) {
			old := syscall.Umask(mask)
			t.Cleanup(func() { syscall.Umask(old) })

			t.Run("system", func(t *testing.T) {
				withDirOwner(t, 0)
				base := t.TempDir()
				paths := systemPaths(base)
				c := &core{mode: ModeSystem, euid: func() int { return 0 }}

				if err := c.prepareDataDirs(paths); err != nil {
					t.Fatalf("prepareDataDirs: %v", err)
				}
				assertDirMode(t, filepath.Dir(paths.ConfigFile), 0o755)
				assertDirMode(t, paths.DataDir, 0o700)
				assertDirMode(t, paths.StateDir, 0o700)
				assertDirMode(t, filepath.Dir(paths.AuditLog), 0o755)
			})

			t.Run("user", func(t *testing.T) {
				base := t.TempDir()
				dataDir := filepath.Join(base, "home", ".peers")
				c := &core{mode: ModeUser, euid: os.Geteuid}

				if err := c.prepareDataDirs(PathSet{DataDir: dataDir}); err != nil {
					t.Fatalf("prepareDataDirs: %v", err)
				}
				assertDirMode(t, dataDir, 0o700)
				assertDirMode(t, filepath.Join(dataDir, "state"), 0o700)
			})
		})
	}

	t.Run("an existing directory keeps its mode", func(t *testing.T) {
		old := syscall.Umask(0o077)
		t.Cleanup(func() { syscall.Umask(old) })
		withDirOwner(t, 0)
		base := t.TempDir()
		paths := systemPaths(base)
		mkdir(t, filepath.Dir(paths.ConfigFile), 0o750)
		c := &core{mode: ModeSystem, euid: func() int { return 0 }}

		if err := c.prepareDataDirs(paths); err != nil {
			t.Fatalf("prepareDataDirs: %v", err)
		}
		assertDirMode(t, filepath.Dir(paths.ConfigFile), 0o750)
		assertDirMode(t, paths.DataDir, 0o700)
		assertDirMode(t, paths.StateDir, 0o700)
		assertDirMode(t, filepath.Dir(paths.AuditLog), 0o755)
	})
}

// TestPrepareDataDirsSystemPaths covers the system-mode directory rules: the
// configuration and audit directories are readable by group and other but not
// writable, the data directory is private, and a failure at any step stops the
// ones after it.
func TestPrepareDataDirsSystemPaths(t *testing.T) {
	withZeroUmask(t)
	withDirOwner(t, 0)
	euid := func() int { return 0 }

	systemPaths := func(base string) PathSet {
		dataDir := filepath.Join(base, "var", "lib", "peers")
		return PathSet{
			ConfigFile: filepath.Join(base, "etc", "peers", "config.yaml"),
			DataDir:    dataDir,
			StateDir:   filepath.Join(dataDir, "state"),
			AuditLog:   filepath.Join(base, "var", "log", "peers", "audit.log"),
		}
	}

	t.Run("creates every system directory with its rule's mode", func(t *testing.T) {
		base := t.TempDir()
		paths := systemPaths(base)
		c := &core{mode: ModeSystem, euid: euid}

		if err := c.prepareDataDirs(paths); err != nil {
			t.Fatalf("prepareDataDirs: %v", err)
		}
		assertDirMode(t, filepath.Dir(paths.ConfigFile), 0o755)
		assertDirMode(t, paths.DataDir, 0o700)
		assertDirMode(t, paths.StateDir, 0o700)
		assertDirMode(t, filepath.Dir(paths.AuditLog), 0o755)
	})

	t.Run("stops when the configuration directory cannot be created", func(t *testing.T) {
		base := t.TempDir()
		paths := systemPaths(base)
		configDir := filepath.Dir(paths.ConfigFile)
		mkdir(t, filepath.Dir(configDir), 0o755)
		writeFile(t, configDir) // a regular file blocks the directory creation
		c := &core{mode: ModeSystem, euid: euid}

		err := c.prepareDataDirs(paths)
		if err == nil {
			t.Fatal("prepareDataDirs accepted a configuration directory that is a regular file")
		}
		if !strings.Contains(err.Error(), "not a directory") {
			t.Fatalf("error = %v, want it to refuse the regular file at the directory's path", err)
		}
		if _, statErr := os.Lstat(paths.DataDir); statErr == nil {
			t.Error("the data directory was created after the configuration directory failed")
		}
	})

	t.Run("tightens a data directory accessible by group", func(t *testing.T) {
		base := t.TempDir()
		paths := systemPaths(base)
		mkdir(t, paths.DataDir, 0o755)
		rec := &recordHandler{}
		c := &core{mode: ModeSystem, euid: euid, logger: slog.New(rec)}

		if err := c.prepareDataDirs(paths); err != nil {
			t.Fatalf("prepareDataDirs: %v", err)
		}
		assertDirMode(t, paths.DataDir, 0o700)
		assertDirMode(t, paths.StateDir, 0o700)
		assertDirMode(t, filepath.Dir(paths.AuditLog), 0o755)
		repairs := ownedModeRepairedRecords(rec.snapshot())
		if len(repairs) != 1 {
			t.Fatalf("mode_repaired records = %d, want 1 for the data directory", len(repairs))
		}
		attrs := ownedRecordAttrs(repairs[0])
		if attrs["path"] != paths.DataDir || attrs["old_mode"] != "0755" || attrs["new_mode"] != "0700" {
			t.Errorf("mode_repaired attrs = %v, want the data directory tightened from 0755 to 0700", attrs)
		}
	})

	t.Run("stops when the audit directory is writable by group", func(t *testing.T) {
		base := t.TempDir()
		paths := systemPaths(base)
		auditDir := filepath.Dir(paths.AuditLog)
		mkdir(t, auditDir, 0o777)
		c := &core{mode: ModeSystem, euid: euid}

		err := c.prepareDataDirs(paths)
		if err == nil {
			t.Fatal("prepareDataDirs accepted an audit directory writable by group")
		}
		if !strings.Contains(err.Error(), "group or world writable") {
			t.Fatalf("error = %v, want it to name the group or world write access", err)
		}
		assertDirMode(t, paths.DataDir, 0o700)
	})
}

func resetFallbackBaseCache() {
	fallbackBaseCache.mu.Lock()
	fallbackBaseCache.dirs = make(map[int]string)
	fallbackBaseCache.mu.Unlock()
}

// TestDefaultRuntimeFallbackBasePerPlatform checks the logind directory on
// Linux and the getconf per-user temporary directory on macOS.
func TestDefaultRuntimeFallbackBasePerPlatform(t *testing.T) {
	if runtime.GOOS != "darwin" {
		got, err := defaultRuntimeFallbackBase(1234)
		if err != nil {
			t.Fatalf("defaultRuntimeFallbackBase: %v", err)
		}
		if want := "/run/user/1234"; got != want {
			t.Errorf("defaultRuntimeFallbackBase(1234) = %q, want %q", got, want)
		}
		return
	}

	resetFallbackBaseCache()
	got, err := defaultRuntimeFallbackBase(os.Geteuid())
	if err != nil {
		t.Fatalf("defaultRuntimeFallbackBase: %v", err)
	}
	if !filepath.IsAbs(got) {
		t.Errorf("defaultRuntimeFallbackBase = %q, want an absolute path", got)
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

// TestDarwinFallbackBaseCachesGetconf checks that a second darwinFallbackBase
// lookup reuses the cached getconf result.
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

// TestDarwinFallbackBaseTimesOut checks that a stalled getconf returns a
// deadline error.
func TestDarwinFallbackBaseTimesOut(t *testing.T) {
	resetFallbackBaseCache()
	oldOutput, oldTimeout := getconfOutput, fallbackBaseProbeTimeout
	t.Cleanup(func() {
		getconfOutput = oldOutput
		fallbackBaseProbeTimeout = oldTimeout
		resetFallbackBaseCache()
	})
	fallbackBaseProbeTimeout = 25 * time.Millisecond
	// The test reads the deadline the product passed, so a probe with no
	// deadline or a far-off one fails at once instead of blocking.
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

// runtimeFallbackCases is shared with the mcpserver package, which implements
// the same rule separately, so the two must agree on the location.
var runtimeFallbackCases = []struct {
	name         string
	setup        func(t *testing.T, preferred, fallback string)
	wantFallback bool
	configErr    bool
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
		configErr: true,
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
		configErr: true,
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
	oldRoot := runtimeRoot
	oldFallback := runtimeFallbackBase
	runtimeRoot = func(int) string { return preferred }
	runtimeFallbackBase = func(int) (string, error) { return fallback, nil }
	t.Cleanup(func() {
		runtimeRoot = oldRoot
		runtimeFallbackBase = oldFallback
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

// TestRuntimeDirFallbackTable checks that the runtime directory follows each
// fallback case and reports an error when no fallback is available.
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

			if tc.configErr {
				_, err := ensureRuntimeDir(os.Geteuid())
				if err == nil {
					t.Fatal("ensureRuntimeDir accepted an occupied preferred directory with no fallback")
				}
				if !strings.Contains(err.Error(), "no other runtime directory is available") {
					t.Errorf("ensureRuntimeDir error = %v, want it to say no other runtime directory is available", err)
				}
				return
			}

			want := preferred
			if tc.wantFallback {
				want = filepath.Join(fallback, "peers")
			}
			if got := runtimeDirPath(os.Geteuid()); got != want {
				t.Errorf("runtimeDirPath() = %q, want %q", got, want)
			}
		})
	}
}

// TestEnsureRuntimeDirUsesTheFallback covers the creation path: an occupied
// preferred directory yields the fallback directory, created and checked like a
// user runtime directory.
func TestEnsureRuntimeDirUsesTheFallback(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the fallback rule applies to non-root accounts")
	}
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	fallback := filepath.Join(base, "fallback")
	target := filepath.Join(base, "target")
	mkdir(t, target, 0o700)
	symlink(t, target, preferred)
	mkdir(t, fallback, 0o700)
	withRuntimeDirs(t, preferred, fallback)

	got, err := ensureRuntimeDir(os.Geteuid())
	if err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	want := filepath.Join(fallback, "peers")
	if got != want {
		t.Fatalf("ensureRuntimeDir() = %q, want the fallback %q", got, want)
	}
	info, err := os.Lstat(got)
	if err != nil {
		t.Fatal(err)
	}
	if !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		t.Errorf("fallback directory mode = %v, want a private directory", info.Mode())
	}
}

// TestEnsureRuntimeDirRefusesOwnedPreferredWithLoosePermissions checks that a
// preferred directory this account owns with loose permissions is refused
// instead of falling back.
func TestEnsureRuntimeDirRefusesOwnedPreferredWithLoosePermissions(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the fallback rule applies to non-root accounts")
	}
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	fallback := filepath.Join(base, "fallback")
	mkdir(t, preferred, 0o700)
	if err := os.Chmod(preferred, 0o750); err != nil {
		t.Fatal(err)
	}
	mkdir(t, fallback, 0o700)
	withRuntimeDirs(t, preferred, fallback)

	if _, err := ensureRuntimeDir(os.Geteuid()); err == nil {
		t.Fatal("ensureRuntimeDir accepted a preferred directory accessible by group")
	}
	if _, err := os.Lstat(filepath.Join(fallback, "peers")); err == nil {
		t.Error("the fallback was created for a preferred directory this account owns")
	}
}

// TestRuntimeDirTreatsAnotherAccountsDirectoryAsOccupied checks that a plain
// directory owned by another account counts as occupied.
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
	if owner, ok := dirOwnerUID(info); !ok || owner == os.Geteuid() {
		t.Skip("/ is not owned by another account on this platform")
	}

	base := t.TempDir()
	fallback := filepath.Join(base, "fallback")
	mkdir(t, fallback, 0o700)
	withRuntimeDirs(t, "/", fallback)

	want := filepath.Join(fallback, "peers")
	if got := runtimeDirPath(os.Geteuid()); got != want {
		t.Errorf("runtimeDirPath() = %q, want the fallback %q", got, want)
	}
}

// TestEnsureRuntimeDirReResolvesWhenThePreferredPathIsTakenInBetween checks that
// the runtime directory is re-resolved when the preferred path is taken before
// it is created.
func TestEnsureRuntimeDirReResolvesWhenThePreferredPathIsTakenInBetween(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the fallback rule applies to non-root accounts")
	}
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	fallback := filepath.Join(base, "fallback")
	mkdir(t, preferred, 0o700)
	mkdir(t, fallback, 0o700)
	withRuntimeDirs(t, preferred, fallback)

	euid := os.Geteuid()
	oldOwner := dirOwnerUID
	lookups := 0
	dirOwnerUID = func(info os.FileInfo) (int, bool) {
		if info.Name() != filepath.Base(preferred) {
			return oldOwner(info)
		}
		lookups++
		if lookups == 1 {
			return euid, true
		}
		return euid + 1, true
	}
	t.Cleanup(func() { dirOwnerUID = oldOwner })

	got, err := ensureRuntimeDir(euid)
	if err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	if want := filepath.Join(fallback, "peers"); got != want {
		t.Fatalf("ensureRuntimeDir() = %q, want the fallback %q after re-resolving", got, want)
	}
	if lookups < 2 {
		t.Fatalf("the owner was read %d times, want the directory re-resolved after it was taken", lookups)
	}
}

// TestResolvePathsRecordsTheFallback covers the PathSet the Broker logs from.
func TestResolvePathsRecordsTheFallback(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the fallback rule applies to non-root accounts")
	}
	base := t.TempDir()
	preferred := filepath.Join(base, "preferred")
	fallback := filepath.Join(base, "fallback")
	target := filepath.Join(base, "target")
	mkdir(t, target, 0o700)
	symlink(t, target, preferred)
	mkdir(t, fallback, 0o700)
	withRuntimeDirs(t, preferred, fallback)

	c := &core{
		mode:    ModeUser,
		euid:    os.Geteuid,
		homeDir: func() (string, error) { return base, nil },
	}
	paths, err := c.resolvePaths()
	if err != nil {
		t.Fatalf("resolvePaths: %v", err)
	}
	if want := filepath.Join(fallback, "peers"); paths.RuntimeDir != want {
		t.Errorf("RuntimeDir = %q, want %q", paths.RuntimeDir, want)
	}
	if paths.RuntimeDirFallback == nil {
		t.Fatal("RuntimeDirFallback is nil for a fallback runtime directory")
	}
	if paths.RuntimeDirFallback.TakenPath != preferred {
		t.Errorf("TakenPath = %q, want %q", paths.RuntimeDirFallback.TakenPath, preferred)
	}
}

// TestREQBrokerConfig013_RuntimeDirExportedEntries checks that CheckRuntimeDir
// creates the current account's runtime directory with a compliant owner and
// permission and that AccountLock returns the lock path beneath it.
func TestREQBrokerConfig013_RuntimeDirExportedEntries(t *testing.T) {
	euid := os.Geteuid()
	runtimeDir := runtimeDirPath(euid)

	// The runtime directory is shared per account; do not remove it after the
	// test.
	if err := CheckRuntimeDir(); err != nil {
		t.Fatalf("CheckRuntimeDir() error = %v", err)
	}
	info, err := os.Lstat(runtimeDir)
	if err != nil {
		t.Fatalf("lstat %s: %v", runtimeDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		t.Fatalf("%s is not a plain directory (mode %v)", runtimeDir, info.Mode())
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok && int(st.Uid) != euid {
		t.Fatalf("%s is owned by uid %d, want %d", runtimeDir, int(st.Uid), euid)
	}
	if err := checkDirPermission(info.Mode().Perm(), euid, permRuntime); err != nil {
		t.Fatalf("%s has mode %#o: %v", runtimeDir, info.Mode().Perm(), err)
	}

	if got, want := AccountLock(), filepath.Join(runtimeDir, "broker.lock"); got != want {
		t.Fatalf("AccountLock() = %q, want %q", got, want)
	}
	if err := takeAccountInitErr(); err != nil {
		t.Fatalf("AccountLock recorded a startup error: %v", err)
	}
}

// TestPrepareDataDirsUnderTemporaryRoots checks that prepareDataDirs creates a
// private data directory and refuses the system form for a non-root account.
func TestPrepareDataDirsUnderTemporaryRoots(t *testing.T) {
	euid := os.Geteuid()
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	c := &core{mode: ModeUser, euid: func() int { return euid }}

	if err := c.prepareDataDirs(PathSet{DataDir: dataDir}); err != nil {
		t.Fatalf("prepareDataDirs() error = %v", err)
	}
	info, err := os.Lstat(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", dataDir)
	}
	if info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("%s has mode %#o, want no group or other access", dataDir, info.Mode().Perm())
	}
	if err := c.prepareDataDirs(PathSet{DataDir: dataDir}); err != nil {
		t.Fatalf("prepareDataDirs() on an existing directory error = %v", err)
	}

	if euid != 0 {
		system := &core{mode: ModeSystem, euid: func() int { return euid }}
		err := system.prepareDataDirs(PathSet{DataDir: filepath.Join(base, "system")})
		if err == nil || !strings.Contains(err.Error(), "must run as root") {
			t.Fatalf("system prepareDataDirs as uid %d = %v, want a root requirement", euid, err)
		}
	}
}

// TestREQBrokerConfig022_PathRulesBothModes checks that each deployment form
// derives its own config, data and audit paths.
func TestREQBrokerConfig022_PathRulesBothModes(t *testing.T) {
	c := newCore()
	c.homeDir = func() (string, error) { return "/home/ana", nil }
	c.euid = func() int { return 4242 }

	c.mode = ModeUser
	user, err := c.resolvePaths()
	if err != nil {
		t.Fatal(err)
	}
	userData := filepath.Join("/home/ana", ".peers")
	wantUser := PathSet{
		RuntimeDir: "/tmp/peers-4242",
		ConfigFile: filepath.Join(userData, "config.yaml"),
		RelaysFile: filepath.Join(userData, "relays.yaml"),
		DataDir:    userData,
		StateDir:   filepath.Join(userData, "state"),
		AuditLog:   filepath.Join(userData, "state", "audit.log"),
	}
	if user != wantUser {
		t.Errorf("user paths = %+v, want %+v", user, wantUser)
	}

	c.mode = ModeSystem
	system, err := c.resolvePaths()
	if err != nil {
		t.Fatal(err)
	}
	wantSystem := PathSet{
		RuntimeDir: "/tmp/peers-4242",
		ConfigFile: "/etc/peers/config.yaml",
		RelaysFile: "/etc/peers/relays.yaml",
		DataDir:    "/var/lib/peers",
		StateDir:   "/var/lib/peers/state",
		AuditLog:   "/var/log/peers/audit.log",
	}
	if system != wantSystem {
		t.Errorf("system paths = %+v, want %+v", system, wantSystem)
	}
}

// TestResolvePathsSystemTestHookFillsStateDir checks that the system test hook
// leaving StateDir empty gets DataDir/state while AuditLog keeps its value.
func TestResolvePathsSystemTestHookFillsStateDir(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "var", "lib", "peers")
	auditLog := filepath.Join(base, "var", "log", "peers", "audit.log")
	c := &core{
		mode: ModeSystem,
		euid: func() int { return 0 },
		systemPaths: func() PathSet {
			return PathSet{
				ConfigFile: filepath.Join(base, "etc", "peers", "config.yaml"),
				RelaysFile: filepath.Join(base, "etc", "peers", "relays.yaml"),
				DataDir:    dataDir,
				AuditLog:   auditLog,
			}
		},
	}
	got, err := c.resolvePaths()
	if err != nil {
		t.Fatalf("resolvePaths: %v", err)
	}
	if want := filepath.Join(dataDir, "state"); got.StateDir != want {
		t.Errorf("StateDir = %q, want %q", got.StateDir, want)
	}
	if got.AuditLog != auditLog {
		t.Errorf("AuditLog = %q, want unchanged %q", got.AuditLog, auditLog)
	}
}
