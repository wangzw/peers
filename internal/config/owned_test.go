package config

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

func ownedModeRepairedRecords(records []slog.Record) []slog.Record {
	var out []slog.Record
	for _, r := range records {
		if r.Message == LogEventModeRepaired {
			out = append(out, r)
		}
	}
	return out
}

func ownedRecordAttrs(r slog.Record) map[string]string {
	attrs := make(map[string]string)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.String()
		return true
	})
	return attrs
}

func assertModeRepairedRecord(t *testing.T, r slog.Record, path, oldMode, newMode string) {
	t.Helper()
	if r.Level != slog.LevelWarn {
		t.Errorf("record %q level = %v, want Warn", r.Message, r.Level)
	}
	attrs := ownedRecordAttrs(r)
	for key, want := range map[string]string{
		"path":     path,
		"old_mode": oldMode,
		"new_mode": newMode,
	} {
		if got := attrs[key]; got != want {
			t.Errorf("record attr %s = %q, want %q", key, got, want)
		}
	}
	if len(attrs) != 3 {
		t.Errorf("record has %d attrs (%v), want path, old_mode and new_mode only", len(attrs), attrs)
	}
}

func assertFilePerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("%s mode = %04o, want %04o", path, got, want)
	}
}

func assertOwnedRefusal(t *testing.T, err error, path string, reasons ...string) {
	t.Helper()
	if !errors.Is(err, ErrNotOwned) {
		t.Fatalf("error = %v, want ErrNotOwned", err)
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("error = %v, want it to name %s", err, path)
	}
	for _, reason := range reasons {
		if !strings.Contains(err.Error(), reason) {
			t.Errorf("error = %v, want it to contain %q", err, reason)
		}
	}
	if !strings.Contains(err.Error(), "move it aside or remove it") {
		t.Errorf("error = %v, want the remedy", err)
	}
}

func openFDCount(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatalf("read /proc/self/fd: %v", err)
	}
	return len(entries)
}

// TestOwnedInternalEntriesDoNotTakeGlobalLock checks that the internal entries
// Load uses repair and log a path without taking global.mu.
func TestOwnedInternalEntriesDoNotTakeGlobalLock(t *testing.T) {
	rec := &recordHandler{}
	logger := slog.New(rec)
	dir := filepath.Join(t.TempDir(), "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	stateDir := filepath.Join(dataDir, "state")
	paths := PathSet{DataDir: dataDir, StateDir: stateDir}

	global.mu.Lock()
	defer global.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		f, err := openOwned(dir, true, os.O_RDONLY, logger)
		if err != nil {
			done <- err
			return
		}
		if err := f.Close(); err != nil {
			done <- err
			return
		}
		done <- ensureStateDir(paths, logger)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("internal entry error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("openOwned or ensureStateDir blocked while global.mu was held")
	}
	assertFilePerm(t, dir, 0o700)
	assertFilePerm(t, stateDir, 0o700)
	if repairs := ownedModeRepairedRecords(rec.snapshot()); len(repairs) != 1 {
		t.Fatalf("mode_repaired records = %d, want 1", len(repairs))
	}
}

// TestOpenOwnedRepairsLooseModes checks that OpenOwned tightens a directory and
// a file of this account to 0700 and 0600 and logs one mode_repaired line with
// the path and both modes.
func TestOpenOwnedRepairsLooseModes(t *testing.T) {
	cases := []struct {
		name     string
		dir      bool
		makePath func(t *testing.T, path string)
		oldMode  string
		newMode  string
		want     os.FileMode
	}{
		{
			name: "directory",
			dir:  true,
			makePath: func(t *testing.T, path string) {
				t.Helper()
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o755); err != nil {
					t.Fatal(err)
				}
			},
			oldMode: "0755",
			newMode: "0700",
			want:    0o700,
		},
		{
			name: "file",
			dir:  false,
			makePath: func(t *testing.T, path string) {
				t.Helper()
				if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o644); err != nil {
					t.Fatal(err)
				}
			},
			oldMode: "0644",
			newMode: "0600",
			want:    0o600,
		},
		{
			name: "directory-group-execute",
			dir:  true,
			makePath: func(t *testing.T, path string) {
				t.Helper()
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o710); err != nil {
					t.Fatal(err)
				}
			},
			oldMode: "0710",
			newMode: "0700",
			want:    0o700,
		},
		{
			name: "file-group-read",
			dir:  false,
			makePath: func(t *testing.T, path string) {
				t.Helper()
				if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o640); err != nil {
					t.Fatal(err)
				}
			},
			oldMode: "0640",
			newMode: "0600",
			want:    0o600,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &recordHandler{}
			installCoreForTest(t, &core{logger: slog.New(rec)})
			path := filepath.Join(t.TempDir(), tc.name)
			tc.makePath(t, path)

			f, err := OpenOwned(path, tc.dir, os.O_RDONLY)
			if err != nil {
				t.Fatalf("OpenOwned() error = %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close() error = %v", err)
			}
			assertFilePerm(t, path, tc.want)
			repairs := ownedModeRepairedRecords(rec.snapshot())
			if len(repairs) != 1 {
				t.Fatalf("mode_repaired records = %d, want 1", len(repairs))
			}
			assertModeRepairedRecord(t, repairs[0], path, tc.oldMode, tc.newMode)
		})
	}
}

// TestOpenOwnedUnrepairedThenRepairOwned checks that OpenOwnedUnrepaired leaves
// a loose path's mode unchanged and logs nothing, and that RepairOwned then
// tightens it and logs one mode_repaired line.
func TestOpenOwnedUnrepairedThenRepairOwned(t *testing.T) {
	cases := []struct {
		name     string
		dir      bool
		makePath func(t *testing.T, path string)
		initial  os.FileMode
		oldMode  string
		newMode  string
		want     os.FileMode
	}{
		{
			name: "directory",
			dir:  true,
			makePath: func(t *testing.T, path string) {
				t.Helper()
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o755); err != nil {
					t.Fatal(err)
				}
			},
			initial: 0o755,
			oldMode: "0755",
			newMode: "0700",
			want:    0o700,
		},
		{
			name: "file",
			dir:  false,
			makePath: func(t *testing.T, path string) {
				t.Helper()
				if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o644); err != nil {
					t.Fatal(err)
				}
			},
			initial: 0o644,
			oldMode: "0644",
			newMode: "0600",
			want:    0o600,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &recordHandler{}
			installCoreForTest(t, &core{logger: slog.New(rec)})
			path := filepath.Join(t.TempDir(), tc.name)
			tc.makePath(t, path)

			f, err := OpenOwnedUnrepaired(path, tc.dir, os.O_RDONLY)
			if err != nil {
				t.Fatalf("OpenOwnedUnrepaired() error = %v", err)
			}
			assertFilePerm(t, path, tc.initial)
			if repairs := ownedModeRepairedRecords(rec.snapshot()); len(repairs) != 0 {
				_ = f.Close()
				t.Fatalf("mode_repaired records before RepairOwned = %d, want none", len(repairs))
			}

			if err := RepairOwned(f, path); err != nil {
				_ = f.Close()
				t.Fatalf("RepairOwned() error = %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close() error = %v", err)
			}
			assertFilePerm(t, path, tc.want)
			repairs := ownedModeRepairedRecords(rec.snapshot())
			if len(repairs) != 1 {
				t.Fatalf("mode_repaired records after RepairOwned = %d, want 1", len(repairs))
			}
			assertModeRepairedRecord(t, repairs[0], path, tc.oldMode, tc.newMode)
		})
	}
}

// TestOpenOwnedTightPathLogsNothing checks that a path already inaccessible to
// group and others opens with no mode_repaired line.
func TestOpenOwnedTightPathLogsNothing(t *testing.T) {
	rec := &recordHandler{}
	installCoreForTest(t, &core{logger: slog.New(rec)})
	base := t.TempDir()
	dir := filepath.Join(base, "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(file, 0o600); err != nil {
		t.Fatal(err)
	}
	dir0500 := filepath.Join(base, "dir0500")
	if err := os.Mkdir(dir0500, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir0500, 0o500); err != nil {
		t.Fatal(err)
	}
	file0400 := filepath.Join(base, "file0400")
	if err := os.WriteFile(file0400, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(file0400, 0o400); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path string
		dir  bool
		want os.FileMode
	}{
		{dir, true, 0o700},
		{file, false, 0o600},
		{dir0500, true, 0o500},
		{file0400, false, 0o400},
	} {
		f, err := OpenOwned(tc.path, tc.dir, os.O_RDONLY)
		if err != nil {
			t.Fatalf("OpenOwned(%s) error = %v", tc.path, err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertFilePerm(t, tc.path, tc.want)
	}
	if repairs := ownedModeRepairedRecords(rec.snapshot()); len(repairs) != 0 {
		t.Fatalf("mode_repaired records = %d, want none", len(repairs))
	}
}

// TestOpenOwnedRefusesLinksAndWrongTypes checks that a symbolic link, a
// directory expected as a file, a file expected as a directory and a FIFO
// expected as a file are refused with ErrNotOwned, naming the path and the
// remedy.
func TestOpenOwnedRefusesLinksAndWrongTypes(t *testing.T) {
	installCoreForTest(t, nil)
	base := t.TempDir()
	targetDir := filepath.Join(base, "target-dir")
	if err := os.Mkdir(targetDir, 0o700); err != nil {
		t.Fatal(err)
	}
	targetFile := filepath.Join(base, "target-file")
	if err := os.WriteFile(targetFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(base, "link-dir")
	if err := os.Symlink(targetDir, linkDir); err != nil {
		t.Fatal(err)
	}
	linkFile := filepath.Join(base, "link-file")
	if err := os.Symlink(targetFile, linkFile); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(base, "fifo")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		path       string
		dir        bool
		wantReason string
	}{
		{"symbolic link as directory", linkDir, true, "symbolic link"},
		{"symbolic link as file", linkFile, false, "symbolic link"},
		{"directory as file", targetDir, false, "not a regular file"},
		{"file as directory", targetFile, true, "not a directory"},
		{"fifo as file", fifo, false, "not a regular file"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := OpenOwned(tc.path, tc.dir, os.O_RDONLY)
			if !errors.Is(err, ErrNotOwned) {
				t.Fatalf("OpenOwned() error = %v, want ErrNotOwned", err)
			}
			if !strings.Contains(err.Error(), tc.path) {
				t.Errorf("error = %v, want it to name %s", err, tc.path)
			}
			if !strings.Contains(err.Error(), tc.wantReason) {
				t.Errorf("error = %v, want it to state %q", err, tc.wantReason)
			}
			if !strings.Contains(err.Error(), "move it aside or remove it") {
				t.Errorf("error = %v, want the remedy", err)
			}
		})
	}
}

// TestOpenOwnedRefusesWriteOpenFIFOAndSocket checks that a FIFO opened for
// writing and a Unix socket opened for reading are refused as wrong types
// without blocking.
func TestOpenOwnedRefusesWriteOpenFIFOAndSocket(t *testing.T) {
	installCoreForTest(t, nil)
	base := t.TempDir()
	fifo := filepath.Join(base, "fifo")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	socketPath := socktest.Path(t, "local.sock")
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen on %s: %v", socketPath, err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	cases := []struct {
		name string
		path string
		flag int
	}{
		{"fifo for writing", fifo, os.O_WRONLY | os.O_APPEND},
		{"socket for reading", socketPath, os.O_RDONLY},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := make(chan error, 1)
			go func() {
				_, err := OpenOwned(tc.path, false, tc.flag)
				result <- err
			}()
			var err error
			select {
			case err = <-result:
			case <-time.After(5 * time.Second):
				t.Fatal("OpenOwned blocked")
			}
			assertOwnedRefusal(t, err, tc.path, "not a regular file")
		})
	}
}

// TestOpenOwnedRefusesOtherOwnerEACCES checks that an open refused for an
// unreadable directory owned by another account is classified through lstat.
func TestOpenOwnedRefusesOtherOwnerEACCES(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens a 0000 directory without EACCES; this test needs an ordinary account")
	}
	installCoreForTest(t, nil)
	base := t.TempDir()
	dir := filepath.Join(base, "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	old := ownedEUID
	ownedEUID = func() int { return os.Geteuid() + 1 }
	t.Cleanup(func() { ownedEUID = old })

	_, err := OpenOwned(dir, true, os.O_RDONLY)
	assertOwnedRefusal(t, err, dir, "owned by uid")
}

// TestOpenOwnedOwnPathOpenErrorUnchanged checks that an open error on a path
// this account owns and with the expected type is returned as the open error,
// not as ErrNotOwned.
func TestOpenOwnedOwnPathOpenErrorUnchanged(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens a 0000 directory without EACCES; this test needs an ordinary account")
	}
	installCoreForTest(t, nil)
	base := t.TempDir()
	dir := filepath.Join(base, "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	_, err := OpenOwned(dir, true, os.O_RDONLY)
	if err == nil {
		t.Fatal("OpenOwned succeeded on a 0000 directory")
	}
	if errors.Is(err, ErrNotOwned) {
		t.Fatalf("error = %v, want not ErrNotOwned", err)
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("error = %v, want fs.ErrPermission", err)
	}
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		t.Fatalf("error = %T (%v), want *os.PathError", err, err)
	}
	if pathErr.Op != "open" {
		t.Errorf("PathError.Op = %q, want open", pathErr.Op)
	}
}

// TestOpenOwnedAncestorNotDirectory checks that a failed lstat from an
// ancestor that is not a directory is returned as is, not as a leaf refusal.
func TestOpenOwnedAncestorNotDirectory(t *testing.T) {
	installCoreForTest(t, nil)
	base := t.TempDir()
	ancestor := filepath.Join(base, "file")
	if err := os.WriteFile(ancestor, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	leaf := filepath.Join(ancestor, "child")
	for _, tc := range []struct {
		name string
		open func() error
	}{
		{"OpenOwned", func() error {
			_, err := OpenOwned(leaf, false, os.O_RDONLY)
			return err
		}},
		{"OpenOwnedUnrepaired", func() error {
			_, err := OpenOwnedUnrepaired(leaf, false, os.O_RDONLY)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.open()
			if errors.Is(err, ErrNotOwned) {
				t.Fatalf("error = %v, want not ErrNotOwned", err)
			}
			if !errors.Is(err, syscall.ENOTDIR) {
				t.Fatalf("error = %v, want syscall.ENOTDIR", err)
			}
			var pathErr *os.PathError
			if !errors.As(err, &pathErr) {
				t.Errorf("error = %T, want *os.PathError", err)
			}
		})
	}
}

// TestOpenOwnedTruncatesOnlyAfterChecks checks that O_TRUNC is applied after
// the ownership check, so a refused path keeps its content.
func TestOpenOwnedTruncatesOnlyAfterChecks(t *testing.T) {
	installCoreForTest(t, nil)
	opens := []struct {
		name string
		open func(string) error
	}{
		{"OpenOwned", func(path string) error {
			f, err := OpenOwned(path, false, os.O_WRONLY|os.O_TRUNC)
			if f != nil {
				_ = f.Close()
			}
			return err
		}},
		{"OpenOwnedUnrepaired", func(path string) error {
			f, err := OpenOwnedUnrepaired(path, false, os.O_WRONLY|os.O_TRUNC)
			if f != nil {
				_ = f.Close()
			}
			return err
		}},
	}
	for _, tc := range opens {
		t.Run("refused "+tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "file")
			if err := os.WriteFile(path, []byte("keep me"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, 0o666); err != nil {
				t.Fatal(err)
			}
			old := ownedEUID
			ownedEUID = func() int { return os.Geteuid() + 1 }
			err := tc.open(path)
			ownedEUID = old
			assertOwnedRefusal(t, err, path, "owned by uid")
			data, readErr := os.ReadFile(path)
			if readErr != nil {
				t.Fatalf("read refused file: %v", readErr)
			}
			if got := string(data); got != "keep me" {
				t.Fatalf("refused file content = %q, want %q", got, "keep me")
			}
		})
		t.Run("allowed "+tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "file")
			if err := os.WriteFile(path, []byte("old content"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := tc.open(path); err != nil {
				t.Fatalf("open with O_TRUNC error = %v", err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() != 0 {
				t.Fatalf("file size = %d, want 0 after O_TRUNC", info.Size())
			}
		})
	}
}

// TestOpenOwnedClosesDescriptorOnRefusals checks that every refusal after the
// open closes its descriptor.
func TestOpenOwnedClosesDescriptorOnRefusals(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("descriptor counting uses /proc/self/fd on Linux")
	}
	installCoreForTest(t, nil)
	base := t.TempDir()
	dir := filepath.Join(base, "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := openFDCount(t)

	if _, err := OpenOwned(dir, false, os.O_RDONLY); !errors.Is(err, ErrNotOwned) {
		t.Fatalf("type refusal error = %v, want ErrNotOwned", err)
	}
	if got := openFDCount(t); got != before {
		t.Errorf("type refusal left %d descriptors, want %d", got, before)
	}

	oldEUID := ownedEUID
	ownedEUID = func() int { return os.Geteuid() + 1 }
	_, err := OpenOwned(file, false, os.O_RDONLY)
	ownedEUID = oldEUID
	if !errors.Is(err, ErrNotOwned) {
		t.Fatalf("owner refusal error = %v, want ErrNotOwned", err)
	}
	if got := openFDCount(t); got != before {
		t.Errorf("owner refusal left %d descriptors, want %d", got, before)
	}

	changed := filepath.Join(base, "changed")
	if err := os.WriteFile(changed, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	var replaceErr error
	oldHook := ownedAfterOpen
	ownedAfterOpen = func() {
		tmp := filepath.Join(base, "replacement")
		if err := os.WriteFile(tmp, []byte("new"), 0o600); err != nil {
			replaceErr = err
			return
		}
		replaceErr = os.Rename(tmp, changed)
	}
	_, err = OpenOwned(changed, false, os.O_RDONLY)
	ownedAfterOpen = oldHook
	if replaceErr != nil {
		t.Fatalf("replacing the path in the seam: %v", replaceErr)
	}
	if !errors.Is(err, ErrNotOwned) {
		t.Fatalf("changed inode error = %v, want ErrNotOwned", err)
	}
	if got := openFDCount(t); got != before {
		t.Errorf("changed inode refusal left %d descriptors, want %d", got, before)
	}

	oldFstat := ownedFstat
	ownedFstat = func(int, *unix.Stat_t) error { return unix.EIO }
	_, err = OpenOwned(file, false, os.O_RDONLY)
	ownedFstat = oldFstat
	if !errors.Is(err, unix.EIO) {
		t.Fatalf("fstat refusal error = %v, want EIO", err)
	}
	if got := openFDCount(t); got != before {
		t.Errorf("fstat refusal left %d descriptors, want %d", got, before)
	}

	loose := filepath.Join(base, "loose")
	if err := os.WriteFile(loose, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(loose, 0o644); err != nil {
		t.Fatal(err)
	}
	oldFchmod := ownedFchmod
	ownedFchmod = func(int, uint32) error { return unix.EIO }
	_, err = OpenOwned(loose, false, os.O_RDONLY)
	ownedFchmod = oldFchmod
	if !errors.Is(err, unix.EIO) {
		t.Fatalf("repair refusal error = %v, want EIO", err)
	}
	if got := openFDCount(t); got != before {
		t.Errorf("repair refusal left %d descriptors, want %d", got, before)
	}
}

// TestOpenOwnedRefusesAnotherOwner replaces the euid seam so the path belongs
// to another account, without needing root or a second account.
func TestOpenOwnedRefusesAnotherOwner(t *testing.T) {
	rec := &recordHandler{}
	installCoreForTest(t, &core{logger: slog.New(rec)})
	base := t.TempDir()
	dir := filepath.Join(base, "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(file, 0o644); err != nil {
		t.Fatal(err)
	}

	old := ownedEUID
	ownedEUID = func() int { return os.Geteuid() + 1 }
	t.Cleanup(func() { ownedEUID = old })

	for _, tc := range []struct {
		path string
		dir  bool
		mode os.FileMode
	}{{dir, true, 0o755}, {file, false, 0o644}} {
		_, err := OpenOwned(tc.path, tc.dir, os.O_RDONLY)
		if !errors.Is(err, ErrNotOwned) {
			t.Fatalf("OpenOwned(%s) error = %v, want ErrNotOwned", tc.path, err)
		}
		if !strings.Contains(err.Error(), "owned by uid") {
			t.Errorf("error = %v, want it to name the owner mismatch", err)
		}
		if !strings.Contains(err.Error(), tc.path) || !strings.Contains(err.Error(), "move it aside or remove it") {
			t.Errorf("error = %v, want the path and the remedy", err)
		}
		assertFilePerm(t, tc.path, tc.mode)
	}
	if repairs := ownedModeRepairedRecords(rec.snapshot()); len(repairs) != 0 {
		t.Fatalf("mode_repaired records = %d, want none for a refused path", len(repairs))
	}
}

// TestOpenOwnedRefusesChangedInode swaps the path after the open and before the
// lstat through the test seam.
func TestOpenOwnedRefusesChangedInode(t *testing.T) {
	installCoreForTest(t, nil)
	base := t.TempDir()
	path := filepath.Join(base, "file")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	var replaceErr error
	old := ownedAfterOpen
	ownedAfterOpen = func() {
		tmp := filepath.Join(base, "replacement")
		if err := os.WriteFile(tmp, []byte("new"), 0o600); err != nil {
			replaceErr = err
			return
		}
		replaceErr = os.Rename(tmp, path)
	}
	t.Cleanup(func() { ownedAfterOpen = old })

	_, err := OpenOwned(path, false, os.O_RDONLY)
	if replaceErr != nil {
		t.Fatalf("replacing the path in the seam: %v", replaceErr)
	}
	if !errors.Is(err, ErrNotOwned) {
		t.Fatalf("OpenOwned() error = %v, want ErrNotOwned", err)
	}
	if !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "move it aside or remove it") {
		t.Errorf("error = %v, want the path and the remedy", err)
	}
}

// TestOpenOwnedMissingPath checks that a missing path matches fs.ErrNotExist
// and is not reported as ErrNotOwned.
func TestOpenOwnedMissingPath(t *testing.T) {
	installCoreForTest(t, nil)
	base := t.TempDir()
	for _, dir := range []bool{false, true} {
		_, err := OpenOwned(filepath.Join(base, "missing"), dir, os.O_RDONLY)
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("OpenOwned(dir=%v) error = %v, want fs.ErrNotExist", dir, err)
		}
		if errors.Is(err, ErrNotOwned) {
			t.Errorf("OpenOwned(dir=%v) error = %v, want not ErrNotOwned", dir, err)
		}
	}
}

// TestOpenOwnedCreatesFileWith0600 checks that O_CREATE creates a regular file
// with permission 0600 and that no mode_repaired line is written for it.
func TestOpenOwnedCreatesFileWith0600(t *testing.T) {
	rec := &recordHandler{}
	installCoreForTest(t, &core{logger: slog.New(rec)})
	old := syscall.Umask(0)
	t.Cleanup(func() { syscall.Umask(old) })
	path := filepath.Join(t.TempDir(), "created")
	f, err := OpenOwned(path, false, os.O_RDWR|os.O_CREATE)
	if err != nil {
		t.Fatalf("OpenOwned() error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("%s is not a regular file: %v", path, info.Mode())
	}
	assertFilePerm(t, path, 0o600)
	if repairs := ownedModeRepairedRecords(rec.snapshot()); len(repairs) != 0 {
		t.Fatalf("mode_repaired records = %d, want none for a created file", len(repairs))
	}
}

// TestOpenOwnedUsesDefaultLoggerWithoutConfiguration checks the slog.Default
// fallback for mode_repaired when no configuration is loaded.
func TestOpenOwnedUsesDefaultLoggerWithoutConfiguration(t *testing.T) {
	installCoreForTest(t, nil)
	rec := &recordHandler{}
	previous := slog.Default()
	slog.SetDefault(slog.New(rec))
	t.Cleanup(func() { slog.SetDefault(previous) })

	dir := filepath.Join(t.TempDir(), "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := OpenOwned(dir, true, os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenOwned() error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	repairs := ownedModeRepairedRecords(rec.snapshot())
	if len(repairs) != 1 {
		t.Fatalf("mode_repaired records = %d, want 1", len(repairs))
	}
	assertModeRepairedRecord(t, repairs[0], dir, "0755", "0700")
}

// TestOpenOwnedLoggedUsesCallerLogger checks that OpenOwnedLogged and
// RepairOwnedLogged send mode_repaired to the caller's logger and leave
// slog.Default without a record.
func TestOpenOwnedLoggedUsesCallerLogger(t *testing.T) {
	installCoreForTest(t, nil)
	defaultRec := &recordHandler{}
	previous := slog.Default()
	slog.SetDefault(slog.New(defaultRec))
	t.Cleanup(func() { slog.SetDefault(previous) })

	dir := filepath.Join(t.TempDir(), "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	callerRec := &recordHandler{}
	logger := slog.New(callerRec)
	f, err := OpenOwnedLogged(dir, true, os.O_RDONLY, logger)
	if err != nil {
		t.Fatalf("OpenOwnedLogged() error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	repairs := ownedModeRepairedRecords(callerRec.snapshot())
	if len(repairs) != 1 {
		t.Fatalf("caller mode_repaired records = %d, want 1", len(repairs))
	}
	assertModeRepairedRecord(t, repairs[0], dir, "0755", "0700")
	if got := ownedModeRepairedRecords(defaultRec.snapshot()); len(got) != 0 {
		t.Fatalf("slog.Default mode_repaired records = %d, want none", len(got))
	}

	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err = OpenOwnedUnrepaired(path, false, os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenOwnedUnrepaired() error = %v", err)
	}
	repairRec := &recordHandler{}
	if err := RepairOwnedLogged(f, path, slog.New(repairRec)); err != nil {
		t.Fatalf("RepairOwnedLogged() error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	repairs = ownedModeRepairedRecords(repairRec.snapshot())
	if len(repairs) != 1 {
		t.Fatalf("RepairOwnedLogged mode_repaired records = %d, want 1", len(repairs))
	}
	assertModeRepairedRecord(t, repairs[0], path, "0644", "0600")
	if got := ownedModeRepairedRecords(defaultRec.snapshot()); len(got) != 0 {
		t.Fatalf("slog.Default mode_repaired records after RepairOwnedLogged = %d, want none", len(got))
	}
}

// TestOwnedLoggedNilLoggerBehavesAsOpenOwned checks that a nil logger falls
// back to OpenOwned and RepairOwned and their default logger.
func TestOwnedLoggedNilLoggerBehavesAsOpenOwned(t *testing.T) {
	installCoreForTest(t, nil)
	rec := &recordHandler{}
	previous := slog.Default()
	slog.SetDefault(slog.New(rec))
	t.Cleanup(func() { slog.SetDefault(previous) })

	dir := filepath.Join(t.TempDir(), "dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := OpenOwnedLogged(dir, true, os.O_RDONLY, nil)
	if err != nil {
		t.Fatalf("OpenOwnedLogged() error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err = OpenOwnedUnrepaired(path, false, os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenOwnedUnrepaired() error = %v", err)
	}
	if err := RepairOwnedLogged(f, path, nil); err != nil {
		t.Fatalf("RepairOwnedLogged() error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	repairs := ownedModeRepairedRecords(rec.snapshot())
	if len(repairs) != 2 {
		t.Fatalf("mode_repaired records = %d, want 2", len(repairs))
	}
}

// TestEnsureStateDirRequiresConfiguration checks that EnsureStateDir returns an
// error wrapping ErrNotLoaded before any configuration is loaded.
func TestEnsureStateDirRequiresConfiguration(t *testing.T) {
	installCoreForTest(t, nil)
	if err := EnsureStateDir(); !errors.Is(err, ErrNotLoaded) {
		t.Fatalf("EnsureStateDir() error = %v, want ErrNotLoaded", err)
	}
}

// TestEnsureStateDirInMemory checks that an in-memory embedded Broker needs no
// state directory.
func TestEnsureStateDirInMemory(t *testing.T) {
	installCoreForTest(t, &core{paths: PathSet{InMemory: true}, logger: slog.New(&recordHandler{})})
	if err := EnsureStateDir(); err != nil {
		t.Fatalf("EnsureStateDir() error = %v, want nil for an in-memory Broker", err)
	}
}

// TestEnsureStateDirCreatesUnderUmask checks that a missing state directory is
// created with exactly 0700 under restrictive and permissive umasks, including
// umasks that remove the owner's read or write and execute bits.
func TestEnsureStateDirCreatesUnderUmask(t *testing.T) {
	for _, mask := range []int{0o077, 0o027, 0o277, 0o477, 0o000} {
		t.Run(fmt.Sprintf("umask %03o", mask), func(t *testing.T) {
			base := t.TempDir()
			dataDir := filepath.Join(base, "data")
			if err := os.Mkdir(dataDir, 0o700); err != nil {
				t.Fatal(err)
			}
			stateDir := filepath.Join(dataDir, "state")
			old := syscall.Umask(mask)
			t.Cleanup(func() { syscall.Umask(old) })
			rec := &recordHandler{}
			installCoreForTest(t, &core{
				paths:  PathSet{DataDir: dataDir, StateDir: stateDir},
				logger: slog.New(rec),
			})

			if err := EnsureStateDir(); err != nil {
				t.Fatalf("EnsureStateDir() error = %v", err)
			}
			info, err := os.Stat(stateDir)
			if err != nil {
				t.Fatalf("stat %s: %v", stateDir, err)
			}
			if !info.IsDir() {
				t.Fatalf("%s is not a directory", stateDir)
			}
			assertFilePerm(t, stateDir, 0o700)
			if repairs := ownedModeRepairedRecords(rec.snapshot()); len(repairs) != 0 {
				t.Fatalf("mode_repaired records = %d, want none for a new directory", len(repairs))
			}
		})
	}
}

// TestEnsureStateDirRepairsExistingDirectory checks that EnsureStateDir
// tightens an existing 0755 state directory and leaves a tight one unchanged.
func TestEnsureStateDirRepairsExistingDirectory(t *testing.T) {
	t.Run("loose", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		if err := os.Mkdir(stateDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(stateDir, 0o755); err != nil {
			t.Fatal(err)
		}
		rec := &recordHandler{}
		installCoreForTest(t, &core{paths: PathSet{StateDir: stateDir}, logger: slog.New(rec)})

		if err := EnsureStateDir(); err != nil {
			t.Fatalf("EnsureStateDir() error = %v", err)
		}
		assertFilePerm(t, stateDir, 0o700)
		repairs := ownedModeRepairedRecords(rec.snapshot())
		if len(repairs) != 1 {
			t.Fatalf("mode_repaired records = %d, want 1", len(repairs))
		}
		assertModeRepairedRecord(t, repairs[0], stateDir, "0755", "0700")
	})

	t.Run("tight", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		if err := os.Mkdir(stateDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(stateDir, 0o700); err != nil {
			t.Fatal(err)
		}
		rec := &recordHandler{}
		installCoreForTest(t, &core{paths: PathSet{StateDir: stateDir}, logger: slog.New(rec)})

		if err := EnsureStateDir(); err != nil {
			t.Fatalf("EnsureStateDir() error = %v", err)
		}
		assertFilePerm(t, stateDir, 0o700)
		if repairs := ownedModeRepairedRecords(rec.snapshot()); len(repairs) != 0 {
			t.Fatalf("mode_repaired records = %d, want none", len(repairs))
		}
	})
}

// TestEnsureStateDirRefusesLinkAndFile checks that an existing symbolic link or
// regular file at the state directory path is refused with ErrNotOwned.
func TestEnsureStateDirRefusesLinkAndFile(t *testing.T) {
	t.Run("symbolic link", func(t *testing.T) {
		base := t.TempDir()
		target := filepath.Join(base, "target")
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(target, 0o700); err != nil {
			t.Fatal(err)
		}
		stateDir := filepath.Join(base, "state")
		if err := os.Symlink(target, stateDir); err != nil {
			t.Fatal(err)
		}
		installCoreForTest(t, &core{paths: PathSet{StateDir: stateDir}, logger: slog.New(&recordHandler{})})

		err := EnsureStateDir()
		if !errors.Is(err, ErrNotOwned) {
			t.Fatalf("EnsureStateDir() error = %v, want ErrNotOwned", err)
		}
		if !strings.Contains(err.Error(), stateDir) || !strings.Contains(err.Error(), "move it aside or remove it") {
			t.Errorf("error = %v, want the path and the remedy", err)
		}
		assertFilePerm(t, target, 0o700)
		info, statErr := os.Lstat(stateDir)
		if statErr != nil {
			t.Fatal(statErr)
		}
		if info.Mode()&os.ModeSymlink == 0 {
			t.Errorf("%s is no longer a symbolic link", stateDir)
		}
	})

	t.Run("regular file", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		if err := os.WriteFile(stateDir, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(stateDir, 0o600); err != nil {
			t.Fatal(err)
		}
		installCoreForTest(t, &core{paths: PathSet{StateDir: stateDir}, logger: slog.New(&recordHandler{})})

		err := EnsureStateDir()
		if !errors.Is(err, ErrNotOwned) {
			t.Fatalf("EnsureStateDir() error = %v, want ErrNotOwned", err)
		}
		if !strings.Contains(err.Error(), stateDir) || !strings.Contains(err.Error(), "move it aside or remove it") {
			t.Errorf("error = %v, want the path and the remedy", err)
		}
		assertFilePerm(t, stateDir, 0o600)
	})
}

// TestEnsureStateDirEmptyStateDir checks the refusal when StateDir is empty
// outside memory mode.
func TestEnsureStateDirEmptyStateDir(t *testing.T) {
	dataDir := t.TempDir()
	installCoreForTest(t, &core{paths: PathSet{DataDir: dataDir}, logger: slog.New(&recordHandler{})})

	err := EnsureStateDir()
	if err == nil {
		t.Fatal("EnsureStateDir() succeeded with an empty StateDir")
	}
	if !strings.Contains(err.Error(), "state directory path is empty") {
		t.Fatalf("EnsureStateDir() error = %v, want it to say the state directory path is empty", err)
	}
}

// TestEnsureStateDirMissingDataDir checks that EnsureStateDir returns the
// Mkdir error when the data directory does not exist.
func TestEnsureStateDirMissingDataDir(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "missing")
	stateDir := filepath.Join(dataDir, "state")
	installCoreForTest(t, &core{paths: PathSet{DataDir: dataDir, StateDir: stateDir}, logger: slog.New(&recordHandler{})})

	err := EnsureStateDir()
	if err == nil {
		t.Fatal("EnsureStateDir() succeeded with a missing data directory")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("EnsureStateDir() error = %v, want fs.ErrNotExist from Mkdir", err)
	}
	if errors.Is(err, ErrNotOwned) {
		t.Errorf("EnsureStateDir() error = %v, want the Mkdir error, not ErrNotOwned", err)
	}
	if !strings.Contains(err.Error(), stateDir) {
		t.Errorf("error = %v, want it to name %s", err, stateDir)
	}
}
