//go:build darwin

package config

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// fakeFileInfo states the file information configFileRootOnlyWritableWith reads
// so a test can name the owner and mode without touching a real file.
type fakeFileInfo struct {
	fs.FileInfo
	mode fs.FileMode
	uid  uint32
}

func (f fakeFileInfo) Mode() fs.FileMode { return f.mode }
func (f fakeFileInfo) Sys() any          { return &syscall.Stat_t{Uid: f.uid} }

// lstatOf returns an lstat function that reports info for every path.
func lstatOf(info fs.FileInfo) func(string) (fs.FileInfo, error) {
	return func(string) (fs.FileInfo, error) { return info, nil }
}

// aclSizeOf returns an ACL size reader that reports size and err for every path.
func aclSizeOf(size int, err error) func(string) (int, error) {
	return func(string) (int, error) { return size, err }
}

// TestConfigFileRootOnlyWritableDarwin checks the root-only rule through
// injected file-information and access-control-list readers, so the ordinary
// account runs it without reading a real security ACL.
func TestConfigFileRootOnlyWritableDarwin(t *testing.T) {
	t.Run("a missing file is safe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml", func(string) (fs.FileInfo, error) {
			return nil, os.ErrNotExist
		}, aclSizeOf(0, unix.ENOATTR))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if !ok {
			t.Error("a missing file is unsafe, want safe")
		}

		// The missing file needs no privilege to check for real either.
		ok, err = configFileRootOnlyWritable(filepath.Join(t.TempDir(), "absent.yaml"))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritable: %v", err)
		}
		if !ok {
			t.Error("a missing file is unsafe, want safe")
		}
	})

	t.Run("a symlink is unsafe", func(t *testing.T) {
		// A root-owned 0600 symlink: without the symlink branch it would pass
		// the owner and mode check, so only that branch makes it unsafe.
		ok, err := configFileRootOnlyWritableWith("config.yaml", lstatOf(fakeFileInfo{mode: os.ModeSymlink | 0o600, uid: 0}), aclSizeOf(0, unix.ENOATTR))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if ok {
			t.Error("a symlink is safe, want unsafe")
		}

		// A real symlink needs no privilege to create or inspect either.
		dir := t.TempDir()
		target := filepath.Join(dir, "target.yaml")
		if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, "config.yaml")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		ok, err = configFileRootOnlyWritable(link)
		if err != nil {
			t.Fatalf("configFileRootOnlyWritable: %v", err)
		}
		if ok {
			t.Error("a symlink is safe, want unsafe")
		}
	})

	t.Run("a file another account owns is unsafe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 12345}), aclSizeOf(0, unix.ENOATTR))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if ok {
			t.Error("a file owned by another account is safe, want unsafe")
		}
	})

	t.Run("a root-owned file without an ACL is safe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 0}), aclSizeOf(0, unix.ENOATTR))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if !ok {
			t.Error("a root-only file is unsafe, want safe")
		}
	})

	t.Run("a root-owned 0640 file is safe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o640, uid: 0}), aclSizeOf(0, unix.ENOATTR))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if !ok {
			t.Error("a root-owned 0640 file is unsafe, want safe")
		}
	})

	t.Run("a root-owned file with an ACL is unsafe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 0}), aclSizeOf(32, nil))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if ok {
			t.Error("a root-owned file with a write ACL is safe, want unsafe")
		}
	})

	t.Run("a file on a volume without ACL support is safe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 0}), aclSizeOf(0, unix.ENOTSUP))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if !ok {
			t.Error("a file without ACL support is unsafe, want safe")
		}
	})

	t.Run("another access control list read error is returned", func(t *testing.T) {
		readErr := errors.New("read the security ACL")
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 0}), aclSizeOf(0, readErr))
		if !errors.Is(err, readErr) {
			t.Errorf("error = %v, want %v", err, readErr)
		}
		if ok {
			t.Error("a file whose ACL could not be read is safe, want unsafe")
		}
	})
}
