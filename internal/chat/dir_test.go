package chat

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func withUmask(t *testing.T, mask int) {
	t.Helper()
	old := syscall.Umask(mask)
	t.Cleanup(func() { syscall.Umask(old) })
}

func mustMkdir(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Mkdir(path, mode); err != nil {
		t.Fatalf("Mkdir(%s): %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("Chmod(%s): %v", path, err)
	}
}

func mustPerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("Lstat(%s): %v", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Fatalf("%s mode = %04o, want %04o", path, got, want)
	}
}

// TestCheckDirAcceptance checks that checkDir accepts a private directory and
// reports each of the three directory failure texts and a missing path.
func TestCheckDirAcceptance(t *testing.T) {
	t.Run("private directory", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "chat")
		mustMkdir(t, dir, 0o700)
		if err := checkDir(dir); err != nil {
			t.Fatalf("checkDir(%s) = %v, want nil", dir, err)
		}
	})

	t.Run("symbolic link to a directory", func(t *testing.T) {
		base := t.TempDir()
		target := filepath.Join(base, "target")
		mustMkdir(t, target, 0o700)
		link := filepath.Join(base, "link")
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("Symlink: %v", err)
		}
		want := fmt.Sprintf("%s is not a directory owned by this account", link)
		if err := checkDir(link); err == nil || err.Error() != want {
			t.Fatalf("checkDir(%s) = %v, want %q", link, err, want)
		}
	})

	t.Run("regular file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		want := fmt.Sprintf("%s is not a directory owned by this account", path)
		if err := checkDir(path); err == nil || err.Error() != want {
			t.Fatalf("checkDir(%s) = %v, want %q", path, err, want)
		}
	})

	t.Run("another owner", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "chat")
		mustMkdir(t, dir, 0o700)
		info, err := os.Lstat(dir)
		if err != nil {
			t.Fatalf("Lstat: %v", err)
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatal("missing file identity")
		}
		old := chatOwnerUID
		chatOwnerUID = func() int { return int(st.Uid) + 1 }
		t.Cleanup(func() { chatOwnerUID = old })
		want := fmt.Sprintf("%s is owned by uid %d, not by this account", dir, st.Uid)
		if err := checkDir(dir); err == nil || err.Error() != want {
			t.Fatalf("checkDir(%s) = %v, want %q", dir, err, want)
		}
	})

	for _, mode := range []os.FileMode{0o750, 0o701} {
		t.Run(fmt.Sprintf("mode %04o", mode), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "chat")
			mustMkdir(t, dir, mode)
			want := fmt.Sprintf("%s must not be accessible to other accounts; fix it with chmod 700 %s", dir, dir)
			if err := checkDir(dir); err == nil || err.Error() != want {
				t.Fatalf("checkDir(%s) = %v, want %q", dir, err, want)
			}
		})
	}

	t.Run("absent path", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "missing")
		if err := checkDir(path); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("checkDir(%s) = %v, want an error wrapping fs.ErrNotExist", path, err)
		}
	})
}

// TestMakeDirCreatesPrivateDirectory checks that makeDir sets 0700 under a
// restrictive umask and refuses an existing path with fs.ErrExist.
func TestMakeDirCreatesPrivateDirectory(t *testing.T) {
	base := t.TempDir()
	withUmask(t, 0o277)
	path := filepath.Join(base, "chat")
	if err := makeDir(path); err != nil {
		t.Fatalf("makeDir(%s): %v", path, err)
	}
	mustPerm(t, path, 0o700)
	if err := makeDir(path); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("makeDir(existing) = %v, want an error wrapping fs.ErrExist", err)
	}
}

// TestPrepareChatDirChecks checks that prepareChatDir creates both levels at
// 0700 under a restrictive umask, leaves an existing parent's mode alone and
// fails when the grandparent is missing.
func TestPrepareChatDirChecks(t *testing.T) {
	t.Run("creates both levels", func(t *testing.T) {
		base := t.TempDir()
		withUmask(t, 0o277)
		dir := filepath.Join(base, ".peers", "chat")
		if err := prepareChatDir(dir); err != nil {
			t.Fatalf("prepareChatDir(%s): %v", dir, err)
		}
		mustPerm(t, filepath.Dir(dir), 0o700)
		mustPerm(t, dir, 0o700)
	})

	t.Run("existing parent keeps its mode", func(t *testing.T) {
		base := t.TempDir()
		parent := filepath.Join(base, ".peers")
		mustMkdir(t, parent, 0o755)
		dir := filepath.Join(parent, "chat")
		if err := prepareChatDir(dir); err != nil {
			t.Fatalf("prepareChatDir(%s): %v", dir, err)
		}
		mustPerm(t, parent, 0o755)
		mustPerm(t, dir, 0o700)
	})

	t.Run("missing grandparent", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "missing", ".peers", "chat")
		if err := prepareChatDir(dir); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("prepareChatDir(%s) = %v, want an error wrapping fs.ErrNotExist", dir, err)
		}
	})
}
