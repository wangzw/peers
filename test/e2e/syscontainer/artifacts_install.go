package syscontainer

import (
	"os"
	"path/filepath"
	"syscall"
)

// installFile writes data to path with mode, creating its directory. It writes
// a temporary file in the target's directory and renames it over path: an
// in-place write to a binary a process is running fails with ETXTBSY, while a
// rename leaves the running process on the old file. The replacement keeps the
// mode and, when path exists, the owner.
func installFile(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	var old *syscall.Stat_t
	if info, err := os.Stat(path); err == nil {
		old, _ = info.Sys().(*syscall.Stat_t)
	}
	tmp, err := os.CreateTemp(dir, ".install-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	remove := func() { _ = os.Remove(tmpName) }
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		remove()
		return err
	}
	if err := tmp.Close(); err != nil {
		remove()
		return err
	}
	if old != nil {
		if err := os.Chown(tmpName, int(old.Uid), int(old.Gid)); err != nil {
			remove()
			return err
		}
	}
	if err := os.Chmod(tmpName, mode); err != nil {
		remove()
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		remove()
		return err
	}
	return nil
}
