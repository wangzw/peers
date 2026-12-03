package chat

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

var chatOwnerUID = func() int { return os.Geteuid() }

func checkDir(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%s is not a directory owned by this account", path)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("cannot determine the owner of %s", path)
	}
	if int(st.Uid) != chatOwnerUID() {
		return fmt.Errorf("%s is owned by uid %d, not by this account", path, st.Uid)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%s must not be accessible to other accounts; fix it with chmod 700 %s", path, path)
	}
	return nil
}

func makeDir(path string) error {
	if err := os.Mkdir(path, 0o700); err != nil {
		return err
	}
	// Mkdir applies the process umask, so the mode is set again explicitly.
	return os.Chmod(path, 0o700)
}

func prepareChatDir(dir string) error {
	if err := makeDirOrExisting(filepath.Dir(dir)); err != nil {
		return err
	}
	if err := makeDirOrExisting(dir); err != nil {
		return err
	}
	return checkDir(dir)
}

func makeDirOrExisting(path string) error {
	err := makeDir(path)
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}
