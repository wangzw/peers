//go:build darwin

package config

import (
	"errors"
	"io/fs"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// aclXattr is where macOS stores a file's access control list; a Darwin ACL can
// grant write access the permission bits do not show.
const aclXattr = "com.apple.system.Security"

// configFileRootOnlyWritable reports whether path may be written only by root.
func configFileRootOnlyWritable(path string) (bool, error) {
	return configFileRootOnlyWritableWith(path, os.Lstat, aclAttributeSize)
}

// aclAttributeSize returns the size of path's security ACL attribute.
func aclAttributeSize(path string) (int, error) {
	return unix.Getxattr(path, aclXattr, nil)
}

// configFileRootOnlyWritableWith reports whether path may be written only by
// root, taking the file-information and ACL readers as arguments so a unit test
// can state the file and the attribute's size without a read that only root may
// perform.
//
// Any security ACL makes the file ineligible, even one that grants no write:
// without parsing the Darwin ACL encoding, its presence is the only signal
// available here, and refusing is the safe direction.
func configFileRootOnlyWritableWith(path string, lstat func(string) (fs.FileInfo, error), aclSize func(string) (int, error)) (bool, error) {
	info, err := lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		return false, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, nil
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return false, errors.New("the file has no owner information")
	}
	if !rootOnlyWritableFor(st.Uid, info.Mode()) {
		return false, nil
	}
	size, err := aclSize(path)
	switch {
	case err == nil && size > 0:
		return false, nil
	case err == nil, errors.Is(err, unix.ENOATTR), errors.Is(err, unix.ENOTSUP):
		return true, nil
	default:
		return false, err
	}
}
