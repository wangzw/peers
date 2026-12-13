//go:build linux

package transfer

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// allocateBlocks allocates length bytes at off in the part file.
func allocateBlocks(f *os.File, off, length int64) error {
	err := unix.Fallocate(int(f.Fd()), 0, off, length)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT) {
		return ErrNoSpace
	}
	if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) {
		return nil
	}
	return err
}

// renameNoReplace renames from to to in dirFD without replacing an existing
// name.
func renameNoReplace(dirFD int, from, to string) error {
	return unix.Renameat2(dirFD, from, dirFD, to, unix.RENAME_NOREPLACE)
}
