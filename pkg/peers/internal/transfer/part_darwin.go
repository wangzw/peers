//go:build darwin

package transfer

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// allocateBlocks allocates length bytes at the part file's physical end.
func allocateBlocks(f *os.File, off, length int64) error {
	store := unix.Fstore_t{Flags: unix.F_ALLOCATECONTIG, Posmode: unix.F_PEOFPOSMODE, Length: length}
	err := unix.FcntlFstore(f.Fd(), unix.F_PREALLOCATE, &store)
	if err != nil {
		store.Flags = unix.F_ALLOCATEALL
		err = unix.FcntlFstore(f.Fd(), unix.F_PREALLOCATE, &store)
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT) {
		return ErrNoSpace
	}
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOTTY) {
		return nil
	}
	return err
}

// renameNoReplace renames from to to in dirFD without replacing an existing
// name.
func renameNoReplace(dirFD int, from, to string) error {
	return unix.RenameatxNp(dirFD, from, dirFD, to, unix.RENAME_EXCL)
}
