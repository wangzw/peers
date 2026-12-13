//go:build linux

package transfer

import (
	"os"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// sourceOpenFlags is the open of a source file: read-only, not following a link
// at the final component, not blocking on a FIFO, and close-on-exec.
const sourceOpenFlags = unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC

// deletedSuffix is what /proc/self/fd reports after the name of an unlinked
// file.
const deletedSuffix = " (deleted)"

// descriptorPath returns the path of the open descriptor.
func descriptorPath(f *os.File) (string, error) {
	path, err := os.Readlink("/proc/self/fd/" + strconv.Itoa(int(f.Fd())))
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(path, deletedSuffix), nil
}

// isPseudoFileSystem reports whether fd is on a kernel pseudo file system whose
// regular files are not files a user can send.
func isPseudoFileSystem(fd int) (bool, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(fd, &st); err != nil {
		return false, err
	}
	switch uint32(st.Type) {
	case unix.PROC_SUPER_MAGIC, unix.SYSFS_MAGIC, unix.DEBUGFS_MAGIC, unix.SECURITYFS_MAGIC, unix.TRACEFS_MAGIC:
		return true, nil
	}
	return false, nil
}

// statOf returns the identity of info.
func statOf(info os.FileInfo) (sourceStat, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return sourceStat{}, errNotStat
	}
	return sourceStat{
		dev:   uint64(st.Dev),
		ino:   st.Ino,
		nlink: uint64(st.Nlink),
		size:  st.Size,
		mtime: st.Mtim,
		ctime: st.Ctim,
		mode:  uint32(st.Mode) & 0o7777,
		uid:   st.Uid,
	}, nil
}

// volumeCaseInsensitive reports whether the volume holding fd compares names
// without regard to case. Linux volumes are case-sensitive.
func volumeCaseInsensitive(int) bool { return false }
