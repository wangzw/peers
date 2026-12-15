//go:build linux

package transfer

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// deletedSuffix is what /proc/self/fd reports after the name of an unlinked
// file.
const deletedSuffix = " (deleted)"

// descriptorPath returns the path of the open descriptor, stripping the
// deleted suffix only when fstat reports that the file has no links.
func descriptorPath(f *os.File) (string, error) {
	path, err := os.Readlink("/proc/self/fd/" + strconv.Itoa(int(f.Fd())))
	if err != nil {
		return "", err
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &st); err != nil {
		return "", err
	}
	if st.Nlink == 0 {
		path = strings.TrimSuffix(path, deletedSuffix)
	}
	return path, nil
}

// openSourceFile opens given with the kernel following its links: an O_PATH
// descriptor first so that no device or FIFO is opened for reading, then a read
// descriptor through /proc/self/fd that must name the same device and inode.
func openSourceFile(given string) (*os.File, os.FileInfo, *Error) {
	fd, err := unix.Open(given, unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		if kind := specialKind(given); kind != "" {
			return nil, nil, kindError(given, kind)
		}
		return nil, nil, openError(given, err)
	}
	defer func() { _ = unix.Close(fd) }()

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, nil, openError(given, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, nil, kindFromStat(given, uint32(st.Mode))
	}
	if pseudo, err := isPseudoFileSystem(fd); err == nil && pseudo {
		return nil, nil, kindError(given, "file on a pseudo file system")
	}
	f, err := os.OpenFile("/proc/self/fd/"+strconv.Itoa(fd), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOCTTY, 0)
	if err != nil {
		return nil, nil, openError(given, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, openError(given, err)
	}
	st2, ok := info.Sys().(*syscall.Stat_t)
	if !ok || uint64(st2.Dev) != uint64(st.Dev) || st2.Ino != st.Ino {
		_ = f.Close()
		return nil, nil, openError(given, errors.New("the file changed while it was opened"))
	}
	return f, info, nil
}

// kindFromStat returns the error for a non-regular file mode.
func kindFromStat(path string, mode uint32) *Error {
	switch mode & unix.S_IFMT {
	case unix.S_IFDIR:
		return directoryError(path)
	case unix.S_IFBLK, unix.S_IFCHR:
		return kindError(path, "device")
	case unix.S_IFIFO:
		return kindError(path, "FIFO")
	case unix.S_IFSOCK:
		return kindError(path, "socket")
	}
	return kindError(path, "device")
}

// specialKind returns the kind of a path that refuses to open, or "" when the
// path is not one of the special kinds.
func specialKind(path string) string {
	info, err := os.Lstat(path)
	if err != nil {
		return ""
	}
	switch {
	case info.Mode()&os.ModeSocket != 0:
		return "socket"
	case info.Mode()&os.ModeNamedPipe != 0:
		return "FIFO"
	case info.Mode()&os.ModeDevice != 0:
		return "device"
	}
	return ""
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
		gid:   st.Gid,
	}, nil
}

// volumeCaseInsensitive reports whether the volume holding fd compares names
// without regard to case. Linux volumes are case-sensitive.
func volumeCaseInsensitive(int) bool { return false }

// volumeCaseInsensitiveDir reports false: Linux volumes are case-sensitive.
func volumeCaseInsensitiveDir(string) bool { return false }

// resolveDirFlags opens a parent directory whose links the kernel resolves.
const resolveDirFlags = unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC
