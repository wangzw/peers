//go:build darwin

package transfer

import (
	"errors"
	"os"
	"runtime"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// sourceOpenFlags is the open of a source file: read-only, not blocking on a
// FIFO, and close-on-exec.
const sourceOpenFlags = unix.O_RDONLY | unix.O_NONBLOCK | unix.O_CLOEXEC

// pcCaseSensitive is _PC_CASE_SENSITIVE from macOS's <sys/unistd.h>, which
// x/sys/unix does not export.
const pcCaseSensitive = 11

// darwinSysFcntl is SYS_fcntl from macOS's <sys/syscall.h>. x/sys/unix marks
// its constant deprecated in favor of libSystem wrappers, so the number is
// named here; the call below issues the trap directly, without cgo.
const darwinSysFcntl = 92

// maxPathLen is MAXPATHLEN from macOS's <sys/param.h>, the buffer F_GETPATH
// fills.
const maxPathLen = 1024

// descriptorPath returns the path of the open descriptor with fcntl F_GETPATH,
// which x/sys/unix does not wrap with a pointer argument. The call is a raw,
// cgo-free trap, as are the other macOS system calls in this project.
func descriptorPath(f *os.File) (string, error) {
	buf := make([]byte, maxPathLen)
	_, _, errno := unix.Syscall(darwinSysFcntl, f.Fd(), uintptr(unix.F_GETPATH), uintptr(unsafe.Pointer(&buf[0])))
	if errno != 0 {
		return "", errno
	}
	end := 0
	for end < len(buf) && buf[end] != 0 {
		end++
	}
	path := string(buf[:end])
	runtime.KeepAlive(buf)
	return path, nil
}

// openSourceFile opens given with the kernel following its links: it stats the
// path and refuses anything but a regular file before any open, then opens it
// and requires the fstat to equal the stat in device, inode and type.
func openSourceFile(given string) (*os.File, os.FileInfo, *Error) {
	li, err := os.Stat(given)
	if err != nil {
		return nil, nil, openError(given, err)
	}
	if !li.Mode().IsRegular() {
		return nil, nil, kindFromMode(given, li.Mode())
	}
	f, err := os.OpenFile(given, sourceOpenFlags|unix.O_NOCTTY, 0)
	if err != nil {
		return nil, nil, openError(given, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, openError(given, err)
	}
	liSt, lok := li.Sys().(*syscall.Stat_t)
	st, ok := info.Sys().(*syscall.Stat_t)
	if !lok || !ok || uint64(st.Dev) != uint64(liSt.Dev) || st.Ino != liSt.Ino ||
		st.Mode&unix.S_IFMT != liSt.Mode&unix.S_IFMT {
		_ = f.Close()
		return nil, nil, openError(given, errors.New("the file changed while it was opened"))
	}
	return f, info, nil
}

// kindFromMode returns the error for a non-regular file mode.
func kindFromMode(path string, mode os.FileMode) *Error {
	switch {
	case mode.IsDir():
		return directoryError(path)
	case mode&os.ModeDevice != 0:
		return kindError(path, "device")
	case mode&os.ModeNamedPipe != 0:
		return kindError(path, "FIFO")
	case mode&os.ModeSocket != 0:
		return kindError(path, "socket")
	}
	return kindError(path, "device")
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
		mtime: st.Mtimespec,
		ctime: st.Ctimespec,
		mode:  uint32(st.Mode) & 0o7777,
		uid:   st.Uid,
		gid:   st.Gid,
	}, nil
}

// volumeCaseInsensitive reports whether the volume holding fd compares names
// without regard to case; Fpathconf returns 1 on a case-sensitive volume, and
// an error counts as case-insensitive.
func volumeCaseInsensitive(fd int) bool {
	value, err := unix.Fpathconf(fd, pcCaseSensitive)
	if err != nil {
		return true
	}
	return value == 0
}

// volumeCaseInsensitiveDir reports whether the volume holding dir compares names
// without regard to case, an error counting as case-insensitive.
func volumeCaseInsensitiveDir(dir string) bool {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return true
	}
	defer func() { _ = unix.Close(fd) }()
	return volumeCaseInsensitive(fd)
}

// resolveDirFlags opens a parent directory whose links the kernel resolves.
const resolveDirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC
