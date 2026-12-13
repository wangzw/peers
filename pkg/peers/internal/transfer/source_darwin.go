//go:build darwin

package transfer

import (
	"os"
	"runtime"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// sourceOpenFlags is the open of a source file: read-only, not following a link
// at the final component, not blocking on a FIFO, and close-on-exec.
const sourceOpenFlags = unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC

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

// isPseudoFileSystem reports false: macOS has no kernel pseudo file system the
// engine refuses.
func isPseudoFileSystem(int) (bool, error) { return false, nil }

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
	}, nil
}

// volumeCaseInsensitive reports whether the volume holding fd compares names
// without regard to case; Fpathconf returns 1 on a case-sensitive volume.
func volumeCaseInsensitive(fd int) bool {
	value, err := unix.Fpathconf(fd, pcCaseSensitive)
	if err != nil {
		return false
	}
	return value == 0
}
