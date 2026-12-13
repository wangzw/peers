//go:build darwin

package transfer

import (
	"os"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/pkg/macacl"
)

// fgetPathLen is the buffer F_GETPATH writes a path into.
const fgetPathLen = 1024

// recvStat is the part of a file's stat the receiving engine reads.
type recvStat struct {
	uid, gid uint32
	mode     os.FileMode
	dev, ino uint64
	size     int64
	blocks   int64 // allocated 512-byte blocks
	mtime    time.Time
	ctime    time.Time
	regular  bool
	symlink  bool
}

// statRecvFd returns the stat of the open descriptor fd.
func statRecvFd(fd int) (recvStat, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return recvStat{}, err
	}
	return recvStat{
		uid:     st.Uid,
		gid:     st.Gid,
		mode:    os.FileMode(st.Mode & 0o7777),
		dev:     uint64(uint32(st.Dev)),
		ino:     st.Ino,
		size:    st.Size,
		blocks:  st.Blocks,
		mtime:   time.Unix(st.Mtim.Sec, st.Mtim.Nsec),
		ctime:   time.Unix(st.Ctim.Sec, st.Ctim.Nsec),
		regular: st.Mode&unix.S_IFMT == unix.S_IFREG,
		symlink: st.Mode&unix.S_IFMT == unix.S_IFLNK,
	}, nil
}

// statRecvAt returns the stat of name in the directory dirFD without following
// a symbolic link.
func statRecvAt(dirFD int, name string) (recvStat, error) {
	var st unix.Stat_t
	if err := unix.Fstatat(dirFD, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return recvStat{}, err
	}
	return recvStat{
		uid:     st.Uid,
		gid:     st.Gid,
		mode:    os.FileMode(st.Mode & 0o7777),
		dev:     uint64(uint32(st.Dev)),
		ino:     st.Ino,
		size:    st.Size,
		blocks:  st.Blocks,
		mtime:   time.Unix(st.Mtim.Sec, st.Mtim.Nsec),
		ctime:   time.Unix(st.Ctim.Sec, st.Ctim.Nsec),
		regular: st.Mode&unix.S_IFMT == unix.S_IFREG,
		symlink: st.Mode&unix.S_IFMT == unix.S_IFLNK,
	}, nil
}

// dirCanonicalPath returns the path of the open directory's descriptor.
// F_GETPATH takes a path buffer, and golang.org/x/sys exports no wrapper for
// it; FcntlFstore is the package's pointer-taking fcntl wrapper, so the buffer
// goes through it. A release build has no cgo, so a libc call is unavailable.
func dirCanonicalPath(f *os.File) (string, error) {
	var buf [fgetPathLen]byte
	if err := unix.FcntlFstore(f.Fd(), unix.F_GETPATH, (*unix.Fstore_t)(unsafe.Pointer(&buf[0]))); err != nil {
		return "", err
	}
	for i, c := range buf {
		if c == 0 {
			return string(buf[:i]), nil
		}
	}
	return string(buf[:]), nil
}

// dirFSName returns "tmpfs" for a memory-backed file system, and "" otherwise.
func dirFSName(f *os.File) (string, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return "", err
	}
	name := st.Fstypename[:]
	for i, c := range name {
		if c == 0 {
			name = name[:i]
			break
		}
	}
	return string(name), nil
}

// dirAvailableBytes returns the space available to an unprivileged writer on
// the file system holding f.
func dirAvailableBytes(f *os.File) (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return 0, err
	}
	return st.Bavail * uint64(st.Bsize), nil
}

// aclGrantsOtherWrite reports whether the directory's access control list
// grants another principal write, add or delete rights. ownerUID is the owner
// the ownership check stat'ed, so the list is judged for the object that check
// saw.
func aclGrantsOtherWrite(f *os.File, ownerUID uint32) (bool, error) {
	return macacl.OthersMayWrite(f, ownerUID, receiveDirRefusingRights)
}
