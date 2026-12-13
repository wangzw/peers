//go:build linux

package transfer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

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
		dev:     st.Dev,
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
		dev:     st.Dev,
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
func dirCanonicalPath(f *os.File) (string, error) {
	return os.Readlink(fmt.Sprintf("/proc/self/fd/%d", f.Fd()))
}

// dirFSName returns "tmpfs" or "ramfs" for a memory-backed file system, and ""
// otherwise.
func dirFSName(f *os.File) (string, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return "", err
	}
	switch uint32(st.Type) {
	case unix.TMPFS_MAGIC:
		return "tmpfs", nil
	case unix.RAMFS_MAGIC:
		return "ramfs", nil
	}
	return "", nil
}

// dirAvailableBytes returns the space available to an unprivileged writer on
// the file system holding f.
func dirAvailableBytes(f *os.File) (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return 0, err
	}
	size := uint64(st.Frsize)
	if size == 0 {
		size = uint64(st.Bsize)
	}
	return st.Bavail * size, nil
}

// aclAttribute is where Linux stores a file's access control list.
const aclAttribute = "system.posix_acl_access"

// POSIX access control list entry tags.
const (
	aclTagUserObj  = 0x01
	aclTagUser     = 0x02
	aclTagGroupObj = 0x04
	aclTagGroup    = 0x08
	aclTagMask     = 0x10
	aclTagOther    = 0x20
)

// aclGrantsOtherWrite reports whether the directory's access control list
// grants a named user or named group write permission. The owner uid takes no
// part in a POSIX ACL's decision.
func aclGrantsOtherWrite(f *os.File, _ uint32) (bool, error) {
	size, err := unix.Fgetxattr(int(f.Fd()), aclAttribute, nil)
	if err != nil {
		if errors.Is(err, unix.ENODATA) || errors.Is(err, unix.ENOTSUP) {
			return false, nil
		}
		return false, fmt.Errorf("cannot read the access control list: %w", err)
	}
	if size == 0 {
		return false, nil
	}
	data := make([]byte, size)
	n, err := unix.Fgetxattr(int(f.Fd()), aclAttribute, data)
	if err != nil {
		return false, fmt.Errorf("cannot read the access control list: %w", err)
	}
	return aclNamedWrite(data[:n])
}

// aclNamedWrite reports whether a POSIX access control list attribute names a
// user or group with write permission. The mask does not enter the decision:
// an entry that grants write at all refuses the directory.
func aclNamedWrite(data []byte) (bool, error) {
	if len(data) < 4 || binary.LittleEndian.Uint32(data[:4]) != 2 || (len(data)-4)%8 != 0 {
		return false, errors.New("the attribute is malformed")
	}
	for i := 4; i+8 <= len(data); i += 8 {
		tag := binary.LittleEndian.Uint16(data[i : i+2])
		perm := binary.LittleEndian.Uint16(data[i+2 : i+4])
		if tag != aclTagUser && tag != aclTagGroup {
			continue
		}
		if perm&0o2 != 0 {
			return true, nil
		}
	}
	return false, nil
}
