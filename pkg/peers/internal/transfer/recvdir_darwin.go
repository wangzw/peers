//go:build darwin

package transfer

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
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

// Values from <sys/attr.h> and <sys/kauth.h> that the macOS ACL check reads.
const (
	attrBitMapCount = 5

	// fileSecMagic marks a kauth_filesec structure.
	fileSecMagic = 0x012cc16d
	// fileSecNoACL is the entry count of a filesec without an ACL.
	fileSecNoACL = 0xffffffff
	// fileSecHeader is the size of kauth_filesec before its access entries:
	// magic, owner GUID, group GUID, entry count and flags.
	fileSecHeader = 4 + 16 + 16 + 8
	// aceSize is the size of one kauth_ace.
	aceSize = 16 + 4 + 4
	// kauthACEPermit marks an allow entry. The low four bits hold the entry's
	// kind, so KAUTH_ACE_AUDIT (3) and KAUTH_ACE_DENY (2) are not grants.
	kauthACEPermit = 1
	kauthACEKind   = 0xf

	kauthVnodeWriteData     = 1 << 2
	kauthVnodeDelete        = 1 << 4
	kauthVnodeAppendData    = 1 << 5
	kauthVnodeDeleteChild   = 1 << 6
	kauthVnodeWriteSecurity = 1 << 12
	kauthVnodeTakeOwnership = 1 << 13
	kauthGenericAll         = 1 << 21
	kauthGenericWrite       = 1 << 23
)

// writeRights are the rights that let another principal create, delete, write
// or take ownership of entries, and the generic all and write rights.
const writeRights = kauthVnodeWriteData | kauthVnodeDelete | kauthVnodeAppendData |
	kauthVnodeDeleteChild | kauthVnodeWriteSecurity | kauthVnodeTakeOwnership |
	kauthGenericAll | kauthGenericWrite

// errAttrBuffer reports an attribute buffer the engine cannot parse.
var errAttrBuffer = errors.New("the extended security information is malformed")

// aclGrantsOtherWrite reports whether the directory's access control list
// grants another principal write, add or delete rights. It reads the list with
// fgetattrlist from the open directory's descriptor, so the check sees the
// object it opened and nothing reached by name.
func aclGrantsOtherWrite(f *os.File) (bool, error) {
	buf, err := dirAttrBuffer(f)
	if err != nil {
		return false, err
	}
	owner, sec, present, err := dirACLFromAttr(buf)
	if err != nil {
		return false, err
	}
	if !present {
		return false, nil
	}
	return filesecAllowsOtherWrite(sec, owner)
}

// dirAttrBuffer returns the attribute buffer fgetattrlist copies for the open
// directory's descriptor, requesting the owner's GUID and the extended security
// information.
func dirAttrBuffer(f *os.File) ([]byte, error) {
	list := unix.Attrlist{
		Bitmapcount: attrBitMapCount,
		Commonattr:  unix.ATTR_CMN_RETURNED_ATTRS | unix.ATTR_CMN_EXTENDED_SECURITY | unix.ATTR_CMN_UUID,
	}
	for _, size := range []int{4096, 65536} {
		buf := make([]byte, size)
		//nolint:staticcheck // The direct syscall is the only cgo-free route; x/sys has no fgetattrlist wrapper.
		_, _, errno := unix.Syscall6(unix.SYS_FGETATTRLIST, f.Fd(), uintptr(unsafe.Pointer(&list)), uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)), 0, 0)
		if errno == unix.ERANGE {
			continue
		}
		if errno != 0 {
			return nil, errno
		}
		return buf, nil
	}
	return nil, unix.ERANGE
}

// dirACLFromAttr returns the owner's GUID and the access entries of an
// fgetattrlist buffer. present is false when the file system returned no
// extended security information.
func dirACLFromAttr(buf []byte) (owner, sec []byte, present bool, err error) {
	if len(buf) < 4 {
		return nil, nil, false, errAttrBuffer
	}
	total := int(binary.LittleEndian.Uint32(buf[:4]))
	// The length word includes itself, and the attribute set follows it.
	if total < 4+20 || total > len(buf) {
		return nil, nil, false, errAttrBuffer
	}
	common := binary.LittleEndian.Uint32(buf[4:8])
	pos := 4 + 20
	if common&unix.ATTR_CMN_EXTENDED_SECURITY != 0 {
		if pos+8 > total {
			return nil, nil, false, errAttrBuffer
		}
		offset := int(int32(binary.LittleEndian.Uint32(buf[pos : pos+4])))
		length := int(binary.LittleEndian.Uint32(buf[pos+4 : pos+8]))
		start := pos + offset
		if offset < 0 || length < 0 || start < pos || start > total || length > total-start {
			return nil, nil, false, errAttrBuffer
		}
		sec = buf[start : start+length]
		present = true
		pos += 8
	}
	if common&unix.ATTR_CMN_UUID != 0 {
		if pos+16 > total {
			return nil, nil, false, errAttrBuffer
		}
		owner = buf[pos : pos+16]
	}
	return owner, sec, present, nil
}

// filesecAllowsOtherWrite reports whether a kauth_filesec ACL grants a
// principal other than the owner a right in writeRights. A deny entry never
// does. owner is the owner's GUID from the attribute buffer; the filesec's own
// owner field stands in when it is absent.
func filesecAllowsOtherWrite(sec, owner []byte) (bool, error) {
	if len(sec) == 0 {
		return false, nil
	}
	if len(sec) < fileSecHeader {
		return false, errAttrBuffer
	}
	if binary.LittleEndian.Uint32(sec[:4]) != fileSecMagic {
		return false, errAttrBuffer
	}
	if len(owner) != 16 {
		owner = sec[4:20]
	}
	count := binary.LittleEndian.Uint32(sec[36:40])
	if count == fileSecNoACL {
		return false, nil
	}
	if uint64(count) > uint64((len(sec)-fileSecHeader)/aceSize) {
		return false, errAttrBuffer
	}
	for i := uint32(0); i < count; i++ {
		ace := sec[fileSecHeader+int(i)*aceSize:]
		flags := binary.LittleEndian.Uint32(ace[16:20])
		rights := binary.LittleEndian.Uint32(ace[20:24])
		if flags&kauthACEKind != kauthACEPermit || rights&writeRights == 0 {
			continue
		}
		if !bytes.Equal(ace[:16], owner) {
			return true, nil
		}
	}
	return false, nil
}
