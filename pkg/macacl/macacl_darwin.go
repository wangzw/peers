//go:build darwin

package macacl

import (
	"os"
	"sync"
	"syscall"
	"unsafe"

	"github.com/ebitengine/purego"
	"golang.org/x/sys/unix"
)

// attrBitMapCount is ATTR_BIT_MAP_COUNT of <sys/attr.h>.
const attrBitMapCount = 5

// ownerUUIDOf returns the UUID of the account with uid, the qualifier the
// kernel files that account's own access control entry against. Tests replace
// it.
var ownerUUIDOf = accountUUID

var (
	accountUUIDOnce sync.Once
	accountUUIDFn   func(uid uint32, uu *byte) int32
	accountUUIDErr  error
)

// OthersMayWrite reports whether the open file f has an access control list
// entry that allows a principal other than its owner a right in refusing.
// ownerUID is the file's owner uid. A file without an access control list
// never refuses. The list is read with fgetattrlist from f's descriptor, so the
// check sees the object it opened and nothing reached by name.
func OthersMayWrite(f *os.File, ownerUID uint32, refusing Rights) (bool, error) {
	buf, err := attrBuffer(f)
	if err != nil {
		return false, err
	}
	sec, present, err := aclFromAttr(buf)
	if err != nil {
		return false, err
	}
	if !present {
		return false, nil
	}
	owner, err := ownerUUIDOf(ownerUID)
	if err != nil {
		return false, err
	}
	return filesecAllowsOtherWrite(sec, owner, refusing)
}

// attrBuffer returns the attribute buffer fgetattrlist copies for the open
// file's descriptor, requesting the extended security information.
func attrBuffer(f *os.File) ([]byte, error) {
	list := unix.Attrlist{
		Bitmapcount: attrBitMapCount,
		Commonattr:  unix.ATTR_CMN_RETURNED_ATTRS | unix.ATTR_CMN_EXTENDED_SECURITY,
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

// accountUUID calls mbr_uid_to_uuid in libSystem through purego: Dlopen opens
// the library and Dlsym finds the symbol, because a release is built with
// CGO_ENABLED=0 and Go's linkname check keeps a hand-written assembly trampoline
// from linking. It is not golang.org/x/sys's thunk mechanism.
func accountUUID(uid uint32) ([16]byte, error) {
	var uu [16]byte
	accountUUIDOnce.Do(func() {
		lib, err := purego.Dlopen("/usr/lib/libSystem.B.dylib", purego.RTLD_LAZY)
		if err != nil {
			accountUUIDErr = err
			return
		}
		uuidSym, err := purego.Dlsym(lib, "mbr_uid_to_uuid")
		if err != nil {
			accountUUIDErr = err
			return
		}
		purego.RegisterFunc(&accountUUIDFn, uuidSym)
	})
	if accountUUIDErr != nil {
		return uu, accountUUIDErr
	}
	if r := accountUUIDFn(uid, &uu[0]); r != 0 {
		return uu, errnoFromReturn(r)
	}
	return uu, nil
}

// errnoFromReturn turns mbr_uid_to_uuid's non-zero return into an error.
// mbr_uid_to_uuid returns the error number itself and does not set errno, so
// the cause comes from the return value, not from __error.
func errnoFromReturn(r int32) error {
	return syscall.Errno(r)
}
