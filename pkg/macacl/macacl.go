// Package macacl reads a macOS file's access control list and decides whether
// it lets another principal write.
//
// macOS keeps a file's access control list in its extended security
// information. Reading it needs no cgo: fgetattrlist on the open descriptor
// returns a kauth_filesec, and mbr_uid_to_uuid maps an account's uid to the
// UUID its access control entries are filed against. The entry decision and the
// parser of the returned structure compile on every platform; only the read of
// the descriptor is macOS-specific.
package macacl

import (
	"encoding/binary"
	"errors"
)

// Rights is a set of macOS access control list rights.
type Rights uint32

// The rights a caller may put in a refusing set. The values are those of
// KAUTH_VNODE_* and KAUTH_ACE_GENERIC_* in <sys/kauth.h>, which an entry's
// rights word uses.
const (
	// WriteData writes a file's data; on a directory it creates a file.
	WriteData Rights = 1 << 2
	// Delete removes the object itself.
	Delete Rights = 1 << 4
	// AppendData appends a file's data; on a directory it creates a
	// subdirectory.
	AppendData Rights = 1 << 5
	// DeleteChild removes a directory entry.
	DeleteChild Rights = 1 << 6
	// WriteAttributes changes timestamps and flags.
	WriteAttributes Rights = 1 << 8
	// WriteExtendedAttributes changes extended attributes.
	WriteExtendedAttributes Rights = 1 << 10
	// WriteSecurity changes the access control list itself.
	WriteSecurity Rights = 1 << 12
	// TakeOwnership changes the owner.
	TakeOwnership Rights = 1 << 13
	// GenericAll stands for every right.
	GenericAll Rights = 1 << 21
	// GenericWrite stands for every write right.
	GenericWrite Rights = 1 << 23
)

// Values from <sys/attr.h> and <sys/kauth.h> that the access control list
// parser uses.
const (
	// attrCMNExtendedSecurity is ATTR_CMN_EXTENDED_SECURITY, the common
	// attribute bit under which fgetattrlist returns the extended security
	// information.
	attrCMNExtendedSecurity = 0x400000

	// fileSecMagic marks a kauth_filesec structure.
	fileSecMagic = 0x012cc16d
	// fileSecNoACL is the entry count of a filesec without an access control
	// list.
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
)

// errAttrBuffer reports an attribute buffer the parser cannot read.
var errAttrBuffer = errors.New("the extended security information is malformed")

// wellKnownOwner is KAUTH_WKG_OWNER of <sys/kauth.h>: the GUID the kernel reads
// as the object's owner. An entry filed against it is the owner's.
var wellKnownOwner = [16]byte{0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0x00, 0x00, 0x00, 0x0a}

// wellKnownNobody is KAUTH_WKG_NOBODY of <sys/kauth.h>: an entry filed against
// it names no account and is ignored.
var wellKnownNobody = [16]byte{0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xff, 0xff, 0xff, 0xfe}

// EntryRefuses reports whether one access control entry refuses the object.
// allow is whether the entry permits rather than denies or audits; qualifier is
// the principal the entry is filed against; owner is the owner's account UUID;
// rights is the entry's rights word; and refusing is the caller's set of rights
// that make the object writable by another principal. An entry of the owner,
// the well-known owner or the well-known nobody never refuses, and an entry
// that grants no right in refusing never does.
func EntryRefuses(allow bool, qualifier, owner [16]byte, rights, refusing Rights) bool {
	if !allow || rights&refusing == 0 {
		return false
	}
	return qualifier != owner && qualifier != wellKnownOwner && qualifier != wellKnownNobody
}

// aclFromAttr returns the access entries of an fgetattrlist buffer. present is
// false when the file system returned no extended security information.
func aclFromAttr(buf []byte) (sec []byte, present bool, err error) {
	if len(buf) < 4 {
		return nil, false, errAttrBuffer
	}
	total := int(binary.LittleEndian.Uint32(buf[:4]))
	// The length word includes itself, and the attribute set follows it.
	if total < 4+20 || total > len(buf) {
		return nil, false, errAttrBuffer
	}
	common := binary.LittleEndian.Uint32(buf[4:8])
	pos := 4 + 20
	if common&attrCMNExtendedSecurity != 0 {
		if pos+8 > total {
			return nil, false, errAttrBuffer
		}
		offset := int(int32(binary.LittleEndian.Uint32(buf[pos : pos+4])))
		length := int(binary.LittleEndian.Uint32(buf[pos+4 : pos+8]))
		start := pos + offset
		if offset < 0 || length < 0 || start < pos || start > total || length > total-start {
			return nil, false, errAttrBuffer
		}
		sec = buf[start : start+length]
		present = true
	}
	return sec, present, nil
}

// filesecAllowsOtherWrite reports whether a kauth_filesec access control list
// grants a principal other than owner a right in refusing.
func filesecAllowsOtherWrite(sec []byte, owner [16]byte, refusing Rights) (bool, error) {
	if len(sec) == 0 {
		return false, nil
	}
	if len(sec) < fileSecHeader {
		return false, errAttrBuffer
	}
	if binary.LittleEndian.Uint32(sec[:4]) != fileSecMagic {
		return false, errAttrBuffer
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
		rights := Rights(binary.LittleEndian.Uint32(ace[20:24]))
		var qualifier [16]byte
		copy(qualifier[:], ace[:16])
		if EntryRefuses(flags&kauthACEKind == kauthACEPermit, qualifier, owner, rights, refusing) {
			return true, nil
		}
	}
	return false, nil
}
