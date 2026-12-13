package macacl

import (
	"encoding/binary"
	"testing"
)

// The well-known principals of <sys/kauth.h> that name accounts other than the
// owner.
var (
	wellKnownEverybody = [16]byte{0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0x00, 0x00, 0x00, 0x0c}
	wellKnownGroup     = [16]byte{0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0x00, 0x00, 0x00, 0x10}
)

// testACE is one kauth_ace for the parser's tests.
type testACE struct {
	principal [16]byte
	flags     uint32
	rights    Rights
}

// testFilesec builds a kauth_filesec structure.
func testFilesec(owner [16]byte, count uint32, aces ...testACE) []byte {
	data := make([]byte, fileSecHeader+aceSize*len(aces))
	binary.LittleEndian.PutUint32(data[:4], fileSecMagic)
	copy(data[4:20], owner[:])
	binary.LittleEndian.PutUint32(data[36:40], count)
	for i, ace := range aces {
		off := fileSecHeader + i*aceSize
		copy(data[off:off+16], ace.principal[:])
		binary.LittleEndian.PutUint32(data[off+16:off+20], ace.flags)
		binary.LittleEndian.PutUint32(data[off+20:off+24], uint32(ace.rights))
	}
	return data
}

// TestEntryRefuses checks the decision for one entry with injected qualifiers.
func TestEntryRefuses(t *testing.T) {
	// The owner's account UUID is the value mbr_uid_to_uuid returns; the macOS
	// builder observed 6e07be5c360945f18c494b275c420f5b for uid 501.
	owner := [16]byte{0x6e, 0x07, 0xbe, 0x5c, 0x36, 0x09, 0x45, 0xf1, 0x8c, 0x49, 0x4b, 0x27, 0x5c, 0x42, 0x0f, 0x5b}
	other := [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xf0, 0x01}
	refusing := WriteData | Delete | AppendData | DeleteChild | WriteSecurity | TakeOwnership | GenericAll | GenericWrite
	cases := []struct {
		name      string
		allow     bool
		qualifier [16]byte
		rights    Rights
		want      bool
	}{
		{"owner uuid", true, owner, WriteData, false},
		{"well-known owner", true, wellKnownOwner, WriteData, false},
		{"well-known everybody", true, wellKnownEverybody, WriteData, true},
		{"well-known group", true, wellKnownGroup, WriteData, true},
		{"well-known nobody", true, wellKnownNobody, WriteData, false},
		{"another account", true, other, WriteData, true},
		{"another account delete", true, other, Delete, true},
		{"another account append", true, other, AppendData, true},
		{"another account delete child", true, other, DeleteChild, true},
		{"another account change owner", true, other, TakeOwnership, true},
		{"another account generic all", true, other, GenericAll, true},
		{"another account generic write", true, other, GenericWrite, true},
		{"another account read only", true, other, 1 << 1, false},
		{"another account write attributes only", true, other, WriteAttributes, false},
		{"deny entry", false, other, WriteData, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := EntryRefuses(c.allow, c.qualifier, owner, c.rights, refusing); got != c.want {
				t.Fatalf("EntryRefuses = %v, want %v", got, c.want)
			}
		})
	}
	// A caller that refuses write attributes refuses that entry too.
	if !EntryRefuses(true, other, owner, WriteAttributes, WriteAttributes) {
		t.Fatal("an entry granting write attributes did not refuse when the caller refuses it")
	}
}

// TestFilesecAllowsOtherWrite checks the parsed entry decisions, including
// deny entries and a malformed filesec.
func TestFilesecAllowsOtherWrite(t *testing.T) {
	owner := [16]byte{0x6e, 0x07, 0xbe, 0x5c, 0x36, 0x09, 0x45, 0xf1, 0x8c, 0x49, 0x4b, 0x27, 0x5c, 0x42, 0x0f, 0x5b}
	other := [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xf0, 0x01}
	refusing := WriteData | Delete | AppendData | DeleteChild | WriteSecurity | TakeOwnership | GenericAll | GenericWrite
	cases := []struct {
		name string
		sec  []byte
		want bool
		err  bool
	}{
		{"no acl", testFilesec(owner, fileSecNoACL), false, false},
		{"empty", nil, false, false},
		{"owner uuid write", testFilesec(owner, 1, testACE{principal: owner, flags: kauthACEPermit, rights: WriteData}), false, false},
		{"well-known owner write", testFilesec(owner, 1, testACE{principal: wellKnownOwner, flags: kauthACEPermit, rights: WriteData}), false, false},
		{"well-known everybody write", testFilesec(owner, 1, testACE{principal: wellKnownEverybody, flags: kauthACEPermit, rights: WriteData}), true, false},
		{"well-known group write", testFilesec(owner, 1, testACE{principal: wellKnownGroup, flags: kauthACEPermit, rights: WriteData}), true, false},
		{"well-known nobody write", testFilesec(owner, 1, testACE{principal: wellKnownNobody, flags: kauthACEPermit, rights: WriteData}), false, false},
		{"another account write", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: WriteData}), true, false},
		{"other append", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: AppendData}), true, false},
		{"other delete child", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: DeleteChild}), true, false},
		{"other chown", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: TakeOwnership}), true, false},
		{"other generic all", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: GenericAll}), true, false},
		{"other generic write", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: GenericWrite}), true, false},
		{"other read only", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: 1 << 1}), false, false},
		{"other deny write", testFilesec(owner, 1, testACE{principal: other, flags: 2, rights: WriteData}), false, false},
		{"other audit write", testFilesec(owner, 1, testACE{principal: other, flags: 3, rights: WriteData}), false, false},
		{"bad magic", append([]byte{0, 0, 0, 0}, make([]byte, fileSecHeader-4)...), false, true},
		{"truncated", testFilesec(owner, 1)[:fileSecHeader], false, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := filesecAllowsOtherWrite(c.sec, owner, refusing)
			if c.err {
				if err == nil {
					t.Fatal("a malformed filesec was accepted")
				}
				return
			}
			if err != nil {
				t.Fatalf("filesecAllowsOtherWrite: %v", err)
			}
			if got != c.want {
				t.Fatalf("filesecAllowsOtherWrite = %v, want %v", got, c.want)
			}
		})
	}
}

// attrBufferWith builds an fgetattrlist buffer whose common attribute set is
// common, whose extended-security reference is offset and length, and whose
// payload follows the reference.
func attrBufferWith(common uint32, offset int32, length uint32, payload []byte) []byte {
	buf := make([]byte, 4+20+8+len(payload))
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(buf)))
	binary.LittleEndian.PutUint32(buf[4:8], common)
	binary.LittleEndian.PutUint32(buf[24:28], uint32(offset))
	binary.LittleEndian.PutUint32(buf[28:32], length)
	copy(buf[32:], payload)
	return buf
}

// TestACLFromAttr checks the attribute buffer walk: a present payload, a buffer
// without the attribute bit, a truncated buffer, a reference that starts beyond
// the buffer and a length that runs past it.
func TestACLFromAttr(t *testing.T) {
	sec := testFilesec([16]byte{7}, fileSecNoACL)

	t.Run("present payload", func(t *testing.T) {
		gotSec, present, err := aclFromAttr(attrBufferWith(attrCMNExtendedSecurity, 8, uint32(len(sec)), sec))
		if err != nil {
			t.Fatalf("aclFromAttr: %v", err)
		}
		if !present {
			t.Fatal("the extended security attribute was not seen")
		}
		if string(gotSec) != string(sec) {
			t.Fatal("the filesec payload did not match")
		}
	})

	t.Run("attribute bit absent", func(t *testing.T) {
		// A file system that returns no extended security bit yields no list,
		// even with a payload present.
		gotSec, present, err := aclFromAttr(attrBufferWith(0x80000000, 8, uint32(len(sec)), sec))
		if err != nil {
			t.Fatalf("aclFromAttr: %v", err)
		}
		if present || gotSec != nil {
			t.Fatalf("aclFromAttr = %v, %v; want no list and no error", gotSec, present)
		}
	})

	t.Run("truncated buffer", func(t *testing.T) {
		if _, present, err := aclFromAttr(make([]byte, 3)); err == nil || present {
			t.Fatal("a truncated buffer was accepted")
		}
	})

	t.Run("reference beyond the buffer", func(t *testing.T) {
		buf := attrBufferWith(attrCMNExtendedSecurity, 1<<20, uint32(len(sec)), sec)
		if _, _, err := aclFromAttr(buf); err == nil {
			t.Fatal("a reference beyond the buffer was accepted")
		}
	})

	t.Run("length beyond the buffer", func(t *testing.T) {
		buf := attrBufferWith(attrCMNExtendedSecurity, 8, uint32(len(sec)+1<<20), sec)
		if _, _, err := aclFromAttr(buf); err == nil {
			t.Fatal("a length beyond the buffer was accepted")
		}
	})

	t.Run("negative reference", func(t *testing.T) {
		buf := attrBufferWith(attrCMNExtendedSecurity, -1, uint32(len(sec)), sec)
		if _, _, err := aclFromAttr(buf); err == nil {
			t.Fatal("a negative reference was accepted")
		}
	})
}
