//go:build linux

package relay

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// permsACLEntry is one entry of a POSIX access control list.
type permsACLEntry struct {
	tag  uint16
	perm uint16
	id   uint32
}

// permsACL encodes entries in the system.posix_acl_access format.
func permsACL(entries ...permsACLEntry) []byte {
	var buf bytes.Buffer
	var header [4]byte
	binary.LittleEndian.PutUint32(header[:], 2)
	buf.Write(header[:])
	for _, entry := range entries {
		var b [8]byte
		binary.LittleEndian.PutUint16(b[0:2], entry.tag)
		binary.LittleEndian.PutUint16(b[2:4], entry.perm)
		binary.LittleEndian.PutUint32(b[4:8], entry.id)
		buf.Write(b[:])
	}
	return buf.Bytes()
}

// permsStubACL replaces the attribute reader for a test.
func permsStubACL(t *testing.T, data []byte, err error) {
	t.Helper()
	old := readFileACL
	readFileACL = func(f *os.File) ([]byte, error) { return data, err }
	t.Cleanup(func() { readFileACL = old })
}

// permsACLText returns the text of a refused access control list.
func permsACLText(path, level, owner, group, mode string) string {
	return fmt.Sprintf("%s has an access control list that grants more than its mode; the %s-level relay needs owner %s, group %s and mode %s and no access control list: run setfacl -b %s",
		path, level, owner, group, mode, path)
}

// TestCheckFileACLNamedUser checks a named-user entry under a mask with
// permission, under an empty mask, a missing attribute and a read error.
func TestCheckFileACLNamedUser(t *testing.T) {
	dir := t.TempDir()
	rule := permsUserRule()
	path := permsFile(t, dir, "file", 0o600)
	entries := []permsACLEntry{
		{tag: 0x01, perm: 0x7, id: 0xffffffff},
		{tag: 0x02, perm: 0x4, id: 1000},
		{tag: 0x04, perm: 0x5, id: 0xffffffff},
		{tag: 0x10, perm: 0x4, id: 0xffffffff},
		{tag: 0x20, perm: 0x5, id: 0xffffffff},
	}

	permsStubACL(t, permsACL(entries...), nil)
	_, err := openAndCheck(path, rule)
	want := permsACLText(path, "user", "tester", "testers", "0600")
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	emptyMask := make([]permsACLEntry, len(entries))
	copy(emptyMask, entries)
	emptyMask[3].perm = 0
	permsStubACL(t, permsACL(emptyMask...), nil)
	f, err := openAndCheck(path, rule)
	if err != nil {
		t.Fatalf("an empty mask was refused: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}

	permsStubACL(t, nil, unix.ENODATA)
	if _, err := openAndCheck(path, rule); err != nil {
		t.Fatalf("a missing attribute was refused: %v", err)
	}

	permsStubACL(t, nil, errors.New("boom"))
	_, err = openAndCheck(path, rule)
	want = fmt.Sprintf("cannot read the access control list of %s: boom", path)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}

// TestCheckFileACLOwnerOnly checks that the owner-only rule skips the access
// control list the full rule refuses.
func TestCheckFileACLOwnerOnly(t *testing.T) {
	dir := t.TempDir()
	path := permsFile(t, dir, "file", 0o600)
	grants := permsACL(
		permsACLEntry{tag: 0x01, perm: 0x7, id: 0xffffffff},
		permsACLEntry{tag: 0x02, perm: 0x4, id: 1000},
		permsACLEntry{tag: 0x04, perm: 0x5, id: 0xffffffff},
		permsACLEntry{tag: 0x10, perm: 0x4, id: 0xffffffff},
		permsACLEntry{tag: 0x20, perm: 0x5, id: 0xffffffff},
	)
	permsStubACL(t, grants, nil)

	ownerOnly := permsUserRule()
	ownerOnly.OwnerOnly = true
	f, err := openAndCheck(path, ownerOnly)
	if err != nil {
		t.Fatalf("the owner-only rule refused a file with an access control list: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}

	if _, err := openAndCheck(path, permsUserRule()); err == nil {
		t.Fatal("the full rule accepted a file with an access control list")
	}
}

// TestCheckFileACLNoMask checks that a named entry without a mask is judged
// against the full permission set.
func TestCheckFileACLNoMask(t *testing.T) {
	dir := t.TempDir()
	path := permsFile(t, dir, "file", 0o600)
	permsStubACL(t, permsACL(
		permsACLEntry{tag: 0x01, perm: 0x7, id: 0xffffffff},
		permsACLEntry{tag: 0x02, perm: 0x4, id: 1000},
		permsACLEntry{tag: 0x04, perm: 0x5, id: 0xffffffff},
		permsACLEntry{tag: 0x20, perm: 0x5, id: 0xffffffff},
	), nil)
	_, err := openAndCheck(path, permsUserRule())
	want := permsACLText(path, "user", "tester", "testers", "0600")
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}

// TestCheckFileACLNoGroupText checks the access control list text when the
// rule leaves the group open.
func TestCheckFileACLNoGroupText(t *testing.T) {
	dir := t.TempDir()
	path := permsFile(t, dir, "file", 0o600)
	permsStubACL(t, permsACL(
		permsACLEntry{tag: 0x01, perm: 0x7, id: 0xffffffff},
		permsACLEntry{tag: 0x02, perm: 0x4, id: 1000},
		permsACLEntry{tag: 0x04, perm: 0x5, id: 0xffffffff},
		permsACLEntry{tag: 0x10, perm: 0x4, id: 0xffffffff},
		permsACLEntry{tag: 0x20, perm: 0x5, id: 0xffffffff},
	), nil)
	_, err := openAndCheck(path, permsUserRuleNoGroup())
	want := permsACLText(path, "user", "tester", fmt.Sprintf("%d", os.Getgid()), "0600")
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}

// TestCheckFileACLMalformed checks the error of a malformed attribute.
func TestCheckFileACLMalformed(t *testing.T) {
	dir := t.TempDir()
	path := permsFile(t, dir, "file", 0o600)
	permsStubACL(t, []byte{0x01}, nil)
	_, err := openAndCheck(path, permsUserRule())
	want := fmt.Sprintf("cannot read the access control list of %s: the attribute is malformed", path)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}
