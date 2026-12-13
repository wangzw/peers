//go:build linux

package transfer

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"golang.org/x/sys/unix"
)

// aclEntry is one POSIX access control list entry.
type aclEntry struct {
	tag  uint16
	perm uint16
	id   uint32
}

// buildACL builds a POSIX access control list attribute: version 2, the
// object entries, a mask of the given permissions, other, and the named
// entries, in the tag order the kernel requires.
func buildACL(mask uint16, named ...aclEntry) []byte {
	entries := append([]aclEntry{
		{tag: aclTagUserObj, perm: 0o6, id: 0xffffffff},
		{tag: aclTagGroupObj, perm: 0o4, id: 0xffffffff},
		{tag: aclTagMask, perm: mask, id: 0xffffffff},
		{tag: aclTagOther, perm: 0o4, id: 0xffffffff},
	}, named...)
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].tag != entries[j].tag {
			return entries[i].tag < entries[j].tag
		}
		return entries[i].id < entries[j].id
	})
	data := make([]byte, 4+8*len(entries))
	binary.LittleEndian.PutUint32(data[:4], 2)
	for i, e := range entries {
		off := 4 + 8*i
		binary.LittleEndian.PutUint16(data[off:off+2], e.tag)
		binary.LittleEndian.PutUint16(data[off+2:off+4], e.perm)
		binary.LittleEndian.PutUint32(data[off+4:off+8], e.id)
	}
	return data
}

// TestACLNamedWrite checks every named-entry judgment, including an entry
// whose mask grants nothing.
func TestACLNamedWrite(t *testing.T) {
	cases := []struct {
		name  string
		mask  uint16
		named []aclEntry
		want  bool
	}{
		{"named user write under an empty mask", 0, []aclEntry{{tag: aclTagUser, perm: 0o6, id: 12345}}, true},
		{"named user write under a full mask", 0o7, []aclEntry{{tag: aclTagUser, perm: 0o6, id: 12345}}, true},
		{"named group write under an empty mask", 0, []aclEntry{{tag: aclTagGroup, perm: 0o2, id: 12345}}, true},
		{"named user read only", 0o7, []aclEntry{{tag: aclTagUser, perm: 0o4, id: 12345}}, false},
		{"no named entry", 0o7, nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := aclNamedWrite(buildACL(c.mask, c.named...))
			if err != nil {
				t.Fatalf("aclNamedWrite: %v", err)
			}
			if got != c.want {
				t.Fatalf("aclNamedWrite = %v, want %v", got, c.want)
			}
		})
	}
	if _, err := aclNamedWrite([]byte{1, 2}); err == nil {
		t.Fatal("a malformed attribute was accepted")
	}
}

// TestReceiveDirACLAttribute checks a real access control list with a named
// user entry whose mask grants nothing.
func TestReceiveDirACLAttribute(t *testing.T) {
	work := t.TempDir()
	path := filepath.Join(work, ".peers-received")
	mustMkdir(t, path, 0o700)
	attr := buildACL(0, aclEntry{tag: aclTagUser, perm: 0o6, id: 12345})
	if err := unix.Setxattr(path, aclAttribute, attr, 0); err != nil {
		if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EPERM) {
			// setfacl fails on this volume the same way: it does not accept
			// an access control list with a named entry.
			t.Skipf("the file system refuses access control lists: %v", err)
		}
		t.Fatalf("setxattr: %v", err)
	}
	grants, err := aclGrantsOtherWritePath(path)
	if err != nil {
		t.Fatalf("aclGrantsOtherWritePath: %v", err)
	}
	if !grants {
		t.Fatal("the named user's write permission was not seen")
	}
	_, err = OpenReceiveDir(Policy{}, work, true, nil)
	if got := dirCause(t, err); got != "its ACL lets another account write to it" {
		t.Fatalf("cause = %q, want the ACL refusal", got)
	}
}

// aclGrantsOtherWritePath applies aclGrantsOtherWrite to the directory at
// path.
func aclGrantsOtherWritePath(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	return aclGrantsOtherWrite(f, uint32(os.Geteuid()))
}

// TestReceiveDirNoACL checks that a directory without an access control list
// passes the ACL check.
func TestReceiveDirNoACL(t *testing.T) {
	work := t.TempDir()
	path := filepath.Join(work, ".peers-received")
	mustMkdir(t, path, 0o700)
	grants, err := aclGrantsOtherWritePath(path)
	if err != nil {
		t.Fatalf("aclGrantsOtherWritePath: %v", err)
	}
	if grants {
		t.Fatal("a directory without an access control list reported a grant")
	}
}

// TestACLUnreadable checks that a failed ACL read is an error.
func TestACLUnreadable(t *testing.T) {
	f, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := aclGrantsOtherWrite(f, uint32(os.Geteuid())); err == nil {
		t.Fatal("a closed descriptor read no error")
	}
}

// TestNoWriteCaseSensitive checks that a component entry does not match a
// differently cased component on Linux.
func TestNoWriteCaseSensitive(t *testing.T) {
	work := filepath.Join(t.TempDir(), ".GIT", "w")
	if err := os.MkdirAll(work, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	d, err := OpenReceiveDir(Policy{NoWriteDirs: []string{".git"}}, work, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir = %v, want no match on a case-sensitive volume", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
