//go:build darwin

package transfer

import (
	"encoding/binary"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"testing"
)

// testACE is one kauth_ace for the parser's tests.
type testACE struct {
	principal [16]byte
	flags     uint32
	rights    uint32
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
		binary.LittleEndian.PutUint32(data[off+20:off+24], ace.rights)
	}
	return data
}

// TestFilesecAllowsOtherWrite checks the parsed ACL judgments, including deny
// entries and a malformed filesec.
func TestFilesecAllowsOtherWrite(t *testing.T) {
	var owner, other [16]byte
	owner[0] = 1
	other[0] = 2
	cases := []struct {
		name string
		sec  []byte
		want bool
		err  bool
	}{
		{"no acl", testFilesec(owner, fileSecNoACL), false, false},
		{"empty", nil, false, false},
		{"owner write", testFilesec(owner, 1, testACE{principal: owner, flags: kauthACEPermit, rights: kauthVnodeWriteData}), false, false},
		{"other write", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: kauthVnodeWriteData}), true, false},
		{"other append", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: kauthVnodeAppendData}), true, false},
		{"other delete child", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: kauthVnodeDeleteChild}), true, false},
		{"other chown", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: kauthVnodeTakeOwnership}), true, false},
		{"other generic all", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: kauthGenericAll}), true, false},
		{"other generic write", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: kauthGenericWrite}), true, false},
		{"other read only", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: 1 << 1}), false, false},
		{"other deny write", testFilesec(owner, 1, testACE{principal: other, flags: 2, rights: kauthVnodeWriteData}), false, false},
		{"other audit write", testFilesec(owner, 1, testACE{principal: other, flags: 3, rights: kauthVnodeWriteData}), false, false},
		{"bad magic", append([]byte{0, 0, 0, 0}, make([]byte, fileSecHeader-4)...), false, true},
		{"truncated", testFilesec(owner, 1)[:fileSecHeader], false, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := filesecAllowsOtherWrite(c.sec, owner[:])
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

// TestDirACLFromAttr checks the attribute buffer walk and its malformed
// padding.
func TestDirACLFromAttr(t *testing.T) {
	owner := make([]byte, 16)
	owner[0] = 7
	sec := testFilesec([16]byte{7}, fileSecNoACL)
	buf := make([]byte, 4+20+8+16+len(sec))
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(buf)))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(0x400000|0x800000))
	// The extended-security reference is at 24, the owner's GUID at 32, and the
	// payload after both.
	binary.LittleEndian.PutUint32(buf[24:28], 8+16)
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(sec)))
	copy(buf[32:48], owner)
	copy(buf[48:], sec)
	gotOwner, gotSec, present, err := dirACLFromAttr(buf)
	if err != nil {
		t.Fatalf("dirACLFromAttr: %v", err)
	}
	if !present {
		t.Fatal("the extended security attribute was not seen")
	}
	if string(gotOwner) != string(owner) {
		t.Fatalf("owner = %x, want %x", gotOwner, owner)
	}
	if string(gotSec) != string(sec) {
		t.Fatal("the filesec payload did not match")
	}
	if _, _, present, err := dirACLFromAttr(buf[:3]); err == nil || present {
		t.Fatal("a truncated buffer was accepted")
	}
}

// chmodACL adds an access control list entry to path.
func chmodACL(t *testing.T, spec, path string) {
	t.Helper()
	if out, err := exec.Command("/bin/chmod", "+a", spec, path).CombinedOutput(); err != nil {
		t.Fatalf("chmod +a %q: %v: %s", spec, err, out)
	}
}

// accountName returns the test account's login name.
func accountName(t *testing.T) string {
	t.Helper()
	if u, err := user.Current(); err == nil && u.Username != "" {
		return u.Username
	}
	out, err := exec.Command("/usr/bin/id", "-un").Output()
	if err != nil {
		t.Fatalf("cannot name the test account: %v", err)
	}
	return string(out[:len(out)-1])
}

// TestReceiveDirACLAttribute checks the real ACLs the ruling names, refused
// and accepted.
func TestReceiveDirACLAttribute(t *testing.T) {
	refused := []string{
		"everyone allow add_file",
		"everyone allow add_subdirectory",
		"everyone allow delete_child",
		"everyone allow writesecurity",
		"everyone allow write,file_inherit,only_inherit",
	}
	for _, spec := range refused {
		t.Run(spec, func(t *testing.T) {
			work := t.TempDir()
			path := filepath.Join(work, ".peers-received")
			mustMkdir(t, path, 0o700)
			chmodACL(t, spec, path)
			_, err := OpenReceiveDir(Policy{}, work, true, nil)
			if got := dirCause(t, err); got != "its ACL lets another account write to it" {
				t.Fatalf("cause = %q, want the ACL refusal", got)
			}
		})
	}
	allowed := []string{
		"everyone deny add_file",
		accountName(t) + " allow add_file",
	}
	for _, spec := range allowed {
		t.Run(spec, func(t *testing.T) {
			work := t.TempDir()
			path := filepath.Join(work, ".peers-received")
			mustMkdir(t, path, 0o700)
			chmodACL(t, spec, path)
			d, err := OpenReceiveDir(Policy{}, work, true, nil)
			if err != nil {
				t.Fatalf("OpenReceiveDir: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	}
}

// TestReceiveDirNoACL checks that a directory without an access control list
// is accepted.
func TestReceiveDirNoACL(t *testing.T) {
	d, err := OpenReceiveDir(Policy{}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestDarwinDirChecks checks the descriptor path, the file-system type and
// the availability read on macOS.
func TestDarwinDirChecks(t *testing.T) {
	work := t.TempDir()
	f, err := os.Open(work)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()
	path, err := dirCanonicalPath(f)
	if err != nil || path == "" {
		t.Fatalf("dirCanonicalPath = %q, %v", path, err)
	}
	if _, err := dirFSName(f); err != nil {
		t.Fatalf("dirFSName: %v", err)
	}
	if _, err := dirAvailableBytes(f); err != nil {
		t.Fatalf("dirAvailableBytes: %v", err)
	}
	if grants, err := aclGrantsOtherWrite(f); err != nil || grants {
		t.Fatalf("aclGrantsOtherWrite = %v, %v; want false, nil", grants, err)
	}
}

// TestNoWriteCaseFolded checks that a component entry matches a differently
// cased component on a case-insensitive volume.
func TestNoWriteCaseFolded(t *testing.T) {
	parent := t.TempDir()
	f, err := os.Open(parent)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()
	if !volumeCaseInsensitive(int(f.Fd())) {
		t.Skip("the volume is case-sensitive")
	}
	work := filepath.Join(parent, ".GIT", "w")
	if err := os.MkdirAll(work, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	_, err = OpenReceiveDir(Policy{NoWriteDirs: []string{".git"}}, work, true, nil)
	if got := dirCause(t, err); got != noWriteCause(".git") {
		t.Fatalf("cause = %q, want %q", got, noWriteCause(".git"))
	}
}
