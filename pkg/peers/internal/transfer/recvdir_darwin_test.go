//go:build darwin

package transfer

import (
	"encoding/binary"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"syscall"
	"testing"
)

// testACE is one kauth_ace for the parser's tests.
type testACE struct {
	principal [16]byte
	flags     uint32
	rights    uint32
}

// KAUTH_WKG_EVERYBODY and KAUTH_WKG_GROUP of <sys/kauth.h>: the well-known
// principals that name accounts other than the owner.
var (
	kauthWellKnownEverybody = [16]byte{0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0x00, 0x00, 0x00, 0x0c}
	kauthWellKnownGroup     = [16]byte{0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0x00, 0x00, 0x00, 0x10}
)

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
	// The owner's account UUID is the value mbr_uid_to_uuid returns; the macOS
	// builder observed 6e07be5c360945f18c494b275c420f5b for uid 501.
	owner := [16]byte{0x6e, 0x07, 0xbe, 0x5c, 0x36, 0x09, 0x45, 0xf1, 0x8c, 0x49, 0x4b, 0x27, 0x5c, 0x42, 0x0f, 0x5b}
	other := [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xf0, 0x01}
	cases := []struct {
		name string
		sec  []byte
		want bool
		err  bool
	}{
		{"no acl", testFilesec(owner, fileSecNoACL), false, false},
		{"empty", nil, false, false},
		{"owner uuid write", testFilesec(owner, 1, testACE{principal: owner, flags: kauthACEPermit, rights: kauthVnodeWriteData}), false, false},
		{"well-known owner write", testFilesec(owner, 1, testACE{principal: kauthWellKnownOwner, flags: kauthACEPermit, rights: kauthVnodeWriteData}), false, false},
		{"well-known everybody write", testFilesec(owner, 1, testACE{principal: kauthWellKnownEverybody, flags: kauthACEPermit, rights: kauthVnodeWriteData}), true, false},
		{"well-known group write", testFilesec(owner, 1, testACE{principal: kauthWellKnownGroup, flags: kauthACEPermit, rights: kauthVnodeWriteData}), true, false},
		{"well-known nobody write", testFilesec(owner, 1, testACE{principal: kauthWellKnownNobody, flags: kauthACEPermit, rights: kauthVnodeWriteData}), false, false},
		{"another account write", testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: kauthVnodeWriteData}), true, false},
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
	// A well-known owner entry is the owner's even without a mapped UUID, and
	// an all-zero owner never matches another account's entry.
	ownerEntry := testFilesec(owner, 1, testACE{principal: kauthWellKnownOwner, flags: kauthACEPermit, rights: kauthVnodeWriteData})
	if grants, err := filesecAllowsOtherWrite(ownerEntry, nil); err != nil || grants {
		t.Fatalf("a well-known owner entry with no owner UUID = %v, %v; want false, nil", grants, err)
	}
	otherEntry := testFilesec(owner, 1, testACE{principal: other, flags: kauthACEPermit, rights: kauthVnodeWriteData})
	if grants, err := filesecAllowsOtherWrite(otherEntry, make([]byte, 16)); err != nil || !grants {
		t.Fatalf("another account's entry under a null owner UUID = %v, %v; want true, nil", grants, err)
	}
}

// TestDirACLFromAttr checks the attribute buffer walk and its malformed
// padding.
func TestDirACLFromAttr(t *testing.T) {
	sec := testFilesec([16]byte{7}, fileSecNoACL)
	buf := make([]byte, 4+20+8+len(sec))
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(buf)))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(0x400000))
	// The extended-security reference is at 24 and its payload follows it.
	binary.LittleEndian.PutUint32(buf[24:28], 8)
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(sec)))
	copy(buf[32:], sec)
	gotSec, present, err := dirACLFromAttr(buf)
	if err != nil {
		t.Fatalf("dirACLFromAttr: %v", err)
	}
	if !present {
		t.Fatal("the extended security attribute was not seen")
	}
	if string(gotSec) != string(sec) {
		t.Fatal("the filesec payload did not match")
	}
	if _, present, err := dirACLFromAttr(buf[:3]); err == nil || present {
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
		"staff allow add_file",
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

// TestAccountUUID checks the cgo-free libSystem call that maps a uid to the
// account UUID.
func TestAccountUUID(t *testing.T) {
	uu, err := accountUUID(uint32(os.Geteuid()))
	if err != nil {
		t.Fatalf("accountUUID: %v", err)
	}
	if uu == ([16]byte{}) {
		t.Fatal("accountUUID returned the null UUID")
	}
}

// TestErrnoFromReturn checks that mbr_uid_to_uuid's non-zero return, which is
// the error number itself, becomes the system's error text.
func TestErrnoFromReturn(t *testing.T) {
	if got := errnoFromReturn(int32(syscall.EIO)).Error(); got != "input/output error" {
		t.Fatalf("errnoFromReturn(EIO) = %q, want %q", got, "input/output error")
	}
}

// TestAccountUUIDUsesReturnValue checks that a non-zero return from
// mbr_uid_to_uuid becomes the error even though the call sets no errno. The
// return is injected after the symbol is registered, so an implementation that
// read errno instead would report whatever errno held.
func TestAccountUUIDUsesReturnValue(t *testing.T) {
	if _, err := accountUUID(uint32(os.Geteuid())); err != nil {
		t.Fatalf("accountUUID: %v", err)
	}
	old := accountUUIDFn
	accountUUIDFn = func(uint32, *byte) int32 { return int32(syscall.EIO) }
	t.Cleanup(func() { accountUUIDFn = old })
	_, err := accountUUID(uint32(os.Geteuid()))
	if err == nil {
		t.Fatal("a nonzero return was accepted")
	}
	if got := err.Error(); got != "input/output error" {
		t.Fatalf("error = %q, want the return value's errno text", got)
	}
}

// TestReceiveDirACLUUIDFailureRefuses checks that a directory whose owner UUID
// cannot be mapped is refused with the system error, never accepted. The
// failure is injected through ownerUUIDOf; an unused uid is not a failure,
// because mbr_uid_to_uuid synthesizes a UUID of the form ffffeeee-...+uid for
// a uid with no record.
func TestReceiveDirACLUUIDFailureRefuses(t *testing.T) {
	old := ownerUUIDOf
	ownerUUIDOf = func(uint32) ([16]byte, error) { return [16]byte{}, syscall.EIO }
	t.Cleanup(func() { ownerUUIDOf = old })
	work := t.TempDir()
	path := filepath.Join(work, ".peers-received")
	mustMkdir(t, path, 0o700)
	chmodACL(t, "everyone allow add_file", path)
	_, err := OpenReceiveDir(Policy{}, work, true, nil)
	if got := dirCause(t, err); got != "input/output error" {
		t.Fatalf("cause = %q, want the system error", got)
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
	if grants, err := aclGrantsOtherWrite(f, uint32(os.Geteuid())); err != nil || grants {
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
