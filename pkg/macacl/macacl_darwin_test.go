//go:build darwin

package macacl

import (
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"syscall"
	"testing"
)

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

// TestOthersMayWriteRealACL checks the reader against the ACLs /bin/chmod
// writes, refused and accepted.
func TestOthersMayWriteRealACL(t *testing.T) {
	refusing := WriteData | Delete | AppendData | DeleteChild | WriteSecurity | TakeOwnership | GenericAll | GenericWrite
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
			f := openTempFile(t)
			chmodACL(t, spec, f.Name())
			grants, err := OthersMayWrite(f, uint32(os.Geteuid()), refusing)
			if err != nil {
				t.Fatalf("OthersMayWrite: %v", err)
			}
			if !grants {
				t.Fatalf("an ACL %q did not refuse", spec)
			}
		})
	}
	allowed := []string{
		"everyone deny add_file",
		accountName(t) + " allow add_file",
	}
	for _, spec := range allowed {
		t.Run(spec, func(t *testing.T) {
			f := openTempFile(t)
			chmodACL(t, spec, f.Name())
			grants, err := OthersMayWrite(f, uint32(os.Geteuid()), refusing)
			if err != nil {
				t.Fatalf("OthersMayWrite: %v", err)
			}
			if grants {
				t.Fatalf("an ACL %q refused", spec)
			}
		})
	}
	t.Run("no acl", func(t *testing.T) {
		f := openTempFile(t)
		grants, err := OthersMayWrite(f, uint32(os.Geteuid()), refusing)
		if err != nil {
			t.Fatalf("OthersMayWrite: %v", err)
		}
		if grants {
			t.Fatal("a file without an ACL refused")
		}
	})
}

// openTempFile creates and opens an empty regular file.
func openTempFile(t *testing.T) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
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

// TestAccountUUIDReturnError checks that a non-zero return from
// mbr_uid_to_uuid, which is the error number itself, becomes the system's
// error. The purego-registered function is injected with one returning EIO.
func TestAccountUUIDReturnError(t *testing.T) {
	// Initialize the real function first, so the once-guard does not overwrite
	// the injected one.
	if _, err := accountUUID(uint32(os.Geteuid())); err != nil {
		t.Fatalf("accountUUID: %v", err)
	}
	old := accountUUIDFn
	accountUUIDFn = func(uint32, *byte) int32 { return int32(syscall.EIO) }
	t.Cleanup(func() { accountUUIDFn = old })
	_, err := accountUUID(uint32(os.Geteuid()))
	if err == nil || err.Error() != "input/output error" {
		t.Fatalf("accountUUID error = %v, want the system error", err)
	}
}

// TestErrnoFromReturn checks that mbr_uid_to_uuid's non-zero return, which is
// the error number itself, becomes the system's error text.
func TestErrnoFromReturn(t *testing.T) {
	if got := errnoFromReturn(int32(syscall.EIO)).Error(); got != "input/output error" {
		t.Fatalf("errnoFromReturn(EIO) = %q, want %q", got, "input/output error")
	}
}

// TestOthersMayWriteMappingFailure checks that a file whose owner UUID cannot
// be mapped refuses with the system error, never accepted. The failure is
// injected through ownerUUIDOf; an unused uid is not a failure, because
// mbr_uid_to_uuid synthesizes a UUID of the form ffffeeee-...+uid for a uid
// with no record.
func TestOthersMayWriteMappingFailure(t *testing.T) {
	old := ownerUUIDOf
	ownerUUIDOf = func(uint32) ([16]byte, error) { return [16]byte{}, syscall.EIO }
	t.Cleanup(func() { ownerUUIDOf = old })
	f := openTempFile(t)
	chmodACL(t, "everyone allow add_file", f.Name())
	_, err := OthersMayWrite(f, uint32(os.Geteuid()), WriteData)
	if err == nil || err.Error() != "input/output error" {
		t.Fatalf("OthersMayWrite error = %v, want the system error", err)
	}
}
