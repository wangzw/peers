//go:build darwin

package relay

import (
	"errors"
	"fmt"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// permsStubSecurityACL replaces the security attribute reader for a test.
func permsStubSecurityACL(t *testing.T, size int, err error) {
	t.Helper()
	old := readSecurityACL
	readSecurityACL = func(f *os.File) (int, error) { return size, err }
	t.Cleanup(func() { readSecurityACL = old })
}

// TestCheckFileSecurityACL checks that any security attribute fails, that none
// passes and that a read error gives its text.
func TestCheckFileSecurityACL(t *testing.T) {
	dir := t.TempDir()
	rule := permsUserRule()
	path := permsFile(t, dir, "file", 0o600)

	permsStubSecurityACL(t, 24, nil)
	_, err := openAndCheck(path, rule)
	want := fmt.Sprintf("%s has an access control list that grants more than its mode; the user-level relay needs owner tester, group testers and mode 0600 and no access control list: run chmod -N %s", path, path)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}

	permsStubSecurityACL(t, 0, nil)
	f, err := openAndCheck(path, rule)
	if err != nil {
		t.Fatalf("a file without a security attribute was refused: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}

	permsStubSecurityACL(t, 0, unix.ENOATTR)
	if _, err := openAndCheck(path, rule); err != nil {
		t.Fatalf("a missing attribute was refused: %v", err)
	}

	permsStubSecurityACL(t, 0, errors.New("boom"))
	_, err = openAndCheck(path, rule)
	want = fmt.Sprintf("cannot read the access control list of %s: boom", path)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}

// TestCheckFileSecurityACLWith checks the macOS rule without running as root:
// a non-root read the system refuses passes, a root read refused with EPERM is
// an error, and a non-zero attribute fails at either level.
func TestCheckFileSecurityACLWith(t *testing.T) {
	dir := t.TempDir()
	path := permsFile(t, dir, "file", 0o600)
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	rule := permsUserRule()

	refused := func(err error) func(*os.File) (int, error) {
		return func(*os.File) (int, error) { return 0, err }
	}
	if err := checkFileACLWith(f, rule, refused(unix.EPERM), 1000); err != nil {
		t.Fatalf("a non-root EPERM failed the check: %v", err)
	}
	if err := checkFileACLWith(f, rule, refused(unix.EACCES), 1000); err != nil {
		t.Fatalf("a non-root EACCES failed the check: %v", err)
	}
	want := fmt.Sprintf("cannot read the access control list of %s: operation not permitted", path)
	if err := checkFileACLWith(f, rule, refused(unix.EPERM), 0); err == nil || err.Error() != want {
		t.Fatalf("a root EPERM gave %v, want %q", err, want)
	}
	present := func(*os.File) (int, error) { return 24, nil }
	aclWant := fmt.Sprintf("%s has an access control list that grants more than its mode; the user-level relay needs owner tester, group testers and mode 0600 and no access control list: run chmod -N %s", path, path)
	for _, euid := range []int{1000, 0} {
		if err := checkFileACLWith(f, rule, present, euid); err == nil || err.Error() != aclWant {
			t.Fatalf("a non-zero attribute at euid %d gave %v, want %q", euid, err, aclWant)
		}
	}
}
