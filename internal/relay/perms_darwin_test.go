//go:build darwin

package relay

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"testing"

	"github.com/wangzw/peers/pkg/macacl"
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

// TestCheckFileACLRefusesOtherWrite checks the real ACLs /bin/chmod writes: an
// entry of another principal that grants write refuses the file, and the
// owner's own entry, a deny entry and no ACL are accepted.
func TestCheckFileACLRefusesOtherWrite(t *testing.T) {
	rule := permsUserRule()
	refused := []string{
		"everyone allow write",
		"everyone allow read",
		"staff allow write",
	}
	for _, spec := range refused {
		t.Run(spec, func(t *testing.T) {
			path := permsFile(t, t.TempDir(), "file", 0o600)
			chmodACL(t, spec, path)
			_, err := openAndCheck(path, rule)
			want := fmt.Sprintf("%s has an access control list that grants more than its mode; the user-level relay needs owner tester, group testers and mode 0600 and no access control list: run chmod -N %s", path, path)
			if err == nil || err.Error() != want {
				t.Fatalf("an ACL %q gave %v, want %q", spec, err, want)
			}
		})
	}
	allowed := []string{
		"everyone deny write",
		accountName(t) + " allow write",
		"",
	}
	for _, spec := range allowed {
		t.Run("allowed "+spec, func(t *testing.T) {
			path := permsFile(t, t.TempDir(), "file", 0o600)
			if spec != "" {
				chmodACL(t, spec, path)
			}
			f, err := openAndCheck(path, rule)
			if err != nil {
				t.Fatalf("an ACL %q was refused: %v", spec, err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close %s: %v", path, err)
			}
		})
	}
}

// TestCheckFileACL checks the wiring: the file's owner and the relay's
// refusing rights are passed, a grant refuses with the ACL text, and a read
// failure refuses with the system error.
func TestCheckFileACL(t *testing.T) {
	path := permsFile(t, t.TempDir(), "file", 0o600)
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	rule := permsUserRule()
	// A uid that differs from the running account's tells an owner the check
	// receives from one it derives itself.
	rule.UID = rule.UID + 1

	old := macaclOthersMayWrite
	t.Cleanup(func() { macaclOthersMayWrite = old })
	var gotUID uint32
	var gotRights macacl.Rights
	macaclOthersMayWrite = func(_ *os.File, uid uint32, rights macacl.Rights) (bool, error) {
		gotUID, gotRights = uid, rights
		return false, nil
	}
	if err := checkFileACL(f, rule); err != nil {
		t.Fatalf("a file whose ACL grants nothing was refused: %v", err)
	}
	if gotUID != rule.UID {
		t.Fatalf("owner uid = %d, want %d", gotUID, rule.UID)
	}
	if gotRights != relayRefusingRights {
		t.Fatalf("refusing rights = %#x, want %#x", gotRights, relayRefusingRights)
	}

	macaclOthersMayWrite = func(*os.File, uint32, macacl.Rights) (bool, error) { return true, nil }
	want := fmt.Sprintf("%s has an access control list that grants more than its mode; the user-level relay needs owner tester, group testers and mode 0600 and no access control list: run chmod -N %s", path, path)
	if err := checkFileACL(f, rule); err == nil || err.Error() != want {
		t.Fatalf("a grant gave %v, want %q", err, want)
	}

	macaclOthersMayWrite = func(*os.File, uint32, macacl.Rights) (bool, error) {
		return false, errors.New("boom")
	}
	want = fmt.Sprintf("cannot read the access control list of %s: boom", path)
	if err := checkFileACL(f, rule); err == nil || err.Error() != want {
		t.Fatalf("a read failure gave %v, want %q", err, want)
	}
}
