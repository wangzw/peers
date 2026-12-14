//go:build darwin

package transfer

import (
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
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
	home := filepath.Join(parent, "home")
	homeWork := filepath.Join(home, ".SSH", "w")
	if err := os.MkdirAll(homeWork, 0o700); err != nil {
		t.Fatalf("mkdir home: %v", err)
	}
	t.Setenv("HOME", home)
	_, err = OpenReceiveDir(Policy{NoWriteDirs: []string{"~/.ssh"}}, homeWork, true, nil)
	if got := dirCause(t, err); got != noWriteCause("~/.ssh") {
		t.Fatalf("cause = %q, want %q", got, noWriteCause("~/.ssh"))
	}
}
