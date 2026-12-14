//go:build darwin

package config

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/wangzw/peers/pkg/macacl"
)

// fakeFileInfo states the file information configFileRootOnlyWritableWith reads
// so a test can name the owner and mode without touching a real file.
type fakeFileInfo struct {
	fs.FileInfo
	mode fs.FileMode
	uid  uint32
}

func (f fakeFileInfo) Mode() fs.FileMode { return f.mode }
func (f fakeFileInfo) Sys() any          { return &syscall.Stat_t{Uid: f.uid} }

// lstatOf returns an lstat function that reports info for every path.
func lstatOf(info fs.FileInfo) func(string) (fs.FileInfo, error) {
	return func(string) (fs.FileInfo, error) { return info, nil }
}

// aclOf returns an access-control-list reader that reports grants and err for
// every path.
func aclOf(grants bool, err error) func(string, uint32) (bool, error) {
	return func(string, uint32) (bool, error) { return grants, err }
}

// TestConfigFileRootOnlyWritableDarwin checks the root-only rule through
// injected file-information and access-control-list readers, so the ordinary
// account runs it without a root-owned file.
func TestConfigFileRootOnlyWritableDarwin(t *testing.T) {
	t.Run("a missing file is safe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml", func(string) (fs.FileInfo, error) {
			return nil, os.ErrNotExist
		}, aclOf(false, nil))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if !ok {
			t.Error("a missing file is unsafe, want safe")
		}

		// The missing file needs no privilege to check for real either.
		ok, err = configFileRootOnlyWritable(filepath.Join(t.TempDir(), "absent.yaml"))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritable: %v", err)
		}
		if !ok {
			t.Error("a missing file is unsafe, want safe")
		}
	})

	t.Run("a symlink is unsafe", func(t *testing.T) {
		// A root-owned 0600 symlink: without the symlink branch it would pass
		// the owner and mode check, so only that branch makes it unsafe.
		ok, err := configFileRootOnlyWritableWith("config.yaml", lstatOf(fakeFileInfo{mode: os.ModeSymlink | 0o600, uid: 0}), aclOf(false, nil))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if ok {
			t.Error("a symlink is safe, want unsafe")
		}

		// A real symlink needs no privilege to create or inspect either.
		dir := t.TempDir()
		target := filepath.Join(dir, "target.yaml")
		if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, "config.yaml")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		ok, err = configFileRootOnlyWritable(link)
		if err != nil {
			t.Fatalf("configFileRootOnlyWritable: %v", err)
		}
		if ok {
			t.Error("a symlink is safe, want unsafe")
		}
	})

	t.Run("a file another account owns is unsafe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 12345}), aclOf(false, nil))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if ok {
			t.Error("a file owned by another account is safe, want unsafe")
		}
	})

	t.Run("a root-owned file without an ACL is safe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 0}), aclOf(false, nil))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if !ok {
			t.Error("a root-only file is unsafe, want safe")
		}
	})

	t.Run("a root-owned 0640 file is safe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o640, uid: 0}), aclOf(false, nil))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if !ok {
			t.Error("a root-owned 0640 file is unsafe, want safe")
		}
	})

	t.Run("a root-owned file with a write ACL is unsafe", func(t *testing.T) {
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 0}), aclOf(true, nil))
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if ok {
			t.Error("a root-owned file with a write ACL is safe, want unsafe")
		}
	})

	t.Run("the ACL reader receives the file's owner uid", func(t *testing.T) {
		// The root-only rule requires the owner to be root, so st.Uid is 0
		// here; the call flag proves the reader ran with that value rather than
		// with one derived inside the check.
		const ownerUID = 0
		called := false
		acl := func(_ string, uid uint32) (bool, error) {
			called = true
			if uid != ownerUID {
				t.Errorf("owner uid = %d, want %d", uid, ownerUID)
			}
			return false, nil
		}
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: ownerUID}), acl)
		if err != nil {
			t.Fatalf("configFileRootOnlyWritableWith: %v", err)
		}
		if !ok {
			t.Error("a root-only file is unsafe, want safe")
		}
		if !called {
			t.Fatal("the ACL reader was not called")
		}
	})

	t.Run("another access control list read error is returned", func(t *testing.T) {
		readErr := errors.New("read the security ACL")
		ok, err := configFileRootOnlyWritableWith("config.yaml",
			lstatOf(fakeFileInfo{mode: 0o600, uid: 0}), aclOf(false, readErr))
		if !errors.Is(err, readErr) {
			t.Errorf("error = %v, want %v", err, readErr)
		}
		if ok {
			t.Error("a file whose ACL could not be read is safe, want unsafe")
		}
	})
}

// configTempFile writes a regular mode 0600 file and returns its path.
func configTempFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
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

// TestConfigFileACLRefusesOtherWrite checks the real ACLs /bin/chmod writes
// against the configuration file's refusing rights: an entry of another
// principal that grants write refuses the file, and the owner's own entry, a
// deny entry and no ACL are accepted.
func TestConfigFileACLRefusesOtherWrite(t *testing.T) {
	owner := uint32(os.Geteuid())
	refused := []string{
		"everyone allow write",
		"everyone allow append",
		"everyone allow writeattr",
		"everyone allow writeextattr",
		"everyone allow writesecurity",
		"everyone allow chown",
		"everyone allow delete",
		"staff allow write",
	}
	for _, spec := range refused {
		t.Run(spec, func(t *testing.T) {
			path := configTempFile(t)
			chmodACL(t, spec, path)
			grants, err := aclGrantsOtherWrite(path, owner)
			if err != nil {
				t.Fatalf("aclGrantsOtherWrite: %v", err)
			}
			if !grants {
				t.Fatalf("an ACL %q did not refuse", spec)
			}
		})
	}
	allowed := []string{
		"everyone deny write",
		"everyone allow read",
		accountName(t) + " allow write",
		"",
	}
	for _, spec := range allowed {
		t.Run("allowed "+spec, func(t *testing.T) {
			path := configTempFile(t)
			if spec != "" {
				chmodACL(t, spec, path)
			}
			grants, err := aclGrantsOtherWrite(path, owner)
			if err != nil {
				t.Fatalf("aclGrantsOtherWrite: %v", err)
			}
			if grants {
				t.Fatalf("an ACL %q refused", spec)
			}
		})
	}
}

// TestACLGrantsOtherWritePassesOwner checks that the ACL reader receives the
// file's owner uid and the configuration file's refusing set. The uid differs
// from the running account's, so a reader given a derived uid fails the check.
func TestACLGrantsOtherWritePassesOwner(t *testing.T) {
	path := configTempFile(t)
	old := macaclOthersMayWrite
	t.Cleanup(func() { macaclOthersMayWrite = old })
	var gotUID uint32
	var gotRights macacl.Rights
	macaclOthersMayWrite = func(_ *os.File, uid uint32, rights macacl.Rights) (bool, error) {
		gotUID, gotRights = uid, rights
		return false, nil
	}
	const ownerUID = 4242
	grants, err := aclGrantsOtherWrite(path, ownerUID)
	if err != nil {
		t.Fatalf("aclGrantsOtherWrite: %v", err)
	}
	if grants {
		t.Fatal("a reader that grants nothing refused the file")
	}
	if gotUID != ownerUID {
		t.Fatalf("owner uid = %d, want %d", gotUID, ownerUID)
	}
	if gotRights != configFileRefusingRights {
		t.Fatalf("refusing rights = %#x, want %#x", gotRights, configFileRefusingRights)
	}
}
