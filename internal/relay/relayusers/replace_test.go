package relayusers

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"
)

// replaceAddUser is an edit that appends an enabled user with no keys.
func replaceAddUser(name string) func(*File) error {
	return func(f *File) error {
		users := usersNode(f.doc)
		if users.Style == yaml.FlowStyle && len(users.Content) == 0 {
			users.Style = 0
		}
		users.Content = append(users.Content, scalar(name), &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"})
		return nil
	}
}

// statPath returns the stat of path.
func statPath(t *testing.T, path string) unix.Stat_t {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return st
}

// tempFilesOf returns the names in dir that look like the replacement's
// temporary files for path.
func tempFilesOf(t *testing.T, dir, path string) []string {
	t.Helper()
	prefix := "." + filepath.Base(path) + "."
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".tmp") {
			names = append(names, name)
		}
	}
	return names
}

// TestReplaceContentAndInode checks that Replace writes the edited content and
// that the path names a new inode afterwards.
func TestReplaceContentAndInode(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	before := statPath(t, path)
	digest, err := Replace(path, replaceAddUser("alice"))
	if err != nil {
		t.Fatalf("Replace() = %v", err)
	}
	file := mustLoad(t, path)
	if len(file.Users) != 1 || file.Users[0].Name != "alice" {
		t.Fatalf("users = %+v, want just alice", file.Users)
	}
	if digest != file.Digest {
		t.Errorf("digest = %q, want the content's digest %q", digest, file.Digest)
	}
	after := statPath(t, path)
	if before.Ino == after.Ino && before.Dev == after.Dev {
		t.Errorf("inode unchanged: %d/%d", after.Dev, after.Ino)
	}
}

// TestReplaceNothingWrittenWhenIdentical checks that an edit that changes
// nothing leaves the file and its inode alone.
func TestReplaceNothingWrittenWhenIdentical(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	before := statPath(t, path)
	digest, err := Replace(path, func(*File) error { return nil })
	if err != nil {
		t.Fatalf("Replace() = %v", err)
	}
	file := mustLoad(t, path)
	if digest != file.Digest {
		t.Errorf("digest = %q, want %q", digest, file.Digest)
	}
	after := statPath(t, path)
	if before.Ino != after.Ino || before.Dev != after.Dev {
		t.Errorf("inode changed although nothing was written")
	}
}

// TestReplaceKeepsOwnerGroupMode checks that the replacement keeps the
// replaced file's owner, group and mode.
func TestReplaceKeepsOwnerGroupMode(t *testing.T) {
	for _, mode := range []os.FileMode{0o600, 0o640} {
		mode := mode
		t.Run(fmt.Sprintf("%04o", mode), func(t *testing.T) {
			path := writeUsersFile(t, string(Template()))
			if err := os.Chmod(path, mode); err != nil {
				t.Fatalf("chmod: %v", err)
			}
			before := statPath(t, path)
			if _, err := Replace(path, replaceAddUser("alice")); err != nil {
				t.Fatalf("Replace() = %v", err)
			}
			after := statPath(t, path)
			if before.Uid != after.Uid || before.Gid != after.Gid {
				t.Errorf("owner changed: %d:%d -> %d:%d", before.Uid, before.Gid, after.Uid, after.Gid)
			}
			if info, err := os.Stat(path); err != nil {
				t.Fatalf("stat: %v", err)
			} else if info.Mode().Perm() != mode {
				t.Errorf("mode = %04o, want %04o", info.Mode().Perm(), mode)
			}
		})
	}
}

// TestReplaceOwnerFailureSeam checks that a failure to set the owner, group or
// mode leaves the file unchanged and no temporary file behind.
func TestReplaceOwnerFailureSeam(t *testing.T) {
	oldChown, oldChmod := replaceFchown, replaceFchmod
	t.Cleanup(func() { replaceFchown, replaceFchmod = oldChown, oldChmod })

	cases := []struct {
		name string
		arm  func()
	}{
		{"owner", func() {
			replaceFchown = func(int, int, int) error { return errors.New("injected chown failure") }
		}},
		{"mode", func() {
			replaceFchmod = func(int, uint32) error { return errors.New("injected chmod failure") }
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			replaceFchown, replaceFchmod = oldChown, oldChmod
			tc.arm()
			path := writeUsersFile(t, string(Template()))
			before := readBytes(t, path)
			_, err := Replace(path, replaceAddUser("alice"))
			if err == nil {
				t.Fatal("Replace() = nil, want the injected failure")
			}
			if !strings.Contains(err.Error(), "cannot give the new file the owner") {
				t.Errorf("error = %q, want the owner, group and mode text", err)
			}
			if got := readBytes(t, path); string(got) != string(before) {
				t.Errorf("file changed on a failure:\nbefore %q\nafter  %q", before, got)
			}
			if names := tempFilesOf(t, filepath.Dir(path), path); len(names) != 0 {
				t.Errorf("temporary files left behind: %v", names)
			}
		})
	}
}

// TestReplaceSymlinkRefused checks that a symbolic link is refused naming its
// target and that neither the link nor its target changes.
func TestReplaceSymlinkRefused(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "real.yaml")
	if err := os.WriteFile(target, Template(), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	link := filepath.Join(dir, "link.yaml")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	_, err := Replace(link, replaceAddUser("alice"))
	want := "cannot change " + link + ": the file is a symbolic link to " + target +
		"; peers-relay replaces only a regular file"
	if err == nil || err.Error() != want {
		t.Fatalf("Replace(symlink) = %v, want %q", err, want)
	}
	if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Errorf("the link was replaced: info %v, err %v", info, err)
	}
	if got := readBytes(t, target); string(got) != string(Template()) {
		t.Errorf("target changed: %q", got)
	}
}

// TestReplaceRemovesStaleTemps checks that a temporary file older than an hour
// is removed and a newer one kept.
func TestReplaceRemovesStaleTemps(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "relay-users.yaml")
	if err := os.WriteFile(path, Template(), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	stale := filepath.Join(dir, ".relay-users.yaml.aaaaaaaa.tmp")
	fresh := filepath.Join(dir, ".relay-users.yaml.bbbbbbbb.tmp")
	for _, name := range []string{stale, fresh} {
		if err := os.WriteFile(name, []byte("x"), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	if _, err := Replace(path, replaceAddUser("alice")); err != nil {
		t.Fatalf("Replace() = %v", err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the stale temporary file still exists: %v", err)
	}
	if _, err := os.Stat(fresh); err != nil {
		t.Errorf("the fresh temporary file was removed: %v", err)
	}
}

// TestReplaceReopensAfterReplacement checks that a writer whose path was
// replaced after it locked reopens and edits the new file.
func TestReplaceReopensAfterReplacement(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	calls := 0
	replaceAfterLock = func() {
		calls++
		if calls > 1 {
			return
		}
		replacement := filepath.Join(filepath.Dir(path), "replacement.yaml")
		if err := os.WriteFile(replacement, []byte("users:\n  bob: {}\n"), 0o600); err != nil {
			t.Errorf("write replacement: %v", err)
		}
		if err := os.Rename(replacement, path); err != nil {
			t.Errorf("rename replacement: %v", err)
		}
	}
	t.Cleanup(func() { replaceAfterLock = nil })

	if _, err := Replace(path, replaceAddUser("alice")); err != nil {
		t.Fatalf("Replace() = %v", err)
	}
	if calls < 2 {
		t.Errorf("the writer did not reopen (seam calls %d)", calls)
	}
	file := mustLoad(t, path)
	if len(file.Users) != 2 || file.Users[0].Name != "bob" || file.Users[1].Name != "alice" {
		t.Errorf("users = %+v, want bob and alice", file.Users)
	}
}

// TestReplaceGivesUpAfterThreeReopenings checks that a path replaced on every
// open is refused after three reopenings.
func TestReplaceGivesUpAfterThreeReopenings(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	calls := 0
	replaceAfterLock = func() {
		calls++
		replacement := filepath.Join(filepath.Dir(path), fmt.Sprintf("replacement-%d.yaml", calls))
		if err := os.WriteFile(replacement, []byte("users: {}\n"), 0o600); err != nil {
			t.Errorf("write replacement: %v", err)
		}
		if err := os.Rename(replacement, path); err != nil {
			t.Errorf("rename replacement: %v", err)
		}
	}
	t.Cleanup(func() { replaceAfterLock = nil })

	_, err := Replace(path, replaceAddUser("alice"))
	if err == nil || !strings.Contains(err.Error(), "another writer kept replacing it; try again") {
		t.Fatalf("Replace() = %v, want the other-writer text", err)
	}
	if calls != 4 {
		t.Errorf("the writer called the seam %d times, want the first lock and exactly three reopenings", calls)
	}
}

// TestReplaceConcurrentWriters checks that concurrent writers each land their
// change.
func TestReplaceConcurrentWriters(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("u%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := Replace(path, replaceAddUser(name)); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent Replace = %v", err)
	}
	file := mustLoad(t, path)
	if len(file.Users) != n {
		t.Fatalf("users = %d, want %d", len(file.Users), n)
	}
}

// TestReplaceReaderNeverSeesPartial checks that a reader racing the writers
// never fails to load the file.
func TestReplaceReaderNeverSeesPartial(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	var failures int
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := Load(path); err != nil {
				failures++
			}
		}
	}()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		base := i * 10
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				name := fmt.Sprintf("u%d", base+j)
				if _, err := Replace(path, replaceAddUser(name)); err != nil {
					t.Errorf("Replace(%s) = %v", name, err)
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	readerWG.Wait()
	if failures != 0 {
		t.Errorf("Load failed %d times while writers ran", failures)
	}
	if file := mustLoad(t, path); len(file.Users) != 40 {
		t.Errorf("users = %d, want 40", len(file.Users))
	}
}

// TestReplaceEditErrorWritesNothing checks that an edit error aborts with the
// file unchanged.
func TestReplaceEditErrorWritesNothing(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	before := readBytes(t, path)
	boom := errors.New("boom")
	if _, err := Replace(path, func(*File) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("Replace() = %v, want the edit error", err)
	}
	if got := readBytes(t, path); string(got) != string(before) {
		t.Errorf("file changed on an edit error:\nbefore %q\nafter  %q", before, got)
	}
}
