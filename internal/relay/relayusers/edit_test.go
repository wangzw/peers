package relayusers

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func readBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

func mustLoad(t *testing.T, path string) *File {
	t.Helper()
	file, err := Load(path)
	if err != nil {
		t.Fatalf("Load(%s) = %v", path, err)
	}
	return file
}

func userNamed(f *File, name string) (User, bool) {
	for _, u := range f.Users {
		if u.Name == name {
			return u, true
		}
	}
	return User{}, false
}

// TestAddUser checks that AddUser appends enabled users with and without a note
// and no keys.
func TestAddUser(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	if err := AddUser(path, "alice", "home lab"); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	if err := AddUser(path, "bob", ""); err != nil {
		t.Fatalf("AddUser(bob) = %v", err)
	}
	file := mustLoad(t, path)
	if len(file.Users) != 2 {
		t.Fatalf("got %d users, want 2", len(file.Users))
	}
	if file.Users[0].Name != "alice" || file.Users[1].Name != "bob" {
		t.Errorf("user order = %q, %q, want alice, bob", file.Users[0].Name, file.Users[1].Name)
	}
	alice := file.Users[0]
	if alice.Disabled || alice.Note != "home lab" || len(alice.Keys) != 0 {
		t.Errorf("alice = %+v, want enabled with note and no keys", alice)
	}
	bob := file.Users[1]
	if bob.Disabled || bob.Note != "" || len(bob.Keys) != 0 {
		t.Errorf("bob = %+v, want enabled without note and no keys", bob)
	}
	if !strings.Contains(string(readBytes(t, path)), "users:\n  alice:") {
		t.Errorf("users is not a block mapping after AddUser:\n%s", readBytes(t, path))
	}
}

// TestSetDisabled checks both transitions, that the field is added when absent,
// and that an unchanged state reports changed false and leaves the bytes alone.
func TestSetDisabled(t *testing.T) {
	path := writeUsersFile(t, "users:\n  alice: {}\n")
	changed, err := SetDisabled(path, "alice", true)
	if err != nil || !changed {
		t.Fatalf("SetDisabled(alice, true) = %v, %v, want true, nil", changed, err)
	}
	if alice, _ := userNamed(mustLoad(t, path), "alice"); !alice.Disabled {
		t.Errorf("alice is enabled, want disabled")
	}
	before := readBytes(t, path)
	changed, err = SetDisabled(path, "alice", true)
	if err != nil || changed {
		t.Fatalf("SetDisabled(alice, true) again = %v, %v, want false, nil", changed, err)
	}
	if got := readBytes(t, path); string(got) != string(before) {
		t.Errorf("file changed on an unchanged state:\nbefore %q\nafter  %q", before, got)
	}
	changed, err = SetDisabled(path, "alice", false)
	if err != nil || !changed {
		t.Fatalf("SetDisabled(alice, false) = %v, %v, want true, nil", changed, err)
	}
	if alice, _ := userNamed(mustLoad(t, path), "alice"); alice.Disabled {
		t.Errorf("alice is disabled, want enabled")
	}
}

// TestRemoveUser checks that a user and its keys are removed and the key count
// returned.
func TestRemoveUser(t *testing.T) {
	path := writeUsersFile(t, fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n      - id: 8k2m9x4q\n        hash: %q\n  bob: {}\n", testHashA, testHashB))
	removed, err := RemoveUser(path, "alice")
	if err != nil {
		t.Fatalf("RemoveUser(alice) = %v", err)
	}
	if removed != 2 {
		t.Errorf("removed = %d, want 2", removed)
	}
	file := mustLoad(t, path)
	if len(file.Users) != 1 || file.Users[0].Name != "bob" {
		t.Errorf("remaining users = %+v, want just bob", file.Users)
	}
	if removed, err := RemoveUser(path, "carol"); !errors.Is(err, ErrUnknownUser) || removed != 0 {
		t.Errorf("RemoveUser(carol) = %d, %v, want 0, ErrUnknownUser", removed, err)
	}
}

// TestRemoveLastUser checks that the empty set is written as users: {}.
func TestRemoveLastUser(t *testing.T) {
	path := writeUsersFile(t, "users:\n  alice: {}\n")
	if _, err := RemoveUser(path, "alice"); err != nil {
		t.Fatalf("RemoveUser(alice) = %v", err)
	}
	if got := string(readBytes(t, path)); !strings.Contains(got, "users: {}") {
		t.Errorf("file after removing the last user:\n%s", got)
	}
	if file := mustLoad(t, path); len(file.Users) != 0 {
		t.Errorf("Load after removing the last user holds %d users", len(file.Users))
	}
}

// TestIssueKey checks that IssueKey stores the hash and not the key, records
// the note and an RFC 3339 created time, and returns the key, the digest of the
// file it wrote and the user's state.
func TestIssueKey(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	if err := AddUser(path, "alice", ""); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	issued, err := IssueKey(path, "alice", "laptop")
	if err != nil {
		t.Fatalf("IssueKey(alice) = %v", err)
	}
	id, key := issued.ID, issued.Key
	if !strings.HasPrefix(key, "prk_") || len(key) != 56 {
		t.Errorf("key = %q, want prk_ and 52 characters", key)
	}
	if !validKeyID(id) {
		t.Errorf("id = %q, want 8 Crockford characters", id)
	}
	if issued.UserDisabled {
		t.Error("UserDisabled = true, want false for an enabled user")
	}
	if loaded := mustLoad(t, path); issued.Digest != loaded.Digest {
		t.Errorf("Issued.Digest = %q, want the Load digest %q", issued.Digest, loaded.Digest)
	}
	data := readBytes(t, path)
	if strings.Contains(string(data), key) {
		t.Errorf("file holds the key text:\n%s", data)
	}
	if !strings.Contains(string(data), HashKey(key)) {
		t.Errorf("file does not hold HashKey(key):\n%s", data)
	}
	file := mustLoad(t, path)
	alice, _ := userNamed(file, "alice")
	if len(alice.Keys) != 1 {
		t.Fatalf("alice holds %d keys, want 1", len(alice.Keys))
	}
	got := alice.Keys[0]
	if got.ID != id || got.Hash != HashKey(key) || got.Note != "laptop" {
		t.Errorf("key = %+v, want id %q, its hash and note", got, id)
	}
	if got.Created.IsZero() || got.Created.Nanosecond() != 0 {
		t.Errorf("Created = %v, want a whole second", got.Created)
	}
}

// TestIssueKeyUserDisabled checks that Issued.UserDisabled reports a disabled
// user.
func TestIssueKeyUserDisabled(t *testing.T) {
	path := writeUsersFile(t, "users:\n  carol:\n    disabled: true\n")
	issued, err := IssueKey(path, "carol", "")
	if err != nil {
		t.Fatalf("IssueKey(carol) = %v", err)
	}
	if !issued.UserDisabled {
		t.Error("UserDisabled = false, want true for a disabled user")
	}
	if loaded := mustLoad(t, path); issued.Digest != loaded.Digest {
		t.Errorf("Issued.Digest = %q, want the Load digest %q", issued.Digest, loaded.Digest)
	}
}

// TestIssueKeySecondKey checks that a second key is appended to the existing
// sequence with its own note.
func TestIssueKeySecondKey(t *testing.T) {
	path := writeUsersFile(t, fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n", testHashA))
	issued, err := IssueKey(path, "alice", "")
	if err != nil {
		t.Fatalf("IssueKey(alice) = %v", err)
	}
	id, key := issued.ID, issued.Key
	alice, _ := userNamed(mustLoad(t, path), "alice")
	if len(alice.Keys) != 2 {
		t.Fatalf("alice holds %d keys, want 2", len(alice.Keys))
	}
	if alice.Keys[0].ID != "7k2m9x4q" || alice.Keys[1].ID != id || alice.Keys[1].Hash != HashKey(key) {
		t.Errorf("keys = %+v, want the existing key then the new one", alice.Keys)
	}
	if alice.Keys[1].Note != "" {
		t.Errorf("new key note = %q, want empty", alice.Keys[1].Note)
	}
}

// TestRevokeKey checks that the key with the id is marked revoked, keeps its
// entry, and that a second revoke reports no change.
func TestRevokeKey(t *testing.T) {
	path := writeUsersFile(t, fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n  bob:\n    keys:\n      - id: 8k2m9x4q\n        hash: %q\n", testHashA, testHashB))
	revoked, err := RevokeKey(path, "8k2m9x4q")
	if err != nil {
		t.Fatalf("RevokeKey(8k2m9x4q) = %v", err)
	}
	if revoked.User != "bob" || !revoked.Changed {
		t.Errorf("Revoked = %+v, want bob and Changed", revoked)
	}
	file := mustLoad(t, path)
	if revoked.Digest != file.Digest {
		t.Errorf("Digest = %q, want %q", revoked.Digest, file.Digest)
	}
	bob, _ := userNamed(file, "bob")
	if len(bob.Keys) != 1 || bob.Keys[0].ID != "8k2m9x4q" {
		t.Fatalf("bob keys = %+v, want the revoked key kept", bob.Keys)
	}
	if bob.Keys[0].Revoked.IsZero() {
		t.Error("the key is not marked revoked")
	}
	if !strings.Contains(string(readBytes(t, path)), "revoked:") {
		t.Errorf("file after a revoke:\n%s", readBytes(t, path))
	}
	alice, _ := userNamed(file, "alice")
	if len(alice.Keys) != 1 || alice.Keys[0].ID != "7k2m9x4q" || !alice.Keys[0].Revoked.IsZero() {
		t.Errorf("alice keys = %+v, want the untouched key", alice.Keys)
	}
	again, err := RevokeKey(path, "8k2m9x4q")
	if err != nil || again.Changed || again.User != "bob" {
		t.Errorf("second RevokeKey = %+v, %v; want bob and Changed false", again, err)
	}
	if _, err := RevokeKey(path, "9k2m9x4q"); !errors.Is(err, ErrUnknownKey) {
		t.Errorf("RevokeKey(unknown) = %v, want ErrUnknownKey", err)
	}
}

// TestRevokeKeyWritesAfterCreated checks that the revoked field follows created
// in the entry.
func TestRevokeKeyWritesAfterCreated(t *testing.T) {
	path := writeUsersFile(t, fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n        created: 2026-12-03T10:00:00Z\n", testHashA))
	if _, err := RevokeKey(path, "7k2m9x4q"); err != nil {
		t.Fatalf("RevokeKey() = %v", err)
	}
	text := string(readBytes(t, path))
	created := strings.Index(text, "created:")
	revoked := strings.Index(text, "revoked:")
	if created < 0 || revoked < 0 || revoked < created {
		t.Errorf("created at %d, revoked at %d; want revoked after created:\n%s", created, revoked, text)
	}
}

// TestEditsKeepCommentsAndOrder runs every operation over one hand-written file
// with comments and checks that untouched comments, order and values survive.
func TestEditsKeepCommentsAndOrder(t *testing.T) {
	body := fmt.Sprintf(`# top comment
users:
  alice:  # alice line
    disabled: false
    note: "first"
  # bob comment
  bob:
    disabled: true
    keys:
      - id: 7k2m9x4q
        hash: %q
        note: laptop
        created: 2026-12-03T10:00:00Z
`, testHashA)
	path := writeUsersFile(t, body)
	checkComments := func(step string) {
		t.Helper()
		text := string(readBytes(t, path))
		for _, want := range []string{"# top comment", "# alice line", "# bob comment"} {
			if !strings.Contains(text, want) {
				t.Errorf("after %s the comment %q is gone:\n%s", step, want, text)
			}
		}
	}
	if err := AddUser(path, "carol", "third"); err != nil {
		t.Fatalf("AddUser(carol) = %v", err)
	}
	checkComments("AddUser")
	file := mustLoad(t, path)
	if names := []string{file.Users[0].Name, file.Users[1].Name, file.Users[2].Name}; names[0] != "alice" || names[1] != "bob" || names[2] != "carol" {
		t.Errorf("user order = %v, want alice, bob, carol", names)
	}
	if bob, _ := userNamed(file, "bob"); len(bob.Keys) != 1 || bob.Keys[0].Note != "laptop" {
		t.Errorf("bob's key changed after AddUser: %+v", bob.Keys)
	}
	if _, err := IssueKey(path, "alice", "desktop"); err != nil {
		t.Fatalf("IssueKey(alice) = %v", err)
	}
	checkComments("IssueKey")
	if bob, _ := userNamed(mustLoad(t, path), "bob"); len(bob.Keys) != 1 || bob.Keys[0].ID != "7k2m9x4q" {
		t.Errorf("bob's key changed after IssueKey: %+v", bob.Keys)
	}
	if _, err := SetDisabled(path, "bob", false); err != nil {
		t.Fatalf("SetDisabled(bob, false) = %v", err)
	}
	checkComments("SetDisabled")
	file = mustLoad(t, path)
	alice, _ := userNamed(file, "alice")
	if alice.Disabled || alice.Note != "first" || len(alice.Keys) != 1 {
		t.Errorf("alice changed by another operation: %+v", alice)
	}
	if _, err := RevokeKey(path, "7k2m9x4q"); err != nil {
		t.Fatalf("RevokeKey(7k2m9x4q) = %v", err)
	}
	checkComments("RevokeKey")
	if alice, _ := userNamed(mustLoad(t, path), "alice"); len(alice.Keys) != 1 || alice.Keys[0].Note != "desktop" {
		t.Errorf("alice's other key changed by RevokeKey: %+v", alice.Keys)
	}
	if _, err := RemoveUser(path, "carol"); err != nil {
		t.Fatalf("RemoveUser(carol) = %v", err)
	}
	checkComments("RemoveUser")
	if file := mustLoad(t, path); len(file.Users) != 2 {
		t.Errorf("after RemoveUser the file holds %d users, want 2", len(file.Users))
	}
}

// TestTemplateCommentsSurvive checks that the template's own comments survive
// an edit.
func TestTemplateCommentsSurvive(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	if err := AddUser(path, "alice", ""); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	text := string(readBytes(t, path))
	for _, want := range []string{
		"# Relay users and the hashes of their API keys. Managed by `peers relay`;",
		"# edit by hand only for changes that issue no key.",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("template comment %q is gone:\n%s", want, text)
		}
	}
}

// TestEditReplacesInodeKeepsOwnerAndMode checks that an edit replaces the file
// and keeps its owner and 0640 mode.
func TestEditReplacesInodeKeepsOwnerAndMode(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	var before, after unix.Stat_t
	if err := unix.Stat(path, &before); err != nil {
		t.Fatalf("stat before: %v", err)
	}
	if err := AddUser(path, "alice", "note"); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	if err := unix.Stat(path, &after); err != nil {
		t.Fatalf("stat after: %v", err)
	}
	if before.Ino == after.Ino && before.Dev == after.Dev {
		t.Errorf("inode unchanged: %d/%d", after.Dev, after.Ino)
	}
	if before.Uid != after.Uid || before.Gid != after.Gid {
		t.Errorf("owner changed: %d:%d -> %d:%d", before.Uid, before.Gid, after.Uid, after.Gid)
	}
	if info, err := os.Stat(path); err != nil {
		t.Fatalf("stat: %v", err)
	} else if info.Mode().Perm() != 0o640 {
		t.Errorf("mode = %o, want 0640", info.Mode().Perm())
	}
}

// TestEditSentinels checks each sentinel error, that errors.Is finds it, that
// its text names the path and that the file is unchanged.
func TestEditSentinels(t *testing.T) {
	longNote := strings.Repeat("a", 201)
	cases := []struct {
		name string
		run  func(path string) error
		want error
		body string
		text string
	}{
		{
			name: "user exists",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { return AddUser(path, "alice", "") },
			want: ErrUserExists,
			text: "relay user alice already exists in %s",
		},
		{
			name: "unknown user set disabled",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := SetDisabled(path, "bob", true); return err },
			want: ErrUnknownUser,
			text: "no relay user bob in %s",
		},
		{
			name: "unknown user remove",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := RemoveUser(path, "bob"); return err },
			want: ErrUnknownUser,
			text: "no relay user bob in %s",
		},
		{
			name: "unknown user issue",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := IssueKey(path, "bob", ""); return err },
			want: ErrUnknownUser,
			text: "no relay user bob in %s",
		},
		{
			name: "unknown key",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := RevokeKey(path, "7k2m9x4q"); return err },
			want: ErrUnknownKey,
			text: "no relay API key 7k2m9x4q in %s",
		},
		{
			name: "invalid name add",
			body: "users: {}\n",
			run:  func(path string) error { return AddUser(path, "Alice", "") },
			want: ErrInvalidName,
			text: `invalid relay user name "Alice": a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed`,
		},
		{
			name: "invalid name set disabled",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := SetDisabled(path, "Alice", true); return err },
			want: ErrInvalidName,
			text: `invalid relay user name "Alice": a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed`,
		},
		{
			name: "invalid name remove",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := RemoveUser(path, "Alice"); return err },
			want: ErrInvalidName,
			text: `invalid relay user name "Alice": a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed`,
		},
		{
			name: "invalid name issue",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := IssueKey(path, "Alice", ""); return err },
			want: ErrInvalidName,
			text: `invalid relay user name "Alice": a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed`,
		},
		{
			name: "invalid note add",
			body: "users: {}\n",
			run:  func(path string) error { return AddUser(path, "alice", longNote) },
			want: ErrInvalidNote,
			text: "invalid note: a note has at most 200 characters and no control characters; %s was not changed",
		},
		{
			name: "invalid note issue",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := IssueKey(path, "alice", "a\tb"); return err },
			want: ErrInvalidNote,
			text: "invalid note: a note has at most 200 characters and no control characters; %s was not changed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeUsersFile(t, tc.body)
			before := readBytes(t, path)
			err := tc.run(path)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			if want := fmt.Sprintf(tc.text, path); err.Error() != want {
				t.Errorf("error text = %q, want %q", err, want)
			}
			if got := readBytes(t, path); string(got) != string(before) {
				t.Errorf("file changed on an error:\nbefore %q\nafter  %q", before, got)
			}
		})
	}
}

// TestEditValidatesBeforeOpening checks that a bad name or note is refused
// without opening the file, so a missing path still reports the rule.
func TestEditValidatesBeforeOpening(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.yaml")
	if err := AddUser(missing, "Alice", ""); !errors.Is(err, ErrInvalidName) {
		t.Errorf("AddUser(missing, bad name) = %v, want ErrInvalidName", err)
	}
	if err := AddUser(missing, "alice", strings.Repeat("a", 201)); !errors.Is(err, ErrInvalidNote) {
		t.Errorf("AddUser(missing, bad note) = %v, want ErrInvalidNote", err)
	}
	if _, err := IssueKey(missing, "alice", ""); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("IssueKey(missing) = %v, want fs.ErrNotExist", err)
	}
}

// TestEditRefusesInvalidFile checks that an invalid file is refused with its
// *FileError and left unchanged.
func TestEditRefusesInvalidFile(t *testing.T) {
	path := writeUsersFile(t, "users: hello\n")
	before := readBytes(t, path)
	err := AddUser(path, "alice", "")
	var fe *FileError
	if !errors.As(err, &fe) {
		t.Fatalf("AddUser(invalid) = %T %v, want *FileError", err, err)
	}
	if fe.Path != path || fe.Line != 1 {
		t.Errorf("FileError = %+v, want path %q line 1", fe, path)
	}
	if got := readBytes(t, path); string(got) != string(before) {
		t.Errorf("invalid file changed:\nbefore %q\nafter  %q", before, got)
	}
}

// TestEditMissingFile checks that an edit of a missing file matches
// fs.ErrNotExist and creates nothing.
func TestEditMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent.yaml")
	if err := AddUser(path, "alice", ""); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("AddUser(missing) = %v, want fs.ErrNotExist", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Stat after a failed edit = %v, want fs.ErrNotExist", err)
	}
}

// TestEditUnwritableFile checks that an edit without write permission matches
// fs.ErrPermission and leaves the bytes alone; root can write any file, so it
// skips as root.
func TestEditUnwritableFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write a file without write permission")
	}
	path := writeUsersFile(t, "users: {}\n")
	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
	before := readBytes(t, path)
	if err := AddUser(path, "alice", ""); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("AddUser(unwritable) = %v, want fs.ErrPermission", err)
	}
	if got := readBytes(t, path); string(got) != string(before) {
		t.Errorf("unwritable file changed:\nbefore %q\nafter  %q", before, got)
	}
}

// TestEditSymlink checks that an edit of a symbolic link matches ELOOP and
// leaves both the link and its target alone.
func TestEditSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.yaml")
	if err := os.WriteFile(target, []byte("users: {}\n"), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	link := filepath.Join(dir, "link.yaml")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	want := "cannot change " + link + ": the file is a symbolic link to " + target +
		"; peers relay replaces only a regular file"
	if err := AddUser(link, "alice", ""); err == nil || err.Error() != want {
		t.Fatalf("AddUser(symlink) = %v, want %q", err, want)
	}
	if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Errorf("the link was replaced: info %v, err %v", info, err)
	}
	if got := string(readBytes(t, target)); got != "users: {}\n" {
		t.Errorf("target changed through the link: %q", got)
	}
}

// TestIssueKeyConcurrent checks that concurrent issues all land while each uses
// its own descriptor and the file stays valid.
func TestIssueKeyConcurrent(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	if err := AddUser(path, "alice", ""); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := IssueKey(path, "alice", ""); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent IssueKey = %v", err)
	}
	alice, _ := userNamed(mustLoad(t, path), "alice")
	if len(alice.Keys) != n {
		t.Fatalf("alice holds %d keys, want %d", len(alice.Keys), n)
	}
	seen := make(map[string]bool)
	for _, k := range alice.Keys {
		if seen[k.ID] {
			t.Errorf("duplicate key id %q", k.ID)
		}
		seen[k.ID] = true
	}
}

// TestRevokeKeyDoesNotEchoSecrets checks that the error names the line but
// repeats neither an invalid hash nor a key given in place of an id.
func TestRevokeKeyDoesNotEchoSecrets(t *testing.T) {
	rawKey, err := newKey()
	if err != nil {
		t.Fatalf("newKey: %v", err)
	}
	cases := []struct {
		name   string
		secret string
	}{
		{"upper-case hex", "sha256:" + strings.ToUpper(strings.TrimPrefix(testHashA, "sha256:"))},
		{"key value", rawKey},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeUsersFile(t, fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n", tc.secret))
			_, err := RevokeKey(path, "7k2m9x4q")
			var fe *FileError
			if !errors.As(err, &fe) {
				t.Fatalf("RevokeKey(invalid hash) = %T %v, want *FileError", err, err)
			}
			if fe.Line != 5 {
				t.Errorf("FileError.Line = %d, want 5 (error: %v)", fe.Line, err)
			}
			if got := err.Error(); strings.Contains(got, tc.secret) || strings.Contains(got, strings.ToLower(tc.secret)) {
				t.Errorf("error %q repeats the secret %q", got, tc.secret)
			}
		})
	}

	path := writeUsersFile(t, string(Template()))
	if err := AddUser(path, "alice", ""); err != nil {
		t.Fatalf("AddUser: %v", err)
	}
	issued, err := IssueKey(path, "alice", "")
	if err != nil {
		t.Fatalf("IssueKey: %v", err)
	}
	key := issued.Key
	before := readBytes(t, path)
	_, err = RevokeKey(path, key)
	if err == nil {
		t.Fatal("RevokeKey(key value) = nil, want an error")
	}
	body := strings.TrimPrefix(key, "prk_")
	if strings.Contains(err.Error(), key) || strings.Contains(err.Error(), body) {
		t.Errorf("error %q repeats the key", err)
	}
	if got := readBytes(t, path); string(got) != string(before) {
		t.Errorf("file changed on a key-valued revoke:\nbefore %q\nafter  %q", before, got)
	}
}

// TestEditWaitsForLock checks that an edit waits while another descriptor holds
// an exclusive or shared flock and returns once it is released. It asserts no
// elapsed time, only that the edit had not returned before the release and
// does return after it.
func TestEditWaitsForLock(t *testing.T) {
	for _, mode := range []int{unix.LOCK_EX, unix.LOCK_SH} {
		mode := mode
		t.Run(fmt.Sprintf("mode %d", mode), func(t *testing.T) {
			path := writeUsersFile(t, "users: {}\n")
			holder, err := os.Open(path)
			if err != nil {
				t.Fatalf("open holder: %v", err)
			}
			defer func() { _ = holder.Close() }()
			if err := unix.Flock(int(holder.Fd()), mode); err != nil {
				t.Fatalf("flock: %v", err)
			}
			done := make(chan error, 1)
			go func() {
				done <- AddUser(path, "alice", "")
			}()
			select {
			case err := <-done:
				t.Fatalf("AddUser returned %v while the lock was held", err)
			case <-time.After(100 * time.Millisecond):
			}
			if err := unix.Flock(int(holder.Fd()), unix.LOCK_UN); err != nil {
				t.Fatalf("unlock: %v", err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("AddUser after release = %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("AddUser did not return after the lock was released")
			}
		})
	}
}
