package relayusers

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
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
	if _, err := AddUser(path, "alice", "home lab", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	if _, err := AddUser(path, "bob", "", nil); err != nil {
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
	changed, _, err := SetDisabled(path, "alice", true)
	if err != nil || !changed {
		t.Fatalf("SetDisabled(alice, true) = %v, %v, want true, nil", changed, err)
	}
	if alice, _ := userNamed(mustLoad(t, path), "alice"); !alice.Disabled {
		t.Errorf("alice is enabled, want disabled")
	}
	before := readBytes(t, path)
	changed, _, err = SetDisabled(path, "alice", true)
	if err != nil || changed {
		t.Fatalf("SetDisabled(alice, true) again = %v, %v, want false, nil", changed, err)
	}
	if got := readBytes(t, path); string(got) != string(before) {
		t.Errorf("file changed on an unchanged state:\nbefore %q\nafter  %q", before, got)
	}
	changed, _, err = SetDisabled(path, "alice", false)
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
	removed, _, err := RemoveUser(path, "alice")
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
	if removed, _, err := RemoveUser(path, "carol"); !errors.Is(err, ErrUnknownUser) || removed != 0 {
		t.Errorf("RemoveUser(carol) = %d, %v, want 0, ErrUnknownUser", removed, err)
	}
}

// TestRemoveLastUser checks that the empty set is written as users: {}.
func TestRemoveLastUser(t *testing.T) {
	path := writeUsersFile(t, "users:\n  alice: {}\n")
	if _, _, err := RemoveUser(path, "alice"); err != nil {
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
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	issued, err := IssueKey(path, "alice", "laptop", "")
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
	if issued.Hash != HashKey(key) {
		t.Errorf("Hash = %q, want %q", issued.Hash, HashKey(key))
	}
	if issued.KeyFile != "" {
		t.Errorf("KeyFile = %q, want empty", issued.KeyFile)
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
	issued, err := IssueKey(path, "carol", "", "")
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
	issued, err := IssueKey(path, "alice", "", "")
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
	if _, err := AddUser(path, "carol", "third", nil); err != nil {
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
	if _, err := IssueKey(path, "alice", "desktop", ""); err != nil {
		t.Fatalf("IssueKey(alice) = %v", err)
	}
	checkComments("IssueKey")
	if bob, _ := userNamed(mustLoad(t, path), "bob"); len(bob.Keys) != 1 || bob.Keys[0].ID != "7k2m9x4q" {
		t.Errorf("bob's key changed after IssueKey: %+v", bob.Keys)
	}
	if _, _, err := SetDisabled(path, "bob", false); err != nil {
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
	if _, _, err := RemoveUser(path, "carol"); err != nil {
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
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	text := string(readBytes(t, path))
	for _, want := range []string{
		"# Relay users and the hashes of their API keys. Managed by `peers-relay`;",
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
	if _, err := AddUser(path, "alice", "note", nil); err != nil {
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
			run:  func(path string) error { _, err := AddUser(path, "alice", "", nil); return err },
			want: ErrUserExists,
			text: "relay user alice already exists in %s",
		},
		{
			name: "unknown user set disabled",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, _, err := SetDisabled(path, "bob", true); return err },
			want: ErrUnknownUser,
			text: "no relay user bob in %s",
		},
		{
			name: "unknown user remove",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, _, err := RemoveUser(path, "bob"); return err },
			want: ErrUnknownUser,
			text: "no relay user bob in %s",
		},
		{
			name: "unknown user issue",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := IssueKey(path, "bob", "", ""); return err },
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
			run:  func(path string) error { _, err := AddUser(path, "Alice", "", nil); return err },
			want: ErrInvalidName,
			text: `invalid relay user name "Alice": a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed`,
		},
		{
			name: "invalid name set disabled",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, _, err := SetDisabled(path, "Alice", true); return err },
			want: ErrInvalidName,
			text: `invalid relay user name "Alice": a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed`,
		},
		{
			name: "invalid name remove",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, _, err := RemoveUser(path, "Alice"); return err },
			want: ErrInvalidName,
			text: `invalid relay user name "Alice": a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed`,
		},
		{
			name: "invalid name issue",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := IssueKey(path, "Alice", "", ""); return err },
			want: ErrInvalidName,
			text: `invalid relay user name "Alice": a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed`,
		},
		{
			name: "invalid note add",
			body: "users: {}\n",
			run:  func(path string) error { _, err := AddUser(path, "alice", longNote, nil); return err },
			want: ErrInvalidNote,
			text: "invalid note: a note has at most 200 characters and no control characters; %s was not changed",
		},
		{
			name: "invalid note issue",
			body: "users:\n  alice: {}\n",
			run:  func(path string) error { _, err := IssueKey(path, "alice", "a\tb", ""); return err },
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
	if _, err := AddUser(missing, "Alice", "", nil); !errors.Is(err, ErrInvalidName) {
		t.Errorf("AddUser(missing, bad name) = %v, want ErrInvalidName", err)
	}
	if _, err := AddUser(missing, "alice", strings.Repeat("a", 201), nil); !errors.Is(err, ErrInvalidNote) {
		t.Errorf("AddUser(missing, bad note) = %v, want ErrInvalidNote", err)
	}
	if _, err := IssueKey(missing, "alice", "", ""); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("IssueKey(missing) = %v, want fs.ErrNotExist", err)
	}
}

// TestEditRefusesInvalidFile checks that an invalid file is refused with its
// *FileError and left unchanged.
func TestEditRefusesInvalidFile(t *testing.T) {
	path := writeUsersFile(t, "users: hello\n")
	before := readBytes(t, path)
	_, err := AddUser(path, "alice", "", nil)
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
	if _, err := AddUser(path, "alice", "", nil); !errors.Is(err, fs.ErrNotExist) {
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
	if _, err := AddUser(path, "alice", "", nil); !errors.Is(err, fs.ErrPermission) {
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
		"; peers-relay replaces only a regular file"
	if _, err := AddUser(link, "alice", "", nil); err == nil || err.Error() != want {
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
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := IssueKey(path, "alice", "", ""); err != nil {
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
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser: %v", err)
	}
	issued, err := IssueKey(path, "alice", "", "")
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
				_, err := AddUser(path, "alice", "", nil)
				done <- err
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

// TestIssueKeyKeyFile checks that the key goes to a new 0600 file and the users
// file holds only its hash.
func TestIssueKeyKeyFile(t *testing.T) {
	dir := t.TempDir()
	path := writeUsersFile(t, string(Template()))
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	keyFile := filepath.Join(dir, "alice.key")
	issued, err := IssueKey(path, "alice", "laptop", keyFile)
	if err != nil {
		t.Fatalf("IssueKey() = %v", err)
	}
	if issued.Key != "" {
		t.Errorf("Issued.Key = %q, want empty when the key goes to a file", issued.Key)
	}
	if issued.KeyFile != keyFile {
		t.Errorf("Issued.KeyFile = %q, want %q", issued.KeyFile, keyFile)
	}
	data, err := os.ReadFile(keyFile)
	if err != nil {
		t.Fatalf("read key file: %v", err)
	}
	key := strings.TrimSuffix(string(data), "\n")
	if !strings.HasPrefix(key, "prk_") || len(key) != 56 {
		t.Errorf("key file holds %q, want one relay API key", data)
	}
	if issued.Hash != HashKey(key) {
		t.Errorf("Issued.Hash = %q, want %q", issued.Hash, HashKey(key))
	}
	info, err := os.Stat(keyFile)
	if err != nil {
		t.Fatalf("stat key file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("key file mode = %04o, want 0600", info.Mode().Perm())
	}
	if sys, ok := info.Sys().(*syscall.Stat_t); ok && int(sys.Uid) != os.Geteuid() {
		t.Errorf("key file owner = %d, want %d", sys.Uid, os.Geteuid())
	}
	if strings.Contains(string(readBytes(t, path)), key) {
		t.Error("the users file holds the key text")
	}
}

// TestIssueKeyKeyFileExists checks that an existing key file fails without
// issuing a key or changing anything.
func TestIssueKeyKeyFileExists(t *testing.T) {
	dir := t.TempDir()
	path := writeUsersFile(t, string(Template()))
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	keyFile := filepath.Join(dir, "alice.key")
	if err := os.WriteFile(keyFile, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := readBytes(t, path)
	_, err := IssueKey(path, "alice", "", keyFile)
	want := "cannot write the relay API key to " + keyFile + ": the file exists; no key was issued"
	if err == nil || err.Error() != want {
		t.Fatalf("IssueKey() = %v, want %q", err, want)
	}
	if got := readBytes(t, keyFile); string(got) != "keep\n" {
		t.Errorf("the existing key file changed to %q", got)
	}
	if got := readBytes(t, path); string(got) != string(before) {
		t.Error("the users file changed although no key was issued")
	}
}

// TestIssueKeyKeyFileSymlink checks that a symbolic link at the key file path is
// refused.
func TestIssueKeyKeyFileSymlink(t *testing.T) {
	dir := t.TempDir()
	path := writeUsersFile(t, string(Template()))
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := IssueKey(path, "alice", "", link); err == nil ||
		!strings.Contains(err.Error(), "the file exists; no key was issued") {
		t.Fatalf("IssueKey(symlink) = %v, want the file-exists text", err)
	}
	if got := readBytes(t, target); string(got) != "keep\n" {
		t.Errorf("the symlink target changed to %q", got)
	}
}

// TestIssueKeyKeyFileRemovedOnFailure checks that a failed users-file
// replacement removes the key file.
func TestIssueKeyKeyFileRemovedOnFailure(t *testing.T) {
	dir := t.TempDir()
	path := writeUsersFile(t, "users: hello\n")
	keyFile := filepath.Join(dir, "alice.key")
	if _, err := IssueKey(path, "alice", "", keyFile); err == nil {
		t.Fatal("IssueKey() = nil, want the invalid file's error")
	}
	if _, err := os.Stat(keyFile); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the key file survived a failed replacement: %v", err)
	}
}

// failDirectorySync makes every replacement fail after its rename.
func failDirectorySync(t *testing.T, cause error) {
	t.Helper()
	old := replaceSyncDirectory
	replaceSyncDirectory = func(string) error { return cause }
	t.Cleanup(func() { replaceSyncDirectory = old })
}

// assertDirectorySyncError checks the failure text of a directory sync that
// followed a rename.
func assertDirectorySyncError(t *testing.T, err error, path string, cause error) {
	t.Helper()
	var syncErr *directorySyncError
	if !errors.As(err, &syncErr) {
		t.Fatalf("error = %T %v, want *directorySyncError", err, err)
	}
	want := path + " was changed, but its directory " + filepath.Dir(path) + " could not be synced: " + cause.Error()
	if err.Error() != want {
		t.Errorf("error = %q, want %q", err.Error(), want)
	}
}

// TestIssueKeyKeyFileKeptOnDirectorySyncFailure checks that a key file survives
// a replacement whose rename succeeded and whose directory sync failed: the
// users file holds the key's hash, so the key is reported and kept.
func TestIssueKeyKeyFileKeptOnDirectorySyncFailure(t *testing.T) {
	cause := errors.New("injected directory sync failure")
	dir := t.TempDir()
	path := writeUsersFile(t, string(Template()))
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	keyFile := filepath.Join(dir, "alice.key")
	failDirectorySync(t, cause)

	issued, err := IssueKey(path, "alice", "", keyFile)
	assertDirectorySyncError(t, err, path, cause)
	if issued.ID == "" || issued.KeyFile != keyFile || issued.Digest == "" {
		t.Fatalf("Issued = %+v, want the id, key file and digest with the error", issued)
	}
	data, rerr := os.ReadFile(keyFile)
	if rerr != nil {
		t.Fatalf("the key file was removed: %v", rerr)
	}
	key := strings.TrimSuffix(string(data), "\n")
	if key == "" || !strings.HasPrefix(key, "prk_") {
		t.Fatalf("key file holds %q, want one relay API key", data)
	}
	if issued.Hash != HashKey(key) {
		t.Errorf("Issued.Hash = %q, want the key file's key %q", issued.Hash, HashKey(key))
	}
	alice, _ := userNamed(mustLoad(t, path), "alice")
	if len(alice.Keys) != 1 || alice.Keys[0].Hash != HashKey(key) {
		t.Errorf("alice holds %+v, want the kept key", alice.Keys)
	}
}

// TestIssueKeyKeyPrintedOnDirectorySyncFailure checks that without a key file
// the key is still printed with the error.
func TestIssueKeyKeyPrintedOnDirectorySyncFailure(t *testing.T) {
	cause := errors.New("injected directory sync failure")
	path := writeUsersFile(t, string(Template()))
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser(alice) = %v", err)
	}
	failDirectorySync(t, cause)

	issued, err := IssueKey(path, "alice", "", "")
	assertDirectorySyncError(t, err, path, cause)
	if issued.ID == "" || !strings.HasPrefix(issued.Key, "prk_") || issued.KeyFile != "" {
		t.Fatalf("Issued = %+v, want the id and the key itself with the error", issued)
	}
	alice, _ := userNamed(mustLoad(t, path), "alice")
	if len(alice.Keys) != 1 || alice.Keys[0].Hash != HashKey(issued.Key) {
		t.Errorf("alice holds %+v, want the issued key", alice.Keys)
	}
}

// TestAddUserKeyFileKeptOnDirectorySyncFailure checks that user add keeps the
// user and its key file when only the directory sync failed.
func TestAddUserKeyFileKeptOnDirectorySyncFailure(t *testing.T) {
	cause := errors.New("injected directory sync failure")
	failDirectorySync(t, cause)
	dir := t.TempDir()
	path := writeUsersFile(t, string(Template()))
	keyFile := filepath.Join(dir, "alice.key")

	issued, err := AddUser(path, "alice", "", &IssueRequest{KeyFile: keyFile})
	assertDirectorySyncError(t, err, path, cause)
	if issued == nil || issued.ID == "" || issued.KeyFile != keyFile || issued.Digest == "" {
		t.Fatalf("Issued = %+v, want the id, key file and digest with the error", issued)
	}
	data, rerr := os.ReadFile(keyFile)
	if rerr != nil {
		t.Fatalf("the key file was removed: %v", rerr)
	}
	key := strings.TrimSuffix(string(data), "\n")
	if !strings.HasPrefix(key, "prk_") {
		t.Fatalf("key file holds %q, want one relay API key", data)
	}
	alice, ok := userNamed(mustLoad(t, path), "alice")
	if !ok || len(alice.Keys) != 1 || alice.Keys[0].Hash != HashKey(key) {
		t.Errorf("alice = %+v (present %v), want the user and its key", alice, ok)
	}
}

// TestAddUserKeyFileRemovedOnFailure checks that a failed users-file
// replacement removes the key file a new user's key was written to.
func TestAddUserKeyFileRemovedOnFailure(t *testing.T) {
	dir := t.TempDir()
	path := writeUsersFile(t, "users: hello\n")
	keyFile := filepath.Join(dir, "alice.key")
	if _, err := AddUser(path, "alice", "", &IssueRequest{KeyFile: keyFile}); err == nil {
		t.Fatal("AddUser() = nil, want the invalid file's error")
	}
	if _, err := os.Stat(keyFile); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the key file survived a failed replacement: %v", err)
	}
}

// TestAddUserWithIssueRequest checks that a user and its key are created in one
// replacement and returned.
func TestAddUserWithIssueRequest(t *testing.T) {
	dir := t.TempDir()
	path := writeUsersFile(t, string(Template()))
	keyFile := filepath.Join(dir, "alice.key")
	issued, err := AddUser(path, "alice", "home lab", &IssueRequest{Note: "laptop", KeyFile: keyFile})
	if err != nil {
		t.Fatalf("AddUser() = %v", err)
	}
	if issued == nil || issued.ID == "" || issued.KeyFile != keyFile || issued.Key != "" {
		t.Fatalf("Issued = %+v, want the key's id and file", issued)
	}
	file := mustLoad(t, path)
	if issued.Digest != file.Digest {
		t.Errorf("Digest = %q, want one replacement's digest %q", issued.Digest, file.Digest)
	}
	alice, _ := userNamed(file, "alice")
	if alice.Note != "home lab" || len(alice.Keys) != 1 {
		t.Fatalf("alice = %+v, want the note and one key", alice)
	}
	if alice.Keys[0].Note != "laptop" || alice.Keys[0].ID != issued.ID {
		t.Errorf("key = %+v, want the issued key with its note", alice.Keys[0])
	}
}

// TestAddUserWithoutRequestReturnsNil checks that AddUser without a request
// creates only the user and returns nil.
func TestAddUserWithoutRequestReturnsNil(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	issued, err := AddUser(path, "alice", "", nil)
	if err != nil {
		t.Fatalf("AddUser() = %v", err)
	}
	if issued != nil {
		t.Errorf("Issued = %+v, want nil", issued)
	}
	if alice, _ := userNamed(mustLoad(t, path), "alice"); len(alice.Keys) != 0 {
		t.Errorf("alice holds %d keys, want none", len(alice.Keys))
	}
}

// TestSetDisabledAndRemoveDigests checks that both operations return the digest
// of the content on disk.
func TestSetDisabledAndRemoveDigests(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	if _, err := AddUser(path, "alice", "", nil); err != nil {
		t.Fatalf("AddUser: %v", err)
	}
	_, digest, err := SetDisabled(path, "alice", true)
	if err != nil {
		t.Fatalf("SetDisabled: %v", err)
	}
	if want := mustLoad(t, path).Digest; digest != want {
		t.Errorf("SetDisabled digest = %q, want %q", digest, want)
	}
	_, digest, err = RemoveUser(path, "alice")
	if err != nil {
		t.Fatalf("RemoveUser: %v", err)
	}
	if want := mustLoad(t, path).Digest; digest != want {
		t.Errorf("RemoveUser digest = %q, want %q", digest, want)
	}
}
