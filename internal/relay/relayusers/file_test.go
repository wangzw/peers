package relayusers

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"
)

const (
	// testHashA and testHashB are two distinct well-formed key hashes.
	testHashA = "sha256:3f1c9e4a5b6c7d8e9fa0b1c2d3e4f5061728394a5b6c7d8e9fa0b1c2d3e4f506"
	testHashB = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
)

// writeUsersFile writes body to a fresh temporary file and returns its path.
func writeUsersFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay-users.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}
	return path
}

// TestLoadSetsDigest checks that Load records the digest of the bytes it read.
func TestLoadSetsDigest(t *testing.T) {
	body := "users: {}\n"
	path := writeUsersFile(t, body)
	sum := sha256.Sum256([]byte(body))
	want := "sha256:" + hex.EncodeToString(sum[:])
	file, err := Load(path)
	if err != nil {
		t.Fatalf("Load(%s) = %v", path, err)
	}
	if file.Digest != want {
		t.Errorf("Digest = %q, want %q", file.Digest, want)
	}
}

// TestTemplateLoadsWithNoUsers checks that Template is a valid file with zero
// users.
func TestTemplateLoadsWithNoUsers(t *testing.T) {
	path := writeUsersFile(t, string(Template()))
	file, err := Load(path)
	if err != nil {
		t.Fatalf("Load(Template()) = %v", err)
	}
	if len(file.Users) != 0 {
		t.Fatalf("Template holds %d users, want 0", len(file.Users))
	}
}

// TestLoadDesignExample checks that the design's example loads with every
// field.
func TestLoadDesignExample(t *testing.T) {
	body := fmt.Sprintf(`# Relay users and the hashes of their API keys. Managed by `+"`peers relay`"+`;
# edit by hand only for changes that issue no key.
users:
  alice:
    disabled: false
    note: "home lab"
    keys:
      - id: 7k2m9x4q
        hash: "%s"
        note: laptop
        created: 2026-12-03T10:00:00Z
`, testHashA)
	path := writeUsersFile(t, body)
	file, err := Load(path)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if len(file.Users) != 1 {
		t.Fatalf("got %d users, want 1", len(file.Users))
	}
	user := file.Users[0]
	if user.Name != "alice" || user.Disabled || user.Note != "home lab" {
		t.Errorf("user = %+v, want alice enabled with note %q", user, "home lab")
	}
	if len(user.Keys) != 1 {
		t.Fatalf("got %d keys, want 1", len(user.Keys))
	}
	key := user.Keys[0]
	if key.ID != "7k2m9x4q" || key.Hash != testHashA || key.Note != "laptop" {
		t.Errorf("key = %+v, want the design's key", key)
	}
	wantCreated := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	if !key.Created.Equal(wantCreated) {
		t.Errorf("Created = %v, want %v", key.Created, wantCreated)
	}
}

// TestLoadRevokedKey checks that a revoked key loads with its revocation time
// and that the key stays in the file.
func TestLoadRevokedKey(t *testing.T) {
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: 7k2m9x4q
        hash: %q
        created: 2026-12-03T10:00:00Z
        revoked: 2026-12-05T09:00:00Z
`, testHashA)
	path := writeUsersFile(t, body)
	file, err := Load(path)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	key := file.Users[0].Keys[0]
	want := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	if !key.Revoked.Equal(want) {
		t.Errorf("Revoked = %v, want %v", key.Revoked, want)
	}
	if owner := file.KeySet()[hashOf(t, testHashA)]; owner.State != KeyRevoked {
		t.Errorf("KeySet state = %v, want KeyRevoked", owner.State)
	}
}

// TestLoadInvalidFile checks every invalid case with its reported line.
func TestLoadInvalidFile(t *testing.T) {
	longNote := strings.Repeat("a", 201)
	longName := strings.Repeat("a", 33)
	cases := []struct {
		name     string
		body     string
		wantLine int
	}{
		{"empty file", "", 0},
		{"no users", "other: 1\n", 1},
		{"top level not a mapping", "- one\n", 1},
		{"users not a mapping", "users: hello\n", 1},
		{"second document", "users: {}\n---\nusers: {}\n", 2},
		{"anchor", "users:\n  alice: &u\n    disabled: false\n", 2},
		{"alias", "users:\n  alice: &u\n    disabled: false\n  bob: *u\n", 2},
		{"merge key", "users:\n  alice:\n    <<: {}\n    disabled: false\n", 3},
		{"unknown top-level key", "users: {}\nextra: 1\n", 2},
		{"unknown user key", "users:\n  alice:\n    enabled: true\n", 3},
		{"revoked not a time", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n        revoked: true\n", testHashA), 6},
		{"revoked not a string", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n        revoked: 2026-12-05\n", testHashA), 6},
		{"unknown key key", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n        expires: 2026-12-05T09:00:00Z\n", testHashA), 6},
		{"bad user name case", "users:\n  Alice: {}\n", 2},
		{"bad user name character", "users:\n  alice!: {}\n", 2},
		{"bad user name too long", fmt.Sprintf("users:\n  %s: {}\n", longName), 2},
		{"note over 200 code points", fmt.Sprintf("users:\n  alice:\n    note: %q\n", longNote), 3},
		{"note with control character", "users:\n  alice:\n    note: \"a\\tb\"\n", 3},
		{"note not a string", "users:\n  alice:\n    note: 123\n", 3},
		{"bad id length", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4\n        hash: %q\n", testHashA), 4},
		{"upper-case id", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7K2M9X4Q\n        hash: %q\n", testHashA), 4},
		{"id not a string", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 12345678\n        hash: %q\n", testHashA), 4},
		{"bad hash length", "users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: \"sha256:abc\"\n", 5},
		{"upper-case hash", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n", strings.ToUpper(testHashA)), 5},
		{"hash without prefix", "users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: \"3f1c\"\n", 5},
		{"hash not a string", "users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: 12345\n", 5},
		{"unparsable created", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n        created: not-a-time\n", testHashA), 6},
		{"created not a string", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n        created: 2026-12-03\n", testHashA), 6},
		{"disabled not a bool", "users:\n  alice:\n    disabled: \"false\"\n", 3},
		{"user not a mapping", "users:\n  alice: hello\n", 2},
		{"keys not a sequence", "users:\n  alice:\n    keys: hello\n", 3},
		{"key not a mapping", "users:\n  alice:\n    keys:\n      - hello\n", 4},
		{"missing id", fmt.Sprintf("users:\n  alice:\n    keys:\n      - hash: %q\n", testHashA), 4},
		{"missing hash", "users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n", 4},
		{"duplicate user name", "users:\n  alice: {}\n  alice: {}\n", 3},
		{"duplicate key id", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n      - id: 7k2m9x4q\n        hash: %q\n", testHashA, testHashB), 6},
		{"duplicate key hash", fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n      - id: 8k2m9x4q\n        hash: %q\n", testHashA, testHashA), 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeUsersFile(t, tc.body)
			_, err := Load(path)
			if err == nil {
				t.Fatalf("Load() succeeded, want a *FileError at line %d", tc.wantLine)
			}
			var fe *FileError
			if !errors.As(err, &fe) {
				t.Fatalf("Load() error = %T %v, want *FileError", err, err)
			}
			if fe.Line != tc.wantLine {
				t.Errorf("FileError.Line = %d, want %d (error: %v)", fe.Line, tc.wantLine, err)
			}
			if fe.Path != path {
				t.Errorf("FileError.Path = %q, want %q", fe.Path, path)
			}
		})
	}
}

// TestLoadUnparsableFile checks that a YAML syntax error is a *FileError with
// its line.
func TestLoadUnparsableFile(t *testing.T) {
	path := writeUsersFile(t, "users: [\n")
	_, err := Load(path)
	var fe *FileError
	if !errors.As(err, &fe) {
		t.Fatalf("Load() error = %T %v, want *FileError", err, err)
	}
	if fe.Line == 0 {
		t.Errorf("FileError.Line = 0, want the syntax error's line (error: %v)", err)
	}
}

// TestLoadSecondDocumentError checks that a malformed second document is a
// *FileError.
func TestLoadSecondDocumentError(t *testing.T) {
	path := writeUsersFile(t, "users: {}\n---\nusers: [\n")
	_, err := Load(path)
	var fe *FileError
	if !errors.As(err, &fe) {
		t.Fatalf("Load() error = %T %v, want *FileError", err, err)
	}
}

// TestLoadEmptyDocument checks that an explicit empty document is invalid.
func TestLoadEmptyDocument(t *testing.T) {
	path := writeUsersFile(t, "---\n")
	_, err := Load(path)
	var fe *FileError
	if !errors.As(err, &fe) {
		t.Fatalf("Load() error = %T %v, want *FileError", err, err)
	}
	if fe.Line != 0 {
		t.Errorf("FileError.Line = %d, want 0", fe.Line)
	}
}

// TestLoadAllowsEmptyUsers checks that users: {} is a valid empty set and an
// empty keys list is accepted.
func TestLoadAllowsEmptyUsers(t *testing.T) {
	for _, body := range []string{"users: {}\n", "users:\n  alice:\n    keys: []\n"} {
		path := writeUsersFile(t, body)
		file, err := Load(path)
		if err != nil {
			t.Fatalf("Load(%q) = %v", body, err)
		}
		if len(file.Users) > 1 {
			t.Errorf("Load(%q) holds %d users", body, len(file.Users))
		}
	}
}

// TestKeySet checks that the key set holds every key with its state and maps
// each hash to its user, key id and state.
func TestKeySet(t *testing.T) {
	disabledHash := "sha256:" + strings.Repeat("f", 64)
	revokedHash := "sha256:" + strings.Repeat("e", 64)
	file := &File{Users: []User{
		{Name: "alice", Keys: []Key{{ID: "7k2m9x4q", Hash: testHashA}, {ID: "8k2m9x4q", Hash: testHashB}}},
		{Name: "bob", Disabled: true, Keys: []Key{
			{ID: "9k2m9x4q", Hash: disabledHash},
			{ID: "6j1l8w3p", Hash: revokedHash, Revoked: time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)},
		}},
	}}
	set := file.KeySet()
	if len(set) != 4 {
		t.Fatalf("KeySet() holds %d entries, want 4", len(set))
	}
	if got := set[hashOf(t, testHashA)]; got != (KeyOwner{User: "alice", KeyID: "7k2m9x4q", State: KeyValid}) {
		t.Errorf("KeySet()[testHashA] = %+v", got)
	}
	if got := set[hashOf(t, testHashB)]; got != (KeyOwner{User: "alice", KeyID: "8k2m9x4q", State: KeyValid}) {
		t.Errorf("KeySet()[testHashB] = %+v", got)
	}
	if got := set[hashOf(t, revokedHash)]; got.State != KeyRevoked || got.User != "bob" {
		t.Errorf("KeySet()[revoked] = %+v, want bob and KeyRevoked", got)
	}
}

// hashOf converts a stored hash to the 32 bytes KeySet is keyed by.
func hashOf(t *testing.T, hash string) [32]byte {
	t.Helper()
	sum, ok := hashBytes(hash)
	if !ok {
		t.Fatalf("hashBytes(%q) failed", hash)
	}
	return sum
}

// TestLoadMissingFile checks that Load returns an error matching
// fs.ErrNotExist.
func TestLoadMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent.yaml")
	_, err := Load(path)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Load(missing) = %v, want fs.ErrNotExist", err)
	}
}

// TestLoadUnreadableFile checks that Load returns an error matching
// fs.ErrPermission; root can read any file, so it skips as root.
func TestLoadUnreadableFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a file without read permission")
	}
	path := writeUsersFile(t, "users: {}\n")
	if err := os.Chmod(path, 0o000); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
	_, err := Load(path)
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("Load(unreadable) = %v, want fs.ErrPermission", err)
	}
}

// TestLoadTakesNoLock checks that Load returns while another descriptor holds
// an exclusive flock, since a replacement renames a new file into place.
func TestLoadTakesNoLock(t *testing.T) {
	path := writeUsersFile(t, "users: {}\n")
	holder, err := os.Open(path)
	if err != nil {
		t.Fatalf("open holder: %v", err)
	}
	defer func() { _ = holder.Close() }()
	if err := unix.Flock(int(holder.Fd()), unix.LOCK_EX); err != nil {
		t.Fatalf("flock: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := Load(path)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Load = %v, want it to read without a lock", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Load blocked on the exclusive lock")
	}
}

// TestFileErrorText checks both spellings of FileError.Error.
func TestFileErrorText(t *testing.T) {
	withLine := (&FileError{Path: "/p/users.yaml", Line: 7, Reason: "bad"}).Error()
	if want := "/p/users.yaml: line 7: bad"; withLine != want {
		t.Errorf("Error() = %q, want %q", withLine, want)
	}
	withoutLine := (&FileError{Path: "/p/users.yaml", Reason: "bad"}).Error()
	if want := "/p/users.yaml: bad"; withoutLine != want {
		t.Errorf("Error() = %q, want %q", withoutLine, want)
	}
}

// TestDecodeReturnsDocument checks that decode returns the document node.
func TestDecodeReturnsDocument(t *testing.T) {
	doc, file, err := decode("/p/users.yaml", []byte("users: {}\n"))
	if err != nil {
		t.Fatalf("decode() = %v", err)
	}
	if doc.Kind != yaml.DocumentNode {
		t.Errorf("decode() node kind = %v, want DocumentNode", doc.Kind)
	}
	if len(file.Users) != 0 {
		t.Errorf("decode() holds %d users, want 0", len(file.Users))
	}
}

// TestCheckStructureRefusesAliasNode checks the alias refusal directly, since
// a parsed file always reports its anchor first.
func TestCheckStructureRefusesAliasNode(t *testing.T) {
	n := &yaml.Node{Kind: yaml.AliasNode, Line: 3, Value: "a"}
	err := checkStructure(n, "/p")
	var fe *FileError
	if !errors.As(err, &fe) {
		t.Fatalf("checkStructure(alias) = %T %v, want *FileError", err, err)
	}
	if fe.Line != 3 {
		t.Errorf("FileError.Line = %d, want 3", fe.Line)
	}
}

// TestCheckStructureNilNode checks the empty-node refusal.
func TestCheckStructureNilNode(t *testing.T) {
	if err := checkStructure(nil, "/p"); err == nil {
		t.Fatal("checkStructure(nil) = nil, want an error")
	}
}

// TestYamlFileErrorWithoutLine checks the fallback for an error without a line.
func TestYamlFileErrorWithoutLine(t *testing.T) {
	fe := yamlFileError("/p", errors.New("boom"))
	if fe.Line != 0 || fe.Reason != "boom" {
		t.Errorf("yamlFileError() = %+v, want line 0 reason %q", fe, "boom")
	}
}

// TestLoadDirectoryFails checks that reading a directory as a file is an error
// that is not a *FileError.
func TestLoadDirectoryFails(t *testing.T) {
	dir := t.TempDir()
	_, err := Load(dir)
	if err == nil {
		t.Fatal("Load(directory) = nil, want an error")
	}
	var fe *FileError
	if errors.As(err, &fe) {
		t.Errorf("Load(directory) = %v, want a read error, not *FileError", err)
	}
}

// TestValidName checks the name rule's boundaries.
func TestValidName(t *testing.T) {
	cases := []struct {
		name string
		want bool
	}{
		{"a", true},
		{"0", true},
		{"alice", true},
		{"alice-2_x", true},
		{strings.Repeat("a", 32), true},
		{strings.Repeat("a", 33), false},
		{"", false},
		{"Alice", false},
		{"-alice", false},
		{"_alice", false},
		{"alice.", false},
		{"alice bob", false},
		{"é", false},
	}
	for _, tc := range cases {
		if got := validName(tc.name); got != tc.want {
			t.Errorf("validName(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestValidNote checks the note rule's boundaries.
func TestValidNote(t *testing.T) {
	cases := []struct {
		name string
		note string
		want bool
	}{
		{"empty", "", true},
		{"200 ascii", strings.Repeat("a", 200), true},
		{"201 ascii", strings.Repeat("a", 201), false},
		{"200 code points", strings.Repeat("家", 200), true},
		{"201 code points", strings.Repeat("家", 201), false},
		{"newline", "a\nb", false},
		{"tab", "a\tb", false},
		{"delete", "a\x7fb", false},
	}
	for _, tc := range cases {
		if got := validNote(tc.note); got != tc.want {
			t.Errorf("validNote(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestValidKeyID checks the key id rule.
func TestValidKeyID(t *testing.T) {
	cases := []struct {
		id   string
		want bool
	}{
		{"7k2m9x4q", true},
		{"00000000", true},
		{"7k2m9x4", false},
		{"7k2m9x4q0", false},
		{"7K2M9X4Q", false},
		{"7k2m9x4i", false},
		{"7k2m9x4l", false},
		{"7k2m9x4o", false},
		{"7k2m9x4u", false},
	}
	for _, tc := range cases {
		if got := validKeyID(tc.id); got != tc.want {
			t.Errorf("validKeyID(%q) = %v, want %v", tc.id, got, tc.want)
		}
	}
}

// TestLoadDoesNotEchoSecretValues checks that an invalid file's error names the
// line but never repeats a key or a hash written into it.
func TestLoadDoesNotEchoSecretValues(t *testing.T) {
	key, err := newKey()
	if err != nil {
		t.Fatalf("newKey: %v", err)
	}
	upperHash := "sha256:" + strings.ToUpper(strings.TrimPrefix(testHashA, "sha256:"))
	cases := []struct {
		name   string
		body   string
		line   int
		secret string
	}{
		{
			name:   "hash holds a key",
			body:   fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n", key),
			line:   5,
			secret: key,
		},
		{
			name:   "hash holds upper-case hex",
			body:   fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n", upperHash),
			line:   5,
			secret: upperHash,
		},
		{
			name:   "id holds a key",
			body:   fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: %q\n        hash: %q\n", key, testHashA),
			line:   4,
			secret: key,
		},
		{
			name:   "user name holds a key",
			body:   fmt.Sprintf("users:\n  %s: {}\n", key),
			line:   2,
			secret: key,
		},
		{
			name:   "field name holds a key",
			body:   fmt.Sprintf("users:\n  alice:\n    %s: true\n", key),
			line:   3,
			secret: key,
		},
		{
			name:   "duplicate name holds a key",
			body:   fmt.Sprintf("users:\n  %s: {}\n  %s: {}\n", key, key),
			line:   3,
			secret: key,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeUsersFile(t, tc.body)
			_, err := Load(path)
			var fe *FileError
			if !errors.As(err, &fe) {
				t.Fatalf("Load() = %T %v, want *FileError", err, err)
			}
			if fe.Line != tc.line {
				t.Errorf("FileError.Line = %d, want %d (error: %v)", fe.Line, tc.line, err)
			}
			if got := err.Error(); strings.Contains(got, tc.secret) || strings.Contains(got, strings.ToLower(tc.secret)) {
				t.Errorf("error %q repeats the secret %q", got, tc.secret)
			}
			if want := fmt.Sprintf("line %d", tc.line); !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not name %q", err, want)
			}
		})
	}
}

// TestLoadAcceptsNumericUserName checks that a hand-written user name is judged
// by the name rule rather than by the YAML scalar tag.
func TestLoadAcceptsNumericUserName(t *testing.T) {
	path := writeUsersFile(t, "users:\n  123: {}\n")
	file, err := Load(path)
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if len(file.Users) != 1 || file.Users[0].Name != "123" {
		t.Fatalf("users = %+v, want one user named 123", file.Users)
	}
}

// TestValidHash checks the hash rule.
func TestValidHash(t *testing.T) {
	lower := strings.Repeat("a", 64)
	cases := []struct {
		hash string
		want bool
	}{
		{"sha256:" + lower, true},
		{"sha256:" + strings.Repeat("0", 64), true},
		{"sha256:" + strings.Repeat("a", 63), false},
		{"sha256:" + strings.Repeat("a", 65), false},
		{"SHA256:" + lower, false},
		{"sha256:" + strings.ToUpper(lower), false},
		{"sha256:" + strings.Repeat("g", 64), false},
		{"md5:" + lower, false},
		{"", false},
	}
	for _, tc := range cases {
		if got := validHash(tc.hash); got != tc.want {
			t.Errorf("validHash(%q) = %v, want %v", tc.hash, got, tc.want)
		}
	}
}
