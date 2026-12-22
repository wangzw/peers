package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const editorBody = `# top comment
broker:
  listen: 127.0.0.1:7777
  alias: box  # alias comment
relays:
  home:
    address: Relay.Example.Net.:17444 # the relay host
    api_key: ` + relayTestSecret + `
    fingerprint: abc
  backup:
    address: backup.example.net:17446
    api_key: ` + relayTestSecret + `
    register: false
extra:
  keep: value
`

func ptrString(s string) *string { return &s }

func ptrBool(b bool) *bool { return &b }

func writeEditorRelays(t *testing.T, body string, mode os.FileMode) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "relays.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write relays file: %v", err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod relays file: %v", err)
	}
	return path
}

// editorFiles names the relays file at path and the configuration file beside
// it that gives a new relays file its owner, group and mode.
func editorFiles(path string) RelayFiles {
	return RelayFiles{
		ConfigFile: filepath.Join(filepath.Dir(path), "config.yaml"),
		RelaysFile: path,
	}
}

func editorEntries(t *testing.T, path string) map[string]RelayEntry {
	t.Helper()
	r, err := ReadRelayEntries(editorFiles(path))
	if err != nil {
		t.Fatalf("ReadRelayEntries: %v", err)
	}
	out := make(map[string]RelayEntry)
	for _, e := range r.Entries() {
		out[e.Name] = e
	}
	return out
}

func fileStat(t *testing.T, path string) (uid, gid uint32, mode os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("stat has no owner information")
	}
	return st.Uid, st.Gid, info.Mode().Perm()
}

// requireNoTemporaryFile checks that the configuration file's directory holds
// no file besides it.
func requireNoTemporaryFile(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatalf("read config directory: %v", err)
	}
	for _, entry := range entries {
		if entry.Name() != filepath.Base(path) {
			t.Errorf("a temporary file was left behind: %s", entry.Name())
		}
	}
}

func requireContains(t *testing.T, path string, wants ...string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read config file: %v", err)
	}
	for _, want := range wants {
		if !strings.Contains(string(data), want) {
			t.Errorf("the file lost %q:\n%s", want, data)
		}
	}
}

// TestEditRelayEntriesAddKeepsFile checks that Add appends an entry with its
// four fields and keeps every comment, other key, owner, group and mode.
func TestEditRelayEntriesAddKeepsFile(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o640)
	beforeUID, beforeGID, _ := fileStat(t, path)

	digest, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "Office.Example.NET.:17447", APIKey: relayTestSecret, Register: true, TrustSelfSigned: true})
	})
	if err != nil {
		t.Fatalf("EditRelayEntries(Add): %v", err)
	}
	if want := digestOf(readConfigBytes(t, path)); digest != want {
		t.Errorf("digest = %q, want the file's %q", digest, want)
	}
	requireContains(t, path, "# top comment", "# alias comment", "# the relay host", "keep: value", "address: office.example.net:17447", "register: true", "trust_self_signed: true")

	entries := editorEntries(t, path)
	office, ok := entries["office"]
	if !ok {
		t.Fatalf("no office entry: %v", entries)
	}
	if office.Address != "office.example.net:17447" || office.APIKey != relayTestSecret || !office.Register || !office.TrustSelfSigned {
		t.Errorf("office = %+v, want the added entry", office)
	}
	if got := entries["home"]; got.Address != "relay.example.net:17444" {
		t.Errorf("home changed: %+v", got)
	}
	uid, gid, mode := fileStat(t, path)
	if uid != beforeUID || gid != beforeGID {
		t.Errorf("owner:group = %d:%d, want %d:%d", uid, gid, beforeUID, beforeGID)
	}
	if mode != 0o640 {
		t.Errorf("mode = %04o, want 0640", mode)
	}
}

// TestEditRelayEntriesChangeKeepsComments checks that Change replaces the named
// fields in place, keeps their comments and removes an obsolete fingerprint.
func TestEditRelayEntriesChangeKeepsComments(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o600)

	_, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Change("home", RelayChange{
			Address:         ptrString("New.Example.NET.:17448"),
			APIKey:          ptrString("prk_" + strings.Repeat("z", 52)),
			Register:        ptrBool(false),
			TrustSelfSigned: ptrBool(true),
		})
	})
	if err != nil {
		t.Fatalf("EditRelayEntries(Change): %v", err)
	}
	data := readConfigBytes(t, path)
	if strings.Contains(string(data), "fingerprint") {
		t.Errorf("the fingerprint field was kept:\n%s", data)
	}
	requireContains(t, path, "# top comment", "# alias comment", "# the relay host", "keep: value", "address: new.example.net:17448", "trust_self_signed: true")

	home := editorEntries(t, path)["home"]
	if home.Address != "new.example.net:17448" || home.Register || !home.TrustSelfSigned {
		t.Errorf("home = %+v, want the changed entry", home)
	}
	if backup := editorEntries(t, path)["backup"]; backup.Address != "backup.example.net:17446" || backup.Register {
		t.Errorf("backup changed: %+v", backup)
	}
}

// TestEditRelayEntriesDefaultPort checks that Add and Change write a port-less
// address in canonical form on port 443, and that a hand-written port-less
// value survives a change of another field.
func TestEditRelayEntriesDefaultPort(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o600)
	if _, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net", APIKey: relayTestSecret, Register: true})
	}); err != nil {
		t.Fatalf("EditRelayEntries(Add): %v", err)
	}
	if got := editorEntries(t, path)["office"].Address; got != "office.example.net:443" {
		t.Errorf("added address = %q, want office.example.net:443", got)
	}
	requireContains(t, path, "address: office.example.net:443")

	if _, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Change("home", RelayChange{Address: ptrString("new.example.net")})
	}); err != nil {
		t.Fatalf("EditRelayEntries(Change): %v", err)
	}
	if got := editorEntries(t, path)["home"].Address; got != "new.example.net:443" {
		t.Errorf("changed address = %q, want new.example.net:443", got)
	}
	requireContains(t, path, "address: new.example.net:443")

	handwritten := writeEditorRelays(t, "relays:\n  home:\n    address: hand.example.net\n    api_key: "+relayTestSecret+"\n", 0o600)
	if _, err := EditRelayEntries(editorFiles(handwritten), func(r *RelayEntries) error {
		return r.Change("home", RelayChange{Register: ptrBool(false)})
	}); err != nil {
		t.Fatalf("EditRelayEntries(Change register): %v", err)
	}
	if got := editorEntries(t, handwritten)["home"].Address; got != "hand.example.net:443" {
		t.Errorf("loaded hand-written address = %q, want hand.example.net:443", got)
	}
	requireContains(t, handwritten, "address: hand.example.net")
	if data := string(readConfigBytes(t, handwritten)); strings.Contains(data, "address: hand.example.net:443") {
		t.Errorf("the hand-written address was rewritten:\n%s", data)
	}
}

// TestEditRelayEntriesRemoveKeepsFile checks that Remove drops only the named
// entry and keeps the rest of the file.
func TestEditRelayEntriesRemoveKeepsFile(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o600)

	if _, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error { return r.Remove("home") }); err != nil {
		t.Fatalf("EditRelayEntries(Remove): %v", err)
	}
	requireContains(t, path, "# top comment", "# alias comment", "keep: value", "backup.example.net:17446")
	entries := editorEntries(t, path)
	if _, ok := entries["home"]; ok {
		t.Errorf("home is still present: %v", entries)
	}
	if _, ok := entries["backup"]; !ok {
		t.Errorf("backup disappeared: %v", entries)
	}
}

// TestRelayEntriesAddExisting checks the text and sentinel of a duplicate Add.
func TestRelayEntriesAddExisting(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o600)
	before := readConfigBytes(t, path)

	_, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "home", Address: "other.example.net:17449", APIKey: relayTestSecret})
	})
	if !errors.Is(err, ErrRelayEntryExists) {
		t.Fatalf("Add(existing) error = %v, want ErrRelayEntryExists", err)
	}
	want := `relay entry "home" already exists in ` + path + `; change it with peers relay change home`
	if err.Error() != want {
		t.Errorf("Add(existing) text = %q, want %q", err.Error(), want)
	}
	if got := readConfigBytes(t, path); string(got) != string(before) {
		t.Error("the file changed after a refused Add")
	}
}

// TestRelayEntriesChangeRemoveMissing checks the unknown-entry text of Change
// and Remove.
func TestRelayEntriesChangeRemoveMissing(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o600)
	before := readConfigBytes(t, path)
	want := `relay entry "missing" does not exist in ` + path + `; add it with peers relay add missing`

	for _, tc := range []struct {
		name string
		edit func(*RelayEntries) error
	}{
		{"change", func(r *RelayEntries) error { return r.Change("missing", RelayChange{Register: ptrBool(true)}) }},
		{"remove", func(r *RelayEntries) error { return r.Remove("missing") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := EditRelayEntries(editorFiles(path), tc.edit)
			if !errors.Is(err, ErrUnknownRelay) {
				t.Fatalf("%s(missing) error = %v, want ErrUnknownRelay", tc.name, err)
			}
			if err.Error() != want {
				t.Errorf("%s(missing) text = %q, want %q", tc.name, err.Error(), want)
			}
			if got := readConfigBytes(t, path); string(got) != string(before) {
				t.Errorf("the file changed after a refused %s", tc.name)
			}
		})
	}
}

// TestReadRelayEntriesMissingFile checks that a missing file reads as no
// entries and that EditRelayEntries creates it with its directory.
func TestReadRelayEntriesMissingFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "relays.yaml")

	r, err := ReadRelayEntries(editorFiles(path))
	if err != nil {
		t.Fatalf("ReadRelayEntries(missing): %v", err)
	}
	if got := r.Entries(); len(got) != 0 {
		t.Fatalf("entries of a missing file = %v, want none", got)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ReadRelayEntries created the file: %v", err)
	}

	digest, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "home", Address: "relay.example.net:17444", APIKey: relayTestSecret})
	})
	if err != nil {
		t.Fatalf("EditRelayEntries(missing): %v", err)
	}
	if want := digestOf(readConfigBytes(t, path)); digest != want {
		t.Errorf("digest = %q, want the file's %q", digest, want)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat created file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("created file mode = %04o, want 0600", info.Mode().Perm())
	}
	if entry := editorEntries(t, path)["home"]; entry.Address != "relay.example.net:17444" {
		t.Errorf("created entry = %+v", entry)
	}
}

// fakeRelaysOwnerInfo answers statRelaysOwnerFile for a configuration file
// owned by another account, which an unprivileged test cannot create.
type fakeRelaysOwnerInfo struct {
	mode os.FileMode
	st   syscall.Stat_t
}

func (f fakeRelaysOwnerInfo) Name() string       { return "config.yaml" }
func (f fakeRelaysOwnerInfo) Size() int64        { return 0 }
func (f fakeRelaysOwnerInfo) Mode() os.FileMode  { return f.mode }
func (f fakeRelaysOwnerInfo) ModTime() time.Time { return time.Time{} }
func (f fakeRelaysOwnerInfo) IsDir() bool        { return false }
func (f fakeRelaysOwnerInfo) Sys() any           { return &f.st }

// TestEditRelayEntriesCreatesWithConfigOwnerGroupMode checks that a new
// relays.yaml copies the configuration file's owner, group and mode through
// the stat and chown seams.
func TestEditRelayEntriesCreatesWithConfigOwnerGroupMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relays.yaml")

	oldStat := statRelaysOwnerFile
	statRelaysOwnerFile = func(string) (os.FileInfo, error) {
		return fakeRelaysOwnerInfo{mode: 0o640, st: syscall.Stat_t{Uid: 4242, Gid: 4343}}, nil
	}
	t.Cleanup(func() { statRelaysOwnerFile = oldStat })

	var gotUID, gotGID int
	oldChown := editorChown
	editorChown = func(_ *os.File, uid, gid int) error {
		gotUID, gotGID = uid, gid
		return nil
	}
	t.Cleanup(func() { editorChown = oldChown })

	if _, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "home", Address: "relay.example.net:17444", APIKey: relayTestSecret})
	}); err != nil {
		t.Fatalf("EditRelayEntries(create): %v", err)
	}
	if gotUID != 4242 || gotGID != 4343 {
		t.Errorf("chown = %d:%d, want 4242:4343 from the configuration file", gotUID, gotGID)
	}
	if _, _, mode := fileStat(t, path); mode != 0o640 {
		t.Errorf("created mode = %04o, want 0640 from the configuration file", mode)
	}
}

// TestRelayEditorIgnoresConfigSection checks that the editor reads and writes
// only relays.yaml: an entry of the configuration file's relays section is
// neither listed nor changed, and the configuration file keeps its bytes.
func TestRelayEditorIgnoresConfigSection(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	configBody := []byte("broker:\n  alias: box\nrelays:\n  legacy:\n    address: legacy.example.net:17444\n    api_key: " + relayTestSecret + "\n")
	if err := os.WriteFile(configPath, configBody, 0o600); err != nil {
		t.Fatalf("write configuration file: %v", err)
	}
	relaysPath := filepath.Join(dir, "relays.yaml")
	if err := os.WriteFile(relaysPath, []byte("relays:\n  home:\n    address: relay.example.net:17444\n    api_key: "+relayTestSecret+"\n"), 0o600); err != nil {
		t.Fatalf("write relays file: %v", err)
	}
	files := RelayFiles{ConfigFile: configPath, RelaysFile: relaysPath}

	r, err := ReadRelayEntries(files)
	if err != nil {
		t.Fatalf("ReadRelayEntries: %v", err)
	}
	names := map[string]bool{}
	for _, e := range r.Entries() {
		names[e.Name] = true
	}
	if names["legacy"] || !names["home"] {
		t.Fatalf("entries = %v, want only the relays file's home entry", names)
	}

	if _, err := EditRelayEntries(files, func(r *RelayEntries) error {
		return r.Change("legacy", RelayChange{Register: ptrBool(false)})
	}); !errors.Is(err, ErrUnknownRelay) {
		t.Fatalf("Change(legacy) error = %v, want ErrUnknownRelay", err)
	}
	if _, err := EditRelayEntries(files, func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret})
	}); err != nil {
		t.Fatalf("EditRelayEntries(Add): %v", err)
	}
	if !strings.Contains(string(readConfigBytes(t, relaysPath)), "office.example.net:17447") {
		t.Error("the new entry was not written to relays.yaml")
	}
	if got := readConfigBytes(t, configPath); string(got) != string(configBody) {
		t.Errorf("the configuration file changed:\n%s", got)
	}
}

// TestRelayEditorRefusesSymlink checks that both functions refuse a symbolic
// link and leave its target alone.
func TestRelayEditorRefusesSymlink(t *testing.T) {
	target := writeEditorRelays(t, editorBody, 0o600)
	link := filepath.Join(t.TempDir(), "relays.yaml")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	want := link + " is a symbolic link; peers relay changes only a regular file"

	if _, err := ReadRelayEntries(editorFiles(link)); err == nil || err.Error() != want {
		t.Errorf("ReadRelayEntries(symlink) error = %v, want %q", err, want)
	}
	before := readConfigBytes(t, target)
	if _, err := EditRelayEntries(editorFiles(link), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret})
	}); err == nil || err.Error() != want {
		t.Errorf("EditRelayEntries(symlink) error = %v, want %q", err, want)
	}
	if got := readConfigBytes(t, target); string(got) != string(before) {
		t.Error("the symlink's target changed")
	}
}

// TestEditRelayEntriesLoadRuleFailures checks that a relay rule failure writes
// nothing, names the key and never carries the API key.
func TestEditRelayEntriesLoadRuleFailures(t *testing.T) {
	const badKey = "relay-key-value-do-not-print-42"
	cases := []struct {
		name   string
		body   string
		edit   func(*RelayEntries) error
		naming string
	}{
		{
			name: "invalid name", body: editorBody,
			edit: func(r *RelayEntries) error {
				return r.Add(RelayEntry{Name: "Bad", Address: "bad.example.net:17444", APIKey: relayTestSecret})
			},
			naming: "relays.Bad",
		},
		{
			name: "invalid address", body: editorBody,
			edit: func(r *RelayEntries) error {
				return r.Add(RelayEntry{Name: "office", Address: "bad!host:17444", APIKey: relayTestSecret})
			},
			naming: "relays.office.address",
		},
		{
			name: "duplicate address", body: editorBody,
			edit: func(r *RelayEntries) error {
				return r.Add(RelayEntry{Name: "office", Address: "Backup.Example.NET.:17446", APIKey: relayTestSecret})
			},
			naming: "relays",
		},
		{
			name: "invalid API key", body: editorBody,
			edit: func(r *RelayEntries) error {
				return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: badKey})
			},
			naming: "relays.office.api_key",
		},
		{
			name: "changed API key invalid", body: editorBody,
			edit:   func(r *RelayEntries) error { return r.Change("home", RelayChange{APIKey: ptrString(badKey)}) },
			naming: "relays.home.api_key",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeEditorRelays(t, tc.body, 0o600)
			before := readConfigBytes(t, path)

			_, err := EditRelayEntries(editorFiles(path), tc.edit)
			if err == nil {
				t.Fatal("EditRelayEntries accepted a load rule failure")
			}
			if !strings.Contains(err.Error(), tc.naming) {
				t.Errorf("error does not name %q: %v", tc.naming, err)
			}
			if strings.Contains(err.Error(), badKey) {
				t.Errorf("error carries the API key: %v", err)
			}
			if got := readConfigBytes(t, path); string(got) != string(before) {
				t.Error("the file changed after a load rule failure")
			}
			requireNoTemporaryFile(t, path)
		})
	}
}

// TestEditRelayEntriesNotOwner checks that a caller who is neither root nor the
// file's owner gets *KeepOwnerError and changes nothing.
func TestEditRelayEntriesNotOwner(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root is allowed to keep any owner")
	}
	path := writeEditorRelays(t, editorBody, 0o600)
	before := readConfigBytes(t, path)
	uid, _, _ := fileStat(t, path)

	oldEUID := editorEUID
	editorEUID = func() int { return int(uid) + 1 }
	t.Cleanup(func() { editorEUID = oldEUID })

	_, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret})
	})
	var keep *KeepOwnerError
	if !errors.As(err, &keep) {
		t.Fatalf("EditRelayEntries(not owner) error = %v, want *KeepOwnerError", err)
	}
	if keep.Path != path || keep.Mode.Perm() != 0o600 {
		t.Errorf("KeepOwnerError = %+v, want the path and mode", keep)
	}
	if keep.Owner == "" || keep.Group == "" {
		t.Errorf("KeepOwnerError owner:group = %q:%q, want names", keep.Owner, keep.Group)
	}
	if got := readConfigBytes(t, path); string(got) != string(before) {
		t.Error("the file changed for a caller that is not its owner")
	}
	requireNoTemporaryFile(t, path)
}

// TestEditRelayEntriesCannotKeepOwner checks that a failure to give the
// replacement file the original owner is reported before anything replaces the
// file, and leaves no temporary file.
func TestEditRelayEntriesCannotKeepOwner(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o640)
	before := readConfigBytes(t, path)

	oldChown := editorChown
	editorChown = func(*os.File, int, int) error { return errors.New("chown denied") }
	t.Cleanup(func() { editorChown = oldChown })

	_, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret})
	})
	var keep *KeepOwnerError
	if !errors.As(err, &keep) {
		t.Fatalf("EditRelayEntries(chown failure) error = %v, want *KeepOwnerError", err)
	}
	if got := readConfigBytes(t, path); string(got) != string(before) {
		t.Error("the file changed after a failed chown")
	}
	requireNoTemporaryFile(t, path)
}

// TestEditRelayEntriesConcurrentChange checks that a file changed between the
// read and the rename is reported and nothing is written.
func TestEditRelayEntriesConcurrentChange(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o600)
	concurrent := []byte("# written by another program\nbroker:\n  alias: other\n")

	oldBefore := editorBeforeRename
	editorBeforeRename = func() {
		if err := os.WriteFile(path, concurrent, 0o600); err != nil {
			t.Errorf("write the concurrent change: %v", err)
		}
	}
	t.Cleanup(func() { editorBeforeRename = oldBefore })

	_, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret})
	})
	if err == nil || !strings.Contains(err.Error(), "changed while it was being edited; run the command again") {
		t.Fatalf("EditRelayEntries(concurrent change) error = %v, want the changed-during-edit error", err)
	}
	if got := readConfigBytes(t, path); string(got) != string(concurrent) {
		t.Error("the editor replaced the concurrently written file")
	}
	requireNoTemporaryFile(t, path)
}

// TestEditRelayEntriesRefusesFifthRegistration checks the limit on entries set
// to register against the edit's result: a valid file with four registering
// entries and a fifth not registering is refused when the edit turns the fifth
// on, the file keeps its bytes and no temporary file is left behind.
func TestEditRelayEntriesRefusesFifthRegistration(t *testing.T) {
	const body = `relays:
  r1:
    address: r1.example.net:17444
    api_key: ` + relayTestSecret + `
    register: true
  r2:
    address: r2.example.net:17445
    api_key: ` + relayTestSecret + `
    register: true
  r3:
    address: r3.example.net:17446
    api_key: ` + relayTestSecret + `
    register: true
  r4:
    address: r4.example.net:17447
    api_key: ` + relayTestSecret + `
    register: true
  r5:
    address: r5.example.net:17448
    api_key: ` + relayTestSecret + `
    register: false
`
	path := writeEditorRelays(t, body, 0o600)
	before := readConfigBytes(t, path)

	_, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Change("r5", RelayChange{Register: ptrBool(true)})
	})
	if err == nil {
		t.Fatal("EditRelayEntries accepted a fifth registering entry")
	}
	for _, want := range []string{"relays", "at most 4"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not state %q: %v", want, err)
		}
	}
	if got := readConfigBytes(t, path); string(got) != string(before) {
		t.Error("the file changed after the refused edit")
	}
	requireNoTemporaryFile(t, path)
}

// TestEditRelayEntriesConcurrentCreate checks that creating a missing file
// fails when another writer creates it first, keeps that writer's bytes and
// leaves no temporary file.
func TestEditRelayEntriesConcurrentCreate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "relays.yaml")
	concurrent := []byte("# written by another program\nbroker:\n  alias: other\n")

	oldBefore := editorBeforeCreate
	editorBeforeCreate = func() {
		if err := os.WriteFile(path, concurrent, 0o600); err != nil {
			t.Errorf("create the file concurrently: %v", err)
		}
	}
	t.Cleanup(func() { editorBeforeCreate = oldBefore })

	_, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret})
	})
	want := path + " changed while it was being edited; run the command again"
	if err == nil || err.Error() != want {
		t.Fatalf("EditRelayEntries(concurrent create) error = %v, want %q", err, want)
	}
	if got := readConfigBytes(t, path); string(got) != string(concurrent) {
		t.Error("the editor replaced the concurrently created file")
	}
	requireNoTemporaryFile(t, path)
}

// TestEditRelayEntriesDigestAfterDirectorySyncFailure checks that a failure to
// sync the directory after the rename still returns the digest of the bytes now
// in the file.
func TestEditRelayEntriesDigestAfterDirectorySyncFailure(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o600)

	oldSync := editorSyncDir
	editorSyncDir = func(string) error { return errors.New("directory sync failed") }
	t.Cleanup(func() { editorSyncDir = oldSync })

	digest, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret})
	})
	if err == nil || !strings.Contains(err.Error(), "directory sync failed") {
		t.Fatalf("EditRelayEntries(directory sync failure) error = %v, want the sync error", err)
	}
	data := readConfigBytes(t, path)
	if !strings.Contains(string(data), "office.example.net:17447") {
		t.Error("the edit was not written before the sync failure")
	}
	if want := digestOf(data); digest != want {
		t.Errorf("digest = %q, want the written bytes' %q", digest, want)
	}
}

// TestEditRelayEntriesNoChange checks that an edit that changes nothing writes
// nothing and returns the file's digest.
func TestEditRelayEntriesNoChange(t *testing.T) {
	path := writeEditorRelays(t, editorBody, 0o600)
	before := readConfigBytes(t, path)

	digest, err := EditRelayEntries(editorFiles(path), func(*RelayEntries) error { return nil })
	if err != nil {
		t.Fatalf("EditRelayEntries(no change): %v", err)
	}
	if want := digestOf(before); digest != want {
		t.Errorf("digest = %q, want %q", digest, want)
	}
	if got := readConfigBytes(t, path); string(got) != string(before) {
		t.Error("the file changed although the edit changed nothing")
	}
}

// TestValidRelayAPIKey checks that the exported form check is the load rule.
func TestValidRelayAPIKey(t *testing.T) {
	valid := relayTestSecret
	for _, key := range []string{
		valid,
		"",
		"prk_short",
		"prk_" + strings.Repeat("A", 52),
		"prk_" + strings.Repeat("z", 51) + "!",
	} {
		if got, want := ValidRelayAPIKey(key), relayproto.ValidAPIKey(key); got != want {
			t.Errorf("ValidRelayAPIKey(%q) = %v, want %v", key, got, want)
		}
	}
}

// TestRelayFilesFor checks the configuration and relays files each mode uses.
func TestRelayFilesFor(t *testing.T) {
	home := t.TempDir()
	oldHome := homeDirSource
	homeDirSource = func() (string, error) { return home, nil }
	t.Cleanup(func() { homeDirSource = oldHome })

	got, err := RelayFilesFor(ModeUser)
	if err != nil {
		t.Fatalf("RelayFilesFor(ModeUser): %v", err)
	}
	want := RelayFiles{
		ConfigFile: filepath.Join(home, ".peers", "config.yaml"),
		RelaysFile: filepath.Join(home, ".peers", "relays.yaml"),
	}
	if got != want {
		t.Errorf("RelayFilesFor(ModeUser) = %+v, want %+v", got, want)
	}

	system, err := RelayFilesFor(ModeSystem)
	if err != nil {
		t.Fatalf("RelayFilesFor(ModeSystem): %v", err)
	}
	if want := (RelayFiles{ConfigFile: "/etc/peers/config.yaml", RelaysFile: "/etc/peers/relays.yaml"}); system != want {
		t.Errorf("RelayFilesFor(ModeSystem) = %+v, want %+v", system, want)
	}

	if _, err := RelayFilesFor(ModeEmbedded); err == nil {
		t.Error("RelayFilesFor(ModeEmbedded) accepted the embedded mode")
	}
}

// TestEditRelayEntriesReportsRemovalFailure checks that a new file linked into
// place whose temporary link cannot be removed is reported, with the digest of
// the bytes now in the file.
func TestEditRelayEntriesReportsRemovalFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relays.yaml")

	oldRemove := removeRelayFile
	removeRelayFile = func(string) error { return errors.New("cannot remove the temporary link") }
	t.Cleanup(func() { removeRelayFile = oldRemove })

	digest, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret})
	})
	if err == nil || !strings.Contains(err.Error(), "could not be removed") {
		t.Fatalf("EditRelayEntries(removal failure) error = %v, want the removal error", err)
	}
	if want := digestOf(readConfigBytes(t, path)); digest != want {
		t.Errorf("digest = %q, want the written bytes' %q", digest, want)
	}
}

func readConfigBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read config file: %v", err)
	}
	return data
}

// fileInode returns path's inode number.
func fileInode(t *testing.T, path string) uint64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("the file has no inode information")
	}
	return st.Ino
}

// TestRelayFilesForDir checks the files and KeyByVariableOnly flag of a
// persistence directory.
func TestRelayFilesForDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")
	files := RelayFilesForDir(dir)
	want := RelayFiles{
		ConfigFile:        filepath.Join(dir, "config.yaml"),
		RelaysFile:        filepath.Join(dir, "relays.yaml"),
		KeyByVariableOnly: true,
	}
	if files != want {
		t.Errorf("RelayFilesForDir(%q) = %+v, want %+v", dir, files, want)
	}
}

// TestEditRelayEntriesAPIKeyEnv checks that Add writes api_key_env when the
// entry names a variable, and that Change swaps api_key and api_key_env each
// for the other.
func TestEditRelayEntriesAPIKeyEnv(t *testing.T) {
	path := writeEditorRelays(t, "relays:\n  home:\n    address: relay.example.net:17444\n    api_key: "+relayTestSecret+"\n", 0o600)

	if _, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "ci", Address: "ci.example.net:17445", APIKeyEnv: "PEERS_RELAY_API_KEY_CI", Register: false})
	}); err != nil {
		t.Fatalf("Add(api_key_env): %v", err)
	}
	ci := editorEntries(t, path)["ci"]
	if ci.APIKeyEnv != "PEERS_RELAY_API_KEY_CI" || ci.APIKey != "" || ci.Register {
		t.Errorf("added ci = %+v, want APIKeyEnv PEERS_RELAY_API_KEY_CI and no key", ci)
	}
	data := string(readConfigBytes(t, path))
	if strings.Contains(data, "ci:\n    address: ci.example.net:17445\n    api_key:") {
		t.Errorf("Add wrote api_key for an api_key_env entry:\n%s", data)
	}
	requireContains(t, path, "api_key_env: PEERS_RELAY_API_KEY_CI")

	if _, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Change("home", RelayChange{APIKeyEnv: ptrString("PEERS_KEY_HOME")})
	}); err != nil {
		t.Fatalf("Change(api_key_env): %v", err)
	}
	home := editorEntries(t, path)["home"]
	if home.APIKeyEnv != "PEERS_KEY_HOME" || home.APIKey != "" {
		t.Errorf("home after Change(api_key_env) = %+v, want only APIKeyEnv", home)
	}
	data = string(readConfigBytes(t, path))
	if strings.Contains(data, relayTestSecret) {
		t.Errorf("the stored key was kept after Change(api_key_env):\n%s", data)
	}
	requireContains(t, path, "api_key_env: PEERS_KEY_HOME")

	if _, err := EditRelayEntries(editorFiles(path), func(r *RelayEntries) error {
		return r.Change("ci", RelayChange{APIKey: ptrString(relayTestSecret)})
	}); err != nil {
		t.Fatalf("Change(api_key): %v", err)
	}
	ci = editorEntries(t, path)["ci"]
	if ci.APIKey != relayTestSecret || ci.APIKeyEnv != "" {
		t.Errorf("ci after Change(api_key) = %+v, want only APIKey", ci)
	}
	data = string(readConfigBytes(t, path))
	if strings.Contains(data, "PEERS_RELAY_API_KEY_CI") {
		t.Errorf("api_key_env was kept after Change(api_key):\n%s", data)
	}
}

// TestEditRelayEntriesKeyByVariableOnlyRefusesStoredKey checks that a
// KeyByVariableOnly file refuses Add and Change that would store api_key, and
// writes nothing, leaving content and inode unchanged.
func TestEditRelayEntriesKeyByVariableOnlyRefusesStoredKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "relays.yaml")
	writeRelaysTestFile(t, path, "relays:\n  home:\n    address: relay.example.net:17444\n    api_key_env: PEERS_KEY_HOME\n")
	files := RelayFilesForDir(dir)
	before := readConfigBytes(t, path)
	beforeInode := fileInode(t, path)

	for _, tc := range []struct {
		name string
		edit func(*RelayEntries) error
	}{
		{name: "add with key", edit: func(r *RelayEntries) error {
			return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17445", APIKey: relayTestSecret, Register: true})
		}},
		{name: "change with key", edit: func(r *RelayEntries) error {
			return r.Change("home", RelayChange{APIKey: ptrString(relayTestSecret)})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := EditRelayEntries(files, tc.edit)
			if !errors.Is(err, ErrStoredRelayKey) {
				t.Fatalf("error = %v, want ErrStoredRelayKey", err)
			}
			if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("error = %v, want it to match ErrInvalidValue too", err)
			}
			if strings.Contains(err.Error(), relayTestSecret) {
				t.Errorf("error %q carries the relay API key", err.Error())
			}
			if !strings.Contains(err.Error(), "--key-env") {
				t.Errorf("error %q does not name --key-env", err.Error())
			}
			if !strings.Contains(err.Error(), "--dir "+dir) {
				t.Errorf("error %q does not name --dir %s", err.Error(), dir)
			}
			if got := readConfigBytes(t, path); string(got) != string(before) {
				t.Errorf("the file changed after a refused edit:\n%s", got)
			}
			if got := fileInode(t, path); got != beforeInode {
				t.Errorf("the file inode changed from %d to %d after a refused edit", beforeInode, got)
			}
			requireNoTemporaryFile(t, path)
		})
	}

	if _, err := EditRelayEntries(files, func(r *RelayEntries) error {
		return r.Add(RelayEntry{Name: "ci", Address: "ci.example.net:17445", APIKeyEnv: "PEERS_RELAY_API_KEY_CI", Register: true})
	}); err != nil {
		t.Fatalf("Add(api_key_env) into a KeyByVariableOnly file: %v", err)
	}
}

// TestEditRelayEntriesStoredKeyRepairRules checks that while an entry of a
// KeyByVariableOnly file stores api_key only setting api_key_env on it and
// removing it are accepted, the other stored key stays byte for byte, and every
// other edit is refused naming the stored entry and both repairing edits.
func TestEditRelayEntriesStoredKeyRepairRules(t *testing.T) {
	oldKey := testRelayKey("old")
	otherKey := testRelayKey("other")
	body := "relays:\n  home:\n    address: home.example.net:17444\n    api_key: " + oldKey + "\n  backup:\n    address: backup.example.net:17445\n    api_key: " + otherKey + "\n  ci:\n    address: ci.example.net:17446\n    api_key_env: PEERS_RELAY_API_KEY_CI\n"
	writeFiles := func(t *testing.T) (string, RelayFiles) {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, "relays.yaml")
		writeRelaysTestFile(t, path, body)
		return path, RelayFilesForDir(dir)
	}

	t.Run("change api_key_env on stored entry keeps the other key", func(t *testing.T) {
		path, files := writeFiles(t)
		if _, err := EditRelayEntries(files, func(r *RelayEntries) error {
			return r.Change("home", RelayChange{APIKeyEnv: ptrString("PEERS_KEY_HOME")})
		}); err != nil {
			t.Fatalf("repairing Change: %v", err)
		}
		entries := editorEntries(t, path)
		if got := entries["home"]; got.APIKeyEnv != "PEERS_KEY_HOME" || got.APIKey != "" {
			t.Errorf("home = %+v, want only APIKeyEnv", got)
		}
		if got := entries["backup"]; got.APIKey != otherKey {
			t.Errorf("backup = %+v, want its key kept", got)
		}
		data := string(readConfigBytes(t, path))
		if strings.Contains(data, oldKey) {
			t.Errorf("the repaired key is still in the file:\n%s", data)
		}
		requireContains(t, path, "api_key: "+otherKey, "api_key_env: PEERS_KEY_HOME", "api_key_env: PEERS_RELAY_API_KEY_CI")
	})

	t.Run("remove stored entry", func(t *testing.T) {
		path, files := writeFiles(t)
		if _, err := EditRelayEntries(files, func(r *RelayEntries) error { return r.Remove("home") }); err != nil {
			t.Fatalf("removing stored entry: %v", err)
		}
		entries := editorEntries(t, path)
		if _, ok := entries["home"]; ok {
			t.Error("home is still present after Remove")
		}
		if got := entries["backup"]; got.APIKey != otherKey {
			t.Errorf("backup = %+v, want its key kept", got)
		}
	})

	refused := []struct {
		name   string
		edit   func(*RelayEntries) error
		naming string
	}{
		{name: "add", edit: func(r *RelayEntries) error {
			return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKeyEnv: "PEERS_KEY_OFFICE", Register: true})
		}, naming: "home"},
		{name: "change field on stored entry", edit: func(r *RelayEntries) error {
			return r.Change("home", RelayChange{Address: ptrString("new.example.net:17448")})
		}, naming: "home"},
		{name: "change key on stored entry", edit: func(r *RelayEntries) error {
			return r.Change("home", RelayChange{APIKey: ptrString(relayTestSecret)})
		}, naming: "home"},
		{name: "change variable entry", edit: func(r *RelayEntries) error {
			return r.Change("ci", RelayChange{APIKeyEnv: ptrString("PEERS_KEY_CI")})
		}, naming: "home"},
		{name: "remove variable entry", edit: func(r *RelayEntries) error { return r.Remove("ci") }, naming: "home"},
	}
	for _, tc := range refused {
		t.Run("refused "+tc.name, func(t *testing.T) {
			path, files := writeFiles(t)
			before := readConfigBytes(t, path)
			beforeInode := fileInode(t, path)
			_, err := EditRelayEntries(files, tc.edit)
			if !errors.Is(err, ErrStoredRelayKey) {
				t.Fatalf("error = %v, want ErrStoredRelayKey", err)
			}
			dir := filepath.Dir(path)
			for _, want := range []string{tc.naming, "peers relay change " + tc.naming + " --dir " + dir + " --key-env", "peers relay remove " + tc.naming + " --dir " + dir} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err.Error(), want)
				}
			}
			if got := readConfigBytes(t, path); string(got) != string(before) {
				t.Errorf("the file changed after a refused edit:\n%s", got)
			}
			if got := fileInode(t, path); got != beforeInode {
				t.Errorf("the file inode changed from %d to %d after a refused edit", beforeInode, got)
			}
		})
	}

	t.Run("last stored entry removed allows other edits", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "relays.yaml")
		writeRelaysTestFile(t, path, "relays:\n  home:\n    address: home.example.net:17444\n    api_key: "+oldKey+"\n")
		files := RelayFilesForDir(dir)
		if _, err := EditRelayEntries(files, func(r *RelayEntries) error { return r.Remove("home") }); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		if _, err := EditRelayEntries(files, func(r *RelayEntries) error {
			return r.Add(RelayEntry{Name: "ci", Address: "ci.example.net:17446", APIKeyEnv: "PEERS_RELAY_API_KEY_CI", Register: true})
		}); err != nil {
			t.Fatalf("Add after removing the stored entry: %v", err)
		}
	})
}

// TestEditRelayEntriesRefusesBothKeyForms checks that Add and Change refuse an
// entry carrying both api_key and api_key_env, naming the entry and changing
// nothing.
func TestEditRelayEntriesRefusesBothKeyForms(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*RelayEntries) error
	}{
		{name: "add both forms", edit: func(r *RelayEntries) error {
			return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKey: relayTestSecret, APIKeyEnv: "PEERS_KEY_OFFICE", Register: true})
		}},
		{name: "change both forms", edit: func(r *RelayEntries) error {
			return r.Change("home", RelayChange{APIKey: ptrString(relayTestSecret), APIKeyEnv: ptrString("PEERS_KEY_HOME")})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeEditorRelays(t, "relays:\n  home:\n    address: home.example.net:17444\n    api_key: "+relayTestSecret+"\n", 0o600)
			before := readConfigBytes(t, path)
			beforeInode := fileInode(t, path)
			_, err := EditRelayEntries(editorFiles(path), tc.edit)
			if !errors.Is(err, ErrInvalidValue) {
				t.Fatalf("error = %v, want ErrInvalidValue", err)
			}
			wantName := "relays.office"
			if tc.name == "change both forms" {
				wantName = "relays.home"
			}
			if !strings.Contains(err.Error(), wantName) {
				t.Errorf("error %q does not name %s", err.Error(), wantName)
			}
			if strings.Contains(err.Error(), relayTestSecret) {
				t.Errorf("error %q carries the relay API key", err.Error())
			}
			if got := readConfigBytes(t, path); string(got) != string(before) {
				t.Errorf("the file changed after a refused edit:\n%s", got)
			}
			if got := fileInode(t, path); got != beforeInode {
				t.Errorf("the file inode changed from %d to %d after a refused edit", beforeInode, got)
			}
		})
	}
}

// TestEditRelayEntriesRefusesKeyShapedVariableName checks that Add and Change
// refuse an api_key_env that has the form of a relay API key, naming the entry
// and never carrying the name, and change nothing.
func TestEditRelayEntriesRefusesKeyShapedVariableName(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*RelayEntries) error
		key  string
	}{
		{name: "add", edit: func(r *RelayEntries) error {
			return r.Add(RelayEntry{Name: "office", Address: "office.example.net:17447", APIKeyEnv: relayTestSecret, Register: true})
		}, key: "relays.office"},
		{name: "change", edit: func(r *RelayEntries) error {
			return r.Change("home", RelayChange{APIKeyEnv: ptrString(relayTestSecret)})
		}, key: "relays.home"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeEditorRelays(t, "relays:\n  home:\n    address: home.example.net:17444\n    api_key: "+relayTestSecret+"\n", 0o600)
			before := readConfigBytes(t, path)
			beforeInode := fileInode(t, path)
			_, err := EditRelayEntries(editorFiles(path), tc.edit)
			if !errors.Is(err, ErrInvalidValue) {
				t.Fatalf("error = %v, want ErrInvalidValue", err)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Errorf("error %q does not name %s", err.Error(), tc.key)
			}
			if strings.Contains(err.Error(), relayTestSecret) {
				t.Errorf("error %q carries the key-shaped variable name", err.Error())
			}
			if got := readConfigBytes(t, path); string(got) != string(before) {
				t.Errorf("the file changed after a refused edit:\n%s", got)
			}
			if got := fileInode(t, path); got != beforeInode {
				t.Errorf("the file inode changed from %d to %d after a refused edit", beforeInode, got)
			}
		})
	}
}
