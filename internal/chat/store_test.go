package chat

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/envelope"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "chat")
	mustMkdir(t, dir, 0o700)
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func mustCreate(t *testing.T, s *Store, name string, defaultTopics []string) *Running {
	t.Helper()
	r, err := s.Create(name, defaultTopics, nil)
	if err != nil {
		t.Fatalf("Create(%q): %v", name, err)
	}
	return r
}

func closeRunning(t *testing.T, r *Running) {
	t.Helper()
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func assertSession(t *testing.T, got, want Session) {
	t.Helper()
	if got.ID != want.ID || got.Name != want.Name || !got.CreatedAt.Equal(want.CreatedAt) ||
		!reflect.DeepEqual(got.DefaultTopics, want.DefaultTopics) ||
		!reflect.DeepEqual(got.Topics, want.Topics) {
		t.Fatalf("session = %+v, want %+v", got, want)
	}
}

// TestOpenCreatesDirectory checks that Open creates both levels at 0700.
func TestOpenCreatesDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".peers", "chat")
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	if s.dir != dir {
		t.Fatalf("Store.dir = %q, want %q", s.dir, dir)
	}
	mustPerm(t, filepath.Dir(dir), 0o700)
	mustPerm(t, dir, 0o700)
}

// TestOpenDirectoryCheck checks that Open reports the directory texts and wraps
// any other creation failure.
func TestOpenDirectoryCheck(t *testing.T) {
	t.Run("symbolic link", func(t *testing.T) {
		base := t.TempDir()
		target := filepath.Join(base, "target")
		mustMkdir(t, target, 0o700)
		link := filepath.Join(base, "chat")
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("Symlink: %v", err)
		}
		want := fmt.Sprintf("%s is not a directory owned by this account", link)
		if _, err := Open(link); err == nil || err.Error() != want {
			t.Fatalf("Open(%s) = %v, want %q", link, err, want)
		}
	})

	t.Run("group permission", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "chat")
		mustMkdir(t, dir, 0o750)
		want := fmt.Sprintf("%s must not be accessible to other accounts; fix it with chmod 700 %s", dir, dir)
		if _, err := Open(dir); err == nil || err.Error() != want {
			t.Fatalf("Open(%s) = %v, want %q", dir, err, want)
		}
	})

	t.Run("missing grandparent", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "missing", ".peers", "chat")
		_, err := Open(dir)
		want := "cannot open the chat directory " + dir + ": "
		if err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Fatalf("Open(%s) = %v, want a prefix %q", dir, err, want)
		}
	})
}

// TestCreateSession checks that Create stores a private session directory with
// its session file and run lock, and that what it returns is what List and
// Resume later read.
func TestCreateSession(t *testing.T) {
	s := openTestStore(t)
	withUmask(t, 0o277)
	want := []string{"github.com/org/repo"}
	r := mustCreate(t, s, "alice", want)
	sess := r.Session()

	if !isSessionID(sess.ID) {
		t.Fatalf("identifier %q is not a canonical UUID", sess.ID)
	}
	if sess.ID[14] != '4' || !strings.ContainsRune("89ab", rune(sess.ID[19])) {
		t.Fatalf("identifier %q is not a version-4 UUID", sess.ID)
	}
	if sess.Name != "alice" {
		t.Fatalf("Name = %q, want alice", sess.Name)
	}
	if sess.CreatedAt.Nanosecond() != 0 {
		t.Fatalf("CreatedAt = %v, want whole seconds", sess.CreatedAt)
	}
	if !reflect.DeepEqual(sess.DefaultTopics, want) {
		t.Fatalf("DefaultTopics = %v, want %v", sess.DefaultTopics, want)
	}
	if sess.Topics == nil || len(sess.Topics) != 0 {
		t.Fatalf("Topics = %#v, want an empty list", sess.Topics)
	}

	dir := filepath.Join(s.dir, sess.ID)
	mustPerm(t, dir, 0o700)
	mustPerm(t, filepath.Join(dir, sessionFileName), 0o600)
	mustPerm(t, filepath.Join(dir, "run.lock"), 0o600)
	if _, err := os.Stat(filepath.Join(dir, "messages.jsonl")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("messages.jsonl = %v, want it absent", err)
	}

	listed, errs := s.List()
	if len(errs) != 0 {
		t.Fatalf("List errors = %v, want none", errs)
	}
	if len(listed) != 1 {
		t.Fatalf("List returned %d sessions, want 1", len(listed))
	}
	if !listed[0].Running {
		t.Fatalf("List reports the created session not running while it is held")
	}
	assertSession(t, listed[0].Session, sess)

	closeRunning(t, r)
	resumed, err := s.Resume("alice")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	assertSession(t, resumed.Session(), sess)
	closeRunning(t, resumed)
}

// TestCreateNilTopics checks that nil default topics become an empty list.
func TestCreateNilTopics(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	if r.Session().DefaultTopics == nil {
		t.Fatalf("DefaultTopics = nil, want an empty list")
	}
	closeRunning(t, r)
}

// TestCreateStoresTopics checks that Create stores the given first-membership
// topics privately, without a description, and leaves the default topics alone.
func TestCreateStoresTopics(t *testing.T) {
	s := openTestStore(t)
	r, err := s.Create("alice", []string{"d1"}, []string{"t1", "t2"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer closeRunning(t, r)

	want := []Topic{{Name: "t1"}, {Name: "t2"}}
	stored, err := readSessionFile(filepath.Join(s.dir, r.Session().ID))
	if err != nil {
		t.Fatalf("readSessionFile: %v", err)
	}
	if !reflect.DeepEqual(stored.Topics, want) {
		t.Fatalf("Topics = %#v, want %#v", stored.Topics, want)
	}
	if !reflect.DeepEqual(stored.DefaultTopics, []string{"d1"}) {
		t.Fatalf("DefaultTopics = %v, want [d1]", stored.DefaultTopics)
	}
}

// TestCreateRejectsInvalidName checks that a non-compliant name returns the
// *envelope.NameError and creates nothing.
func TestCreateRejectsInvalidName(t *testing.T) {
	s := openTestStore(t)
	for _, name := range []string{"Alice", "a@b"} {
		_, err := s.Create(name, nil, nil)
		var nameErr *envelope.NameError
		if !errors.As(err, &nameErr) {
			t.Fatalf("Create(%q) = %v, want *envelope.NameError", name, err)
		}
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("chat directory holds %d entries after refused creations, want 0", len(entries))
	}
}

// TestCreateRejectsTakenName checks that a taken name creates nothing.
func TestCreateRejectsTakenName(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	closeRunning(t, r)

	_, err := s.Create("alice", nil, nil)
	want := `this account already has a chat session named "alice"`
	if err == nil || err.Error() != want {
		t.Fatalf("Create = %v, want %q", err, want)
	}
	listed, _ := s.List()
	if len(listed) != 1 {
		t.Fatalf("List returned %d sessions, want 1", len(listed))
	}
}

// TestCreateConcurrentSameName checks that two concurrent creations of one name
// let exactly one succeed.
func TestCreateConcurrentSameName(t *testing.T) {
	s := openTestStore(t)
	type result struct {
		r   *Running
		err error
	}
	results := make(chan result, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.Create("alice", nil, nil)
			results <- result{r: r, err: err}
		}()
	}
	wg.Wait()
	close(results)

	created := 0
	for res := range results {
		if res.err != nil {
			want := `this account already has a chat session named "alice"`
			if res.err.Error() != want {
				t.Fatalf("Create error = %q, want %q", res.err, want)
			}
			continue
		}
		created++
		closeRunning(t, res.r)
	}
	if created != 1 {
		t.Fatalf("%d concurrent creations succeeded, want exactly 1", created)
	}
}

// TestLeftovers checks that leftover creation and deletion directories are
// never listed or resolved and are removed by the next Create.
func TestLeftovers(t *testing.T) {
	s := openTestStore(t)
	creatingID := "11111111-1111-4111-8111-111111111111"
	deletingID := "22222222-2222-4222-8222-222222222222"
	mustMkdir(t, filepath.Join(s.dir, ".creating-"+creatingID), 0o700)
	mustMkdir(t, filepath.Join(s.dir, ".deleting-"+deletingID), 0o700)

	listed, errs := s.List()
	if len(listed) != 0 || len(errs) != 0 {
		t.Fatalf("List = (%v, %v), want no sessions and no errors", listed, errs)
	}
	arg := ".creating-" + creatingID
	if _, err := s.Resume(arg); err == nil || err.Error() != noSuchSession(arg).Error() {
		t.Fatalf("Resume(%q) = %v, want the no-such-session error", arg, err)
	}

	r := mustCreate(t, s, "alice", nil)
	defer closeRunning(t, r)
	for _, name := range []string{".creating-" + creatingID, ".deleting-" + deletingID} {
		if _, err := os.Stat(filepath.Join(s.dir, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s = %v, want it removed", name, err)
		}
	}
}

// TestResume checks resolution by name and identifier, the identifier's
// precedence, and the failure texts.
func TestResume(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	want := alice.Session()
	closeRunning(t, alice)

	byName, err := s.Resume("alice")
	if err != nil {
		t.Fatalf("Resume by name: %v", err)
	}
	assertSession(t, byName.Session(), want)
	closeRunning(t, byName)

	byID, err := s.Resume(aliceID)
	if err != nil {
		t.Fatalf("Resume by identifier: %v", err)
	}
	assertSession(t, byID.Session(), want)
	closeRunning(t, byID)

	// A session named as another session's identifier does not shadow it.
	named := mustCreate(t, s, aliceID, nil)
	closeRunning(t, named)
	byEither, err := s.Resume(aliceID)
	if err != nil {
		t.Fatalf("Resume with the identifier of one session and the name of another: %v", err)
	}
	if got := byEither.Session().ID; got != aliceID {
		t.Fatalf("Resume picked session %q, want the identifier %q", got, aliceID)
	}
	closeRunning(t, byEither)

	for _, arg := range []string{"..", "../../etc", ".creating-" + aliceID, filepath.Join(s.dir, aliceID)} {
		if _, err := s.Resume(arg); err == nil || err.Error() != noSuchSession(arg).Error() {
			t.Fatalf("Resume(%q) = %v, want the no-such-session error", arg, err)
		}
	}
}

// TestResumeRunning checks that a held session is refused by Resume, Rename and
// Delete, and that they succeed after Close.
func TestResumeRunning(t *testing.T) {
	s := openTestStore(t)
	running := mustCreate(t, s, "bob", nil)
	bobID := running.Session().ID
	want := fmt.Sprintf(`chat session "bob" (%s) is running in another process`, bobID)

	if _, err := s.Resume("bob"); err == nil || err.Error() != want {
		t.Fatalf("Resume of a running session = %v, want %q", err, want)
	}
	if err := s.Rename("bob", "bobby"); err == nil || err.Error() != want {
		t.Fatalf("Rename of a running session = %v, want %q", err, want)
	}
	if err := s.Delete("bob"); err == nil || err.Error() != want {
		t.Fatalf("Delete of a running session = %v, want %q", err, want)
	}

	closeRunning(t, running)
	resumed, err := s.Resume("bob")
	if err != nil {
		t.Fatalf("Resume after Close: %v", err)
	}
	closeRunning(t, resumed)
	if err := s.Rename("bob", "bobby"); err != nil {
		t.Fatalf("Rename after Close: %v", err)
	}
	if err := s.Delete("bobby"); err != nil {
		t.Fatalf("Delete after Close: %v", err)
	}
}

// TestResumeUnreadableSession checks that an unreadable session is found by
// identifier and skipped by name.
func TestResumeUnreadableSession(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "carol", nil)
	id := r.Session().ID
	closeRunning(t, r)
	dir := filepath.Join(s.dir, id)
	writeRawSessionFile(t, dir, `{"format":1`)

	_, err := s.Resume(id)
	want := fmt.Sprintf("cannot resume chat session %q: ", id)
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("Resume by identifier = %v, want a prefix %q", err, want)
	}
	if _, err := s.Resume("carol"); err == nil || err.Error() != noSuchSession("carol").Error() {
		t.Fatalf("Resume by name = %v, want the no-such-session error", err)
	}
	if err := s.Delete(id); err != nil {
		t.Fatalf("Delete by identifier: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("session directory = %v, want it removed", err)
	}
}

// TestResumeNewerFormat checks that a session file of a newer format fails with
// its own text.
func TestResumeNewerFormat(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "carol", nil)
	id := r.Session().ID
	closeRunning(t, r)
	writeRawSessionFile(t, filepath.Join(s.dir, id),
		`{"format":2,"id":"`+id+`","name":"carol","created_at":"2026-12-03T09:30:15Z"}`)

	_, err := s.Resume(id)
	want := fmt.Sprintf(`chat session "carol" (%s) was written by a newer version of peers (format 2)`, id)
	if err == nil || err.Error() != want {
		t.Fatalf("Resume = %v, want %q", err, want)
	}
}

// TestRename checks renaming, a refused rename, and the identifier kept.
func TestRename(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	closeRunning(t, alice)

	if err := s.Rename("alice", "bob"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	resumed, err := s.Resume("bob")
	if err != nil {
		t.Fatalf("Resume after Rename: %v", err)
	}
	if got := resumed.Session(); got.ID != aliceID || got.Name != "bob" {
		t.Fatalf("renamed session = %+v, want identifier %q and name bob", got, aliceID)
	}
	closeRunning(t, resumed)

	if err := s.Rename("bob", "bob"); err != nil {
		t.Fatalf("Rename to the current name: %v", err)
	}

	carol := mustCreate(t, s, "carol", nil)
	closeRunning(t, carol)
	if err := s.Rename("bob", "carol"); err == nil || err.Error() != nameConflict("carol").Error() {
		t.Fatalf("Rename to a taken name = %v, want the name-conflict error", err)
	}
	var nameErr *envelope.NameError
	if err := s.Rename("bob", "Alice"); !errors.As(err, &nameErr) {
		t.Fatalf("Rename to a non-compliant name = %v, want *envelope.NameError", err)
	}
	if err := s.Rename("missing", "x"); err == nil || err.Error() != noSuchSession("missing").Error() {
		t.Fatalf("Rename of a missing session = %v, want the no-such-session error", err)
	}

	resumed, err = s.Resume("bob")
	if err != nil {
		t.Fatalf("Resume after refused renames: %v", err)
	}
	if got := resumed.Session(); got.ID != aliceID || got.Name != "bob" {
		t.Fatalf("session after refused renames = %+v, want identifier %q and name bob", got, aliceID)
	}
	closeRunning(t, resumed)
}

// TestDelete checks that Delete removes the directory with its record and that a
// later creation of the same name gets a new identifier.
func TestDelete(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	id := r.Session().ID
	if err := r.Append(Record{
		At:     time.Now(),
		Dir:    DirOut,
		Peer:   "worker@hostB",
		Text:   "hello",
		Result: ResultSent,
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	closeRunning(t, r)

	if err := s.Delete("alice"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := os.Stat(filepath.Join(s.dir, id)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("session directory = %v, want it removed", err)
	}

	again := mustCreate(t, s, "alice", nil)
	defer closeRunning(t, again)
	if again.Session().ID == id {
		t.Fatalf("the new session reused the identifier %q", id)
	}
	records, skipped, err := again.Records()
	if err != nil || skipped || len(records) != 0 {
		t.Fatalf("Records = (%v, %v, %v), want no records", records, skipped, err)
	}
}

// TestDeleteRemovalFailure checks that a removal failing after the rename
// reports the storage error, leaves the session gone from listing and
// resolution, and is cleaned up by the next Create.
func TestDeleteRemovalFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the permission that makes the removal fail")
	}
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	id := r.Session().ID
	closeRunning(t, r)

	sessionDir := filepath.Join(s.dir, id)
	keep := filepath.Join(sessionDir, "keep")
	mustMkdir(t, keep, 0o700)
	if err := os.WriteFile(filepath.Join(keep, "f"), []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.Chmod(keep, 0o500); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	deletingKeep := filepath.Join(s.dir, ".deleting-"+id, "keep")
	t.Cleanup(func() {
		_ = os.Chmod(keep, 0o700)
		_ = os.Chmod(deletingKeep, 0o700)
	})

	err := s.Delete("alice")
	want := `cannot delete chat session "alice": `
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("Delete = %v, want a prefix %q", err, want)
	}
	listed, errs := s.List()
	if len(listed) != 0 || len(errs) != 0 {
		t.Fatalf("List = (%v, %v), want no sessions and no errors", listed, errs)
	}
	if _, err := s.Resume("alice"); err == nil || err.Error() != noSuchSession("alice").Error() {
		t.Fatalf("Resume after the failed removal = %v, want the no-such-session error", err)
	}
	if _, err := os.Stat(filepath.Join(s.dir, ".deleting-"+id)); err != nil {
		t.Fatalf("leftover deletion directory = %v, want it present", err)
	}

	if err := os.Chmod(deletingKeep, 0o700); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	other := mustCreate(t, s, "other", nil)
	defer closeRunning(t, other)
	if _, err := os.Stat(filepath.Join(s.dir, ".deleting-"+id)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("leftover deletion directory = %v, want it removed by Create", err)
	}
}

// TestCreateCleanupAfterRename checks that a creation failing after the rename
// removes its session directory even while a lock probe recreates run.lock
// during the cleanup.
func TestCreateCleanupAfterRename(t *testing.T) {
	s := openTestStore(t)

	origSync := syncDirAfterRename
	syncDirAfterRename = func(path string) error {
		if path == s.dir {
			return errors.New("injected sync failure")
		}
		return syncDir(path)
	}
	t.Cleanup(func() { syncDirAfterRename = origSync })

	removedFinal := false
	origRemove := removeSessionDir
	removeSessionDir = func(path string) error {
		if isSessionID(filepath.Base(path)) {
			removedFinal = true
			if err := os.WriteFile(filepath.Join(path, "run.lock"), nil, 0o600); err != nil {
				return err
			}
			return errors.New("directory not empty")
		}
		return os.RemoveAll(path)
	}
	t.Cleanup(func() { removeSessionDir = origRemove })

	_, err := s.Create("alice", nil, nil)
	want := `cannot create chat session "alice": `
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("Create = %v, want a prefix %q", err, want)
	}
	if removedFinal {
		t.Fatal("the cleanup removed the final session directory directly, where a probe can recreate run.lock")
	}
	if got := countSessionDirs(t, s.dir); got != 0 {
		t.Fatalf("the chat directory holds %d session directories after the failed creation, want 0", got)
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".deleting-") {
			t.Fatalf("leftover %q was not removed", entry.Name())
		}
	}
}

// TestList checks the listing order, the running flag, and the errors for a
// session left out.
func TestList(t *testing.T) {
	s := openTestStore(t)
	zoe := mustCreate(t, s, "zoe", nil)
	zoeID := zoe.Session().ID
	closeRunning(t, zoe)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	closeRunning(t, alice)

	listed, errs := s.List()
	if len(errs) != 0 {
		t.Fatalf("List errors = %v, want none", errs)
	}
	if len(listed) != 2 || listed[0].Session.Name != "alice" || listed[1].Session.Name != "zoe" {
		t.Fatalf("List = %+v, want alice then zoe", listed)
	}
	for _, item := range listed {
		if item.Running {
			t.Fatalf("session %q is reported running while no program holds it", item.Session.Name)
		}
	}

	bob := mustCreate(t, s, "bob", nil)
	listed, _ = s.List()
	found := false
	for _, item := range listed {
		if item.Session.Name == "bob" {
			found = true
			if !item.Running {
				t.Fatalf("session bob is reported not running while it is held")
			}
		}
	}
	if !found {
		t.Fatalf("List does not show the held session bob")
	}

	writeRawSessionFile(t, filepath.Join(s.dir, zoeID), `{"format":1`)
	listed, errs = s.List()
	if len(listed) != 2 || len(errs) != 1 {
		t.Fatalf("List = (%d sessions, %d errors), want 2 and 1", len(listed), len(errs))
	}
	wantErr := "cannot read chat session " + zoeID + ": "
	if !strings.HasPrefix(errs[0].Error(), wantErr) {
		t.Fatalf("List error = %q, want a prefix %q", errs[0], wantErr)
	}

	aliceDir := filepath.Join(s.dir, aliceID)
	if err := os.Chmod(aliceDir, 0o750); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(aliceDir, 0o700) })
	listed, errs = s.List()
	if len(listed) != 1 || listed[0].Session.Name != "bob" || len(errs) != 2 {
		t.Fatalf("List = (%+v, %d errors), want only bob and 2 errors", listed, len(errs))
	}
	dirText := fmt.Sprintf("%s must not be accessible to other accounts; fix it with chmod 700 %s", aliceDir, aliceDir)
	foundDirErr := false
	for _, err := range errs {
		if err.Error() == dirText {
			foundDirErr = true
		}
	}
	if !foundDirErr {
		t.Fatalf("List errors = %v, want the directory text %q", errs, dirText)
	}

	closeRunning(t, bob)
}

// TestCreateConcurrentList checks that a repeated Create and Delete all succeed
// while List probes the sessions, and that every session on disk comes from a
// successful Create.
func TestCreateConcurrentList(t *testing.T) {
	s := openTestStore(t)
	stop := make(chan struct{})
	var listWG sync.WaitGroup
	listWG.Add(1)
	go func() {
		defer listWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				s.List()
			}
		}
	}()

	const rounds = 2000
	for i := 0; i < rounds; i++ {
		name := fmt.Sprintf("s%d", i)
		r, err := s.Create(name, nil, nil)
		if err != nil {
			close(stop)
			listWG.Wait()
			t.Fatalf("Create(%q) = %v", name, err)
		}
		if got := countSessionDirs(t, s.dir); got != 1 {
			close(stop)
			listWG.Wait()
			t.Fatalf("after Create(%q) the chat directory holds %d sessions, want 1", name, got)
		}
		if err := r.Close(); err != nil {
			close(stop)
			listWG.Wait()
			t.Fatalf("Close(%q): %v", name, err)
		}
		if err := s.Delete(name); err != nil {
			close(stop)
			listWG.Wait()
			t.Fatalf("Delete(%q): %v", name, err)
		}
	}
	close(stop)
	listWG.Wait()
	if got := countSessionDirs(t, s.dir); got != 0 {
		t.Fatalf("the chat directory holds %d sessions after %d creations and deletions, want 0", got, rounds)
	}
}

// TestDeleteDuringListProbe checks that a session no program holds can be
// deleted while List is inside its probe, holding run.lock. The probe is
// paused through probeHold so that Delete runs against a session a List call
// is looking at.
func TestDeleteDuringListProbe(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	closeRunning(t, r)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	probeHold = func(string) {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	defer func() { probeHold = nil }()

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.List()
	}()

	<-entered
	err := s.Delete("alice")
	close(release)
	<-done
	if err != nil {
		t.Fatalf("Delete during a List probe = %v, want success", err)
	}
	if got := countSessionDirs(t, s.dir); got != 0 {
		t.Fatalf("the chat directory holds %d sessions after Delete, want 0", got)
	}
}

// TestResumeDuringListProbe checks that Resume succeeds while a List probe
// holds run.lock shared. The probe is paused through probeHold long enough
// that Resume cannot take the lock exclusively until the probe releases it, so
// Resume must wait for the probe instead of reporting the session as running.
func TestResumeDuringListProbe(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	closeRunning(t, r)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	probeHold = func(string) {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	defer func() { probeHold = nil }()

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.List()
	}()

	<-entered
	hold := time.AfterFunc(200*time.Millisecond, func() { close(release) })
	defer hold.Stop()

	resumed, err := s.Resume("alice")
	<-done
	if err != nil {
		t.Fatalf("Resume during a List probe = %v, want success", err)
	}
	closeRunning(t, resumed)
}

// TestResumeLockBusy checks that a List probe holding run.lock for the whole
// wait makes Resume fail with a storage error, not report the session as
// running.
func TestResumeLockBusy(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	closeRunning(t, r)

	oldWait := lockWait
	lockWait = 50 * time.Millisecond
	defer func() { lockWait = oldWait }()

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	probeHold = func(string) {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	defer func() { probeHold = nil }()

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.List()
	}()

	<-entered
	_, err := s.Resume("alice")
	close(release)
	<-done
	want := `cannot resume chat session "alice": another process is still listing the session; try again`
	if err == nil || !errors.Is(err, errLockBusy) || err.Error() != want {
		t.Fatalf("Resume while a List probe holds run.lock for the whole wait = %v, want %q", err, want)
	}
}

// TestResumeConcurrentList checks that Resume never reports a session that no
// program holds as running while List probes it.
func TestResumeConcurrentList(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	closeRunning(t, r)

	stop := make(chan struct{})
	var listWG sync.WaitGroup
	listWG.Add(1)
	go func() {
		defer listWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				s.List()
			}
		}
	}()

	const rounds = 2000
	for i := 0; i < rounds; i++ {
		running, err := s.Resume("alice")
		if err != nil {
			close(stop)
			listWG.Wait()
			t.Fatalf("Resume %d: %v", i, err)
		}
		if err := running.Close(); err != nil {
			close(stop)
			listWG.Wait()
			t.Fatalf("Close %d: %v", i, err)
		}
	}
	close(stop)
	listWG.Wait()
}

// TestDeleteRemovesLeftover checks that Delete removes a .deleting- directory a
// crash left behind.
func TestDeleteRemovesLeftover(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	id := r.Session().ID
	closeRunning(t, r)

	leftoverID := "33333333-3333-4333-8333-333333333333"
	leftover := filepath.Join(s.dir, ".deleting-"+leftoverID)
	mustMkdir(t, leftover, 0o700)
	if err := s.Delete("alice"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := os.Stat(leftover); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("leftover deletion directory = %v, want it removed by Delete", err)
	}
	if _, err := os.Stat(filepath.Join(s.dir, id)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("session directory = %v, want it removed", err)
	}
}

// TestListSameNameSortedByID checks that two sessions with the same name are
// ordered by identifier.
func TestListSameNameSortedByID(t *testing.T) {
	s := openTestStore(t)
	first := mustCreate(t, s, "first", nil)
	firstID := first.Session().ID
	second := mustCreate(t, s, "second", nil)
	secondID := second.Session().ID
	closeRunning(t, first)
	closeRunning(t, second)

	for _, id := range []string{firstID, secondID} {
		dir := filepath.Join(s.dir, id)
		sess, err := readSessionFile(dir)
		if err != nil {
			t.Fatalf("readSessionFile(%s): %v", id, err)
		}
		sess.Name = "same"
		if err := writeSessionFile(dir, sess); err != nil {
			t.Fatalf("writeSessionFile(%s): %v", id, err)
		}
	}

	listed, errs := s.List()
	if len(errs) != 0 {
		t.Fatalf("List errors = %v, want none", errs)
	}
	if len(listed) != 2 {
		t.Fatalf("List returned %d sessions, want 2", len(listed))
	}
	low, high := firstID, secondID
	if low > high {
		low, high = high, low
	}
	if listed[0].Session.ID != low || listed[1].Session.ID != high {
		t.Fatalf("List order = %q then %q, want %q then %q",
			listed[0].Session.ID, listed[1].Session.ID, low, high)
	}
}

// TestResumeDirectoryText checks that resolving by identifier to a session
// directory other accounts can access returns the directory text.
func TestResumeDirectoryText(t *testing.T) {
	s := openTestStore(t)
	r := mustCreate(t, s, "alice", nil)
	id := r.Session().ID
	closeRunning(t, r)

	dir := filepath.Join(s.dir, id)
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	want := fmt.Sprintf("%s must not be accessible to other accounts; fix it with chmod 700 %s", dir, dir)
	if _, err := s.Resume(id); err == nil || err.Error() != want {
		t.Fatalf("Resume by identifier = %v, want %q", err, want)
	}
	if _, err := s.Resume("alice"); err == nil || err.Error() != noSuchSession("alice").Error() {
		t.Fatalf("Resume by name = %v, want the no-such-session error", err)
	}
}

func countSessionDirs(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	n := 0
	for _, entry := range entries {
		if isSessionID(entry.Name()) {
			n++
		}
	}
	return n
}

// TestListUnreadableDirectory checks the error when the chat directory cannot be
// read.
func TestListUnreadableDirectory(t *testing.T) {
	s := openTestStore(t)
	if err := os.RemoveAll(s.dir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	listed, errs := s.List()
	if listed != nil || len(errs) != 1 {
		t.Fatalf("List = (%v, %v), want no sessions and one error", listed, errs)
	}
	if want := "cannot read the chat directory " + s.dir + ": "; !strings.HasPrefix(errs[0].Error(), want) {
		t.Fatalf("List error = %q, want a prefix %q", errs[0], want)
	}
}
