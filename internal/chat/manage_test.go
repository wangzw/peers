package chat

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/envelope"
)

type errWriter struct {
	err error
}

func (w errWriter) Write([]byte) (int, error) {
	return 0, w.err
}

// tableRow is the listing row format with the widths tabwriter gives the
// fixed names and identifiers these tests use.
const tableRow = "  %-5s  %-36s  %-7s  %s\n"

// TestListWritesSessionTable checks the table's header, columns, order and
// running marker with a real store.
func TestListWritesSessionTable(t *testing.T) {
	s := openTestStore(t)
	zoe := mustCreate(t, s, "zoe", nil)
	zoeSess := zoe.Session()
	alice := mustCreate(t, s, "alice", nil)
	aliceSess := alice.Session()

	var stdout, stderr bytes.Buffer
	if err := List(s.dir, &stdout, &stderr); err != nil {
		t.Fatalf("List: %v", err)
	}
	want := fmt.Sprintf(tableRow, "NAME", "ID", "RUNNING", "CREATED") +
		fmt.Sprintf(tableRow, "alice", aliceSess.ID, "yes", aliceSess.CreatedAt.UTC().Format(time.RFC3339)) +
		fmt.Sprintf(tableRow, "zoe", zoeSess.ID, "yes", zoeSess.CreatedAt.UTC().Format(time.RFC3339))
	if got := stdout.String(); got != want {
		t.Fatalf("List stdout =\n%q\nwant\n%q", got, want)
	}
	if stderr.Len() != 0 {
		t.Fatalf("List stderr = %q, want empty", stderr.String())
	}

	closeRunning(t, alice)
	closeRunning(t, zoe)

	stdout.Reset()
	if err := List(s.dir, &stdout, &stderr); err != nil {
		t.Fatalf("List after Close: %v", err)
	}
	want = fmt.Sprintf(tableRow, "NAME", "ID", "RUNNING", "CREATED") +
		fmt.Sprintf(tableRow, "alice", aliceSess.ID, "no", aliceSess.CreatedAt.UTC().Format(time.RFC3339)) +
		fmt.Sprintf(tableRow, "zoe", zoeSess.ID, "no", zoeSess.CreatedAt.UTC().Format(time.RFC3339))
	if got := stdout.String(); got != want {
		t.Fatalf("List stdout after Close =\n%q\nwant\n%q", got, want)
	}
}

// TestListEmptyChatDirectory checks that an empty store prints the header only.
func TestListEmptyChatDirectory(t *testing.T) {
	s := openTestStore(t)
	var stdout, stderr bytes.Buffer
	if err := List(s.dir, &stdout, &stderr); err != nil {
		t.Fatalf("List: %v", err)
	}
	want := fmt.Sprintf("  %-4s  %-2s  %-7s  %s\n", "NAME", "ID", "RUNNING", "CREATED")
	if got := stdout.String(); got != want {
		t.Fatalf("List stdout = %q, want %q", got, want)
	}
	if stderr.Len() != 0 {
		t.Fatalf("List stderr = %q, want empty", stderr.String())
	}
}

// TestListReportsUnreadableSession checks that a session whose file cannot be
// read is left out, reported on stderr and does not fail the listing.
func TestListReportsUnreadableSession(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	closeRunning(t, alice)
	zoe := mustCreate(t, s, "zoe", nil)
	zoeID := zoe.Session().ID
	closeRunning(t, zoe)
	writeRawSessionFile(t, filepath.Join(s.dir, zoeID), `{"format":1`)

	var stdout, stderr bytes.Buffer
	if err := List(s.dir, &stdout, &stderr); err != nil {
		t.Fatalf("List: %v", err)
	}
	if !strings.Contains(stdout.String(), aliceID) {
		t.Fatalf("List stdout = %q, want it to list %s", stdout.String(), aliceID)
	}
	if strings.Contains(stdout.String(), zoeID) {
		t.Fatalf("List stdout = %q, want the unreadable session left out", stdout.String())
	}
	wantPrefix := "cannot read chat session " + zoeID + ": "
	if !strings.HasPrefix(stderr.String(), wantPrefix) {
		t.Fatalf("List stderr = %q, want a prefix %q", stderr.String(), wantPrefix)
	}
	if strings.Count(stderr.String(), "\n") != 1 {
		t.Fatalf("List stderr = %q, want one line", stderr.String())
	}
}

// TestListReportsChatDirectoryFailure checks that List returns the store's open
// error instead of listing.
func TestListReportsChatDirectoryFailure(t *testing.T) {
	base := t.TempDir()
	link := filepath.Join(base, "chat-link")
	target := filepath.Join(base, "chat-target")
	mustMkdir(t, target, 0o700)
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	cases := []struct {
		name string
		dir  string
		want string
	}{
		{
			name: "symbolic link",
			dir:  link,
			want: link + " is not a directory owned by this account",
		},
		{
			name: "group permission",
			dir:  filepath.Join(base, "chat"),
			want: filepath.Join(base, "chat") + " must not be accessible to other accounts; fix it with chmod 700 " + filepath.Join(base, "chat"),
		},
	}
	mustMkdir(t, cases[1].dir, 0o750)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := List(tc.dir, &stdout, &stderr)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("List(%s) = %v, want %q", tc.dir, err, tc.want)
			}
			if stdout.Len() != 0 || stderr.Len() != 0 {
				t.Fatalf("List wrote %q and %q, want nothing", stdout.String(), stderr.String())
			}
		})
	}
}

// TestListReturnsWriteFailures checks that a failed table or error-line write
// is returned.
func TestListReturnsWriteFailures(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	closeRunning(t, alice)

	boom := errors.New("write failed")
	if err := List(s.dir, errWriter{boom}, io.Discard); !errors.Is(err, boom) {
		t.Fatalf("List with a failing stdout = %v, want %v", err, boom)
	}

	writeRawSessionFile(t, filepath.Join(s.dir, aliceID), `{"format":1`)
	if err := List(s.dir, io.Discard, errWriter{boom}); !errors.Is(err, boom) {
		t.Fatalf("List with a failing stderr = %v, want %v", err, boom)
	}
}

// TestListSessionsReturnsSessionsAndRunningState checks that ListSessions
// returns every session in the store's order with the running state of each.
func TestListSessionsReturnsSessionsAndRunningState(t *testing.T) {
	s := openTestStore(t)
	zoe := mustCreate(t, s, "zoe", nil)
	zoeSess := zoe.Session()
	closeRunning(t, zoe)
	alice := mustCreate(t, s, "alice", nil)
	aliceSess := alice.Session()

	var stderr bytes.Buffer
	listed, err := ListSessions(s.dir, &stderr)
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(listed) != 2 {
		t.Fatalf("ListSessions returned %d sessions, want 2", len(listed))
	}
	if got := listed[0]; got.Session.Name != "alice" || got.Session.ID != aliceSess.ID || !got.Running {
		t.Fatalf("listed[0] = %+v, want alice %s running", got, aliceSess.ID)
	}
	if got := listed[1]; got.Session.Name != "zoe" || got.Session.ID != zoeSess.ID || got.Running {
		t.Fatalf("listed[1] = %+v, want zoe %s stopped", got, zoeSess.ID)
	}
	if stderr.Len() != 0 {
		t.Fatalf("ListSessions stderr = %q, want empty", stderr.String())
	}
	closeRunning(t, alice)
}

// TestListSessionsReportsUnreadableSession checks that ListSessions leaves an
// unreadable session out and reports it on stderr.
func TestListSessionsReportsUnreadableSession(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	closeRunning(t, alice)
	zoe := mustCreate(t, s, "zoe", nil)
	zoeID := zoe.Session().ID
	closeRunning(t, zoe)
	writeRawSessionFile(t, filepath.Join(s.dir, zoeID), `{"format":1`)

	var stderr bytes.Buffer
	listed, err := ListSessions(s.dir, &stderr)
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(listed) != 1 || listed[0].Session.ID != aliceID {
		t.Fatalf("ListSessions = %+v, want alice %s only", listed, aliceID)
	}
	wantPrefix := "cannot read chat session " + zoeID + ": "
	if !strings.HasPrefix(stderr.String(), wantPrefix) {
		t.Fatalf("ListSessions stderr = %q, want a prefix %q", stderr.String(), wantPrefix)
	}
	if strings.Count(stderr.String(), "\n") != 1 {
		t.Fatalf("ListSessions stderr = %q, want one line", stderr.String())
	}
}

// TestListSessionsReturnsWriteFailure checks that a failed error-line write is
// returned.
func TestListSessionsReturnsWriteFailure(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	closeRunning(t, alice)
	writeRawSessionFile(t, filepath.Join(s.dir, aliceID), `{"format":1`)

	boom := errors.New("write failed")
	if _, err := ListSessions(s.dir, errWriter{boom}); !errors.Is(err, boom) {
		t.Fatalf("ListSessions with a failing stderr = %v, want %v", err, boom)
	}
}

// TestListSessionsReportsChatDirectoryFailure checks that ListSessions returns
// the store's open error and no sessions.
func TestListSessionsReportsChatDirectoryFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "chat")
	mustMkdir(t, dir, 0o750)
	want := dir + " must not be accessible to other accounts; fix it with chmod 700 " + dir
	listed, err := ListSessions(dir, io.Discard)
	if err == nil || err.Error() != want {
		t.Fatalf("ListSessions(%s) = %v, want %q", dir, err, want)
	}
	if listed != nil {
		t.Fatalf("ListSessions returned %+v with the open error, want none", listed)
	}
}

// TestRenameByNameAndIdentifier checks that Rename changes the name of a
// session found by name or by identifier.
func TestRenameByNameAndIdentifier(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	closeRunning(t, alice)
	bob := mustCreate(t, s, "bob", nil)
	bobID := bob.Session().ID
	closeRunning(t, bob)

	if err := Rename(s.dir, "alice", "carol"); err != nil {
		t.Fatalf("Rename by name: %v", err)
	}
	carol, err := s.Resume("carol")
	if err != nil {
		t.Fatalf("Resume after Rename by name: %v", err)
	}
	if got := carol.Session(); got.ID != aliceID || got.Name != "carol" {
		t.Fatalf("renamed session = %+v, want identifier %q and name carol", got, aliceID)
	}
	closeRunning(t, carol)

	if err := Rename(s.dir, bobID, "dave"); err != nil {
		t.Fatalf("Rename by identifier: %v", err)
	}
	dave, err := s.Resume("dave")
	if err != nil {
		t.Fatalf("Resume after Rename by identifier: %v", err)
	}
	if got := dave.Session(); got.ID != bobID || got.Name != "dave" {
		t.Fatalf("renamed session = %+v, want identifier %q and name dave", got, bobID)
	}
	closeRunning(t, dave)
}

// TestRenameFailuresLeaveTheStoreUnchanged checks each failure text of the
// command and that a refused rename changes nothing.
func TestRenameFailuresLeaveTheStoreUnchanged(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	bob := mustCreate(t, s, "bob", nil)
	closeRunning(t, bob)

	var nameErr *envelope.NameError
	err := Rename(s.dir, "bob", "Alice")
	if !errors.As(err, &nameErr) || err.Error() != "the name contains an uppercase letter" {
		t.Fatalf("Rename to a non-compliant name = %v, want the name error", err)
	}
	if err := Rename(s.dir, "bob", "alice"); err == nil || err.Error() != nameConflict("alice").Error() {
		t.Fatalf("Rename to a taken name = %v, want %q", err, nameConflict("alice"))
	}
	if err := Rename(s.dir, "missing", "x"); err == nil || err.Error() != noSuchSession("missing").Error() {
		t.Fatalf("Rename of a missing session = %v, want %q", err, noSuchSession("missing"))
	}
	if err := Rename(s.dir, aliceID, "carol"); err == nil || err.Error() != runningSession("alice", aliceID).Error() {
		t.Fatalf("Rename of a running session = %v, want %q", err, runningSession("alice", aliceID))
	}

	listed, errs := s.List()
	if len(errs) != 0 {
		t.Fatalf("List errors = %v, want none", errs)
	}
	if len(listed) != 2 || listed[0].Session.Name != "alice" || listed[0].Session.ID != aliceID ||
		listed[1].Session.Name != "bob" {
		t.Fatalf("sessions after refused renames = %+v, want alice then bob unchanged", listed)
	}
	closeRunning(t, alice)
}

// TestDeleteByNameAndIdentifier checks that Delete removes a session found by
// name or by identifier.
func TestDeleteByNameAndIdentifier(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	closeRunning(t, alice)
	bob := mustCreate(t, s, "bob", nil)
	bobID := bob.Session().ID
	closeRunning(t, bob)

	if err := Delete(s.dir, "alice"); err != nil {
		t.Fatalf("Delete by name: %v", err)
	}
	if _, err := s.Resume("alice"); err == nil || err.Error() != noSuchSession("alice").Error() {
		t.Fatalf("Resume after Delete by name = %v, want %q", err, noSuchSession("alice"))
	}
	if err := Delete(s.dir, bobID); err != nil {
		t.Fatalf("Delete by identifier: %v", err)
	}
	listed, errs := s.List()
	if len(listed) != 0 || len(errs) != 0 {
		t.Fatalf("List after Delete = (%+v, %v), want no sessions and no errors", listed, errs)
	}
}

// TestDeleteFailuresLeaveTheStoreUnchanged checks each failure text of the
// command and that a refused delete changes nothing.
func TestDeleteFailuresLeaveTheStoreUnchanged(t *testing.T) {
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	bob := mustCreate(t, s, "bob", nil)
	bobID := bob.Session().ID
	closeRunning(t, bob)

	if err := Delete(s.dir, "missing"); err == nil || err.Error() != noSuchSession("missing").Error() {
		t.Fatalf("Delete of a missing session = %v, want %q", err, noSuchSession("missing"))
	}
	if err := Delete(s.dir, aliceID); err == nil || err.Error() != runningSession("alice", aliceID).Error() {
		t.Fatalf("Delete of a running session = %v, want %q", err, runningSession("alice", aliceID))
	}

	listed, errs := s.List()
	if len(errs) != 0 {
		t.Fatalf("List errors = %v, want none", errs)
	}
	if len(listed) != 2 || listed[0].Session.ID != aliceID || listed[1].Session.ID != bobID {
		t.Fatalf("sessions after refused deletes = %+v, want the original two", listed)
	}
	closeRunning(t, alice)
}

// TestRenameAndDeleteReportStorageErrors checks that a storage failure is
// passed through with the command's storage-error text and changes nothing.
func TestRenameAndDeleteReportStorageErrors(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the permission that makes the storage fail")
	}
	s := openTestStore(t)
	alice := mustCreate(t, s, "alice", nil)
	aliceID := alice.Session().ID
	closeRunning(t, alice)
	aliceDir := filepath.Join(s.dir, aliceID)
	if err := os.Chmod(aliceDir, 0o500); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(aliceDir, 0o700) })

	err := Rename(s.dir, "alice", "bob")
	want := `cannot rename chat session "alice": `
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("Rename = %v, want a prefix %q", err, want)
	}
	if err := os.Chmod(aliceDir, 0o700); err != nil {
		t.Fatalf("Chmod: %v", err)
	}

	if err := os.Chmod(s.dir, 0o500); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(s.dir, 0o700) })
	err = Delete(s.dir, "alice")
	want = `cannot delete chat session "alice": `
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("Delete = %v, want a prefix %q", err, want)
	}
	if err := os.Chmod(s.dir, 0o700); err != nil {
		t.Fatalf("Chmod: %v", err)
	}

	listed, errs := s.List()
	if len(listed) != 1 || listed[0].Session.ID != aliceID || len(errs) != 0 {
		t.Fatalf("sessions after failed renames and deletes = (%+v, %v), want the original session", listed, errs)
	}
}

// TestRenameAndDeleteReportChatDirectoryFailure checks that both return the
// store's open error.
func TestRenameAndDeleteReportChatDirectoryFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "chat")
	mustMkdir(t, dir, 0o750)
	want := dir + " must not be accessible to other accounts; fix it with chmod 700 " + dir
	if err := Rename(dir, "alice", "bob"); err == nil || err.Error() != want {
		t.Fatalf("Rename = %v, want %q", err, want)
	}
	if err := Delete(dir, "alice"); err == nil || err.Error() != want {
		t.Fatalf("Delete = %v, want %q", err, want)
	}
}
