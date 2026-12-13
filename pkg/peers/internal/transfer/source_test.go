package transfer

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// openTestSource opens path with an empty never-send list and fails the test on
// an error.
func openTestSource(t *testing.T, path string) *Source {
	t.Helper()
	s, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: path})
	if err != nil {
		t.Fatalf("OpenSource(%q): %v", path, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestSourceOpensOutsideWorkingDirectory checks that a readable file opens
// whatever the working directory.
func TestSourceOpensOutsideWorkingDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "report.txt")
	if err := os.WriteFile(path, []byte("hello"), 0o640); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, path)
	if s.pathType != "file" {
		t.Errorf("pathType = %q, want file", s.pathType)
	}
	if s.name != "report.txt" || s.size != 5 {
		t.Errorf("name = %q, size = %d", s.name, s.size)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	if s.realPath != resolved {
		t.Errorf("realPath = %q, want %q", s.realPath, resolved)
	}
}

// TestSourceUnreadableFile checks the text of a file the account cannot read.
func TestSourceUnreadableFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a 0000 file; the permission denial needs an ordinary account")
	}
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte("x"), 0o000); err != nil {
		t.Fatal(err)
	}
	_, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: path})
	if err == nil {
		t.Fatal("an unreadable file was opened")
	}
	text := err.Error()
	if !strings.Contains(text, "cannot open") || !strings.Contains(text, "permission denied") {
		t.Fatalf("error = %q, want the permission cause", text)
	}
}

// TestSourceRefusesNonRegular checks each non-regular kind with an empty
// never-send list.
func TestSourceRefusesNonRegular(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	socket := peerstest.SocketFile(t, "sock")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })

	cases := []struct {
		name string
		path string
		want string
	}{
		{"directory", dir, "is a directory; pack it into one file first"},
		{"device", "/dev/null", "is a device; only a regular file can be sent"},
		{"FIFO", fifo, "is a FIFO; only a regular file can be sent"},
		{"socket", socket, "is a socket; only a regular file can be sent"},
	}
	if runtime.GOOS == "linux" {
		cases = append(cases, struct {
			name string
			path string
			want string
		}{"pseudo file system", "/proc/self/environ", "is a file on a pseudo file system; only a regular file can be sent"})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: tc.path})
			if err == nil {
				_ = s.Close()
				t.Fatal("a non-regular file was opened")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want %q", err.Error(), tc.want)
			}
		})
	}
}

// TestSourceSymlink checks that a symbolic link opens its target and reports
// both paths.
func TestSourceSymlink(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "real.txt")
	if err := os.WriteFile(real, []byte("abc"), 0o640); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.txt")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, link)
	if s.pathType != "symlink" {
		t.Errorf("pathType = %q, want symlink", s.pathType)
	}
	if s.path != link {
		t.Errorf("path = %q, want the given link", s.path)
	}
	resolved, err := filepath.EvalSymlinks(link)
	if err != nil {
		t.Fatal(err)
	}
	if s.realPath != resolved {
		t.Errorf("realPath = %q, want %q", s.realPath, resolved)
	}
}

// TestSourceNeverSendHit checks that a never-send hit refuses the send and
// reports one file_send_refused event with the resolved path.
func TestSourceNeverSendHit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "key")
	if err := os.WriteFile(path, []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	var kinds []localpb.AuditEventKind
	var details []string
	report := func(kind localpb.AuditEventKind, detail string) {
		kinds = append(kinds, kind)
		details = append(details, detail)
	}
	_, err := OpenSource(context.Background(), Policy{NeverSend: []string{dir}}, SourceRequest{
		Path:   path,
		Report: report,
	})
	if err == nil {
		t.Fatal("a file under a never-send entry was opened")
	}
	if !strings.Contains(err.Error(), "is under the never-send entry "+dir) {
		t.Fatalf("error = %q", err.Error())
	}
	if len(kinds) != 1 || kinds[0] != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED {
		t.Fatalf("reports = %v, want one file_send_refused", kinds)
	}
	resolved, rerr := filepath.EvalSymlinks(path)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if len(details) != 1 || details[0] != resolved {
		t.Fatalf("detail = %v, want the resolved path %q", details, resolved)
	}
}

// TestSourceNeverSendHardLink checks that another link of the file under an
// entry refuses the send.
func TestSourceNeverSendHardLink(t *testing.T) {
	dir := t.TempDir()
	entry := filepath.Join(dir, "entry")
	if err := os.Mkdir(entry, 0o755); err != nil {
		t.Fatal(err)
	}
	inside := filepath.Join(entry, "a")
	if err := os.WriteFile(inside, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(dir, "b")
	if err := os.Link(inside, outside); err != nil {
		t.Fatal(err)
	}
	reports := 0
	_, err := OpenSource(context.Background(), Policy{NeverSend: []string{entry}}, SourceRequest{
		Path:   outside,
		Report: func(localpb.AuditEventKind, string) { reports++ },
	})
	if err == nil {
		t.Fatal("a file with a link under the entry was opened")
	}
	if !strings.Contains(err.Error(), "is under the never-send entry "+entry) {
		t.Fatalf("error = %q", err.Error())
	}
	if reports != 1 {
		t.Fatalf("reports = %d, want 1", reports)
	}
}

// TestSourcePathAndNoteLimits checks that a 4097-byte path or note names 4096
// and makes no offer.
func TestSourcePathAndNoteLimits(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "f")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("path", func(t *testing.T) {
		long := "/" + strings.Repeat("a", MaxPathBytes)
		if _, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: long}); err == nil ||
			!strings.Contains(err.Error(), "the path is longer than 4096 bytes") {
			t.Fatalf("error = %v, want the path limit", err)
		}
	})
	t.Run("note", func(t *testing.T) {
		long := strings.Repeat("a", MaxNoteBytes+1)
		if _, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: path, Note: long}); err == nil ||
			!strings.Contains(err.Error(), "the note is longer than 4096 bytes") {
			t.Fatalf("error = %v, want the note limit", err)
		}
	})
}
