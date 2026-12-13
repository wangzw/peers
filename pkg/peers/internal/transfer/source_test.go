package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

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
	if !strings.Contains(err.Error(), quotePath(path)+" is under the never-send entry "+quotePath(dir)) {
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
	resolvedEntry, rerr := filepath.EvalSymlinks(entry)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if !strings.Contains(err.Error(), quotePath(filepath.Join(resolvedEntry, "a"))+" is under the never-send entry "+quotePath(entry)) {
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

// patterned returns size bytes with a deterministic pattern.
func patterned(size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i * 31)
	}
	return b
}

// TestSourceOffer checks every offer member for a 10-byte and a 5 MiB file, and
// that each block reads back and checks against its hash.
func TestSourceOffer(t *testing.T) {
	ctx := context.Background()
	for _, size := range []int{10, 5 << 20} {
		t.Run(fmt.Sprintf("%d bytes", size), func(t *testing.T) {
			dir := t.TempDir()
			content := patterned(size)
			real := filepath.Join(dir, "real.txt")
			if err := os.WriteFile(real, content, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(real, 0o640); err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(dir, "link.txt")
			if err := os.Symlink(real, link); err != nil {
				t.Fatal(err)
			}
			s, err := OpenSource(ctx, Policy{}, SourceRequest{Path: link, Note: "please"})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			if err := s.Hash(ctx); err != nil {
				t.Fatal(err)
			}
			offer := s.Offer()
			resolved, err := filepath.EvalSymlinks(link)
			if err != nil {
				t.Fatal(err)
			}
			if offer.Path != link || offer.RealPath != resolved {
				t.Errorf("paths = %q, %q, want %q, %q", offer.Path, offer.RealPath, link, resolved)
			}
			if offer.Name != "link.txt" || offer.PathType != "symlink" {
				t.Errorf("name = %q, path type = %q", offer.Name, offer.PathType)
			}
			if offer.Size != uint64(size) {
				t.Errorf("size = %d, want %d", offer.Size, size)
			}
			sum := sha256.Sum256(content)
			if offer.Sha256 != hex.EncodeToString(sum[:]) {
				t.Errorf("sha256 = %q, want the independent digest", offer.Sha256)
			}
			info, err := os.Stat(real)
			if err != nil {
				t.Fatal(err)
			}
			if offer.Mode != uint32(info.Mode().Perm()) {
				t.Errorf("mode = %#o, want %#o", offer.Mode, info.Mode().Perm())
			}
			if offer.Owner == nil || offer.Owner.Uid != uint32(os.Getuid()) {
				t.Errorf("owner = %v, want uid %d", offer.Owner, os.Getuid())
			}
			if u, err := user.LookupId(strconv.Itoa(os.Getuid())); err == nil && len(u.Username) <= MaxOwnerBytes {
				if offer.Owner.Name != u.Username {
					t.Errorf("owner name = %q, want %q", offer.Owner.Name, u.Username)
				}
			}
			if want := info.ModTime().UTC().Format(time.RFC3339); offer.Modified != want {
				t.Errorf("modified = %q, want %q", offer.Modified, want)
			}
			if !strings.HasSuffix(offer.Modified, "Z") || strings.Contains(offer.Modified, ".") {
				t.Errorf("modified = %q, want seconds in UTC ending in Z", offer.Modified)
			}
			if offer.MediaType != "text/plain" {
				t.Errorf("media type = %q, want text/plain for link.txt", offer.MediaType)
			}
			if offer.Note != "please" {
				t.Errorf("note = %q", offer.Note)
			}
			wantDelivery := deliveryInline
			if size > InlineMax {
				wantDelivery = deliveryChannel
			}
			if offer.Delivery != wantDelivery {
				t.Errorf("delivery = %q, want %q", offer.Delivery, wantDelivery)
			}
			if size <= InlineMax {
				if !bytes.Equal(s.Inline(), content) {
					t.Error("the inline buffer differs from the content")
				}
			} else {
				if s.Inline() != nil {
					t.Error("a channel file kept an inline buffer")
				}
				wantBlocks := (size + BlockSize - 1) / BlockSize
				if len(s.blocks) != wantBlocks {
					t.Errorf("block hashes = %d, want %d", len(s.blocks), wantBlocks)
				}
				buf := make([]byte, BlockSize)
				for off := 0; off < size; off += BlockSize {
					n, err := s.ReadBlock(int64(off), buf)
					if err != nil {
						t.Fatalf("ReadBlock(%d): %v", off, err)
					}
					if !bytes.Equal(buf[:n], content[off:off+n]) {
						t.Fatalf("block at %d differs from the content", off)
					}
				}
			}
		})
	}
}

// TestSourceHashDeliveryBoundary checks that 750 000 bytes travels inline and
// 750 001 travels over a connection.
func TestSourceHashDeliveryBoundary(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		size int
		want string
	}{
		{InlineMax, deliveryInline},
		{InlineMax + 1, deliveryChannel},
	}
	for _, tc := range cases {
		t.Run(tc.want, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "file")
			if err := os.WriteFile(path, patterned(tc.size), 0o600); err != nil {
				t.Fatal(err)
			}
			s := openTestSource(t, path)
			if err := s.Hash(ctx); err != nil {
				t.Fatal(err)
			}
			if got := s.Offer().Delivery; got != tc.want {
				t.Fatalf("delivery = %q, want %q", got, tc.want)
			}
			if tc.want == deliveryInline && len(s.Inline()) != tc.size {
				t.Fatalf("inline buffer = %d bytes, want %d", len(s.Inline()), tc.size)
			}
			if tc.want == deliveryChannel && s.Inline() != nil {
				t.Fatal("a channel file kept an inline buffer")
			}
		})
	}
}

// TestSourceUnchangedInPlace checks that a rewrite in place fails the identity
// check and the block read.
func TestSourceUnchangedInPlace(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "file")
	size := InlineMax + 1
	if err := os.WriteFile(path, patterned(size), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, path)
	if err := s.Hash(ctx); err != nil {
		t.Fatal(err)
	}
	changed := patterned(size)
	changed[0] ^= 0xff
	if err := os.WriteFile(path, changed, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.Unchanged(); !errors.Is(err, ErrSourceChanged) {
		t.Fatalf("Unchanged = %v, want ErrSourceChanged", err)
	}
	if n, err := s.ReadBlock(0, make([]byte, BlockSize)); n != 0 || !errors.Is(err, ErrSourceChanged) {
		t.Fatalf("ReadBlock = (%d, %v), want (0, ErrSourceChanged)", n, err)
	}
}

// TestSourceRenameKeepsSentContent checks that replacing the given path by
// rename after hashing leaves the pinned file sent with the offered content and
// digest, with no second lookup by name.
func TestSourceRenameKeepsSentContent(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	size := InlineMax + 1
	content := patterned(size)
	if err := os.WriteFile(real, content, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, link)
	if err := s.Hash(ctx); err != nil {
		t.Fatal(err)
	}
	replacement := filepath.Join(dir, "replacement")
	if err := os.WriteFile(replacement, bytes.Repeat([]byte{0xEE}, size), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, link); err != nil {
		t.Fatal(err)
	}
	if err := s.Unchanged(); err != nil {
		t.Fatalf("Unchanged = %v, want nil on the pinned descriptor", err)
	}
	sum := sha256.Sum256(content)
	if got := s.Offer().Sha256; got != hex.EncodeToString(sum[:]) {
		t.Fatalf("sha256 = %q, want the offered digest", got)
	}
	buf := make([]byte, BlockSize)
	n, err := s.ReadBlock(0, buf)
	if err != nil {
		t.Fatalf("ReadBlock: %v", err)
	}
	if !bytes.Equal(buf[:n], content[:n]) {
		t.Fatal("the block differs from the offered content")
	}
}

// TestSourceRenamedOverRegularFileFails checks that replacing a regular given
// path by rename clears the pinned inode's link count and changes its change
// time, so the source is refused.
func TestSourceRenamedOverRegularFileFails(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	size := InlineMax + 1
	if err := os.WriteFile(path, patterned(size), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, path)
	if err := s.Hash(ctx); err != nil {
		t.Fatal(err)
	}
	replacement := filepath.Join(dir, "replacement")
	if err := os.WriteFile(replacement, patterned(size), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	if err := s.Unchanged(); !errors.Is(err, ErrSourceChanged) {
		t.Fatalf("Unchanged = %v, want ErrSourceChanged", err)
	}
	if n, err := s.ReadBlock(0, make([]byte, BlockSize)); n != 0 || !errors.Is(err, ErrSourceChanged) {
		t.Fatalf("ReadBlock = (%d, %v), want (0, ErrSourceChanged)", n, err)
	}
}

// TestSourceReadBlockChangedHash checks that a block that no longer matches its
// hash is refused without any of its bytes.
func TestSourceReadBlockChangedHash(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, patterned(InlineMax+1), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, path)
	if err := s.Hash(ctx); err != nil {
		t.Fatal(err)
	}
	s.blocks[0][0] ^= 0xff
	if n, err := s.ReadBlock(0, make([]byte, BlockSize)); n != 0 || !errors.Is(err, ErrSourceChanged) {
		t.Fatalf("ReadBlock = (%d, %v), want (0, ErrSourceChanged)", n, err)
	}
}

// TestSourceHashContextEnds checks that hashing stops when its context ends.
func TestSourceHashContextEnds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, patterned(InlineMax+1), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, path)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Hash(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Hash = %v, want context.Canceled", err)
	}
}

// fakeInfo is an os.FileInfo whose Sys is not a system stat.
type fakeInfo struct{}

func (fakeInfo) Name() string       { return "" }
func (fakeInfo) Size() int64        { return 0 }
func (fakeInfo) Mode() os.FileMode  { return 0 }
func (fakeInfo) ModTime() time.Time { return time.Time{} }
func (fakeInfo) IsDir() bool        { return false }
func (fakeInfo) Sys() any           { return nil }

// TestSourceStatOfNoStat checks that a file info without a system stat is
// refused.
func TestSourceStatOfNoStat(t *testing.T) {
	if _, err := statOf(fakeInfo{}); !errors.Is(err, errNotStat) {
		t.Fatalf("statOf = %v, want errNotStat", err)
	}
}

// TestSourceAbsolutePath checks the `~/` expansion, the working directory, an
// empty path, the process's own directory and that no lexical cleaning happens.
func TestSourceAbsolutePath(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	got, err := absolutePath("~/x", "/work")
	if err != nil || got != joinRaw(home, "x") {
		t.Errorf("absolutePath(~/x) = (%q, %v), want %q", got, err, joinRaw(home, "x"))
	}
	if got, err := absolutePath("~", "/work"); err != nil || got != "/work/~" {
		t.Errorf("absolutePath(~) = (%q, %v), want the file named ~", got, err)
	}
	if got, err := absolutePath("sub/f", "/work"); err != nil || got != "/work/sub/f" {
		t.Errorf("absolutePath(sub/f) = (%q, %v)", got, err)
	}
	if got, err := absolutePath("../x", "/work/dir"); err != nil || got != "/work/dir/../x" {
		t.Errorf("absolutePath(../x) = (%q, %v), want the uncleaned join", got, err)
	}
	if got, err := absolutePath("/a/../b", "/work"); err != nil || got != "/a/../b" {
		t.Errorf("absolutePath(/a/../b) = (%q, %v), want it as written", got, err)
	}
	if _, err := absolutePath("", "/work"); err == nil {
		t.Error("an empty path was accepted")
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := absolutePath("sub", ""); err != nil || got != joinRaw(wd, "sub") {
		t.Errorf("absolutePath(sub, empty workdir) = (%q, %v), want %q", got, err, joinRaw(wd, "sub"))
	}
}

// TestSourceCutUTF8 checks that a cut falls back to a character boundary.
func TestSourceCutUTF8(t *testing.T) {
	s := "aé"
	cases := []struct {
		max  int
		want string
	}{
		{0, ""},
		{1, "a"},
		{2, "a"},
		{3, s},
		{4, s},
	}
	for _, tc := range cases {
		if got := cutUTF8(s, tc.max); got != tc.want {
			t.Errorf("cutUTF8(%q, %d) = %q, want %q", s, tc.max, got, tc.want)
		}
	}
}

// TestSourceReadBlockBounds checks the bounds and alignment of a block read.
func TestSourceReadBlockBounds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, patterned(InlineMax+1), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, path)
	if err := s.Hash(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n, err := s.ReadBlock(int64(s.size), make([]byte, BlockSize)); n != 0 || !errors.Is(err, io.EOF) {
		t.Errorf("read at size = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := s.ReadBlock(-1, make([]byte, BlockSize)); n != 0 || !errors.Is(err, io.EOF) {
		t.Errorf("read at -1 = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := s.ReadBlock(1, make([]byte, BlockSize)); n != 0 || err == nil {
		t.Errorf("unaligned read = (%d, %v), want an error", n, err)
	}
	if n, err := s.ReadBlock(0, make([]byte, 10)); n != 0 || err == nil {
		t.Errorf("short buffer = (%d, %v), want an error", n, err)
	}
}

// TestSourceUnchangedPathGone checks that a moved-away file fails the identity
// check.
func TestSourceUnchangedPathGone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	if err := os.WriteFile(path, patterned(InlineMax+1), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, path)
	if err := s.Hash(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, filepath.Join(dir, "moved")); err != nil {
		t.Fatal(err)
	}
	if err := s.Unchanged(); !errors.Is(err, ErrSourceChanged) {
		t.Fatalf("Unchanged = %v, want ErrSourceChanged", err)
	}
}

// TestSourceCauseOf checks that a path operation's own path is dropped from the
// cause.
func TestSourceCauseOf(t *testing.T) {
	base := errors.New("boom")
	if got := causeOf(base); got != base {
		t.Errorf("causeOf(a plain error) = %v, want it unchanged", got)
	}
	pe := &os.PathError{Op: "open", Path: "x", Err: syscall.EACCES}
	if got := causeOf(pe); got != syscall.EACCES {
		t.Errorf("causeOf(PathError) = %v, want EACCES", got)
	}
}

// TestSourceOwnerNameMissing checks that a uid with no account gives no name.
func TestSourceOwnerNameMissing(t *testing.T) {
	if _, err := user.LookupId("4000000000"); err == nil {
		t.Skip("the system resolves uid 4000000000, so no missing account can be tested")
	}
	if got := ownerName(4_000_000_000); got != "" {
		t.Fatalf("ownerName = %q, want empty", got)
	}
}

// TestSourceInvalidTextReplaced checks that a non-UTF-8 note and account name
// are sent with each invalid byte replaced by U+FFFD.
func TestSourceInvalidTextReplaced(t *testing.T) {
	ctx := context.Background()
	newSource := func(t *testing.T, note string) *Source {
		t.Helper()
		path := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := OpenSource(ctx, Policy{}, SourceRequest{Path: path, Note: note})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		if err := s.Hash(ctx); err != nil {
			t.Fatal(err)
		}
		return s
	}

	t.Run("note", func(t *testing.T) {
		if got := newSource(t, "\xff").Offer().Note; got != "�" {
			t.Fatalf("note = %q, want one U+FFFD", got)
		}
	})

	t.Run("owner name", func(t *testing.T) {
		old := usernameOf
		usernameOf = func(uint32) (string, error) { return "\xff", nil }
		defer func() { usernameOf = old }()
		s := newSource(t, "")
		if got := s.Offer().Owner.Name; got != "�" {
			t.Fatalf("owner name = %q, want one U+FFFD", got)
		}
	})
}

// newTestFile writes content to a file in a new temporary directory and returns
// its path.
func newTestFile(t *testing.T, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestSourceMode checks the whole permission word, setuid included.
func TestSourceMode(t *testing.T) {
	path := newTestFile(t, []byte("x"))
	if err := os.Chmod(path, 0o755|os.ModeSetuid); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, path)
	if err := s.Hash(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := s.Offer().Mode; got != 0o4755 {
		t.Fatalf("mode = %#o, want 04755", got)
	}
}

// TestSourceNoteReplacedLimit checks that the note limit measures the replaced
// form, not the original bytes.
func TestSourceNoteReplacedLimit(t *testing.T) {
	note := strings.Repeat("a", MaxNoteBytes-1) + "\xff"
	path := newTestFile(t, []byte("x"))
	_, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: path, Note: note})
	if err == nil || !strings.Contains(err.Error(), "the note is longer than 4096 bytes") {
		t.Fatalf("error = %v, want the note limit", err)
	}
}

// TestSourceOwnerNameReplacedLimit checks that an owner name is empty when its
// replaced form is longer than 256 bytes.
func TestSourceOwnerNameReplacedLimit(t *testing.T) {
	old := usernameOf
	usernameOf = func(uint32) (string, error) { return strings.Repeat("a", MaxOwnerBytes-1) + "\xff", nil }
	defer func() { usernameOf = old }()
	path := newTestFile(t, []byte("x"))
	s := openTestSource(t, path)
	if err := s.Hash(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := s.Offer().Owner.Name; got != "" {
		t.Fatalf("owner name = %q, want empty", got)
	}
}

// TestSourceNameRuleRefused checks that a base name breaking the component rule
// is refused.
func TestSourceNameRuleRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), `a\b`)
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: path})
	if err == nil || !strings.Contains(err.Error(), "has a name that cannot be offered") {
		t.Fatalf("error = %v, want the name rule", err)
	}
}

// TestSourceNeverSendBeforeNoteLength checks that a never-send hit is reported
// before the note length is checked.
func TestSourceNeverSendBeforeNoteLength(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "key")
	if err := os.WriteFile(path, []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	reports := 0
	_, err := OpenSource(context.Background(), Policy{NeverSend: []string{dir}}, SourceRequest{
		Path:   path,
		Note:   strings.Repeat("a", MaxNoteBytes+1),
		Report: func(localpb.AuditEventKind, string) { reports++ },
	})
	if err == nil || !strings.Contains(err.Error(), "is under the never-send entry "+quotePath(dir)) {
		t.Fatalf("error = %v, want the never-send text", err)
	}
	if reports != 1 {
		t.Fatalf("reports = %d, want 1", reports)
	}
}

// TestSourceNeverSendDirComponent checks that a given path whose directory
// components resolve under an entry is refused.
func TestSourceNeverSendDirComponent(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	real := filepath.Join(dir, "real")
	if err := os.MkdirAll(filepath.Join(real, "ssh"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(dir, "outside")
	if err := os.Mkdir(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	key := filepath.Join(outside, "key")
	if err := os.WriteFile(key, []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(key, filepath.Join(real, "ssh", "id")); err != nil {
		t.Fatal(err)
	}
	entry := filepath.Join(link, "ssh")
	_, err = OpenSource(context.Background(), Policy{NeverSend: []string{entry}}, SourceRequest{
		Path: filepath.Join(entry, "id"),
	})
	if err == nil || !strings.Contains(err.Error(), "is under the never-send entry "+quotePath(entry)) {
		t.Fatalf("error = %v, want the never-send text", err)
	}
}

// TestSourceNeverSendRealPathOnly checks that a file reached through a link
// outside the entry is refused by its resolved path.
func TestSourceNeverSendRealPathOnly(t *testing.T) {
	dir := t.TempDir()
	entry := filepath.Join(dir, "entry")
	if err := os.Mkdir(entry, 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(entry, "target")
	if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(dir, "work")
	if err := os.Mkdir(work, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(work, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	_, err := OpenSource(context.Background(), Policy{NeverSend: []string{entry}}, SourceRequest{Path: link})
	resolvedTarget, rerr := filepath.EvalSymlinks(target)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if err == nil || !strings.Contains(err.Error(), quotePath(resolvedTarget)+" is under the never-send entry "+quotePath(entry)) {
		t.Fatalf("error = %v, want the never-send text from the resolved path", err)
	}
}

// TestSourceRefusalDetailValidUTF8 checks that a refusal's detail is valid UTF-8
// even when the path is not. macOS APFS refuses such a name, so there the path
// is injected instead of created.
func TestSourceRefusalDetailValidUTF8(t *testing.T) {
	var detail string
	report := func(_ localpb.AuditEventKind, d string) { detail = d }
	if runtime.GOOS == "darwin" {
		_ = refuseSendError(SourceRequest{Report: report}, "bad\xffname", "bad\xffname", "~/.ssh")
	} else {
		dir := t.TempDir()
		path := filepath.Join(dir, "bad\xffname")
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := OpenSource(context.Background(), Policy{NeverSend: []string{dir}}, SourceRequest{
			Path:   path,
			Report: report,
		})
		if err == nil {
			t.Fatal("the file was not refused")
		}
	}
	if !utf8.ValidString(detail) {
		t.Fatalf("detail = %q, want valid UTF-8", detail)
	}
	if got := strings.Count(detail, "\uFFFD"); got != 1 {
		t.Fatalf("detail = %q, replacement count = %d, want 1", detail, got)
	}
	if !strings.HasSuffix(detail, "bad\uFFFDname") {
		t.Fatalf("detail = %q, want it to end with %q", detail, "bad\uFFFDname")
	}
	if len(detail) > maxReportDetailBytes {
		t.Fatalf("detail is %d bytes, want at most %d", len(detail), maxReportDetailBytes)
	}
}

// TestSourceSizeLimit checks the largest offered size.
func TestSourceSizeLimit(t *testing.T) {
	if err := sizeLimitError("/x", maxOfferSize); err != nil {
		t.Fatalf("at the limit: %v", err)
	}
	err := sizeLimitError("/x", maxOfferSize+1)
	if err == nil || !strings.Contains(err.Error(), "is larger than 9007199254740991 bytes") {
		t.Fatalf("error = %v, want the size limit text", err)
	}
}

// TestSourceHashAfterPathRename checks that hashing reads the pinned descriptor,
// not the path, after the path is replaced.
func TestSourceHashAfterPathRename(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	content := patterned(InlineMax + 1)
	if err := os.WriteFile(real, content, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	s := openTestSource(t, link)
	replacement := filepath.Join(dir, "replacement")
	if err := os.WriteFile(replacement, bytes.Repeat([]byte{0xEE}, len(content)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, link); err != nil {
		t.Fatal(err)
	}
	if err := s.Hash(ctx); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(content)
	if got := s.Offer().Sha256; got != hex.EncodeToString(sum[:]) {
		t.Fatalf("sha256 = %q, want the pinned file's digest", got)
	}
}

// TestSourceNeverSendDefaultListHardLink checks that the default list's device
// filter keeps the walk from exhausting its bound before ~/.ssh.
func TestSourceNeverSendDefaultListHardLink(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root expands ~/ through the account database, not $HOME")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	ssh := filepath.Join(home, ".ssh")
	if err := os.MkdirAll(ssh, 0o700); err != nil {
		t.Fatal(err)
	}
	key := filepath.Join(ssh, "id_ed25519")
	if err := os.WriteFile(key, []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(home, "link")
	if err := os.Link(key, link); err != nil {
		t.Fatal(err)
	}
	defaultNeverSend := []string{
		"/proc", "/sys", "/dev", "~/.ssh", "~/.gnupg", "~/.aws", "~/.azure", "~/.kube",
		"~/.docker/config.json", "~/.config/gcloud", "~/.config/gh", "~/.config/op",
		"~/.netrc", "~/.git-credentials", "~/.npmrc", "~/.pypirc",
		"~/.cargo/credentials.toml", "~/.password-store", "~/.local/share/keyrings", "~/.peers",
		"~/.claude/.credentials.json", "~/.codex/auth.json",
		"/etc/peers", "/var/lib/peers", "/etc/shadow", "/etc/ssh",
	}
	var buf bytes.Buffer
	_, err := OpenSource(context.Background(), Policy{NeverSend: defaultNeverSend}, SourceRequest{
		Path: link,
		Log:  slog.New(slog.NewTextHandler(&buf, nil)),
	})
	resolvedHome, rerr := filepath.EvalSymlinks(home)
	if rerr != nil {
		t.Fatal(rerr)
	}
	linkUnderEntry := filepath.Join(resolvedHome, ".ssh", "id_ed25519")
	if err == nil || !strings.Contains(err.Error(), quotePath(linkUnderEntry)+" is under the never-send entry "+quotePath("~/.ssh")) {
		t.Fatalf("error = %v, want the link under ~/.ssh", err)
	}
	if strings.Contains(buf.String(), "incomplete") {
		t.Fatalf("the walk reported incomplete: %q", buf.String())
	}
}

// TestSourceLogHardLinkIncomplete checks that a walk cut short reaches the
// request's logger through OpenSource.
func TestSourceLogHardLinkIncomplete(t *testing.T) {
	dir := t.TempDir()
	entry := filepath.Join(dir, "entry")
	if err := os.Mkdir(entry, 0o755); err != nil {
		t.Fatal(err)
	}
	dummy := filepath.Join(dir, "dummy")
	if err := os.WriteFile(dummy, []byte("d"), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= hardLinkWalkMax; i++ {
		if err := os.Link(dummy, filepath.Join(entry, fmt.Sprintf("f%05d", i))); err != nil {
			t.Fatal(err)
		}
	}
	source := filepath.Join(dir, "source")
	if err := os.WriteFile(source, []byte("s"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(source, filepath.Join(entry, "zzz")); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	s, err := OpenSource(context.Background(), Policy{NeverSend: []string{entry}}, SourceRequest{
		Path: source,
		Log:  slog.New(slog.NewTextHandler(&buf, nil)),
	})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	defer func() { _ = s.Close() }()
	lines := 0
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if strings.TrimSpace(line) != "" {
			lines++
		}
	}
	if lines != 1 {
		t.Fatalf("log wrote %d lines, want 1: %q", lines, buf.String())
	}
}

// TestCauseText checks the exact cause text of the errors Texts the Engine
// Produces names.
func TestCauseText(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{unix.ELOOP, "too many levels of symbolic links"},
		{unix.ENOENT, "no such file or directory"},
		{unix.EWOULDBLOCK, "resource temporarily unavailable"},
		{&os.PathError{Op: "open", Path: "/x", Err: unix.ENOENT}, "no such file or directory"},
		{&os.SyscallError{Syscall: "flock", Err: unix.EWOULDBLOCK}, "resource temporarily unavailable"},
	}
	for _, c := range cases {
		if got := causeOf(c.err).Error(); got != c.want {
			t.Errorf("causeOf(%v) = %q, want %q", c.err, got, c.want)
		}
	}
}
