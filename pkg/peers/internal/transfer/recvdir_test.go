package transfer

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/wangzw/peers/pkg/macacl"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestReceiveDirRefusingRights states the receiving directory's macOS refusing
// set literally against design-sdk-transfer.md check 2: the rights that let
// another principal create, delete, write or take ownership of entries.
func TestReceiveDirRefusingRights(t *testing.T) {
	want := macacl.WriteData | macacl.Delete | macacl.AppendData | macacl.DeleteChild |
		macacl.WriteSecurity | macacl.TakeOwnership | macacl.GenericAll | macacl.GenericWrite
	if receiveDirRefusingRights != want {
		t.Fatalf("receiveDirRefusingRights = %#x, want %#x", receiveDirRefusingRights, want)
	}

	owner := [16]byte{0x6e, 0x07, 0xbe, 0x5c, 0x36, 0x09, 0x45, 0xf1, 0x8c, 0x49, 0x4b, 0x27, 0x5c, 0x42, 0x0f, 0x5b}
	other := [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xf0, 0x01}
	for _, right := range []struct {
		name  string
		right macacl.Rights
	}{
		{"write data", macacl.WriteData},
		{"delete", macacl.Delete},
		{"append", macacl.AppendData},
		{"delete child", macacl.DeleteChild},
		{"write security", macacl.WriteSecurity},
		{"change owner", macacl.TakeOwnership},
		{"generic all", macacl.GenericAll},
		{"generic write", macacl.GenericWrite},
	} {
		if !macacl.EntryRefuses(true, other, owner, right.right, receiveDirRefusingRights) {
			t.Errorf("a %s entry for another account was accepted, want refused", right.name)
		}
	}
	// 1<<1 is KAUTH_VNODE_READ_DATA: a read-only entry is not in this set.
	if macacl.EntryRefuses(true, other, owner, macacl.Rights(1<<1), receiveDirRefusingRights) {
		t.Error("a read entry for another account was refused, want accepted")
	}
}

// dirCause returns a *DirError's cause and checks its full text.
func dirCause(t *testing.T, err error) string {
	t.Helper()
	var de *DirError
	if !errors.As(err, &de) {
		t.Fatalf("error %v is not a *DirError", err)
	}
	want := "the receiving directory " + quotePath(de.Dir) + " cannot be used: " + de.Cause
	if de.Error() != want {
		t.Fatalf("text = %q, want %q", de.Error(), want)
	}
	return de.Cause
}

// mustMkdir creates a directory with mode, or sets the mode of one that
// exists.
func mustMkdir(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Mkdir(path, mode); err != nil && !errors.Is(err, os.ErrExist) {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// TestReceiveDirDefault checks the default receiving directory and its mode.
func TestReceiveDirDefault(t *testing.T) {
	work := t.TempDir()
	d, err := OpenReceiveDir(Policy{}, work, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	want := work + "/.peers-received"
	if d.Path() != want {
		t.Fatalf("Path = %q, want %q", d.Path(), want)
	}
	info, err := os.Stat(want)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Fatalf("mode = %v, want a directory of mode 0700", info.Mode())
	}
}

// TestReceiveDirRelative checks a relative files.receive_dir.
func TestReceiveDirRelative(t *testing.T) {
	work := t.TempDir()
	d, err := OpenReceiveDir(Policy{ReceiveDir: "incoming"}, work, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	want := work + "/incoming"
	if d.Path() != want {
		t.Fatalf("Path = %q, want %q", d.Path(), want)
	}
	if info, err := os.Stat(want); err != nil || !info.IsDir() {
		t.Fatalf("incoming directory missing: %v", err)
	}
}

// TestReceiveDirAbsolute checks an absolute files.receive_dir.
func TestReceiveDirAbsolute(t *testing.T) {
	work := t.TempDir()
	other := t.TempDir()
	// t.TempDir creates a directory with mode 0777 before the umask; the
	// receiving directory's own checks require 0700.
	mustMkdir(t, other, 0o700)
	d, err := OpenReceiveDir(Policy{ReceiveDir: other}, work, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	if d.Path() != other {
		t.Fatalf("Path = %q, want %q", d.Path(), other)
	}
}

// TestReceiveDirCreatedThroughSymlink checks creation through a working
// directory reached by a symbolic link.
func TestReceiveDirCreatedThroughSymlink(t *testing.T) {
	real := t.TempDir()
	base := t.TempDir()
	link := filepath.Join(base, "work")
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	d, err := OpenReceiveDir(Policy{}, link, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	if want := link + "/.peers-received"; d.Path() != want {
		t.Fatalf("Path = %q, want %q", d.Path(), want)
	}
	info, err := os.Stat(filepath.Join(real, ".peers-received"))
	if err != nil {
		t.Fatalf("created directory: %v", err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Fatalf("mode = %v, want a directory of mode 0700", info.Mode())
	}
}

// TestReceiveDirSymlinkLastComponent checks the refusal of a symbolic link as
// the last component.
func TestReceiveDirSymlinkLastComponent(t *testing.T) {
	work := t.TempDir()
	target := t.TempDir()
	if err := os.Symlink(target, filepath.Join(work, ".peers-received")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	_, err := OpenReceiveDir(Policy{}, work, true, nil)
	if got := dirCause(t, err); got != "it is a symbolic link" {
		t.Fatalf("cause = %q, want %q", got, "it is a symbolic link")
	}
}

// TestReceiveDirForeignOwner checks the refusal of a directory of another
// account through an injected effective uid.
func TestReceiveDirForeignOwner(t *testing.T) {
	work := t.TempDir()
	path := filepath.Join(work, ".peers-received")
	mustMkdir(t, path, 0o700)
	env := defaultDirEnv()
	env.euid = env.euid + 1
	_, err := openReceiveDir(Policy{}, work, true, nil, env)
	if got := dirCause(t, err); got != "it is not owned by this account" {
		t.Fatalf("cause = %q, want %q", got, "it is not owned by this account")
	}
}

// TestReceiveDirWritableByGroup checks the refusal of a group-writable
// directory.
func TestReceiveDirWritableByGroup(t *testing.T) {
	work := t.TempDir()
	mustMkdir(t, filepath.Join(work, ".peers-received"), 0o770)
	_, err := OpenReceiveDir(Policy{}, work, true, nil)
	if got := dirCause(t, err); got != "it is writable by group or others" {
		t.Fatalf("cause = %q, want %q", got, "it is writable by group or others")
	}
}

// TestReceiveDirACLGrantsWrite checks the refusal of a directory whose ACL
// reader reports a grant.
func TestReceiveDirACLGrantsWrite(t *testing.T) {
	work := t.TempDir()
	mustMkdir(t, filepath.Join(work, ".peers-received"), 0o700)
	env := defaultDirEnv()
	env.acl = func(*os.File, uint32) (bool, error) { return true, nil }
	_, err := openReceiveDir(Policy{}, work, true, nil, env)
	if got := dirCause(t, err); got != "its ACL lets another account write to it" {
		t.Fatalf("cause = %q, want %q", got, "its ACL lets another account write to it")
	}
}

// TestReceiveDirMemoryBacked checks the refusal of a memory-backed file
// system through an injected file-system type.
func TestReceiveDirMemoryBacked(t *testing.T) {
	work := t.TempDir()
	env := defaultDirEnv()
	env.fsType = func(*os.File) (string, error) { return "tmpfs", nil }
	_, err := openReceiveDir(Policy{}, work, true, nil, env)
	if got := dirCause(t, err); got != "it is on a memory-backed file system" {
		t.Fatalf("cause = %q, want %q", got, "it is on a memory-backed file system")
	}
}

// TestReceiveDirFilesystemError checks that a file-system type read failure
// refuses the directory.
func TestReceiveDirFilesystemError(t *testing.T) {
	work := t.TempDir()
	env := defaultDirEnv()
	env.fsType = func(*os.File) (string, error) { return "", errors.New("statfs failed") }
	_, err := openReceiveDir(Policy{}, work, true, nil, env)
	if got := dirCause(t, err); got != "statfs failed" {
		t.Fatalf("cause = %q, want the injected error", got)
	}
}

// TestReceiveDirACLerror checks that an ACL read failure refuses the
// directory.
func TestReceiveDirACLerror(t *testing.T) {
	work := t.TempDir()
	env := defaultDirEnv()
	env.acl = func(*os.File, uint32) (bool, error) { return false, errors.New("acl unreadable") }
	_, err := openReceiveDir(Policy{}, work, true, nil, env)
	if got := dirCause(t, err); got != "acl unreadable" {
		t.Fatalf("cause = %q, want the injected error", got)
	}
}

// TestReceiveDirAbsentIsNotCreated checks that an opening without creation
// leaves an absent last component absent.
func TestReceiveDirAbsentIsNotCreated(t *testing.T) {
	work := t.TempDir()
	d, err := OpenReceiveDir(Policy{}, work, false, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	want := work + "/.peers-received"
	if d.Path() != want {
		t.Fatalf("Path = %q, want %q", d.Path(), want)
	}
	if _, err := os.Stat(want); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat = %v, want not-exist", err)
	}
}

// TestReceiveDirAbsentParentMemoryBacked checks that the file-system check
// applies to the parent of an absent last component.
func TestReceiveDirAbsentParentMemoryBacked(t *testing.T) {
	work := t.TempDir()
	env := defaultDirEnv()
	env.fsType = func(*os.File) (string, error) { return "ramfs", nil }
	_, err := openReceiveDir(Policy{}, work, false, nil, env)
	if got := dirCause(t, err); got != "it is on a memory-backed file system" {
		t.Fatalf("cause = %q, want %q", got, "it is on a memory-backed file system")
	}
}

// TestReceiveDirAbsentParentNotChecked checks that an absent last component
// does not apply the owner and mode checks to its parent.
func TestReceiveDirAbsentParentNotChecked(t *testing.T) {
	work := t.TempDir()
	if err := os.Chmod(work, 0o770); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	d, err := OpenReceiveDir(Policy{}, work, false, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestReceiveDirNotDirectory checks the refusal of a regular file at the
// receiving directory's name.
func TestReceiveDirNotDirectory(t *testing.T) {
	work := t.TempDir()
	path := filepath.Join(work, ".peers-received")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	_, err := OpenReceiveDir(Policy{}, work, true, nil)
	dirCause(t, err)
}

// TestReceiveDirParentMissing checks the refusal of a missing parent and its
// exact cause text.
func TestReceiveDirParentMissing(t *testing.T) {
	work := filepath.Join(t.TempDir(), "missing")
	_, err := OpenReceiveDir(Policy{}, work, true, nil)
	if got := dirCause(t, err); got != "no such file or directory" {
		t.Fatalf("cause = %q, want the errno text", got)
	}
}

// TestReceiveDirClose checks that a second Close reports the closed
// descriptors.
func TestReceiveDirClose(t *testing.T) {
	d, err := OpenReceiveDir(Policy{}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := d.Close(); err == nil {
		t.Fatal("a second Close returned no error")
	}
}

// TestReceiveDirParentDescriptor checks the descriptor an absent directory
// keeps.
func TestReceiveDirParentDescriptor(t *testing.T) {
	d, err := OpenReceiveDir(Policy{}, t.TempDir(), false, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	if fd := d.dirFD(); fd < 0 {
		t.Fatalf("dirFD = %d, want the parent's descriptor", fd)
	}
}

// TestReceiveDirErrorUsesJoinedPath checks that a refusal names the joined
// path, not the descriptor's path.
func TestReceiveDirErrorUsesJoinedPath(t *testing.T) {
	real := t.TempDir()
	base := t.TempDir()
	link := filepath.Join(base, "work")
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	env := defaultDirEnv()
	env.fsType = func(*os.File) (string, error) { return "tmpfs", nil }
	_, err := openReceiveDir(Policy{}, link, true, nil, env)
	if got := dirCause(t, err); got != "it is on a memory-backed file system" {
		t.Fatalf("cause = %q, want the memory-backed refusal", got)
	}
	var de *DirError
	if !errors.As(err, &de) {
		t.Fatalf("error %v is not a *DirError", err)
	}
	if want := link + "/.peers-received"; de.Dir != want {
		t.Fatalf("Dir = %q, want the joined path %q", de.Dir, want)
	}
}

// reportCall is one file event a report function received.
type reportCall struct {
	kind   localpb.AuditEventKind
	detail string
}

// reportRecorder returns a report function that records its calls.
func reportRecorder(calls *[]reportCall) func(localpb.AuditEventKind, string) {
	return func(kind localpb.AuditEventKind, detail string) {
		*calls = append(*calls, reportCall{kind: kind, detail: detail})
	}
}

// resolvedPath returns the path with every link resolved.
func resolvedPath(t *testing.T, path string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatalf("resolve %s: %v", path, err)
	}
	return resolved
}

// TestReceiveDirNoWriteAbsoluteEntry checks a files.no_write_dirs path entry
// and its report.
func TestReceiveDirNoWriteAbsoluteEntry(t *testing.T) {
	parent := t.TempDir()
	work := filepath.Join(parent, "work")
	mustMkdir(t, work, 0o700)
	var calls []reportCall
	_, err := OpenReceiveDir(Policy{NoWriteDirs: []string{parent}}, work, true, reportRecorder(&calls))
	if got := dirCause(t, err); got != noWriteCause(parent) {
		t.Fatalf("cause = %q, want %q", got, noWriteCause(parent))
	}
	if len(calls) != 1 {
		t.Fatalf("report called %d times, want once", len(calls))
	}
	if calls[0].kind != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED {
		t.Fatalf("report kind = %v, want file_write_refused", calls[0].kind)
	}
	if want := resolvedPath(t, filepath.Join(work, ".peers-received")); calls[0].detail != want {
		t.Fatalf("detail = %q, want %q", calls[0].detail, want)
	}
}

// TestReceiveDirNoWriteComponent checks a component entry.
func TestReceiveDirNoWriteComponent(t *testing.T) {
	parent := t.TempDir()
	work := filepath.Join(parent, ".git", "w")
	if err := os.MkdirAll(work, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	_, err := OpenReceiveDir(Policy{NoWriteDirs: []string{".git"}}, work, true, nil)
	if got := dirCause(t, err); got != noWriteCause(".git") {
		t.Fatalf("cause = %q, want %q", got, noWriteCause(".git"))
	}
}

// TestReceiveDirNoWriteNoHit checks a directory outside every entry.
func TestReceiveDirNoWriteNoHit(t *testing.T) {
	var calls []reportCall
	d, err := OpenReceiveDir(Policy{NoWriteDirs: []string{t.TempDir()}}, t.TempDir(), true, reportRecorder(&calls))
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	if len(calls) != 0 {
		t.Fatalf("report called %d times, want none", len(calls))
	}
}

// TestReceiveDirNoWriteAbsentCandidate checks an absent last component under
// an entry.
func TestReceiveDirNoWriteAbsentCandidate(t *testing.T) {
	parent := t.TempDir()
	work := filepath.Join(parent, "work")
	mustMkdir(t, work, 0o700)
	var calls []reportCall
	_, err := OpenReceiveDir(Policy{NoWriteDirs: []string{parent}}, work, false, reportRecorder(&calls))
	if got := dirCause(t, err); got != noWriteCause(parent) {
		t.Fatalf("cause = %q, want %q", got, noWriteCause(parent))
	}
	if len(calls) != 1 {
		t.Fatalf("report called %d times, want once", len(calls))
	}
	if want := resolveDirs(filepath.Join(work, ".peers-received")); calls[0].detail != want {
		t.Fatalf("detail = %q, want %q", calls[0].detail, want)
	}
}

// TestReceiveDirNoWriteThroughSymlink checks an entry reached through a
// symbolic link.
func TestReceiveDirNoWriteThroughSymlink(t *testing.T) {
	blocked := t.TempDir()
	real := filepath.Join(blocked, "repo")
	mustMkdir(t, real, 0o700)
	link := filepath.Join(t.TempDir(), "work")
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	_, err := OpenReceiveDir(Policy{NoWriteDirs: []string{blocked}}, link, true, nil)
	if got := dirCause(t, err); got != noWriteCause(blocked) {
		t.Fatalf("cause = %q, want %q", got, noWriteCause(blocked))
	}
}

// TestReportNoWriteNonUTF8 checks that a no-write detail is replaced and cut
// as a file event's detail requires. macOS APFS refuses a name that is not
// UTF-8, so there the path is injected instead of created.
func TestReportNoWriteNonUTF8(t *testing.T) {
	var calls []reportCall
	if runtime.GOOS == "darwin" {
		parent := t.TempDir()
		reportNoWrite(reportRecorder(&calls), filepath.Join(parent, "w\xff"))
	} else {
		parent := t.TempDir()
		work := filepath.Join(parent, "w\xff")
		mustMkdir(t, work, 0o700)
		_, err := OpenReceiveDir(Policy{NoWriteDirs: []string{parent}}, work, true, reportRecorder(&calls))
		if got := dirCause(t, err); got != noWriteCause(parent) {
			t.Fatalf("cause = %q, want %q", got, noWriteCause(parent))
		}
	}
	if len(calls) != 1 {
		t.Fatalf("report called %d times, want once", len(calls))
	}
	detail := calls[0].detail
	if !utf8.ValidString(detail) {
		t.Fatalf("detail %q is not valid UTF-8", detail)
	}
	if !strings.Contains(detail, "\uFFFD") {
		t.Fatalf("detail %q has no replacement character", detail)
	}
	if len(detail) > maxReportDetailBytes {
		t.Fatalf("detail is %d bytes, want at most %d", len(detail), maxReportDetailBytes)
	}
}

// TestReceiveDirTrailingSlash checks that a trailing slash names the same
// directory.
func TestReceiveDirTrailingSlash(t *testing.T) {
	work := t.TempDir()
	withSlash, err := OpenReceiveDir(Policy{ReceiveDir: "incoming/"}, work, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = withSlash.Close() }()
	plain, err := OpenReceiveDir(Policy{ReceiveDir: "incoming"}, work, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = plain.Close() }()
	if withSlash.key != plain.key {
		t.Fatalf("keys differ: %+v and %+v", withSlash.key, plain.key)
	}
	if info, err := os.Stat(plain.Path()); err != nil || !info.IsDir() {
		t.Fatalf("incoming directory missing: %v", err)
	}
}

// TestReceiveDirCheckOrder checks that an earlier check's cause wins when two
// would fail.
func TestReceiveDirCheckOrder(t *testing.T) {
	t.Run("foreign owner before mode", func(t *testing.T) {
		work := t.TempDir()
		mustMkdir(t, filepath.Join(work, ".peers-received"), 0o770)
		env := defaultDirEnv()
		env.euid = env.euid + 1
		_, err := openReceiveDir(Policy{}, work, true, nil, env)
		if got := dirCause(t, err); got != "it is not owned by this account" {
			t.Fatalf("cause = %q, want the owner refusal", got)
		}
	})
	t.Run("acl before file system", func(t *testing.T) {
		work := t.TempDir()
		mustMkdir(t, filepath.Join(work, ".peers-received"), 0o700)
		env := defaultDirEnv()
		env.acl = func(*os.File, uint32) (bool, error) { return true, nil }
		env.fsType = func(*os.File) (string, error) { return "tmpfs", nil }
		_, err := openReceiveDir(Policy{}, work, true, nil, env)
		if got := dirCause(t, err); got != "its ACL lets another account write to it" {
			t.Fatalf("cause = %q, want the ACL refusal", got)
		}
	})
	t.Run("file system before no-write", func(t *testing.T) {
		parent := t.TempDir()
		work := filepath.Join(parent, "work")
		mustMkdir(t, work, 0o700)
		env := defaultDirEnv()
		env.fsType = func(*os.File) (string, error) { return "tmpfs", nil }
		_, err := openReceiveDir(Policy{NoWriteDirs: []string{parent}}, work, true, nil, env)
		if got := dirCause(t, err); got != "it is on a memory-backed file system" {
			t.Fatalf("cause = %q, want the file-system refusal", got)
		}
	})
}

// TestDirErrorText checks the refusal text and its quoting.
func TestDirErrorText(t *testing.T) {
	err := &DirError{Dir: "/tmp/x", Cause: "it is a symbolic link"}
	want := `the receiving directory "/tmp/x" cannot be used: it is a symbolic link`
	if err.Error() != want {
		t.Fatalf("text = %q, want %q", err.Error(), want)
	}
	if got := (&DirError{Dir: "a<b"}).Error(); !strings.Contains(got, `"a<b"`) {
		t.Fatalf("text = %q, want the path quoted without HTML escaping", got)
	}
}

// TestResolveReceiveDir checks the joining of files.receive_dir without
// lexical cleaning.
func TestResolveReceiveDir(t *testing.T) {
	cases := []struct{ configured, work, want string }{
		{"", "/w", "/w/.peers-received"},
		{"incoming", "/w", "/w/incoming"},
		{"/abs/dir", "/w", "/abs/dir"},
		{"a/../b", "/w", "/w/a/../b"},
		{"incoming", "/", "/incoming"},
		{"incoming", "", "incoming"},
		{"incoming", "/w/", "/w/incoming"},
	}
	for _, c := range cases {
		if got := resolveReceiveDir(c.configured, c.work); got != c.want {
			t.Errorf("resolveReceiveDir(%q, %q) = %q, want %q", c.configured, c.work, got, c.want)
		}
	}
}

// TestSplitReceivePath checks the last-component split without lexical
// cleaning.
func TestSplitReceivePath(t *testing.T) {
	cases := []struct{ path, parent, base string }{
		{"/w/x", "/w", "x"},
		{"/x", "/", "x"},
		{"x", ".", "x"},
		{"/w/a/../b", "/w/a/..", "b"},
	}
	for _, c := range cases {
		parent, base := splitReceivePath(c.path)
		if parent != c.parent || base != c.base {
			t.Errorf("splitReceivePath(%q) = %q, %q; want %q, %q", c.path, parent, base, c.parent, c.base)
		}
	}
}
