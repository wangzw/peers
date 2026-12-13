package transfer

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// testReceiveDir opens a fresh receiving directory under a temporary working
// directory.
func testReceiveDir(t *testing.T) *ReceiveDir {
	t.Helper()
	d, err := OpenReceiveDir(Policy{}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

// reserveTestPart reserves size under a policy that will not refuse.
func reserveTestPart(t *testing.T, d *ReceiveDir, size uint64) *Reservation {
	t.Helper()
	r, err := d.Reserve(size, Policy{ReceiveQuotaMiB: 1 << 20})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	return r
}

// createTestPart creates a part file of size under a policy that will not
// refuse.
func createTestPart(t *testing.T, d *ReceiveDir, size uint64) *Part {
	t.Helper()
	p, err := d.CreatePart(reserveTestPart(t, d, size))
	if err != nil {
		t.Fatalf("CreatePart: %v", err)
	}
	return p
}

// sumHex returns the SHA-256 of b in lowercase hexadecimal.
func sumHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// entryNames returns the names directly in dir.
func entryNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names
}

// replaceDrawName makes drawName return names in order for one test.
func replaceDrawName(t *testing.T, names ...string) {
	t.Helper()
	old := drawName
	i := 0
	drawName = func() (string, error) {
		if i >= len(names) {
			return "", errors.New("no name left")
		}
		name := names[i]
		i++
		return name, nil
	}
	t.Cleanup(func() { drawName = old })
}

// TestPartNoEntryBeforeFinish checks that only hidden names exist until the
// publication.
func TestPartNoEntryBeforeFinish(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 10)
	content := []byte("0123456789")
	if err := p.WriteAt(0, content); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	for _, name := range entryNames(t, d.Path()) {
		if !strings.HasPrefix(name, ".") {
			t.Fatalf("entry %q has no leading dot before Finish", name)
		}
	}
	path, err := p.Finish(sumHex(content))
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if base := filepath.Base(path); !strings.HasPrefix(base, "peers-") || filepath.Ext(base) != "" {
		t.Fatalf("published name %q is not a peers- name without extension", base)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read published file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("published content = %q, want %q", got, content)
	}
	if names := entryNames(t, d.Path()); len(names) != 1 || names[0] != filepath.Base(path) {
		t.Fatalf("directory holds %v, want only the published file", names)
	}
}

// TestPartWritePastSize checks that a write past the offered size fails
// without changing the file.
func TestPartWritePastSize(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 10)
	defer func() { _ = p.Abort() }()
	content := []byte("0123456789")
	if err := p.WriteAt(0, content); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := p.WriteAt(10, []byte("x")); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("WriteAt past size = %v, want ErrSizeMismatch", err)
	}
	if err := p.WriteAt(0, make([]byte, 11)); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("WriteAt spanning past size = %v, want ErrSizeMismatch", err)
	}
	if p.Verified() != 10 {
		t.Fatalf("Verified = %d, want 10", p.Verified())
	}
	got, err := os.ReadFile(filepath.Join(d.Path(), p.name))
	if err != nil {
		t.Fatalf("read part file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("part content = %q, want %q", got, content)
	}
}

// TestPartWriteOutOfOrder checks that a write at an unverified offset is
// refused.
func TestPartWriteOutOfOrder(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 10)
	defer func() { _ = p.Abort() }()
	if err := p.WriteAt(5, []byte("x")); err == nil {
		t.Fatal("a write at an unverified offset was accepted")
	}
}

// TestPartFinishWrongHash checks that a wrong SHA-256 fails the end check and
// that Abort leaves nothing.
func TestPartFinishWrongHash(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 3)
	if err := p.WriteAt(0, []byte("abc")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if _, err := p.Finish(strings.Repeat("0", 64)); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("Finish = %v, want ErrChecksumMismatch", err)
	}
	if err := p.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if names := entryNames(t, d.Path()); len(names) != 0 {
		t.Fatalf("directory holds %v after Abort, want nothing", names)
	}
}

// TestPartFinishShort checks that a short part file fails the end check and
// that Abort leaves nothing.
func TestPartFinishShort(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 10)
	content := []byte("abcde")
	if err := p.WriteAt(0, content); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if _, err := p.Finish(sumHex(content)); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("Finish = %v, want ErrSizeMismatch", err)
	}
	if err := p.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if names := entryNames(t, d.Path()); len(names) != 0 {
		t.Fatalf("directory holds %v after Abort, want nothing", names)
	}
}

// TestPartTwoPublications checks two publications get different peers- names
// of mode 0600 whatever the umask.
func TestPartTwoPublications(t *testing.T) {
	d := testReceiveDir(t)
	old := syscall.Umask(0o777)
	defer syscall.Umask(old)
	paths := make([]string, 2)
	for i := range paths {
		p := createTestPart(t, d, 3)
		if err := p.WriteAt(0, []byte("abc")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		path, err := p.Finish(sumHex([]byte("abc")))
		if err != nil {
			t.Fatalf("Finish: %v", err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat published file: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("mode = %v, want 0600", info.Mode())
		}
		paths[i] = path
	}
	if paths[0] == paths[1] {
		t.Fatalf("both publications used %q", paths[0])
	}
}

// TestPublishedPathIsJoined checks that publication returns the joined path,
// not the directory's descriptor path.
func TestPublishedPathIsJoined(t *testing.T) {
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
	p := createTestPart(t, d, 1)
	if err := p.WriteAt(0, []byte("x")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	path, err := p.Finish(sumHex([]byte("x")))
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	wantDir := link + "/.peers-received"
	if filepath.Dir(path) != wantDir || !strings.HasPrefix(path, wantDir+"/") {
		t.Fatalf("published path = %q, want a name under %q", path, wantDir)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("published file is not reachable by the returned path: %v", err)
	}
}

// TestPartAllocationBound checks the allocation stays within the verified
// bytes plus one segment.
func TestPartAllocationBound(t *testing.T) {
	d := testReceiveDir(t)
	const size = 1 << 20
	p := createTestPart(t, d, size)
	info, err := os.Stat(filepath.Join(d.Path(), p.name))
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if allocated := info.Sys().(*syscall.Stat_t).Blocks * 512; allocated != 0 {
		t.Fatalf("truncation allocated %d bytes", allocated)
	}
	content := bytes.Repeat([]byte("x"), size)
	if err := p.WriteAt(0, content); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	info, err = os.Stat(filepath.Join(d.Path(), p.name))
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	allocated := info.Sys().(*syscall.Stat_t).Blocks * 512
	if allocated > size+SegmentBytes {
		t.Fatalf("allocated %d bytes, want at most %d", allocated, size+SegmentBytes)
	}
	if err := p.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
}

// TestPartAllocationSegment checks that the first write allocates a whole
// 64 MiB segment.
func TestPartAllocationSegment(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux reports preallocated blocks to the extent this case needs")
	}
	d := testReceiveDir(t)
	available, err := dirAvailableBytes(d.dirOrParent())
	if err != nil {
		t.Fatalf("dirAvailableBytes: %v", err)
	}
	if available < 128<<20 {
		t.Skipf("the volume has %d bytes free, less than the %d the case needs", available, 128<<20)
	}
	p := createTestPart(t, d, 128<<20)
	defer func() { _ = p.Abort() }()
	if err := p.WriteAt(0, bytes.Repeat([]byte("x"), BlockSize)); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	info, err := os.Stat(filepath.Join(d.Path(), p.name))
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	allocated := info.Sys().(*syscall.Stat_t).Blocks * 512
	if allocated < SegmentBytes || allocated > SegmentBytes+BlockSize {
		t.Fatalf("allocated %d bytes after one block, want between %d and %d", allocated, SegmentBytes, SegmentBytes+BlockSize)
	}
}

// TestPartAbortAfterFinishKeepsPublished checks that Abort after Finish
// leaves the published file.
func TestPartAbortAfterFinishKeepsPublished(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 1)
	if err := p.WriteAt(0, []byte("x")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	path, err := p.Finish(sumHex([]byte("x")))
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := p.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("published file is gone after Abort: %v", err)
	}
}

// TestPartEmptyFile checks the end check and publication of an empty file.
func TestPartEmptyFile(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 0)
	path, err := p.Finish(sumHex(nil))
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Size() != 0 || info.Mode().Perm() != 0o600 {
		t.Fatalf("size = %d, mode = %v, want 0 and 0600", info.Size(), info.Mode())
	}
}

// TestPartWritesWithinOneSegment checks a second write that stays inside the
// allocated segment.
func TestPartWritesWithinOneSegment(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 200)
	defer func() { _ = p.Abort() }()
	if err := p.WriteAt(0, make([]byte, 100)); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := p.WriteAt(100, make([]byte, 100)); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if p.Verified() != 200 {
		t.Fatalf("Verified = %d, want 200", p.Verified())
	}
}

// TestPartUseAfterFinish checks that a finished part refuses further use.
func TestPartUseAfterFinish(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 1)
	content := []byte("x")
	if err := p.WriteAt(0, content); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if _, err := p.Finish(sumHex(content)); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := p.WriteAt(0, content); err == nil {
		t.Fatal("WriteAt after Finish succeeded")
	}
	if _, err := p.Finish(sumHex(content)); err == nil {
		t.Fatal("a second Finish succeeded")
	}
}

// TestCreatePartAbsentDirectory checks that a part cannot be created without
// a directory.
func TestCreatePartAbsentDirectory(t *testing.T) {
	work := t.TempDir()
	d, err := OpenReceiveDir(Policy{}, work, false, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	r, err := d.Reserve(1, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	defer r.Release()
	if _, err := d.CreatePart(r); err == nil {
		t.Fatal("CreatePart on an absent directory succeeded")
	}
}

// TestCreatePartForeignReservation checks that a reservation of one
// directory cannot create a part in another.
func TestCreatePartForeignReservation(t *testing.T) {
	one := testReceiveDir(t)
	two := testReceiveDir(t)
	r := reserveTestPart(t, one, 1)
	defer r.Release()
	if _, err := two.CreatePart(r); err == nil {
		t.Fatal("a reservation of another directory was accepted")
	}
}

// TestCreatePartDoesNotReplaceName checks that a regular file at a drawn name
// is left unchanged.
func TestCreatePartDoesNotReplaceName(t *testing.T) {
	d := testReceiveDir(t)
	r := reserveTestPart(t, d, 1)
	replaceDrawName(t, "dup", "fresh")
	existing := filepath.Join(d.Path(), partPrefix+"dup")
	if err := os.WriteFile(existing, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write existing name: %v", err)
	}
	p, err := d.CreatePart(r)
	if err != nil {
		t.Fatalf("CreatePart: %v", err)
	}
	defer func() { _ = p.Abort() }()
	if want := partPrefix + "fresh"; p.name != want {
		t.Fatalf("part name = %q, want %q", p.name, want)
	}
	content, err := os.ReadFile(existing)
	if err != nil || !bytes.Equal(content, []byte("keep")) {
		t.Fatalf("an existing file at the name was changed: %v, %q", err, content)
	}
}

// TestCreatePartDoesNotFollowName checks that a symbolic link at a drawn name
// is not followed.
func TestCreatePartDoesNotFollowName(t *testing.T) {
	d := testReceiveDir(t)
	r := reserveTestPart(t, d, 1)
	replaceDrawName(t, "link", "fresh")
	target := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	if err := os.Symlink(target, filepath.Join(d.Path(), partPrefix+"link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	p, err := d.CreatePart(r)
	if err != nil {
		t.Fatalf("CreatePart: %v", err)
	}
	defer func() { _ = p.Abort() }()
	if want := partPrefix + "fresh"; p.name != want {
		t.Fatalf("part name = %q, want %q", p.name, want)
	}
	content, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(content, []byte("keep")) {
		t.Fatalf("the link's target was changed: %v, %q", err, content)
	}
}

// TestCreatePartLocked checks that the new part file is locked against
// another descriptor.
func TestCreatePartLocked(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 4)
	defer func() { _ = p.Abort() }()
	f, err := os.OpenFile(filepath.Join(d.Path(), p.name), os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open part file: %v", err)
	}
	defer func() { _ = f.Close() }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("flock = %v, want EWOULDBLOCK", err)
	}
}

// TestCreatePartNameRace checks that a name removed after the lock makes the
// creation retry.
func TestCreatePartNameRace(t *testing.T) {
	d := testReceiveDir(t)
	old := afterPartLock
	removed := 0
	afterPartLock = func(dirFD int, name string) {
		if removed > 0 {
			return
		}
		removed++
		_ = unix.Unlinkat(dirFD, name, 0)
	}
	t.Cleanup(func() { afterPartLock = old })
	p := createTestPart(t, d, 4)
	defer func() { _ = p.Abort() }()
	if removed != 1 {
		t.Fatalf("removed %d times, want 1", removed)
	}
	info, err := os.Stat(filepath.Join(d.Path(), p.name))
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("the returned part file is not at its name: %v", err)
	}
}

// TestCreatePartLockRace checks that a lock another descriptor takes first
// makes the creation retry with a new name.
func TestCreatePartLockRace(t *testing.T) {
	d := testReceiveDir(t)
	old := beforePartLock
	locked := 0
	var held *os.File
	beforePartLock = func(dirFD int, name string) {
		if locked > 0 {
			return
		}
		locked++
		f, err := os.OpenFile(filepath.Join(d.Path(), name), os.O_RDONLY, 0)
		if err != nil {
			t.Errorf("open for the first lock: %v", err)
			return
		}
		if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
			t.Errorf("first lock: %v", err)
		}
		held = f
	}
	t.Cleanup(func() {
		beforePartLock = old
		if held != nil {
			_ = held.Close()
		}
	})
	r := reserveTestPart(t, d, 4)
	p, err := d.CreatePart(r)
	if err != nil {
		t.Fatalf("CreatePart: %v", err)
	}
	defer func() { _ = p.Abort() }()
	if locked != 1 {
		t.Fatalf("the pre-lock hook ran %d times, want once", locked)
	}
	if info, err := os.Stat(filepath.Join(d.Path(), p.name)); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("the returned part file is not at its name: %v", err)
	}
	if _, err := d.CreatePart(r); err == nil {
		t.Fatal("the reservation was consumed twice")
	}
}

// TestCreatePartLastError checks that eight taken names fail with the last
// system error.
func TestCreatePartLastError(t *testing.T) {
	d := testReceiveDir(t)
	names := make([]string, partAttempts)
	for i := range names {
		names[i] = strings.Repeat(string(rune('a'+i)), nameLen)
	}
	r := reserveTestPart(t, d, 1)
	replaceDrawName(t, names...)
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(d.Path(), partPrefix+name), []byte("x"), 0o600); err != nil {
			t.Fatalf("write taken name: %v", err)
		}
	}
	if _, err := d.CreatePart(r); !errors.Is(err, unix.EEXIST) {
		t.Fatalf("CreatePart = %v, want the last EEXIST", err)
	}
	r.Release()
}

// TestCreatePartNameReplaced checks that eight names that come to point at
// another file fail with the last error and leave those files alone.
func TestCreatePartNameReplaced(t *testing.T) {
	d := testReceiveDir(t)
	old := afterPartLock
	afterPartLock = func(dirFD int, name string) {
		_ = unix.Unlinkat(dirFD, name, 0)
		f, err := os.OpenFile(filepath.Join(d.Path(), name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Errorf("plant another file: %v", err)
			return
		}
		_ = f.Close()
	}
	t.Cleanup(func() { afterPartLock = old })
	r := reserveTestPart(t, d, 1)
	if _, err := d.CreatePart(r); !errors.Is(err, unix.EEXIST) {
		t.Fatalf("CreatePart = %v, want the last error", err)
	}
	r.Release()
	if names := entryNames(t, d.Path()); len(names) != partAttempts {
		t.Fatalf("directory holds %d names, want the %d planted files left alone", len(names), partAttempts)
	}
}

// TestPublishExistingNameUnchanged checks that an existing file at a drawn
// published name is left unchanged.
func TestPublishExistingNameUnchanged(t *testing.T) {
	d := testReceiveDir(t)
	replaceDrawName(t, "part1", "taken", "free")
	taken := filepath.Join(d.Path(), publishedPrefix+"taken")
	if err := os.WriteFile(taken, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write taken name: %v", err)
	}
	p := createTestPart(t, d, 1)
	if err := p.WriteAt(0, []byte("x")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	path, err := p.Finish(sumHex([]byte("x")))
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if want := joinName(d.Path(), publishedPrefix+"free"); path != want {
		t.Fatalf("published path = %q, want %q", path, want)
	}
	content, err := os.ReadFile(taken)
	if err != nil || !bytes.Equal(content, []byte("keep")) {
		t.Fatalf("an existing file at the name was changed: %v, %q", err, content)
	}
}

// TestPublishWithoutHardLinks checks publication by rename where the volume
// has no hard links.
func TestPublishWithoutHardLinks(t *testing.T) {
	d := testReceiveDir(t)
	old := linkPart
	linkPart = func(int, string, string) error { return syscall.EPERM }
	t.Cleanup(func() { linkPart = old })
	p := createTestPart(t, d, 1)
	if err := p.WriteAt(0, []byte("x")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	path, err := p.Finish(sumHex([]byte("x")))
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("published file is missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(d.Path(), p.name)); !os.IsNotExist(err) {
		t.Fatalf("the part name survived a rename: %v", err)
	}
}

// TestPublishUnlinkFailure checks that a published file whose part name
// cannot be removed is returned, counted once, and left to the cleanup.
func TestPublishUnlinkFailure(t *testing.T) {
	d := testReceiveDir(t)
	old := unlinkPart
	unlinkPart = func(int, string) error { return syscall.EIO }
	t.Cleanup(func() { unlinkPart = old })
	const size = 5 << 20
	p := createTestPart(t, d, size)
	content := bytes.Repeat([]byte("x"), size)
	if err := p.WriteAt(0, content); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	path, err := p.Finish(sumHex(content))
	if err != nil {
		t.Fatalf("Finish = %v, want the published path", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("published file is missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(d.Path(), p.name)); err != nil {
		t.Fatalf("the part name should be left to the cleanup: %v", err)
	}
	if _, _, reserved := accountsOf(d.key); reserved != 0 {
		t.Fatalf("reserved = %d, want the registration released", reserved)
	}
	// Keep the leftover part name from the cleanup so one scan sees both hard
	// links; the scan must count the inode once.
	hold, err := os.OpenFile(filepath.Join(d.Path(), p.name), os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open left part name: %v", err)
	}
	defer func() { _ = hold.Close() }()
	if err := unix.Flock(int(hold.Fd()), unix.LOCK_EX); err != nil {
		t.Fatalf("flock: %v", err)
	}
	r, err := d.Reserve(size, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve = %v, want the hard links counted once", err)
	}
	r.Release()
}

// TestWriteNoSpaceMapping checks that a write the volume cannot satisfy maps
// to ErrNoSpace when preallocation is unsupported.
func TestWriteNoSpaceMapping(t *testing.T) {
	d := testReceiveDir(t)
	oldAllocate, oldWrite := allocatePart, writePart
	allocatePart = func(*os.File, int64, int64) error { return nil }
	writePart = func(*os.File, []byte, int64) (int, error) { return 0, syscall.ENOSPC }
	t.Cleanup(func() { allocatePart, writePart = oldAllocate, oldWrite })
	p := createTestPart(t, d, 10)
	defer func() { _ = p.Abort() }()
	if err := p.WriteAt(0, make([]byte, 10)); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("WriteAt = %v, want ErrNoSpace", err)
	}
}

// TestConcurrentParts checks reservations and part files of one directory
// under concurrent use.
func TestConcurrentParts(t *testing.T) {
	d := testReceiveDir(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				r, err := d.Reserve(1<<10, Policy{ReceiveQuotaMiB: 1024})
				if err != nil {
					t.Errorf("Reserve: %v", err)
					return
				}
				p, err := d.CreatePart(r)
				if err != nil {
					t.Errorf("CreatePart: %v", err)
					return
				}
				if err := p.Abort(); err != nil {
					t.Errorf("Abort: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if _, _, reserved := accountsOf(d.key); reserved != 0 {
		var parts, holds []uint64
		if a := dirAccountRef(d.key, false); a != nil {
			a.mu.Lock()
			for _, list := range a.parts {
				for _, p := range list {
					parts = append(parts, p.size)
				}
			}
			for _, h := range a.holds {
				holds = append(holds, h)
			}
			a.mu.Unlock()
			dirAccountUnref(d.key)
		}
		t.Fatalf("reserved = %d after every part was aborted (parts %v, holds %v)", reserved, parts, holds)
	}
}

// TestHardLinksUnsupported checks which link errors mean the volume has no
// hard links.
func TestHardLinksUnsupported(t *testing.T) {
	for _, err := range []error{syscall.EPERM, syscall.EMLINK, syscall.EOPNOTSUPP, syscall.ENOTSUP} {
		if !hardLinksUnsupported(err) {
			t.Errorf("hardLinksUnsupported(%v) = false, want true", err)
		}
	}
	for _, err := range []error{syscall.ENOENT, syscall.EEXIST} {
		if hardLinksUnsupported(err) {
			t.Errorf("hardLinksUnsupported(%v) = true, want false", err)
		}
	}
}

// TestRenameNoReplace checks the rename fallback never replaces a name.
func TestRenameNoReplace(t *testing.T) {
	d := testReceiveDir(t)
	dirFD := d.dirFD()
	from := ".peers-part-" + strings.Repeat("a", nameLen)
	to := "renamed"
	if err := os.WriteFile(filepath.Join(d.Path(), from), []byte("x"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := renameNoReplace(dirFD, from, to); err != nil {
		t.Fatalf("renameNoReplace: %v", err)
	}
	if _, err := os.Stat(filepath.Join(d.Path(), to)); err != nil {
		t.Fatalf("renamed file is missing: %v", err)
	}
	other := ".peers-part-" + strings.Repeat("b", nameLen)
	if err := os.WriteFile(filepath.Join(d.Path(), other), []byte("x"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := renameNoReplace(dirFD, other, to); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("renameNoReplace onto an existing name = %v, want EEXIST", err)
	}
}
