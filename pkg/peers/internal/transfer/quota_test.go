package transfer

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/unix"
)

// mustWriteFile writes a file of size bytes with incompressible content.
func mustWriteFile(t *testing.T, path string, size int) {
	t.Helper()
	content := make([]byte, size)
	state := uint32(12345)
	for i := range content {
		state = state*1664525 + 1013904223
		content[i] = byte(state >> 24)
	}
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// TestReserveQuota checks a size over the quota and the same size after a
// file leaves the directory.
func TestReserveQuota(t *testing.T) {
	d := testReceiveDir(t)
	mustWriteFile(t, filepath.Join(d.Path(), "data"), 8<<20)
	policy := Policy{ReceiveQuotaMiB: 10}
	if _, err := d.Reserve(3<<20, policy); !errors.Is(err, ErrQuota) {
		t.Fatalf("Reserve = %v, want ErrQuota", err)
	}
	r, err := d.Reserve(2<<20, policy)
	if err != nil {
		t.Fatalf("Reserve = %v, want room for 2 MiB", err)
	}
	r.Release()
	if err := os.Remove(filepath.Join(d.Path(), "data")); err != nil {
		t.Fatalf("remove: %v", err)
	}
	r, err = d.Reserve(3<<20, policy)
	if err != nil {
		t.Fatalf("Reserve after removing a file = %v, want room", err)
	}
	r.Release()
}

// TestReservePartCountsAtLength checks that a part file counts at its length
// from creation.
func TestReservePartCountsAtLength(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 3<<20)
	defer func() { _ = p.Abort() }()
	policy := Policy{ReceiveQuotaMiB: 10}
	if _, err := d.Reserve(8<<20, policy); !errors.Is(err, ErrQuota) {
		t.Fatalf("Reserve = %v, want ErrQuota", err)
	}
	r, err := d.Reserve(7<<20, policy)
	if err != nil {
		t.Fatalf("Reserve = %v, want room for 7 MiB", err)
	}
	r.Release()
}

// TestQuotaTotals checks one scan's count: a file that is not a part counts at
// its allocated size, an inode any of whose names is a part counts at its
// length whether its allocation is larger or smaller, and a hard-linked part
// inode counts once whatever order its names come in.
func TestQuotaTotals(t *testing.T) {
	entry := func(name string, id fileID, size, allocated uint64) quotaEntry {
		return quotaEntry{name: name, id: id, size: size, allocated: allocated}
	}
	id := fileID{dev: 1, ino: 2}
	cases := []struct {
		name     string
		entries  []quotaEntry
		wantUsed uint64
		wantTail uint64
	}{
		{
			name:     "non-part counts allocated, not length",
			entries:  []quotaEntry{entry("data", id, 5<<20, 7<<20)},
			wantUsed: 7 << 20,
			wantTail: 0,
		},
		{
			name:     "sparse non-part counts allocated, not length",
			entries:  []quotaEntry{entry("data", id, 5<<20, 0)},
			wantUsed: 0,
			wantTail: 0,
		},
		{
			name:     "part counts length when allocated is larger",
			entries:  []quotaEntry{entry(partPrefix+"a", id, 1<<20, 2<<20)},
			wantUsed: 1 << 20,
			wantTail: 0,
		},
		{
			name:     "part counts length and its tail when allocated is smaller",
			entries:  []quotaEntry{entry(partPrefix+"a", id, 3<<20, 0)},
			wantUsed: 3 << 20,
			wantTail: 3 << 20,
		},
		{
			name: "hard-linked part once, part name first",
			entries: []quotaEntry{
				entry(partPrefix+"a", id, 5<<20, 10<<20),
				entry("peers-published", id, 5<<20, 10<<20),
			},
			wantUsed: 5 << 20,
			wantTail: 0,
		},
		{
			name: "hard-linked part once, published name first",
			entries: []quotaEntry{
				entry("peers-published", id, 5<<20, 10<<20),
				entry(partPrefix+"a", id, 5<<20, 10<<20),
			},
			wantUsed: 5 << 20,
			wantTail: 0,
		},
		{
			name: "hard-linked part once with a tail, part name first",
			entries: []quotaEntry{
				entry(partPrefix+"a", id, 5<<20, 0),
				entry("peers-published", id, 5<<20, 0),
			},
			wantUsed: 5 << 20,
			wantTail: 5 << 20,
		},
		{
			name: "hard-linked part once with a tail, published name first",
			entries: []quotaEntry{
				entry("peers-published", id, 5<<20, 0),
				entry(partPrefix+"a", id, 5<<20, 0),
			},
			wantUsed: 5 << 20,
			wantTail: 5 << 20,
		},
		{
			name: "two inodes sum",
			entries: []quotaEntry{
				entry("data", fileID{dev: 1, ino: 2}, 4<<20, 4<<20),
				entry(partPrefix+"a", fileID{dev: 1, ino: 3}, 2<<20, 0),
			},
			wantUsed: 6 << 20,
			wantTail: 2 << 20,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			used, tail := quotaTotals(c.entries)
			if used != c.wantUsed || tail != c.wantTail {
				t.Fatalf("quotaTotals = (%d, %d), want (%d, %d)", used, tail, c.wantUsed, c.wantTail)
			}
		})
	}
}

// TestReserveSecondFails checks that two checks cannot both pass before
// either reserves.
func TestReserveSecondFails(t *testing.T) {
	d := testReceiveDir(t)
	mustWriteFile(t, filepath.Join(d.Path(), "data"), 5<<20)
	policy := Policy{ReceiveQuotaMiB: 10}
	first, err := d.Reserve(3<<20, policy)
	if err != nil {
		t.Fatalf("first Reserve: %v", err)
	}
	defer first.Release()
	if _, err := d.Reserve(3<<20, policy); !errors.Is(err, ErrQuota) {
		t.Fatalf("second Reserve = %v, want ErrQuota", err)
	}
}

// TestReserveConcurrent checks that concurrent reservations never together
// exceed the room one check allows.
func TestReserveConcurrent(t *testing.T) {
	d := testReceiveDir(t)
	mustWriteFile(t, filepath.Join(d.Path(), "data"), 5<<20)
	var ok atomic.Int32
	var wg sync.WaitGroup
	held := make(chan *Reservation, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := d.Reserve(1<<20, Policy{ReceiveQuotaMiB: 10})
			if err != nil {
				if !errors.Is(err, ErrQuota) {
					t.Errorf("Reserve: %v", err)
				}
				return
			}
			ok.Add(1)
			held <- r
		}()
	}
	wg.Wait()
	close(held)
	for r := range held {
		r.Release()
	}
	if got := ok.Load(); got != 5 {
		t.Fatalf("%d reservations of 1 MiB succeeded over 5 MiB of room, want 5", got)
	}
}

// TestReserveErrorText checks the refusal text and the room each limit
// leaves.
func TestReserveErrorText(t *testing.T) {
	err := error(&RoomError{Quota: true, Needed: 3145728, Available: 2097152, Limit: "files.receive_quota_mib"})
	want := "not enough room: 3145728 bytes needed, 2097152 available under files.receive_quota_mib"
	if err.Error() != want {
		t.Fatalf("text = %q, want %q", err.Error(), want)
	}
	if !errors.Is(err, ErrQuota) || errors.Is(err, ErrNoSpace) {
		t.Fatal("a quota RoomError does not match ErrQuota alone")
	}
	free := error(&RoomError{Quota: false, Needed: 10, Available: 0, Limit: "files.min_free_mib"})
	if !errors.Is(free, ErrNoSpace) || errors.Is(free, ErrQuota) {
		t.Fatal("a free-space RoomError does not match ErrNoSpace alone")
	}
}

// TestReserveRoomUnderLimits checks the reported room of a quota refusal with
// another reservation held.
func TestReserveRoomUnderLimits(t *testing.T) {
	d := testReceiveDir(t)
	mustWriteFile(t, filepath.Join(d.Path(), "data"), 5<<20)
	policy := Policy{ReceiveQuotaMiB: 10}
	first, err := d.Reserve(3<<20, policy)
	if err != nil {
		t.Fatalf("first Reserve: %v", err)
	}
	defer first.Release()
	_, err = d.Reserve(8<<20, policy)
	var re *RoomError
	if !errors.As(err, &re) || !re.Quota {
		t.Fatalf("Reserve = %v, want a quota RoomError", err)
	}
	if re.Needed != 8<<20 || re.Available != 2<<20 {
		t.Fatalf("Needed, Available = %d, %d; want %d, %d", re.Needed, re.Available, 8<<20, 2<<20)
	}
}

// TestReserveNoFileSizeLimit checks that no size is refused while room
// suffices.
func TestReserveNoFileSizeLimit(t *testing.T) {
	d := testReceiveDir(t)
	available, err := dirAvailableBytes(d.dirOrParent())
	if err != nil {
		t.Fatalf("dirAvailableBytes: %v", err)
	}
	const size = 12 << 30
	if available < size {
		t.Skipf("the volume has %d bytes free, less than the %d the case needs", available, size)
	}
	r, err := d.Reserve(size, Policy{ReceiveQuotaMiB: 20000})
	if err != nil {
		t.Fatalf("Reserve = %v, want no refusal for a size that fits", err)
	}
	r.Release()
}

// TestReserveAbsentDirectory checks a reservation against a directory that
// does not exist yet.
func TestReserveAbsentDirectory(t *testing.T) {
	work := t.TempDir()
	d, err := OpenReceiveDir(Policy{}, work, false, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = d.Close() }()
	r, err := d.Reserve(1<<20, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve = %v, want room", err)
	}
	r.Release()
}

// TestReserveIgnoresSymlinks checks that a symbolic link does not count
// against the quota.
func TestReserveIgnoresSymlinks(t *testing.T) {
	d := testReceiveDir(t)
	target := filepath.Join(t.TempDir(), "big")
	mustWriteFile(t, target, 8<<20)
	if err := os.Symlink(target, filepath.Join(d.Path(), "link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	r, err := d.Reserve(8<<20, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve = %v, a symbolic link must not count against the quota", err)
	}
	r.Release()
}

// TestReserveSparsePart checks that an unlocked-for part file of another
// process counts at its length.
func TestReserveSparsePart(t *testing.T) {
	d := testReceiveDir(t)
	name := partPrefix + strings.Repeat("c", nameLen)
	path := filepath.Join(d.Path(), name)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create sparse part file: %v", err)
	}
	if err := f.Truncate(3 << 20); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		t.Fatalf("flock: %v", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := d.Reserve(8<<20, Policy{ReceiveQuotaMiB: 10}); !errors.Is(err, ErrQuota) {
		t.Fatalf("Reserve = %v, want ErrQuota from the sparse part file's length", err)
	}
}

// TestReserveSaturatedMinFree checks that a huge free-space reserve saturates
// instead of wrapping.
func TestReserveSaturatedMinFree(t *testing.T) {
	d := testReceiveDir(t)
	if _, err := d.Reserve(1, Policy{ReceiveQuotaMiB: 10, MinFreeMiB: 1 << 44}); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("Reserve = %v, want ErrNoSpace", err)
	}
}

// TestReserveClosedDirectory checks a reservation against a closed
// directory.
func TestReserveClosedDirectory(t *testing.T) {
	d, err := OpenReceiveDir(Policy{}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, err = d.Reserve(1, Policy{ReceiveQuotaMiB: 10})
	var de *DirError
	if !errors.As(err, &de) {
		t.Fatalf("Reserve = %v, want a *DirError", err)
	}
	want := "the receiving directory " + quotePath(de.Dir) + " cannot be used: " + de.Cause
	if de.Error() != want {
		t.Fatalf("text = %q, want %q", de.Error(), want)
	}
}

// TestReserveQuotaAlreadyExceeded checks the refusal when the directory's
// files already exceed the quota.
func TestReserveQuotaAlreadyExceeded(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 11<<20)
	defer func() { _ = p.Abort() }()
	_, err := d.Reserve(1, Policy{ReceiveQuotaMiB: 10})
	var re *RoomError
	if !errors.As(err, &re) || re.Available != 0 {
		t.Fatalf("Reserve = %v, want a quota refusal with no room", err)
	}
}

// TestReserveReleaseTwice checks that a second Release changes nothing.
func TestReserveReleaseTwice(t *testing.T) {
	d := testReceiveDir(t)
	r, err := d.Reserve(3<<20, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	r.Release()
	r.Release()
	if _, _, reserved := accountsOf(d.key); reserved != 0 {
		t.Fatalf("reserved = %d after two releases, want 0", reserved)
	}
}

// TestReserveSharedSpellings checks that two spellings of one directory share
// its account.
func TestReserveSharedSpellings(t *testing.T) {
	real := t.TempDir()
	link := filepath.Join(t.TempDir(), "work")
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	one, err := OpenReceiveDir(Policy{}, link, true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = one.Close() }()
	two, err := OpenReceiveDir(Policy{ReceiveDir: filepath.Join(real, ".peers-received")}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	defer func() { _ = two.Close() }()
	if one.key != two.key {
		t.Fatalf("keys differ: %+v and %+v", one.key, two.key)
	}
	r, err := one.Reserve(3<<20, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	defer r.Release()
	if _, err := two.Reserve(8<<20, Policy{ReceiveQuotaMiB: 10}); !errors.Is(err, ErrQuota) {
		t.Fatalf("Reserve through the second spelling = %v, want ErrQuota", err)
	}
}

// TestAccountsOfUnknownDirectory checks the empty snapshot of a directory
// this process never opened.
func TestAccountsOfUnknownDirectory(t *testing.T) {
	registered, accounts, reserved := accountsOf(dirKey{absent: "/nonexistent/receiving/directory"})
	if registered != nil || accounts != nil || reserved != 0 {
		t.Fatalf("accountsOf = %v, %v, %d; want empty", registered, accounts, reserved)
	}
}

// TestReserveContentDoesNotCountUnallocated checks the account after a write
// allocates part of a reservation.
func TestReserveContentDoesNotCountUnallocated(t *testing.T) {
	d := testReceiveDir(t)
	p := createTestPart(t, d, 100)
	defer func() { _ = p.Abort() }()
	if err := p.WriteAt(0, bytes.Repeat([]byte("x"), 100)); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	registered, accounts, reserved := accountsOf(d.key)
	if !registered[p.id] || reserved != 100 || accounts[0].allocated.Load() == 0 {
		t.Fatalf("after writing, allocated = %d, want a non-zero allocation", accounts[0].allocated.Load())
	}
}

// TestAccountDroppedOnClose checks that an open directory keeps its account
// after a release and that only Close drops it, so a directory reusing the
// device and inode starts from zero.
func TestAccountDroppedOnClose(t *testing.T) {
	d, err := OpenReceiveDir(Policy{}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	r, err := d.Reserve(3<<20, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	r.Release()
	key := d.key
	if a := dirAccountRef(key, false); a == nil {
		t.Fatal("the account was dropped while the directory is open")
	} else {
		dirAccountUnref(key)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if a := dirAccountRef(key, false); a != nil {
		dirAccountUnref(key)
		t.Fatalf("the account for %+v survived Close", key)
	}
	fresh := dirAccountRef(key, true)
	fresh.mu.Lock()
	reserved, parts, holds := fresh.reserved, len(fresh.parts), len(fresh.holds)
	fresh.mu.Unlock()
	dirAccountUnref(key)
	if reserved != 0 || parts != 0 || holds != 0 {
		t.Fatalf("a directory with the same device and inode starts with %d reserved, %d parts and %d holds", reserved, parts, holds)
	}
}

// TestAccountConcurrentUse checks reservations, releases and other openings of
// one directory under concurrent use.
func TestAccountConcurrentUse(t *testing.T) {
	d := testReceiveDir(t)
	key := d.key
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				r, err := d.Reserve(1<<20, Policy{ReceiveQuotaMiB: 1024})
				if err != nil {
					t.Errorf("Reserve: %v", err)
					return
				}
				r.Release()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			other, err := OpenReceiveDir(Policy{ReceiveDir: d.Path()}, t.TempDir(), true, nil)
			if err != nil {
				t.Errorf("OpenReceiveDir: %v", err)
				return
			}
			if err := other.Close(); err != nil {
				t.Errorf("Close: %v", err)
				return
			}
		}
	}()
	wg.Wait()
	if a := dirAccountRef(key, false); a == nil {
		t.Fatal("the account was dropped while the directory is open")
	} else {
		dirAccountUnref(key)
	}
	if _, _, reserved := accountsOf(key); reserved != 0 {
		var sizes []uint64
		if a := dirAccountRef(key, false); a != nil {
			a.mu.Lock()
			for _, list := range a.parts {
				for _, p := range list {
					sizes = append(sizes, p.size)
				}
			}
			for _, held := range a.holds {
				sizes = append(sizes, held)
			}
			a.mu.Unlock()
			dirAccountUnref(key)
		}
		t.Fatalf("reserved = %d after every release (%v), key %+v", reserved, sizes, key)
	}
}

// TestReceiveDirCloseKeepsOtherReference checks that closing one ReceiveDir
// twice leaves another opening's account and reservation in place.
func TestReceiveDirCloseKeepsOtherReference(t *testing.T) {
	one, err := OpenReceiveDir(Policy{}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	key := one.key
	two, err := OpenReceiveDir(Policy{ReceiveDir: one.Path()}, t.TempDir(), true, nil)
	if err != nil {
		t.Fatalf("OpenReceiveDir: %v", err)
	}
	if err := one.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := one.Close(); err == nil {
		t.Fatal("a second Close returned no error")
	}
	r, err := two.Reserve(3<<20, Policy{ReceiveQuotaMiB: 10})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	r.Release()
	if a := dirAccountRef(key, false); a == nil {
		t.Fatal("the account was dropped while the second directory is open")
	} else {
		dirAccountUnref(key)
	}
	if err := two.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if a := dirAccountRef(key, false); a != nil {
		dirAccountUnref(key)
		t.Fatal("the account survived both closes")
	}
}
