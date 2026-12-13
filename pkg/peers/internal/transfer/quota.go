package transfer

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

// ErrQuota reports a size that would exceed files.receive_quota_mib.
var ErrQuota = errors.New("transfer: receiving directory quota exceeded")

// ErrNoSpace reports a size that would leave less free space than
// files.min_free_mib requires.
var ErrNoSpace = errors.New("transfer: not enough free space")

// RoomError reports a size that does not fit the receiving directory. It
// matches ErrQuota or ErrNoSpace through errors.Is.
type RoomError struct {
	// Quota is true for the quota, false for the free-space reserve.
	Quota bool
	// Needed is the file's size.
	Needed uint64
	// Available is the room the named limit leaves, never below zero.
	Available uint64
	// Limit names the configuration key the limit comes from.
	Limit string
}

// Error returns the engine's text for the refusal.
func (e *RoomError) Error() string {
	return fmt.Sprintf("not enough room: %d bytes needed, %d available under %s", e.Needed, e.Available, e.Limit)
}

// Unwrap returns ErrQuota or ErrNoSpace.
func (e *RoomError) Unwrap() error {
	if e.Quota {
		return ErrQuota
	}
	return ErrNoSpace
}

// Reservation is a size that passed the quota and free-space check and is
// counted in the receiving directory until CreatePart consumes it or Release
// returns it.
type Reservation struct {
	dir      *ReceiveDir
	account  *dirAccount
	size     uint64
	consumed bool
}

// Release returns an unused reservation. It does nothing after CreatePart
// consumed it or after an earlier Release.
func (r *Reservation) Release() {
	if r == nil || r.account == nil {
		return
	}
	a := r.account
	a.mu.Lock()
	if r.consumed {
		a.mu.Unlock()
		return
	}
	r.consumed = true
	delete(a.holds, r)
	if a.reserved >= r.size {
		a.reserved -= r.size
	}
	a.mu.Unlock()
	pruneAccount(r.dir.key)
}

// fileID identifies a file on a volume.
type fileID struct {
	dev, ino uint64
}

// partAccount is one part file this process created in a receiving directory.
type partAccount struct {
	size      uint64
	allocated atomic.Uint64
}

// dirKey names one receiving directory by its device and inode, so two
// spellings of the same directory share an account. absent carries the
// directory's joined path while it does not exist yet.
type dirKey struct {
	dev, ino uint64
	absent   string
}

// keepAccounts holds the reservations and part files of every receiving
// directory this process opened, so its agents share one account.
var keepAccounts struct {
	sync.Mutex
	dirs map[dirKey]*dirAccount
}

// dirAccount is what one receiving directory holds for this process. mu is
// held while a reservation or a registration is counted or changed, so a check
// and the reservation it allows are one step.
type dirAccount struct {
	mu       sync.Mutex
	users    int
	reserved uint64
	parts    map[fileID][]*partAccount
	holds    map[*Reservation]uint64
}

// dirAccountRef takes a reference to key's account, creating it when create is
// true. The lookup or creation and the count happen under one lock, so a
// concurrent release cannot leave the caller on an account no longer in the
// table.
func dirAccountRef(key dirKey, create bool) *dirAccount {
	keepAccounts.Lock()
	defer keepAccounts.Unlock()
	a := keepAccounts.dirs[key]
	if a == nil {
		if !create {
			return nil
		}
		if keepAccounts.dirs == nil {
			keepAccounts.dirs = make(map[dirKey]*dirAccount)
		}
		a = &dirAccount{parts: make(map[fileID][]*partAccount), holds: make(map[*Reservation]uint64)}
		keepAccounts.dirs[key] = a
	}
	a.mu.Lock()
	a.users++
	a.mu.Unlock()
	return a
}

// dirAccountUnref drops one reference and deletes the account when nothing
// uses it. A directory's device and inode can be reused later, so an empty
// account must not stay.
func dirAccountUnref(key dirKey) {
	keepAccounts.Lock()
	defer keepAccounts.Unlock()
	a := keepAccounts.dirs[key]
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.users > 0 {
		a.users--
	}
	if a.users == 0 && a.reserved == 0 && len(a.parts) == 0 && len(a.holds) == 0 {
		delete(keepAccounts.dirs, key)
	}
	a.mu.Unlock()
}

// pruneAccount deletes an account nothing uses.
func pruneAccount(key dirKey) {
	keepAccounts.Lock()
	defer keepAccounts.Unlock()
	a := keepAccounts.dirs[key]
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.users == 0 && a.reserved == 0 && len(a.parts) == 0 && len(a.holds) == 0 {
		delete(keepAccounts.dirs, key)
	}
}

// Reserve checks size against the receiving directory's quota and free space
// and reserves it in the same step. A failed check returns a *RoomError.
func (d *ReceiveDir) Reserve(size uint64, p Policy) (*Reservation, error) {
	a := dirAccountRef(d.key, true)
	a.mu.Lock()
	err := d.roomLocked(a, size, p)
	var r *Reservation
	if err == nil {
		r = &Reservation{dir: d, account: a, size: size}
		a.holds[r] = size
		a.reserved = satAdd(a.reserved, size)
	}
	a.mu.Unlock()
	dirAccountUnref(d.key)
	return r, err
}

// roomLocked reports whether size fits the account, whose lock the caller
// holds, and computes the room each limit leaves.
func (d *ReceiveDir) roomLocked(a *dirAccount, size uint64, p Policy) error {
	registered, accounts, _, held := snapshotLocked(a)
	var used uint64
	var pending uint64
	if d.dir != nil {
		if err := cleanupParts(d.dirFD(), registered); err != nil {
			return d.systemError(err)
		}
		names, err := readDirNames(d.dirFD())
		if err != nil {
			return d.systemError(err)
		}
		entries := make([]quotaEntry, 0, len(names))
		for _, name := range names {
			st, err := statRecvAt(d.dirFD(), name)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					continue
				}
				return d.systemError(err)
			}
			if !st.regular {
				continue
			}
			entries = append(entries, quotaEntry{
				name:      name,
				id:        fileID{dev: st.dev, ino: st.ino},
				size:      uint64(st.size),
				allocated: uint64(st.blocks) * 512,
			})
		}
		u, p := quotaTotals(entries)
		used = satAdd(used, u)
		pending = satAdd(pending, p)
	}
	// A part file in the scan above carries its own tail, whoever wrote it. A
	// reservation without a part file yet counts at its size and reserves free
	// space until the part exists.
	used = satAdd(used, held)
	pending = satAdd(pending, held)

	quota := mibToBytes(p.ReceiveQuotaMiB)
	var room uint64
	if quota > used {
		room = quota - used
	}
	if size > room {
		return &RoomError{Quota: true, Needed: size, Available: room, Limit: "files.receive_quota_mib"}
	}

	available, err := d.available(accounts)
	if err != nil {
		return d.systemError(err)
	}
	reserve := satAdd(mibToBytes(p.MinFreeMiB), pending)
	room = 0
	if available > reserve {
		room = available - reserve
	}
	if size > room {
		return &RoomError{Quota: false, Needed: size, Available: room, Limit: "files.min_free_mib"}
	}
	return nil
}

// quotaEntry is one name in the receiving directory and the two stat values
// the quota count reads for it.
type quotaEntry struct {
	name      string
	id        fileID
	size      uint64
	allocated uint64
}

// quotaTotals returns the bytes the quota counts and the unallocated tails of
// part files. It counts each device and inode once, whatever order the names
// are given in, at its allocated size except that an inode any of whose names
// is a part name counts at its length.
func quotaTotals(entries []quotaEntry) (used, pending uint64) {
	type inode struct {
		size      uint64
		allocated uint64
		part      bool
	}
	seen := make(map[fileID]*inode, len(entries))
	order := make([]*inode, 0, len(entries))
	for _, e := range entries {
		in := seen[e.id]
		if in == nil {
			in = &inode{size: e.size, allocated: e.allocated}
			seen[e.id] = in
			order = append(order, in)
		}
		if strings.HasPrefix(e.name, partPrefix) {
			in.part = true
		}
	}
	for _, in := range order {
		if !in.part {
			used = satAdd(used, in.allocated)
			continue
		}
		// A part file counts at its length, set at the accept, so the blocks
		// the volume reports for it change no quota verdict. Its unallocated
		// tail stays counted against the free space.
		used = satAdd(used, in.size)
		if in.size > in.allocated {
			pending = satAdd(pending, in.size-in.allocated)
		}
	}
	return used, pending
}

// systemError wraps a system error in the receiving directory's text.
func (d *ReceiveDir) systemError(err error) error {
	return &DirError{Dir: d.path, Cause: causeOf(err).Error()}
}

// snapshotLocked returns the registered part files, their accounts, the
// reserved bytes and the size of the unused reservations of an account whose
// lock the caller holds.
func snapshotLocked(a *dirAccount) (map[fileID]bool, []*partAccount, uint64, uint64) {
	registered := make(map[fileID]bool, len(a.parts))
	accounts := make([]*partAccount, 0, len(a.parts))
	for id, list := range a.parts {
		registered[id] = true
		accounts = append(accounts, list...)
	}
	var held uint64
	for _, size := range a.holds {
		held = satAdd(held, size)
	}
	return registered, accounts, a.reserved, held
}

// accountsOf returns a copy of the registered part files, their accounts, and
// the reserved bytes of one receiving directory.
func accountsOf(key dirKey) (map[fileID]bool, []*partAccount, uint64) {
	a := dirAccountRef(key, false)
	if a == nil {
		return nil, nil, 0
	}
	a.mu.Lock()
	registered, accounts, reserved, _ := snapshotLocked(a)
	a.mu.Unlock()
	dirAccountUnref(key)
	return registered, accounts, reserved
}

// consume turns the reservation into a part file's registration.
func (r *Reservation) consume(id fileID) (*partAccount, error) {
	a := r.account
	a.mu.Lock()
	defer a.mu.Unlock()
	if r.consumed {
		return nil, errors.New("transfer: the reservation was already used")
	}
	r.consumed = true
	delete(a.holds, r)
	acct := &partAccount{size: r.size}
	a.parts[id] = append(a.parts[id], acct)
	return acct, nil
}

// releasePart removes one part file's registration. An inode can name another
// live part when it is reused, so the account is removed by identity and the
// reserved bytes are always released.
func (d *ReceiveDir) releasePart(id fileID, acct *partAccount, size uint64) {
	a := dirAccountRef(d.key, false)
	if a == nil {
		return
	}
	a.mu.Lock()
	list := a.parts[id]
	for i, p := range list {
		if p == acct {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(a.parts, id)
	} else {
		a.parts[id] = list
	}
	if a.reserved >= size {
		a.reserved -= size
	}
	a.mu.Unlock()
	dirAccountUnref(d.key)
}

// available returns the space an unprivileged writer has on the receiving
// directory's volume, or what PEERS_TEST_FILE_AVAILABLE_BYTES states in a test
// build, less the part files this process holds allocated there.
func (d *ReceiveDir) available(accounts []*partAccount) (uint64, error) {
	if hook, ok := testAvailableBytes(); ok {
		var allocated uint64
		for _, a := range accounts {
			allocated = satAdd(allocated, a.allocated.Load())
		}
		if hook <= allocated {
			return 0, nil
		}
		return hook - allocated, nil
	}
	return dirAvailableBytes(d.dirOrParent())
}

// dirOrParent returns the directory's descriptor, or its parent's when the
// directory is absent.
func (d *ReceiveDir) dirOrParent() *os.File {
	if d.dir != nil {
		return d.dir
	}
	return d.parent
}

// readDirNames returns the names directly under the directory dirFD.
func readDirNames(dirFD int) ([]string, error) {
	fd, err := unix.Openat(dirFD, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), ".")
	defer func() { _ = f.Close() }()
	return f.Readdirnames(-1)
}

// satAdd returns a+b, saturated at the largest uint64.
func satAdd(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// mibToBytes returns mib mebibytes in bytes, saturated at the largest uint64.
func mibToBytes(mib uint64) uint64 {
	if mib > math.MaxUint64>>20 {
		return math.MaxUint64
	}
	return mib << 20
}
