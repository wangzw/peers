package transfer

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	// partPrefix begins the name of a part file.
	partPrefix = ".peers-part-"
	// publishedPrefix begins the name of a published file.
	publishedPrefix = "peers-"
	// nameLen is the number of random characters in a part or published name.
	nameLen = 26
	// nameAlphabet holds the characters a random name uses.
	nameAlphabet = "abcdefghijklmnopqrstuvwxyz234567"
	// partAttempts is the most names one creation or publication tries.
	partAttempts = 8
)

// ErrSizeMismatch reports content that does not match the offered size.
var ErrSizeMismatch = errors.New("transfer: size mismatch")

// ErrChecksumMismatch reports content that does not match the offered SHA-256.
var ErrChecksumMismatch = errors.New("transfer: checksum mismatch")

// drawName returns a random name for a part or published file. Tests replace
// it to force a collision; production code never replaces it.
var drawName = randomName

// linkPart links from to to in the directory dirFD without following a
// symbolic link. Tests replace it to present a volume without hard links;
// production code never replaces it.
var linkPart = func(dirFD int, from, to string) error {
	return unix.Linkat(dirFD, from, dirFD, to, 0)
}

// unlinkPart removes a name in the directory dirFD. Tests replace it to fail
// the removal after publication; production code never replaces it.
var unlinkPart = func(dirFD int, name string) error {
	return unix.Unlinkat(dirFD, name, 0)
}

// beforePartLock runs after a new part file is created, before its lock is
// taken. Tests set it to hold the lock first; production code leaves it nil.
var beforePartLock func(dirFD int, name string)

// afterPartLock runs after a new part file's lock, with the name it was
// created under. Tests set it to remove the name; production code leaves it
// nil.
var afterPartLock func(dirFD int, name string)

// beforePartFinish runs at the start of a publication. Tests set it to hold the
// publication; production code leaves it nil.
var beforePartFinish func()

// writePart writes b at off in the part file. Tests replace it to present a
// full volume; production code never replaces it.
var writePart = func(f *os.File, b []byte, off int64) (int, error) {
	return f.WriteAt(b, off)
}

// allocatePart allocates length bytes at off in the part file. Tests replace
// it to present a volume that cannot preallocate; production code never
// replaces it.
var allocatePart = allocateBlocks

// Part is a locked part file that receives one transfer's content.
type Part struct {
	dir       *ReceiveDir
	file      *os.File
	name      string
	id        fileID
	size      uint64
	written   int64
	allocated uint64
	sum       hash.Hash
	acct      *partAccount
	closed    bool
}

// CreatePart creates, locks and truncates a part file of the reservation's
// size in the receiving directory and registers it as this process's own.
func (d *ReceiveDir) CreatePart(r *Reservation) (*Part, error) {
	if d.dir == nil {
		return nil, errors.New("transfer: the receiving directory does not exist")
	}
	if r == nil || r.dir != d || r.account == nil {
		return nil, errors.New("transfer: the reservation does not belong to this receiving directory")
	}
	dirFD := d.dirFD()
	var lastErr error
	for attempt := 0; attempt < partAttempts; attempt++ {
		name, err := drawName()
		if err != nil {
			return nil, err
		}
		name = partPrefix + name
		fd, err := unix.Openat(dirFD, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
		if errors.Is(err, unix.EEXIST) {
			lastErr = err
			continue
		}
		if err != nil {
			return nil, err
		}
		f := os.NewFile(uintptr(fd), name)
		if err := unix.Fchmod(fd, 0o600); err != nil {
			_ = f.Close()
			_ = unix.Unlinkat(dirFD, name, 0)
			return nil, err
		}
		if beforePartLock != nil {
			beforePartLock(dirFD, name)
		}
		if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
			_ = f.Close()
			_ = unix.Unlinkat(dirFD, name, 0)
			if errors.Is(err, unix.EWOULDBLOCK) {
				lastErr = err
				continue
			}
			return nil, err
		}
		afterLock := afterPartLock
		if afterLock != nil {
			afterLock(dirFD, name)
		}
		matched, merr := partNameMatches(dirFD, name, fd)
		if !matched {
			_ = f.Close()
			if merr == nil {
				// The name now points at another file, so unlinking it would
				// remove a file that is not ours.
				merr = unix.EEXIST
			}
			lastErr = merr
			continue
		}
		if err := f.Truncate(int64(r.size)); err != nil {
			_ = f.Close()
			_ = unix.Unlinkat(dirFD, name, 0)
			return nil, err
		}
		st, err := statRecvFd(fd)
		if err != nil {
			_ = f.Close()
			_ = unix.Unlinkat(dirFD, name, 0)
			return nil, err
		}
		id := fileID{dev: st.dev, ino: st.ino}
		acct, err := r.consume(id)
		if err != nil {
			_ = f.Close()
			_ = unix.Unlinkat(dirFD, name, 0)
			return nil, err
		}
		return &Part{dir: d, file: f, name: name, id: id, size: r.size, sum: sha256.New(), acct: acct}, nil
	}
	return nil, lastErr
}

// partNameMatches reports whether name still names the file of descriptor fd.
func partNameMatches(dirFD int, name string, fd int) (bool, error) {
	opened, err := statRecvFd(fd)
	if err != nil {
		return false, err
	}
	named, err := statRecvAt(dirFD, name)
	if err != nil {
		return false, err
	}
	return opened.dev == named.dev && opened.ino == named.ino, nil
}

// randomName returns nameLen random characters of nameAlphabet.
func randomName() (string, error) {
	var raw [nameLen]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	b := make([]byte, nameLen)
	for i, c := range raw {
		b[i] = nameAlphabet[c&0x1f]
	}
	return string(b), nil
}

// WriteAt writes b at offset off, which must be the verified offset. Content
// that would end past the part file's size fails with ErrSizeMismatch before
// anything is written; an allocation or write the volume cannot satisfy fails
// with ErrNoSpace.
func (p *Part) WriteAt(off int64, b []byte) error {
	if p.closed {
		return errors.New("transfer: the part file is closed")
	}
	if off < 0 || off > int64(p.size) || int64(len(b)) > int64(p.size)-off {
		return ErrSizeMismatch
	}
	if off != p.written {
		return fmt.Errorf("transfer: write at %d, expected %d", off, p.written)
	}
	end := off + int64(len(b))
	if limit, ok := testNoSpaceAfter(); ok && uint64(p.written)+uint64(len(b)) > limit {
		return ErrNoSpace
	}
	if end > int64(p.allocated) {
		if err := p.allocate(end); err != nil {
			return err
		}
	}
	if _, err := writePart(p.file, b, off); err != nil {
		if errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT) {
			return ErrNoSpace
		}
		return err
	}
	_, _ = p.sum.Write(b)
	p.written = end
	return nil
}

// allocate grows the part file's allocation to cover end bytes, one segment at
// a time and never beyond its size.
func (p *Part) allocate(end int64) error {
	next := (uint64(end) + SegmentBytes - 1) / SegmentBytes * SegmentBytes
	if next > p.size {
		next = p.size
	}
	if next <= p.allocated {
		return nil
	}
	if err := allocatePart(p.file, int64(p.allocated), int64(next-p.allocated)); err != nil {
		return err
	}
	p.allocated = next
	p.acct.allocated.Store(next)
	return nil
}

// Verified returns the number of bytes written to the part file.
func (p *Part) Verified() int64 { return p.written }

// Finish runs the end check, syncs the part file and publishes it under a new
// random name of mode 0600. It returns the published path.
func (p *Part) Finish(sha256hex string) (string, error) {
	if hook := beforePartFinish; hook != nil {
		hook()
	}
	if p.closed {
		return "", errors.New("transfer: the part file is closed")
	}
	if p.written != int64(p.size) {
		return "", ErrSizeMismatch
	}
	if got := hex.EncodeToString(p.sum.Sum(nil)); got != sha256hex {
		return "", ErrChecksumMismatch
	}
	if err := p.file.Sync(); err != nil {
		return "", fmt.Errorf("transfer: cannot sync the part file: %w", err)
	}
	path, err := p.publish()
	if err != nil {
		return "", err
	}
	p.closed = true
	_ = p.file.Close()
	p.dir.releasePart(p.id, p.acct, p.size)
	return path, nil
}

// publish links the part file to an unused random name and removes the part
// name. It never replaces or follows anything at the published name. A part
// name that cannot be removed after the link is left to the cleanup.
func (p *Part) publish() (string, error) {
	dirFD := p.dir.dirFD()
	hook, plant := testLinkAtPublish()
	for attempt := 0; attempt < partAttempts; attempt++ {
		name, err := drawName()
		if err != nil {
			return "", err
		}
		name = publishedPrefix + name
		if attempt == 0 && plant {
			if err := os.Symlink(hook, joinName(p.dir.path, name)); err != nil {
				return "", err
			}
		}
		err = linkPart(dirFD, p.name, name)
		if err == nil {
			_ = unlinkPart(dirFD, p.name)
			return joinName(p.dir.path, name), nil
		}
		if errors.Is(err, unix.EEXIST) {
			continue
		}
		if !hardLinksUnsupported(err) {
			return "", err
		}
		rerr := renameNoReplace(dirFD, p.name, name)
		if rerr == nil {
			return joinName(p.dir.path, name), nil
		}
		if errors.Is(rerr, unix.EEXIST) {
			continue
		}
		return "", rerr
	}
	return "", errors.New("transfer: cannot draw an unused published name")
}

// hardLinksUnsupported reports whether an error from linkat means the volume
// has no hard links, so publication must rename instead.
func hardLinksUnsupported(err error) bool {
	return errors.Is(err, unix.EPERM) || errors.Is(err, unix.EMLINK) ||
		errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOTSUP)
}

// Abort deletes the part file and releases its registration.
func (p *Part) Abort() error {
	if p.closed {
		return nil
	}
	p.closed = true
	var first error
	if err := unix.Unlinkat(p.dir.dirFD(), p.name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		first = err
	}
	if err := p.file.Close(); err != nil && first == nil {
		first = err
	}
	p.dir.releasePart(p.id, p.acct, p.size)
	return first
}

// joinName appends name to dir with one separator, without resolving anything.
func joinName(dir, name string) string {
	return strings.TrimRight(dir, "/") + "/" + name
}
