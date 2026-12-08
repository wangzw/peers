package broker

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// persistDirEuid returns this process's effective uid. A test replaces it to
// exercise the other-owner refusal without root.
var persistDirEuid = os.Geteuid

// An embedded Broker's persistence directory failures, matched with errors.Is.
var (
	// ErrPersistDirUnusable matches a persistence directory the embedded
	// Broker refuses: a symbolic link, not a directory, owned by another
	// account, granting permission to group or others, or a Broker's data
	// directory.
	ErrPersistDirUnusable = errors.New("the persistence directory cannot be used")
	// ErrPersistDirInUse matches a persistence directory another MCP server
	// process has locked.
	ErrPersistDirInUse = errors.New("the persistence directory is in use")
)

// persistDirError carries a refusal message and matches its sentinel through
// errors.Is. Error returns the message, not the sentinel's own words.
type persistDirError struct {
	sentinel error
	message  string
}

func (e *persistDirError) Error() string { return e.message }
func (e *persistDirError) Unwrap() error { return e.sentinel }

func persistDirUnusablef(format string, args ...any) error {
	return &persistDirError{sentinel: ErrPersistDirUnusable, message: fmt.Sprintf(format, args...)}
}

// persistDirLock is an embedded Broker's exclusive lock on P/lock. The kernel
// releases it when the descriptor closes; the file is never removed.
type persistDirLock struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	released bool
}

// Release closes the lock's descriptor, which releases the flock, and writes
// nothing. It is safe to call more than once.
func (l *persistDirLock) Release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return
	}
	l.released = true
	if l.file != nil {
		_ = l.file.Close()
		l.file = nil
	}
}

// openPersistDir checks the persistence directory p and locks it, returning the
// held lock. It creates p with mode 0700 when it is missing. systemDir and
// userDir are the system and user Broker data directories; an empty one is not
// compared, and one that does not exist matches nothing. A failure matches
// ErrPersistDirUnusable or ErrPersistDirInUse with errors.Is.
func openPersistDir(p, systemDir, userDir string) (*persistDirLock, error) {
	fi, err := os.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		if mkErr := os.Mkdir(p, 0o700); mkErr != nil && !errors.Is(mkErr, fs.ErrExist) {
			return nil, persistDirUnusablef("the persistence directory %s cannot be created: %v", p, mkErr)
		}
		fi, err = os.Lstat(p)
	}
	if err != nil {
		return nil, persistDirUnusablef("the persistence directory %s cannot be used: %v", p, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, persistDirUnusablef("the persistence directory %s is a symbolic link", p)
	}
	if !fi.IsDir() {
		return nil, persistDirUnusablef("the persistence directory %s is not a directory", p)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, persistDirUnusablef("the persistence directory %s has no file identity", p)
	}
	if owner, euid := int(st.Uid), persistDirEuid(); owner != euid {
		return nil, persistDirUnusablef("the persistence directory %s is owned by uid %d, not by this session's uid %d", p, owner, euid)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, persistDirUnusablef("the persistence directory %s has mode %#o; it must grant no permission to group or others", p, fi.Mode().Perm())
	}
	if err := refuseBrokerDataDir(p, systemDir, "system"); err != nil {
		return nil, err
	}
	if err := refuseBrokerDataDir(p, userDir, "user"); err != nil {
		return nil, err
	}
	return lockPersistDir(p)
}

// refuseBrokerDataDir refuses p when it is dataDir by file identity, after both
// paths resolve their symbolic links.
func refuseBrokerDataDir(p, dataDir, form string) error {
	if dataDir == "" {
		return nil
	}
	same, err := sameDirectory(p, dataDir)
	if err != nil {
		return persistDirUnusablef("the persistence directory %s cannot be compared with the %s Broker's data directory %s: %v", p, form, dataDir, err)
	}
	if same {
		return persistDirUnusablef("the persistence directory %s is the %s Broker's data directory %s", p, form, dataDir)
	}
	return nil
}

// sameDirectory reports whether a and b name the same directory. It compares the
// resolved identities with os.SameFile, so another spelling, a symbolic link
// among the parents or a bind mount of the directory is the same, while a
// directory that does not exist is not.
func sameDirectory(a, b string) (bool, error) {
	afi, err := os.Stat(filepath.Clean(a))
	if err != nil {
		return false, err
	}
	bfi, err := os.Stat(filepath.Clean(b))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return os.SameFile(afi, bfi), nil
}

// lockPersistDir takes the non-blocking exclusive flock on P/lock and writes the
// holder's pid.
func lockPersistDir(p string) (*persistDirLock, error) {
	lockPath := filepath.Join(p, "lock")
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, persistDirUnusablef("the persistence directory %s cannot open or lock %s: %v", p, lockPath, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) {
			pid, ok := readHolderPid(f)
			_ = f.Close()
			return nil, persistDirInUse(p, pid, ok)
		}
		_ = f.Close()
		return nil, persistDirUnusablef("the persistence directory %s cannot lock %s: %v", p, lockPath, err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, persistDirUnusablef("the persistence directory %s cannot write %s: %v", p, lockPath, err)
	}
	if err := f.Truncate(0); err != nil {
		_ = f.Close()
		return nil, persistDirUnusablef("the persistence directory %s cannot write %s: %v", p, lockPath, err)
	}
	if _, err := f.WriteString(strconv.Itoa(os.Getpid()) + "\n"); err != nil {
		_ = f.Close()
		return nil, persistDirUnusablef("the persistence directory %s cannot write %s: %v", p, lockPath, err)
	}
	return &persistDirLock{file: f, path: lockPath}, nil
}

// readHolderPid reads the pid the holder wrote to the locked file. ok is false
// when the file holds no readable pid.
func readHolderPid(f *os.File) (pid int, ok bool) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, false
	}
	data, err := io.ReadAll(io.LimitReader(f, 32))
	if err != nil {
		return 0, false
	}
	pid, err = strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pid <= 0 {
		return 0, false
	}
	return pid, true
}

// persistDirInUse builds the in-use error with the pid text when the holder's
// pid is known, and the pidless text otherwise.
func persistDirInUse(p string, pid int, ok bool) error {
	if ok {
		return &persistDirError{
			sentinel: ErrPersistDirInUse,
			message:  fmt.Sprintf("the persistence directory %s is in use by the embedded Broker of MCP server process %d; start this session with another persistence directory or none", p, pid),
		}
	}
	return &persistDirError{
		sentinel: ErrPersistDirInUse,
		message:  fmt.Sprintf("the persistence directory %s is in use by another MCP server process; start this session with another persistence directory or none", p),
	}
}
