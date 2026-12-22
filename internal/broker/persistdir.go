package broker

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/internal/config"
)

// persistDirEuid returns this process's effective uid. A test replaces it to
// exercise the other-owner refusal without root.
var persistDirEuid = os.Geteuid

// The holder kinds written to P/state/lock.
const (
	persistHolderSession = "mcp"
	persistHolderCommand = "dir"
)

// An embedded Broker's persistence directory failures, matched with errors.Is.
var (
	// ErrPersistDirUnusable matches a persistence directory the Broker
	// refuses: a symbolic link, not a directory, owned by another account, a
	// Broker's data directory, or one of its state files or directories that
	// cannot be used.
	ErrPersistDirUnusable = errors.New("the persistence directory cannot be used")
	// ErrPersistDirInUse matches a persistence directory whose lock another
	// process holds.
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

// persistDirLock is an embedded Broker's or a --dir command's exclusive flock
// on the persistence directory P. The lock is on P's descriptor, kept open
// until Release; the kernel releases it when the descriptor closes.
type persistDirLock struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	released bool
}

// Release closes P's descriptor, which releases the flock, and writes nothing.
// It is safe to call more than once.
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

// openPersistDir checks the persistence directory p for a session and locks
// it, creating p with mode 0700 when it is missing. systemDir and userDir are
// the system and user Broker data directories; an empty one is not compared,
// and one that does not exist matches nothing.
func openPersistDir(p, systemDir, userDir string) (*persistDirLock, error) {
	return openPersistDirAs(p, systemDir, userDir, persistHolderSession, true)
}

// openPersistDirAs runs embedded startup step 1 for persistence directory p
// with the default configuration logger. See openPersistDirAsLogged.
func openPersistDirAs(p, systemDir, userDir, holder string, allowCreate bool) (*persistDirLock, error) {
	return openPersistDirAsLogged(p, systemDir, userDir, holder, allowCreate, nil)
}

// openPersistDirAsLogged runs embedded startup step 1 for persistence
// directory p: it checks or creates p, takes the non-blocking exclusive flock
// on p itself, repairs p's mode only once the lock is held, creates or checks
// p/state, writes the holder record p/state/lock for holder, and tightens p's
// configuration and relay entries files. Repairs log mode_repaired to logger;
// a nil logger uses the configuration's logger or slog.Default(). allowCreate
// permits creating p when it is missing. A failure matches
// ErrPersistDirUnusable or ErrPersistDirInUse.
func openPersistDirAsLogged(p, systemDir, userDir, holder string, allowCreate bool, logger *slog.Logger) (*persistDirLock, error) {
	lock, err := lockPersistDirAs(p, systemDir, userDir, holder, allowCreate)
	if err != nil {
		return nil, err
	}
	if err := completePersistDirAs(lock, holder, logger); err != nil {
		lock.Release()
		return nil, err
	}
	return lock, nil
}

// lockPersistDirAs checks or creates p and takes the non-blocking exclusive
// flock on p itself without repairing p or changing any file in it otherwise.
// It returns the held lock; the caller completes step 1 with
// completePersistDirAs or releases the lock.
func lockPersistDirAs(p, systemDir, userDir, holder string, allowCreate bool) (*persistDirLock, error) {
	if !filepath.IsAbs(p) {
		return nil, persistDirUnusablef("the persistence directory %s must be an absolute path", p)
	}
	fi, err := os.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		if !allowCreate {
			return nil, persistDirUnusablef("the persistence directory %s does not exist", p)
		}
		if mkErr := os.Mkdir(p, 0o700); mkErr != nil && !errors.Is(mkErr, fs.ErrExist) {
			return nil, persistDirUnusablef("the persistence directory %s cannot be created: %v", p, mkErr)
		}
		if mkErr := os.Chmod(p, 0o700); mkErr != nil && !errors.Is(mkErr, fs.ErrNotExist) {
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
	if err := refuseBrokerDataDir(p, systemDir, "system"); err != nil {
		return nil, err
	}
	if err := refuseBrokerDataDir(p, userDir, "user"); err != nil {
		return nil, err
	}

	pf, err := config.OpenOwnedUnrepaired(p, true, os.O_RDONLY)
	if err != nil {
		return nil, persistDirUnusablef("the persistence directory %s cannot be opened: %v", p, err)
	}
	if err := unix.Flock(int(pf.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) {
			holderKind, pid, parsed := readPersistHolder(p)
			_ = pf.Close()
			return nil, persistDirInUse(p, holder, holderKind, pid, parsed)
		}
		_ = pf.Close()
		return nil, persistDirUnusablef("the persistence directory %s cannot be locked: %v", p, err)
	}
	return &persistDirLock{file: pf, path: p}, nil
}

// completePersistDirAs repairs p's mode, creates or checks p/state, writes the
// holder record and tightens p's configuration and relay entries files, under
// the held lock.
func completePersistDirAs(lock *persistDirLock, holder string, logger *slog.Logger) error {
	p := lock.path
	if err := config.RepairOwnedLogged(lock.file, p, logger); err != nil {
		return persistDirUnusablef("the persistence directory %s cannot be repaired: %v", p, err)
	}
	stateDir, err := ensurePersistStateDir(p, logger)
	if err != nil {
		return err
	}
	if err := writePersistHolder(p, stateDir, holder, logger); err != nil {
		return err
	}
	for _, name := range []string{"config.yaml", "relays.yaml"} {
		if err := tightenPersistDirFile(p, filepath.Join(p, name), logger); err != nil {
			return err
		}
	}
	return nil
}

// ensurePersistStateDir creates P/state with mode 0700 when it is missing and
// checks it through config.OpenOwned, so a symbolic link, a file or another
// account's directory fails with the state directory text.
func ensurePersistStateDir(p string, logger *slog.Logger) (string, error) {
	stateDir := filepath.Join(p, "state")
	_, statErr := os.Lstat(stateDir)
	switch {
	case statErr == nil:
		if reason, ok := persistStateDirRefusal(stateDir); ok {
			return "", persistDirStateDirRefusal(stateDir, reason)
		}
	case !errors.Is(statErr, fs.ErrNotExist):
		return "", persistDirStateDirRefusal(stateDir, statErr.Error())
	default:
		if err := os.Mkdir(stateDir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return "", persistDirUnusablef("the state directory %s cannot be created: %v", stateDir, err)
		}
		if err := os.Chmod(stateDir, 0o700); err != nil {
			return "", persistDirUnusablef("the state directory %s cannot be created: %v", stateDir, err)
		}
	}
	f, err := config.OpenOwnedLogged(stateDir, true, os.O_RDONLY, logger)
	if err != nil {
		if reason, ok := persistStateDirRefusal(stateDir); ok {
			return "", persistDirStateDirRefusal(stateDir, reason)
		}
		return "", persistDirStateDirRefusal(stateDir, ownedReason(err, stateDir))
	}
	if err := f.Close(); err != nil {
		return "", persistDirStateDirRefusal(stateDir, err.Error())
	}
	return stateDir, nil
}

func persistDirStateDirRefusal(stateDir, reason string) error {
	return persistDirUnusablef("the state directory %s is %s; move it aside or remove it, and the next start creates a new one",
		stateDir, reason)
}

// persistStateDirRefusal reports the reason P/state cannot be used, checked by
// lstat against the broker package's euid seam so a test can state another
// owner without root.
func persistStateDirRefusal(stateDir string) (string, bool) {
	info, err := os.Lstat(stateDir)
	if err != nil {
		return err.Error(), true
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "a symbolic link", true
	}
	if !info.IsDir() {
		return "not a directory", true
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		if euid := persistDirEuid(); int(st.Uid) != euid {
			return fmt.Sprintf("owned by uid %d, not %d", st.Uid, euid), true
		}
	}
	return "", false
}

// ownedReason extracts the reason from a config.ErrNotOwned error for path, or
// returns the error text for any other error.
func ownedReason(err error, path string) string {
	msg := err.Error()
	prefix := config.ErrNotOwned.Error() + ": " + path + ": "
	if rest, ok := strings.CutPrefix(msg, prefix); ok {
		if reason, ok := strings.CutSuffix(rest, "; move it aside or remove it"); ok {
			reason = strings.TrimPrefix(reason, "it is ")
			return reason
		}
	}
	return msg
}

// writePersistHolder writes the one-line holder record P/state/lock through
// config.OpenOwned, with mode 0600, truncated to make room for holder and this
// process's pid. The file is never removed.
func writePersistHolder(p, stateDir, holder string, logger *slog.Logger) error {
	lockPath := filepath.Join(stateDir, "lock")
	f, err := config.OpenOwnedLogged(lockPath, false, os.O_RDWR|os.O_CREATE|os.O_TRUNC, logger)
	if err != nil {
		return persistDirUnusablef("the persistence directory %s cannot write %s: %v", p, lockPath, err)
	}
	if _, err := fmt.Fprintf(f, "%s %d\n", holder, os.Getpid()); err != nil {
		_ = f.Close()
		return persistDirUnusablef("the persistence directory %s cannot write %s: %v", p, lockPath, err)
	}
	if err := f.Close(); err != nil {
		return persistDirUnusablef("the persistence directory %s cannot write %s: %v", p, lockPath, err)
	}
	return nil
}

// tightenPersistDirFile checks an existing P/config.yaml or P/relays.yaml
// through config.OpenOwned, repairing a loose mode and refusing a symbolic
// link, a wrong type or another account's file. A missing file is ignored.
func tightenPersistDirFile(p, path string, logger *slog.Logger) error {
	f, err := config.OpenOwnedLogged(path, false, os.O_RDONLY, logger)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return persistDirUnusablef("the persistence directory %s cannot use %s: %v", p, path, err)
	}
	if err := f.Close(); err != nil {
		return persistDirUnusablef("the persistence directory %s cannot use %s: %v", p, path, err)
	}
	return nil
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

// readPersistHolder reads P/state/lock as one line "mcp <pid>" or "dir <pid>"
// with a pid above 1. ok is false when the file is missing or its content is
// anything else.
func readPersistHolder(p string) (holder string, pid int, ok bool) {
	f, err := os.Open(filepath.Join(p, "state", "lock"))
	if err != nil {
		return "", 0, false
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, 64))
	if err != nil {
		return "", 0, false
	}
	line := strings.TrimSuffix(string(data), "\n")
	if strings.ContainsAny(line, "\r\n") {
		return "", 0, false
	}
	fields := strings.Split(line, " ")
	if len(fields) != 2 {
		return "", 0, false
	}
	if fields[0] != persistHolderSession && fields[0] != persistHolderCommand {
		return "", 0, false
	}
	pid, err = strconv.Atoi(fields[1])
	if err != nil || pid <= 1 {
		return "", 0, false
	}
	return fields[0], pid, true
}

// persistDirInUse builds the in-use error for the caller's kind and the holder
// record. A holder record that is missing or unreadable gives the unknown-holder
// text.
func persistDirInUse(p, caller, holder string, pid int, ok bool) error {
	var msg string
	if ok {
		switch {
		case caller == persistHolderSession && holder == persistHolderSession:
			msg = fmt.Sprintf("the persistence directory %s is in use by the embedded Broker of MCP server process %d; start this session with another persistence directory or none", p, pid)
		case caller == persistHolderSession && holder == persistHolderCommand:
			msg = fmt.Sprintf("the persistence directory %s is in use by a peers command given --dir, process %d; start this session when it ends", p, pid)
		case caller == persistHolderCommand && holder == persistHolderSession:
			msg = fmt.Sprintf("the persistence directory %s is in use by the embedded Broker of MCP server process %d; end that session first", p, pid)
		case caller == persistHolderCommand && holder == persistHolderCommand:
			msg = fmt.Sprintf("the persistence directory %s is in use by a peers command given --dir, process %d; retry when it ends", p, pid)
		}
	}
	if msg == "" {
		if caller == persistHolderSession {
			msg = fmt.Sprintf("the persistence directory %s is in use by another process; start this session with another persistence directory or none", p)
		} else {
			msg = fmt.Sprintf("the persistence directory %s is in use by another process", p)
		}
	}
	return &persistDirError{sentinel: ErrPersistDirInUse, message: msg}
}
