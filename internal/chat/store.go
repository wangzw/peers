package chat

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/wangzw/peers/pkg/peers/envelope"
)

// Store is an account's chat session store: the sessions under one chat
// directory.
type Store struct {
	dir string
}

// Listed is one entry of Store.List: a stored session and whether a program
// currently holds it.
type Listed struct {
	Session Session
	Running bool
}

// Open checks the chat directory dir, creating it with mode 0700 when it does
// not exist, and returns a store for the sessions below it.
func Open(dir string) (*Store, error) {
	err := prepareChatDir(dir)
	if err == nil {
		return &Store{dir: dir}, nil
	}
	// prepareChatDir checks the directory after creating it, so a path that
	// exists but fails the check reports the check's own text.
	if _, statErr := os.Lstat(dir); statErr == nil {
		if checkErr := checkDir(dir); checkErr != nil {
			return nil, checkErr
		}
	}
	return nil, fmt.Errorf("cannot open the chat directory %s: %w", dir, err)
}

// Create creates a session named name with the given default topics and first
// membership topics and returns it running. A name that fails the compliance
// check or that another session has creates nothing.
func (s *Store) Create(name string, defaultTopics, topics []string) (*Running, error) {
	if err := envelope.CheckName(name); err != nil {
		return nil, err
	}
	index, err := lockIndex(s.dir)
	if err != nil {
		return nil, storageError("create", name, err)
	}
	defer func() { _ = index.release() }()

	removeLeftovers(s.dir)
	taken, err := s.nameTaken("", name)
	if err != nil {
		return nil, storageError("create", name, err)
	}
	if taken {
		return nil, nameConflict(name)
	}
	id, err := newID()
	if err != nil {
		return nil, storageError("create", name, err)
	}
	if defaultTopics == nil {
		defaultTopics = []string{}
	}
	membership := make([]Topic, len(topics))
	for i, topic := range topics {
		membership[i] = Topic{Name: topic}
	}
	sess := Session{
		ID:            id,
		Name:          name,
		CreatedAt:     time.Now().UTC().Truncate(time.Second),
		DefaultTopics: defaultTopics,
		Topics:        membership,
	}
	dir, run, err := createSessionDir(s.dir, sess)
	if err != nil {
		return nil, storageError("create", name, err)
	}
	return newRunning(dir, run, sess), nil
}

// Resume returns the session named or identified by nameOrID running. It fails
// when no session matches, when another program holds the session, and when the
// session file cannot be read.
func (s *Store) Resume(nameOrID string) (*Running, error) {
	index, err := lockIndex(s.dir)
	if err != nil {
		return nil, storageError("resume", nameOrID, err)
	}
	defer func() { _ = index.release() }()

	dir, found, err := s.resolveLocked(nameOrID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, noSuchSession(nameOrID)
	}
	run, err := lockRun(dir)
	if errors.Is(err, errLocked) {
		return nil, s.runningError(dir, nameOrID)
	}
	if err != nil {
		return nil, storageError("resume", nameOrID, err)
	}
	sess, err := readSessionFile(dir)
	if err != nil {
		_ = run.release()
		return nil, sessionReadError("resume", nameOrID, err)
	}
	return newRunning(dir, run, sess), nil
}

// Rename renames the session named or identified by nameOrID to newName. The
// identifier does not change. Renaming to the current name succeeds and writes
// nothing.
func (s *Store) Rename(nameOrID, newName string) error {
	index, err := lockIndex(s.dir)
	if err != nil {
		return storageError("rename", nameOrID, err)
	}
	defer func() { _ = index.release() }()

	dir, found, err := s.resolveLocked(nameOrID)
	if err != nil {
		return err
	}
	if !found {
		return noSuchSession(nameOrID)
	}
	run, err := trySharedRun(dir)
	if errors.Is(err, errLocked) {
		return s.runningError(dir, nameOrID)
	}
	if err != nil {
		return storageError("rename", nameOrID, err)
	}
	defer func() { _ = run.release() }()

	sess, err := readSessionFile(dir)
	if err != nil {
		return sessionReadError("rename", nameOrID, err)
	}
	name := sess.Name
	if newName == name {
		return nil
	}
	if err := envelope.CheckName(newName); err != nil {
		return err
	}
	taken, err := s.nameTaken(dir, newName)
	if err != nil {
		return storageError("rename", name, err)
	}
	if taken {
		return nameConflict(newName)
	}
	sess.Name = newName
	if err := writeSessionFile(dir, sess); err != nil {
		return storageError("rename", name, err)
	}
	return nil
}

// Delete removes the session named or identified by nameOrID with its message
// record, and removes the leftovers of an interrupted creation or deletion.
func (s *Store) Delete(nameOrID string) error {
	index, err := lockIndex(s.dir)
	if err != nil {
		return storageError("delete", nameOrID, err)
	}
	defer func() { _ = index.release() }()

	removeLeftovers(s.dir)
	dir, found, err := s.resolveLocked(nameOrID)
	if err != nil {
		return err
	}
	if !found {
		return noSuchSession(nameOrID)
	}
	run, err := trySharedRun(dir)
	if errors.Is(err, errLocked) {
		return s.runningError(dir, nameOrID)
	}
	if err != nil {
		return storageError("delete", nameOrID, err)
	}
	defer func() { _ = run.release() }()

	name := nameOrID
	if sess, readErr := readSessionFile(dir); readErr == nil {
		name = sess.Name
	}
	id := filepath.Base(dir)
	deleting := filepath.Join(s.dir, ".deleting-"+id)
	if err := os.Rename(dir, deleting); err != nil {
		return storageError("delete", name, err)
	}
	if err := syncDir(s.dir); err != nil {
		return storageError("delete", name, err)
	}
	if err := os.RemoveAll(deleting); err != nil {
		return storageError("delete", name, err)
	}
	return nil
}

// List returns the stored sessions ordered by name, then identifier, and one
// error for each session left out because it could not be read. It takes no
// index.lock: a session file is always replaced whole.
func (s *Store) List() ([]Listed, []error) {
	dirs, err := s.sessionDirs()
	if err != nil {
		return nil, []error{fmt.Errorf("cannot read the chat directory %s: %w", s.dir, err)}
	}
	list := make([]Listed, 0, len(dirs))
	var errs []error
	for _, dir := range dirs {
		id := filepath.Base(dir)
		if err := checkDir(dir); err != nil {
			errs = append(errs, err)
			continue
		}
		sess, err := readSessionFile(dir)
		if err != nil {
			errs = append(errs, listReadError(id, err))
			continue
		}
		running, err := probeRunning(dir)
		if err != nil {
			errs = append(errs, fmt.Errorf("cannot read chat session %s: %w", id, err))
			continue
		}
		list = append(list, Listed{Session: sess, Running: running})
	}
	sort.Slice(list, func(i, j int) bool {
		a, b := list[i].Session, list[j].Session
		if a.Name != b.Name {
			return a.Name < b.Name
		}
		return a.ID < b.ID
	})
	return list, errs
}

// sessionDirs returns the directories of the chat directory that are named as
// a session identifier.
func (s *Store) sessionDirs() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	dirs := make([]string, 0, len(entries))
	for _, entry := range entries {
		if isSessionID(entry.Name()) {
			dirs = append(dirs, filepath.Join(s.dir, entry.Name()))
		}
	}
	return dirs, nil
}

// resolveLocked finds the session named or identified by arg. The identifier is
// compared first; a session found by identifier is returned even when its
// session file cannot be read. A session found by name must pass checkDir and
// have a readable session file. The argument is only ever compared with
// directory entry names, never joined into a path.
func (s *Store) resolveLocked(arg string) (string, bool, error) {
	dirs, err := s.sessionDirs()
	if err != nil {
		return "", false, err
	}
	for _, dir := range dirs {
		if filepath.Base(dir) != arg {
			continue
		}
		if err := checkDir(dir); err != nil {
			return "", false, err
		}
		return dir, true, nil
	}
	best := ""
	for _, dir := range dirs {
		if err := checkDir(dir); err != nil {
			continue
		}
		sess, err := readSessionFile(dir)
		if err != nil || sess.Name != arg {
			continue
		}
		if best == "" || filepath.Base(dir) < filepath.Base(best) {
			best = dir
		}
	}
	if best == "" {
		return "", false, nil
	}
	return best, true, nil
}

// nameTaken reports whether a session other than the one in exceptDir has the
// name. Sessions whose directory fails the check or whose session file cannot
// be read are ignored.
func (s *Store) nameTaken(exceptDir, name string) (bool, error) {
	dirs, err := s.sessionDirs()
	if err != nil {
		return false, err
	}
	for _, dir := range dirs {
		if dir == exceptDir {
			continue
		}
		if err := checkDir(dir); err != nil {
			continue
		}
		sess, err := readSessionFile(dir)
		if err != nil {
			continue
		}
		if sess.Name == name {
			return true, nil
		}
	}
	return false, nil
}

// runningError reports that the session in dir is held by a program.
func (s *Store) runningError(dir, arg string) error {
	name := arg
	if sess, err := readSessionFile(dir); err == nil {
		name = sess.Name
	}
	return runningSession(name, filepath.Base(dir))
}

var syncDirAfterRename = syncDir
var removeSessionDir = os.RemoveAll

// createSessionDir stores sess in a new session directory and returns it with
// run.lock held. It builds the directory as .creating-<id> and locks run.lock
// there before renaming it to <id>, so a reader never sees a half-created
// session and a concurrent probe of the final name cannot find it unlocked. A
// failure after the rename removes the session again.
func createSessionDir(chatDir string, sess Session) (string, *fileLock, error) {
	creating := filepath.Join(chatDir, ".creating-"+sess.ID)
	if err := makeDir(creating); err != nil {
		return "", nil, err
	}
	if err := writeSessionFile(creating, sess); err != nil {
		return "", nil, err
	}
	if err := writeEmptyFile(filepath.Join(creating, "run.lock")); err != nil {
		return "", nil, err
	}
	run, err := tryLockRun(creating)
	if err != nil {
		return "", nil, err
	}
	if err := syncDir(creating); err != nil {
		_ = run.release()
		return "", nil, err
	}
	final := filepath.Join(chatDir, sess.ID)
	if err := os.Rename(creating, final); err != nil {
		_ = run.release()
		return "", nil, err
	}
	if err := syncDirAfterRename(chatDir); err != nil {
		_ = run.release()
		discardSessionDir(chatDir, final)
		return "", nil, err
	}
	return final, run, nil
}

// discardSessionDir removes the directory of a session whose creation failed
// after the rename. It renames the directory first so that a lock probe
// recreating run.lock under the final name cannot keep it in place.
func discardSessionDir(chatDir, final string) {
	deleting := filepath.Join(chatDir, ".deleting-"+filepath.Base(final))
	if err := os.Rename(final, deleting); err != nil {
		_ = removeSessionDir(final)
		return
	}
	_ = removeSessionDir(deleting)
}

// writeEmptyFile creates an empty file with mode 0600.
func writeEmptyFile(path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// syncDir syncs a directory so that the entries created in it are durable.
func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// removeLeftovers removes the .creating-* and .deleting-* directories a crash
// left behind. A leftover that cannot be removed is left for the next call.
func removeLeftovers(chatDir string) {
	entries, err := os.ReadDir(chatDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, ".creating-") && !strings.HasPrefix(name, ".deleting-") {
			continue
		}
		_ = os.RemoveAll(filepath.Join(chatDir, name))
	}
}

// lockRun takes a session's run.lock exclusively for Resume. A running
// session holds the lock exclusively and a List probe holds it shared for the
// moment of its probe. When the exclusive attempt finds the lock held, a
// shared attempt tells the two apart: it succeeds while only a probe holds the
// lock, so Resume keeps retrying until the probe releases it, and it fails
// while a program holds the session, which Resume reports as running.
func lockRun(dir string) (*fileLock, error) {
	const pause = 10 * time.Millisecond
	deadline := time.Now().Add(lockWait)
	for {
		lock, err := tryLockRun(dir)
		if err == nil || !errors.Is(err, errLocked) {
			return lock, err
		}
		probe, probeErr := trySharedRun(dir)
		if errors.Is(probeErr, errLocked) {
			return nil, errLocked
		}
		if probeErr != nil {
			return nil, probeErr
		}
		_ = probe.release()
		if time.Now().After(deadline) {
			return nil, errLockBusy
		}
		time.Sleep(pause)
	}
}

// lockWait bounds how long Resume waits for a List probe to release run.lock.
var lockWait = time.Second

// probeHold, when set, pauses a List probe between taking run.lock and
// releasing it, so a test can run another operation against a session that is
// being listed.
var probeHold func(dir string)

// probeRunning reports whether a program holds the session in dir, releasing
// the probe's lock at once. The probe takes the lock shared, so it never looks
// like a holder to an operation that checks the same lock.
func probeRunning(dir string) (bool, error) {
	lock, err := trySharedRun(dir)
	if errors.Is(err, errLocked) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if probeHold != nil {
		probeHold(dir)
	}
	return false, lock.release()
}

// listReadError reports a session left out of List.
func listReadError(id string, err error) error {
	var newer *newerFormatError
	if errors.As(err, &newer) {
		return newer
	}
	return fmt.Errorf("cannot read chat session %s: %w", id, err)
}

// newID returns a random version-4 UUID in canonical lowercase form.
func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// isSessionID reports whether name has the form of a session identifier: a
// lowercase 8-4-4-4-12 hexadecimal UUID.
func isSessionID(name string) bool {
	if len(name) != 36 {
		return false
	}
	for i := 0; i < len(name); i++ {
		switch i {
		case 8, 13, 18, 23:
			if name[i] != '-' {
				return false
			}
		default:
			c := name[i]
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
	}
	return true
}
