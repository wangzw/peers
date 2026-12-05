package relayusers

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// replaceMu serializes replacements within one process, so writers here do not
// chase each other through the inode check; the flock still serializes writers
// in other processes.
var replaceMu sync.Mutex

// The seams a test replaces to drive the replacement's failures and timing;
// production code never replaces them.
var (
	replaceFchown        = unix.Fchown
	replaceFchmod        = unix.Fchmod
	replaceSyncDirectory = syncDirectory
	replaceNow           = time.Now
	replaceAfterLock     func()
)

// replaceTempSuffix names the files Replace writes before renaming them; the
// eight characters between the users file's name and this suffix are random.
const (
	replaceTempSuffix  = ".tmp"
	replaceTempChars   = 8
	replaceTempMaxAge  = time.Hour
	replaceReopenLimit = 3
)

// Replace applies edit to the users and keys file at path and replaces the file
// atomically with the result: it locks the file, writes the new content to a
// temporary file in the same directory with the replaced file's owner, group
// and mode, renames it over the file and syncs the directory. An edit error
// aborts with nothing written. A content that ends byte-identical writes
// nothing; digest is then the digest of the file on disk.
func Replace(path string, edit func(*File) error) (digest string, err error) {
	replaceMu.Lock()
	defer replaceMu.Unlock()
	dir := filepath.Dir(path)
	removeStaleReplaceTemps(dir, filepath.Base(path))

	f, err := openReplaceTarget(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	if err := lockReplaceFile(f); err != nil {
		return "", err
	}
	if replaceAfterLock != nil {
		replaceAfterLock()
	}

	reopens := 0
	for {
		names, err := pathNamesFile(path, f)
		if err != nil {
			return "", err
		}
		if names {
			break
		}
		if reopens >= replaceReopenLimit {
			return "", &otherWriterError{path: path}
		}
		reopens++
		next, err := openReplaceTarget(path)
		if err != nil {
			return "", err
		}
		_ = f.Close()
		f = next
		if err := lockReplaceFile(f); err != nil {
			return "", err
		}
		if replaceAfterLock != nil {
			replaceAfterLock()
		}
	}

	data, err := io.ReadAll(f)
	if err != nil {
		return "", err
	}
	doc, file, err := decode(path, data)
	if err != nil {
		return "", err
	}
	file.Digest = Digest(data)
	file.doc = doc
	if err := edit(file); err != nil {
		return "", err
	}
	out, err := encodeDocument(doc)
	if err != nil {
		return "", err
	}
	if bytes.Equal(out, data) {
		return Digest(data), nil
	}
	if _, _, err := decode(path, out); err != nil {
		return "", err
	}

	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return "", err
	}
	tmp, tf, err := createReplaceTemp(path, dir, filepath.Base(path))
	if err != nil {
		return "", err
	}
	removeTemp := true
	defer func() {
		if removeTemp {
			_ = os.Remove(tmp)
		}
	}()
	if err := replaceFchown(int(tf.Fd()), int(st.Uid), int(st.Gid)); err != nil {
		_ = tf.Close()
		return "", newKeepError(path, st, err)
	}
	if err := replaceFchmod(int(tf.Fd()), uint32(st.Mode&0o7777)); err != nil {
		_ = tf.Close()
		return "", newKeepError(path, st, err)
	}
	if _, err := tf.Write(out); err != nil {
		_ = tf.Close()
		return "", err
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		return "", err
	}
	if err := tf.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", err
	}
	removeTemp = false
	if err := replaceSyncDirectory(dir); err != nil {
		return Digest(out), &directorySyncError{path: path, dir: dir, cause: err}
	}
	return Digest(out), nil
}

// openReplaceTarget opens the file at path for an exclusive replacement. A
// symbolic link is refused naming its target.
func openReplaceTarget(path string) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, symlinkRefusal(path)
	}
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, symlinkRefusal(path)
		}
		return nil, err
	}
	return f, nil
}

func symlinkRefusal(path string) error {
	target, err := os.Readlink(path)
	if err != nil {
		target = "its target"
	}
	return &symlinkError{path: path, target: target}
}

// lockReplaceFile takes the exclusive flock a replacement holds until it
// closes the descriptor.
func lockReplaceFile(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_EX)
}

// pathNamesFile reports whether path still names the file f holds open.
func pathNamesFile(path string, f *os.File) (bool, error) {
	var held, named unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &held); err != nil {
		return false, err
	}
	if err := unix.Lstat(path, &named); err != nil {
		return false, err
	}
	return held.Dev == named.Dev && held.Ino == named.Ino, nil
}

// removeStaleReplaceTemps removes temporary replacement files older than an
// hour from dir, ignoring failures.
func removeStaleReplaceTemps(dir, base string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	prefix := "." + base + "."
	cutoff := replaceNow().Add(-replaceTempMaxAge)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, replaceTempSuffix) {
			continue
		}
		middle := strings.TrimSuffix(strings.TrimPrefix(name, prefix), replaceTempSuffix)
		if len(middle) != replaceTempChars {
			continue
		}
		info, err := entry.Info()
		if err != nil || info.ModTime().After(cutoff) {
			continue
		}
		_ = os.Remove(filepath.Join(dir, name))
	}
}

// createReplaceTemp creates a new temporary replacement file in dir. A failure
// to create one is reported with the directory.
func createReplaceTemp(path, dir, base string) (string, *os.File, error) {
	var cause error
	for i := 0; i < 16; i++ {
		id, err := newKeyID()
		if err != nil {
			return "", nil, err
		}
		name := filepath.Join(dir, "."+base+"."+id+replaceTempSuffix)
		f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
		if err == nil {
			return name, f, nil
		}
		if !errors.Is(err, os.ErrExist) {
			cause = err
			break
		}
	}
	if cause == nil {
		cause = os.ErrExist
	}
	return "", nil, &tempCreateError{path: path, dir: dir, cause: cause}
}

// syncDirectory fsyncs a directory so a rename in it is durable.
func syncDirectory(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// symlinkError is a users file that is a symbolic link.
type symlinkError struct {
	path   string
	target string
}

func (e *symlinkError) Error() string {
	return fmt.Sprintf("cannot change %s: the file is a symbolic link to %s; peers relay replaces only a regular file",
		e.path, e.target)
}

// keepError is a temporary file that cannot be given the replaced file's owner,
// group and mode.
type keepError struct {
	path  string
	owner string
	group string
	mode  string
	cause error
}

func newKeepError(path string, st unix.Stat_t, cause error) *keepError {
	return &keepError{
		path:  path,
		owner: ownerName(st.Uid),
		group: groupName(st.Gid),
		mode:  fmt.Sprintf("%04o", st.Mode&0o7777),
		cause: cause,
	}
}

func (e *keepError) Error() string {
	return fmt.Sprintf("cannot change %s: cannot give the new file the owner %s, group %s and mode %s of the file it replaces: %v",
		e.path, e.owner, e.group, e.mode, e.cause)
}

// tempCreateError is a temporary replacement file that cannot be created.
type tempCreateError struct {
	path  string
	dir   string
	cause error
}

func (e *tempCreateError) Error() string {
	return fmt.Sprintf("cannot change %s: cannot create a file in %s: %v", e.path, e.dir, e.cause)
}

// otherWriterError is a path another writer kept replacing.
type otherWriterError struct{ path string }

func (e *otherWriterError) Error() string {
	return fmt.Sprintf("cannot change %s: another writer kept replacing it; try again", e.path)
}

// directorySyncError is a replacement whose new content was renamed into place
// but whose directory could not be synced.
type directorySyncError struct {
	path  string
	dir   string
	cause error
}

func (e *directorySyncError) Error() string {
	return fmt.Sprintf("%s was changed, but its directory %s could not be synced: %v", e.path, e.dir, e.cause)
}

// ownerName returns the account name for uid, or the numeric id when the
// system does not resolve it.
func ownerName(uid uint32) string {
	id := strconv.FormatUint(uint64(uid), 10)
	if u, err := user.LookupId(id); err == nil && u.Username != "" {
		return u.Username
	}
	return id
}

// groupName returns the group name for gid, or the numeric id when the system
// does not resolve it.
func groupName(gid uint32) string {
	id := strconv.FormatUint(uint64(gid), 10)
	if g, err := user.LookupGroupId(id); err == nil && g.Name != "" {
		return g.Name
	}
	return id
}
