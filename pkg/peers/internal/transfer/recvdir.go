package transfer

import (
	"errors"
	"os"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/pkg/macacl"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// receiveDirRefusingRights is the macOS refusing set of the receiving
// directory: the rights that let another principal create, delete, write or
// take ownership of entries, and the generic all and write rights.
const receiveDirRefusingRights = macacl.WriteData | macacl.Delete | macacl.AppendData |
	macacl.DeleteChild | macacl.WriteSecurity | macacl.TakeOwnership |
	macacl.GenericAll | macacl.GenericWrite

// defaultReceiveDir is the receiving directory under the working directory when
// files.receive_dir is empty.
const defaultReceiveDir = ".peers-received"

// DirError reports a receiving directory that cannot be used. Its text is the
// receiving-directory row of "Texts the Engine Produces".
type DirError struct {
	// Dir is the receiving directory the engine resolved.
	Dir string
	// Cause is one of the causes of "Texts the Engine Produces", or the
	// system's error.
	Cause string
}

// Error returns the engine's text for the refusal.
func (e *DirError) Error() string {
	return "the receiving directory " + quotePath(e.Dir) + " cannot be used: " + e.Cause
}

// ReceiveDir is an opened receiving directory. Every later file operation of a
// transfer is relative to its descriptor.
type ReceiveDir struct {
	path      string
	key       dirKey
	parent    *os.File
	dir       *os.File
	closeOnce sync.Once
}

// OpenReceiveDir opens the receiving directory the policy names and runs its
// checks. It creates the last component with mode 0700 when create is true and
// the component is absent; with create false an absent last component is left
// absent, and the file-system check applies to its parent. A refused directory
// is a *DirError. report receives a file_write_refused event for a no-write
// hit.
func OpenReceiveDir(p Policy, workDir string, create bool, report func(kind localpb.AuditEventKind, detail string)) (*ReceiveDir, error) {
	return openReceiveDir(p, workDir, create, report, nil)
}

// dirEnv carries what the checks read from the system, so a test can present
// another effective uid, file-system type or access control list without
// running as another account or on another volume.
type dirEnv struct {
	euid   int
	fsType func(*os.File) (string, error)
	acl    func(*os.File, uint32) (bool, error)
}

// defaultDirEnv returns the checks' production environment.
func defaultDirEnv() *dirEnv {
	return &dirEnv{euid: os.Geteuid(), fsType: dirFSName, acl: aclGrantsOtherWrite}
}

// openReceiveDir is OpenReceiveDir with an injectable environment.
func openReceiveDir(p Policy, workDir string, create bool, report func(kind localpb.AuditEventKind, detail string), env *dirEnv) (*ReceiveDir, error) {
	if env == nil {
		env = defaultDirEnv()
	}
	path := resolveReceiveDir(p.ReceiveDir, workDir)
	parentPath, base := splitReceivePath(path)

	pfd, err := unix.Openat(unix.AT_FDCWD, parentPath, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &DirError{Dir: path, Cause: causeText(err)}
	}
	parent := os.NewFile(uintptr(pfd), parentPath)
	fd, openErr := openLastComponent(pfd, base, create)
	if openErr != nil {
		refusal := dirOpenError(path, pfd, base, openErr)
		_ = parent.Close()
		return nil, refusal
	}
	if fd < 0 {
		if err := env.checkFilesystem(parent); err != nil {
			_ = parent.Close()
			return nil, &DirError{Dir: path, Cause: causeText(err)}
		}
		candidate := resolveDirs(path)
		entry, hit, err := noWriteHit(p.NoWriteDirs, candidate, int(parent.Fd()))
		if err != nil {
			_ = parent.Close()
			return nil, &DirError{Dir: path, Cause: causeText(err)}
		}
		if hit {
			reportNoWrite(report, candidate)
			_ = parent.Close()
			return nil, &DirError{Dir: path, Cause: noWriteCause(entry)}
		}
		st, err := statRecvFd(pfd)
		if err != nil {
			_ = parent.Close()
			return nil, &DirError{Dir: path, Cause: causeText(err)}
		}
		key := dirKey{dev: st.dev, ino: st.ino, absent: base}
		dirAccountRef(key, true)
		return &ReceiveDir{path: path, key: key, parent: parent}, nil
	}

	dir := os.NewFile(uintptr(fd), path)
	if err := env.checkDirectory(dir); err != nil {
		_ = dir.Close()
		_ = parent.Close()
		return nil, &DirError{Dir: path, Cause: causeText(err)}
	}
	canonical, err := dirCanonicalPath(dir)
	if err != nil {
		_ = dir.Close()
		_ = parent.Close()
		return nil, &DirError{Dir: path, Cause: causeText(err)}
	}
	entry, hit, err := noWriteHit(p.NoWriteDirs, canonical, fd)
	if err != nil {
		_ = dir.Close()
		_ = parent.Close()
		return nil, &DirError{Dir: path, Cause: causeText(err)}
	}
	if hit {
		reportNoWrite(report, canonical)
		_ = dir.Close()
		_ = parent.Close()
		return nil, &DirError{Dir: path, Cause: noWriteCause(entry)}
	}
	st, err := statRecvFd(fd)
	if err != nil {
		_ = dir.Close()
		_ = parent.Close()
		return nil, &DirError{Dir: path, Cause: causeText(err)}
	}
	_ = parent.Close()
	key := dirKey{dev: st.dev, ino: st.ino}
	dirAccountRef(key, true)
	d := &ReceiveDir{path: path, key: key, dir: dir}
	if err := d.cleanup(); err != nil {
		_ = d.Close()
		return nil, &DirError{Dir: path, Cause: causeText(err)}
	}
	return d, nil
}

// noWriteHit reports the files.no_write_dirs entry the candidate lies under.
func noWriteHit(entries []string, candidate string, fd int) (string, bool, error) {
	if len(entries) == 0 {
		return "", false, nil
	}
	h, err := currentHomes()
	if err != nil {
		return "", false, err
	}
	entry, hit := newEntryMatcher(entries, h, volumeCaseInsensitive(fd)).match(candidate)
	return entry, hit, nil
}

// causeText returns a system error's cause text for a receiving-directory
// refusal.
func causeText(err error) string {
	return causeOf(err).Error()
}

// noWriteCause returns the receiving-directory cause of a no-write hit.
func noWriteCause(entry string) string {
	return "it is under the no-write entry " + quotePath(entry)
}

// reportNoWrite reports a no-write hit with the resolved path.
func reportNoWrite(report func(kind localpb.AuditEventKind, detail string), path string) {
	if report == nil {
		return
	}
	report(localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED, cutUTF8(replaceInvalid(path), maxReportDetailBytes))
}

// openLastComponent opens base relative to parentFD with O_DIRECTORY|O_NOFOLLOW,
// creating it with mode 0700 when create is true and it is absent. It returns
// -1 and a nil error when the component is absent and create is false.
func openLastComponent(parentFD int, base string, create bool) (int, error) {
	flags := unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Openat(parentFD, base, flags, 0)
	if err == nil {
		return fd, nil
	}
	if !errors.Is(err, unix.ENOENT) {
		return -1, err
	}
	if !create {
		return -1, nil
	}
	if merr := unix.Mkdirat(parentFD, base, 0o700); merr != nil && !errors.Is(merr, unix.EEXIST) {
		return -1, merr
	}
	fd, err = unix.Openat(parentFD, base, flags, 0)
	if err != nil {
		return -1, err
	}
	return fd, nil
}

// dirOpenError turns an error opening the last component into a DirError. Linux
// reports a symbolic link opened with O_DIRECTORY|O_NOFOLLOW as ENOTDIR, so the
// component is stat'ed to tell a link from a regular file.
func dirOpenError(path string, parentFD int, base string, err error) *DirError {
	cause := causeText(err)
	if errors.Is(err, unix.ELOOP) {
		cause = "it is a symbolic link"
	} else if errors.Is(err, unix.ENOTDIR) {
		if st, serr := statRecvAt(parentFD, base); serr == nil && st.symlink {
			cause = "it is a symbolic link"
		}
	}
	return &DirError{Dir: path, Cause: cause}
}

// checkDirectory runs the checks of design-sdk-transfer.md "Accepting" on the
// opened directory, in their order.
func (e *dirEnv) checkDirectory(f *os.File) error {
	st, err := statRecvFd(int(f.Fd()))
	if err != nil {
		return err
	}
	if st.uid != uint32(e.euid) {
		return errors.New("it is not owned by this account")
	}
	if st.mode&0o022 != 0 {
		return errors.New("it is writable by group or others")
	}
	grants, err := e.acl(f, st.uid)
	if err != nil {
		return err
	}
	if grants {
		return errors.New("its ACL lets another account write to it")
	}
	return e.checkFilesystem(f)
}

// checkFilesystem refuses a directory on a memory-backed file system.
func (e *dirEnv) checkFilesystem(f *os.File) error {
	typ, err := e.fsType(f)
	if err != nil {
		return err
	}
	if typ == "tmpfs" || typ == "ramfs" {
		return errors.New("it is on a memory-backed file system")
	}
	return nil
}

// resolveReceiveDir returns the receiving directory: defaultReceiveDir when
// the configured value is empty, the value itself when absolute, and otherwise
// the value joined to workDir without lexical cleaning, so the kernel resolves
// every component when the directory is opened.
func resolveReceiveDir(configured, workDir string) string {
	if configured == "" {
		configured = defaultReceiveDir
	}
	if strings.HasPrefix(configured, "/") || workDir == "" {
		return configured
	}
	return strings.TrimRight(workDir, "/") + "/" + configured
}

// splitReceivePath splits path into its last non-empty component and the
// prefix before it, without lexical cleaning, so a trailing slash names the
// same directory.
func splitReceivePath(path string) (parent, base string) {
	trimmed := strings.TrimRight(path, "/")
	if trimmed == "" {
		return "/", ""
	}
	i := strings.LastIndex(trimmed, "/")
	switch {
	case i < 0:
		return ".", trimmed
	case i == 0:
		return "/", trimmed[1:]
	}
	return trimmed[:i], trimmed[i+1:]
}

// Path returns the receiving directory as the engine resolved it.
func (d *ReceiveDir) Path() string { return d.path }

// dirFD returns the directory's descriptor, or the parent's when the directory
// is absent.
func (d *ReceiveDir) dirFD() int {
	if d.dir != nil {
		return int(d.dir.Fd())
	}
	return int(d.parent.Fd())
}

// Close closes the directory's descriptors and its account. Only the first
// call returns its account reference.
func (d *ReceiveDir) Close() error {
	d.closeOnce.Do(func() { dirAccountUnref(d.key) })
	var first error
	if d.dir != nil {
		if err := d.dir.Close(); err != nil {
			first = err
		}
	}
	if d.parent != nil {
		if err := d.parent.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
