package config

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"

	"golang.org/x/sys/unix"
)

// LogEventModeRepaired is the run log event written when OpenOwned tightens a
// path's mode.
const LogEventModeRepaired = "mode_repaired"

// ErrNotOwned reports a path OpenOwned refuses: a symbolic link, a path of the
// wrong type, a path another account owns or a path changed during the open.
var ErrNotOwned = errors.New("the path is not owned by the Broker")

// errOwnedChanged marks an OpenOwned refusal caused only by the path changing
// between the open and the lstat, which a concurrent rename can cause.
var errOwnedChanged = errors.New("it changed while it was being opened")

// The ownership check's seams. Tests replace them to state the running
// account, to swap the path between the open and the lstat, and to fail lstat,
// fstat or fchmod; production never replaces them.
var (
	ownedEUID      = os.Geteuid
	ownedAfterOpen = func() {}
	ownedLstat     = unix.Lstat
	ownedFstat     = unix.Fstat
	ownedFchmod    = unix.Fchmod
)

// OpenOwned opens path for the module that owns it without following a symbolic
// link and without blocking. It checks by fstat that the descriptor is a
// directory or regular file as dir says and belongs to the running account,
// compares its device and inode with an lstat of path, and repairs a loose mode
// with RepairOwned. The truncation a flag of O_TRUNC asks for happens after the
// type, owner and inode checks and before RepairOwned, so a refused path keeps
// its content while a repair failure leaves the file truncated. A link, a wrong
// type, another owner or a changed inode returns ErrNotOwned; a missing path
// matches fs.ErrNotExist.
func OpenOwned(path string, dir bool, flag int) (*os.File, error) {
	return openOwned(path, dir, flag, ownedLogger())
}

// OpenOwnedUnrepaired opens path for the module that owns it without following
// a symbolic link and without blocking, and checks it as OpenOwned does. It
// changes nothing but the truncation a flag of O_TRUNC asks for, which it
// applies to the checked descriptor after the type, owner and inode checks and
// before any repair, so a refused path keeps its content. The caller decides
// when to repair a loose mode with RepairOwned. A link, a wrong type, another
// owner or a changed inode returns ErrNotOwned; a missing path matches
// fs.ErrNotExist.
func OpenOwnedUnrepaired(path string, dir bool, flag int) (*os.File, error) {
	truncate := flag&os.O_TRUNC != 0
	flags := (flag &^ os.O_TRUNC) | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC
	if dir {
		flags |= unix.O_DIRECTORY
	}
	fd, err := unix.Open(path, flags, 0o600)
	if err != nil {
		return nil, ownedOpenError(path, dir, err)
	}
	f := os.NewFile(uintptr(fd), path)
	ownedAfterOpen()
	var st unix.Stat_t
	if err := ownedFstat(fd, &st); err != nil {
		_ = f.Close()
		return nil, &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	if err := ownedCheckDescriptor(path, dir, &st); err != nil {
		_ = f.Close()
		return nil, err
	}
	if truncate {
		if err := f.Truncate(0); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	return f, nil
}

// openOwned is OpenOwned with an explicit logger, for callers inside config
// that run before the configuration is published, such as Load. It takes no
// package lock.
func openOwned(path string, dir bool, flag int, logger *slog.Logger) (*os.File, error) {
	f, err := OpenOwnedUnrepaired(path, dir, flag)
	if err != nil {
		return nil, err
	}
	if err := repairOwned(f, path, logger); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// RepairOwned applies OpenOwned's repair to a descriptor OpenOwnedUnrepaired
// returned. When the group or others hold any permission it sets the mode to
// 0700 for a directory or 0600 for a file by fchmod on the same descriptor and
// logs one Warn line mode_repaired with path, old_mode and new_mode. A tight
// path changes nothing.
func RepairOwned(f *os.File, path string) error {
	return repairOwned(f, path, ownedLogger())
}

// OpenOwnedLogged is OpenOwned with the logger mode_repaired is written to; a
// nil logger behaves as OpenOwned.
func OpenOwnedLogged(path string, dir bool, flag int, logger *slog.Logger) (*os.File, error) {
	if logger == nil {
		return OpenOwned(path, dir, flag)
	}
	return openOwned(path, dir, flag, logger)
}

// RepairOwnedLogged is RepairOwned with the logger mode_repaired is written to;
// a nil logger behaves as RepairOwned.
func RepairOwnedLogged(f *os.File, path string, logger *slog.Logger) error {
	if logger == nil {
		return RepairOwned(f, path)
	}
	return repairOwned(f, path, logger)
}

func repairOwned(f *os.File, path string, logger *slog.Logger) error {
	fd := int(f.Fd())
	var st unix.Stat_t
	if err := ownedFstat(fd, &st); err != nil {
		return &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	perm := st.Mode & 0o777
	if perm&0o077 == 0 {
		return nil
	}
	newMode := uint32(0o600)
	if st.Mode&unix.S_IFMT == unix.S_IFDIR {
		newMode = 0o700
	}
	if err := ownedFchmod(fd, newMode); err != nil {
		return &os.PathError{Op: "fchmod", Path: path, Err: err}
	}
	ownedLoggerFor(logger).Warn(LogEventModeRepaired,
		"path", path,
		"old_mode", fmt.Sprintf("%04o", perm),
		"new_mode", fmt.Sprintf("%04o", newMode))
	return nil
}

func ownedOpenError(path string, dir bool, err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return &os.PathError{Op: "open", Path: path, Err: err}
	}
	var lst unix.Stat_t
	if statErr := ownedLstat(path, &lst); statErr != nil {
		return &os.PathError{Op: "lstat", Path: path, Err: statErr}
	}
	kind := lst.Mode & unix.S_IFMT
	switch {
	case kind == unix.S_IFLNK:
		return ownedRefusal(path, "it is a symbolic link")
	case dir:
		if kind != unix.S_IFDIR {
			return ownedRefusal(path, "it is not a directory")
		}
	case kind != unix.S_IFREG:
		if kind == unix.S_IFDIR {
			return ownedRefusal(path, "it is a directory, not a regular file")
		}
		return ownedRefusal(path, "it is not a regular file")
	}
	if euid := ownedEUID(); int(lst.Uid) != euid {
		return ownedRefusal(path, fmt.Sprintf("it is owned by uid %d, not %d", lst.Uid, euid))
	}
	return &os.PathError{Op: "open", Path: path, Err: err}
}

func ownedCheckDescriptor(path string, dir bool, st *unix.Stat_t) error {
	kind := st.Mode & unix.S_IFMT
	if dir {
		if kind != unix.S_IFDIR {
			return ownedRefusal(path, "it is not a directory")
		}
	} else if kind != unix.S_IFREG {
		if kind == unix.S_IFDIR {
			return ownedRefusal(path, "it is a directory, not a regular file")
		}
		return ownedRefusal(path, "it is not a regular file")
	}
	if euid := ownedEUID(); int(st.Uid) != euid {
		return ownedRefusal(path, fmt.Sprintf("it is owned by uid %d, not %d", st.Uid, euid))
	}
	var lst unix.Stat_t
	if err := ownedLstat(path, &lst); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ownedChangedRefusal(path)
		}
		return &os.PathError{Op: "lstat", Path: path, Err: err}
	}
	if st.Dev != lst.Dev || st.Ino != lst.Ino {
		return ownedChangedRefusal(path)
	}
	return nil
}

func ownedRefusal(path, reason string) error {
	return fmt.Errorf("%w: %s: %s; move it aside or remove it", ErrNotOwned, path, reason)
}

func ownedChangedRefusal(path string) error {
	return fmt.Errorf("%w: %s: %w; move it aside or remove it", ErrNotOwned, path, errOwnedChanged)
}

func ownedLogger() *slog.Logger {
	c := currentCore()
	if c == nil {
		return slog.Default()
	}
	c.mu.Lock()
	logger := c.logger
	c.mu.Unlock()
	return ownedLoggerFor(logger)
}

func ownedLoggerFor(logger *slog.Logger) *slog.Logger {
	if logger != nil {
		return logger
	}
	return slog.Default()
}

// EnsureStateDir creates the state directory of the loaded configuration with
// mode 0700 when it is missing, its parent being the data directory, and checks
// it through OpenOwned. It does nothing for an in-memory embedded Broker. Every
// writer of a file in the state directory calls it before opening that file for
// writing.
func EnsureStateDir() error {
	c := currentCore()
	if c == nil {
		return fmt.Errorf("ensure the state directory: %w", ErrNotLoaded)
	}
	c.mu.Lock()
	paths := c.paths
	logger := c.logger
	c.mu.Unlock()
	return ensureStateDir(paths, logger)
}

// ensureStateDir is EnsureStateDir with its paths and logger passed in, for
// callers inside config that run before the configuration is published, such
// as Load. It takes no package lock.
func ensureStateDir(paths PathSet, logger *slog.Logger) error {
	if paths.InMemory {
		return nil
	}
	stateDir := paths.StateDir
	if stateDir == "" {
		return errors.New("ensure the state directory: the state directory path is empty")
	}
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("cannot create %s: %w", stateDir, err)
		}
	} else if err := os.Chmod(stateDir, 0o700); err != nil {
		return fmt.Errorf("cannot set the mode of %s: %w", stateDir, err)
	}
	f, err := openOwned(stateDir, true, os.O_RDONLY, logger)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return nil
}
