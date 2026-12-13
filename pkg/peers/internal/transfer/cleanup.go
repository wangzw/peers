package transfer

import (
	"errors"
	"io/fs"
	"strings"

	"golang.org/x/sys/unix"
)

// cleanupParts deletes the part files in the directory dirFD that no live
// transfer holds: every .peers-part-* file whose flock it can take and whose
// inode this process has not registered as its own.
func cleanupParts(dirFD int, registered map[fileID]bool) error {
	names, err := readDirNames(dirFD)
	if err != nil {
		return err
	}
	for _, name := range names {
		if !strings.HasPrefix(name, partPrefix) {
			continue
		}
		st, err := statRecvAt(dirFD, name)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return err
		}
		if !st.regular || registered[fileID{dev: st.dev, ino: st.ino}] {
			continue
		}
		// O_NONBLOCK keeps a FIFO that replaced the regular file between the
		// stat and the open from blocking the cleanup.
		fd, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return err
		}
		opened, err := statRecvFd(fd)
		if err != nil || !opened.regular {
			_ = unix.Close(fd)
			if err != nil {
				return err
			}
			continue
		}
		if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
			_ = unix.Close(fd)
			if errors.Is(err, unix.EWOULDBLOCK) {
				continue
			}
			return err
		}
		err = unix.Unlinkat(dirFD, name, 0)
		_ = unix.Close(fd)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// cleanup deletes the abandoned part files of the opened receiving directory.
func (d *ReceiveDir) cleanup() error {
	if d.dir == nil {
		return nil
	}
	registered, _, _ := accountsOf(d.key)
	return cleanupParts(d.dirFD(), registered)
}
