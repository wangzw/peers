package chat

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

var errLocked = errors.New("chat session lock is held by another process")

type fileLock struct {
	file *os.File
}

func lockIndex(chatDir string) (*fileLock, error) {
	return acquireLock(filepath.Join(chatDir, "index.lock"), false)
}

func tryLockRun(sessionDir string) (*fileLock, error) {
	return acquireLock(filepath.Join(sessionDir, "run.lock"), true)
}

func acquireLock(path string, nonBlocking bool) (*fileLock, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	// OpenFile applies the process umask, so the mode is set again explicitly.
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil, err
	}
	how := unix.LOCK_EX
	if nonBlocking {
		how |= unix.LOCK_NB
	}
	if err := unix.Flock(int(f.Fd()), how); err != nil {
		_ = f.Close()
		if nonBlocking && errors.Is(err, unix.EWOULDBLOCK) {
			return nil, errLocked
		}
		return nil, err
	}
	return &fileLock{file: f}, nil
}

func (l *fileLock) release() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
