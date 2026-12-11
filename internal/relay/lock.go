package relay

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// relayLock is the exclusive lock that keeps a second relay of one level from
// running. The lock file is never removed: removing it would let a second
// relay lock a fresh file at the same path while the first still runs.
type relayLock struct {
	file *os.File
}

// acquireRelayLock takes the exclusive, non-blocking lock at path, creating the
// file with mode 0600 when it does not exist. It never blocks: a lock held by
// another relay of the level yields an error naming path.
func acquireRelayLock(path string) (*relayLock, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, WithStartFailure(ErrRuntimeDir, fmt.Errorf("cannot open relay lock %s: %w", path, err))
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, WithStartFailure(ErrAlreadyRunning, fmt.Errorf("relay lock %s is held by another relay of this level", path))
		}
		return nil, WithStartFailure(ErrRuntimeDir, fmt.Errorf("cannot lock relay lock %s: %w", path, err))
	}
	return &relayLock{file: f}, nil
}

// release closes the descriptor, which releases the lock. It is safe to call
// more than once and does not remove the lock file.
func (l *relayLock) release() {
	if l == nil || l.file == nil {
		return
	}
	_ = l.file.Close()
	l.file = nil
}
