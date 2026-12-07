package syscontainer

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// accountLockPaths returns the account lock path at every runtime directory a
// Linux Broker of uid account may use, in the order the Broker resolves them:
// the preferred /tmp/peers-<uid> and the fallback /run/user/<uid>/peers.
func accountLockPaths(uid uint32) []string {
	return []string{
		fmt.Sprintf("/tmp/peers-%d/broker.lock", uid),
		fmt.Sprintf("/run/user/%d/peers/broker.lock", uid),
	}
}

// heldAccountLock returns the first of paths whose exclusive lock another
// process holds, or "" when none is held. A path that does not exist, or that
// this process cannot open, is not held: the Broker decides about it when it
// starts.
func heldAccountLock(paths []string) string {
	for _, path := range paths {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			continue
		}
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
		}
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return path
		}
	}
	return ""
}
