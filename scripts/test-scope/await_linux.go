//go:build linux

package main

import (
	"io"

	"golang.org/x/sys/unix"
)

// awaitExit blocks until the process pid has exited without reaping it. WNOWAIT
// leaves the zombie for cmd.Wait to collect, so the pid, which is also the
// process group id, cannot be reused before the caller clears it.
func awaitExit(pid int, _ io.Reader) error {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		if err == unix.EINTR {
			continue
		}
		return err
	}
}
