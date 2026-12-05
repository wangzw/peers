//go:build linux

package node

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// setDeathSignal makes the kernel kill the child when the process that started
// it dies, since a test binary killed by go test's timeout never runs its
// cleanup.
func setDeathSignal(attr *syscall.SysProcAttr) {
	attr.Pdeathsig = syscall.SIGKILL
}

// restrictCoreDumps sets pid's core size limit to zero, so a child that
// GOTRACEBACK=crash aborts writes no core file. Only the child changes; the
// test process keeps its own limit.
func restrictCoreDumps(pid int) error {
	return unix.Prlimit(pid, unix.RLIMIT_CORE, &unix.Rlimit{Cur: 0, Max: 0}, nil)
}
