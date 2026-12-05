//go:build !linux

package node

import "syscall"

func setDeathSignal(*syscall.SysProcAttr) {}

// restrictCoreDumps does nothing outside Linux, which has no prlimit to lower
// another process's core size limit.
func restrictCoreDumps(int) error { return nil }
