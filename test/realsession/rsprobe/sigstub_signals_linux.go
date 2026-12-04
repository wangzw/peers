//go:build linux

package main

import (
	"os"
	"syscall"
)

// sigstubPlatformSignals returns the catchable signals only Linux defines.
// SIGSTKFLT and SIGPWR both default to terminating the process.
func sigstubPlatformSignals() []os.Signal {
	return []os.Signal{syscall.SIGSTKFLT, syscall.SIGPWR}
}
