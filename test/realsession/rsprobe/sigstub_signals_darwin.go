//go:build darwin

package main

import (
	"os"
	"syscall"
)

// sigstubPlatformSignals returns the catchable signals only Darwin defines.
// SIGEMT defaults to terminating the process; SIGINFO is left out because its
// default action is to ignore it.
func sigstubPlatformSignals() []os.Signal {
	return []os.Signal{syscall.SIGEMT}
}
