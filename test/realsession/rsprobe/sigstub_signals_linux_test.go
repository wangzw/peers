//go:build linux

package main

import (
	"syscall"
	"testing"
)

// checkSigstubPlatformSignals checks that the set includes the signals only
// Linux defines.
func checkSigstubPlatformSignals(t *testing.T, have map[syscall.Signal]bool) {
	t.Helper()
	for _, sig := range []syscall.Signal{syscall.SIGSTKFLT, syscall.SIGPWR} {
		if !have[sig] {
			t.Errorf("signal set does not include %s", signalName(sig))
		}
	}
}
