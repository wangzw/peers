//go:build darwin

package main

import (
	"syscall"
	"testing"
)

// checkSigstubPlatformSignals checks that the set includes the signals only
// Darwin defines.
func checkSigstubPlatformSignals(t *testing.T, have map[syscall.Signal]bool) {
	t.Helper()
	if !have[syscall.SIGEMT] {
		t.Errorf("signal set does not include %s", signalName(syscall.SIGEMT))
	}
}
