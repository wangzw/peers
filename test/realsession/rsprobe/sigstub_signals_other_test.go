//go:build !linux && !darwin

package main

import (
	"syscall"
	"testing"
)

// checkSigstubPlatformSignals checks nothing on this platform.
func checkSigstubPlatformSignals(*testing.T, map[syscall.Signal]bool) {}
