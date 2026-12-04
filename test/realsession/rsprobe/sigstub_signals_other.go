//go:build !linux && !darwin

package main

import "os"

// sigstubPlatformSignals is empty on this platform.
func sigstubPlatformSignals() []os.Signal {
	return nil
}
