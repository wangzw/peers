//go:build !peers_testenv

package relay

// defaultClock returns the relay engine's clock: a release build has no
// test-build clock offset injection and uses the system clock unchanged.
func defaultClock() Clock { return SystemClock() }
