//go:build !peers_testenv

package relay

// newRelayTimeScale returns nil: a release build has no test-build seam that
// divides the durations a relay engine measures in real time, so every duration
// stays as the release constants and configuration values set it.
func newRelayTimeScale() timeScaler { return nil }
