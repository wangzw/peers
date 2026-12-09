//go:build !peers_testenv

package relayclient

import "time"

// defaultProbeInterval is how often a record refreshes GET /v2/me while not
// halted.
const defaultProbeInterval = 5 * time.Minute

// relayProbeInterval returns the interval between GET /v2/me refreshes; a
// release build uses defaultProbeInterval and a peers_testenv build may override
// it.
func relayProbeInterval() time.Duration {
	return defaultProbeInterval
}
