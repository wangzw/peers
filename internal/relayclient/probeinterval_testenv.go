//go:build peers_testenv

package relayclient

import (
	"os"
	"time"
)

// defaultProbeInterval is how often a record refreshes GET /v2/me while not
// halted.
const defaultProbeInterval = 5 * time.Minute

const testRelayClientProbeIntervalEnv = "PEERS_TEST_RELAY_CLIENT_PROBE_INTERVAL"

// relayProbeInterval reads testRelayClientProbeIntervalEnv and falls back to
// defaultProbeInterval when it is unset, unparsable or non-positive.
func relayProbeInterval() time.Duration {
	d, err := time.ParseDuration(os.Getenv(testRelayClientProbeIntervalEnv))
	if err != nil || d <= 0 {
		return defaultProbeInterval
	}
	return d
}
