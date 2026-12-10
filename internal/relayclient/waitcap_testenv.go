//go:build peers_testenv

package relayclient

import (
	"os"
	"time"
)

// defaultRelayWaitCap is the most a wait the relay states may delay the Broker.
// It serves registration, probe and dial waits alike, REQ-relay-106.
const defaultRelayWaitCap = 10 * time.Minute

// testRelayWaitCapEnv names the test-build variable that shortens the cap a
// Broker puts on a wait a relay states, so an end-to-end test waits seconds
// instead of the release ten minutes.
const testRelayWaitCapEnv = "PEERS_TEST_RELAY_CLIENT_WAIT_CAP"

// relayWaitCap returns the cap on a wait the relay states: the positive Go
// duration in testRelayWaitCapEnv, or defaultRelayWaitCap when it is unset,
// unparsable or non-positive.
func relayWaitCap() time.Duration {
	if d, err := time.ParseDuration(os.Getenv(testRelayWaitCapEnv)); err == nil && d > 0 {
		return d
	}
	return defaultRelayWaitCap
}

// relayWaitCapText returns how a detail names the cap; with the variable unset
// it is the release wording.
func relayWaitCapText() string {
	if d := relayWaitCap(); d != defaultRelayWaitCap {
		return d.String()
	}
	return "10 minutes"
}
