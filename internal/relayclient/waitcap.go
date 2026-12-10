//go:build !peers_testenv

package relayclient

import "time"

// defaultRelayWaitCap is the most a wait the relay states may delay the Broker.
// It serves registration, probe and dial waits alike, REQ-relay-106.
const defaultRelayWaitCap = 10 * time.Minute

// relayWaitCap returns the cap on a wait the relay states; a release build uses
// defaultRelayWaitCap and a peers_testenv build may shorten it.
func relayWaitCap() time.Duration {
	return defaultRelayWaitCap
}

// relayWaitCapText returns how a detail names the cap.
func relayWaitCapText() string {
	return "10 minutes"
}
