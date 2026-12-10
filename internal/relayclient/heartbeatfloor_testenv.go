//go:build peers_testenv

package relayclient

import (
	"os"
	"time"
)

// defaultHeartbeatFloor is the least interval a Broker keeps between keepalives
// and between its checks for a silent registration, whatever a relay states; a
// relay's smaller heartbeat is raised to it.
const defaultHeartbeatFloor = 5 * time.Second

// testRelayHeartbeatFloorEnv names the test-build variable that shortens the
// least keepalive interval, so an end-to-end test observes a short relay
// heartbeat instead of the release five seconds.
const testRelayHeartbeatFloorEnv = "PEERS_TEST_RELAY_CLIENT_HEARTBEAT_FLOOR"

// relayHeartbeatFloor returns the least keepalive interval: the positive Go
// duration in testRelayHeartbeatFloorEnv, or defaultHeartbeatFloor when it is
// unset, unparsable or non-positive.
func relayHeartbeatFloor() time.Duration {
	if d, err := time.ParseDuration(os.Getenv(testRelayHeartbeatFloorEnv)); err == nil && d > 0 {
		return d
	}
	return defaultHeartbeatFloor
}
