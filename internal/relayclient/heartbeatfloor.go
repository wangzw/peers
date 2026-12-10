//go:build !peers_testenv

package relayclient

import "time"

// defaultHeartbeatFloor is the least interval a Broker keeps between keepalives
// and between its checks for a silent registration, whatever a relay states; a
// relay's smaller heartbeat is raised to it.
const defaultHeartbeatFloor = 5 * time.Second

// relayHeartbeatFloor returns the least keepalive interval; a release build uses
// defaultHeartbeatFloor and a peers_testenv build may shorten it.
func relayHeartbeatFloor() time.Duration {
	return defaultHeartbeatFloor
}
