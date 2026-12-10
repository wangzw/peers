//go:build !peers_testenv

package relayclient

import (
	"testing"
	"time"
)

// TestRelayHeartbeatFloorIgnoresTestOverrideInReleaseBuild checks that a release
// build keeps the five-second floor even when the variable is set.
func TestRelayHeartbeatFloorIgnoresTestOverrideInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_RELAY_CLIENT_HEARTBEAT_FLOOR", "500ms")
	if got, want := relayHeartbeatFloor(), 5*time.Second; got != want {
		t.Fatalf("relayHeartbeatFloor() = %v in a release build, want %v", got, want)
	}
}
