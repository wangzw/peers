//go:build peers_testenv

package relayclient

import (
	"testing"
	"time"
)

// TestRelayHeartbeatFloorUsesTestOverride checks that a peers_testenv build
// reads PEERS_TEST_RELAY_CLIENT_HEARTBEAT_FLOOR as a Go duration.
func TestRelayHeartbeatFloorUsesTestOverride(t *testing.T) {
	t.Setenv(testRelayHeartbeatFloorEnv, "500ms")
	if got, want := relayHeartbeatFloor(), 500*time.Millisecond; got != want {
		t.Fatalf("relayHeartbeatFloor() = %v with the override, want %v", got, want)
	}
}

// TestRelayHeartbeatFloorFallsBackWhenInvalid checks that an unset, unparsable
// or non-positive variable keeps the five-second floor.
func TestRelayHeartbeatFloorFallsBackWhenInvalid(t *testing.T) {
	for _, value := range []string{"", "abc", "0", "-1s"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(testRelayHeartbeatFloorEnv, value)
			if got, want := relayHeartbeatFloor(), defaultHeartbeatFloor; got != want {
				t.Fatalf("relayHeartbeatFloor() = %v for %q, want %v", got, value, want)
			}
		})
	}
}
