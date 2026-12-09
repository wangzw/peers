//go:build !peers_testenv

package relayclient

import (
	"testing"
	"time"
)

// TestRelayProbeIntervalIgnoresTestOverrideInReleaseBuild checks that a release
// build keeps the five-minute probe interval.
func TestRelayProbeIntervalIgnoresTestOverrideInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_RELAY_CLIENT_PROBE_INTERVAL", "1s")
	if got, want := relayProbeInterval(), 5*time.Minute; got != want {
		t.Fatalf("relayProbeInterval() = %v in a release build, want %v", got, want)
	}
}
