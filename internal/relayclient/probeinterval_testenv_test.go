//go:build peers_testenv

package relayclient

import (
	"testing"
	"time"
)

// TestRelayProbeIntervalUsesTestOverride checks that a peers_testenv build reads
// PEERS_TEST_RELAY_CLIENT_PROBE_INTERVAL as a Go duration.
func TestRelayProbeIntervalUsesTestOverride(t *testing.T) {
	t.Setenv(testRelayClientProbeIntervalEnv, "5s")
	if got, want := relayProbeInterval(), 5*time.Second; got != want {
		t.Fatalf("relayProbeInterval() = %v with the override, want %v", got, want)
	}
}

// TestRelayProbeIntervalFallsBackWhenInvalid checks that an unset, unparsable or
// non-positive PEERS_TEST_RELAY_CLIENT_PROBE_INTERVAL keeps five minutes.
func TestRelayProbeIntervalFallsBackWhenInvalid(t *testing.T) {
	for _, value := range []string{"", "abc", "0", "-1s"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(testRelayClientProbeIntervalEnv, value)
			if got, want := relayProbeInterval(), 5*time.Minute; got != want {
				t.Fatalf("relayProbeInterval() = %v for %q, want %v", got, value, want)
			}
		})
	}
}
