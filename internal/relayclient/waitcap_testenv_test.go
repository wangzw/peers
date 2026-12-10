//go:build peers_testenv

package relayclient

import (
	"testing"
	"time"
)

// TestRelayWaitCapUsesTestOverride checks that a peers_testenv build reads
// PEERS_TEST_RELAY_CLIENT_WAIT_CAP as a Go duration and names it in the detail.
func TestRelayWaitCapUsesTestOverride(t *testing.T) {
	t.Setenv(testRelayWaitCapEnv, "5s")
	if got, want := relayWaitCap(), 5*time.Second; got != want {
		t.Fatalf("relayWaitCap() = %v with the override, want %v", got, want)
	}
	if got, want := relayWaitCapText(), "5s"; got != want {
		t.Fatalf("relayWaitCapText() = %q with the override, want %q", got, want)
	}
}

// TestRelayWaitCapFallsBackWhenInvalid checks that an unset, unparsable or
// non-positive variable keeps the ten-minute cap and its release wording.
func TestRelayWaitCapFallsBackWhenInvalid(t *testing.T) {
	for _, value := range []string{"", "abc", "0", "-1s"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(testRelayWaitCapEnv, value)
			if got, want := relayWaitCap(), defaultRelayWaitCap; got != want {
				t.Fatalf("relayWaitCap() = %v for %q, want %v", got, value, want)
			}
			if got, want := relayWaitCapText(), "10 minutes"; got != want {
				t.Fatalf("relayWaitCapText() = %q for %q, want %q", got, value, want)
			}
		})
	}
}
