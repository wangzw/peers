//go:build !peers_testenv

package relayclient

import (
	"testing"
	"time"
)

// TestRelayWaitCapIgnoresTestOverrideInReleaseBuild checks that a release build
// keeps the ten-minute cap and its wording even when the variable is set.
func TestRelayWaitCapIgnoresTestOverrideInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_RELAY_CLIENT_WAIT_CAP", "5s")
	if got, want := relayWaitCap(), 10*time.Minute; got != want {
		t.Fatalf("relayWaitCap() = %v in a release build, want %v", got, want)
	}
	if got, want := relayWaitCapText(), "10 minutes"; got != want {
		t.Fatalf("relayWaitCapText() = %q in a release build, want %q", got, want)
	}
}
