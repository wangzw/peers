//go:build peers_testenv

package broker

import (
	"testing"
	"time"
)

// TestOfferTableTombstoneHook checks that PEERS_TEST_OFFER_TOMBSTONE_RETENTION
// shortens a tombstone's life.
func TestOfferTableTombstoneHook(t *testing.T) {
	t.Setenv(testTombstoneRetentionEnv, "10ms")
	if got := tombstoneRetention(); got != 10*time.Millisecond {
		t.Fatalf("tombstoneRetention = %v, want 10ms", got)
	}
	t.Setenv(testTombstoneRetentionEnv, "0s")
	if got := tombstoneRetention(); got != defaultTombstoneRetention {
		t.Fatalf("tombstoneRetention with a non-positive value = %v, want the default", got)
	}
}
