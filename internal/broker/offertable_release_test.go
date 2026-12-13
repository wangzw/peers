//go:build !peers_testenv

package broker

import "testing"

// TestOfferTableTombstoneHookAbsent checks that a release build ignores
// PEERS_TEST_OFFER_TOMBSTONE_RETENTION.
func TestOfferTableTombstoneHookAbsent(t *testing.T) {
	t.Setenv("PEERS_TEST_OFFER_TOMBSTONE_RETENTION", "10ms")
	if got := tombstoneRetention(); got != defaultTombstoneRetention {
		t.Fatalf("tombstoneRetention = %v, want the default hour", got)
	}
}
