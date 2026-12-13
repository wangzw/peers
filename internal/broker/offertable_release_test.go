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

// TestOfferTableTotalCapHookAbsent checks that a release build ignores
// PEERS_TEST_OFFER_TOTAL_CAP.
func TestOfferTableTotalCapHookAbsent(t *testing.T) {
	t.Setenv("PEERS_TEST_OFFER_TOTAL_CAP", "1")
	if got := offerTotalCap(); got != maxOffersTotal {
		t.Fatalf("offerTotalCap = %d, want the default %d", got, maxOffersTotal)
	}
}

// TestOfferTableNoIncomingCapsHookAbsent checks that a release build ignores
// PEERS_TEST_NO_INCOMING_OFFER_CAPS.
func TestOfferTableNoIncomingCapsHookAbsent(t *testing.T) {
	t.Setenv("PEERS_TEST_NO_INCOMING_OFFER_CAPS", "1")
	if noIncomingOfferCaps() {
		t.Fatal("a release build honoured PEERS_TEST_NO_INCOMING_OFFER_CAPS")
	}
}
