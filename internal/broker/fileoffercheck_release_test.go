//go:build !peers_testenv

package broker

import "testing"

// TestOfferCheckHookAbsent checks that a release build ignores
// PEERS_TEST_NO_OFFER_CHECK.
func TestOfferCheckHookAbsent(t *testing.T) {
	t.Setenv("PEERS_TEST_NO_OFFER_CHECK", "1")
	if skipOfferCheckToLocalAgents() {
		t.Fatal("a release build skipped the offer check")
	}
}
