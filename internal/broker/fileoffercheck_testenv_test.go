//go:build peers_testenv

package broker

import "testing"

// TestOfferCheckHook checks that PEERS_TEST_NO_OFFER_CHECK turns the offer check
// off for offers delivered to local agents.
func TestOfferCheckHook(t *testing.T) {
	t.Setenv(testNoOfferCheckEnv, "1")
	if !skipOfferCheckToLocalAgents() {
		t.Fatal("skipOfferCheckToLocalAgents = false with the hook set")
	}
	t.Setenv(testNoOfferCheckEnv, "")
	if skipOfferCheckToLocalAgents() {
		t.Fatal("skipOfferCheckToLocalAgents = true without the hook")
	}
}
