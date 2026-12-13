//go:build !peers_testenv

package broker

// skipOfferCheckToLocalAgents is always false in a release build; only a
// peers_testenv build can skip the check, through PEERS_TEST_NO_OFFER_CHECK.
func skipOfferCheckToLocalAgents() bool {
	return false
}
