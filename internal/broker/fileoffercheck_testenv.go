//go:build peers_testenv

package broker

import "os"

// testNoOfferCheckEnv makes a receiving Broker skip the offer check on the
// offers it delivers to its local agents.
const testNoOfferCheckEnv = "PEERS_TEST_NO_OFFER_CHECK"

// skipOfferCheckToLocalAgents reports whether the offer check is turned off for
// offers delivered to local agents.
func skipOfferCheckToLocalAgents() bool {
	return os.Getenv(testNoOfferCheckEnv) == "1"
}
