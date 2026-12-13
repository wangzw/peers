//go:build peers_testenv

package broker

import (
	"os"
	"strconv"
	"time"
)

// testTombstoneRetentionEnv shortens the hour an ended offer's tombstone is
// kept, so an end-to-end case need not wait an hour.
const testTombstoneRetentionEnv = "PEERS_TEST_OFFER_TOMBSTONE_RETENTION"

// testOfferTotalCapEnv replaces the Broker's total of open offers.
const testOfferTotalCapEnv = "PEERS_TEST_OFFER_TOTAL_CAP"

// testNoIncomingOfferCapsEnv makes the receiving side apply no cap on incoming
// offers, so the sending side's own cap is the one a test observes.
const testNoIncomingOfferCapsEnv = "PEERS_TEST_NO_INCOMING_OFFER_CAPS"

// tombstoneRetention returns a positive duration from
// testTombstoneRetentionEnv, or the default hour.
func tombstoneRetention() time.Duration {
	d, err := time.ParseDuration(os.Getenv(testTombstoneRetentionEnv))
	if err != nil || d <= 0 {
		return defaultTombstoneRetention
	}
	return d
}

// offerTotalCap returns a positive number from testOfferTotalCapEnv, or the
// default 4096.
func offerTotalCap() int {
	n, err := strconv.Atoi(os.Getenv(testOfferTotalCapEnv))
	if err != nil || n <= 0 {
		return maxOffersTotal
	}
	return n
}

// noIncomingOfferCaps reports whether testNoIncomingOfferCapsEnv is "1".
func noIncomingOfferCaps() bool {
	return os.Getenv(testNoIncomingOfferCapsEnv) == "1"
}
