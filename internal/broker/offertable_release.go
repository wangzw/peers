//go:build !peers_testenv

package broker

import "time"

// tombstoneRetention returns the hour an ended offer's tombstone is kept. Only a
// peers_testenv build can shorten it, through
// PEERS_TEST_OFFER_TOMBSTONE_RETENTION.
func tombstoneRetention() time.Duration {
	return defaultTombstoneRetention
}

// offerTotalCap returns the Broker's total of open offers; only a peers_testenv
// build can change it.
func offerTotalCap() int {
	return maxOffersTotal
}

// noIncomingOfferCaps reports whether the receiving side skips its caps on
// incoming offers; only a peers_testenv build can enable it.
func noIncomingOfferCaps() bool {
	return false
}
