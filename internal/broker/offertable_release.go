//go:build !peers_testenv

package broker

import "time"

// tombstoneRetention returns the hour an ended offer's tombstone is kept. Only a
// peers_testenv build can shorten it, through
// PEERS_TEST_OFFER_TOMBSTONE_RETENTION.
func tombstoneRetention() time.Duration {
	return defaultTombstoneRetention
}
