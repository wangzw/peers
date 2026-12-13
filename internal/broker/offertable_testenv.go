//go:build peers_testenv

package broker

import (
	"os"
	"time"
)

// testTombstoneRetentionEnv shortens the hour an ended offer's tombstone is
// kept, so an end-to-end case need not wait an hour.
const testTombstoneRetentionEnv = "PEERS_TEST_OFFER_TOMBSTONE_RETENTION"

// tombstoneRetention returns a positive duration from
// testTombstoneRetentionEnv, or the default hour.
func tombstoneRetention() time.Duration {
	d, err := time.ParseDuration(os.Getenv(testTombstoneRetentionEnv))
	if err != nil || d <= 0 {
		return defaultTombstoneRetention
	}
	return d
}
