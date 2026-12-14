//go:build peers_testenv

package transfer

import (
	"os"
	"time"
)

// finishedRetention is the hour, or PEERS_TEST_FILE_FINISHED_RETENTION when it
// names a positive duration.
func finishedRetention() time.Duration {
	if d, err := time.ParseDuration(os.Getenv("PEERS_TEST_FILE_FINISHED_RETENTION")); err == nil && d > 0 {
		return d
	}
	return time.Hour
}
