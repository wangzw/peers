//go:build peers_testenv

package update

import (
	"os"
	"time"
)

const testUpdateWaitEnv = "PEERS_TEST_UPDATE_WAIT"

// defaultUpdateWaitDuration returns how long a restarted service has to report
// the new version, overridden by testUpdateWaitEnv in a peers_testenv build. An
// unset, unparsable or non-positive value keeps the fixed default.
func defaultUpdateWaitDuration() time.Duration {
	d, err := time.ParseDuration(os.Getenv(testUpdateWaitEnv))
	if err != nil || d <= 0 {
		return defaultUpdateWait
	}
	return d
}
