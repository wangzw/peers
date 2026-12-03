//go:build !peers_testenv

package update

import "time"

// defaultUpdateWaitDuration returns how long a restarted service has to report
// the new version. Release builds always wait the fixed default; peers_testenv
// builds may shorten it.
func defaultUpdateWaitDuration() time.Duration {
	return defaultUpdateWait
}
