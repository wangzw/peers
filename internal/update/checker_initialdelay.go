//go:build !peers_testenv

package update

import "time"

// checkInitialDelay returns the wait before the first periodic update check.
// Release builds wait one minute; peers_testenv builds may shorten it.
func checkInitialDelay() time.Duration {
	return time.Minute
}
