//go:build peers_testenv

package runlog

import "os"

// testLogSizeKiB, set to "1", scales the run-log cap down to 10 KiB in a
// peers_testenv build so an end-to-end test can rotate quickly. It is read only
// in that build.
const testLogSizeKiB = "PEERS_TEST_LOG_SIZE_KIB"

// runLogCap returns the size at which the run log rotates: 10 KiB when the
// testenv scale is on, otherwise 10 MiB.
func runLogCap() int64 {
	if os.Getenv(testLogSizeKiB) == "1" {
		return 10 << 10
	}
	return 10 << 20
}
