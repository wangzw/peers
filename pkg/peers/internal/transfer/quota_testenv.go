//go:build peers_testenv

package transfer

import (
	"os"
	"strconv"
)

// testAvailableBytes returns PEERS_TEST_FILE_AVAILABLE_BYTES when it names a
// number of bytes.
func testAvailableBytes() (uint64, bool) {
	value := os.Getenv("PEERS_TEST_FILE_AVAILABLE_BYTES")
	if value == "" {
		return 0, false
	}
	bytes, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, false
	}
	return bytes, true
}
