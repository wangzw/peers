//go:build peers_testenv

package relay

import (
	"fmt"
	"os"
	"strconv"
)

// relayMemoryAvailableEnv names the test-build variable that replaces the
// memory available to the relay.
const relayMemoryAvailableEnv = "PEERS_TEST_RELAY_MEMORY_AVAILABLE"

// testMemoryOverride returns the memory the test-build variable names, or
// reports that it sets no override.
func testMemoryOverride() (int64, string, bool, error) {
	value := os.Getenv(relayMemoryAvailableEnv)
	if value == "" {
		return 0, "", false, nil
	}
	if value == "unknown" {
		return 0, "", true, fmt.Errorf("%s is unknown", relayMemoryAvailableEnv)
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 1 {
		return 0, "", true, fmt.Errorf("%s is not a byte count", relayMemoryAvailableEnv)
	}
	return n, "system", true, nil
}
