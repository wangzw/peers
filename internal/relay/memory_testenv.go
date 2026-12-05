//go:build peers_testenv

package relay

import "errors"

// relayMemoryAvailableEnv names the test-build variable that replaces the
// memory available to the relay.
const relayMemoryAvailableEnv = "PEERS_TEST_RELAY_MEMORY_AVAILABLE"

// testMemoryOverride returns the memory the test-build variable names, or
// reports that it sets no override.
func testMemoryOverride() (int64, string, bool, error) {
	return 0, "", false, errors.New("not implemented")
}
