//go:build peers_testenv

package link

import (
	"os"
	"strconv"
)

const testLinkWaitDivisorEnv = "PEERS_TEST_LINK_WAIT_DIVISOR"

// linkWaitDivisor reads testLinkWaitDivisorEnv and returns it when it is a
// decimal integer of at least 2; otherwise the test build divides nothing.
func linkWaitDivisor() int {
	d, err := strconv.Atoi(os.Getenv(testLinkWaitDivisorEnv))
	if err != nil || d < 2 {
		return 1
	}
	return d
}
