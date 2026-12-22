//go:build peers_testenv

package broker

import (
	"context"
	"os"
	"time"
)

// testHoldHeadlessPairEnv names the file whose existence ends the hold of an
// embedded Broker's headless pairing attempt before its Connect call, so an
// end-to-end test can order the attempt around tool calls.
const testHoldHeadlessPairEnv = "PEERS_TEST_HEADLESS_PAIR_HOLD"

// headlessPairHoldPollInterval is how often the hold checks whether its file
// exists.
const headlessPairHoldPollInterval = 10 * time.Millisecond

// holdHeadlessPairing waits while testHoldHeadlessPairEnv names a path that does
// not exist. An unset or empty variable returns true at once. It returns false
// when ctx ends before the path exists.
func holdHeadlessPairing(ctx context.Context) bool {
	path := os.Getenv(testHoldHeadlessPairEnv)
	if path == "" {
		return true
	}
	ticker := time.NewTicker(headlessPairHoldPollInterval)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}
