//go:build peers_testenv

package broker

import (
	"context"
	"os"
	"time"
)

// testHoldEmbeddedStartEnv names the file whose existence ends the hold of an
// embedded Broker's startup, so an end-to-end test can make a tool call arrive
// before the Broker is served.
const testHoldEmbeddedStartEnv = "PEERS_TEST_EMBEDDED_START_HOLD"

// embeddedStartHoldPollInterval is how often the hold checks whether its file
// exists.
const embeddedStartHoldPollInterval = 10 * time.Millisecond

// holdEmbeddedStart waits while testHoldEmbeddedStartEnv names a path that does
// not exist. An unset or empty variable returns true at once. It returns false
// when ctx ends before the path exists.
func holdEmbeddedStart(ctx context.Context) bool {
	path := os.Getenv(testHoldEmbeddedStartEnv)
	if path == "" {
		return true
	}
	ticker := time.NewTicker(embeddedStartHoldPollInterval)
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
