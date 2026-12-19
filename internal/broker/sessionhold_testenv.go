//go:build peers_testenv

package broker

import (
	"context"
	"os"
	"time"
)

// testHoldSessionMemoryEnv names the file whose existence holds a registration
// that carries a session memory, so an end-to-end test can order registrations
// around a Broker restart.
const testHoldSessionMemoryEnv = "PEERS_TEST_HOLD_SESSION_MEMORY"

// sessionHoldPollInterval is how often the hold checks whether its file is
// gone.
const sessionHoldPollInterval = 10 * time.Millisecond

// holdSessionMemory waits while testHoldSessionMemoryEnv names an existing
// file. An unset variable and a missing or unreadable path return at once. The
// wait returns early when ctx ends.
func holdSessionMemory(ctx context.Context) {
	path := os.Getenv(testHoldSessionMemoryEnv)
	if path == "" {
		return
	}
	if !holdPathExists(path) {
		return
	}
	ticker := time.NewTicker(sessionHoldPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !holdPathExists(path) {
				return
			}
		}
	}
}

func holdPathExists(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir()
}
