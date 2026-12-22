//go:build peers_testenv

package main

import (
	"context"
	"os"
	"time"
)

// waitDirHold waits, in a peers_testenv build, until the path named by
// PEERS_TEST_DIR_HOLD exists, so a test decides how long a command holds the
// persistence directory. An unset or empty variable returns at once.
func waitDirHold(ctx context.Context) error {
	hold := os.Getenv("PEERS_TEST_DIR_HOLD")
	if hold == "" {
		return nil
	}
	for {
		if _, err := os.Lstat(hold); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}
