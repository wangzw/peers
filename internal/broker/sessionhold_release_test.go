//go:build !peers_testenv

package broker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestHoldSessionMemoryReturnsAtOnceInReleaseBuild checks that a release build
// returns at once and ignores PEERS_TEST_HOLD_SESSION_MEMORY even when it names
// an existing file.
func TestHoldSessionMemoryReturnsAtOnceInReleaseBuild(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hold")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("write hold file: %v", err)
	}
	t.Setenv("PEERS_TEST_HOLD_SESSION_MEMORY", path)

	done := make(chan struct{})
	go func() {
		holdSessionMemory(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("holdSessionMemory blocked in a release build")
	}
}
