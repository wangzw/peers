//go:build !peers_testenv

package broker

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// TestEmbeddedStartHoldReturnsAtOnceInReleaseBuild checks that a release build
// returns from holdEmbeddedStart at once even with PEERS_TEST_EMBEDDED_START_HOLD
// set to a missing path.
func TestEmbeddedStartHoldReturnsAtOnceInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_EMBEDDED_START_HOLD", filepath.Join(t.TempDir(), "hold"))

	done := make(chan bool, 1)
	go func() {
		done <- holdEmbeddedStart(context.Background())
	}()
	select {
	case ok := <-done:
		if !ok {
			t.Error("holdEmbeddedStart = false in a release build, want true")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("holdEmbeddedStart waited in a release build")
	}
}
