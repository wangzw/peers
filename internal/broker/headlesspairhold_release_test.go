//go:build !peers_testenv

package broker

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// TestHeadlessPairHoldReturnsAtOnceInReleaseBuild checks that a release build
// returns from holdHeadlessPairing at once even with PEERS_TEST_HEADLESS_PAIR_HOLD
// set to a missing path.
func TestHeadlessPairHoldReturnsAtOnceInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_HEADLESS_PAIR_HOLD", filepath.Join(t.TempDir(), "hold"))

	done := make(chan bool, 1)
	go func() {
		done <- holdHeadlessPairing(context.Background())
	}()
	select {
	case ok := <-done:
		if !ok {
			t.Error("holdHeadlessPairing = false in a release build, want true")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("holdHeadlessPairing waited in a release build")
	}
}
