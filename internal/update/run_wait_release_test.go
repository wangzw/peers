//go:build !peers_testenv

package update

import "testing"

// TestUpdateWaitIgnoresTestOverrideInReleaseBuild checks that a release build
// ignores PEERS_TEST_UPDATE_WAIT even when it is set.
func TestUpdateWaitIgnoresTestOverrideInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_UPDATE_WAIT", "1ms")
	if got := defaultUpdateWaitDuration(); got != defaultUpdateWait {
		t.Fatalf("defaultUpdateWaitDuration() = %v, want the release default %v", got, defaultUpdateWait)
	}
}
