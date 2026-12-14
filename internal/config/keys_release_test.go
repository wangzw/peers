//go:build !peers_testenv

package config

import "testing"

// TestAcceptFromMinPrefixHookIgnoredInReleaseBuild checks that a release build
// keeps 12 as the shortest fingerprint prefix even when the test variable is set.
func TestAcceptFromMinPrefixHookIgnoredInReleaseBuild(t *testing.T) {
	t.Setenv("PEERS_TEST_ACCEPT_FROM_MIN_PREFIX", "2")
	if acceptFromMinPrefix != 12 {
		t.Fatalf("acceptFromMinPrefix = %d, want 12", acceptFromMinPrefix)
	}
	if err := checkAcceptFromEntry("*@ab"); err == nil {
		t.Error("a 2-digit prefix passed the form check in a release build")
	}
}
