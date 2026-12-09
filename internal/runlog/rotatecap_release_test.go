//go:build !peers_testenv

package runlog

import "testing"

// TestRunLogCapIgnoresTestScaleInReleaseBuild checks that a release build keeps
// the 10 MiB cap even when the testenv scale variable is set.
func TestRunLogCapIgnoresTestScaleInReleaseBuild(t *testing.T) {
	// The constant lives in the testenv file, which this build excludes.
	t.Setenv("PEERS_TEST_LOG_SIZE_KIB", "1")
	if got, want := runLogCap(), int64(10<<20); got != want {
		t.Fatalf("runLogCap() = %d, want the release cap %d", got, want)
	}
}
