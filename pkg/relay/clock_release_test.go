//go:build !peers_testenv

package relay

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestDefaultClockReleaseIgnoresOffsetFile checks that a release build's
// default clock never applies the test-build clock offset even when the
// variable is set in the environment.
func TestDefaultClockReleaseIgnoresOffsetFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "offset")
	if err := os.WriteFile(path, []byte("24h"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PEERS_TEST_RELAY_CLOCK_OFFSET_FILE", path)
	before := time.Now()
	got := defaultClock().Now()
	if got.Before(before.Add(-time.Second)) || got.After(before.Add(time.Second)) {
		t.Fatalf("release defaultClock Now = %v, want about %v", got, before)
	}
}
