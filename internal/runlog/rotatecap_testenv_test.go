//go:build peers_testenv

package runlog

import "testing"

// TestRunLogCapUsesTestScale checks that a peers_testenv build reads the shared
// scale variable and falls back to 10 MiB without it.
func TestRunLogCapUsesTestScale(t *testing.T) {
	t.Setenv(testLogSizeKiB, "1")
	if got, want := runLogCap(), int64(10<<10); got != want {
		t.Fatalf("runLogCap() = %d with the scale on, want %d", got, want)
	}
	for _, value := range []string{"", "0", "true"} {
		t.Setenv(testLogSizeKiB, value)
		if got, want := runLogCap(), int64(10<<20); got != want {
			t.Fatalf("runLogCap() = %d for %q, want the default %d", got, value, want)
		}
	}
}
