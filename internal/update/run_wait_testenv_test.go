//go:build peers_testenv

package update

import (
	"testing"
	"time"
)

// TestUpdateWaitUsesTestOverride checks that a peers_testenv build reads the
// override as a Go duration.
func TestUpdateWaitUsesTestOverride(t *testing.T) {
	t.Setenv(testUpdateWaitEnv, "3s")
	if got, want := defaultUpdateWaitDuration(), 3*time.Second; got != want {
		t.Fatalf("defaultUpdateWaitDuration() = %v with the override, want %v", got, want)
	}
}

// TestUpdateWaitFallsBackWhenInvalid checks that an unset, unparsable or
// non-positive override keeps the fixed default.
func TestUpdateWaitFallsBackWhenInvalid(t *testing.T) {
	for _, value := range []string{"", "not-a-duration", "5", "0s", "-1s"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(testUpdateWaitEnv, value)
			if got := defaultUpdateWaitDuration(); got != defaultUpdateWait {
				t.Fatalf("defaultUpdateWaitDuration() = %v for %q, want the default %v", got, value, defaultUpdateWait)
			}
		})
	}
}
