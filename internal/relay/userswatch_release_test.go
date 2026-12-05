//go:build !peers_testenv

package relay

import "testing"

// TestUsersWatchInjectionRelease checks that a release build has no injection
// variable, whatever the environment holds.
func TestUsersWatchInjectionRelease(t *testing.T) {
	t.Setenv("PEERS_TEST_RELAY_USERS_WATCH", "fail")
	if got := usersWatchInjection(); got != "" {
		t.Errorf("usersWatchInjection() = %q in a release build, want empty", got)
	}
}
