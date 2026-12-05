//go:build peers_testenv

package relay

import "testing"

// TestUsersWatchInjectionTestenv checks that the testenv build reads the
// injection variable.
func TestUsersWatchInjectionTestenv(t *testing.T) {
	cases := []struct {
		value string
		want  string
	}{
		{"silent", "silent"},
		{"fail", "fail"},
		{"", ""},
		{"other", "other"},
	}
	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv(usersWatchInjectionEnv, tc.value)
			if got := usersWatchInjection(); got != tc.want {
				t.Errorf("usersWatchInjection() = %q, want %q", got, tc.want)
			}
		})
	}
}
