package peers

import (
	"testing"

	"github.com/wangzw/peers/pkg/peers/localclient"
)

// TestStateErrorEqual checks that stateEqual treats two reasons as the same
// only when the fields the runtime varies match, including the ones the
// rendered text hides.
func TestStateErrorEqual(t *testing.T) {
	u := &localclient.Unavailable{Phase: localclient.PhaseNoBroker, Detail: "none"}
	cases := []struct {
		name string
		a, b error
		want bool
	}{
		{"both nil", nil, nil, true},
		{"one nil", nil, u, false},
		{"same unavailable", u, &localclient.Unavailable{Phase: localclient.PhaseNoBroker, Detail: "none"}, true},
		{"different unavailable", u, &localclient.Unavailable{Phase: localclient.PhaseNoBroker, Detail: "other"}, false},
		{"different remedy", u, &localclient.Unavailable{Phase: localclient.PhaseNoBroker, Detail: "none", Remedy: "restart"}, false},
		{"different type", u, &Error{Message: "none"}, false},
		{"same error", &Error{Code: CodeNotRegistered, Message: "m"}, &Error{Code: CodeNotRegistered, Message: "m"}, true},
		{"different error", &Error{Code: CodeNotRegistered, Message: "m"}, &Error{Code: CodeNotRegistered, Message: "n"}, false},
		{"different reason, same text", &Error{Code: CodeNotRegistered, Reason: "degraded", Message: "m"}, &Error{Code: CodeNotRegistered, Message: "m"}, false},
		{"same mismatch", &mismatchError{unavailable: u}, &mismatchError{unavailable: &localclient.Unavailable{Phase: localclient.PhaseNoBroker, Detail: "none"}}, true},
		{"different mismatch", &mismatchError{unavailable: u}, &mismatchError{unavailable: &localclient.Unavailable{Phase: localclient.PhaseUnavailable, Detail: "none"}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := errorEqual(tc.a, tc.b); got != tc.want {
				t.Fatalf("errorEqual(%v, %v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}
