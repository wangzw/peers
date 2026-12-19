package peers

import (
	"testing"
	"time"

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

// TestStateEqualComparesSenderField checks that stateEqual treats two states
// as different when only their sender fields differ.
func TestStateEqualComparesSenderField(t *testing.T) {
	a := State{
		Phase:         Registered,
		AgentID:       "agent-1",
		Address:       "bot@hostB",
		UniqueAddress: "bot[1]@fp",
		AutoJoin:      true,
		SenderField:   "bot@hostB#111111111111",
	}
	if !stateEqual(a, a) {
		t.Fatal("stateEqual reports a state different from itself")
	}
	b := a
	b.SenderField = "bot@hostB#222222222222"
	if stateEqual(a, b) {
		t.Fatalf("stateEqual(%+v, %+v) = true, want false", a, b)
	}
}

// TestStateEqualComparesSessionScanInterval checks that stateEqual treats two
// states as different when only their session scan intervals differ.
func TestStateEqualComparesSessionScanInterval(t *testing.T) {
	a := State{
		Phase:               Registered,
		AgentID:             "agent-1",
		Address:             "bot@hostB",
		UniqueAddress:       "bot[1]@fp",
		AutoJoin:            true,
		SenderField:         "bot@hostB#111111111111",
		SessionScanInterval: 30 * time.Second,
	}
	if !stateEqual(a, a) {
		t.Fatal("stateEqual reports a state different from itself")
	}
	b := a
	b.SessionScanInterval = 0
	if stateEqual(a, b) {
		t.Fatalf("stateEqual(%+v, %+v) = true, want false", a, b)
	}
	c := a
	c.SessionScanInterval = 5 * time.Second
	if stateEqual(a, c) {
		t.Fatalf("stateEqual(%+v, %+v) = true, want false", a, c)
	}
}
