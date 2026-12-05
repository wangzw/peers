package relayserver

import "testing"

// TestDefaultLimits checks the default per-user limits.
func TestDefaultLimits(t *testing.T) {
	want := Limits{
		Registrations:           64,
		RelayedConnections:      32,
		ControlConnections:      0,
		AttemptsPerMinute:       600,
		DialsPerTargetPerMinute: 120,
		Bandwidth:               1048576,
		Quota:                   0,
		QuotaPeriod:             QuotaPeriodMonth,
	}
	if got := DefaultLimits(); got != want {
		t.Fatalf("DefaultLimits() = %+v, want %+v", got, want)
	}
}
