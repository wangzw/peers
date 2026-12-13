package relay

import (
	"testing"
	"time"
)

type ledgerSource struct {
	limits map[string]Limits
}

func (s *ledgerSource) LimitsFor(user string) Limits {
	return s.limits[user]
}

// TestNewLedger checks that a new ledger reads its limit source and relay caps.
func TestNewLedger(t *testing.T) {
	c := newFakeClock(time.Unix(0, 0))
	src := &ledgerSource{limits: map[string]Limits{"alice": {Registrations: 1}}}
	l := newLedger(c)
	l.setLimits(src)
	l.setRelayLimits(12, 34)
	if l.maxRelayedConnections != 12 || l.relayBandwidth != 34 {
		t.Fatalf("relay limits = %d, %d; want 12, 34", l.maxRelayedConnections, l.relayBandwidth)
	}
	if got := l.limitsFor("alice").Registrations; got != 1 {
		t.Fatalf("limitsFor(alice).Registrations = %d, want 1", got)
	}
}

// TestLedgerLimitsForReadingRule checks that limitsFor derives control
// connections and replaces non-positive fields.
func TestLedgerLimitsForReadingRule(t *testing.T) {
	src := &ledgerSource{limits: map[string]Limits{
		"defaults": {},
		"partial":  {Registrations: 10},
		"negative": {
			Registrations:           -1,
			RelayedConnections:      0,
			ControlConnections:      -1,
			AttemptsPerMinute:       -3,
			DialsPerTargetPerMinute: 0,
			Bandwidth:               -5,
			Quota:                   -7,
			QuotaPeriod:             "year",
		},
		"explicit": {
			Registrations:           5,
			RelayedConnections:      3,
			ControlConnections:      9,
			AttemptsPerMinute:       7,
			DialsPerTargetPerMinute: 2,
			Bandwidth:               100,
			Quota:                   1000,
			QuotaPeriod:             QuotaPeriodWeek,
		},
	}}
	l := newLedger(newFakeClock(time.Unix(0, 0)))
	l.setLimits(src)

	tests := []struct {
		user string
		want Limits
	}{
		{"defaults", Limits{64, 32, 256, 600, 120, 1048576, 1048576, 524288, 0, QuotaPeriodMonth}},
		{"partial", Limits{10, 32, 40, 600, 120, 1048576, 1048576, 524288, 0, QuotaPeriodMonth}},
		{"negative", Limits{64, 32, 256, 600, 120, 1048576, 1048576, 524288, 0, QuotaPeriodMonth}},
		{"explicit", Limits{5, 3, 9, 7, 2, 100, 1048576, 524288, 1000, QuotaPeriodWeek}},
	}
	for _, tt := range tests {
		if got := l.limitsFor(tt.user); got != tt.want {
			t.Errorf("limitsFor(%q) = %+v, want %+v", tt.user, got, tt.want)
		}
	}
}

// TestLedgerLimitsForFollowsSource checks that a replaced source and changed
// values apply to the next read.
func TestLedgerLimitsForFollowsSource(t *testing.T) {
	c := newFakeClock(time.Unix(0, 0))
	first := &ledgerSource{limits: map[string]Limits{"alice": {Registrations: 2}}}
	l := newLedger(c)
	l.setLimits(first)
	if got := l.limitsFor("alice").ControlConnections; got != 8 {
		t.Fatalf("ControlConnections = %d, want 8", got)
	}

	first.limits["alice"] = Limits{Registrations: 3}
	if got := l.limitsFor("alice").ControlConnections; got != 12 {
		t.Fatalf("ControlConnections after change = %d, want 12", got)
	}

	second := &ledgerSource{limits: map[string]Limits{"alice": {Registrations: 4}}}
	l.setLimits(second)
	if got := l.limitsFor("alice").ControlConnections; got != 16 {
		t.Fatalf("ControlConnections after replacing the source = %d, want 16", got)
	}
}
