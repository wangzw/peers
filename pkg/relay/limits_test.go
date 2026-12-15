package relay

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
		LinkConnectionBandwidth: 1048576,
		FileConnectionBandwidth: 524288,
		Quota:                   0,
		QuotaPeriod:             QuotaPeriodMonth,
	}
	if got := DefaultLimits(); got != want {
		t.Fatalf("DefaultLimits() = %+v, want %+v", got, want)
	}
}

// TestLimitsResolvedPerConnectionBandwidth checks that a per-connection
// bandwidth below 1 becomes its default and a positive one is kept.
func TestLimitsResolvedPerConnectionBandwidth(t *testing.T) {
	d := DefaultLimits()
	got := Limits{LinkConnectionBandwidth: 0, FileConnectionBandwidth: -5}.resolved()
	if got.LinkConnectionBandwidth != d.LinkConnectionBandwidth || got.FileConnectionBandwidth != d.FileConnectionBandwidth {
		t.Fatalf("resolved per-connection bandwidth = %d, %d; want the defaults %d, %d",
			got.LinkConnectionBandwidth, got.FileConnectionBandwidth, d.LinkConnectionBandwidth, d.FileConnectionBandwidth)
	}
	got = Limits{LinkConnectionBandwidth: 4096, FileConnectionBandwidth: 2048}.resolved()
	if got.LinkConnectionBandwidth != 4096 || got.FileConnectionBandwidth != 2048 {
		t.Fatalf("resolved per-connection bandwidth = %d, %d; want 4096, 2048", got.LinkConnectionBandwidth, got.FileConnectionBandwidth)
	}
}

// TestLimitsResolvedQuota checks that a negative quota becomes zero, a positive
// one is kept and an unknown quota period becomes a month.
func TestLimitsResolvedQuota(t *testing.T) {
	got := Limits{Quota: -1, QuotaPeriod: "year"}.resolved()
	if got.Quota != 0 || got.QuotaPeriod != QuotaPeriodMonth {
		t.Fatalf("resolved negative quota = %d, %q; want 0, month", got.Quota, got.QuotaPeriod)
	}
	got = Limits{Quota: 10485760, QuotaPeriod: QuotaPeriodWeek}.resolved()
	if got.Quota != 10485760 || got.QuotaPeriod != QuotaPeriodWeek {
		t.Fatalf("resolved explicit quota = %d, %q; want 10485760, week", got.Quota, got.QuotaPeriod)
	}
	got = (Limits{}).resolved()
	if got.Quota != 0 || got.QuotaPeriod != QuotaPeriodMonth {
		t.Fatalf("resolved default quota = %d, %q; want 0, month", got.Quota, got.QuotaPeriod)
	}
}
