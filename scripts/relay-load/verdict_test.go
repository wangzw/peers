package main

import "testing"

// TestHoldVerdictRSSBound checks the hold run's memory bound: a peak below it
// keeps the run favourable and a peak above it turns the verdict adverse. The
// cases bracket the version 2 measurement of 2026-12-07, whose peak was 1.2 GiB
// with 10,000 registrations, each holding two connections.
func TestHoldVerdictRSSBound(t *testing.T) {
	cases := []struct {
		name string
		rss  uint64
		want bool
	}{
		{"1.4 GiB stays favourable", 1434 << 20, true}, // 1434 MiB is 1.4 GiB
		{"1.6 GiB is adverse", 1639 << 20, false},      // 1639 MiB is 1.6 GiB
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := holdVerdict(10000, 10000, 0, tc.rss, 0.62)
			if got != tc.want {
				t.Errorf("holdVerdict(peakRSS %d) = %v, want %v", tc.rss, got, tc.want)
			}
		})
	}
}
