package localpb

import (
	"testing"
	"time"
)

// TestParsePairingKeyLifetime checks the accepted values and the exact text of
// every refusal.
func TestParsePairingKeyLifetime(t *testing.T) {
	wantErr := "want " + PairingKeyLifetimeRule
	accepted := []struct {
		in   string
		want time.Duration
	}{
		{"1s", time.Second},
		{"30m", 30 * time.Minute},
		{"24h", 24 * time.Hour},
	}
	for _, tc := range accepted {
		got, err := ParsePairingKeyLifetime(tc.in)
		if err != nil {
			t.Errorf("ParsePairingKeyLifetime(%q) error = %v, want none", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParsePairingKeyLifetime(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}

	for _, in := range []string{"0s", "-1m", "24h1s", "24h0m0.000000001s", "abc", ""} {
		got, err := ParsePairingKeyLifetime(in)
		if err == nil {
			t.Errorf("ParsePairingKeyLifetime(%q) = %v, want a refusal", in, got)
			continue
		}
		if err.Error() != wantErr {
			t.Errorf("ParsePairingKeyLifetime(%q) error = %q, want %q", in, err.Error(), wantErr)
		}
		if got != 0 {
			t.Errorf("ParsePairingKeyLifetime(%q) returned %v with the refusal, want 0", in, got)
		}
	}
}

// TestValidPairingKeyLifetime checks the bounds: only values greater than zero
// and at most the maximum are accepted.
func TestValidPairingKeyLifetime(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want bool
	}{
		{0, false},
		{-time.Nanosecond, false},
		{time.Nanosecond, true},
		{MaxPairingKeyLifetime - time.Nanosecond, true},
		{MaxPairingKeyLifetime, true},
		{MaxPairingKeyLifetime + time.Nanosecond, false},
	}
	for _, tc := range cases {
		if got := ValidPairingKeyLifetime(tc.in); got != tc.want {
			t.Errorf("ValidPairingKeyLifetime(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}
