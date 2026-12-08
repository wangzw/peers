package pairing

import (
	"testing"
)

// TestNonCanonicalNumericHost distinguishes inet_aton numeric spellings from
// host names that merely contain digits or hexadecimal letters.
func TestNonCanonicalNumericHost(t *testing.T) {
	t.Parallel()
	cases := []struct {
		host string
		want bool
	}{
		{"203.0.113.05", true},
		{"0313.0.113.5", true},
		{"3405803781", true},
		{"0xcb007105", true},
		{"203.0.29445", true},
		{"1.2", true},
		{"203.0.113.5", false},
		{"dead.beef", false},
		{"cafe.1234", false},
		{"host1.example", false},
		{"1e5.example", false},
		{"0xg.example", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := nonCanonicalNumericHost(tc.host); got != tc.want {
			t.Errorf("nonCanonicalNumericHost(%q) = %v, want %v", tc.host, got, tc.want)
		}
	}
}
