package pairing

import (
	"net/netip"
	"testing"
)

// TestGloballyRoutable checks the exported rule for each address class,
// including IPv4-mapped IPv6 addresses judged by the IPv4 address they unmap to.
func TestGloballyRoutable(t *testing.T) {
	t.Parallel()
	cases := []struct {
		addr string
		want bool
	}{
		{"203.0.113.20", true},
		{"2606:4700:4700::1111", true},
		{"::ffff:203.0.113.20", true},
		{"127.0.0.1", false},
		{"::1", false},
		{"::ffff:127.0.0.1", false},
		{"10.0.0.5", false},
		{"::ffff:10.0.0.5", false},
		{"172.16.0.1", false},
		{"192.168.1.1", false},
		{"100.64.0.5", false},
		{"169.254.1.1", false},
		{"224.0.0.1", false},
		{"0.0.0.0", false},
		{"::", false},
		{"fd00::1", false},
		{"fe80::1", false},
	}
	for _, tc := range cases {
		if got := GloballyRoutable(netip.MustParseAddr(tc.addr)); got != tc.want {
			t.Errorf("GloballyRoutable(%s) = %v, want %v", tc.addr, got, tc.want)
		}
	}
}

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
