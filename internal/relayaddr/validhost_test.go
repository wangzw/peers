package relayaddr

import (
	"strings"
	"testing"
)

// TestValidHost checks the dial-host rule at its boundaries, including every
// case the config package's ValidDialHost tests use.
func TestValidHost(t *testing.T) {
	label63 := strings.Repeat("a", 63)
	label64 := strings.Repeat("b", 64)
	host253 := makeLongHost()
	host254 := host253 + "e"
	tests := []struct {
		host string
		want bool
	}{
		{"h.example.", true},
		{"h.example..", false},
		{"h.example", true},
		{".", false},
		{"..", false},
		{"192.0.2.1", true},
		{"2001:db8::1", true},
		{"", false},
		{"a..b", false},
		{"-a.example", false},
		{"a-.example", false},
		{"UPPER.example", true},
		{"_service.example", true},
		{"x_y", true},
		{"a b", false},
		{"fe80::1%eth0", false},
		{"192.168.001.1", true},
		{label63, true},
		{label63 + ".example", true},
		{label64, false},
		{host253, true},
		{host254, false},
	}
	for _, tt := range tests {
		if got := ValidHost(tt.host); got != tt.want {
			t.Errorf("ValidHost(%q) = %v, want %v", tt.host, got, tt.want)
		}
	}
}
