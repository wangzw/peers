package relayaddr

import (
	"strings"
	"testing"
)

// TestCanonicalEquivalentSpellings checks that equivalent spellings of one
// relay produce the same canonical form.
func TestCanonicalEquivalentSpellings(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"host case", "RELAY.Example.NET:17444", "relay.example.net:17444"},
		{"trailing dot", "relay.example.net.:17444", "relay.example.net:17444"},
		{"leading port zeros", "relay.example.net:0017444", "relay.example.net:17444"},
		{"IPv4", "203.0.113.9:17444", "203.0.113.9:17444"},
		{"IPv4-mapped IPv6", "[::ffff:203.0.113.9]:17444", "203.0.113.9:17444"},
		{"uppercase dense IPv6", "[2001:DB8:0:0:0:0:0:1]:443", "[2001:db8::1]:443"},
		{"shortest IPv6", "[2001:db8::1]:443", "[2001:db8::1]:443"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Canonical(tt.in)
			if err != nil {
				t.Fatalf("Canonical(%q) returned error %v", tt.in, err)
			}
			if got != tt.want {
				t.Fatalf("Canonical(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

// TestCanonicalRejects checks that each defect of the canonical form is
// refused with an error that names the defect.
func TestCanonicalRejects(t *testing.T) {
	label64 := strings.Repeat("b", 64)
	host253 := makeLongHost()
	host254 := host253 + "e"
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", "missing port"},
		{"missing port", "relay.example.net", "missing port"},
		{"empty port", "relay.example.net:", "port must not be empty"},
		{"zero port", "relay.example.net:0", "between 1 and 65535"},
		{"over-range port", "relay.example.net:65536", "between 1 and 65535"},
		{"signed port", "relay.example.net:-1", "decimal number"},
		{"plus-signed port", "relay.example.net:+80", "decimal number"},
		{"zoned IPv6", "[fe80::1%eth0]:80", "zone"},
		{"unbracketed IPv6", "2001:db8::1:80", "brackets"},
		{"bracketed IPv6 without port", "[2001:db8::1]", "missing port"},
		{"bracketed IPv6 zero port", "[2001:db8::1]:0", "between 1 and 65535"},
		{"bracketed IPv4", "[203.0.113.9]:80", "must be an IPv6 address"},
		{"bracketed host name", "[relay.example.net]:80", "must be an IPv6 address"},
		{"unclosed bracket", "[2001:db8::1:80", "closing bracket"},
		{"text after bracket", "[2001:db8::1]x", "after the bracketed host"},
		{"empty host", ":80", "must not be empty"},
		{"empty label", "a..b:80", "not a valid host name"},
		{"leading hyphen", "-a.example:80", "not a valid host name"},
		{"trailing hyphen", "a-.example:80", "not a valid host name"},
		{"space in host", "bad host:80", "not a valid host name"},
		{"label of 64", label64 + ".example:80", "not a valid host name"},
		{"host of 254", host254 + ":80", "not a valid host name"},
		{"two trailing dots", "relay.example.net..:80", "not a valid host name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Canonical(tt.in)
			if err == nil {
				t.Fatalf("Canonical(%q) = %q, want an error", tt.in, got)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Canonical(%q) returned %q, want it to name %q", tt.in, err, tt.want)
			}
		})
	}
}

// TestCanonicalAcceptsHostLimits checks that a 63-character label and a
// 253-character host name are accepted unchanged.
func TestCanonicalAcceptsHostLimits(t *testing.T) {
	hosts := []string{
		strings.Repeat("a", 63) + ".example",
		makeLongHost(),
	}
	for _, host := range hosts {
		got, err := Canonical(host + ":80")
		if err != nil {
			t.Fatalf("Canonical(%q) returned error %v", host+":80", err)
		}
		if want := host + ":80"; got != want {
			t.Fatalf("Canonical(%q) = %q, want %q", host+":80", got, want)
		}
	}
}

func makeLongHost() string {
	return strings.Repeat("a", 63) + "." +
		strings.Repeat("b", 63) + "." +
		strings.Repeat("c", 63) + "." +
		strings.Repeat("d", 61)
}
