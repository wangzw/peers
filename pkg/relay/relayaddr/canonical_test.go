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

// TestCanonicalInputDefaultPort checks that an address a person writes without
// a port takes the canonical form on the default port.
func TestCanonicalInputDefaultPort(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"host", "relay.example.net", "relay.example.net:443"},
		{"uppercase host with a trailing dot", "Relay.Example.NET.", "relay.example.net:443"},
		{"IPv4", "203.0.113.9", "203.0.113.9:443"},
		{"bracketed IPv6", "[2001:db8::1]", "[2001:db8::1]:443"},
		{"port given", "relay.example.net:17444", "relay.example.net:17444"},
		{"leading port zeros", "relay.example.net:0443", "relay.example.net:443"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := CanonicalInput(tt.in)
			if err != nil {
				t.Fatalf("CanonicalInput(%q) returned error %v", tt.in, err)
			}
			if got != tt.want {
				t.Fatalf("CanonicalInput(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

// TestCanonicalInputRejects checks that CanonicalInput reports every defect
// Canonical reports except a missing port.
func TestCanonicalInputRejects(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", "host must not be empty"},
		{"empty host", ":443", "host must not be empty"},
		{"empty port", "relay.example.net:", "port must not be empty"},
		{"bare IPv6", "2001:db8::1", "IPv6 addresses must be written in brackets"},
		{"zoned IPv6", "[fe80::1%eth0]", "zone"},
		{"bracketed host name", "[relay.example.net]", "must be an IPv6 address"},
		{"text after bracket", "[2001:db8::1]x", "after the bracketed host"},
		{"zero port", "relay.example.net:0", "between 1 and 65535"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := CanonicalInput(tt.in)
			if err == nil {
				t.Fatalf("CanonicalInput(%q) = %q, want an error", tt.in, got)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("CanonicalInput(%q) returned %q, want it to name %q", tt.in, err, tt.want)
			}
		})
	}
}

// TestDisplay checks that Display drops the default port from a canonical
// host:port and leaves every other string unchanged.
func TestDisplay(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"host on the default port", "relay.example.net:443", "relay.example.net"},
		{"IPv4 on the default port", "203.0.113.9:443", "203.0.113.9"},
		{"IPv6 on the default port", "[2001:db8::1]:443", "[2001:db8::1]"},
		{"host on another port", "relay.example.net:17444", "relay.example.net:17444"},
		{"IPv6 on another port", "[2001:db8::1]:8443", "[2001:db8::1]:8443"},
		{"host without a port", "relay.example.net", "relay.example.net"},
		{"port ending in 443", "relay.example.net:4430", "relay.example.net:4430"},
		{"uppercase host", "Relay.Example.NET:443", "Relay.Example.NET:443"},
		{"trailing dot", "relay.example.net.:443", "relay.example.net.:443"},
		{"leading port zeros", "relay.example.net:0443", "relay.example.net:0443"},
		{"empty", "", ""},
		{"port only", ":443", ":443"},
		{"invalid host", "bad host:443", "bad host:443"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Display(tt.in); got != tt.want {
				t.Fatalf("Display(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

// TestDisplayRoundTrip checks that a displayed canonical address can be typed
// back into CanonicalInput unchanged.
func TestDisplayRoundTrip(t *testing.T) {
	for _, canonical := range []string{
		"relay.example.net:443",
		"203.0.113.9:443",
		"[2001:db8::1]:443",
		"relay.example.net:17444",
		"[2001:db8::1]:8443",
	} {
		got, err := CanonicalInput(Display(canonical))
		if err != nil {
			t.Fatalf("CanonicalInput(Display(%q)) returned error %v", canonical, err)
		}
		if got != canonical {
			t.Fatalf("CanonicalInput(Display(%q)) = %q, want %q", canonical, got, canonical)
		}
	}
}

func makeLongHost() string {
	return strings.Repeat("a", 63) + "." +
		strings.Repeat("b", 63) + "." +
		strings.Repeat("c", 63) + "." +
		strings.Repeat("d", 61)
}
