package relayaddr

import (
	"errors"
	"strings"
	"testing"
)

const sampleID = "pqrpzczc2krd3gh73cck5dq0gn0vhrbb"

// TestFormatParseRoundTrip checks that parsing a formatted address returns the
// relay and id it was formatted from.
func TestFormatParseRoundTrip(t *testing.T) {
	tests := []struct {
		relay string
		id    string
	}{
		{"relay.example.net:17444", sampleID},
		{"203.0.113.9:17444", "0123456789abcdefghjkmnpqrstvwxyz"},
		{"[2001:db8::1]:443", strings.Repeat("z", 32)},
	}
	for _, tt := range tests {
		gotRelay, gotID, err := Parse(Format(tt.relay, tt.id))
		if err != nil {
			t.Fatalf("Parse(Format(%q, %q)) returned error %v", tt.relay, tt.id, err)
		}
		if gotRelay != tt.relay || gotID != tt.id {
			t.Fatalf("Format(%q, %q) round-tripped to (%q, %q)", tt.relay, tt.id, gotRelay, gotID)
		}
	}
}

// TestFormat checks the address spelling Format produces.
func TestFormat(t *testing.T) {
	if got, want := Format("relay.example.net:17444", sampleID), "relay://relay.example.net:17444/"+sampleID; got != want {
		t.Fatalf("Format = %q, want %q", got, want)
	}
}

// TestParseNormalizes checks that the scheme is accepted in any case, that the
// id is accepted in either case, and that both come back canonical.
func TestParseNormalizes(t *testing.T) {
	address := "RELAY://Relay.Example.NET.:017444/" + strings.ToUpper(sampleID)
	relay, id, err := Parse(address)
	if err != nil {
		t.Fatalf("Parse(%q) returned error %v", address, err)
	}
	if relay != "relay.example.net:17444" {
		t.Errorf("relay = %q, want %q", relay, "relay.example.net:17444")
	}
	if id != sampleID {
		t.Errorf("id = %q, want %q", id, sampleID)
	}
}

// TestParseRejects checks that every spelling outside the relay address form
// is refused with ErrInvalidAddress.
func TestParseRejects(t *testing.T) {
	tests := []struct {
		name    string
		address string
	}{
		{"empty", ""},
		{"scheme only", Scheme},
		{"wrong scheme", "http://relay.example.net:17444/" + sampleID},
		{"missing slash", "relay://relay.example.net:17444"},
		{"extra slash", "relay://relay.example.net:17444/" + sampleID + "/x"},
		{"trailing slash", "relay://relay.example.net:17444/"},
		{"user information", "relay://user@relay.example.net:17444/" + sampleID},
		{"query", "relay://relay.example.net:17444/" + sampleID + "?x=1"},
		{"fragment", "relay://relay.example.net:17444/" + sampleID + "#frag"},
		{"id of 31", "relay://relay.example.net:17444/" + sampleID[:31]},
		{"id of 33", "relay://relay.example.net:17444/" + sampleID + "x"},
		{"alias i", "relay://relay.example.net:17444/i" + sampleID[1:]},
		{"alias l", "relay://relay.example.net:17444/l" + sampleID[1:]},
		{"alias o", "relay://relay.example.net:17444/o" + sampleID[1:]},
		{"alias u", "relay://relay.example.net:17444/u" + sampleID[1:]},
		{"uppercase alias I", "relay://relay.example.net:17444/I" + sampleID[1:]},
		{"uppercase alias L", "relay://relay.example.net:17444/L" + sampleID[1:]},
		{"uppercase alias O", "relay://relay.example.net:17444/O" + sampleID[1:]},
		{"uppercase alias U", "relay://relay.example.net:17444/U" + sampleID[1:]},
		{"invalid relay part", "relay://bad host:17444/" + sampleID},
		{"missing relay port", "relay://relay.example.net/" + sampleID},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			relay, id, err := Parse(tt.address)
			if !errors.Is(err, ErrInvalidAddress) {
				t.Fatalf("Parse(%q) = (%q, %q, %v), want ErrInvalidAddress", tt.address, relay, id, err)
			}
		})
	}
}

// TestMatches checks that a valid address matches only its own fingerprint and
// relay, and that an unparsable address never matches.
func TestMatches(t *testing.T) {
	fp := testFingerprint()
	id, err := ID("relay.example.net:17444", fp)
	if err != nil {
		t.Fatalf("ID returned error %v", err)
	}
	address := Format("relay.example.net:17444", id)
	if !Matches(address, fp) {
		t.Fatalf("Matches(%q) = false, want true", address)
	}
	if Matches("relay://relay.example.net/"+id, fp) {
		t.Errorf("Matches accepted a relay address without a port")
	}
	otherSpelling := "RELAY://Relay.Example.NET.:017444/" + strings.ToUpper(id)
	if !Matches(otherSpelling, fp) {
		t.Fatalf("Matches(%q) = false, want true", otherSpelling)
	}

	var otherFP [32]byte
	otherFP[0] = 1
	if Matches(address, otherFP) {
		t.Errorf("Matches(%q) with another fingerprint = true, want false", address)
	}
	if Matches(Format("203.0.113.9:17444", id), fp) {
		t.Errorf("Matches matched the id at another relay")
	}
	wrongID := wrongRendezvousID(id)
	if Matches(Format("relay.example.net:17444", wrongID), fp) {
		t.Errorf("Matches matched a wrong id")
	}
	if Matches("nonsense", fp) {
		t.Errorf("Matches(nonsense) = true, want false")
	}
}

func wrongRendezvousID(id string) string {
	if id[0] == 'q' {
		return "p" + id[1:]
	}
	return "q" + id[1:]
}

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

// FuzzCanonical checks that Canonical never panics on any input.
func FuzzCanonical(f *testing.F) {
	for _, seed := range []string{
		"relay.example.net:17444",
		"RELAY.Example.NET.:0017444",
		"[2001:db8::1]:443",
		"[::ffff:192.0.2.1]:80",
		"",
		":80",
		"bad host:80",
		"[fe80::1%eth0]:80",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, hostport string) {
		_, _ = Canonical(hostport)
	})
}

// FuzzCanonicalInput checks that CanonicalInput and Display never panic, and
// that a canonical address survives the display and input round trip.
func FuzzCanonicalInput(f *testing.F) {
	for _, seed := range []string{
		"relay.example.net",
		"relay.example.net:17444",
		"Relay.Example.NET.:0443",
		"[2001:db8::1]",
		"[2001:db8::1]:443",
		"203.0.113.9:443",
		"2001:db8::1",
		"",
		":443",
		"bad host",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		_ = Display(input)
		canonical, err := CanonicalInput(input)
		if err != nil {
			return
		}
		got, err := CanonicalInput(Display(canonical))
		if err != nil {
			t.Fatalf("CanonicalInput(Display(%q)) returned error %v", canonical, err)
		}
		if got != canonical {
			t.Fatalf("CanonicalInput(Display(%q)) = %q, want %q", canonical, got, canonical)
		}
	})
}

// FuzzParse checks that Parse and Matches never panic on any input.
func FuzzParse(f *testing.F) {
	for _, seed := range []string{
		"relay://relay.example.net:17444/" + sampleID,
		"RELAY://Relay.Example.NET.:017444/" + sampleID,
		"relay://[2001:db8::1]:443/" + sampleID,
		"",
		Scheme,
		"relay://relay.example.net:17444",
		"relay://relay.example.net:17444/" + sampleID + "/x",
	} {
		f.Add(seed)
	}
	fp := testFingerprint()
	f.Fuzz(func(t *testing.T, address string) {
		_, _, _ = Parse(address)
		_ = Matches(address, fp)
	})
}

func testFingerprint() [32]byte {
	var fp [32]byte
	for i := range fp {
		fp[i] = byte(i)
	}
	return fp
}

// TestIDKnownAnswer checks the rendezvous id of stated host:port and
// fingerprint values against literals computed outside the package.
func TestIDKnownAnswer(t *testing.T) {
	fp := testFingerprint()
	tests := []struct {
		hostport string
		want     string
	}{
		{"relay.example.net:17444", "pqrpzczc2krd3gh73cck5dq0gn0vhrbb"},
		{"203.0.113.9:17444", "xtd706c6xgx4x0jnydmtdyjt6vywb5hf"},
	}
	for _, tt := range tests {
		got, err := ID(tt.hostport, fp)
		if err != nil {
			t.Fatalf("ID(%q) returned error %v", tt.hostport, err)
		}
		if got != tt.want {
			t.Fatalf("ID(%q) = %q, want %q", tt.hostport, got, tt.want)
		}
	}
}

// TestIDKnownAnswerDefaultPort checks that the address a person writes without
// a port gives the id of the canonical address on the default port, against the
// literal computed before the default existed.
func TestIDKnownAnswerDefaultPort(t *testing.T) {
	const want = "crynxrdqsy1ejqxscvp62g43qbmdjb8s"
	fp := testFingerprint()
	canonical, err := CanonicalInput("relay.example.net")
	if err != nil {
		t.Fatalf("CanonicalInput returned error %v", err)
	}
	fromCanonical, err := ID("relay.example.net:443", fp)
	if err != nil {
		t.Fatalf("ID(relay.example.net:443) returned error %v", err)
	}
	fromInput, err := ID(canonical, fp)
	if err != nil {
		t.Fatalf("ID(%q) returned error %v", canonical, err)
	}
	if fromCanonical != want {
		t.Fatalf("ID(relay.example.net:443) = %q, want %q", fromCanonical, want)
	}
	if fromInput != want {
		t.Fatalf("ID(%q) = %q, want %q", canonical, fromInput, want)
	}
}

// TestIDEquivalentSpellings checks that equivalent spellings of one relay give
// the same rendezvous id.
func TestIDEquivalentSpellings(t *testing.T) {
	fp := testFingerprint()
	want, err := ID("relay.example.net:17444", fp)
	if err != nil {
		t.Fatalf("ID returned error %v", err)
	}
	for _, spelling := range []string{
		"RELAY.Example.NET:17444",
		"relay.example.net.:017444",
		"Relay.Example.Net:0017444",
	} {
		got, err := ID(spelling, fp)
		if err != nil {
			t.Fatalf("ID(%q) returned error %v", spelling, err)
		}
		if got != want {
			t.Errorf("ID(%q) = %q, want %q", spelling, got, want)
		}
	}
}

// TestIDDiffersByRelay checks that one fingerprint gives a different id at
// each relay.
func TestIDDiffersByRelay(t *testing.T) {
	fp := testFingerprint()
	a, err := ID("relay.example.net:17444", fp)
	if err != nil {
		t.Fatalf("ID returned error %v", err)
	}
	b, err := ID("203.0.113.9:17444", fp)
	if err != nil {
		t.Fatalf("ID returned error %v", err)
	}
	if a == b {
		t.Fatalf("two relays gave the same rendezvous id %q", a)
	}
}

// TestIDStable checks that repeated derivations from the same inputs are equal.
func TestIDStable(t *testing.T) {
	fp := testFingerprint()
	first, err := ID("relay.example.net:17444", fp)
	if err != nil {
		t.Fatalf("ID returned error %v", err)
	}
	for i := 0; i < 3; i++ {
		got, err := ID("relay.example.net:17444", fp)
		if err != nil {
			t.Fatalf("ID returned error %v", err)
		}
		if got != first {
			t.Fatalf("derivation %d gave %q, want %q", i, got, first)
		}
	}
}

// TestIDShape checks that an id has the alphabet, length and case of the
// declared form.
func TestIDShape(t *testing.T) {
	id, err := ID("relay.example.net:17444", testFingerprint())
	if err != nil {
		t.Fatalf("ID returned error %v", err)
	}
	if len(id) != IDLength {
		t.Fatalf("id %q has length %d, want %d", id, len(id), IDLength)
	}
	for i := 0; i < len(id); i++ {
		if !strings.ContainsRune(idAlphabet, rune(id[i])) {
			t.Fatalf("id %q has character %q outside the alphabet", id, id[i])
		}
	}
}

// TestIDInvalidHostPort checks that an invalid host:port is an error.
func TestIDInvalidHostPort(t *testing.T) {
	for _, hostport := range []string{
		"relay.example.net",
		"bad host:80",
		"relay.example.net:0",
		"[relay.example.net]:80",
	} {
		if _, err := ID(hostport, testFingerprint()); err == nil {
			t.Errorf("ID(%q) returned no error", hostport)
		}
	}
}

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
