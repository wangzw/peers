package relayaddr

import (
	"strings"
	"testing"
)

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
