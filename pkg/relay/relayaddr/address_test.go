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
