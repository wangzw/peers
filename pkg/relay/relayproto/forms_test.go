package relayproto

import (
	"strings"
	"testing"
)

const testAlphabet = "0123456789abcdefghjkmnpqrstvwxyz"

// TestValidRendezvousID checks the fixed length, the lowercase alphabet and the
// rejection of another length or character.
func TestValidRendezvousID(t *testing.T) {
	valid := []string{testAlphabet}
	for _, s := range valid {
		if !ValidRendezvousID(s) {
			t.Errorf("ValidRendezvousID(%q) = false, want true", s)
		}
	}
	invalid := []string{
		testAlphabet[:31],
		testAlphabet + "0",
		"A" + testAlphabet[1:],
		strings.Replace(testAlphabet, "a", "i", 1),
		strings.Replace(testAlphabet, "b", "l", 1),
		strings.Replace(testAlphabet, "c", "o", 1),
		strings.Replace(testAlphabet, "d", "u", 1),
		strings.Replace(testAlphabet, "e", "!", 1),
	}
	for _, s := range invalid {
		if ValidRendezvousID(s) {
			t.Errorf("ValidRendezvousID(%q) = true, want false", s)
		}
	}
}

// TestValidUser checks both length bounds, the first-character rule and the
// allowed characters after it.
func TestValidUser(t *testing.T) {
	valid := []string{
		"a",
		"0",
		"a" + strings.Repeat("b", 31),
		"alice_01",
		"a-b",
	}
	for _, s := range valid {
		if !ValidUser(s) {
			t.Errorf("ValidUser(%q) = false, want true", s)
		}
	}
	invalid := []string{
		"",
		"_a",
		"-a",
		"A",
		"Alice",
		"a" + strings.Repeat("b", 32),
		"a.A",
	}
	for _, s := range invalid {
		if ValidUser(s) {
			t.Errorf("ValidUser(%q) = true, want false", s)
		}
	}
}

// TestValidKeyID checks the fixed length and lowercase alphabet.
func TestValidKeyID(t *testing.T) {
	if !ValidKeyID(testAlphabet[:8]) {
		t.Errorf("ValidKeyID(%q) = false, want true", testAlphabet[:8])
	}
	for _, s := range []string{
		testAlphabet[:7],
		testAlphabet[:9],
		"A" + testAlphabet[1:8],
		"0123456i",
	} {
		if ValidKeyID(s) {
			t.Errorf("ValidKeyID(%q) = true, want false", s)
		}
	}
}

// TestValidID checks the fixed 22 base64url characters.
func TestValidID(t *testing.T) {
	for _, s := range []string{
		strings.Repeat("A", 22),
		strings.Repeat("-", 22),
		strings.Repeat("_", 22),
	} {
		if !ValidID(s) {
			t.Errorf("ValidID(%q) = false, want true", s)
		}
	}
	for _, s := range []string{
		strings.Repeat("A", 21),
		strings.Repeat("A", 23),
		strings.Replace(strings.Repeat("A", 22), "A", "!", 1),
		strings.Replace(strings.Repeat("A", 22), "A", "+", 1),
	} {
		if ValidID(s) {
			t.Errorf("ValidID(%q) = true, want false", s)
		}
	}
}

// TestValidToken checks the prefix, the fixed payload length and the base64url
// alphabet.
func TestValidToken(t *testing.T) {
	valid := TokenPrefix + strings.Repeat("A", 78)
	if !ValidToken(valid) {
		t.Errorf("ValidToken(%q) = false, want true", valid)
	}
	invalid := []string{
		strings.Repeat("A", 82),
		"pst_" + strings.Repeat("A", 78),
		TokenPrefix + strings.Repeat("A", 77),
		TokenPrefix + strings.Repeat("A", 79),
		TokenPrefix + strings.Replace(strings.Repeat("A", 78), "A", "!", 1),
	}
	for _, s := range invalid {
		if ValidToken(s) {
			t.Errorf("ValidToken(%q) = true, want false", s)
		}
	}
}

// TestValidNonce checks the fixed 43 base64url characters.
func TestValidNonce(t *testing.T) {
	if !ValidNonce(strings.Repeat("A", 43)) {
		t.Errorf("ValidNonce(43 characters) = false, want true")
	}
	for _, s := range []string{
		strings.Repeat("A", 42),
		strings.Repeat("A", 44),
		strings.Replace(strings.Repeat("A", 43), "A", "!", 1),
	} {
		if ValidNonce(s) {
			t.Errorf("ValidNonce(%q) = true, want false", s)
		}
	}
}

// TestValidCodeForm checks both length bounds and the allowed characters.
func TestValidCodeForm(t *testing.T) {
	for _, s := range []string{
		"a",
		"0",
		"a_b1",
		strings.Repeat("a", 32),
	} {
		if !ValidCodeForm(s) {
			t.Errorf("ValidCodeForm(%q) = false, want true", s)
		}
	}
	for _, s := range []string{
		"",
		strings.Repeat("a", 33),
		"A",
		"a-b",
		"a.b",
	} {
		if ValidCodeForm(s) {
			t.Errorf("ValidCodeForm(%q) = true, want false", s)
		}
	}
}

// TestValidPurpose checks the two defined connection types and the rejection of
// an empty or unknown value.
func TestValidPurpose(t *testing.T) {
	for _, p := range []Purpose{PurposeLink, PurposeFile} {
		if !ValidPurpose(p) {
			t.Errorf("ValidPurpose(%q) = false, want true", p)
		}
	}
	for _, p := range []Purpose{"", "other", "Link"} {
		if ValidPurpose(p) {
			t.Errorf("ValidPurpose(%q) = true, want false", p)
		}
	}
}

// TestValidAPIKey checks the prefix, the fixed payload length and the lowercase
// alphabet of the keys the relay user file holds. The valid key is the form
// relayusers issues: 52 Crockford characters, the last of which carries the
// single bit left over from 32 bytes and so is 0 or g.
func TestValidAPIKey(t *testing.T) {
	valid := APIKeyPrefix + "000g40r40m30e209185gr38e1w8124gk2gahc5rr34d1p70x3rfg"
	if !ValidAPIKey(valid) {
		t.Errorf("ValidAPIKey(%q) = false, want true", valid)
	}
	invalid := []string{
		strings.Repeat("A", 56),
		"prt_" + testAlphabet + "0123456789abcdefghjk",
		APIKeyPrefix + strings.Repeat("a", 51),
		APIKeyPrefix + testAlphabet + "0123456789abcdefghjkl",
		APIKeyPrefix + "A" + testAlphabet[1:] + "0123456789abcdefghjk",
		APIKeyPrefix + strings.Replace(testAlphabet, "a", "i", 1) + "0123456789abcdefghjk",
	}
	for _, s := range invalid {
		if ValidAPIKey(s) {
			t.Errorf("ValidAPIKey(%q) = true, want false", s)
		}
	}
}
