package relayproto

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"strings"
	"testing"
)

const (
	lengthErrorText    = "relayproto: public key is not 32 bytes"
	canonicalErrorText = "relayproto: public key is not a canonically encoded point"
	pointErrorText     = "relayproto: public key is not a point of Ed25519"
	orderErrorText     = "relayproto: public key is of small order"
)

// requireError checks that err is non-nil and carries the fixed text want.
func requireError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || err.Error() != want {
		t.Fatalf("CheckPublicKey() = %v, want %q", err, want)
	}
}

// TestRegistrationStatement checks the statement's exact bytes and its leading
// label byte.
func TestRegistrationStatement(t *testing.T) {
	nonce := make([]byte, 32)
	for i := range nonce {
		nonce[i] = byte(i + 1)
	}
	const canonical = "relay.example.net:443"
	const id = "0123456789abcdefghjkmnpqrstvwxyz"

	want := append([]byte("peers relay register v2"), 0)
	want = append(want, nonce...)
	want = append(want, canonical...)
	want = append(want, 0)
	want = append(want, id...)

	got := RegistrationStatement(nonce, canonical, id)
	if !bytes.Equal(got, want) {
		t.Fatalf("RegistrationStatement() = %x, want %x", got, want)
	}
	if len(got) == 0 || got[0] != 0x70 {
		t.Fatalf("statement starts with %x, want 0x70", got)
	}
}

// TestFingerprint checks the fingerprint against the SHA-256 of the DER
// SubjectPublicKeyInfo of generated keys.
func TestFingerprint(t *testing.T) {
	for i := 0; i < 3; i++ {
		publicKey, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.MarshalPKIXPublicKey(publicKey)
		if err != nil {
			t.Fatal(err)
		}
		if want := sha256.Sum256(der); Fingerprint(publicKey) != want {
			t.Errorf("Fingerprint(key %d) = %x, want %x", i, Fingerprint(publicKey), want)
		}
		if !bytes.HasPrefix(der, []byte{0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00}) {
			t.Errorf("DER of key %d does not carry the Ed25519 prefix", i)
		}
	}
}

// TestCheckPublicKey checks that generated keys are accepted and that a wrong
// length, a small-order point, a non-canonical encoding and a non-point are
// refused with their defect.
func TestCheckPublicKey(t *testing.T) {
	for i := 0; i < 3; i++ {
		publicKey, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if err := CheckPublicKey(publicKey); err != nil {
			t.Errorf("CheckPublicKey(generated key %d) = %v, want nil", i, err)
		}
	}

	for _, b := range [][]byte{nil, make([]byte, 31), make([]byte, 33)} {
		if err := CheckPublicKey(b); err == nil || err.Error() != lengthErrorText {
			t.Errorf("CheckPublicKey(%d bytes) = %v, want %q", len(b), err, lengthErrorText)
		}
	}

	smallOrder := []string{
		"0100000000000000000000000000000000000000000000000000000000000000",
		"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
		"0000000000000000000000000000000000000000000000000000000000000000",
		"0000000000000000000000000000000000000000000000000000000000000080",
		"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05",
		"c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a",
		"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85",
		"c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa",
	}
	for _, h := range smallOrder {
		b, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		if err := CheckPublicKey(b); err == nil || err.Error() != orderErrorText {
			t.Errorf("CheckPublicKey(small-order %s) = %v, want %q", h[:8], err, orderErrorText)
		}
	}

	nonCanonical := "ed" + strings.Repeat("ff", 30) + "7f"
	signSet := "01" + strings.Repeat("00", 30) + "80"
	for _, h := range []string{nonCanonical, signSet} {
		b, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		if err := CheckPublicKey(b); err == nil || err.Error() != canonicalErrorText {
			t.Errorf("CheckPublicKey(non-canonical %s) = %v, want %q", h[:8], err, canonicalErrorText)
		}
	}

	notPoint := "02" + strings.Repeat("00", 31)
	b, err := hex.DecodeString(notPoint)
	if err != nil {
		t.Fatal(err)
	}
	requireError(t, CheckPublicKey(b), pointErrorText)
}

// FuzzCheckPublicKey checks that CheckPublicKey never panics, accepts only
// 32-byte inputs, and refuses every other input with one of the four fixed
// defect errors.
func FuzzCheckPublicKey(f *testing.F) {
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte(publicKey))
	f.Add(make([]byte, 32))
	f.Add([]byte{})
	f.Add([]byte("0123456789abcdefghjkmnpqrstvwxyz"))

	fixed := map[string]bool{
		lengthErrorText:    true,
		canonicalErrorText: true,
		pointErrorText:     true,
		orderErrorText:     true,
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		err := CheckPublicKey(b)
		if len(b) != ed25519.PublicKeySize {
			if err == nil || err.Error() != lengthErrorText {
				t.Fatalf("CheckPublicKey(%d bytes) = %v, want %q", len(b), err, lengthErrorText)
			}
			return
		}
		if err == nil {
			return
		}
		if !fixed[err.Error()] {
			t.Fatalf("CheckPublicKey() = %q, not one of the fixed defect errors", err)
		}
	})
}
