package relaytest

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"testing"
)

// TestNewIdentity checks that the identity's fingerprint is the PKIX DER
// digest, that its signatures verify and that its public key is 32 bytes.
func TestNewIdentity(t *testing.T) {
	id := NewIdentity(t)
	if got := len(id.PublicKey()); got != ed25519.PublicKeySize {
		t.Fatalf("PublicKey() is %d bytes, want %d", got, ed25519.PublicKeySize)
	}
	der, err := x509.MarshalPKIXPublicKey(ed25519.PublicKey(id.PublicKey()))
	if err != nil {
		t.Fatalf("encoding the public key: %v", err)
	}
	if want := sha256.Sum256(der); id.Fingerprint() != want {
		t.Fatalf("Fingerprint() = %x, want %x", id.Fingerprint(), want)
	}
	message := []byte("peers relay register v1")
	if !ed25519.Verify(id.PublicKey(), message, id.Sign(message)) {
		t.Fatal("Sign() does not verify with PublicKey()")
	}
}
