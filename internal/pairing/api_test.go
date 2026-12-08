package pairing

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"
)

// TestVerifyRejectsMalformedSubjectPublicKeyInfo checks that Verify rejects a
// malformed public key and accepts a valid signature.
func TestVerifyRejectsMalformedSubjectPublicKeyInfo(t *testing.T) {
	t.Parallel()

	if Verify(make([]byte, 44), []byte("data"), make([]byte, ed25519.SignatureSize)) {
		t.Fatal("Verify accepted a malformed SubjectPublicKeyInfo")
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Ed25519 key: %v", err)
	}
	if !Verify(pub, []byte("data"), ed25519.Sign(priv, []byte("data"))) {
		t.Fatal("Verify rejected a valid signature")
	}
}
