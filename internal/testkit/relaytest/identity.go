package relaytest

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"testing"
)

// Identity is an Ed25519 identity a fake Broker registers with. Its
// fingerprint is the SHA-256 of the PKIX DER encoding of its public key, as the
// relay derives one.
type Identity struct {
	publicKey   ed25519.PublicKey
	privateKey  ed25519.PrivateKey
	fingerprint [32]byte
}

// NewIdentity generates a fresh Ed25519 identity, failing t when generation
// fails.
func NewIdentity(t testing.TB) *Identity {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("relaytest: generate an Ed25519 key: %v", err)
	}
	der, err := x509.MarshalPKIXPublicKey(publicKey)
	if err != nil {
		t.Fatalf("relaytest: encode the public key: %v", err)
	}
	return &Identity{
		publicKey:   publicKey,
		privateKey:  privateKey,
		fingerprint: sha256.Sum256(der),
	}
}

// PublicKey returns the 32-byte Ed25519 public key.
func (i *Identity) PublicKey() []byte { return i.publicKey }

// Fingerprint returns the SHA-256 of the PKIX DER encoding of the public key.
func (i *Identity) Fingerprint() [32]byte { return i.fingerprint }

// Sign returns the Ed25519 signature of data.
func (i *Identity) Sign(data []byte) []byte { return ed25519.Sign(i.privateKey, data) }
