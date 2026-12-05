package relayproto

import (
	"crypto/ed25519"
	"errors"
)

// RegistrationStatement returns the bytes a Broker signs with its Ed25519
// identity key to register: the label "peers relay register v2", a zero byte,
// the 32-byte nonce, the canonical address, a zero byte and the rendezvous id.
func RegistrationStatement(nonce []byte, canonical, rendezvousID string) []byte {
	return nil
}

// Fingerprint returns the SHA-256 of the DER SubjectPublicKeyInfo of an
// Ed25519 public key, the 32-byte fingerprint a rendezvous id is derived from.
func Fingerprint(publicKey ed25519.PublicKey) [32]byte {
	return [32]byte{}
}

// CheckPublicKey reports whether b is the 32-byte canonical encoding of a point
// of Ed25519 whose order does not divide 8. The error names the defect and
// never the bytes.
func CheckPublicKey(b []byte) error {
	return errors.New("relayproto: public key check is not implemented")
}
