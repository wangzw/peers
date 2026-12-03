package relayusers

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
)

const (
	keyPrefix   = "prk_"
	keyAlphabet = "0123456789abcdefghjkmnpqrstvwxyz"
	keyBytes    = 32
	keyIDBytes  = 5
)

var (
	keyEncoding = base32.NewEncoding(keyAlphabet).WithPadding(base32.NoPadding)
	// randRead is the random source newKey and newKeyID draw from; tests replace it.
	randRead = rand.Read
)

// HashKey returns the stored form of key: "sha256:" and the lowercase hex of
// the SHA-256 of the whole key text. It does not check the key's form.
func HashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func newKey() (string, error) {
	raw := make([]byte, keyBytes)
	if _, err := randRead(raw); err != nil {
		return "", err
	}
	return keyPrefix + keyEncoding.EncodeToString(raw), nil
}

func newKeyID() (string, error) {
	raw := make([]byte, keyIDBytes)
	if _, err := randRead(raw); err != nil {
		return "", err
	}
	return keyEncoding.EncodeToString(raw), nil
}
