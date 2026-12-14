package transfertest

import (
	"crypto/ecdh"
	"crypto/rand"
	"errors"
)

// errBadKey reports a malformed key or a key agreement that yields no usable
// secret.
var errBadKey = errors.New("transfertest: the key agreement produced no secret")

// Keys holds one side's X25519 key pair for one offer.
type Keys struct {
	Private []byte
	Public  []byte
}

// NewKeys draws one side's ephemeral X25519 key pair for one offer.
func NewKeys() (Keys, error) {
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return Keys{}, err
	}
	return Keys{Private: priv.Bytes(), Public: priv.PublicKey().Bytes()}, nil
}

// sharedSecret returns X25519 of own's private key and the other side's public
// key, refusing a malformed key and an all-zero secret.
func sharedSecret(own Keys, otherPublic []byte) ([]byte, error) {
	priv, err := ecdh.X25519().NewPrivateKey(own.Private)
	if err != nil {
		return nil, errBadKey
	}
	pub, err := ecdh.X25519().NewPublicKey(otherPublic)
	if err != nil {
		return nil, errBadKey
	}
	secret, err := priv.ECDH(pub)
	if err != nil {
		return nil, errBadKey
	}
	for _, b := range secret {
		if b != 0 {
			return secret, nil
		}
	}
	return nil, errBadKey
}

// publicOf returns the X25519 public key of a private key.
func publicOf(private []byte) ([]byte, error) {
	priv, err := ecdh.X25519().NewPrivateKey(private)
	if err != nil {
		return nil, errBadKey
	}
	return priv.PublicKey().Bytes(), nil
}
