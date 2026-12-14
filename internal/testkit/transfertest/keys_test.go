package transfertest

import (
	"bytes"
	"errors"
	"testing"
)

func TestNewKeys(t *testing.T) {
	first, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	second, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	if len(first.Private) != 32 || len(first.Public) != 32 {
		t.Fatalf("first key pair = %d private and %d public bytes, want 32 and 32", len(first.Private), len(first.Public))
	}
	if bytes.Equal(first.Private, second.Private) || bytes.Equal(first.Public, second.Public) {
		t.Error("two NewKeys calls drew the same key pair")
	}
	pub, err := publicOf(first.Private)
	if err != nil {
		t.Fatalf("publicOf: %v", err)
	}
	if !bytes.Equal(pub, first.Public) {
		t.Error("publicOf does not match the public key NewKeys returned")
	}
	oneWay, err := sharedSecret(first, second.Public)
	if err != nil {
		t.Fatalf("sharedSecret(first, second): %v", err)
	}
	otherWay, err := sharedSecret(second, first.Public)
	if err != nil {
		t.Fatalf("sharedSecret(second, first): %v", err)
	}
	if len(oneWay) != 32 || !bytes.Equal(oneWay, otherWay) {
		t.Errorf("the two sides agreed on %x and %x, want one 32-byte secret", oneWay, otherWay)
	}
}

func TestSharedSecretRefusesBadKeys(t *testing.T) {
	own, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	if _, err := sharedSecret(own, make([]byte, 32)); !errors.Is(err, errBadKey) {
		t.Errorf("sharedSecret with an all-zero public key = %v, want errBadKey", err)
	}
	if _, err := sharedSecret(own, make([]byte, 31)); !errors.Is(err, errBadKey) {
		t.Errorf("sharedSecret with a 31-byte public key = %v, want errBadKey", err)
	}
	if _, err := sharedSecret(Keys{Private: make([]byte, 31)}, own.Public); !errors.Is(err, errBadKey) {
		t.Errorf("sharedSecret with a 31-byte private key = %v, want errBadKey", err)
	}
}
