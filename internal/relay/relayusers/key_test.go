package relayusers

import (
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const testAlphabet = "0123456789abcdefghjkmnpqrstvwxyz"

func withFixedRandom(t *testing.T, fill func([]byte)) {
	t.Helper()
	old := randRead
	randRead = func(b []byte) (int, error) {
		fill(b)
		return len(b), nil
	}
	t.Cleanup(func() { randRead = old })
}

// TestHashKeyKnownAnswer checks HashKey against a SHA-256 computed with
// sha256sum outside the package.
func TestHashKeyKnownAnswer(t *testing.T) {
	const key = "prk_0123456789abcdefghjkmnpqrstvwxyz0123456789abcdefghjk"
	const want = "sha256:7a08e06e70349ad4fad3ea59119f9abf901b3910c59abc8bbd819bad3911602c"
	if got := HashKey(key); got != want {
		t.Fatalf("HashKey(%q) = %q, want %q", key, got, want)
	}
}

// TestNewKeyKnownAnswer checks that newKey encodes a fixed 32-byte draw into
// the expected key, computed with encoding/base32 outside the package.
func TestNewKeyKnownAnswer(t *testing.T) {
	withFixedRandom(t, func(b []byte) {
		for i := range b {
			b[i] = byte(i)
		}
	})
	key, err := newKey()
	if err != nil {
		t.Fatalf("newKey: %v", err)
	}
	const want = "prk_000g40r40m30e209185gr38e1w8124gk2gahc5rr34d1p70x3rfg"
	if key != want {
		t.Fatalf("newKey() = %q, want %q", key, want)
	}
}

// TestNewKeyIDKnownAnswer checks that newKeyID encodes a fixed 5-byte draw into
// the expected id, computed with encoding/base32 outside the package.
func TestNewKeyIDKnownAnswer(t *testing.T) {
	withFixedRandom(t, func(b []byte) {
		for i := range b {
			b[i] = byte(i)
		}
	})
	id, err := newKeyID()
	if err != nil {
		t.Fatalf("newKeyID: %v", err)
	}
	const want = "000g40r4"
	if id != want {
		t.Fatalf("newKeyID() = %q, want %q", id, want)
	}
}

// TestNewKeyAndIDFormat checks that generated keys carry the prefix and 52
// alphabet characters, and ids 8 alphabet characters.
func TestNewKeyAndIDFormat(t *testing.T) {
	key, err := newKey()
	if err != nil {
		t.Fatalf("newKey: %v", err)
	}
	if !strings.HasPrefix(key, "prk_") {
		t.Fatalf("newKey() = %q, want the prk_ prefix", key)
	}
	keyBody := strings.TrimPrefix(key, "prk_")
	if len(keyBody) != 52 {
		t.Fatalf("key body = %q, want 52 characters", keyBody)
	}
	for _, r := range keyBody {
		if !strings.ContainsRune(testAlphabet, r) {
			t.Fatalf("key body %q contains %q outside the alphabet", keyBody, r)
		}
	}

	id, err := newKeyID()
	if err != nil {
		t.Fatalf("newKeyID: %v", err)
	}
	if len(id) != 8 {
		t.Fatalf("newKeyID() = %q, want 8 characters", id)
	}
	for _, r := range id {
		if !strings.ContainsRune(testAlphabet, r) {
			t.Fatalf("id %q contains %q outside the alphabet", id, r)
		}
	}
}

// TestNewKeyRandomSourceError checks that newKey and newKeyID return the
// random source's error.
func TestNewKeyRandomSourceError(t *testing.T) {
	failure := errors.New("no entropy")
	old := randRead
	randRead = func([]byte) (int, error) { return 0, failure }
	t.Cleanup(func() { randRead = old })

	if _, err := newKey(); !errors.Is(err, failure) {
		t.Fatalf("newKey error = %v, want %v", err, failure)
	}
	if _, err := newKeyID(); !errors.Is(err, failure) {
		t.Fatalf("newKeyID error = %v, want %v", err, failure)
	}
}

// TestNewKeyPassesRelayProto checks that the key the users file generates is a
// valid relay API key of relay protocol version 2.
func TestNewKeyPassesRelayProto(t *testing.T) {
	key, err := newKey()
	if err != nil {
		t.Fatalf("newKey: %v", err)
	}
	if !relayproto.ValidAPIKey(key) {
		t.Fatalf("newKey() = %q, which relayproto.ValidAPIKey refuses", key)
	}
}
