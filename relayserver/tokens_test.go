package relayserver

import (
	"encoding/base64"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

func testTokenKey() [32]byte {
	var key [32]byte
	for i := range key {
		key[i] = byte(i + 1)
	}
	return key
}

func TestTokenRoundTrip(t *testing.T) {
	key := testTokenKey()
	dialID := base64.RawURLEncoding.EncodeToString(make([]byte, 16))
	expiry := time.Unix(1700000000, 0)
	token := issueToken(key, tokenDialer, dialID, expiry, "alice", "abcd1234")
	if !relayproto.ValidToken(token) {
		t.Fatalf("issued token is not of the wire form: %q", token)
	}
	parsed, err := parseToken(token)
	if err != nil {
		t.Fatalf("parseToken: %v", err)
	}
	if parsed.dialID != dialID {
		t.Fatalf("dial id = %q, want %q", parsed.dialID, dialID)
	}
	if parsed.purpose != tokenDialer {
		t.Fatalf("purpose = %d, want dialer", parsed.purpose)
	}
	if !parsed.expiry.Equal(expiry) {
		t.Fatalf("expiry = %v, want %v", parsed.expiry, expiry)
	}
	if !parsed.verify(key, "alice", "abcd1234") {
		t.Fatal("the token did not verify under the issuing key, user and key id")
	}
}

func TestTokenBindsEveryPayloadByte(t *testing.T) {
	key := testTokenKey()
	dialID := base64.RawURLEncoding.EncodeToString([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	token := issueToken(key, tokenTarget, dialID, time.Unix(1700000000, 0), "bob", "wxyz2345")
	body, err := base64.RawURLEncoding.DecodeString(token[len(relayproto.TokenPrefix):])
	if err != nil {
		t.Fatalf("decode issued token: %v", err)
	}
	for i := 0; i < tokenPayloadLen; i++ {
		mutated := append([]byte(nil), body...)
		mutated[i] ^= 0x01
		candidate := relayproto.TokenPrefix + base64.RawURLEncoding.EncodeToString(mutated)
		parsed, perr := parseToken(candidate)
		if perr == nil && parsed.verify(key, "bob", "wxyz2345") {
			t.Fatalf("a token with payload byte %d changed verified", i)
		}
	}
}

func TestTokenBindsUserAndKeyID(t *testing.T) {
	key := testTokenKey()
	dialID := base64.RawURLEncoding.EncodeToString(make([]byte, 16))
	token := issueToken(key, tokenDialer, dialID, time.Unix(1700000000, 0), "alice", "abcd1234")
	parsed, err := parseToken(token)
	if err != nil {
		t.Fatalf("parseToken: %v", err)
	}
	if parsed.verify(key, "mallory", "abcd1234") {
		t.Fatal("the token verified under another relay user")
	}
	if parsed.verify(key, "alice", "zzzz9999") {
		t.Fatal("the token verified under another key id")
	}
}

func TestTokenRejectsWrongForm(t *testing.T) {
	key := testTokenKey()
	token := issueToken(key, tokenDialer, base64.RawURLEncoding.EncodeToString(make([]byte, 16)), time.Unix(1700000000, 0), "alice", "abcd1234")
	raw := token[len(relayproto.TokenPrefix):]
	body, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		t.Fatalf("decode issued token: %v", err)
	}
	wrongVersion := append([]byte(nil), body...)
	wrongVersion[0] = 1
	wrongPurpose := append([]byte(nil), body...)
	wrongPurpose[1] = 9

	cases := map[string]string{
		"wrong prefix":  "prx_" + raw,
		"wrong length":  relayproto.TokenPrefix + raw[:len(raw)-2],
		"wrong version": relayproto.TokenPrefix + base64.RawURLEncoding.EncodeToString(wrongVersion),
		"wrong purpose": relayproto.TokenPrefix + base64.RawURLEncoding.EncodeToString(wrongPurpose),
	}
	for name, candidate := range cases {
		if _, err := parseToken(candidate); err == nil {
			t.Fatalf("%s: parseToken accepted the token", name)
		}
	}
}

func TestTokenRejectsAnotherKey(t *testing.T) {
	key := testTokenKey()
	token := issueToken(key, tokenDialer, base64.RawURLEncoding.EncodeToString(make([]byte, 16)), time.Unix(1700000000, 0), "alice", "abcd1234")
	parsed, err := parseToken(token)
	if err != nil {
		t.Fatalf("parseToken: %v", err)
	}
	var other [32]byte
	if parsed.verify(other, "alice", "abcd1234") {
		t.Fatal("the token verified under another MAC key")
	}
}

func TestTokenExpiryOnFakeClock(t *testing.T) {
	clock := newFakeClock(time.Unix(1700000000, 0))
	key := testTokenKey()
	token := issueToken(key, tokenDialer, base64.RawURLEncoding.EncodeToString(make([]byte, 16)), clock.Now().Add(15*time.Second), "alice", "abcd1234")
	parsed, err := parseToken(token)
	if err != nil {
		t.Fatalf("parseToken: %v", err)
	}
	if !parsed.verify(key, "alice", "abcd1234") {
		t.Fatal("the token did not verify")
	}
	if clock.Now().After(parsed.expiry) {
		t.Fatal("the token was already expired at issue time")
	}
	clock.Advance(16 * time.Second)
	if !clock.Now().After(parsed.expiry) {
		t.Fatal("the token did not expire after its lifetime")
	}
}

func TestDialerTag(t *testing.T) {
	key := testTokenKey()
	first := dialerTag(key, "alice", "bob")
	if !relayproto.ValidID(first) {
		t.Fatalf("dialer tag %q is not an id", first)
	}
	if again := dialerTag(key, "alice", "bob"); again != first {
		t.Fatalf("the tag changed for the same pair: %q vs %q", first, again)
	}
	if otherTarget := dialerTag(key, "alice", "carol"); otherTarget == first {
		t.Fatal("the tag did not change with the target user")
	}
	if otherDialer := dialerTag(key, "mallory", "bob"); otherDialer == first {
		t.Fatal("the tag did not change with the dialer user")
	}
	var otherKey [32]byte
	if sameKey := dialerTag(otherKey, "alice", "bob"); sameKey == first {
		t.Fatal("the tag did not change with the key")
	}
}

func FuzzParseToken(f *testing.F) {
	key := testTokenKey()
	f.Add(issueToken(key, tokenDialer, base64.RawURLEncoding.EncodeToString(make([]byte, 16)), time.Unix(1700000000, 0), "alice", "abcd1234"))
	f.Add("")
	f.Add(relayproto.TokenPrefix)
	f.Add(relayproto.TokenPrefix + "AAAA")
	f.Fuzz(func(t *testing.T, token string) {
		parsed, err := parseToken(token)
		if err == nil {
			parsed.verify(key, "alice", "abcd1234")
		}
	})
}
