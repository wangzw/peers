package relayproto

import (
	"strings"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

const (
	// crockfordLower is the lowercase alphabet of a rendezvous id, key id and
	// relay API key.
	crockfordLower = "0123456789abcdefghjkmnpqrstvwxyz"
	// base64URLAlphabet is the unpadded base64url alphabet of ids, tokens and
	// nonces.
	base64URLAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
)

// Purpose is a relayed connection's connection type.
type Purpose string

const (
	// PurposeLink is a link or a pairing handshake.
	PurposeLink Purpose = "link"
	// PurposeFile is a file-transfer connection.
	PurposeFile Purpose = "file"
)

// ValidPurpose reports whether p is one of the defined connection types.
func ValidPurpose(p Purpose) bool {
	switch p {
	case PurposeLink, PurposeFile:
		return true
	}
	return false
}

// ValidRendezvousID reports whether s is a rendezvous id of the wire form:
// exactly relayaddr.IDLength lowercase characters of
// 0123456789abcdefghjkmnpqrstvwxyz.
func ValidRendezvousID(s string) bool {
	return len(s) == relayaddr.IDLength && allIn(s, crockfordLower)
}

// ValidUser reports whether s is a relay user name: 1 to 32 characters of
// [a-z0-9][a-z0-9_-]*.
func ValidUser(s string) bool {
	if len(s) < 1 || len(s) > 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			continue
		}
		if i > 0 && (c == '_' || c == '-') {
			continue
		}
		return false
	}
	return true
}

// ValidKeyID reports whether s is a relay API key id: 8 lowercase characters of
// 0123456789abcdefghjkmnpqrstvwxyz.
func ValidKeyID(s string) bool {
	return len(s) == 8 && allIn(s, crockfordLower)
}

// ValidID reports whether s is a registration id, dial id or dialer tag: 22
// base64url characters.
func ValidID(s string) bool {
	return len(s) == 22 && allIn(s, base64URLAlphabet)
}

// ValidToken reports whether s is a data-plane token: TokenPrefix followed by
// 78 base64url characters.
func ValidToken(s string) bool {
	rest, ok := strings.CutPrefix(s, TokenPrefix)
	return ok && len(rest) == 78 && allIn(rest, base64URLAlphabet)
}

// ValidNonce reports whether s is a nonce: 43 base64url characters.
func ValidNonce(s string) bool {
	return len(s) == 43 && allIn(s, base64URLAlphabet)
}

// ValidCodeForm reports whether s has the form of a protocol error code: 1 to
// 32 characters of [a-z0-9_].
func ValidCodeForm(s string) bool {
	if len(s) < 1 || len(s) > 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' {
			continue
		}
		return false
	}
	return true
}

// ValidAPIKey reports whether s is a relay API key: APIKeyPrefix followed by 52
// lowercase characters of 0123456789abcdefghjkmnpqrstvwxyz.
func ValidAPIKey(s string) bool {
	rest, ok := strings.CutPrefix(s, APIKeyPrefix)
	return ok && len(rest) == 52 && allIn(rest, crockfordLower)
}

// allIn reports whether every byte of s is in alphabet.
func allIn(s, alphabet string) bool {
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(alphabet, s[i]) < 0 {
			return false
		}
	}
	return true
}
