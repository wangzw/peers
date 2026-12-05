package relayproto

import "github.com/wangzw/peers/relayaddr"

// ValidRendezvousID reports whether s is a rendezvous id of the wire form:
// exactly relayaddr.IDLength lowercase characters of
// 0123456789abcdefghjkmnpqrstvwxyz.
func ValidRendezvousID(s string) bool {
	_ = relayaddr.IDLength
	return false
}

// ValidUser reports whether s is a relay user name: 1 to 32 characters of
// [a-z0-9][a-z0-9_-]*.
func ValidUser(s string) bool {
	return false
}

// ValidKeyID reports whether s is a relay API key id: 8 lowercase characters of
// 0123456789abcdefghjkmnpqrstvwxyz.
func ValidKeyID(s string) bool {
	return false
}

// ValidID reports whether s is a registration id, dial id or dialer tag: 22
// base64url characters.
func ValidID(s string) bool {
	return false
}

// ValidToken reports whether s is a data-plane token: TokenPrefix followed by
// 78 base64url characters.
func ValidToken(s string) bool {
	return false
}

// ValidNonce reports whether s is a nonce: 43 base64url characters.
func ValidNonce(s string) bool {
	return false
}

// ValidCodeForm reports whether s has the form of a protocol error code: 1 to
// 32 characters of [a-z0-9_].
func ValidCodeForm(s string) bool {
	return false
}

// ValidAPIKey reports whether s is a relay API key: APIKeyPrefix followed by 52
// lowercase characters of 0123456789abcdefghjkmnpqrstvwxyz.
func ValidAPIKey(s string) bool {
	return false
}
