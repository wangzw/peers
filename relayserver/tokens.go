package relayserver

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"time"

	"github.com/wangzw/peers/relayproto"
)

const (
	// tokenVersion is the only token payload version this package issues.
	tokenVersion byte = 2
	// tokenLabel starts the MAC input.
	tokenLabel = "peers relay token v2"
	// dialerTagLabel starts the dialer tag's HMAC input.
	dialerTagLabel = "peers relay dialer tag"
	// tokenPayloadLen is the fixed part of a token body: version, purpose, dial
	// id and expiry.
	tokenPayloadLen = 1 + 1 + 16 + 8
	// tokenMACLen is the length of the HMAC-SHA256 over the payload, the relay
	// user and the key id.
	tokenMACLen = 32
	// tokenBodyLen is the decoded token body: payload and MAC.
	tokenBodyLen = tokenPayloadLen + tokenMACLen
	// dialerTagLen is the number of HMAC bytes a dialer tag carries.
	dialerTagLen = 16
)

// tokenPurpose tells the two tokens of one dial apart.
type tokenPurpose byte

const (
	// tokenDialer is the dialer's data-connection token.
	tokenDialer tokenPurpose = 1
	// tokenTarget is the target's data-connection token.
	tokenTarget tokenPurpose = 2
)

// token errors, reported as the protocol codes of /v2/connect.
var (
	errTokenInvalid = errors.New("relayserver: token invalid")
	errTokenExpired = errors.New("relayserver: token expired")
)

// parsedToken is a token whose form is valid and whose MAC the caller has still
// to check against the dial record it names.
type parsedToken struct {
	dialID  string
	purpose tokenPurpose
	expiry  time.Time
	mac     []byte
}

// newMACKey reads the one 32-byte key the server signs tokens with.
func newMACKey(r io.Reader) ([32]byte, error) {
	var key [32]byte
	if _, err := io.ReadFull(r, key[:]); err != nil {
		return [32]byte{}, err
	}
	return key, nil
}

// issueToken returns a token binding a purpose, dial id, expiry, relay user and
// key id under key.
func issueToken(key [32]byte, purpose tokenPurpose, dialID string, expiry time.Time, user, keyID string) string {
	raw, ok := decodeID(dialID)
	if !ok {
		return ""
	}
	payload := make([]byte, 0, tokenPayloadLen)
	payload = append(payload, tokenVersion, byte(purpose))
	payload = append(payload, raw...)
	var when [8]byte
	binary.BigEndian.PutUint64(when[:], uint64(expiry.UnixMilli()))
	payload = append(payload, when[:]...)

	sum := tokenHMAC(key, payload, user, keyID)
	body := append(payload, sum...)
	return relayproto.TokenPrefix + base64.RawURLEncoding.EncodeToString(body)
}

// parseToken checks a token's form and returns its parts. The MAC is not
// checked here.
func parseToken(token string) (parsedToken, error) {
	if !relayproto.ValidToken(token) {
		return parsedToken{}, errTokenInvalid
	}
	body, err := base64.RawURLEncoding.DecodeString(token[len(relayproto.TokenPrefix):])
	if err != nil || len(body) != tokenBodyLen {
		return parsedToken{}, errTokenInvalid
	}
	if body[0] != tokenVersion {
		return parsedToken{}, errTokenInvalid
	}
	purpose := tokenPurpose(body[1])
	if purpose != tokenDialer && purpose != tokenTarget {
		return parsedToken{}, errTokenInvalid
	}
	dialID := base64.RawURLEncoding.EncodeToString(body[2:18])
	if !relayproto.ValidID(dialID) {
		return parsedToken{}, errTokenInvalid
	}
	expiry := time.UnixMilli(int64(binary.BigEndian.Uint64(body[18:26])))
	mac := make([]byte, tokenMACLen)
	copy(mac, body[tokenPayloadLen:])
	return parsedToken{dialID: dialID, purpose: purpose, expiry: expiry, mac: mac}, nil
}

// verify reports whether the token's MAC was computed under key for user and
// keyID.
func (t parsedToken) verify(key [32]byte, user, keyID string) bool {
	raw, ok := decodeID(t.dialID)
	if !ok {
		return false
	}
	payload := make([]byte, 0, tokenPayloadLen)
	payload = append(payload, tokenVersion, byte(t.purpose))
	payload = append(payload, raw...)
	var when [8]byte
	binary.BigEndian.PutUint64(when[:], uint64(t.expiry.UnixMilli()))
	payload = append(payload, when[:]...)
	return hmac.Equal(t.mac, tokenHMAC(key, payload, user, keyID))
}

// tokenHMAC returns the MAC over the label, the payload, the relay user and the
// key id.
func tokenHMAC(key [32]byte, payload []byte, user, keyID string) []byte {
	h := hmac.New(sha256.New, key[:])
	h.Write([]byte(tokenLabel))
	h.Write([]byte{0})
	h.Write(payload)
	h.Write([]byte(user))
	h.Write([]byte{0})
	h.Write([]byte(keyID))
	return h.Sum(nil)
}

// dialerTag returns the opaque tag a dial shows the target it reaches: the
// first 16 bytes of HMAC-SHA256 under key over the two relay users.
func dialerTag(key [32]byte, dialerUser, targetUser string) string {
	h := hmac.New(sha256.New, key[:])
	h.Write([]byte(dialerTagLabel))
	h.Write([]byte{0})
	h.Write([]byte(dialerUser))
	h.Write([]byte{0})
	h.Write([]byte(targetUser))
	sum := h.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(sum[:dialerTagLen])
}

// decodeID returns the 16 bytes a 22-character base64url id encodes.
func decodeID(id string) ([]byte, bool) {
	if !relayproto.ValidID(id) {
		return nil, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(id)
	if err != nil || len(raw) != 16 {
		return nil, false
	}
	return raw, true
}
