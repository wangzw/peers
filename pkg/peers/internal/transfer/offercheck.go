package transfer

import (
	"bytes"
	"time"
	"unicode/utf8"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// CheckOffer runs the engine's offer check and returns the name of the first
// member that fails its rule, or ok true. fromFingerprint is the full
// fingerprint of the Broker the offer came from, taken from
// sender_unique_address.
func CheckOffer(m *localpb.FileMessage, fromFingerprint string) (field string, ok bool) {
	if m == nil {
		return "offer", false
	}
	if !ValidOfferID(m.GetOfferId()) {
		return "offer_id", false
	}
	offer := m.GetOffer()
	if offer == nil {
		return "offer", false
	}
	if !validFingerprint(fromFingerprint) {
		return "sender_unique_address", false
	}
	path, valid := exactMember(offer.GetPath(), offer.GetPathBytes())
	if !valid {
		return "path_bytes", false
	}
	if !isAbsolute(path) || len(path) > MaxPathBytes {
		return "path", false
	}
	realPath, valid := exactMember(offer.GetRealPath(), offer.GetRealPathBytes())
	if !valid {
		return "real_path_bytes", false
	}
	if !isAbsolute(realPath) || len(realPath) > MaxPathBytes {
		return "real_path", false
	}
	name, valid := exactMember(offer.GetName(), offer.GetNameBytes())
	if !valid {
		return "name_bytes", false
	}
	if _, component := checkComponent(string(name)); !component || !bytes.Equal(baseOf(path), name) {
		return "name", false
	}
	if len(offer.GetNote()) > MaxNoteBytes {
		return "note", false
	}
	if owner := offer.GetOwner(); owner != nil && len(owner.GetName()) > MaxOwnerBytes {
		return "owner.name", false
	}
	if !validMediaType(offer.GetMediaType()) {
		return "media_type", false
	}
	if offer.GetMode() > 0o7777 {
		return "mode", false
	}
	if !validTimestamp(offer.GetModified()) {
		return "modified", false
	}
	if offer.GetPathType() != "file" && offer.GetPathType() != "symlink" {
		return "path_type", false
	}
	if offer.GetSize() > maxOfferSize {
		return "size", false
	}
	if !validSHA256(offer.GetSha256()) {
		return "sha256", false
	}
	delivery := "channel"
	if offer.GetSize() <= InlineMax {
		delivery = "inline"
	}
	if offer.GetDelivery() != delivery {
		return "delivery", false
	}
	if delivery == "channel" {
		if len(offer.GetKey()) != 32 {
			return "key", false
		}
	} else if len(offer.GetKey()) != 0 {
		return "key", false
	}
	return "", true
}

// ValidOfferID reports whether id is a canonical lowercase UUID. The version and
// variant digits are not checked.
func ValidOfferID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if id[i] != '-' {
				return false
			}
			continue
		}
		if !isLowerHex(id[i]) {
			return false
		}
	}
	return true
}

// exactMember returns a member's exact bytes: the <member>_bytes when they are
// present, otherwise the member's UTF-8. A member that is not UTF-8 without
// its bytes, bytes that are valid UTF-8, and a member that is not the bytes'
// replacement form are malformed.
func exactMember(text string, raw []byte) ([]byte, bool) {
	if len(raw) == 0 {
		if !utf8.ValidString(text) {
			return nil, false
		}
		return []byte(text), true
	}
	if utf8.Valid(raw) {
		return nil, false
	}
	if text != replaceInvalid(string(raw)) {
		return nil, false
	}
	return raw, true
}

// isAbsolute reports whether b begins with a slash.
func isAbsolute(b []byte) bool {
	return len(b) > 0 && b[0] == '/'
}

// baseOf returns the part of b after its last slash, or b when it has none.
func baseOf(b []byte) []byte {
	if i := bytes.LastIndexByte(b, '/'); i >= 0 {
		return b[i+1:]
	}
	return b
}

// validFingerprint reports whether s is a full 64-digit lowercase fingerprint.
func validFingerprint(s string) bool {
	return len(s) == 64 && allLowerHex(s)
}

// validSHA256 reports whether s is 64 lowercase hexadecimal digits.
func validSHA256(s string) bool {
	return len(s) == 64 && allLowerHex(s)
}

// allLowerHex reports whether every byte of s is a lowercase hexadecimal digit.
func allLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isLowerHex(s[i]) {
			return false
		}
	}
	return len(s) > 0
}

// isLowerHex reports whether c is 0-9 or a-f.
func isLowerHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f'
}

// validTimestamp reports whether s parses as an RFC 3339 timestamp.
func validTimestamp(s string) bool {
	_, err := time.Parse(time.RFC3339, s)
	return err == nil
}
