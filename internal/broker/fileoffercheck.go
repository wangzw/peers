package broker

import (
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Each check returns the fixed name of the first failed member, never its value.

// Size and byte bounds of a file message's members.
const (
	maxPathBytes      = 4096
	maxNoteBytes      = 4096
	maxOfferNameBytes = 255
	maxOwnerBytes     = 256
	maxMediaTypeBytes = 127
	maxFileSize       = 1<<53 - 1
	// maxDirectCopyPathBytes is the longest direct-copy Unix socket path that
	// binds on both supported platforms.
	maxDirectCopyPathBytes = 103
)

// The closed sets of the file messages' reasons and outcomes.
var (
	declineReasons = map[string]bool{
		"declined": true, "sender_not_allowed": true, "quota": true, "no_space": true,
		"expired": true, "receiver_gone": true, "policy_unavailable": true,
		"write_refused": true, "invalid_argument": true, "not_supported": true,
	}
	resultOutcomes = map[string]bool{
		"completed": true, "failed": true, "cancelled": true, "expired": true,
	}
	// failedResultReasons is the closed set of a failed result's reason.
	failedResultReasons = map[string]bool{
		"token_rejected": true, "size_mismatch": true, "checksum_mismatch": true,
		"source_changed": true, "write_failed": true, "no_space": true,
		"connection_lost": true, "protocol_error": true,
	}
	securityReasons = map[string]bool{
		"token_rejected": true, "size_mismatch": true, "checksum_mismatch": true,
	}
	pathTypes   = map[string]bool{"file": true, "symlink": true}
	deliverySet = map[string]bool{"inline": true, "channel": true}
)

// offerCheckContext carries the wire members an offer's typed message does not
// hold: the file part's members and, for a peer's offer, the sender identity.
type offerCheckContext struct {
	// Fingerprint is the full fingerprint the offer's URL must name: the link's
	// for a peer's offer, this Broker's own for a local offer.
	Fingerprint string
	// URL is the offer's URL; for a local offer it is built from Fingerprint.
	URL string
	// Filename and MediaType are the offer's file part members.
	Filename  string
	MediaType string
	// FromPeer is true for an offer that arrived on a link; SenderID and
	// SenderRef then carry its DeliverRequest sender identity.
	FromPeer  bool
	SenderID  string
	SenderRef string
}

// offerCheck runs the complete offer check and returns the failed member's name,
// or "" when the offer passes.
func offerCheck(m *localpb.FileMessage, ctx offerCheckContext) string {
	if !canonicalUUID(m.GetOfferId()) {
		return "offer_id"
	}
	o := m.GetOffer()
	if o == nil {
		return "offer"
	}

	path, ok := exactMember("path", o.GetPath(), o.GetPathBytes())
	if !ok {
		return "path"
	}
	realPath, ok := exactMember("real_path", o.GetRealPath(), o.GetRealPathBytes())
	if !ok {
		return "real_path"
	}
	name, ok := exactMember("name", o.GetName(), o.GetNameBytes())
	if !ok {
		return "name"
	}

	if len(path) > maxPathBytes {
		return "path"
	}
	if len(realPath) > maxPathBytes {
		return "real_path"
	}
	if !strings.HasPrefix(string(path), "/") {
		return "path"
	}
	if !strings.HasPrefix(string(realPath), "/") {
		return "real_path"
	}
	if !validComponent(name) {
		return "name"
	}
	if base := pathBase(path); !bytesEqual(base, name) {
		return "name"
	}
	if o.GetName() != ctx.Filename {
		return "filename"
	}
	if len(o.GetNote()) > maxNoteBytes {
		return "note"
	}
	owner := o.GetOwner()
	if owner == nil {
		return "owner"
	}
	if len(owner.GetName()) > maxOwnerBytes {
		return "owner.name"
	}
	if !validMediaType(o.GetMediaType()) {
		return "media_type"
	}
	if ctx.MediaType != "" && o.GetMediaType() != ctx.MediaType {
		return "media_type"
	}
	if ctx.URL != offerURL(ctx.Fingerprint, m.GetOfferId()) {
		return "url"
	}
	if o.GetMode() > 0o7777 {
		return "mode"
	}
	if _, err := time.Parse(time.RFC3339, o.GetModified()); err != nil {
		return "modified"
	}
	if o.GetSize() > maxFileSize {
		return "size"
	}
	if !validSHA256(o.GetSha256()) {
		return "sha256"
	}
	if !pathTypes[o.GetPathType()] {
		return "path_type"
	}
	if !deliverySet[o.GetDelivery()] {
		return "delivery"
	}
	inline := o.GetSize() <= InlineMaxBytes
	if inline != (o.GetDelivery() == "inline") {
		return "delivery"
	}
	if o.GetDelivery() == "channel" {
		if len(o.GetKey()) != 32 {
			return "key"
		}
	} else if len(o.GetKey()) != 0 {
		return "key"
	}
	if ctx.FromPeer {
		if len(ctx.SenderID) != 64 || !isLowerHex(ctx.SenderID) || !strings.HasPrefix(ctx.SenderID, ctx.SenderRef) {
			return "sender_id"
		}
	}
	return ""
}

// kindCheck checks the members every kind other than an offer carries and the
// offer id common to all kinds, returning the failed member's name or "". The
// offer table validates inline content's raw size against the entry it holds.
func kindCheck(m *localpb.FileMessage) string {
	if !canonicalUUID(m.GetOfferId()) {
		return "offer_id"
	}
	switch kind := m.GetKind().(type) {
	case *localpb.FileMessage_Accept:
		a := kind.Accept
		if a == nil || len(a.GetToken()) != 32 {
			return "token"
		}
		if n := len(a.GetKey()); n != 0 && n != 32 {
			return "key"
		}
	case *localpb.FileMessage_Decline:
		d := kind.Decline
		if d == nil || !declineReasons[d.GetReason()] {
			return "reason"
		}
		if len(d.GetNote()) > maxNoteBytes {
			return "note"
		}
	case *localpb.FileMessage_Content:
		c := kind.Content
		if c == nil || len(c.GetToken()) != 32 {
			return "token"
		}
		if len(c.GetRaw()) > InlineMaxBytes {
			return "raw"
		}
	case *localpb.FileMessage_Result:
		r := kind.Result
		if r == nil || !resultOutcomes[r.GetOutcome()] {
			return "outcome"
		}
		switch r.GetOutcome() {
		case "completed":
			if r.GetReason() != "" {
				return "reason"
			}
		case "cancelled":
			if r.GetReason() != "cancelled" {
				return "reason"
			}
		case "expired":
			if r.GetReason() != "expired" {
				return "reason"
			}
		case "failed":
			if !failedResultReasons[r.GetReason()] {
				return "reason"
			}
		}
		if r.GetSecurityWarning() && !securityReasons[r.GetReason()] {
			return "security_warning"
		}
	case *localpb.FileMessage_Offer:
		// The offer check covers an offer.
	default:
		return "kind"
	}
	return ""
}

// directCopyCheck checks a kept LocalDirectCopy block and returns the failed
// member's name, or "" when it is valid.
func directCopyCheck(dc *localpb.LocalDirectCopy) string {
	if dc == nil {
		return ""
	}
	if len(dc.GetToken()) != 32 {
		return "local_direct_copy.token"
	}
	path := dc.GetSocketPath()
	if path == "" || len(path) > maxDirectCopyPathBytes || !strings.HasPrefix(path, "/") ||
		strings.ContainsRune(path, 0) {
		return "local_direct_copy.socket_path"
	}
	return ""
}

// exactMember returns the exact bytes of a path member: the decoded
// <member>_bytes when present, else the member's UTF-8. It reports false when
// <member>_bytes is present but is valid UTF-8 or is not the bytes whose
// replacement form the member holds.
func exactMember(member string, s string, raw []byte) ([]byte, bool) {
	if len(raw) == 0 {
		return []byte(s), true
	}
	if utf8.Valid(raw) {
		return nil, false
	}
	if s != replaceInvalidUTF8(raw) {
		return nil, false
	}
	return raw, true
}

// replaceInvalidUTF8 writes each byte of an invalid UTF-8 sequence as one U+FFFD
// and every valid rune as itself.
func replaceInvalidUTF8(b []byte) string {
	var sb strings.Builder
	sb.Grow(len(b))
	for i := 0; i < len(b); {
		r, size := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && size == 1 {
			sb.WriteRune(utf8.RuneError)
			i++
			continue
		}
		sb.Write(b[i : i+size])
		i += size
	}
	return sb.String()
}

// validComponent reports whether name is one path component: not empty, not "."
// or "..", no '/', '\\', NUL or control (Cc) character, and at most 255 bytes.
func validComponent(name []byte) bool {
	if len(name) == 0 || len(name) > maxOfferNameBytes {
		return false
	}
	if string(name) == "." || string(name) == ".." {
		return false
	}
	for _, b := range name {
		if b == '/' || b == '\\' || b == 0 {
			return false
		}
	}
	for i := 0; i < len(name); {
		r, size := utf8.DecodeRune(name[i:])
		if r != utf8.RuneError || size > 1 {
			if unicode.Is(unicode.Cc, r) {
				return false
			}
		}
		i += size
	}
	return true
}

// pathBase returns the last component of an absolute POSIX path's exact bytes.
func pathBase(path []byte) []byte {
	if i := lastSlash(path); i >= 0 {
		return path[i+1:]
	}
	return path
}

func lastSlash(b []byte) int {
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] == '/' {
			return i
		}
	}
	return -1
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// validMediaType reports whether mt is "type/subtype": one '/', each part 1 to
// 63 bytes of ASCII letters, digits and !#$&-^_.+, each beginning with a letter
// or digit, and at most 127 bytes in all.
func validMediaType(mt string) bool {
	if mt == "" || len(mt) > maxMediaTypeBytes {
		return false
	}
	slash := strings.IndexByte(mt, '/')
	if slash <= 0 || slash != strings.LastIndexByte(mt, '/') {
		return false
	}
	return validMediaTypePart(mt[:slash]) && validMediaTypePart(mt[slash+1:])
}

func validMediaTypePart(p string) bool {
	if len(p) == 0 || len(p) > 63 {
		return false
	}
	if !isAlnum(p[0]) {
		return false
	}
	for i := 0; i < len(p); i++ {
		c := p[i]
		if isAlnum(c) {
			continue
		}
		switch c {
		case '!', '#', '$', '&', '-', '^', '_', '.', '+':
		default:
			return false
		}
	}
	return true
}

func isAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// validSHA256 reports whether s is 64 lowercase hexadecimal digits.
func validSHA256(s string) bool {
	return len(s) == 64 && isLowerHex(s)
}

// isLowerHex reports whether s is made only of lowercase hexadecimal digits.
func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isLowerHexDigit(s[i]) {
			return false
		}
	}
	return true
}

func isLowerHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
}

// canonicalUUID reports whether s is a canonical lowercase UUID: the 8-4-4-4-12
// lowercase hexadecimal shape, with no version or variant check.
func canonicalUUID(s string) bool {
	if len(s) != uuidLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		switch i {
		case 8, 13, 18, 23:
			if s[i] != '-' {
				return false
			}
		default:
			if !isLowerHexDigit(s[i]) {
				return false
			}
		}
	}
	return true
}
