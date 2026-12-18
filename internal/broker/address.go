package broker

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// MaxAddressRunes is the rune limit of a formatted agent address.
const MaxAddressRunes = 64

// MaxAddressBytes is the byte limit of a formatted agent address.
const MaxAddressBytes = 200

// FingerprintPrefixLen is the number of fingerprint hex digits an agent address
// renders for the Broker part.
const FingerprintPrefixLen = 12

// MinFingerprintPrefixLen is the shortest fingerprint prefix an agent address
// accepts as the Broker part.
const MinFingerprintPrefixLen = 8

// AgentID identifies a local agent: 64 lowercase hexadecimal characters derived
// from the agent's inbox socket path.
type AgentID string

// ErrBadSocketPath is returned by AgentIDFor for a socket path that cannot
// identify an agent: an empty path, a relative path, or a path containing a
// ".." element.
var ErrBadSocketPath = errors.New("inbox socket path must be absolute and must not contain a dot-dot element")

// AgentIDFor derives the agent ID for an inbox socket path. It returns the ID
// and the cleaned path used to derive it. The ".." check runs before cleaning,
// because Clean would resolve a traversal and hide it.
func AgentIDFor(socketPath string) (AgentID, string, error) {
	if socketPath == "" || !filepath.IsAbs(socketPath) {
		return "", "", ErrBadSocketPath
	}
	for _, elem := range strings.Split(socketPath, "/") {
		if elem == ".." {
			return "", "", ErrBadSocketPath
		}
	}
	p := filepath.Clean(socketPath)
	sum := sha256.Sum256([]byte("session:" + p))
	return AgentID(hex.EncodeToString(sum[:])), p, nil
}

// AgentIDForStable derives the agent ID for a stable identifier of an adapter
// that names no inbox socket, such as a Codex thread: the SHA-256 of
// "session:acct/<uid>/<stableID>".
func AgentIDForStable(uid uint32, stableID string) AgentID {
	input := "acct/" + strconv.FormatUint(uint64(uid), 10) + "/" + stableID
	sum := sha256.Sum256([]byte("session:" + input))
	return AgentID(hex.EncodeToString(sum[:]))
}

// ComputeRefs returns a disambiguation ref for every unique ID in ids. The ref
// is the shortest prefix of 6 to 12 characters that no other ID shares. An ID
// whose first 12 characters collide with another ID's gets 12 characters.
func ComputeRefs(ids []AgentID) map[AgentID]string {
	unique := make([]AgentID, 0, len(ids))
	seen := make(map[AgentID]bool, len(ids))
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			unique = append(unique, id)
		}
	}
	refs := make(map[AgentID]string, len(unique))
	for _, id := range unique {
		length := 12
		for l := 6; l <= 12; l++ {
			if l > len(id) {
				break
			}
			collides := false
			for _, other := range unique {
				if other == id || l > len(other) {
					continue
				}
				if id[:l] == other[:l] {
					collides = true
					break
				}
			}
			if !collides {
				length = l
				break
			}
		}
		if length > len(id) {
			length = len(id)
		}
		refs[id] = string(id[:length])
	}
	return refs
}

// NameUsable normalizes a raw session name and reports whether the broker may
// register it. A name is unusable when it is empty after normalization, its
// cleaned signature is empty, or it contains "@" or "*".
func NameUsable(raw string) (string, bool) {
	n, _, usable := NameUsableDetail(raw)
	return n, usable
}

// NameUsableDetail is NameUsable with an explanation. It applies the same
// rules in the same order and returns the normalized name, the detail and
// whether the name is usable. detail is empty when the name is usable; when it
// is not, detail names the first failing rule for the model.
func NameUsableDetail(raw string) (string, string, bool) {
	n := envelope.NormalizeName(raw)
	switch {
	case n == "":
		return n, "the session name is empty", false
	case envelope.CleanSignature(n) == "":
		return n, "the session name has no characters a receiver can read", false
	case strings.Contains(n, "@"):
		return n, `the session name contains "@"`, false
	case strings.Contains(n, "*"):
		return n, `the session name contains "*"`, false
	}
	return n, "", true
}

// ValidAlias reports whether alias is a valid Broker alias: 1 to
// config.AliasMaxLen bytes drawn from [A-Za-z0-9._-].
func ValidAlias(alias string) bool {
	if len(alias) < 1 || len(alias) > config.AliasMaxLen {
		return false
	}
	return aliasCharsValid(alias)
}

func aliasCharsValid(alias string) bool {
	for i := 0; i < len(alias); i++ {
		c := alias[i]
		switch {
		case c >= 'a' && c <= 'z':
		case c >= 'A' && c <= 'Z':
		case c >= '0' && c <= '9':
		case c == '.', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// FormatDisplay renders name@alias, adding " [ref]" after the name when needRef
// is set, the name changes under CleanSignature, or the cleaned name itself ends
// with " [<6 to 12 lowercase hex>]". A result over MaxAddressRunes or
// MaxAddressBytes carries the ref and shortens the name from the end until it
// fits.
//
// A caller that may render a shortened name must pass the full twelve-character
// ref: a shortened address resolves only with that full ref.
//
// name must already be normalized with envelope.NormalizeName; FormatDisplay
// applies envelope.CleanSignature to it but does not normalize it. FormatDisplay
// panics on a ref that is not 6 to 12 lowercase hexadecimal characters or an
// alias that fails ValidAlias.
func FormatDisplay(name, ref, alias string, needRef bool) string {
	out, _ := formatDisplay(name, ref, alias, needRef)
	return out
}

func addressNameTruncates(name, ref, alias string, needRef bool) bool {
	_, truncated := formatDisplay(name, ref, alias, needRef)
	return truncated
}

// maxAddressAlias is the longest alias any viewer can use, so a name that fits
// at it fits at every shorter alias.
func maxAddressAlias() string {
	return strings.Repeat("a", config.AliasMaxLen)
}

func formatDisplay(name, ref, alias string, needRef bool) (string, bool) {
	if !validRef(ref) {
		panic("broker: FormatDisplay: ref must be 6 to 12 lowercase hex characters")
	}
	if !ValidAlias(alias) {
		panic("broker: FormatDisplay: alias is not valid")
	}
	clean := envelope.CleanSignature(name)
	if clean != name || endsWithRef(clean) {
		needRef = true
	}
	render := func(n string, withRef bool) string {
		if withRef {
			return n + " [" + ref + "]@" + alias
		}
		return n + "@" + alias
	}
	fits := func(s string) bool {
		return utf8.RuneCountInString(s) <= MaxAddressRunes && len(s) <= MaxAddressBytes
	}
	out := render(clean, needRef)
	if fits(out) {
		return out, false
	}
	runes := []rune(clean)
	for len(runes) > 0 {
		runes = runes[:len(runes)-1]
		out = render(string(runes), true)
		if fits(out) {
			return out, true
		}
	}
	return render("", true), true
}

func validRef(ref string) bool {
	if len(ref) < 6 || len(ref) > 12 {
		return false
	}
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		if c >= '0' && c <= '9' {
			continue
		}
		if c >= 'a' && c <= 'f' {
			continue
		}
		return false
	}
	return true
}

// BrokerRef is the Broker part of an agent address: an alias, or a fingerprint
// prefix when Text is 8 to 64 hex digits.
type BrokerRef struct {
	// Text is the part as written.
	Text string
	// Fingerprint is true when the part can only be a fingerprint prefix.
	// ParseAddress sets it for the part after "#" and leaves it false for
	// 25 to 64 hex digits after "@"; ParseBrokerRef sets it when the value is
	// not a valid alias.
	Fingerprint bool
	// CaseInsensitive reports that Text may be read as a fingerprint prefix in
	// either case; only ParseBrokerRef sets it, because an agent address reads
	// an uppercase hex part as an alias.
	CaseInsensitive bool
}

// Address is the parsed form of any of the three agent address forms.
type Address struct {
	// Name is the agent's name, not normalized; the caller normalizes it.
	Name string
	// Ref is the disambiguator, empty when the address carries none.
	Ref string
	// Alias is the alias between "@" and "#" in a sender field, else empty.
	Alias string
	// Broker is what resolution matches.
	Broker BrokerRef
}

// AddressError reports that text is not one of the three agent address forms.
type AddressError struct {
	// Text is the input as written.
	Text string
}

// Error implements error.
func (e *AddressError) Error() string {
	return fmt.Sprintf("%q is not an agent address: write name@alias, name [ref]@fingerprint, or copy a message's sender", e.Text)
}

// Code returns the Local interface error code for an invalid address.
func (e *AddressError) Code() localpb.ErrorCode {
	return localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT
}

// Unwrap exposes the error as a Local interface *Error, so toStatus maps it to
// INVALID_ARGUMENT.
func (e *AddressError) Unwrap() error {
	return &Error{Code: e.Code(), Message: e.Error()}
}

// ParseAddress reads any of the three agent address forms: name@alias,
// name [ref]@fingerprint and name [ref]@alias#fingerprint. It splits at the last
// "@" and, after it, at a "#" followed by 8 to 64 lowercase hex at the end,
// which makes the input a sender field. Otherwise the text after the last "@" is
// a BrokerRef that may be an alias or a fingerprint prefix, and resolution
// decides which; a "#" whose suffix is not a fingerprint prefix belongs to that
// BrokerRef text, which then names no Broker. A malformed address returns an
// *AddressError. It performs no normalization; the caller normalizes the name.
func ParseAddress(s string) (Address, error) {
	at := strings.LastIndexByte(s, '@')
	if at < 0 {
		return Address{}, &AddressError{Text: s}
	}
	addr := Address{}
	addr.Name, addr.Ref = splitNameRef(s[:at])
	if addr.Name == "" {
		return Address{}, &AddressError{Text: s}
	}

	after := s[at+1:]
	if hash := strings.LastIndexByte(after, '#'); hash >= 0 {
		alias, prefix := after[:hash], after[hash+1:]
		if !ValidAlias(alias) {
			return Address{}, &AddressError{Text: s}
		}
		if isFingerprintPrefix(prefix) {
			addr.Alias = alias
			addr.Broker = BrokerRef{Text: prefix, Fingerprint: true}
			return addr, nil
		}
		// The "#" is part of the Broker reference text, which is read as an
		// alias and so names no Broker.
		addr.Broker = BrokerRef{Text: after}
		return addr, nil
	}
	if !isFingerprintPrefix(after) && !ValidAlias(after) {
		return Address{}, &AddressError{Text: s}
	}
	addr.Broker = BrokerRef{Text: after}
	return addr, nil
}

// splitNameRef splits a name part into its name and optional trailing
// " [ref]" disambiguator of 6 to 12 lowercase hex characters.
func splitNameRef(part string) (name, ref string) {
	name = part
	if strings.HasSuffix(name, "]") {
		if j := strings.LastIndex(name, " ["); j >= 0 {
			if candidate := name[j+2 : len(name)-1]; validRef(candidate) {
				return name[:j], candidate
			}
		}
	}
	return name, ""
}

// endsWithRef reports whether name ends with a space, "[", 6 to 12 lowercase
// hex digits and "]", the shape parsing reads as a disambiguator.
func endsWithRef(name string) bool {
	_, ref := splitNameRef(name)
	return ref != ""
}

func isFingerprintPrefix(s string) bool {
	if len(s) < MinFingerprintPrefixLen || len(s) > 2*32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			continue
		}
		if c >= 'a' && c <= 'f' {
			continue
		}
		return false
	}
	return true
}

// ParseBrokerRef reads a standalone Broker reference: an alias, or 8 to 64 hex
// digits in either case. A value that is also a valid alias is read as an alias
// too, so it matches both by alias and by prefix. ok is false for anything else.
func ParseBrokerRef(s string) (BrokerRef, bool) {
	if len(s) >= MinFingerprintPrefixLen && len(s) <= 2*32 && isHexEitherCase(s) {
		return BrokerRef{Text: s, Fingerprint: !ValidAlias(s), CaseInsensitive: true}, true
	}
	if ValidAlias(s) {
		return BrokerRef{Text: s}, true
	}
	return BrokerRef{}, false
}

func isHexEitherCase(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'f':
		case c >= 'A' && c <= 'F':
		default:
			return false
		}
	}
	return true
}

// FingerprintPrefix renders the first 12 lowercase hex digits of fp, the Broker
// part of a unique address and of a sender field.
func FingerprintPrefix(fp [32]byte) string {
	return hex.EncodeToString(fp[:])[:FingerprintPrefixLen]
}

// FormatUnique renders the unique address: the whole name, its always-present
// disambiguator, "@" and fp's fingerprint prefix. It never cleans or shortens
// the name; name must already be normalized. It panics on a ref that is not 6 to
// 12 lowercase hex characters.
func FormatUnique(name, ref string, fp [32]byte) string {
	if !validRef(ref) {
		panic("broker: FormatUnique: ref must be 6 to 12 lowercase hex characters")
	}
	return name + " [" + ref + "]@" + FingerprintPrefix(fp)
}

// FormatUniqueFull renders the unique address with fp's full 64-digit
// fingerprint, the form the local interface's sender_unique_address carries on a
// file message. Like FormatUnique it never cleans or shortens the name and
// panics on an invalid ref.
func FormatUniqueFull(name, ref string, fp [32]byte) string {
	if !validRef(ref) {
		panic("broker: FormatUniqueFull: ref must be 6 to 12 lowercase hex characters")
	}
	return name + " [" + ref + "]@" + hex.EncodeToString(fp[:])
}

// FormatSender renders the sender field: the display address, "#" and fp's
// 12-character fingerprint prefix. Like FormatDisplay it cleans the name and,
// when the result does not fit MaxAddressRunes or MaxAddressBytes, shortens the
// name from the end and attaches the full ref; the alias and the prefix are
// never shortened. A caller that may render a shortened name must pass the full
// twelve-character ref: a shortened field resolves only with that full ref. ok is
// false where signatureFor is false: an empty cleaned name, an invalid alias or
// ref, or a result CleanSignature would rewrite.
func FormatSender(name, ref, alias string, needRef bool, fp [32]byte) (string, bool) {
	out, _, ok := formatSender(name, ref, alias, needRef, fp)
	return out, ok
}

// senderFieldTruncates reports whether the sender field for name would be
// shortened at alias. Callers use it to force the full ref when a reply must
// carry one.
func senderFieldTruncates(name, ref, alias string, needRef bool) bool {
	_, truncated, ok := formatSender(name, ref, alias, needRef, [32]byte{})
	return ok && truncated
}

// SenderFieldReason identifies the rule that kept SenderFieldWithoutRef from
// rendering a sender field.
type SenderFieldReason string

const (
	// SenderFieldReasonInvalidName reports a name that envelope.CheckName refuses
	// after normalization.
	SenderFieldReasonInvalidName SenderFieldReason = "invalid name"
	// SenderFieldReasonInvalidAlias reports an alias that ValidAlias refuses.
	SenderFieldReasonInvalidAlias SenderFieldReason = "invalid alias"
	// SenderFieldReasonTooLong reports a name or sender field over MaxAddressRunes
	// code points or MaxAddressBytes bytes.
	SenderFieldReasonTooLong SenderFieldReason = "too long"
	// SenderFieldReasonChangedByCleaning reports a name that
	// envelope.CleanSignature would rewrite.
	SenderFieldReasonChangedByCleaning SenderFieldReason = "changed by cleaning"
	// SenderFieldReasonEndsLikeDisambiguator reports a name that ends like a
	// disambiguator.
	SenderFieldReasonEndsLikeDisambiguator SenderFieldReason = "ends like a disambiguator"
)

// SenderFieldError reports that SenderFieldWithoutRef refused a name or alias.
type SenderFieldError struct {
	// Reason is the first rule the name or alias broke.
	Reason SenderFieldReason
	name   string
	alias  string
	detail string
}

// Error returns a message naming the reason and quoting the name.
func (e *SenderFieldError) Error() string {
	switch e.Reason {
	case SenderFieldReasonInvalidName:
		return fmt.Sprintf("name %q is not usable: %s", e.name, e.detail)
	case SenderFieldReasonInvalidAlias:
		return fmt.Sprintf("alias %q for name %q is not valid: use 1 to %d characters from letters, digits, \".\", \"_\" and \"-\"", e.alias, e.name, config.AliasMaxLen)
	case SenderFieldReasonTooLong:
		return fmt.Sprintf("sender field for name %q is too long: it must fit within %d code points and %d bytes", e.name, MaxAddressRunes, MaxAddressBytes)
	case SenderFieldReasonChangedByCleaning:
		return fmt.Sprintf("name %q changes when cleaned for sending; use a name cleaning leaves unchanged", e.name)
	case SenderFieldReasonEndsLikeDisambiguator:
		return fmt.Sprintf("name %q ends like a disambiguator; use a name that does not end with a space and a bracketed ref", e.name)
	default:
		return fmt.Sprintf("name %q cannot be rendered as a sender field (%s)", e.name, e.Reason)
	}
}

// SenderFieldWithoutRef renders the plain sender field for name and alias: the
// normalized name, "@", alias and "#" followed by fp's 12 lowercase hex
// fingerprint prefix. It applies envelope.NormalizeName and envelope.CheckName to
// name and returns a *SenderFieldError when the name is invalid, the alias fails
// ValidAlias, the normalized name has more than MaxAddressRunes code points,
// envelope.CleanSignature changes the normalized name, the name ends like a
// disambiguator, or the field would exceed MaxAddressRunes code points or
// MaxAddressBytes bytes. It panics only if a classified input does not render as
// the plain field, which is an internal defect.
func SenderFieldWithoutRef(name, alias string, fp [32]byte) (string, error) {
	normalized := envelope.NormalizeName(name)
	if err := envelope.CheckName(normalized); err != nil {
		return "", &SenderFieldError{Reason: SenderFieldReasonInvalidName, name: name, detail: err.Error()}
	}
	suffix := "#" + FingerprintPrefix(fp)
	if reason := senderFieldPlainReason(normalized, alias, suffix); reason != "" {
		return "", &SenderFieldError{Reason: reason, name: name, alias: alias}
	}
	out, _, ok := formatSender(normalized, senderFieldPlainRef, alias, false, fp)
	if !ok || out != normalized+"@"+alias+suffix {
		panic("broker: SenderFieldWithoutRef: classified input did not render as the plain sender field")
	}
	return out, nil
}

// formatSender rejects an invalid ref even when it renders no ref, so
// SenderFieldWithoutRef passes this valid placeholder, which the plain form never
// renders.
const senderFieldPlainRef = "000000"

// senderFieldPlainReason classifies a normalized name that already passed
// envelope.CheckName, and alias, for the plain field ending with suffix.
func senderFieldPlainReason(normalized, alias, suffix string) SenderFieldReason {
	if !ValidAlias(alias) {
		return SenderFieldReasonInvalidAlias
	}
	if utf8.RuneCountInString(normalized) > MaxAddressRunes {
		return SenderFieldReasonTooLong
	}
	clean := envelope.CleanSignature(normalized)
	if clean != normalized {
		return SenderFieldReasonChangedByCleaning
	}
	if endsWithRef(clean) {
		return SenderFieldReasonEndsLikeDisambiguator
	}
	if !senderFieldFits(normalized + "@" + alias + suffix) {
		return SenderFieldReasonTooLong
	}
	return ""
}

func senderFieldFits(s string) bool {
	return utf8.RuneCountInString(s) <= MaxAddressRunes && len(s) <= MaxAddressBytes
}

func formatSender(name, ref, alias string, needRef bool, fp [32]byte) (out string, truncated, ok bool) {
	if envelope.CleanSignature(name) == "" {
		return "", false, false
	}
	if !ValidAlias(alias) {
		return "", false, false
	}
	if !validRef(ref) {
		return "", false, false
	}
	clean := envelope.CleanSignature(name)
	if clean != name || endsWithRef(clean) {
		needRef = true
	}
	suffix := "#" + FingerprintPrefix(fp)
	render := func(n string, withRef bool) string {
		if withRef {
			return n + " [" + ref + "]@" + alias + suffix
		}
		return n + "@" + alias + suffix
	}
	out = render(clean, needRef)
	if senderFieldFits(out) {
		return out, false, true
	}
	truncated = true
	runes := []rune(clean)
	for len(runes) > 0 {
		runes = runes[:len(runes)-1]
		out = render(string(runes), true)
		if senderFieldFits(out) {
			break
		}
	}
	if envelope.CleanSignature(out) != out {
		return "", false, false
	}
	return out, truncated, true
}
