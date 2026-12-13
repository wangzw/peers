package envelope

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// FileNoticeSender is the from-name of every file-transfer notice. It contains no
// "@", so no agent's sender field can equal it, and SignatureIntact accepts it.
const FileNoticeSender = "peers file transfer"

// MaxNoticeFieldBytes is the longest quoted form of one string from the other side
// of a transfer in a file-transfer notice or a transfer listing.
const MaxNoticeFieldBytes = 8192

// noticeTruncatedMarker is appended inside the JSON string literal in place of the
// tail QuoteUntrustedMax cut off. The shortest truncated form is `"` + the marker +
// `"`, 14 bytes.
const noticeTruncatedMarker = " [truncated]"

// QuoteUntrusted returns s as a JSON string literal in which, beyond JSON's own
// escapes, every code point of Unicode categories Cc, Cf, Zl and Zp, of the tag
// block U+E0000 to U+E007F and of the variation selectors U+FE00 to U+FE0F and
// U+E0100 to U+E01EF is written as a \u escape; an invalid UTF-8 byte is written
// as U+FFFD.
func QuoteUntrusted(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		writeQuotedRune(&b, r)
		i += size
	}
	b.WriteByte('"')
	return b.String()
}

// QuoteUntrustedMax returns QuoteUntrusted(s) when it is at most max bytes long, and
// otherwise the quoted form of the longest prefix of s, cut on a character boundary,
// that fits in max bytes with the marker " [truncated]" appended inside the literal.
// The shortest truncated form is 14 bytes, `" [truncated]"`; when max is smaller than
// that and QuoteUntrusted(s) does not fit, the result is that form.
func QuoteUntrustedMax(s string, max int) string {
	if quotedLength(s) <= max {
		return QuoteUntrusted(s)
	}

	budget := max - len(noticeTruncatedMarker) - 2
	if budget < 0 {
		budget = 0
	}
	var b strings.Builder
	b.Grow(1 + budget + len(noticeTruncatedMarker) + 1)
	b.WriteByte('"')
	used := 0
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		width := quotedRuneWidth(r)
		if used+width > budget {
			break
		}
		writeQuotedRune(&b, r)
		used += width
		i += size
	}
	b.WriteString(noticeTruncatedMarker)
	b.WriteByte('"')
	return b.String()
}

// noticeEscaped reports whether r is written as a \u escape rather than literally.
func noticeEscaped(r rune) bool {
	if r >= 0xE0000 && r <= 0xE007F {
		return true
	}
	if r >= 0xFE00 && r <= 0xFE0F {
		return true
	}
	if r >= 0xE0100 && r <= 0xE01EF {
		return true
	}
	return unicode.In(r, unicode.Cc, unicode.Cf, unicode.Zl, unicode.Zp)
}

// quotedRuneWidth is the length in bytes writeQuotedRune writes for r.
func quotedRuneWidth(r rune) int {
	if r == '"' || r == '\\' {
		return 2
	}
	if noticeEscaped(r) {
		if r > 0xFFFF {
			return 12
		}
		return 6
	}
	return utf8.RuneLen(r)
}

func writeQuotedRune(b *strings.Builder, r rune) {
	switch {
	case r == '"':
		b.WriteString(`\"`)
	case r == '\\':
		b.WriteString(`\\`)
	case noticeEscaped(r):
		b.WriteString(`\u`)
		if r > 0xFFFF {
			v := r - 0x10000
			writeHex4(b, uint16(0xD800+(v>>10)))
			b.WriteString(`\u`)
			writeHex4(b, uint16(0xDC00+(v&0x3FF)))
			return
		}
		writeHex4(b, uint16(r))
	default:
		b.WriteRune(r)
	}
}

func writeHex4(b *strings.Builder, v uint16) {
	const digits = "0123456789abcdef"
	b.WriteByte(digits[(v>>12)&0xF])
	b.WriteByte(digits[(v>>8)&0xF])
	b.WriteByte(digits[(v>>4)&0xF])
	b.WriteByte(digits[v&0xF])
}

// quotedLength is len(QuoteUntrusted(s)) without building the literal.
func quotedLength(s string) int {
	n := 2
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		n += quotedRuneWidth(r)
		i += size
	}
	return n
}
