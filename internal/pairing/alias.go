package pairing

import (
	"strings"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/config"
)

func isAliasByte(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z':
	case c >= 'A' && c <= 'Z':
	case c >= '0' && c <= '9':
	case c == '.', c == '-', c == '_':
	default:
		return false
	}
	return true
}

func validAlias(s string) bool {
	if len(s) == 0 || len(s) > config.AliasMaxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isAliasByte(s[i]) {
			return false
		}
	}
	return true
}

// normalizeAlias returns the stored form of a self-reported alias; usability is
// still decided from the original value, not this form.
func normalizeAlias(alias string) string {
	if validAlias(alias) {
		return alias
	}
	return truncatePart(sanitizeAliasPart(alias), config.AliasMaxLen)
}

func sanitizeAliasPart(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r < utf8.RuneSelf && isAliasByte(byte(r)) {
			b.WriteRune(r)
			continue
		}
		b.WriteByte('-')
	}
	return b.String()
}

// truncatePart shortens s to at most n bytes without splitting a rune.
func truncatePart(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if len(s) <= n {
		return s
	}
	for n > 0 && !isRuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func isRuneStart(b byte) bool { return b&0xc0 != 0x80 }
