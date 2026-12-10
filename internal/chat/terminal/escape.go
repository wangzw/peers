package terminal

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// escapeText returns s with every invalid byte and every control or format
// character written as an escape, so the result occupies one terminal line.
// An invalid byte and a rune below 0x100 are written as \xNN, a rune up to
// 0xFFFF as \uNNNN and a larger rune as \UNNNNNNNN.
func escapeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			fmt.Fprintf(&b, `\x%02x`, s[i])
			i++
			continue
		}
		if needsEscape(r) {
			b.WriteString(escapeRune(r))
		} else {
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

// needsEscape reports whether escapeText writes r as an escape: a control or
// format character, or one of the two Unicode line separators.
func needsEscape(r rune) bool {
	return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) ||
		r == ' ' || r == ' '
}

// escapeRune writes r as escapeText does.
func escapeRune(r rune) string {
	switch {
	case r < 0x100:
		return fmt.Sprintf(`\x%02x`, r)
	case r <= 0xFFFF:
		return fmt.Sprintf(`\u%04x`, r)
	default:
		return fmt.Sprintf(`\U%08x`, r)
	}
}

// escapeMessageText splits text at its line breaks and escapes each line, so
// that a line break starts a continuation line rather than ending the message.
func escapeMessageText(text string) []string {
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		lines[i] = escapeText(line)
	}
	return lines
}

// escapeTopics returns the topics written as one comma-separated list, each
// escaped.
func escapeTopics(topics []string) string {
	parts := make([]string, len(topics))
	for i, topic := range topics {
		parts[i] = escapeText(topic)
	}
	return strings.Join(parts, ", ")
}
