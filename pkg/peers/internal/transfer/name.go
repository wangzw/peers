package transfer

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/peers/pkg/peers/envelope"
)

// The two component-rule words an error can carry. filepath.Base returns "/"
// for "/" (keeping the slash), "." for "" and ".." for "x/.."; on the send path
// the kind check refuses each of those before the name rule runs.
const (
	ruleNameControl = "it contains a backslash or a control character"
	ruleNameLong    = "it is longer than 255 bytes"
)

// checkComponent reports whether name is one path component; rule names the
// first failure, empty when the failure has no text of its own.
func checkComponent(name string) (rule string, ok bool) {
	switch {
	case name == "" || name == "." || name == "..":
		return "", false
	case strings.Contains(name, "/"):
		return "", false
	case hasBackslashOrControl(name):
		return ruleNameControl, false
	case len(name) > MaxNameBytes:
		return ruleNameLong, false
	}
	return "", true
}

// hasBackslashOrControl reports whether name holds a backslash or a Unicode Cc
// character. A byte that is not valid UTF-8 decodes as U+FFFD and is not
// reported, so a non-UTF-8 name stays a valid component.
func hasBackslashOrControl(name string) bool {
	for _, r := range name {
		if r == '\\' || unicode.IsControl(r) {
			return true
		}
	}
	return false
}

// nameRefusal returns the error a given path whose base name fails the
// component rule gets.
func nameRefusal(path, rule string) *Error {
	return &Error{
		Code: "invalid_argument",
		Text: fmt.Sprintf("%s has a name that cannot be offered: %s; rename the file first", quotePath(path), rule),
	}
}

// memberBytes returns s and, only when s is not valid UTF-8, its exact bytes,
// with the string form replacing each invalid byte with U+FFFD.
func memberBytes(s string) (text string, raw []byte) {
	if utf8.ValidString(s) {
		return s, nil
	}
	return replaceInvalid(s), []byte(s)
}

// replaceInvalid returns s with each byte of an invalid UTF-8 sequence replaced
// by U+FFFD.
func replaceInvalid(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			b.WriteRune(utf8.RuneError)
			i++
			continue
		}
		b.WriteString(s[i : i+size])
		i += size
	}
	return b.String()
}

// pathLengthError returns the error a path longer than MaxPathBytes exact bytes
// gets, or nil.
func pathLengthError(p string) *Error {
	if len(p) <= MaxPathBytes {
		return nil
	}
	return &Error{Code: "invalid_argument", Text: fmt.Sprintf("the path is longer than %d bytes", MaxPathBytes)}
}

// noteLengthError returns the error a note whose replaced form is longer than
// MaxNoteBytes gets, or nil.
func noteLengthError(note string) *Error {
	if len(note) <= MaxNoteBytes {
		return nil
	}
	return &Error{Code: "invalid_argument", Text: fmt.Sprintf("the note is longer than %d bytes", MaxNoteBytes)}
}

// quotePath renders s as the quoted form the engine uses for a path in a text.
func quotePath(s string) string {
	return envelope.QuoteUntrusted(s)
}
