package envelope

import (
	"unicode"
	"unicode/utf8"
)

// MaxTopicNameBytes is the longest topic name, in bytes, that a Broker accepts.
const MaxTopicNameBytes = 256

// ValidTopicName reports whether name is a legal topic name: non-empty valid
// UTF-8, at most MaxTopicNameBytes long, containing no control character, and
// compared case-sensitively.
func ValidTopicName(name string) bool {
	if len(name) == 0 || len(name) > MaxTopicNameBytes {
		return false
	}
	if !utf8.ValidString(name) {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}
