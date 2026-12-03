// Package envelope holds the name, signature and frame rules that every agent
// and message share.
package envelope

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxNameBytes is the longest agent name, in bytes, that a Broker registers,
// publishes in a roster or accepts from a peer.
const MaxNameBytes = 128

// NormalizeName returns the name as Claude Code matches session names: control
// and format characters are dropped, surrounding whitespace is trimmed, the
// result is lowercased, and every remaining whitespace character becomes a
// hyphen. A result longer than MaxNameBytes is cut on a rune boundary, and a
// hyphen left at the end by the cut is dropped.
func NormalizeName(name string) string {
	name = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, name)
	name = strings.TrimSpace(name)
	name = strings.ToLower(name)
	name = strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return '-'
		}
		return r
	}, name)
	if len(name) <= MaxNameBytes {
		return name
	}
	end := MaxNameBytes
	for end > 0 && !utf8.RuneStart(name[end]) {
		end--
	}
	return strings.TrimRight(name[:end], "-")
}

// CheckName returns nil when name is compliant, and otherwise a *NameError
// naming the first rule name breaks.
func CheckName(name string) error {
	switch {
	case name == "":
		return &NameError{Rule: "is empty"}
	case len(name) > MaxNameBytes:
		return &NameError{Rule: "is longer than 128 bytes"}
	case hasControlOrFormat(name):
		return &NameError{Rule: "contains a control or format character"}
	case hasWhitespace(name):
		return &NameError{Rule: "contains whitespace"}
	case changesUnderLowercasing(name):
		return &NameError{Rule: "contains an uppercase letter"}
	case strings.Contains(name, "@"):
		return &NameError{Rule: `contains "@"`}
	case strings.Contains(name, "*"):
		return &NameError{Rule: `contains "*"`}
	case CleanSignature(name) == "":
		return &NameError{Rule: "has no character a receiver can read"}
	case NormalizeName(name) != name:
		return &NameError{Rule: "is not in normalized form"}
	}
	return nil
}

// NameError reports the first rule a name breaks. Rule is a predicate on the
// name, such as `contains "@"`, and never contains the name itself.
type NameError struct {
	Rule string
}

// Error returns "the name " followed by the rule.
func (e *NameError) Error() string {
	return "the name " + e.Rule
}

func hasControlOrFormat(name string) bool {
	return strings.IndexFunc(name, func(r rune) bool {
		return unicode.IsControl(r) || unicode.Is(unicode.Cf, r)
	}) >= 0
}

func hasWhitespace(name string) bool {
	return strings.IndexFunc(name, unicode.IsSpace) >= 0
}

func changesUnderLowercasing(name string) bool {
	return strings.ToLower(name) != name
}
