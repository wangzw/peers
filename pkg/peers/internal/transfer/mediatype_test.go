package transfer

import (
	"strings"
	"testing"
)

// TestMediaTypeGuess checks a known extension, an unknown one, no extension and
// a table value that breaks the rule.
func TestMediaTypeGuess(t *testing.T) {
	cases := []struct {
		name string
		file string
		want string
	}{
		{"known", "report.pdf", "application/pdf"},
		{"uppercase extension", "PHOTO.JPG", "image/jpeg"},
		{"unknown", "archive.xyz", fallbackMediaType},
		{"no extension", "Makefile", fallbackMediaType},
		{"dot only", "trailing.", fallbackMediaType},
		{"leading dot is no extension", ".json", fallbackMediaType},
		{"non-ASCII extension does not match", "x.İCO", fallbackMediaType},
		{"last extension wins", "report.tar.gz", "application/gzip"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := guessMediaType(tc.file); got != tc.want {
				t.Fatalf("guessMediaType(%q) = %q, want %q", tc.file, got, tc.want)
			}
		})
	}

	t.Run("table value breaks the rule", func(t *testing.T) {
		table := map[string]string{"bad": "not-a-media-type"}
		if got := guessMediaTypeFrom(table, "x.bad"); got != fallbackMediaType {
			t.Fatalf("guessMediaTypeFrom = %q, want %q", got, fallbackMediaType)
		}
	})
}

// TestMediaTypeTable checks that every value in the fixed table passes the
// offer check's rule.
func TestMediaTypeTable(t *testing.T) {
	for ext, value := range mediaTypeTable {
		if !validMediaType(value) {
			t.Errorf("mediaTypeTable[%q] = %q does not pass the rule", ext, value)
		}
	}
}

// TestMediaTypeRule checks the offer check's media type rule at its boundaries.
func TestMediaTypeRule(t *testing.T) {
	longestPart := strings.Repeat("a", 63)
	cases := []struct {
		name string
		in   string
		ok   bool
	}{
		{"text/plain", "text/plain", true},
		{"x- prefix", "application/x-tar", true},
		{"dotted", "image/vnd.microsoft.icon", true},
		{"plus", "application/ld+json", true},
		{"total 127", longestPart + "/" + longestPart, true},
		{"empty", "", false},
		{"no slash", "text", false},
		{"empty type", "/plain", false},
		{"empty subtype", "text/", false},
		{"two slashes", "text/plain/extra", false},
		{"space", "text/ plain", false},
		{"leading punctuation", "_text/plain", false},
		{"part too long", "text/" + strings.Repeat("a", 64), false},
		{"total too long", strings.Repeat("a", 64) + "/" + strings.Repeat("b", 63), false},
		{"star", "text/*", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := validMediaType(tc.in); got != tc.ok {
				t.Fatalf("validMediaType(%q) = %v, want %v", tc.in, got, tc.ok)
			}
		})
	}
}
