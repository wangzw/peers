package mcpserver

import (
	"strings"
	"testing"
)

// TestOpencodeIdentityFromCall checks that a valid session id becomes the
// stable identifier string and that every unusable value is missing.
func TestOpencodeIdentityFromCall(t *testing.T) {
	metaWith := func(v any) map[string]any {
		return map[string]any{opencodeSessionMetaKey: v}
	}

	found := []struct {
		name string
		id   string
	}{
		{"letters and digits", "ses_aB3"},
		{"one-character tail", "ses_a"},
		{"64-character tail", "ses_" + strings.Repeat("Z", 64)},
		{"observed-style hex tail", "ses_da4a05c8f1e2d3c4b5a69788"},
	}
	for _, tc := range found {
		t.Run(tc.name, func(t *testing.T) {
			id, ok := opencodeIdentityFromCall(metaWith(tc.id), typeEnv{})
			if !ok {
				t.Fatalf("opencodeIdentityFromCall(%q) = missing, want an identity", tc.id)
			}
			if want := "opencode:" + tc.id; id.stableID != want {
				t.Fatalf("stableID = %q, want %q", id.stableID, want)
			}
		})
	}

	missing := []struct {
		name string
		meta map[string]any
	}{
		{"missing key", map[string]any{}},
		{"nil meta", nil},
		{"non-string", metaWith(42)},
		{"empty string", metaWith("")},
		{"no prefix", metaWith("da4a05c8")},
		{"ses_ alone", metaWith("ses_")},
		{"65-character tail", metaWith("ses_" + strings.Repeat("a", 65))},
		{"parent path", metaWith("ses_../x")},
		{"slash", metaWith("ses_ab/cd")},
		{"hyphen", metaWith("ses_ab-cd")},
	}
	for _, tc := range missing {
		t.Run(tc.name, func(t *testing.T) {
			if id, ok := opencodeIdentityFromCall(tc.meta, typeEnv{}); ok {
				t.Fatalf("opencodeIdentityFromCall(%v) = (%+v, true), want missing", tc.meta, id)
			}
		})
	}
}

// TestValidOpencodeSessionID checks the tail length and character rules.
func TestValidOpencodeSessionID(t *testing.T) {
	cases := []struct {
		name string
		id   string
		want bool
	}{
		{"one character", "ses_a", true},
		{"64 characters", "ses_" + strings.Repeat("a", 64), true},
		{"empty tail", "ses_", false},
		{"65 characters", "ses_" + strings.Repeat("a", 65), false},
		{"non-ASCII letter", "ses_é", false},
		{"underscore in tail", "ses_a_b", false},
		{"dot in tail", "ses_a.b", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := validOpencodeSessionID(tc.id); got != tc.want {
				t.Fatalf("validOpencodeSessionID(%q) = %v, want %v", tc.id, got, tc.want)
			}
		})
	}
}
