package transfer

import (
	"strings"
	"testing"
)

// TestNameComponentRules checks each rule of the component rule at its
// boundary, including a non-UTF-8 name, which stays valid.
func TestNameComponentRules(t *testing.T) {
	nonUTF8 := "bad\xffname.txt"
	cases := []struct {
		name      string
		component string
		rule      string
		ok        bool
	}{
		{"plain", "report.pdf", "", true},
		{"longest", strings.Repeat("a", MaxNameBytes), "", true},
		{"one too long", strings.Repeat("a", MaxNameBytes+1), ruleNameLong, false},
		{"255 bytes of 0xFF", strings.Repeat("\xff", MaxNameBytes), "", true},
		{"256 bytes of 0xFF", strings.Repeat("\xff", MaxNameBytes+1), ruleNameLong, false},
		{"empty", "", "", false},
		{"dot", ".", "", false},
		{"dot dot", "..", "", false},
		{"slash", "a/b", "", false},
		{"backslash", `a\b`, ruleNameControl, false},
		{"nul", "a\x00b", ruleNameControl, false},
		{"control", "a\x07b", ruleNameControl, false},
		{"delete", "a\x7fb", ruleNameControl, false},
		{"next line", "a\u0085b", ruleNameControl, false},
		{"control before length", strings.Repeat("a", MaxNameBytes) + "\x07", ruleNameControl, false},
		{"non-UTF-8", nonUTF8, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rule, ok := checkComponent(tc.component)
			if ok != tc.ok || rule != tc.rule {
				t.Fatalf("checkComponent(%q) = (%q, %v), want (%q, %v)", tc.component, rule, ok, tc.rule, tc.ok)
			}
		})
	}
}

// TestNameMemberBytes checks that a valid string keeps no bytes member and an
// invalid one gives the exact bytes beside a string with one U+FFFD per invalid
// byte.
func TestNameMemberBytes(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		text, raw := memberBytes("café.txt")
		if text != "café.txt" || raw != nil {
			t.Fatalf("memberBytes = (%q, %q), want the string and no bytes", text, raw)
		}
	})
	t.Run("one invalid byte", func(t *testing.T) {
		text, raw := memberBytes("a\xffb")
		if text != "a�b" {
			t.Errorf("text = %q, want one U+FFFD", text)
		}
		if string(raw) != "a\xffb" {
			t.Errorf("raw = %q, want the exact bytes", raw)
		}
	})
	t.Run("every invalid byte", func(t *testing.T) {
		text, raw := memberBytes("\xff\xfe")
		if text != "��" {
			t.Errorf("text = %q, want one U+FFFD per invalid byte", text)
		}
		if string(raw) != "\xff\xfe" {
			t.Errorf("raw = %q, want the exact bytes", raw)
		}
	})
	t.Run("invalid byte after a multibyte rune", func(t *testing.T) {
		text, raw := memberBytes("é\xff")
		if text != "é�" {
			t.Errorf("text = %q", text)
		}
		if string(raw) != "é\xff" {
			t.Errorf("raw = %q", raw)
		}
	})
	t.Run("truncated sequence", func(t *testing.T) {
		text, raw := memberBytes("\xe2\x82")
		if text != "��" {
			t.Errorf("text = %q, want two U+FFFD", text)
		}
		if string(raw) != "\xe2\x82" {
			t.Errorf("raw = %q, want the exact bytes", raw)
		}
	})
}

// TestNamePathAndNoteLimits checks the 4096-byte boundary of a path and a note.
func TestNamePathAndNoteLimits(t *testing.T) {
	cases := []struct {
		name  string
		check func(string) *Error
		limit int
		text  string
	}{
		{"path", pathLengthError, MaxPathBytes, "the path is longer than 4096 bytes"},
		{"note", noteLengthError, MaxNoteBytes, "the note is longer than 4096 bytes"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.check(strings.Repeat("a", tc.limit)); err != nil {
				t.Fatalf("at the limit: %v", err)
			}
			err := tc.check(strings.Repeat("a", tc.limit+1))
			if err == nil {
				t.Fatal("one byte over the limit was accepted")
			}
			if err.Code != "invalid_argument" || err.Text != tc.text {
				t.Fatalf("error = %#v, want the invalid_argument text %q", err, tc.text)
			}
		})
	}
}

// TestNameRefusal checks the text a refused base name gets, with the path as a
// JSON string and the rule in the row's words.
func TestNameRefusal(t *testing.T) {
	err := nameRefusal("/tmp/x.txt", ruleNameControl)
	want := `"/tmp/x.txt" has a name that cannot be offered: it contains a backslash or a control character; rename the file first`
	if err.Code != "invalid_argument" || err.Text != want {
		t.Fatalf("nameRefusal = %#v, want %q", err, want)
	}
}
