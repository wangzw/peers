package envelope

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

// TestREQAgentMessaging003_NormalizeName checks the name normalization rule across whitespace, case, format characters and invalid UTF-8.
func TestREQAgentMessaging003_NormalizeName(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"trim-and-lower", " API Worker ", "api-worker"},
		{"single-space", "A B", "a-b"},
		{"consecutive-spaces-kept", "a  b", "a--b"},
		{"tab-is-a-control-char", "A\tB", "ab"},
		{"newline-is-a-control-char", "a\nb", "ab"},
		{"zero-width-format-char", "a" + string(rune(0x200b)) + "b", "ab"},
		{"leading-format-char", string(rune(0x200f)) + "Worker", "worker"},
		{"non-ascii-space", "a" + string(rune(0x00a0)) + "b", "a-b"},
		{"uppercase", "API", "api"},
		{"empty", "", ""},
		{"invalid-utf8", string([]byte{'a', 0xff}), "a" + string(rune(0xfffd))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeName(tc.in); got != tc.want {
				t.Fatalf("NormalizeName(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

const wantMaxNameBytes = 128

// TestMaxNameBytes checks that MaxNameBytes is 128.
func TestMaxNameBytes(t *testing.T) {
	if MaxNameBytes != wantMaxNameBytes {
		t.Fatalf("MaxNameBytes = %d, want %d", MaxNameBytes, wantMaxNameBytes)
	}
}

// TestNormalizeNameCapsLength checks that a 256 KiB name is normalized to at most MaxNameBytes bytes.
func TestNormalizeNameCapsLength(t *testing.T) {
	got := NormalizeName(strings.Repeat("a", 256*1024))
	if len(got) > wantMaxNameBytes {
		t.Fatalf("NormalizeName of 256 KiB is %d bytes, want at most %d", len(got), wantMaxNameBytes)
	}
}

// TestNormalizeNameTruncatesLongName checks that a name far longer than the limit comes back within it.
func TestNormalizeNameTruncatesLongName(t *testing.T) {
	got := NormalizeName(strings.Repeat("a", 300))
	if len(got) > MaxNameBytes {
		t.Fatalf("NormalizeName(300 a's) is %d bytes, want at most %d", len(got), MaxNameBytes)
	}
}

// TestNormalizeNameTruncationKeepsUTF8Boundary checks that truncation lands on a rune boundary and drops a trailing hyphen.
func TestNormalizeNameTruncationKeepsUTF8Boundary(t *testing.T) {
	cases := []struct {
		name string
		in   string
	}{
		{
			name: "cut inside a multibyte rune",
			in:   strings.Repeat("a", 127) + "é" + strings.Repeat("b", 10),
		},
		{
			name: "cut leaves a trailing hyphen",
			in:   strings.Repeat("a", 127) + " " + strings.Repeat("b", 10),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := NormalizeName(tc.in)
			if len(got) > MaxNameBytes {
				t.Fatalf("result is %d bytes, want at most %d", len(got), MaxNameBytes)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("result is not valid UTF-8: %q", got)
			}
			if strings.HasSuffix(got, "-") {
				t.Fatalf("result ends with a hyphen: %q", got)
			}
		})
	}
}

// TestREQAgentMessaging069_CheckNameRules checks that a name breaking one rule is reported with that rule's text.
func TestREQAgentMessaging069_CheckNameRules(t *testing.T) {
	cases := []struct {
		name string
		in   string
		rule string
	}{
		{"empty", "", "is empty"},
		{"longer-than-128-bytes", strings.Repeat("a", 129), "is longer than 128 bytes"},
		{"control-character", "a\x07b", "contains a control or format character"},
		{"format-character", "a" + string(rune(0x200b)) + "b", "contains a control or format character"},
		{"space-inside", "a b", "contains whitespace"},
		{"leading-space", " a", "contains whitespace"},
		{"uppercase", "abC", "contains an uppercase letter"},
		{"at-sign", "a@b", `contains "@"`},
		{"asterisk", "a*b", `contains "*"`},
		{"backslash", `\`, "has no character a receiver can read"},
		{"quote", `"`, "has no character a receiver can read"},
		{"titlecase-letter", "a" + string(rune(0x01C5)) + "b", "contains an uppercase letter"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckName(tc.in)
			var nameErr *NameError
			if !errors.As(err, &nameErr) {
				t.Fatalf("CheckName(%q) = %v, want a *NameError", tc.in, err)
			}
			if nameErr.Rule != tc.rule {
				t.Fatalf("CheckName(%q) rule = %q, want %q", tc.in, nameErr.Rule, tc.rule)
			}
		})
	}
}

// TestREQAgentMessaging069_CheckNameUppercase checks that the uppercase rule follows lowercasing rather than unicode.IsUpper.
func TestREQAgentMessaging069_CheckNameUppercase(t *testing.T) {
	if err := CheckName("ℂ"); err != nil {
		t.Fatalf("CheckName(%q) = %v, want nil", "ℂ", err)
	}
	titlecase := "a" + string(rune(0x01C5)) + "b"
	err := CheckName(titlecase)
	var nameErr *NameError
	if !errors.As(err, &nameErr) {
		t.Fatalf("CheckName(%q) = %v, want a *NameError", titlecase, err)
	}
	if nameErr.Rule != "contains an uppercase letter" {
		t.Fatalf("CheckName(%q) rule = %q, want %q", titlecase, nameErr.Rule, "contains an uppercase letter")
	}
}

// TestREQAgentMessaging069_CheckNameFirstRule checks that a name breaking several rules reports the rule earlier in the table.
func TestREQAgentMessaging069_CheckNameFirstRule(t *testing.T) {
	cases := []struct {
		name string
		in   string
		rule string
	}{
		{"length-before-control", strings.Repeat("a", 128) + "\x00", "is longer than 128 bytes"},
		{"control-before-whitespace", "a\x00 b", "contains a control or format character"},
		{"whitespace-before-uppercase", "A b", "contains whitespace"},
		{"uppercase-before-at", "A@b", "contains an uppercase letter"},
		{"at-before-asterisk", "@*", `contains "@"`},
		{"asterisk-before-unreadable", `*\`, `contains "*"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckName(tc.in)
			var nameErr *NameError
			if !errors.As(err, &nameErr) {
				t.Fatalf("CheckName(%q) = %v, want a *NameError", tc.in, err)
			}
			if nameErr.Rule != tc.rule {
				t.Fatalf("CheckName(%q) rule = %q, want %q", tc.in, nameErr.Rule, tc.rule)
			}
		})
	}
}

// TestREQAgentMessaging069_CheckNameCompliance checks that CheckName returns nil exactly when the compliance definition holds.
func TestREQAgentMessaging069_CheckNameCompliance(t *testing.T) {
	inputs := []string{
		"",
		"worker",
		"api-worker",
		"API Worker",
		"api worker",
		"A",
		"a@b",
		"a*b",
		`\`,
		`"`,
		strings.Repeat("a", 128),
		strings.Repeat("a", 129),
		"a" + string(rune(0x200b)) + "b",
		"a" + string(rune(0x00a0)) + "b",
		"a" + string(rune(0x01C5)) + "b",
		"ℂ",
		string([]byte{'a', 0xff}),
		"é" + strings.Repeat("a", 127),
	}
	for _, in := range inputs {
		compliant := NormalizeName(in) == in &&
			len(in) <= MaxNameBytes &&
			in != "" &&
			CleanSignature(in) != "" &&
			!strings.ContainsAny(in, "@*")
		if got := CheckName(in) == nil; got != compliant {
			t.Errorf("CheckName(%q) == nil is %v, want %v", in, got, compliant)
		}
	}
}

// TestREQAgentMessaging069_CheckNameLengthBoundary checks that 128 bytes is accepted and 129 bytes is not.
func TestREQAgentMessaging069_CheckNameLengthBoundary(t *testing.T) {
	if err := CheckName(strings.Repeat("a", 128)); err != nil {
		t.Fatalf("CheckName of 128 bytes = %v, want nil", err)
	}
	err := CheckName(strings.Repeat("a", 129))
	var nameErr *NameError
	if !errors.As(err, &nameErr) || nameErr.Rule != "is longer than 128 bytes" {
		t.Fatalf("CheckName of 129 bytes = %v, want the length rule", err)
	}
}

// TestNameErrorText checks that Error is the prefix and the rule, and that the rule never repeats the name.
func TestNameErrorText(t *testing.T) {
	const name = "Worker@host"
	err := CheckName(name)
	var nameErr *NameError
	if !errors.As(err, &nameErr) {
		t.Fatalf("CheckName(%q) = %v, want a *NameError", name, err)
	}
	if want := "the name " + nameErr.Rule; err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
	if strings.Contains(nameErr.Rule, name) {
		t.Fatalf("Rule %q contains the tested name %q", nameErr.Rule, name)
	}
}
