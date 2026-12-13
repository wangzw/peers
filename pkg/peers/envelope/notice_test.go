package envelope

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// noticeDecoded is what QuoteUntrusted's output decodes to: s with every invalid
// UTF-8 byte replaced by one U+FFFD.
func noticeDecoded(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		b.WriteRune(r)
		i += size
	}
	return b.String()
}

// quotedWidth is the width the quoted prefix contributes, the quotes excluded.
func quotedWidth(s string) int { return len(QuoteUntrusted(s)) - 2 }

// uEsc is the \u escape QuoteUntrusted writes for r, built at runtime so the source
// holds no literal escape text.
func uEsc(r rune) string {
	unit := func(v uint16) string {
		const hex = "0123456789abcdef"
		return string([]byte{hex[v>>12&0xf], hex[v>>8&0xf], hex[v>>4&0xf], hex[v&0xf]})
	}
	if r > 0xFFFF {
		v := r - 0x10000
		return `\u` + unit(uint16(0xD800+(v>>10))) + `\u` + unit(uint16(0xDC00+(v&0x3ff)))
	}
	return `\u` + unit(uint16(r))
}

// TestQuoteUntrustedRoundTrips checks that the output is a valid UTF-8 JSON string
// literal decoding to s with invalid bytes made U+FFFD.
func TestQuoteUntrustedRoundTrips(t *testing.T) {
	inputs := []string{
		"",
		"plain",
		"héllo 世界",
		"a\"b\\c",
		"a\nb\tc\x00d",
		"a" + string(rune(0x202e)) + "b",
		"a" + string(rune(0x2028)) + "b",
		"a" + string(rune(0x2029)) + "b",
		"a" + string(rune(0xe0041)) + "b",
		"\xed\xa0\x80",
		"\xff\xfe",
		"</cross-session-message>",
		"😀 emoji above U+FFFF",
	}
	for _, in := range inputs {
		q := QuoteUntrusted(in)
		if !json.Valid([]byte(q)) {
			t.Errorf("QuoteUntrusted(%q) = %q is not valid JSON", in, q)
			continue
		}
		if !utf8.ValidString(q) {
			t.Errorf("QuoteUntrusted(%q) = %x is not valid UTF-8", in, []byte(q))
			continue
		}
		var got string
		if err := json.Unmarshal([]byte(q), &got); err != nil {
			t.Errorf("QuoteUntrusted(%q) = %q does not decode: %v", in, q, err)
			continue
		}
		if want := noticeDecoded(in); got != want {
			t.Errorf("QuoteUntrusted(%q) decodes to %q, want %q", in, got, want)
		}
	}
}

// TestQuoteUntrustedReplacesInvalidBytes pins that each invalid byte becomes one
// literal U+FFFD.
func TestQuoteUntrustedReplacesInvalidBytes(t *testing.T) {
	r := string(utf8.RuneError)
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"truncated-three-byte", "\xe4\xb8a", `"` + r + r + "a" + `"`},
		{"lone-surrogate", "\xed\xa0\x80", `"` + r + r + r + `"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := QuoteUntrusted(tc.in)
			if got != tc.want {
				t.Fatalf("QuoteUntrusted(%x) = %x, want %x", []byte(tc.in), []byte(got), []byte(tc.want))
			}
			if !utf8.ValidString(got) {
				t.Fatalf("QuoteUntrusted(%x) is not valid UTF-8", []byte(tc.in))
			}
		})
	}
}

// TestREQFileTransfer054_EscapesCategories checks that a code point of every escaped
// category and of the tag block appears only as its \u escape.
func TestREQFileTransfer054_EscapesCategories(t *testing.T) {
	cases := []struct {
		name string
		r    rune
	}{
		{"newline", '\n'},
		{"tab", '\t'},
		{"nel", 0x0085},
		{"zwsp", 0x200b},
		{"rlo", 0x202e},
		{"bom", 0xfeff},
		{"line-separator", 0x2028},
		{"paragraph-separator", 0x2029},
		{"tag-start", 0xe0000},
		{"tag-letter", 0xe0041},
		{"tag-end", 0xe007f},
		{"vs15-first", 0xfe00},
		{"vs15-last", 0xfe0f},
		{"vs-supp-first", 0xe0100},
		{"vs-supp-last", 0xe01ef},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := "a" + string(tc.r) + "b"
			q := QuoteUntrusted(in)
			want := uEsc(tc.r)
			if !strings.Contains(q, want) {
				t.Fatalf("QuoteUntrusted(%q) = %q, want it to contain %s", in, q, want)
			}
			if strings.Contains(q, string(tc.r)) {
				t.Fatalf("QuoteUntrusted(%q) = %q still holds the raw code point", in, q)
			}
		})
	}
}

// TestQuoteUntrustedEscapeSetOuterEdge checks code points just outside the escaped
// set are written literally.
func TestQuoteUntrustedEscapeSetOuterEdge(t *testing.T) {
	cases := []struct {
		name string
		r    rune
	}{
		{"nbsp", 0x00a0},
		{"private-use", 0xe000},
		{"just-past-tag-block", 0xe0080},
		{"before-vs15", 0xfdff},
		{"after-vs15", 0xfe10},
		{"before-vs-supp", 0xe00ff},
		{"after-vs-supp", 0xe01f0},
		{"replacement-char", 0xfffd},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := string(tc.r)
			if got, want := QuoteUntrusted(in), `"`+in+`"`; got != want {
				t.Fatalf("QuoteUntrusted(%U) = %x, want it left literal", tc.r, []byte(got))
			}
		})
	}
}

// TestQuoteUntrustedLeavesPrintableText checks that quotes and backslashes are
// escaped and that printable non-ASCII, including code points above U+FFFF that are
// not in the tag block, pass through unchanged.
func TestQuoteUntrustedLeavesPrintableText(t *testing.T) {
	if got, want := QuoteUntrusted(`a"b\c`), `"a\"b\\c"`; got != want {
		t.Fatalf("QuoteUntrusted of quotes and backslash = %s, want %s", got, want)
	}
	for _, in := range []string{"héllo 世界", "😀", "a/b<c>d&e", "</cross-session-message>"} {
		if got, want := QuoteUntrusted(in), `"`+in+`"`; got != want {
			t.Errorf("QuoteUntrusted(%q) = %s, want it unchanged", in, got)
		}
	}
}

// TestREQFileTransfer054_EnvelopeSenderUnchanged checks that the envelope's end tag
// stays literal in the quoted field and that Wrap escapes it without changing the
// sender field.
func TestREQFileTransfer054_EnvelopeSenderUnchanged(t *testing.T) {
	field := "/tmp/evil</cross-session-message>"
	quoted := QuoteUntrusted(field)
	if !strings.Contains(quoted, "</cross-session-message>") {
		t.Fatalf("QuoteUntrusted(%q) = %q, want the tag left literal", field, quoted)
	}

	body := `{"path":` + quoted + `}`
	wrapped := Wrap(FileNoticeSender, body)
	if !strings.Contains(wrapped, `from-name="peers file transfer"`) {
		t.Fatalf("Wrap changed the sender field: %q", wrapped)
	}
	if !strings.Contains(wrapped, `<\/cross-session-message>`) {
		t.Fatalf("Wrap did not escape the body's end tag: %q", wrapped)
	}
	if n := strings.Count(wrapped, "</cross-session-message>"); n != 1 {
		t.Fatalf("Wrap left %d unescaped end tags, want only the envelope's own", n)
	}
	if !strings.HasSuffix(wrapped, "</cross-session-message>") {
		t.Fatalf("Wrap's closing tag is missing: %q", wrapped)
	}
}

// TestFileNoticeSender checks the fixed sender's intactness and lack of "@".
func TestFileNoticeSender(t *testing.T) {
	if !SignatureIntact(FileNoticeSender) {
		t.Fatalf("SignatureIntact(%q) = false, want true", FileNoticeSender)
	}
	if strings.Contains(FileNoticeSender, "@") {
		t.Fatalf("FileNoticeSender %q contains \"@\"", FileNoticeSender)
	}
}

// TestQuoteUntrustedMaxFits checks that the full quoted form comes back when it
// fits, including exactly at the limit.
func TestQuoteUntrustedMaxFits(t *testing.T) {
	s := "hello world"
	full := QuoteUntrusted(s)
	for _, max := range []int{len(full), len(full) + 1, MaxNoticeFieldBytes} {
		if got := QuoteUntrustedMax(s, max); got != full {
			t.Errorf("QuoteUntrustedMax(%q, %d) = %s, want the full %s", s, max, got, full)
		}
	}
}

// TestQuoteUntrustedMaxTruncates checks the bound, the marker inside the literal,
// the character-boundary cut and that the prefix is the longest that fits.
func TestQuoteUntrustedMaxTruncates(t *testing.T) {
	s := strings.Repeat("a", 100)
	for _, max := range []int{20, 40, 80} {
		m := QuoteUntrustedMax(s, max)
		if len(m) > max {
			t.Fatalf("QuoteUntrustedMax(_, %d) is %d bytes, over the bound", max, len(m))
		}
		if !strings.HasSuffix(m, ` [truncated]"`) {
			t.Fatalf("QuoteUntrustedMax(_, %d) = %s, want it to end with the marker", max, m)
		}
		if !json.Valid([]byte(m)) {
			t.Fatalf("QuoteUntrustedMax(_, %d) = %s is not valid JSON", max, m)
		}
		if !utf8.ValidString(m) {
			t.Fatalf("QuoteUntrustedMax(_, %d) is not valid UTF-8", max)
		}
		var decoded string
		if err := json.Unmarshal([]byte(m), &decoded); err != nil {
			t.Fatalf("QuoteUntrustedMax(_, %d) does not decode: %v", max, err)
		}
		prefix := strings.TrimSuffix(decoded, noticeTruncatedMarker)
		if !strings.HasPrefix(noticeDecoded(s), prefix) {
			t.Fatalf("QuoteUntrustedMax(_, %d) prefix %q is not a prefix of s", max, prefix)
		}
		budget := max - len(noticeTruncatedMarker) - 2
		if quotedWidth(prefix) > budget {
			t.Fatalf("QuoteUntrustedMax(_, %d) prefix %q is wider than the budget", max, prefix)
		}
		if len(prefix) < len(noticeDecoded(s)) {
			next := noticeDecoded(s)[len(prefix):]
			r, _ := utf8.DecodeRuneInString(next)
			if quotedWidth(prefix+string(r)) <= budget {
				t.Fatalf("QuoteUntrustedMax(_, %d) prefix %q is not the longest that fits", max, prefix)
			}
		}
	}
}

// TestQuoteUntrustedMaxCutsInsideEncoding puts the cut strictly inside each kind of
// quoted unit and checks the whole output.
func TestQuoteUntrustedMaxCutsInsideEncoding(t *testing.T) {
	pad := strings.Repeat("z", 20)
	r := string(utf8.RuneError)
	cases := []struct {
		name string
		in   string
		max  int
		want string
	}{
		{"inside-quote-escape", "a\"" + pad, 16, `"a` + noticeTruncatedMarker + `"`},
		{"inside-2-byte-literal", "a" + string(rune(0x00e9)) + pad, 16, `"a` + noticeTruncatedMarker + `"`},
		{"inside-3-byte-literal", "ab" + string(rune(0x4e16)) + pad, 17, `"ab` + noticeTruncatedMarker + `"`},
		{"inside-4-byte-literal", "abc" + string(rune(0x1f600)) + pad, 18, `"abc` + noticeTruncatedMarker + `"`},
		{"inside-6-byte-escape", "abcd" + string(rune(0x202e)) + pad, 21, `"abcd` + noticeTruncatedMarker + `"`},
		{"inside-12-byte-surrogate", "abcd" + string(rune(0xe0041)) + pad, 24, `"abcd` + noticeTruncatedMarker + `"`},
		{"inside-6-byte-variation-selector", "abcd" + string(rune(0xfe0f)) + pad, 21, `"abcd` + noticeTruncatedMarker + `"`},
		{"keeps-6-byte-variation-selector-whole", "abcd" + string(rune(0xfe0f)) + pad, 24, `"abcd` + uEsc(0xfe0f) + noticeTruncatedMarker + `"`},
		{"inside-12-byte-variation-selector", "abcd" + string(rune(0xe0100)) + pad, 24, `"abcd` + noticeTruncatedMarker + `"`},
		{"inside-replacement-char", "\xe4\xb8a" + pad, 18, `"` + r + noticeTruncatedMarker + `"`},
		{"keeps-6-byte-escape-whole", "abcd" + string(rune(0x202e)) + pad, 24, `"abcd` + uEsc(0x202e) + noticeTruncatedMarker + `"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := QuoteUntrustedMax(tc.in, tc.max)
			if got != tc.want {
				t.Fatalf("QuoteUntrustedMax(%x, %d) = %x, want %x", []byte(tc.in), tc.max, []byte(got), []byte(tc.want))
			}
			if !json.Valid([]byte(got)) {
				t.Fatalf("QuoteUntrustedMax(%x, %d) is not valid JSON", []byte(tc.in), tc.max)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("QuoteUntrustedMax(%x, %d) is not valid UTF-8", []byte(tc.in), tc.max)
			}
		})
	}
}

// TestQuoteUntrustedMaxFloor checks the 14-byte floor when max cannot hold the marker.
func TestQuoteUntrustedMaxFloor(t *testing.T) {
	s := strings.Repeat("a", 50)
	for _, max := range []int{-5, 0, 5, 13, 14} {
		if got := QuoteUntrustedMax(s, max); got != `" [truncated]"` {
			t.Errorf("QuoteUntrustedMax(_, %d) = %s, want the 14-byte floor", max, got)
		}
	}
	if got := QuoteUntrustedMax(s, 15); got != `"a [truncated]"` {
		t.Errorf("QuoteUntrustedMax(_, 15) = %s, want one byte of prefix", got)
	}
}

// TestQuoteUntrustedCostLinear checks that the quoting cost grows with the input
// size as a single linear pass does rather than with its square as a per-character
// re-quote of a growing prefix would, by comparing the least of several timings at
// two sizes so that machine load does not decide the result.
func TestQuoteUntrustedCostLinear(t *testing.T) {
	const (
		units    = 1 << 14 // 16,384 units of 8 bytes: a 128 KiB input
		factor   = 8       // the larger input is 1 MiB
		runs     = 3       // the least of several timings at each size
		maxRatio = 24      // a linear cost is about 8, a quadratic one about 64
	)
	unit := "a" + string(rune(0x202e)) + "</x>"
	small := strings.Repeat(unit, units)
	large := strings.Repeat(unit, factor*units)
	if len(large) < 1<<20 {
		t.Fatalf("larger input is %d bytes, want at least 1 MiB", len(large))
	}

	// least returns the shortest time quoting s takes over runs, and the outputs of
	// the last run for the correctness checks.
	least := func(s string) (time.Duration, string, string) {
		var best time.Duration
		var q, m string
		for i := 0; i < runs; i++ {
			start := time.Now()
			q = QuoteUntrusted(s)
			m = QuoteUntrustedMax(s, MaxNoticeFieldBytes)
			if d := time.Since(start); i == 0 || d < best {
				best = d
			}
		}
		return best, q, m
	}

	smallCost, _, _ := least(small)
	largeCost, q, m := least(large)

	if !json.Valid([]byte(q)) {
		t.Fatalf("QuoteUntrusted of the %d-byte input is not valid JSON", len(large))
	}
	if !json.Valid([]byte(m)) {
		t.Fatalf("QuoteUntrustedMax of the %d-byte input is not valid JSON: %x", len(large), []byte(m))
	}
	if !strings.HasSuffix(m, ` [truncated]"`) || len(m) > MaxNoticeFieldBytes {
		t.Fatalf("QuoteUntrustedMax of the %d-byte input = %d bytes, want a bounded truncation", len(large), len(m))
	}

	if smallCost == 0 {
		t.Fatalf("quoting the %d-byte input measured as zero", len(small))
	}
	if ratio := float64(largeCost) / float64(smallCost); ratio > maxRatio {
		t.Fatalf("quoting %d bytes took %v and %d bytes took %v, a ratio of %.1f; want at most %d, as a linear pass",
			len(small), smallCost, len(large), largeCost, ratio, maxRatio)
	}
}

// noticeVector is one byte-exact case of the shared notice-quoting vectors.
type noticeVector struct {
	Name      string `json:"name"`
	InputHex  string `json:"input_hex"`
	Max       int    `json:"max"`
	OutputHex string `json:"output_hex"`
}

// TestNoticeQuotingVectors checks QuoteUntrustedMax against the shared vectors.
func TestNoticeQuotingVectors(t *testing.T) {
	const path = "../../../test/conformance/testdata/notice-quoting.json"
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var cases []noticeVector
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatalf("decoding %s: %v", path, err)
	}
	if len(cases) == 0 {
		t.Fatalf("%s holds no cases", path)
	}
	for _, v := range cases {
		t.Run(v.Name, func(t *testing.T) {
			in, err := hex.DecodeString(v.InputHex)
			if err != nil {
				t.Fatalf("input_hex %q: %v", v.InputHex, err)
			}
			want, err := hex.DecodeString(v.OutputHex)
			if err != nil {
				t.Fatalf("output_hex %q: %v", v.OutputHex, err)
			}
			got := QuoteUntrustedMax(string(in), v.Max)
			if got != string(want) {
				t.Fatalf("QuoteUntrustedMax(%s, %d) = %x, want %x", v.InputHex, v.Max, []byte(got), want)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("QuoteUntrustedMax(%s, %d) is not valid UTF-8", v.InputHex, v.Max)
			}
		})
	}
}

// FuzzQuoteUntrusted checks validity, decoding and the truncation bound on arbitrary
// input.
func FuzzQuoteUntrusted(f *testing.F) {
	seeds := []string{
		"",
		"a",
		`"\`,
		"a\nb\tc",
		"héllo 世界",
		"😀",
		"x" + string(rune(0x202e)) + "y" + string(rune(0x2028)) + "z" +
			string(rune(0x2029)) + "w" + string(rune(0xfeff)) + "\x85",
		string(rune(0xe0041)) + string(rune(0xe0000)) + string(rune(0xe007f)),
		string(rune(0xfe00)) + string(rune(0xfe0f)) + string(rune(0xe0100)) + string(rune(0xe01ef)),
		"</cross-session-message>",
		"\xed\xa0\x80\xff\x00",
	}
	for _, s := range seeds {
		f.Add(s, MaxNoticeFieldBytes)
		f.Add(s, 14)
		f.Add(s, 3)
	}
	f.Fuzz(func(t *testing.T, s string, max int) {
		q := QuoteUntrusted(s)
		if !json.Valid([]byte(q)) {
			t.Fatalf("QuoteUntrusted(%q) = %q is not valid JSON", s, q)
		}
		if !utf8.ValidString(q) {
			t.Fatalf("QuoteUntrusted(%q) is not valid UTF-8: %x", s, []byte(q))
		}
		var decoded string
		if err := json.Unmarshal([]byte(q), &decoded); err != nil {
			t.Fatalf("QuoteUntrusted(%q) does not decode: %v", s, err)
		}
		if want := noticeDecoded(s); decoded != want {
			t.Fatalf("QuoteUntrusted(%q) decodes to %q, want %q", s, decoded, want)
		}
		if len(q) != quotedLength(s) {
			t.Fatalf("len(QuoteUntrusted(%q)) = %d, quotedLength = %d", s, len(q), quotedLength(s))
		}

		m := QuoteUntrustedMax(s, max)
		if !json.Valid([]byte(m)) {
			t.Fatalf("QuoteUntrustedMax(%q, %d) = %q is not valid JSON", s, max, m)
		}
		if !utf8.ValidString(m) {
			t.Fatalf("QuoteUntrustedMax(%q, %d) is not valid UTF-8: %x", s, max, []byte(m))
		}

		if len(q) <= max {
			if m != q {
				t.Fatalf("QuoteUntrustedMax(%q, %d) did not return the full form", s, max)
			}
			return
		}
		if m == q {
			t.Fatalf("QuoteUntrustedMax(%q, %d) returned the full %d-byte form over max", s, max, len(q))
		}
		if !strings.HasSuffix(m, noticeTruncatedMarker+`"`) {
			t.Fatalf("QuoteUntrustedMax(%q, %d) = %q does not end with the marker", s, max, m)
		}
		if max < len(noticeTruncatedMarker)+2 {
			if want := `"` + noticeTruncatedMarker + `"`; m != want {
				t.Fatalf("QuoteUntrustedMax(%q, %d) = %q, want the floor %q", s, max, m, want)
			}
			return
		}
		if len(m) > max {
			t.Fatalf("QuoteUntrustedMax(%q, %d) = %d bytes, over the bound", s, max, len(m))
		}

		var truncated string
		if err := json.Unmarshal([]byte(m), &truncated); err != nil {
			t.Fatalf("QuoteUntrustedMax(%q, %d) does not decode: %v", s, max, err)
		}
		prefix := strings.TrimSuffix(truncated, noticeTruncatedMarker)
		full := noticeDecoded(s)
		if !strings.HasPrefix(full, prefix) {
			t.Fatalf("QuoteUntrustedMax(%q, %d) prefix %q is not a prefix of s", s, max, prefix)
		}
		budget := max - len(noticeTruncatedMarker) - 2
		if quotedWidth(prefix) > budget {
			t.Fatalf("QuoteUntrustedMax(%q, %d) prefix %q is wider than the budget", s, max, prefix)
		}
		if rest := full[len(prefix):]; rest != "" {
			r, _ := utf8.DecodeRuneInString(rest)
			if quotedWidth(prefix+string(r)) <= budget {
				t.Fatalf("QuoteUntrustedMax(%q, %d) prefix %q is not the longest that fits", s, max, prefix)
			}
		}
	})
}
