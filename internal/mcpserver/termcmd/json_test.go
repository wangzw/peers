package termcmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestWriteJSONWritesOneCompactLine checks that WriteJSON writes one compact
// document that decodes back to the value, ending in a single newline.
func TestWriteJSONWritesOneCompactLine(t *testing.T) {
	in := struct {
		Format int    `json:"format"`
		Name   string `json:"name"`
		Count  int    `json:"count"`
	}{Format: 1, Name: "peers", Count: 2}

	var buf bytes.Buffer
	if err := WriteJSON(&buf, in); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	if got, want := buf.String(), `{"format":1,"name":"peers","count":2}`+"\n"; got != want {
		t.Errorf("WriteJSON = %q, want %q", got, want)
	}
	if n := strings.Count(buf.String(), "\n"); n != 1 {
		t.Errorf("WriteJSON wrote %d newlines, want 1", n)
	}
}

// TestWriteJSONDoesNotEscapeHTML checks that <, > and & stay raw.
func TestWriteJSONDoesNotEscapeHTML(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteJSON(&buf, map[string]string{"s": `<a>&`}); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	out := buf.String()
	for _, raw := range []string{"<", ">", "&"} {
		if !strings.Contains(out, raw) {
			t.Errorf("WriteJSON = %q, want the raw %q", out, raw)
		}
	}
	for _, r := range []rune{'<', '>', '&'} {
		if esc := jsonEscapedForm(r); strings.Contains(out, esc) {
			t.Errorf("WriteJSON = %q, want no %s", out, esc)
		}
	}
}

// TestWriteJSONKeepsShortEscapes checks that Go's short escapes for \n, \r, \t,
// \b and \f are kept and no raw control byte survives.
func TestWriteJSONKeepsShortEscapes(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteJSON(&buf, map[string]string{"s": "a\nb\rc\td\be\ff"}); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	body := strings.TrimSuffix(buf.String(), "\n")
	for _, esc := range []string{`\n`, `\r`, `\t`, `\b`, `\f`} {
		if !strings.Contains(body, esc) {
			t.Errorf("WriteJSON = %q, want the short escape %q", body, esc)
		}
	}
	for _, raw := range []rune{'\n', '\r', '\t', '\b', '\f'} {
		if strings.ContainsRune(body, raw) {
			t.Errorf("WriteJSON = %q, carries the raw character U+%04X", body, raw)
		}
	}
}

// TestWriteJSONEscapesControlAndFormatCharacters checks each escaped class: no
// raw character survives, the \uXXXX escape is present, and the value decodes
// back exactly.
func TestWriteJSONEscapesControlAndFormatCharacters(t *testing.T) {
	runes := make([]rune, 0, 0x20+8)
	for r := rune(0); r <= 0x1F; r++ {
		runes = append(runes, r)
	}
	runes = append(runes, 0x7F, 0x80, 0x9F, 0x2028, 0x2029, 0x200B, 0xFEFF, 0xE0001)
	for _, r := range runes {
		r := r
		t.Run(fmt.Sprintf("U+%04X", r), func(t *testing.T) {
			in := struct {
				S string `json:"s"`
			}{S: "a" + string(r) + "b"}

			var buf bytes.Buffer
			if err := WriteJSON(&buf, in); err != nil {
				t.Fatalf("WriteJSON: %v", err)
			}
			body := strings.TrimSuffix(buf.String(), "\n")
			if strings.ContainsRune(body, r) {
				t.Errorf("WriteJSON = %q, carries the raw character U+%04X", body, r)
			}
			if want := jsonEscapedForm(r); !strings.Contains(body, want) {
				t.Errorf("WriteJSON = %q, want the escape %s", body, want)
			}

			var got struct {
				S string `json:"s"`
			}
			if err := json.Unmarshal([]byte(body), &got); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if got.S != in.S {
				t.Errorf("decoded S = %q, want %q", got.S, in.S)
			}
		})
	}
}

// TestWriteJSONEscapesSupplementaryAsSurrogatePair checks that a format
// character above U+FFFF is written as a UTF-16 surrogate pair.
func TestWriteJSONEscapesSupplementaryAsSurrogatePair(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteJSON(&buf, map[string]string{"s": string(rune(0xE0001))}); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	want := `{"s":"` + jsonEscapedForm(rune(0xE0001)) + `"}` + "\n"
	if got := buf.String(); got != want {
		t.Errorf("WriteJSON = %q, want %q", got, want)
	}
}

// TestEncodeJSONValueHasNoNewline checks that EncodeJSONValue writes one compact
// value with no trailing newline that decodes back exactly.
func TestEncodeJSONValueHasNoNewline(t *testing.T) {
	data, err := EncodeJSONValue(struct {
		Format int `json:"format"`
	}{Format: 1})
	if err != nil {
		t.Fatalf("EncodeJSONValue: %v", err)
	}
	if got, want := string(data), `{"format":1}`; got != want {
		t.Errorf("EncodeJSONValue = %q, want %q", got, want)
	}
	if strings.ContainsRune(string(data), '\n') {
		t.Errorf("EncodeJSONValue = %q, want no newline", data)
	}
}

// TestWriteJSONShortWrite checks that a writer that consumes part of the
// document yields io.ErrShortWrite.
func TestWriteJSONShortWrite(t *testing.T) {
	if err := WriteJSON(truncatingWriter{}, "x"); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("WriteJSON = %v, want io.ErrShortWrite", err)
	}
}

type truncatingWriter struct{}

func (truncatingWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

// TestWriteJSONWriterError checks that a writer error is returned as it is.
func TestWriteJSONWriterError(t *testing.T) {
	boom := errors.New("boom")
	if err := WriteJSON(failingWriter{err: boom}, "x"); !errors.Is(err, boom) {
		t.Fatalf("WriteJSON = %v, want %v", err, boom)
	}
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

// TestWriteJSONEncodingErrorWritesNothing checks that an unencodable value
// returns an error and writes nothing.
func TestWriteJSONEncodingErrorWritesNothing(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteJSON(&buf, make(chan int)); err == nil {
		t.Fatal("WriteJSON = nil, want an encoding error")
	}
	if buf.Len() != 0 {
		t.Errorf("WriteJSON wrote %q, want nothing", buf.String())
	}
}

// TestWriteJSONInvalidUTF8BecomesReplacement checks that invalid UTF-8 decodes
// back as U+FFFD, as encoding/json does.
func TestWriteJSONInvalidUTF8BecomesReplacement(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteJSON(&buf, map[string]string{"s": "a\xffb"}); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	body := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	var got struct {
		S string `json:"s"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if want := "a" + string(rune(0xFFFD)) + "b"; got.S != want {
		t.Errorf("decoded S = %q, want %q", got.S, want)
	}
}

// jsonEscapedForm is the escape WriteJSON is required to write for r: Go's
// short escape where encoding/json uses one, otherwise \uXXXX, above U+FFFF as
// its surrogate pair.
func jsonEscapedForm(r rune) string {
	switch r {
	case '\b':
		return `\b`
	case '\f':
		return `\f`
	case '\n':
		return `\n`
	case '\r':
		return `\r`
	case '\t':
		return `\t`
	}
	if r > 0xFFFF {
		r -= 0x10000
		return fmt.Sprintf(`\u%04x\u%04x`, 0xD800+(r>>10), 0xDC00+(r&0x3FF))
	}
	return fmt.Sprintf(`\u%04x`, r)
}

// TestWriteCardExportJSON checks the `peers broker card --json` document and
// that an empty address list is written as [].
func TestWriteCardExportJSON(t *testing.T) {
	resp := &localpb.ExportCardResponse{
		Card:        "pcard1.raw.sig",
		Fingerprint: "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd",
		Alias:       "hostA",
		Addresses: []*localpb.AdvertisedAddress{
			{Kind: "direct", Addr: "198.51.100.4:17443"},
			{Kind: "relay", Addr: "relay://relay.example:17443/abc"},
		},
	}
	var buf bytes.Buffer
	if err := writeCardExportJSON(&buf, resp); err != nil {
		t.Fatalf("writeCardExportJSON: %v", err)
	}
	want := `{"format":1,"card":"pcard1.raw.sig","fingerprint":"` + resp.Fingerprint + `","alias":"hostA","addresses":[{"kind":"direct","addr":"198.51.100.4:17443"},{"kind":"relay","addr":"relay://relay.example:17443/abc"}]}` + "\n"
	if buf.String() != want {
		t.Errorf("document = %q, want %q", buf.String(), want)
	}

	buf.Reset()
	resp.Addresses = nil
	if err := writeCardExportJSON(&buf, resp); err != nil {
		t.Fatalf("writeCardExportJSON(empty): %v", err)
	}
	if !strings.Contains(buf.String(), `"addresses":[]`) {
		t.Errorf("document = %q, want an empty addresses array", buf.String())
	}
}

// TestWritePeerAddJSON checks the `peers broker add --json` document and the
// derived other_role for both roles.
func TestWritePeerAddJSON(t *testing.T) {
	cases := []struct {
		name  string
		role  string
		other string
		resp  *localpb.AddPeerResponse
		want  string
	}{
		{
			name:  "dialer",
			role:  "dialer",
			other: "acceptor",
			resp: &localpb.AddPeerResponse{
				Fingerprint: "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd",
				Alias:       "hostB",
				Replaced:    true,
				Usable:      false,
			},
			want: `{"format":1,"fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","alias":"hostB","role":"dialer","other_role":"acceptor","replaced":true,"usable":false}` + "\n",
		},
		{
			name:  "acceptor",
			role:  "acceptor",
			other: "dialer",
			resp: &localpb.AddPeerResponse{
				Fingerprint: "abababababababababababababababababababababababababababababababab",
				Alias:       "hostC",
				Usable:      true,
			},
			want: `{"format":1,"fingerprint":"abababababababababababababababababababababababababababababababab","alias":"hostC","role":"acceptor","other_role":"dialer","replaced":false,"usable":true}` + "\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := writePeerAddJSON(&buf, tc.resp, tc.role); err != nil {
				t.Fatalf("writePeerAddJSON: %v", err)
			}
			if buf.String() != tc.want {
				t.Errorf("document = %q, want %q", buf.String(), tc.want)
			}
		})
	}
}

// TestOtherRoleWord checks the derivation for known and unknown role words.
func TestOtherRoleWord(t *testing.T) {
	if got := otherRoleWord("dialer"); got != "acceptor" {
		t.Errorf("otherRoleWord(dialer) = %q, want acceptor", got)
	}
	if got := otherRoleWord("acceptor"); got != "dialer" {
		t.Errorf("otherRoleWord(acceptor) = %q, want dialer", got)
	}
	if got := otherRoleWord("bogus"); got != "" {
		t.Errorf("otherRoleWord(bogus) = %q, want empty", got)
	}
}
