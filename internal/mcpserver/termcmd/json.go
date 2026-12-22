package termcmd

import (
	"bytes"
	"encoding/json"
	"io"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// WriteJSON writes doc as one compact JSON document followed by a single
// newline. HTML escaping is off, and every control or Unicode format character
// left in the encoded document is written as a \uXXXX escape, a character above
// U+FFFF as its surrogate pair, so no raw such character reaches the terminal. A
// write that does not consume the whole document reports io.ErrShortWrite; an
// encoding failure writes nothing.
func WriteJSON(w io.Writer, doc any) error {
	data, err := EncodeJSONValue(doc)
	if err != nil {
		return err
	}
	line := make([]byte, 0, len(data)+1)
	line = append(line, data...)
	line = append(line, '\n')
	n, err := w.Write(line)
	if err != nil {
		return err
	}
	if n < len(line) {
		return io.ErrShortWrite
	}
	return nil
}

// cardExportJSON is the `peers broker card --json` document.
type cardExportJSON struct {
	Format      int                    `json:"format"`
	Card        string                 `json:"card"`
	Fingerprint string                 `json:"fingerprint"`
	Alias       string                 `json:"alias"`
	Addresses   []mcpserver.AddressOut `json:"addresses"`
}

func writeCardExportJSON(w io.Writer, resp *localpb.ExportCardResponse) error {
	doc := cardExportJSON{
		Format:      1,
		Card:        resp.GetCard(),
		Fingerprint: resp.GetFingerprint(),
		Alias:       resp.GetAlias(),
		Addresses:   make([]mcpserver.AddressOut, 0, len(resp.GetAddresses())),
	}
	for _, a := range resp.GetAddresses() {
		doc.Addresses = append(doc.Addresses, mcpserver.AddressOut{Kind: a.GetKind(), Addr: a.GetAddr()})
	}
	return WriteJSON(w, doc)
}

// peerAddJSON is the `peers broker add --json` document.
type peerAddJSON struct {
	Format      int    `json:"format"`
	Fingerprint string `json:"fingerprint"`
	Alias       string `json:"alias"`
	Role        string `json:"role"`
	OtherRole   string `json:"other_role"`
	Replaced    bool   `json:"replaced"`
	Usable      bool   `json:"usable"`
}

func writePeerAddJSON(w io.Writer, resp *localpb.AddPeerResponse, role string) error {
	return WriteJSON(w, peerAddJSON{
		Format:      1,
		Fingerprint: resp.GetFingerprint(),
		Alias:       resp.GetAlias(),
		Role:        role,
		OtherRole:   otherRoleWord(role),
		Replaced:    resp.GetReplaced(),
		Usable:      resp.GetUsable(),
	})
}

// otherRoleWord returns the role word of the other side of a pair.
func otherRoleWord(role string) string {
	switch role {
	case peerRoleDialer:
		return peerRoleAcceptor
	case peerRoleAcceptor:
		return peerRoleDialer
	default:
		return ""
	}
}

// EncodeJSONValue encodes v as one compact JSON value with the escaping WriteJSON
// uses and without a trailing newline, for a document written in parts.
func EncodeJSONValue(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	data := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	return escapeJSONControlCharacters(data), nil
}

// escapeJSONControlCharacters rewrites every C0, DEL, C1, U+2028, U+2029 and
// Unicode format character still raw in an encoded JSON document as a \uXXXX
// escape. encoding/json already escapes C0, U+2028 and U+2029, and leaves DEL, C1
// and other format characters raw; these can occur only inside strings.
func escapeJSONControlCharacters(data []byte) []byte {
	out := make([]byte, 0, len(data))
	for i := 0; i < len(data); {
		r, size := utf8.DecodeRune(data[i:])
		if needsJSONEscape(r) {
			out = appendJSONEscape(out, r)
		} else {
			out = append(out, data[i:i+size]...)
		}
		i += size
	}
	return out
}

func needsJSONEscape(r rune) bool {
	if r == 0x2028 || r == 0x2029 {
		return true
	}
	return unicode.IsControl(r) || unicode.Is(unicode.Cf, r)
}

const jsonHex = "0123456789abcdef"

func appendJSONEscape(dst []byte, r rune) []byte {
	if r > 0xFFFF {
		r -= 0x10000
		dst = appendJSONHex4(dst, 0xD800+(r>>10))
		return appendJSONHex4(dst, 0xDC00+(r&0x3FF))
	}
	return appendJSONHex4(dst, r)
}

func appendJSONHex4(dst []byte, r rune) []byte {
	return append(dst, '\\', 'u',
		jsonHex[(r>>12)&0xF],
		jsonHex[(r>>8)&0xF],
		jsonHex[(r>>4)&0xF],
		jsonHex[r&0xF])
}
