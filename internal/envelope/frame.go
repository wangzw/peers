package envelope

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxFrameBytes is the largest encoded size of a message and its signature that
// a Broker sends.
const MaxFrameBytes = 1_000_000

const (
	envelopeTag = "cross-session-message"

	// frameSizeMsgID is a canonical 36-byte UUID placeholder, so FrameSize does
	// not depend on the caller's message id. FrameSize counts that fixed width,
	// so the msgID passed to Deliver must be a canonical UUID, or empty to let
	// the library generate one, or the size is underestimated.
	frameSizeMsgID = "00000000-0000-4000-8000-000000000000"
)

// userFrame mirrors the transport library's userFrame, field order included, so
// the JSON byte count matches the library's encoding.
type userFrame struct {
	MsgV      int          `json:"msgV"`
	MsgID     string       `json:"msg_id"`
	Type      string       `json:"type"`
	Message   framePayload `json:"message"`
	Priority  string       `json:"priority"`
	From      string       `json:"from,omitempty"`
	SessionID string       `json:"session_id,omitempty"`
	UUID      string       `json:"uuid,omitempty"`
}

type framePayload struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// FrameSize returns the number of bytes this message encodes to, using the same
// JSON encoding the transport library uses. The trailing newline that terminates
// the socket line is not counted.
func FrameSize(sig, text string) int {
	content := text
	if sig != "" {
		content = Wrap(sig, text)
	}

	encoded, err := json.Marshal(userFrame{
		MsgV:     1,
		MsgID:    frameSizeMsgID,
		Type:     "user",
		Message:  framePayload{Role: "user", Content: content},
		Priority: "next",
	})
	if err != nil {
		// userFrame holds only strings and an int, so json.Marshal cannot fail.
		return 0
	}
	return len(encoded)
}

// Wrap builds the attribution envelope a message reaches an agent program in,
// exactly as the transport library does for a message with no reply address:
// the receiver re-serializes what it parses and compares it with the original,
// so the shape must match. The inbox frame and a message queued into a Codex
// session carry the same envelope.
func Wrap(name, body string) string {
	var b strings.Builder
	b.WriteString("<")
	b.WriteString(envelopeTag)
	if clean := sanitizeForEnvelope(name); clean != "" {
		b.WriteString(" from-name=")
		b.WriteString(strconv.Quote(clean))
	}
	b.WriteString(">\n")
	b.WriteString(EscapeBody(body))
	b.WriteString("\n</")
	b.WriteString(envelopeTag)
	b.WriteString(">")
	return b.String()
}

// sanitizeForEnvelope mirrors the transport library's sanitizeName.
func sanitizeForEnvelope(name string) string {
	name = strings.Map(func(r rune) rune {
		switch r {
		case '"', '<', '>', '\n', '\r':
			return -1
		}
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, name)
	name = strings.TrimSpace(name)
	if len(name) > MaxSignatureBytes {
		cut := MaxSignatureBytes
		for cut > 0 && !utf8.RuneStart(name[cut]) {
			cut--
		}
		name = strings.TrimSpace(name[:cut])
	}
	return name
}

// EscapeBody inserts a backslash after the '<' of an envelope tag so a body
// cannot forge either end of its attribution envelope. Opening and closing tags
// are matched ASCII case-insensitively and the original case is preserved; a
// tag already following a backslash is left alone.
func EscapeBody(body string) string {
	var b strings.Builder
	b.Grow(len(body))
	for i := 0; i < len(body); {
		if body[i] == '<' && hasEnvelopeTag(body[i+1:]) {
			b.WriteString(`<\`)
			i++
			continue
		}
		b.WriteByte(body[i])
		i++
	}
	return b.String()
}

func hasEnvelopeTag(s string) bool {
	s = strings.TrimPrefix(s, "/")
	if len(s) < len(envelopeTag) {
		return false
	}
	for i := 0; i < len(envelopeTag); i++ {
		c := s[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != envelopeTag[i] {
			return false
		}
	}
	return true
}
