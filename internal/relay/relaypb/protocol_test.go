package relaypb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
)

// TestFrameRoundTripClientHellos checks that a ClientHello carrying each request
// survives a frame write and read over a buffer.
func TestFrameRoundTripClientHellos(t *testing.T) {
	tests := map[string]proto.Message{
		"register": &ClientHello{
			ProtocolVersion: ProtocolVersion,
			ApiKey:          "key",
			Request: &ClientHello_Register{Register: &Register{
				PublicKey:    []byte("0123456789abcdef0123456789abcdef"),
				RelayAddress: "relay.example:7000",
				RendezvousId: "0123456789abcdefghjkmnpqrstvwxyz",
				Signature:    []byte("sig"),
			}},
		},
		"dial": &ClientHello{
			ProtocolVersion: ProtocolVersion,
			ApiKey:          "key",
			Request:         &ClientHello_Dial{Dial: &Dial{RendezvousId: "0123456789abcdefghjkmnpqrstvwxyz"}},
		},
		"accept": &ClientHello{
			ProtocolVersion: ProtocolVersion,
			ApiKey:          "key",
			Request:         &ClientHello_Accept{Accept: &Accept{JoinId: []byte("0123456789abcdef")}},
		},
	}
	for name, msg := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteFrame(&buf, msg); err != nil {
				t.Fatalf("WriteFrame: %v", err)
			}
			got := msg.ProtoReflect().New().Interface()
			if err := ReadFrame(&buf, got); err != nil {
				t.Fatalf("ReadFrame: %v", err)
			}
			if !proto.Equal(msg, got) {
				t.Fatalf("round trip = %v, want %v", got, msg)
			}
		})
	}
}

// TestFrameRoundTripServerMessages checks that a ServerMessage carrying each
// oneof case survives a frame write and read over a buffer.
func TestFrameRoundTripServerMessages(t *testing.T) {
	tests := map[string]proto.Message{
		"registered": &ServerMessage{Message: &ServerMessage_Registered{Registered: &Registered{}}},
		"refused": &ServerMessage{Message: &ServerMessage_Refused{Refused: &Refused{
			Reason:       RefuseReason_REFUSE_REASON_USER_LIMIT,
			RetryAfterMs: 5000,
		}}},
		"join_offer": &ServerMessage{Message: &ServerMessage_JoinOffer{JoinOffer: &JoinOffer{JoinId: []byte("0123456789abcdef")}}},
		"joined":     &ServerMessage{Message: &ServerMessage_Joined{Joined: &Joined{}}},
		"superseded": &ServerMessage{Message: &ServerMessage_Superseded{Superseded: &Superseded{}}},
		"pong":       &ServerMessage{Message: &ServerMessage_Pong{Pong: &Pong{}}},
	}
	for name, msg := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteFrame(&buf, msg); err != nil {
				t.Fatalf("WriteFrame: %v", err)
			}
			got := msg.ProtoReflect().New().Interface()
			if err := ReadFrame(&buf, got); err != nil {
				t.Fatalf("ReadFrame: %v", err)
			}
			if !proto.Equal(msg, got) {
				t.Fatalf("round trip = %v, want %v", got, msg)
			}
		})
	}
}

// TestWriteFrameKnownAnswer checks the exact bytes a stated ClientHello encodes
// to, including its 4-byte big-endian length prefix.
func TestWriteFrameKnownAnswer(t *testing.T) {
	msg := &ClientHello{
		ProtocolVersion: 1,
		ApiKey:          "key",
		Request: &ClientHello_Register{Register: &Register{
			PublicKey:    []byte("0123456789abcdef0123456789abcdef"),
			RelayAddress: "relay.example:7000",
			RendezvousId: "0123456789abcdefghjkmnpqrstvwxyz",
			Signature:    []byte("sig"),
		}},
	}
	want := "\x00\x00\x00\x66" +
		"\x08\x01\x12\x03key" +
		"\x1a\x5d" +
		"\x0a\x20" + "0123456789abcdef0123456789abcdef" +
		"\x12\x12" + "relay.example:7000" +
		"\x1a\x20" + "0123456789abcdefghjkmnpqrstvwxyz" +
		"\x22\x03sig"
	var buf bytes.Buffer
	if err := WriteFrame(&buf, msg); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if got := buf.Bytes(); !bytes.Equal(got, []byte(want)) {
		t.Fatalf("frame = %x, want %x", got, want)
	}
}

// TestRegistrationStatementKnownAnswer checks the registration statement's exact
// bytes for a fixed exported key, relay address and rendezvous id.
func TestRegistrationStatementKnownAnswer(t *testing.T) {
	exported := make([]byte, ExporterLength)
	for i := range exported {
		exported[i] = byte(i)
	}
	got := RegistrationStatement(exported, "relay.example:7000", "0123456789abcdefghjkmnpqrstvwxyz")
	want := "peers relay register v1\x00" +
		"\x00\x01\x02\x03\x04\x05\x06\a\b\t\n\v\f\r\x0e\x0f\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f" +
		"relay.example:7000\x00" +
		"0123456789abcdefghjkmnpqrstvwxyz"
	if string(got) != want {
		t.Fatalf("statement = %q, want %q", got, want)
	}
}

// TestReadFrameLeavesTrailingBytes checks that a frame read consumes no byte
// beyond the frame, leaving the following bytes readable.
func TestReadFrameLeavesTrailingBytes(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, &ClientMessage{Message: &ClientMessage_Ping{Ping: &Ping{}}}); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	buf.WriteString("tail")
	var got ClientMessage
	if err := ReadFrame(&buf, &got); err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if rest := buf.String(); rest != "tail" {
		t.Fatalf("remaining bytes = %q, want %q", rest, "tail")
	}
}

// TestReadFrameTooLargeWithoutReadingBody checks that an oversized stated length
// is refused before the body is consumed.
func TestReadFrameTooLargeWithoutReadingBody(t *testing.T) {
	var buf bytes.Buffer
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], MaxFrameSize+1)
	buf.Write(header[:])
	buf.WriteString("payload")
	var got ServerMessage
	err := ReadFrame(&buf, &got)
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("ReadFrame = %v, want ErrFrameTooLarge", err)
	}
	if rest := buf.String(); rest != "payload" {
		t.Fatalf("remaining bytes = %q, want %q", rest, "payload")
	}
}

// TestReadFrameAcceptsMaxFrameSize checks that a body of exactly MaxFrameSize
// decodes successfully.
func TestReadFrameAcceptsMaxFrameSize(t *testing.T) {
	body := make([]byte, MaxFrameSize)
	body[0] = 0x7a // unknown field 15, length-delimited
	body[1] = 0xfd // payload length 16381
	body[2] = 0x7f
	var buf bytes.Buffer
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], MaxFrameSize)
	buf.Write(header[:])
	buf.Write(body)
	var got ServerMessage
	if err := ReadFrame(&buf, &got); err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("%d bytes left unread, want 0", buf.Len())
	}
}

// TestReadFrameEmpty checks that an empty reader reports io.EOF.
func TestReadFrameEmpty(t *testing.T) {
	var got ServerMessage
	if err := ReadFrame(bytes.NewReader(nil), &got); !errors.Is(err, io.EOF) {
		t.Fatalf("ReadFrame = %v, want io.EOF", err)
	}
}

// TestReadFrameTruncatedHeader checks that a partial length prefix reports
// io.ErrUnexpectedEOF.
func TestReadFrameTruncatedHeader(t *testing.T) {
	var got ServerMessage
	if err := ReadFrame(bytes.NewReader([]byte{0x00, 0x00}), &got); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadFrame = %v, want io.ErrUnexpectedEOF", err)
	}
}

// TestReadFrameMissingBody checks that a complete header stating a body with no
// body bytes reports io.ErrUnexpectedEOF.
func TestReadFrameMissingBody(t *testing.T) {
	var got ServerMessage
	if err := ReadFrame(bytes.NewReader([]byte{0x00, 0x00, 0x00, 0x0a}), &got); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadFrame = %v, want io.ErrUnexpectedEOF", err)
	}
}

// TestReadFrameTruncatedBody checks that a body shorter than its stated length
// reports io.ErrUnexpectedEOF.
func TestReadFrameTruncatedBody(t *testing.T) {
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], 10)
	in := append(header[:], 0x08, 0x01, 0x00)
	var got ServerMessage
	if err := ReadFrame(bytes.NewReader(in), &got); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadFrame = %v, want io.ErrUnexpectedEOF", err)
	}
}

// TestReadFrameDecodeError checks that a body that is not a valid message
// returns the decoding error.
func TestReadFrameDecodeError(t *testing.T) {
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], 1)
	in := append(header[:], 0xff)
	var got ServerMessage
	err := ReadFrame(bytes.NewReader(in), &got)
	if err == nil {
		t.Fatal("ReadFrame decoded an invalid body")
	}
	if errors.Is(err, ErrFrameTooLarge) || errors.Is(err, io.EOF) {
		t.Fatalf("ReadFrame = %v, want a decoding error", err)
	}
}

// TestReadFrameZeroLength checks that a zero-length frame decodes as an empty
// message.
func TestReadFrameZeroLength(t *testing.T) {
	var got ClientMessage
	if err := ReadFrame(bytes.NewReader([]byte{0x00, 0x00, 0x00, 0x00}), &got); err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if !proto.Equal(&got, &ClientMessage{}) {
		t.Fatalf("decoded = %v, want an empty message", &got)
	}
}

// TestWriteFrameAcceptsMaxFrameSize checks that a body of exactly MaxFrameSize
// is written with its 4-byte length prefix.
func TestWriteFrameAcceptsMaxFrameSize(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, &ClientHello{ApiKey: strings.Repeat("x", MaxFrameSize-3)}); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if got := buf.Len(); got != MaxFrameSize+4 {
		t.Fatalf("%d bytes written, want %d", got, MaxFrameSize+4)
	}
}

// TestWriteFrameRejectsOverMaxFrameSize checks that a body of MaxFrameSize+1 is
// refused with ErrFrameTooLarge and nothing is written.
func TestWriteFrameRejectsOverMaxFrameSize(t *testing.T) {
	var buf bytes.Buffer
	err := WriteFrame(&buf, &ClientHello{ApiKey: strings.Repeat("x", MaxFrameSize-2)})
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("WriteFrame = %v, want ErrFrameTooLarge", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("%d bytes written, want 0", buf.Len())
	}
}

// TestWriteFrameTooLarge checks that an oversized message is refused with
// ErrFrameTooLarge and nothing is written.
func TestWriteFrameTooLarge(t *testing.T) {
	var buf bytes.Buffer
	err := WriteFrame(&buf, &ClientHello{ApiKey: strings.Repeat("x", MaxFrameSize)})
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("WriteFrame = %v, want ErrFrameTooLarge", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("%d bytes written, want 0", buf.Len())
	}
}

type countingWriter struct {
	writes int
	buf    bytes.Buffer
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes++
	return w.buf.Write(p)
}

// TestWriteFrameOneWrite checks that one frame is issued as a single Write call.
func TestWriteFrameOneWrite(t *testing.T) {
	var w countingWriter
	if err := WriteFrame(&w, &ClientMessage{Message: &ClientMessage_Ping{Ping: &Ping{}}}); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if w.writes != 1 {
		t.Fatalf("%d Write calls, want 1", w.writes)
	}
}

// TestWriteFrameMarshalError checks that an unencodable message returns the
// encoding error and writes nothing.
func TestWriteFrameMarshalError(t *testing.T) {
	var buf bytes.Buffer
	err := WriteFrame(&buf, &ClientHello{ApiKey: string([]byte{0xff})})
	if err == nil {
		t.Fatal("WriteFrame encoded an invalid message")
	}
	if buf.Len() != 0 {
		t.Fatalf("%d bytes written, want 0", buf.Len())
	}
}

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

// TestWriteFrameShortWrite checks that a writer accepting fewer bytes than
// offered reports io.ErrShortWrite.
func TestWriteFrameShortWrite(t *testing.T) {
	if err := WriteFrame(shortWriter{}, &ClientMessage{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("WriteFrame = %v, want io.ErrShortWrite", err)
	}
}

type errorWriter struct{ err error }

func (w errorWriter) Write([]byte) (int, error) { return 0, w.err }

// TestWriteFrameWriteError checks that a writer's error is returned.
func TestWriteFrameWriteError(t *testing.T) {
	if err := WriteFrame(errorWriter{err: io.ErrClosedPipe}, &ClientMessage{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("WriteFrame = %v, want io.ErrClosedPipe", err)
	}
}
