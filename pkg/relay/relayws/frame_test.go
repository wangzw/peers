package relayws

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type frameSpec struct {
	fin     bool
	rsv     byte
	opcode  byte
	masked  bool
	key     [4]byte
	payload []byte
}

func encodeFrame(s frameSpec) []byte {
	b0 := s.opcode
	if s.fin {
		b0 |= 0x80
	}
	b0 |= s.rsv
	out := []byte{b0}
	length := len(s.payload)
	b1 := byte(0)
	if s.masked {
		b1 = 0x80
	}
	switch {
	case length <= 125:
		b1 |= byte(length)
	case length <= 0xffff:
		b1 |= 126
	default:
		b1 |= 127
	}
	out = append(out, b1)
	switch {
	case length >= 126 && length <= 0xffff:
		out = append(out, byte(length>>8), byte(length))
	case length > 0xffff:
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(length))
		out = append(out, size[:]...)
	}
	if s.masked {
		out = append(out, s.key[:]...)
		for i, p := range s.payload {
			out = append(out, p^s.key[i&3])
		}
	} else {
		out = append(out, s.payload...)
	}
	return out
}

func decodeFrame(t *testing.T, raw []byte) (fin bool, opcode byte, masked bool, key [4]byte, payload, rest []byte) {
	t.Helper()
	if len(raw) < 2 {
		t.Fatalf("frame too short: %d bytes", len(raw))
	}
	b0, b1 := raw[0], raw[1]
	fin = b0&0x80 != 0
	opcode = b0 & 0x0f
	masked = b1&0x80 != 0
	length := int(b1 & 0x7f)
	offset := 2
	switch length {
	case 126:
		length = int(binary.BigEndian.Uint16(raw[offset:]))
		offset += 2
	case 127:
		length = int(binary.BigEndian.Uint64(raw[offset:]))
		offset += 8
	}
	if masked {
		copy(key[:], raw[offset:offset+4])
		offset += 4
	}
	payload = append([]byte(nil), raw[offset:offset+length]...)
	offset += length
	if masked {
		for i := range payload {
			payload[i] ^= key[i&3]
		}
	}
	return fin, opcode, masked, key, payload, raw[offset:]
}

func openedServer(data []byte) (*Conn, *bufferConn) {
	nc := newBufferConn(data)
	c := newConn(nc, bufio.NewReader(nc), bufio.NewWriter(nc), false)
	c.state = stateOpen
	return c, nc
}

func openedClient(data []byte) (*Conn, *bufferConn) {
	nc := newBufferConn(data)
	return newConn(nc, bufio.NewReaderSize(nc, 4096), nil, true), nc
}

func TestNextFrameKinds(t *testing.T) {
	close4001 := []byte{0x0f, 0xa1}
	close4001 = append(close4001, []byte("idle_timeout")...)
	cases := []struct {
		name string
		spec frameSpec
		want Frame
	}{{"binary", frameSpec{fin: true, opcode: 0x2, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("abc")}, Frame{Kind: FrameBinary, N: 3, Fin: true}},
		{"text", frameSpec{fin: true, opcode: 0x1, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("hi")}, Frame{Kind: FrameText, N: 2, Fin: true}},
		{"binary without FIN", frameSpec{fin: false, opcode: 0x2, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("x")}, Frame{Kind: FrameBinary, N: 1, Fin: false}},
		{"continuation", frameSpec{fin: false, opcode: 0x0, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("y")}, Frame{Kind: FrameContinuation, N: 1, Fin: false}},
		{"ok", frameSpec{fin: true, opcode: 0x2, masked: true, key: [4]byte{1, 2, 3, 4}, payload: nil}, Frame{Kind: FrameBinary, N: 0, Fin: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := openedServer(encodeFrame(tc.spec))
			buf := make([]byte, 1024)
			got, err := c.NextFrame(buf)
			if err != nil {
				t.Fatalf("NextFrame: %v", err)
			}
			if got != tc.want {
				t.Errorf("Frame = %+v, want %+v", got, tc.want)
			}
			if string(buf[:got.N]) != string(tc.spec.payload) {
				t.Errorf("payload = %q, want %q", buf[:got.N], tc.spec.payload)
			}
		})
	}

	t.Run("ping", func(t *testing.T) {
		c, _ := openedServer(encodeFrame(frameSpec{fin: true, opcode: 0x9, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("p")}))
		buf := make([]byte, 16)
		got, err := c.NextFrame(buf)
		if err != nil || got.Kind != FramePing || !got.Fin || got.N != 1 || buf[0] != 'p' {
			t.Fatalf("Ping = (%+v, %v), payload %q", got, err, buf[:got.N])
		}
	})
	t.Run("pong", func(t *testing.T) {
		c, _ := openedServer(encodeFrame(frameSpec{fin: true, opcode: 0xa, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("q")}))
		buf := make([]byte, 16)
		got, err := c.NextFrame(buf)
		if err != nil || got.Kind != FramePong || got.N != 1 || buf[0] != 'q' {
			t.Fatalf("Pong = (%+v, %v), payload %q", got, err, buf[:got.N])
		}
	})
	t.Run("close with code and reason", func(t *testing.T) {
		c, _ := openedServer(encodeFrame(frameSpec{fin: true, opcode: 0x8, masked: true, key: [4]byte{1, 2, 3, 4}, payload: close4001}))
		buf := make([]byte, 64)
		got, err := c.NextFrame(buf)
		if err != nil {
			t.Fatalf("NextFrame: %v", err)
		}
		want := Frame{Kind: FrameClose, N: len(close4001), Fin: true, Code: 4001, Reason: "idle_timeout"}
		if got != want {
			t.Errorf("Frame = %+v, want %+v", got, want)
		}
	})
	t.Run("empty close", func(t *testing.T) {
		c, _ := openedServer(encodeFrame(frameSpec{fin: true, opcode: 0x8, masked: true, key: [4]byte{1, 2, 3, 4}}))
		buf := make([]byte, 16)
		got, err := c.NextFrame(buf)
		if err != nil || got.Kind != FrameClose || got.Code != 0 || got.Reason != "" || got.N != 0 {
			t.Fatalf("Frame = (%+v, %v), want an empty close", got, err)
		}
	})
	t.Run("client role", func(t *testing.T) {
		cases := []struct {
			name string
			spec frameSpec
			want Frame
		}{
			{"binary", frameSpec{fin: true, opcode: 0x2, payload: []byte("abc")}, Frame{Kind: FrameBinary, N: 3, Fin: true}},
			{"text", frameSpec{fin: true, opcode: 0x1, payload: []byte("hi")}, Frame{Kind: FrameText, N: 2, Fin: true}},
			{"binary without FIN", frameSpec{fin: false, opcode: 0x2, payload: []byte("x")}, Frame{Kind: FrameBinary, N: 1, Fin: false}},
			{"continuation", frameSpec{fin: true, opcode: 0x0, payload: []byte("y")}, Frame{Kind: FrameContinuation, N: 1, Fin: true}},
			{"empty binary", frameSpec{fin: true, opcode: 0x2}, Frame{Kind: FrameBinary, N: 0, Fin: true}},
			{"ping", frameSpec{fin: true, opcode: 0x9, payload: []byte("p")}, Frame{Kind: FramePing, N: 1, Fin: true}},
			{"pong", frameSpec{fin: true, opcode: 0xa, payload: []byte("q")}, Frame{Kind: FramePong, N: 1, Fin: true}},
			{"close", frameSpec{fin: true, opcode: 0x8, payload: close4001}, Frame{Kind: FrameClose, N: len(close4001), Fin: true, Code: 4001, Reason: "idle_timeout"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				c, _ := openedClient(encodeFrame(tc.spec))
				buf := make([]byte, 64)
				got, err := c.NextFrame(buf)
				if err != nil {
					t.Fatalf("NextFrame: %v", err)
				}
				if got != tc.want {
					t.Errorf("Frame = %+v, want %+v", got, tc.want)
				}
				if string(buf[:got.N]) != string(tc.spec.payload) {
					t.Errorf("payload = %q, want %q", buf[:got.N], tc.spec.payload)
				}
			})
		}
	})
}

func TestNextFrameUnmasksInPlace(t *testing.T) {
	c, _ := openedServer(encodeFrame(frameSpec{fin: true, opcode: 0x2, masked: true, key: [4]byte{9, 8, 7, 6}, payload: []byte("hello")}))
	buf := make([]byte, 16)
	got, err := c.NextFrame(buf)
	if err != nil {
		t.Fatalf("NextFrame: %v", err)
	}
	if string(buf[:got.N]) != "hello" {
		t.Errorf("payload = %q, want %q", buf[:got.N], "hello")
	}
}

func TestNextFrameRefusals(t *testing.T) {
	key := [4]byte{1, 2, 3, 4}
	trailer := []byte("TRAILER")
	withTrailer := func(raw []byte) []byte {
		return append(raw, trailer...)
	}
	masked := func(opcode byte, payload []byte, rsv byte, fin bool) []byte {
		return withTrailer(encodeFrame(frameSpec{fin: fin, rsv: rsv, opcode: opcode, masked: true, key: key, payload: payload}))
	}
	bigLength := withTrailer(append([]byte{0x82, 0xfe, 0x9c, 0x40}, key[:]...))

	cases := []struct {
		name     string
		client   bool
		raw      []byte
		consumed int
		want     error
	}{
		{"unmasked on server", false, withTrailer(encodeFrame(frameSpec{fin: true, opcode: 0x2, payload: []byte{1, 2, 3}})), 2, ErrUnmasked},
		{"masked on client", true, masked(0x2, []byte{1, 2, 3}, 0, true), 2, ErrProtocol},
		{"reserved bit", false, masked(0x2, []byte{4, 5}, 0x40, true), 2, ErrProtocol},
		{"reserved opcode", false, masked(0x3, []byte{6}, 0, true), 2, ErrProtocol},
		{"control without FIN", false, masked(0x9, []byte{7}, 0, false), 2, ErrProtocol},
		{"control over 125", false, masked(0x9, make([]byte, 126), 0, true), 2, ErrProtocol},
		{"64-bit length with MSB", true, withTrailer(append([]byte{0x82, 127, 0x80, 0, 0, 0, 0, 0, 0, 0}, []byte{8, 9}...)), 10, ErrProtocol},
		{"non-minimal 126", true, withTrailer(append([]byte{0x82, 126, 0, 5}, []byte{1, 2, 3, 4, 5}...)), 4, ErrProtocol},
		{"non-minimal 127", true, withTrailer(append([]byte{0x82, 127, 0, 0, 0, 0, 0, 0, 0, 100}, make([]byte, 100)...)), 10, ErrProtocol},
		{"one-byte close", false, masked(0x8, []byte{0}, 0, true), 2, ErrProtocol},
		{"message too big", false, bigLength, 4, ErrMessageTooBig},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var c *Conn
			if tc.client {
				c, _ = openedClient(tc.raw)
			} else {
				c, _ = openedServer(tc.raw)
			}
			_, err := c.NextFrame(make([]byte, MaxMessage))
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			assertOnlySentinel(t, err, tc.want)
			if got, want := c.br.Buffered(), len(tc.raw)-tc.consumed; got != want {
				t.Errorf("reader buffers %d bytes after the refusal, want %d (the payload and the bytes after it)", got, want)
			}
		})
	}

	t.Run("short buffer", func(t *testing.T) {
		raw := withTrailer(encodeFrame(frameSpec{fin: true, opcode: 0x2, payload: make([]byte, 10)}))
		c, _ := openedClient(raw)
		_, err := c.NextFrame(make([]byte, 5))
		if !errors.Is(err, io.ErrShortBuffer) {
			t.Fatalf("error = %v, want io.ErrShortBuffer", err)
		}
		for _, sentinel := range []error{ErrMessageTooBig, ErrUnmasked, ErrProtocol, ErrHandshake, ErrState} {
			if errors.Is(err, sentinel) {
				t.Errorf("short-buffer error wraps %v", sentinel)
			}
		}
		if got, want := c.br.Buffered(), len(raw)-2; got != want {
			t.Errorf("reader buffers %d bytes after the short-buffer error, want %d", got, want)
		}
	})
}

func assertOnlySentinel(t *testing.T, err, want error) {
	t.Helper()
	for _, sentinel := range []error{ErrMessageTooBig, ErrUnmasked, ErrProtocol, ErrHandshake, ErrState} {
		if sentinel != want && errors.Is(err, sentinel) {
			t.Errorf("error also wraps %v", sentinel)
		}
	}
}

func TestWriteServerUnmasked(t *testing.T) {
	c, nc := openedServer(nil)
	payload := []byte("payload")
	original := append([]byte(nil), payload...)
	if err := c.WriteBinary(payload); err != nil {
		t.Fatalf("WriteBinary: %v", err)
	}
	fin, opcode, masked, _, got, rest := decodeFrame(t, nc.w.Bytes())
	if !fin || opcode != 0x2 || masked {
		t.Errorf("frame = fin %v opcode %#x masked %v, want a whole unmasked binary frame", fin, opcode, masked)
	}
	if string(got) != string(original) {
		t.Errorf("payload = %q, want %q", got, original)
	}
	if len(rest) != 0 {
		t.Errorf("%d bytes follow the frame", len(rest))
	}
	if string(payload) != string(original) {
		t.Errorf("WriteBinary modified the caller's slice")
	}
}

func TestWriteClientMasked(t *testing.T) {
	c, nc := openedClient(nil)
	first := []byte("first")
	second := []byte("second")
	originalFirst := append([]byte(nil), first...)
	originalSecond := append([]byte(nil), second...)
	if err := c.WriteBinary(first); err != nil {
		t.Fatalf("WriteBinary: %v", err)
	}
	if err := c.WriteBinary(second); err != nil {
		t.Fatalf("WriteBinary: %v", err)
	}
	fin1, opcode1, masked1, key1, payload1, rest := decodeFrame(t, nc.w.Bytes())
	if !fin1 || opcode1 != 0x2 || !masked1 || string(payload1) != string(originalFirst) {
		t.Fatalf("first frame = fin %v opcode %#x masked %v payload %q", fin1, opcode1, masked1, payload1)
	}
	_, opcode2, masked2, key2, payload2, rest := decodeFrame(t, rest)
	if opcode2 != 0x2 || !masked2 || string(payload2) != string(originalSecond) {
		t.Fatalf("second frame = opcode %#x masked %v payload %q", opcode2, masked2, payload2)
	}
	if len(rest) != 0 {
		t.Errorf("%d bytes follow the frames", len(rest))
	}
	if key1 == key2 {
		t.Errorf("both frames used mask key %v", key1)
	}
	if string(first) != string(originalFirst) || string(second) != string(originalSecond) {
		t.Errorf("WriteBinary modified the caller's slice")
	}
}

func TestWriteClientMasksControl(t *testing.T) {
	closeBody := append([]byte{0x0f, 0xa1}, []byte("bye")...)
	cases := []struct {
		name    string
		payload []byte
		opcode  byte
		call    func(*Conn, []byte) error
	}{
		{"ping", []byte("ping"), 0x9, func(c *Conn, p []byte) error { return c.WritePing(p) }},
		{"pong", []byte("pong"), 0xa, func(c *Conn, p []byte) error { return c.WritePong(p) }},
		{"close", []byte("bye"), 0x8, func(c *Conn, p []byte) error { return c.WriteClose(4001, string(p)) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, nc := openedClient(nil)
			original := append([]byte(nil), tc.payload...)
			if err := tc.call(c, tc.payload); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			fin, opcode, masked, _, got, rest := decodeFrame(t, nc.w.Bytes())
			if !fin || opcode != tc.opcode || !masked {
				t.Fatalf("frame = fin %v opcode %#x masked %v, want a whole masked control frame", fin, opcode, masked)
			}
			want := tc.payload
			if tc.opcode == 0x8 {
				want = closeBody
			}
			if string(got) != string(want) {
				t.Errorf("payload = %q, want %q", got, want)
			}
			if len(rest) != 0 {
				t.Errorf("%d bytes follow the frame", len(rest))
			}
			if string(tc.payload) != string(original) {
				t.Errorf("%s modified the caller's slice", tc.name)
			}
		})
	}
}

func TestWriteLimits(t *testing.T) {
	cases := []struct {
		name string
		call func(*Conn) error
		want error
	}{
		{"binary over MaxMessage", func(c *Conn) error { return c.WriteBinary(make([]byte, MaxMessage+1)) }, ErrMessageTooBig},
		{"ping over 125", func(c *Conn) error { return c.WritePing(make([]byte, 126)) }, ErrProtocol},
		{"pong over 125", func(c *Conn) error { return c.WritePong(make([]byte, 126)) }, ErrProtocol},
		{"close code low", func(c *Conn) error { return c.WriteClose(999, "") }, ErrProtocol},
		{"close code high", func(c *Conn) error { return c.WriteClose(5000, "") }, ErrProtocol},
		{"close code 1004", func(c *Conn) error { return c.WriteClose(1004, "") }, ErrProtocol},
		{"close code 1005", func(c *Conn) error { return c.WriteClose(1005, "") }, ErrProtocol},
		{"close code 1006", func(c *Conn) error { return c.WriteClose(1006, "") }, ErrProtocol},
		{"close code 1015", func(c *Conn) error { return c.WriteClose(1015, "") }, ErrProtocol},
		{"close reason over 123", func(c *Conn) error { return c.WriteClose(1000, string(make([]byte, 124))) }, ErrProtocol},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, nc := openedServer(nil)
			if err := tc.call(c); !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			if nc.w.Len() != 0 {
				t.Errorf("a refused write wrote %d bytes", nc.w.Len())
			}
		})
	}

	t.Run("binary at the limit", func(t *testing.T) {
		c, nc := openedServer(nil)
		if err := c.WriteBinary(make([]byte, MaxMessage)); err != nil {
			t.Fatalf("WriteBinary: %v", err)
		}
		_, _, _, _, payload, _ := decodeFrame(t, nc.w.Bytes())
		if len(payload) != MaxMessage {
			t.Errorf("payload length = %d, want %d", len(payload), MaxMessage)
		}
	})
	t.Run("empty binary", func(t *testing.T) {
		c, nc := openedServer(nil)
		if err := c.WriteBinary(nil); err != nil {
			t.Fatalf("WriteBinary: %v", err)
		}
		_, opcode, _, _, payload, _ := decodeFrame(t, nc.w.Bytes())
		if opcode != 0x2 || len(payload) != 0 {
			t.Errorf("empty binary = opcode %#x payload %q", opcode, payload)
		}
	})
	t.Run("close reason at the limit", func(t *testing.T) {
		c, _ := openedServer(nil)
		if err := c.WriteClose(1000, string(make([]byte, 123))); err != nil {
			t.Errorf("WriteClose with a 123-byte reason: %v", err)
		}
	})
}

func TestWriteClose(t *testing.T) {
	data := encodeFrame(frameSpec{fin: true, opcode: 0x9, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("later")})
	c, nc := openedServer(data)
	if err := c.WriteClose(4001, "idle_timeout"); err != nil {
		t.Fatalf("WriteClose: %v", err)
	}
	fin, opcode, _, _, payload, _ := decodeFrame(t, nc.w.Bytes())
	if !fin || opcode != 0x8 {
		t.Fatalf("close frame = fin %v opcode %#x", fin, opcode)
	}
	if code := binary.BigEndian.Uint16(payload[:2]); code != 4001 || string(payload[2:]) != "idle_timeout" {
		t.Errorf("close body = %v, want code 4001 and reason idle_timeout", payload)
	}
	for _, write := range []struct {
		name string
		call func() error
	}{
		{"binary", func() error { return c.WriteBinary([]byte("x")) }},
		{"ping", func() error { return c.WritePing([]byte("x")) }},
		{"pong", func() error { return c.WritePong([]byte("x")) }},
	} {
		if err := write.call(); !errors.Is(err, ErrState) {
			t.Errorf("%s after WriteClose = %v, want ErrState", write.name, err)
		}
	}
	buf := make([]byte, 32)
	frame, err := c.NextFrame(buf)
	if err != nil || frame.Kind != FramePing || string(buf[:frame.N]) != "later" {
		t.Errorf("read after WriteClose = (%+v, %v), payload %q", frame, err, buf[:frame.N])
	}
}

type failingConn struct{}

func (failingConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (failingConn) Write([]byte) (int, error)        { return 0, errors.New("write failed") }
func (failingConn) Close() error                     { return nil }
func (failingConn) LocalAddr() net.Addr              { return testAddr{} }
func (failingConn) RemoteAddr() net.Addr             { return testAddr{} }
func (failingConn) SetDeadline(time.Time) error      { return nil }
func (failingConn) SetReadDeadline(time.Time) error  { return nil }
func (failingConn) SetWriteDeadline(time.Time) error { return nil }

func TestWriteFailureIsFinal(t *testing.T) {
	t.Run("server", func(t *testing.T) {
		c := newConn(failingConn{}, bufio.NewReader(failingConn{}), bufio.NewWriter(failingConn{}), false)
		c.state = stateOpen
		if err := c.WriteBinary([]byte("x")); err == nil {
			t.Fatal("WriteBinary succeeded on a failing connection")
		}
		err := c.WriteBinary([]byte("y"))
		if !errors.Is(err, ErrState) {
			t.Fatalf("second WriteBinary = %v, want ErrState", err)
		}
	})
	t.Run("client", func(t *testing.T) {
		c := newConn(failingConn{}, bufio.NewReader(failingConn{}), nil, true)
		if err := c.WriteBinary([]byte("x")); err == nil {
			t.Fatal("WriteBinary succeeded on a failing connection")
		}
		err := c.WriteBinary([]byte("y"))
		if !errors.Is(err, ErrState) {
			t.Fatalf("second WriteBinary = %v, want ErrState", err)
		}
	})
}

func TestReadTimeoutLeavesReadable(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	c := newConn(a, bufio.NewReader(a), bufio.NewWriter(a), false)
	c.state = stateOpen
	if err := c.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	_, err := c.NextFrame(make([]byte, 64))
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("NextFrame error = %v, want a timeout", err)
	}
	if err := c.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	frame := encodeFrame(frameSpec{fin: true, opcode: 0x2, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("again")})
	go func() { _, _ = b.Write(frame) }()
	if err := c.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	got, err := c.NextFrame(buf)
	if err != nil || string(buf[:got.N]) != "again" {
		t.Fatalf("NextFrame after the timeout = (%+v, %v), payload %q", got, err, buf[:got.N])
	}
}

func TestReadMidFrameFailureIsFinal(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	c := newConn(a, bufio.NewReader(a), bufio.NewWriter(a), false)
	c.state = stateOpen
	done := make(chan error, 1)
	go func() {
		_, err := c.NextFrame(make([]byte, 64))
		done <- err
	}()
	wrote := make(chan error, 1)
	go func() {
		_ = b.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, err := b.Write([]byte{0x82})
		wrote <- err
	}()
	select {
	case err := <-wrote:
		if err != nil {
			t.Fatalf("peer write: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NextFrame did not take the first header byte")
	}
	if err := c.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Fatalf("NextFrame error = %v, want a timeout mid-frame", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the read deadline did not interrupt the mid-frame read")
	}
	if err := c.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.NextFrame(make([]byte, 64)); !errors.Is(err, ErrState) {
		t.Fatalf("NextFrame after a mid-frame failure = %v, want ErrState", err)
	}
}

func TestReadEOFIsFinal(t *testing.T) {
	c, _ := openedServer(nil)
	if _, err := c.NextFrame(make([]byte, 16)); err == nil {
		t.Fatal("NextFrame succeeded at end of input")
	}
	if _, err := c.NextFrame(make([]byte, 16)); !errors.Is(err, ErrState) {
		t.Fatalf("second NextFrame = %v, want ErrState", err)
	}
}

func TestFrameBeforeComplete(t *testing.T) {
	c := acceptedConn()
	if _, err := c.NextFrame(make([]byte, 16)); !errors.Is(err, ErrState) {
		t.Errorf("NextFrame before Complete = %v, want ErrState", err)
	}
	for _, call := range []struct {
		name string
		fn   func() error
	}{
		{"WriteBinary", func() error { return c.WriteBinary([]byte("x")) }},
		{"WritePing", func() error { return c.WritePing([]byte("x")) }},
		{"WritePong", func() error { return c.WritePong([]byte("x")) }},
		{"WriteClose", func() error { return c.WriteClose(1000, "") }},
	} {
		if err := call.fn(); !errors.Is(err, ErrState) {
			t.Errorf("%s before Complete = %v, want ErrState", call.name, err)
		}
	}
}

func TestConcurrentWritesWhole(t *testing.T) {
	c, nc := openedServer(nil)
	const writers = 20
	payloads := make(map[string]bool, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		payload := []byte{byte('a' + i)}
		payloads[string(payload)] = true
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.WriteBinary(payload); err != nil {
				t.Errorf("WriteBinary: %v", err)
			}
		}()
	}
	wg.Wait()
	raw := nc.w.Bytes()
	for len(raw) > 0 {
		_, opcode, masked, _, payload, rest := decodeFrame(t, raw)
		if opcode != 0x2 || masked || !payloads[string(payload)] {
			t.Fatalf("interleaved or unknown frame: opcode %#x masked %v payload %q", opcode, masked, payload)
		}
		delete(payloads, string(payload))
		raw = rest
	}
	if len(payloads) != 0 {
		t.Errorf("%d payloads missing", len(payloads))
	}
}

func TestCloseUnblocksRead(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = b.Close() }()
	c := newConn(a, bufio.NewReader(a), bufio.NewWriter(a), false)
	c.state = stateOpen
	done := make(chan error, 1)
	go func() {
		_, err := c.NextFrame(make([]byte, 16))
		done <- err
	}()
	wrote := make(chan error, 1)
	go func() {
		_ = b.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, err := b.Write([]byte{0x82})
		wrote <- err
	}()
	select {
	case err := <-wrote:
		if err != nil {
			t.Fatalf("peer write: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NextFrame did not take the first header byte")
	}
	_ = c.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("NextFrame succeeded after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not unblock NextFrame")
	}
}

func TestCloseUnblocksWrite(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = b.Close() }()
	c := newConn(a, bufio.NewReader(a), bufio.NewWriter(a), false)
	c.state = stateOpen
	done := make(chan error, 1)
	go func() { done <- c.WriteBinary([]byte("blocked")) }()
	if err := b.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Read(make([]byte, 1)); err != nil {
		t.Fatalf("peer read: %v", err)
	}
	_ = b.SetReadDeadline(time.Time{})
	_ = c.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("WriteBinary succeeded after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not unblock WriteBinary")
	}
}

func TestBytesAfterHandshakeServer(t *testing.T) {
	conns := make(chan *Conn, 1)
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Accept(w, r, ServerOptions{Subprotocol: testSubprotocol})
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		conns <- c
		<-done
		_ = c.Close()
	}))
	defer srv.Close()
	defer close(done)

	raw, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = raw.Close() }()
	frame := encodeFrame(frameSpec{fin: true, opcode: 0x2, masked: true, key: [4]byte{1, 2, 3, 4}, payload: []byte("early")})
	if _, err := raw.Write(append([]byte(validRequestText), frame...)); err != nil {
		t.Fatal(err)
	}
	var c *Conn
	select {
	case c = <-conns:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler did not accept the connection")
	}
	if err := c.Complete(); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if err := c.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	got, err := c.NextFrame(buf)
	if err != nil || string(buf[:got.N]) != "early" {
		t.Fatalf("first NextFrame = (%+v, %v), payload %q", got, err, buf[:got.N])
	}
}

func TestBytesAfterHandshakeClient(t *testing.T) {
	frame := encodeFrame(frameSpec{fin: true, opcode: 0x2, payload: []byte("early")})
	s := newScripted(t, func(req string, c net.Conn) {
		key := headerValue(req, "Sec-WebSocket-Key")
		_, _ = c.Write(append([]byte(response101(key, "")), frame...))
	})
	nc := dialRaw(t, s.addr)
	c, _, err := Client(context.Background(), nc, ClientRequest{
		URL:         mustURL(t, "ws://"+s.addr+"/v2/connect"),
		Subprotocol: testSubprotocol,
	})
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	if err := c.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	got, err := c.NextFrame(buf)
	if err != nil || string(buf[:got.N]) != "early" {
		t.Fatalf("first NextFrame = (%+v, %v), payload %q", got, err, buf[:got.N])
	}
}

type discardConn struct{}

func (discardConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (discardConn) Write(p []byte) (int, error)      { return len(p), nil }
func (discardConn) Close() error                     { return nil }
func (discardConn) LocalAddr() net.Addr              { return testAddr{} }
func (discardConn) RemoteAddr() net.Addr             { return testAddr{} }
func (discardConn) SetDeadline(time.Time) error      { return nil }
func (discardConn) SetReadDeadline(time.Time) error  { return nil }
func (discardConn) SetWriteDeadline(time.Time) error { return nil }

func TestFrameAllocs(t *testing.T) {
	buf := make([]byte, MaxMessage)
	maskedFrame := encodeFrame(frameSpec{fin: true, opcode: 0x2, masked: true, key: [4]byte{1, 2, 3, 4}, payload: make([]byte, 64)})
	unmaskedFrame := encodeFrame(frameSpec{fin: true, opcode: 0x2, payload: make([]byte, 64)})

	t.Run("server read", func(t *testing.T) {
		c, _ := openedServer(bytes.Repeat(maskedFrame, 200))
		var err error
		allocs := testing.AllocsPerRun(100, func() { _, err = c.NextFrame(buf) })
		if err != nil {
			t.Fatalf("NextFrame: %v", err)
		}
		if allocs != 0 {
			t.Errorf("NextFrame allocated %v times, want 0", allocs)
		}
	})
	t.Run("client read", func(t *testing.T) {
		c, _ := openedClient(bytes.Repeat(unmaskedFrame, 200))
		var err error
		allocs := testing.AllocsPerRun(100, func() { _, err = c.NextFrame(buf) })
		if err != nil {
			t.Fatalf("NextFrame: %v", err)
		}
		if allocs != 0 {
			t.Errorf("NextFrame allocated %v times, want 0", allocs)
		}
	})

	payload := make([]byte, 64)
	control := []byte("ping")
	server := newConn(discardConn{}, bufio.NewReader(discardConn{}), bufio.NewWriter(discardConn{}), false)
	server.state = stateOpen
	client := newConn(discardConn{}, bufio.NewReader(discardConn{}), nil, true)
	for _, tc := range []struct {
		name string
		c    *Conn
	}{
		{"server write", server},
		{"client write", client},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			allocs := testing.AllocsPerRun(200, func() {
				if err = tc.c.WriteBinary(payload); err == nil {
					err = tc.c.WritePing(control)
				}
				if err == nil {
					err = tc.c.WritePong(control)
				}
			})
			if err != nil {
				t.Fatalf("write: %v", err)
			}
			if allocs != 0 {
				t.Errorf("writes allocated %v times, want 0", allocs)
			}
		})
	}
}

func FuzzFrameReader(f *testing.F) {
	key := [4]byte{1, 2, 3, 4}
	// A seed is a role bit, a buffer length, and the frame bytes. data[0]&1
	// selects the role (0 server, 1 client), data[1:3] is the buffer length, and
	// data[3:] is the frame.
	seed := func(role byte, bufLen int, frame []byte) []byte {
		out := []byte{role, byte(bufLen >> 8), byte(bufLen)}
		return append(out, frame...)
	}
	masked := func(opcode byte, payload []byte, rsv byte, fin bool) []byte {
		return encodeFrame(frameSpec{fin: fin, rsv: rsv, opcode: opcode, masked: true, key: key, payload: payload})
	}
	unmasked := func(opcode byte, payload []byte) []byte {
		return encodeFrame(frameSpec{fin: true, opcode: opcode, payload: payload})
	}

	seeds := [][]byte{
		seed(0, MaxMessage, masked(0x0, []byte("continuation"), 0, true)),
		seed(0, MaxMessage, masked(0x1, []byte("text"), 0, true)),
		seed(0, MaxMessage, masked(0x2, []byte("binary"), 0, true)),
		seed(0, MaxMessage, masked(0x8, []byte{0x0f, 0xa1}, 0, true)),
		seed(0, MaxMessage, masked(0x9, []byte("ping"), 0, true)),
		seed(0, MaxMessage, masked(0xa, []byte("pong"), 0, true)),
		seed(1, MaxMessage, unmasked(0x2, []byte("unmasked"))),
		seed(0, MaxMessage, unmasked(0x2, []byte("unmasked"))),
		seed(1, MaxMessage, masked(0x2, []byte("masked"), 0, true)),
		seed(0, MaxMessage, masked(0x2, nil, 0x40, true)),
		seed(0, MaxMessage, masked(0x3, nil, 0, true)),
		seed(0, MaxMessage, masked(0x9, nil, 0, false)),
		seed(0, MaxMessage, masked(0x9, make([]byte, 126), 0, true)),
		seed(1, MaxMessage, []byte{0x82, 127, 0x80, 0, 0, 0, 0, 0, 0, 0}),
		seed(1, MaxMessage, []byte{0x82, 126, 0, 5, 1, 2, 3, 4, 5}),
		seed(1, MaxMessage, append([]byte{0x82, 127, 0, 0, 0, 0, 0, 0, 0, 100}, make([]byte, 100)...)),
		seed(0, MaxMessage, masked(0x8, []byte{0}, 0, true)),
		seed(0, MaxMessage, []byte{0x82, 0xff, 0, 0, 0, 0, 0, 1, 0, 0}),
		seed(1, MaxMessage, []byte{0x82, 126, 0x9c, 0x40}),
		seed(1, 5, unmasked(0x2, make([]byte, 10))),
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 3 {
			return
		}
		bufLen := int(binary.BigEndian.Uint16(data[1:3]))
		if bufLen > MaxMessage {
			bufLen = MaxMessage
		}
		var c *Conn
		if data[0]&1 == 0 {
			c, _ = openedServer(data[3:])
		} else {
			c, _ = openedClient(data[3:])
		}
		buf := make([]byte, bufLen)
		frame, err := c.NextFrame(buf)
		if err != nil {
			return
		}
		if frame.N < 0 || frame.N > len(buf) {
			t.Fatalf("N = %d with a %d-byte buffer", frame.N, len(buf))
		}
		switch frame.Kind {
		case FrameBinary, FrameText, FrameContinuation:
			if frame.N > MaxMessage {
				t.Fatalf("data frame of %d bytes exceeds MaxMessage", frame.N)
			}
		case FramePing, FramePong, FrameClose:
			if frame.N > 125 {
				t.Fatalf("control frame of %d bytes exceeds 125", frame.N)
			}
			if !frame.Fin {
				t.Fatalf("control frame reported without its FIN bit")
			}
			if frame.Kind == FrameClose && frame.N == 1 {
				t.Fatalf("one-byte close body reported as a frame")
			}
		default:
			t.Fatalf("unknown frame kind %d", frame.Kind)
		}
	})
}
