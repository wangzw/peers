package relayws

import (
	"encoding/binary"
	"testing"
)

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
