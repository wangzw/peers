package relayws

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
)

// NextFrame reads one frame, payload included, into buf and returns it.
//
// It reports every frame kind. A frame whose payload does not fit buf returns
// an error wrapping io.ErrShortBuffer. After a read failure every later call
// returns an error wrapping ErrState.
func (c *Conn) NextFrame(buf []byte) (Frame, error) {
	c.mu.Lock()
	if c.readBroken {
		c.mu.Unlock()
		return Frame{}, errReadBroken
	}
	switch c.state {
	case stateAccepted, stateRefused, stateClosed:
		c.mu.Unlock()
		return Frame{}, ErrState
	}
	c.mu.Unlock()

	frame, consumed, err := c.readFrame(buf)
	if err != nil {
		if !consumed && isTimeout(err) {
			return Frame{}, err
		}
		c.mu.Lock()
		c.readBroken = true
		c.mu.Unlock()
		return Frame{}, err
	}
	return frame, nil
}

func (c *Conn) readFrame(buf []byte) (Frame, bool, error) {
	b0, err := c.br.ReadByte()
	if err != nil {
		return Frame{}, false, err
	}
	b1, err := c.br.ReadByte()
	if err != nil {
		return Frame{}, true, err
	}
	if b0&0x70 != 0 {
		return Frame{}, true, ErrProtocol
	}
	kind, control, ok := frameKind(b0 & 0x0f)
	if !ok {
		return Frame{}, true, ErrProtocol
	}
	fin := b0&0x80 != 0
	masked := b1&0x80 != 0
	if c.client {
		if masked {
			return Frame{}, true, ErrProtocol
		}
	} else if !masked {
		return Frame{}, true, ErrUnmasked
	}

	length := int(b1 & 0x7f)
	if control {
		if length > 125 || !fin {
			return Frame{}, true, ErrProtocol
		}
	} else {
		switch length {
		case 126:
			if _, err := io.ReadFull(c.br, c.ext[:2]); err != nil {
				return Frame{}, true, err
			}
			length = int(binary.BigEndian.Uint16(c.ext[:2]))
			if length < 126 {
				return Frame{}, true, ErrProtocol
			}
		case 127:
			if _, err := io.ReadFull(c.br, c.ext[:]); err != nil {
				return Frame{}, true, err
			}
			if c.ext[0]&0x80 != 0 {
				return Frame{}, true, ErrProtocol
			}
			size := binary.BigEndian.Uint64(c.ext[:])
			if size < 65536 {
				return Frame{}, true, ErrProtocol
			}
			if size > uint64(MaxMessage) {
				return Frame{}, true, ErrMessageTooBig
			}
			length = int(size)
		}
		if length > MaxMessage {
			return Frame{}, true, ErrMessageTooBig
		}
	}
	if kind == FrameClose && length == 1 {
		return Frame{}, true, ErrProtocol
	}
	if length > len(buf) {
		return Frame{}, true, fmt.Errorf("relayws: frame does not fit the %d-byte buffer: %w", len(buf), io.ErrShortBuffer)
	}

	if masked {
		if _, err := io.ReadFull(c.br, c.readKey[:]); err != nil {
			return Frame{}, true, err
		}
	}
	if length > 0 {
		if _, err := io.ReadFull(c.br, buf[:length]); err != nil {
			return Frame{}, true, err
		}
	}
	if masked {
		for i := 0; i < length; i++ {
			buf[i] ^= c.readKey[i&3]
		}
	}
	frame := Frame{Kind: kind, N: length, Fin: fin}
	if kind == FrameClose && length >= 2 {
		frame.Code = binary.BigEndian.Uint16(buf[:2])
		frame.Reason = string(buf[2:length])
	}
	return frame, true, nil
}

func frameKind(opcode byte) (FrameKind, bool, bool) {
	switch opcode {
	case 0x0:
		return FrameContinuation, false, true
	case 0x1:
		return FrameText, false, true
	case 0x2:
		return FrameBinary, false, true
	case 0x8:
		return FrameClose, true, true
	case 0x9:
		return FramePing, true, true
	case 0xa:
		return FramePong, true, true
	}
	return 0, false, false
}

func isTimeout(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// WriteBinary writes a binary frame with the given payload, which may be empty
// and may not exceed MaxMessage bytes.
func (c *Conn) WriteBinary(payload []byte) error {
	if len(payload) > MaxMessage {
		return ErrMessageTooBig
	}
	return c.writeFrame(0x2, payload)
}

// WritePing writes a Ping frame with the given payload, which may not exceed
// 125 bytes.
func (c *Conn) WritePing(payload []byte) error {
	if len(payload) > 125 {
		return ErrProtocol
	}
	return c.writeFrame(0x9, payload)
}

// WritePong writes a Pong frame with the given payload, which may not exceed
// 125 bytes.
func (c *Conn) WritePong(payload []byte) error {
	if len(payload) > 125 {
		return ErrProtocol
	}
	return c.writeFrame(0xa, payload)
}

// WriteClose writes a close frame with a code and reason and marks the
// connection close-sent. It does not wait for the other side's close and does
// not close the connection.
func (c *Conn) WriteClose(code uint16, reason string) error {
	if code < 1000 || code > 4999 ||
		code == 1004 || code == 1005 || code == 1006 || code == 1015 ||
		len(reason) > 123 {
		return ErrProtocol
	}
	var payload [125]byte
	binary.BigEndian.PutUint16(payload[:2], code)
	copy(payload[2:], reason)
	return c.writeFrame(0x8, payload[:2+len(reason)])
}

func (c *Conn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	c.mu.Lock()
	if c.writeBroken {
		c.mu.Unlock()
		return errWriteBroken
	}
	if c.state == stateAccepted || c.state == stateRefused || c.state == stateClosed || c.state == stateCloseSent {
		c.mu.Unlock()
		return ErrState
	}
	client := c.client
	c.mu.Unlock()

	n, ok := putHeader(c.header[:], opcode, len(payload), client)
	if !ok {
		return ErrProtocol
	}
	if client {
		if err := c.writeMasked(c.header[:n], payload); err != nil {
			c.markWriteBroken()
			return err
		}
	} else {
		if _, err := c.bw.Write(c.header[:n]); err != nil {
			c.markWriteBroken()
			return err
		}
		if err := c.bw.Flush(); err != nil {
			c.markWriteBroken()
			return err
		}
		if len(payload) > 0 {
			if _, err := c.nc.Write(payload); err != nil {
				c.markWriteBroken()
				return err
			}
		}
	}
	if opcode == 0x8 {
		c.mu.Lock()
		if c.state != stateClosed {
			c.state = stateCloseSent
		}
		c.mu.Unlock()
	}
	return nil
}

func putHeader(dst []byte, opcode byte, payloadLen int, masked bool) (int, bool) {
	if payloadLen > MaxMessage {
		return 0, false
	}
	dst[0] = 0x80 | opcode
	b1 := byte(0)
	if masked {
		b1 = 0x80
	}
	switch {
	case payloadLen <= 125:
		dst[1] = b1 | byte(payloadLen)
		return 2, true
	case payloadLen <= 0xffff:
		dst[1] = b1 | 126
		dst[2] = byte(payloadLen >> 8)
		dst[3] = byte(payloadLen)
		return 4, true
	default:
		dst[1] = b1 | 127
		binary.BigEndian.PutUint64(dst[2:10], uint64(payloadLen))
		return 10, true
	}
}

func (c *Conn) writeMasked(header, payload []byte) error {
	if _, err := rand.Read(c.writeKey[:]); err != nil {
		return err
	}
	n := copy(c.wbuf, header)
	n += copy(c.wbuf[n:], c.writeKey[:])
	dst := c.wbuf[n : n+len(payload)]
	for i := range payload {
		dst[i] = payload[i] ^ c.writeKey[i&3]
	}
	_, err := c.nc.Write(c.wbuf[:n+len(payload)])
	return err
}

func (c *Conn) markWriteBroken() {
	c.mu.Lock()
	c.writeBroken = true
	c.mu.Unlock()
}
