package relayws

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"
)

// MaxMessage is the largest payload, in bytes, a binary frame may carry.
const MaxMessage = 32 << 10

// FrameKind identifies a WebSocket frame kind.
type FrameKind int

const (
	// FrameBinary is a binary data frame.
	FrameBinary FrameKind = iota
	// FrameText is a text data frame.
	FrameText
	// FrameContinuation is a continuation data frame.
	FrameContinuation
	// FramePing is a Ping control frame.
	FramePing
	// FramePong is a Pong control frame.
	FramePong
	// FrameClose is a close control frame.
	FrameClose
)

// Frame describes one frame read by NextFrame.
type Frame struct {
	// Kind is the frame kind.
	Kind FrameKind
	// N is the payload length; the payload is buf[:N] of NextFrame's argument.
	N int
	// Fin reports the frame's FIN bit.
	Fin bool
	// Code is a close frame's status code, 0 when its body is empty.
	Code uint16
	// Reason is a close frame's reason, empty when its body has none.
	Reason string
}

var (
	// ErrMessageTooBig reports a data frame whose payload exceeds MaxMessage.
	ErrMessageTooBig = errors.New("relayws: message too big")
	// ErrUnmasked reports an unmasked frame from a client.
	ErrUnmasked = errors.New("relayws: unmasked client frame")
	// ErrProtocol reports a framing fault.
	ErrProtocol = errors.New("relayws: protocol error")
	// ErrHandshake reports a failed opening handshake.
	ErrHandshake = errors.New("relayws: handshake failed")
	// ErrState reports a call invalid for the connection's state.
	ErrState = errors.New("relayws: invalid connection state")
)

// errNotImplemented is returned by a declared method before its work item lands.
var errNotImplemented = errors.New("relayws: not implemented")

type connState int

const (
	stateAccepted connState = iota
	stateOpen
	stateCloseSent
	stateRefused
	stateClosed
)

var (
	errReadBroken  = fmt.Errorf("relayws: read stopped after an earlier failure: %w", ErrState)
	errWriteBroken = fmt.Errorf("relayws: write stopped after an earlier failure: %w", ErrState)
)

// Conn is one side of a WebSocket connection.
//
// A server Conn is created by Accept and becomes usable after Complete. A
// client Conn is created by Client and is usable at once. One goroutine calls
// NextFrame at a time. The write methods may be called from several goroutines
// at once, and each frame is written whole. Close, SetReadDeadline and
// SetWriteDeadline may be called from any goroutine at any time.
type Conn struct {
	nc     net.Conn
	br     *bufio.Reader
	bw     *bufio.Writer
	client bool

	mu          sync.Mutex
	writeMu     sync.Mutex
	state       connState
	readBroken  bool
	writeBroken bool

	acceptKey   string
	subprotocol string
	wbuf        []byte
}

// newConn wraps nc in a Conn. A client Conn gets the masking write buffer it
// writes each frame from; a server Conn writes through bw.
func newConn(nc net.Conn, br *bufio.Reader, bw *bufio.Writer, client bool) *Conn {
	state := stateAccepted
	if client {
		state = stateOpen
	}
	c := &Conn{nc: nc, br: br, bw: bw, client: client, state: state}
	if client {
		c.wbuf = make([]byte, MaxMessage+14)
	}
	return c
}

// SetReadDeadline sets the deadline for future and pending reads.
func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.nc.SetReadDeadline(t)
}

// SetWriteDeadline sets the deadline for future and pending writes.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.nc.SetWriteDeadline(t)
}

// Close closes the underlying connection without sending a close frame.
func (c *Conn) Close() error {
	c.mu.Lock()
	if c.state == stateClosed || c.state == stateRefused {
		c.mu.Unlock()
		return nil
	}
	c.state = stateClosed
	c.readBroken = true
	c.writeBroken = true
	c.mu.Unlock()
	return c.nc.Close()
}
