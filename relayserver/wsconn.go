package relayserver

import (
	"errors"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// closeFrameGrace bounds how long Close waits for a close frame that a stalled
// write holds back. A peer that stops reading never drains it, so Close sends
// the frame on its own and closes the connection when the grace passes.
const closeFrameGrace = 250 * time.Millisecond

// wsDataConn is the dataConn of one relayed connection over relayws.
type wsDataConn struct {
	conn *relayws.Conn

	mu     sync.Mutex
	closed bool
}

// newWSDataConn wraps a completed relayws connection.
func newWSDataConn(conn *relayws.Conn) *wsDataConn {
	return &wsDataConn{conn: conn}
}

// ReadMessage reads one frame and reports its kind.
func (w *wsDataConn) ReadMessage(buf []byte) (int, error) {
	frame, err := w.conn.NextFrame(buf)
	if err != nil {
		switch {
		case errors.Is(err, relayws.ErrMessageTooBig):
			return 0, errFrameTooBig
		case errors.Is(err, relayws.ErrUnmasked), errors.Is(err, relayws.ErrProtocol):
			return 0, errFrameProtocol
		}
		return 0, err
	}
	switch frame.Kind {
	case relayws.FrameBinary:
		if !frame.Fin {
			return frame.N, errFrameFragmented
		}
		return frame.N, nil
	case relayws.FrameText:
		return 0, errFrameText
	case relayws.FrameContinuation:
		return 0, errFrameFragmented
	case relayws.FramePing:
		return frame.N, errFramePing
	case relayws.FramePong:
		return 0, errFramePong
	case relayws.FrameClose:
		return 0, errFrameClose
	}
	return 0, errFrameProtocol
}

// WriteMessage writes one binary message.
func (w *wsDataConn) WriteMessage(payload []byte) error {
	return w.conn.WriteBinary(payload)
}

// Ping sends a Ping.
func (w *wsDataConn) Ping() error {
	return w.conn.WritePing(nil)
}

// Pong answers a Ping with its payload.
func (w *wsDataConn) Pong(payload []byte) error {
	return w.conn.WritePong(payload)
}

// Close closes the connection with the cause's close code, or without a close
// frame for a side that closed itself or stalled a write. It does not wait
// behind a stuck write: a write that is stalled on a peer that stopped reading
// would otherwise hold the frame back forever, so the frame is sent on its own
// and the connection is closed once the grace passes.
func (w *wsDataConn) Close(cause closeCause) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()

	switch cause {
	case causeSelfClosed, causeWriteTimeout:
		return w.conn.Close()
	}
	code := closeCodeFor(cause)
	sent := make(chan struct{})
	go func() {
		_ = w.conn.WriteClose(uint16(code), code.Reason())
		close(sent)
	}()
	select {
	case <-sent:
	case <-time.After(closeFrameGrace):
	}
	return w.conn.Close()
}

// closeCodeFor maps a close cause to the close code the relay sends.
func closeCodeFor(cause closeCause) relayproto.CloseCode {
	switch cause {
	case causeIdleTimeout:
		return relayproto.CloseIdleTimeout
	case causePingTimeout:
		return relayproto.ClosePingTimeout
	case causeKeyInvalid:
		return relayproto.CloseKeyInvalid
	case causeQuotaExhausted:
		return relayproto.CloseQuotaExhausted
	case causeProtocolError:
		return relayproto.CloseProtocolError
	case causeMessageTooBig:
		return relayproto.CloseMessageTooBig
	case causeTextMessage:
		return relayproto.CloseTextMessage
	case causeRelayStopping:
		return relayproto.CloseRelayStopping
	}
	return relayproto.ClosePeerClosed
}
