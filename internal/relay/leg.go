package relay

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

// countingConn counts the bytes read from and written to the TCP connection,
// including the TLS records that carry them.
type countingConn struct {
	net.Conn
	read    atomic.Int64
	written atomic.Int64
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read.Add(int64(n))
	return n, err
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.written.Add(int64(n))
	return n, err
}

// leg is one accepted connection: its TCP and TLS connections, the source it
// was counted against, and the relay user and key it authenticated with.
type leg struct {
	srv        *server
	conn       net.Conn
	tls        *tls.Conn
	counted    *countingConn
	remote     string
	source     string
	beyond     bool
	acceptedAt time.Time

	// writeMu serializes writes to the TLS connection: Pong, JoinOffer and
	// Superseded come from different goroutines.
	writeMu sync.Mutex

	authenticated bool
	key           keyedKey
	kind          connKind

	// sourceReleased is set once the leg stopped counting against its source,
	// at a valid key. Guarded by srv.keys.mu.
	sourceReleased bool

	baseRead  int64
	baseWrite int64
	closeOnce sync.Once
}

// serve runs the leg from the TLS handshake to the request's handler.
func (l *leg) serve() {
	cfg := l.srv.cfg.Load()
	_ = l.conn.SetDeadline(l.acceptedAt.Add(cfg.handshakeTimeout))

	l.counted = &countingConn{Conn: l.conn}
	l.tls = tls.Server(l.counted, l.srv.tlsConfig())
	if err := l.tls.HandshakeContext(l.srv.ctx); err != nil {
		l.closeWith(l.unblockedReason())
		return
	}
	l.baseRead = l.counted.read.Load()
	l.baseWrite = l.counted.written.Load()

	var hello relaypb.ClientHello
	if err := relaypb.ReadFrame(l.tls, &hello); err != nil {
		if requestMalformed(err) {
			l.refuse(relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)
			return
		}
		l.closeWith(l.unblockedReason())
		return
	}
	if l.beyond {
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
		return
	}
	l.handleHello(&hello)
}

// handleHello checks the protocol version, authenticates the key and passes
// the leg to the request's handler.
func (l *leg) handleHello(hello *relaypb.ClientHello) {
	if hello.GetProtocolVersion() != relaypb.ProtocolVersion {
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_PROTOCOL_VERSION)
		return
	}
	kk, ok := l.srv.authenticate(l, hello.GetApiKey())
	if !ok {
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)
		return
	}
	l.authenticated = true
	l.key = kk

	switch {
	case hello.GetRegister() != nil:
		l.srv.handleRegister(l, hello)
	case hello.GetDial() != nil:
		l.srv.handleDial(l, hello)
	case hello.GetAccept() != nil:
		l.srv.handleAccept(l, hello)
	default:
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)
	}
}

// refuse sends one Refused frame and closes the leg.
func (l *leg) refuse(reason relaypb.RefuseReason) {
	if l.authenticated {
		l.kind = connKindRefused
	}
	msg := &relaypb.ServerMessage{
		Message: &relaypb.ServerMessage_Refused{
			Refused: &relaypb.Refused{Reason: reason},
		},
	}
	_ = l.writeMessage(msg)
	l.closeWith(refusedCloseReason(reason))
}

// writeMessage writes one ServerMessage frame under the leg's writer lock.
func (l *leg) writeMessage(msg *relaypb.ServerMessage) error {
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	return relaypb.WriteFrame(l.tls, msg)
}

// closeWith closes the leg and releases its counts once, then writes its
// connection log line when it authenticated. The caller closes outside the
// state mutex.
func (l *leg) closeWith(reason string) {
	l.closeOnce.Do(func() {
		_ = l.conn.Close()
		s := l.srv
		s.keys.mu.Lock()
		delete(s.legs, l)
		s.limits.release(l.beyond)
		if !l.sourceReleased {
			s.limits.releaseSource(l.source)
			l.sourceReleased = true
		}
		s.keys.mu.Unlock()

		if !l.authenticated {
			s.conns.unauthenticated(l.source)
			return
		}
		s.keys.forget(l)
		s.conns.closed(connClosed{
			kind:        l.kind,
			user:        l.key.owner.User,
			keyID:       l.key.owner.KeyID,
			source:      l.remote,
			bytesUp:     l.bytesUp(),
			bytesDown:   l.bytesDown(),
			duration:    s.clock().Sub(l.acceptedAt),
			closeReason: reason,
		})
	})
}

// unblockedReason names why a leg closed when the closing was not a refusal:
// the relay stopping, or the peer closing the connection.
func (l *leg) unblockedReason() string {
	if l.srv.ctx.Err() != nil {
		return closeRelayStopping
	}
	return closePeerClosed
}

// bytesUp returns the bytes read from the leg after its TLS handshake.
func (l *leg) bytesUp() int64 {
	return l.counted.read.Load() - l.baseRead
}

// bytesDown returns the bytes written to the leg after its TLS handshake.
func (l *leg) bytesDown() int64 {
	return l.counted.written.Load() - l.baseWrite
}

// requestMalformed reports whether a ClientHello read failed because its bytes
// do not decode, as opposed to an oversized frame, a closed connection or a
// deadline. A malformed ClientHello is answered BAD_REQUEST.
func requestMalformed(err error) bool {
	if errors.Is(err, relaypb.ErrFrameTooLarge) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return false
	}
	return true
}
