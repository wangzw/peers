package relay

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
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
	// Superseded come from different goroutines. It is created on first use.
	writeOnce sync.Once
	writeMu   chan struct{}

	authenticated bool
	key           keyedKey
	kind          connKind

	// hello is the ClientHello capture of the TLS handshake. tlsReason is the
	// classified reason the TLS handshake failed, empty when it succeeded or the
	// relay stopped it.
	hello     *clientHelloSeen
	tlsReason string

	// relayed is the relayed connection this leg is half of, nil until a join
	// completes.
	relayed *relayedConn
	// silent suppresses the leg's own connection log line, for a leg of a
	// relayed connection, which logs as one connection.
	silent atomic.Bool

	// Fields below are guarded by srv.keys.mu.
	//
	// registration is the registration this leg installed, nil for any other
	// kind. rendezvousID is the registered or dialed id the log line names.
	// closeReason, when set, overrides the reason given to closeWith, so that a
	// superseded leg records superseded even if its peer closed first. join is
	// the pending join this dial leg is waiting on. sourceReleased is set once
	// the leg stopped counting against its source, at a valid key. closed is
	// set when the leg starts closing.
	registration   *registration
	rendezvousID   string
	closeReason    string
	join           *pendingJoin
	sourceReleased bool
	closed         bool

	baseRead  int64
	baseWrite int64
	closeOnce sync.Once
}

// writer returns the leg's writer semaphore, creating it on first use.
func (l *leg) writer() chan struct{} {
	l.writeOnce.Do(func() { l.writeMu = make(chan struct{}, 1) })
	return l.writeMu
}

// lockWriter holds the leg's writer, waiting no later than deadline when one is
// given. A zero deadline waits without a bound.
func (l *leg) lockWriter(deadline time.Time) bool {
	ch := l.writer()
	if deadline.IsZero() {
		ch <- struct{}{}
		return true
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return false
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case ch <- struct{}{}:
		return true
	case <-timer.C:
		return false
	}
}

// tryLockWriter holds the leg's writer only when it is free.
func (l *leg) tryLockWriter() bool {
	select {
	case l.writer() <- struct{}{}:
		return true
	default:
		return false
	}
}

// unlockWriter releases the leg's writer.
func (l *leg) unlockWriter() { <-l.writer() }

// writeFrameLocked writes one frame under the caller's writer and deadline.
func (l *leg) writeFrameLocked(msg *relaypb.ServerMessage, deadline time.Time) error {
	_ = l.tls.SetWriteDeadline(deadline)
	return relaypb.WriteFrame(l.tls, msg)
}

// writeMessage writes one ServerMessage frame under the leg's writer lock and
// the connection's idle deadline, so a peer that stops reading cannot hold the
// caller past the idle time.
func (l *leg) writeMessage(msg *relaypb.ServerMessage) error {
	l.lockWriter(time.Time{})
	defer l.unlockWriter()
	return l.writeFrameLocked(msg, time.Now().Add(l.srv.cfg.Load().idleTimeout))
}

// serve runs the leg from the TLS handshake to the request's handler.
func (l *leg) serve() {
	cfg := l.srv.cfg.Load()
	_ = l.conn.SetDeadline(l.acceptedAt.Add(cfg.handshakeTimeout))

	l.counted = &countingConn{Conn: l.conn}
	l.hello = &clientHelloSeen{}
	l.tls = tls.Server(l.counted, l.srv.tlsConfig(l.hello))
	if err := l.tls.HandshakeContext(l.srv.ctx); err != nil {
		l.tlsReason = l.handshakeFailureReason(err)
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
		if accept := hello.GetAccept(); accept != nil {
			l.srv.dropJoinByID(accept.GetJoinId())
		}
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
	if _, ok := l.srv.authenticate(l, hello.GetApiKey()); !ok {
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)
		return
	}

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
	l.refuseWith(reason, 0, refusedCloseReason(reason))
}

// refuseRetry sends one Refused frame carrying retry_after_ms and closes the
// leg, for a refusal by the attempt rate.
func (l *leg) refuseRetry(reason relaypb.RefuseReason, retryAfter time.Duration) {
	l.refuseWith(reason, uint32(retryAfter/time.Millisecond), refusedCloseReason(reason))
}

// refuseWith sends one Refused frame and closes the leg with closeReason, which
// need not be the refusal-derived reason, for example when a dial leg's join
// did not complete before its handshake deadline.
func (l *leg) refuseWith(reason relaypb.RefuseReason, retryAfterMs uint32, closeReason string) {
	if l.authenticated {
		l.markRefused()
	}
	msg := &relaypb.ServerMessage{
		Message: &relaypb.ServerMessage_Refused{
			Refused: &relaypb.Refused{Reason: reason, RetryAfterMs: retryAfterMs},
		},
	}
	_ = l.writeMessage(msg)
	l.closeWith(closeReason)
}

// markRefused records that the leg's log line reports a refusal.
func (l *leg) markRefused() {
	l.srv.keys.mu.Lock()
	l.kind = connKindRefused
	l.srv.keys.mu.Unlock()
}

// closeWith closes the leg and releases its counts once, then writes its
// connection log line when it authenticated and is not silent. The caller
// closes outside the state mutex.
func (l *leg) closeWith(reason string) {
	l.closeOnce.Do(func() {
		s := l.srv
		s.keys.mu.Lock()
		l.closed = true
		if l.closeReason != "" {
			reason = l.closeReason
		}
		delete(s.legs, l)
		if l.registration != nil && s.registrations[l.registration.rendezvousID] == l.registration {
			delete(s.registrations, l.registration.rendezvousID)
			if u := s.limits.users[l.registration.user]; u != nil && u.registrations > 0 {
				u.registrations--
			}
		}
		if l.join != nil && s.joins[string(l.join.joinID)] == l.join {
			delete(s.joins, string(l.join.joinID))
			s.limits.user(l.join.dialLeg.key.owner.User).relayedConnections--
			if l.join.target.user != l.join.dialLeg.key.owner.User {
				s.limits.user(l.join.target.user).relayedConnections--
			}
			close(l.join.done)
			l.join = nil
		}
		s.limits.release(l.beyond)
		if !l.sourceReleased {
			s.limits.releaseSource(l.source)
			l.sourceReleased = true
		}
		relayed := l.relayed
		authenticated := l.authenticated
		silent := l.silent.Load()
		kind := l.kind
		if kind == "" {
			// A leg with no kind is one the relay refused or a sweep closed.
			kind = connKindRefused
		}
		key := l.key
		rendezvousID := l.rendezvousID
		s.keys.mu.Unlock()

		_ = l.conn.Close()
		if relayed != nil {
			relayed.closeConns()
		}

		if !authenticated {
			s.conns.unauthenticated(l.source, l.tlsReason)
			return
		}
		s.keys.forget(l)
		if silent {
			return
		}
		s.conns.closed(connClosed{
			kind:         kind,
			user:         key.owner.User,
			keyID:        key.owner.KeyID,
			rendezvousID: rendezvousID,
			source:       l.remote,
			bytesUp:      l.bytesUp(),
			bytesDown:    l.bytesDown(),
			duration:     s.clock().Sub(l.acceptedAt),
			closeReason:  reason,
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

// Reasons a TLS handshake failed, written as fields of the unauthenticated
// connections log line.
const (
	tlsNoALPN             = "tls_no_alpn"
	tlsUnsupportedVersion = "tls_unsupported_version"
	tlsNotTLS             = "tls_not_tls"
	tlsAlert              = "tls_alert"
	tlsTimeout            = "tls_timeout"
	tlsPeerClosed         = "tls_peer_closed"
	tlsOther              = "tls_other"
)

// tlsReasons lists the TLS handshake failure fields in the order their log line
// writes them.
var tlsReasons = []string{
	tlsNoALPN, tlsUnsupportedVersion, tlsNotTLS, tlsAlert,
	tlsTimeout, tlsPeerClosed, tlsOther,
}

// handshakeFailureReason returns why a TLS handshake failed, or the empty
// string when the relay stopped it. The cases run in this order: the ALPN case
// precedes the version case because a ClientHello that offers neither fails on
// ALPN.
func (l *leg) handshakeFailureReason(err error) string {
	if l.srv.ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed)) {
		return ""
	}
	if errors.Is(err, errNoALPN) {
		return tlsNoALPN
	}
	seen := l.hello != nil && l.hello.seen
	if seen && !l.hello.tls13 {
		return tlsUnsupportedVersion
	}
	var recordHeader tls.RecordHeaderError
	if errors.As(err, &recordHeader) && !seen {
		return tlsNotTLS
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "remote error" {
		return tlsAlert
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return tlsTimeout
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return tlsPeerClosed
	}
	return tlsOther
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
