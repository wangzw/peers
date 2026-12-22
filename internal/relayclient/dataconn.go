package relayclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/netdial"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// closeProtocolError is the WebSocket close code for a framing fault (RFC 6455
// 1002), which relayproto does not name because the relay never sends it.
const closeProtocolError = 1002

// closeFrameWait is the bound Close keeps on the relay's close frame.
const closeFrameWait = time.Second

// dialDataConn opens one data connection to the relay entry: a connection
// dialed through netdial with the relay-data purpose, directly or through the
// route's proxy, TLS checked as relayTLSConfig does, and one WebSocket upgrade
// carrying the bearer token. It returns the connection as a net.Conn whose
// bytes are binary messages.
//
// dialerTag is empty for a dialed connection and the dial event's dialer tag for
// an accepted one; it becomes the tag of the returned connection's remote
// address. onRelayClose is called with the code of a close frame the relay
// sends, from the reading goroutine, and must not block; a nil hook is ignored.
func dialDataConn(ctx context.Context, entry config.RelayEntry, route proxyRoute, token, dialerTag string, roots *x509.CertPool, source EntrySource, persistDir, version string, dialTimeout time.Duration, onRelayClose func(code int)) (net.Conn, error) {
	if dialTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, dialTimeout)
		defer cancel()
	}
	raw, err := dialRelay(ctx, route, entry.Address, dialTimeout, roots, version, func(ctx context.Context, hop string) (net.Conn, error) {
		return netdial.DialContext(netdial.WithPurpose(ctx, netdial.PurposeRelayData), "tcp", hop)
	})
	if err != nil {
		return nil, transportError(entry, err)
	}
	tlsConn := tls.Client(raw, relayTLSConfig(entry, roots, source, persistDir))
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, transportError(entry, err)
	}
	target := &url.URL{Scheme: "wss", Host: entry.Address, Path: relayproto.PathConnect}
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	ws, resp, err := relayws.Client(ctx, tlsConn, relayws.ClientRequest{
		URL:                    target,
		Subprotocol:            relayproto.Subprotocol,
		Header:                 header,
		MaxResponseHeaderBytes: relayHeadersLimit,
	})
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, relayBodyLimit+1))
			_ = resp.Body.Close()
			_ = tlsConn.Close()
			if readErr != nil {
				return nil, transportError(entry, readErr)
			}
			return nil, failureFromAnswer(entry, resp.StatusCode, body, nil)
		}
		_ = tlsConn.Close()
		if resp != nil || errors.Is(err, relayws.ErrHandshake) {
			return nil, protocolError(entry, "handshake")
		}
		return nil, transportError(entry, err)
	}
	return &dataConn{
		ws:           ws,
		tcp:          tlsConn,
		addr:         Addr{Relay: entry.Address, DialerTag: dialerTag},
		onRelayClose: onRelayClose,
		readBuf:      make([]byte, relayws.MaxMessage),
	}, nil
}

// dataConn is a data connection handed out as a net.Conn. Its bytes are the
// payload of the WebSocket binary messages, and it reads and writes them across
// message boundaries.
type dataConn struct {
	ws           *relayws.Conn
	tcp          net.Conn
	addr         Addr
	onRelayClose func(code int)
	// readBuf is allocated once per data connection and holds one whole frame
	// of up to relayws.MaxMessage bytes, so a frame of that size is never
	// reported as io.ErrShortBuffer.
	readBuf []byte

	readMu  sync.Mutex
	pending []byte

	writeMu sync.Mutex

	closeOnce sync.Once
	closeErr  error
}

// Read returns payload bytes of binary messages in order, across message
// boundaries. It answers a Ping with a Pong and ignores a Pong. A text message,
// an oversize message, a masked frame, a reserved bit or a fragmentation
// closes the connection with 1003, 1009 or 1002 and returns an error. A close
// frame from the relay closes the connection and returns a *CloseError.
func (c *dataConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for {
		if len(c.pending) > 0 {
			n := copy(p, c.pending)
			c.pending = c.pending[n:]
			return n, nil
		}
		frame, err := c.ws.NextFrame(c.readBuf)
		if err != nil {
			return 0, c.readFailure(err)
		}
		switch frame.Kind {
		case relayws.FrameBinary:
			if !frame.Fin {
				c.shutdown(closeProtocolError, "")
				return 0, errors.New("relayclient: the relay sent a fragmented message")
			}
			if frame.N == 0 {
				continue
			}
			c.pending = c.readBuf[:frame.N]
		case relayws.FramePing:
			_ = c.ws.WritePong(c.readBuf[:frame.N])
		case relayws.FramePong:
			continue
		case relayws.FrameText:
			c.shutdown(uint16(relayproto.CloseTextMessage), relayproto.CloseTextMessage.Reason())
			return 0, errors.New("relayclient: the relay sent a text message")
		case relayws.FrameClose:
			return 0, c.relayClosed(frame)
		default:
			c.shutdown(closeProtocolError, "")
			return 0, errors.New("relayclient: the relay sent a continuation frame")
		}
	}
}

// Write sends p as binary messages of at most relayws.MaxMessage bytes, one
// frame each, masked. It never sends an empty message.
func (c *dataConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	written := 0
	for len(p) > 0 {
		n := len(p)
		if n > relayws.MaxMessage {
			n = relayws.MaxMessage
		}
		if err := c.ws.WriteBinary(p[:n]); err != nil {
			return written, err
		}
		written += n
		p = p[n:]
	}
	return written, nil
}

// Close sends a close frame with 1000, waits at most one second for the relay's
// close frame or the end of the connection, and closes TCP. The frame and the
// drain run apart from the caller; closing TCP releases a blocked Write.
func (c *dataConn) Close() error {
	c.closeOnce.Do(func() {
		_ = c.tcp.SetReadDeadline(time.Now().Add(closeFrameWait))
		c.closeErr = c.closeAfterFrame(func() {
			_ = c.ws.WriteClose(uint16(relayproto.CloseNormal), "")
			c.readMu.Lock()
			for {
				frame, err := c.ws.NextFrame(c.readBuf)
				if err != nil || frame.Kind == relayws.FrameClose {
					break
				}
			}
			c.readMu.Unlock()
		})
	})
	return c.closeErr
}

// closeAfterFrame runs send on its own goroutine, waits at most closeFrameWait
// for it, and closes TCP either way. Closing TCP, not a deadline, is what
// releases a Write blocked in tls.Conn.Write behind relayws' write lock.
func (c *dataConn) closeAfterFrame(send func()) error {
	_ = c.tcp.SetWriteDeadline(time.Now().Add(closeFrameWait))
	done := make(chan struct{})
	go func() {
		defer close(done)
		send()
	}()
	timer := time.NewTimer(closeFrameWait)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
	return c.closeTransport()
}

// closeTransport ends the connection beneath TLS. tls.Conn.Close sends
// close_notify under a five-second write deadline when no write is in flight,
// so a full send buffer would hold Close far past closeFrameWait.
func (c *dataConn) closeTransport() error {
	if tlsConn, ok := c.tcp.(*tls.Conn); ok {
		return tlsConn.NetConn().Close()
	}
	return c.tcp.Close()
}

// LocalAddr returns the TCP local address.
func (c *dataConn) LocalAddr() net.Addr { return c.tcp.LocalAddr() }

// RemoteAddr returns relay://<host:port>, with #<tag> for an accepted
// connection.
func (c *dataConn) RemoteAddr() net.Addr { return c.addr }

// SetDeadline sets the deadline of the TCP connection.
func (c *dataConn) SetDeadline(t time.Time) error { return c.tcp.SetDeadline(t) }

// SetReadDeadline sets the read deadline of the TCP connection.
func (c *dataConn) SetReadDeadline(t time.Time) error { return c.tcp.SetReadDeadline(t) }

// SetWriteDeadline sets the write deadline of the TCP connection.
func (c *dataConn) SetWriteDeadline(t time.Time) error { return c.tcp.SetWriteDeadline(t) }

// readFailure closes the connection for a framing fault NextFrame reported.
func (c *dataConn) readFailure(err error) error {
	switch {
	case errors.Is(err, relayws.ErrMessageTooBig):
		c.shutdown(uint16(relayproto.CloseMessageTooBig), relayproto.CloseMessageTooBig.Reason())
	case errors.Is(err, relayws.ErrUnmasked), errors.Is(err, relayws.ErrProtocol):
		c.shutdown(closeProtocolError, "")
	}
	return err
}

// shutdown sends a close frame and closes the TCP connection within the bound
// Close keeps, so a blocked Write cannot hold it.
func (c *dataConn) shutdown(code uint16, reason string) {
	_ = c.closeAfterFrame(func() { _ = c.ws.WriteClose(code, reason) })
}

// relayClosed answers a close frame the relay sent, closes the TCP connection
// and returns the *CloseError Read reports. The reason is kept only when it is
// the one the protocol defines for the code.
func (c *dataConn) relayClosed(frame relayws.Frame) error {
	code := frame.Code
	reason := ""
	if want := relayproto.CloseCode(code).Reason(); want != "" && frame.Reason == want {
		reason = want
	}
	if c.onRelayClose != nil {
		c.onRelayClose(int(code))
	}
	answer := code
	if answer == 0 {
		answer = uint16(relayproto.CloseNormal)
	}
	_ = c.closeAfterFrame(func() { _ = c.ws.WriteClose(answer, "") })
	return &CloseError{Code: int(code), Reason: reason}
}
