package relayserver

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"syscall"
)

// relayV1ALPN is the ALPN protocol of relay protocol version 1, used only to
// count a client that offers it.
const relayV1ALPN = "peers-relay/1"

var (
	// errRelayV1ALPN reports a ClientHello that offers relay protocol version 1
	// and no http/1.1.
	errRelayV1ALPN = errors.New("relayserver: the client offers relay protocol version 1")
	// errNoHTTP1ALPN reports a ClientHello that offers no protocol the relay
	// serves.
	errNoHTTP1ALPN = errors.New("relayserver: the client offers no http/1.1 ALPN")
)

// serverTLS returns the TLS configuration a self-signed listener uses.
func (s *Server) serverTLS() *tls.Config {
	s.tlsOnce.Do(func() {
		base := s.config().TLS.Clone()
		base.MinVersion = tls.VersionTLS13
		base.MaxVersion = tls.VersionTLS13
		base.NextProtos = []string{"http/1.1"}
		base.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			switch {
			case containsString(hello.SupportedProtos, "http/1.1"):
				return nil, nil
			case containsString(hello.SupportedProtos, relayV1ALPN):
				return nil, errRelayV1ALPN
			default:
				return nil, errNoHTTP1ALPN
			}
		}
		s.tlsConfig = base
	})
	return s.tlsConfig
}

// containsString reports whether list holds value.
func containsString(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// admissionListener admits and, in self-signed mode, secures each accepted
// connection before HTTP serves it.
type admissionListener struct {
	net.Listener
	server *Server
}

// Accept admits one connection and returns it wrapped for HTTP.
func (l *admissionListener) Accept() (net.Conn, error) {
	for {
		raw, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		s := l.server
		tracked, ok := s.admission.accept(raw)
		if !ok {
			continue
		}
		if s.config().Mode == ModeSelfSigned {
			s.admission.advance(tracked, levelTLS)
			return &admissionConn{Conn: tls.Server(raw, s.serverTLS()), tracked: tracked, server: s, tls: true}, nil
		}
		return &admissionConn{Conn: raw, tracked: tracked, server: s}, nil
	}
}

// admissionConn advances admission's progress levels and classifies why the
// connection closed before a request reached the handler.
type admissionConn struct {
	net.Conn
	tracked *tracked
	server  *Server
	tls     bool

	firstRead  bool
	sawBytes   bool
	notHTTP    bool
	handshaked bool
}

// Read reads and records the connection's progress.
func (c *admissionConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.tls && !c.handshaked {
		c.firstRead = true
		if err != nil {
			c.server.admission.closed(c.tracked, classifyTLSError(err))
			return n, err
		}
		c.handshaked = true
		c.server.admission.advance(c.tracked, levelReading)
	}
	if n > 0 && !c.sawBytes {
		c.sawBytes = true
		if !c.tls {
			c.server.admission.advance(c.tracked, levelReading)
		}
		if !looksLikeHTTP(b[:n]) {
			c.notHTTP = true
			c.server.admission.closed(c.tracked, reasonNotHTTP)
		}
	}
	if err != nil && !c.sawBytes && !c.tls {
		c.server.admission.closed(c.tracked, reasonPeerClosed)
	}
	return n, err
}

// Close returns the connection's control-connection place and records its
// closure with admission, then closes it. The place is returned first, so a
// test that waits for admission's connection count to fall already sees the
// place free.
func (c *admissionConn) Close() error {
	c.server.ledger.mu.Lock()
	c.server.ledger.connClosed(c.tracked.id)
	c.server.ledger.mu.Unlock()
	c.server.admission.closed(c.tracked, c.closedReason())
	return c.Conn.Close()
}

// closedReason returns why a connection that never reached a recorded close
// closed.
func (c *admissionConn) closedReason() closeReason {
	if c.notHTTP {
		return reasonNotHTTP
	}
	if c.sawBytes {
		return reasonBadRequest
	}
	return reasonPeerClosed
}

// looksLikeHTTP reports whether b begins with an HTTP method and a space.
func looksLikeHTTP(b []byte) bool {
	for i := 0; i < len(b); i++ {
		if b[i] == ' ' {
			if i == 0 || i > 16 {
				return false
			}
			for _, c := range b[:i] {
				if c < 'A' || c > 'Z' {
					return false
				}
			}
			return true
		}
	}
	// Not enough bytes yet; treat the start of a method as HTTP so the next
	// read classifies.
	return len(b) > 0 && b[0] >= 'A' && b[0] <= 'Z'
}

// classifyTLSError maps a TLS handshake failure to admission's reason.
func classifyTLSError(err error) closeReason {
	if errors.Is(err, errRelayV1ALPN) {
		return reasonTLSRelayV1
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return reasonDeadline
	}
	var alert tls.AlertError
	if errors.As(err, &alert) {
		return reasonTLSAlert
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "remote error" {
		return reasonTLSAlert
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return reasonDeadline
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, net.ErrClosed) {
		return reasonPeerClosed
	}
	return reasonTLSFailed
}

// serverConnState classifies a connection's close for admission.
func (s *Server) serverConnState(c net.Conn, state http.ConnState) {
	ac, ok := c.(*admissionConn)
	if !ok || state != http.StateClosed {
		return
	}
	s.admission.closed(ac.tracked, ac.closedReason())
}
