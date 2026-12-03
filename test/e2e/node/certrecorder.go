package node

import (
	"crypto/tls"
	"fmt"
	"net"
	"sync"

	"github.com/wangzw/peers/internal/pairing"
)

// certRecorderReadBuffer is the read size used to drain a client after the
// handshake; only the byte count matters.
const certRecorderReadBuffer = 4096

// CertRecorder is a TLS 1.3 listener that records what a client presents and
// sends, standing in for a host an advertised address has been steered to. It
// presents a fresh self-signed certificate, requests a client certificate
// without requiring one, and writes nothing to the client after the handshake.
type CertRecorder struct {
	listener    net.Listener
	fingerprint string

	mu                  sync.Mutex
	handshakes          int
	clientCertificates  int
	bytesAfterHandshake int64
	conns               map[net.Conn]struct{}

	closeOnce sync.Once
}

// CertRecorderStats is one reading of a CertRecorder's counters.
type CertRecorderStats struct {
	// Handshakes is the number of accepted connections whose TLS handshake
	// was begun.
	Handshakes int
	// ClientCertificates is the number of handshakes in which the client
	// presented at least one certificate.
	ClientCertificates int
	// BytesAfterHandshake is the number of bytes read from clients after a
	// completed handshake.
	BytesAfterHandshake int64
	// Fingerprint is the recorder's own certificate fingerprint, in the form
	// a Broker derives a presented identity.
	Fingerprint string
}

// StartCertRecorder serves TLS on listen and returns the running recorder. It
// returns an error when the certificate cannot be generated or listen cannot
// be bound. Close must be called to release the listener and its connections.
func StartCertRecorder(listen string) (*CertRecorder, error) {
	cert, err := NewSelfSignedCert()
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("node: cert recorder: listen on %s: %w", listen, err)
	}
	r := &CertRecorder{
		listener:    listener,
		fingerprint: pairing.FingerprintOf(cert.Leaf.RawSubjectPublicKeyInfo).String(),
		conns:       make(map[net.Conn]struct{}),
	}
	config := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequestClientCert,
	}
	go r.serve(config)
	return r, nil
}

// Stats returns a consistent reading of the counters and the fingerprint.
func (r *CertRecorder) Stats() CertRecorderStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return CertRecorderStats{
		Handshakes:          r.handshakes,
		ClientCertificates:  r.clientCertificates,
		BytesAfterHandshake: r.bytesAfterHandshake,
		Fingerprint:         r.fingerprint,
	}
}

// Close stops the listener and every connection it is holding. It is
// idempotent.
func (r *CertRecorder) Close() error {
	r.closeOnce.Do(func() {
		_ = r.listener.Close()
		r.mu.Lock()
		conns := make([]net.Conn, 0, len(r.conns))
		for conn := range r.conns {
			conns = append(conns, conn)
		}
		r.conns = nil
		r.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	return nil
}

func (r *CertRecorder) serve(config *tls.Config) {
	for {
		conn, err := r.listener.Accept()
		if err != nil {
			return
		}
		r.mu.Lock()
		if r.conns == nil {
			r.mu.Unlock()
			_ = conn.Close()
			return
		}
		r.conns[conn] = struct{}{}
		r.mu.Unlock()
		go r.handle(config, conn)
	}
}

// handle runs one client's handshake and counts what it presents. The
// handshake is counted before it starts, so a client that aborts verification
// is counted as one handshake; the certificate, when presented, is read from
// the state the handshake left behind.
func (r *CertRecorder) handle(config *tls.Config, raw net.Conn) {
	defer func() {
		r.mu.Lock()
		delete(r.conns, raw)
		r.mu.Unlock()
		_ = raw.Close()
	}()

	r.mu.Lock()
	r.handshakes++
	r.mu.Unlock()

	conn := tls.Server(raw, config)
	handshakeErr := conn.Handshake()
	if len(conn.ConnectionState().PeerCertificates) > 0 {
		r.mu.Lock()
		r.clientCertificates++
		r.mu.Unlock()
	}
	if handshakeErr != nil {
		return
	}

	buffer := make([]byte, certRecorderReadBuffer)
	for {
		n, err := conn.Read(buffer)
		if n > 0 {
			r.mu.Lock()
			r.bytesAfterHandshake += int64(n)
			r.mu.Unlock()
		}
		if err != nil {
			return
		}
	}
}
