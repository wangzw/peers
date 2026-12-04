package relayclient

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/netdial"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"google.golang.org/protobuf/proto"
)

// answerTimeout bounds the wait for the relay's first answer on a leg.
const answerTimeout = 15 * time.Second

// tlsCertParsePrefix begins the error crypto/tls returns when it cannot parse
// a certificate the relay sent. crypto/tls writes the prefix itself, so the
// relay cannot forge it; only the text after it, which quotes the certificate,
// comes from the relay.
const tlsCertParsePrefix = "tls: failed to parse certificate from server: "

// isCertificateParseFailure reports whether err is crypto/tls failing to parse
// a relay certificate. crypto/tls returns a plain error for this case, so its
// text is the only signal; a change to that text would leak the certificate
// again, which the certificate parse test detects.
func isCertificateParseFailure(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), tlsCertParsePrefix)
}

var (
	errRelayClosed   = errors.New("the relay closed the connection")
	errRefused       = errors.New("the relay refused the request")
	errUnexpected    = errors.New("unexpected message from the relay")
	errAnswerTimeout = fmt.Errorf("no answer from the relay within %s", answerTimeout)
)

type legSpec struct {
	name        string
	address     string
	apiKey      string
	fingerprint string
	rootCAs     *x509.CertPool
	dialTimeout time.Duration
	afterFunc   func(d time.Duration, f func()) (stop func() bool)
}

func newLegSpec(e config.RelayEntry, rootCAs *x509.CertPool, dialTimeout time.Duration, afterFunc func(d time.Duration, f func()) (stop func() bool)) legSpec {
	return legSpec{
		name:        e.Name,
		address:     e.Address,
		apiKey:      e.APIKey,
		fingerprint: e.Fingerprint,
		rootCAs:     rootCAs,
		dialTimeout: dialTimeout,
		afterFunc:   afterFunc,
	}
}

func (s legSpec) failure(reason Reason, cause error) *Error {
	return &Error{Reason: reason, Relay: s.address, Name: s.name, Cause: cause}
}

// dialLeg opens and verifies one leg within the dial timeout and ctx, with the
// relay's certificate checked inside the TLS handshake. The returned *Error
// names the relay and carries CertificateUnverified for a certificate the
// handshake could not verify or parse, and Unreachable otherwise.
func dialLeg(ctx context.Context, s legSpec) (*leg, error) {
	dctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := s.afterFunc(s.dialTimeout, func() { cancel(context.DeadlineExceeded) })
	defer stop()

	host, _, err := net.SplitHostPort(s.address)
	if err != nil {
		return nil, s.failure(Unreachable, err)
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		ServerName:         host,
		NextProtos:         []string{relaypb.ALPN},
		InsecureSkipVerify: true, // verifyRelay does the check in VerifyConnection
	}
	var verifyErr error
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		err := verifyRelay(cs, s.fingerprint, s.rootCAs, host)
		if err != nil {
			verifyErr = err
		}
		return err
	}

	raw, err := netdial.DialContext(dctx, "tcp", s.address)
	if err != nil {
		return nil, s.failure(Unreachable, dialLegCause(dctx, err))
	}
	tc := tls.Client(raw, cfg)
	if err := tc.HandshakeContext(dctx); err != nil {
		_ = raw.Close()
		if verifyErr != nil {
			return nil, s.failure(CertificateUnverified, verifyErr)
		}
		if isCertificateParseFailure(err) {
			return nil, s.failure(CertificateUnverified, err)
		}
		return nil, s.failure(Unreachable, dialLegCause(dctx, err))
	}
	st := tc.ConnectionState()
	if st.Version != tls.VersionTLS13 {
		_ = tc.Close()
		return nil, s.failure(Unreachable, fmt.Errorf("the relay negotiated TLS version %#x, want TLS 1.3", st.Version))
	}
	if st.NegotiatedProtocol != relaypb.ALPN {
		_ = tc.Close()
		return nil, s.failure(Unreachable, fmt.Errorf("the relay negotiated ALPN %q, want %q", st.NegotiatedProtocol, relaypb.ALPN))
	}
	return &leg{
		conn:       tc,
		name:       s.name,
		address:    s.address,
		apiKey:     s.apiKey,
		afterFunc:  s.afterFunc,
		remoteAddr: relayAddr{address: s.address},
	}, nil
}

// dialLegCause reports a dial ended by the dial timeout as DeadlineExceeded,
// so it is not mistaken for the caller's cancellation.
func dialLegCause(dctx context.Context, err error) error {
	if errors.Is(context.Cause(dctx), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return err
}

// errFingerprintMismatch marks a relay certificate whose public key does not
// match the configured fingerprint.
var errFingerprintMismatch = errors.New("relay certificate does not match the configured fingerprint")

func verifyRelay(cs tls.ConnectionState, pin string, roots *x509.CertPool, host string) error {
	if len(cs.PeerCertificates) == 0 {
		return errors.New("the relay presented no certificate")
	}
	leaf := cs.PeerCertificates[0]
	if pin != "" {
		sum := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
		got := hex.EncodeToString(sum[:])
		if !strings.EqualFold(got, pin) {
			return fmt.Errorf("%w: got %s", errFingerprintMismatch, got)
		}
		return nil
	}
	opts := x509.VerifyOptions{
		Roots:         roots,
		DNSName:       host,
		Intermediates: x509.NewCertPool(),
	}
	for _, cert := range cs.PeerCertificates[1:] {
		opts.Intermediates.AddCert(cert)
	}
	_, err := leaf.Verify(opts)
	return err
}

type leg struct {
	conn       *tls.Conn
	name       string
	address    string
	apiKey     string
	afterFunc  func(d time.Duration, f func()) (stop func() bool)
	remoteAddr relayAddr

	writeMu   sync.Mutex
	closeOnce sync.Once
	closeErr  error
}

var _ net.Conn = (*leg)(nil)
var _ io.Closer = (*leg)(nil)

type relayAddr struct {
	address string
}

func (a relayAddr) Network() string { return "relay" }

func (a relayAddr) String() string { return "relay://" + a.address }

func (l *leg) failure(reason Reason, cause error) *Error {
	return &Error{Reason: reason, Relay: l.address, Name: l.name, Cause: cause}
}

// hello waits at most answerTimeout and never beyond ctx for the first answer.
// Every failure closes the leg and is an Unreachable *Error.
func (l *leg) hello(ctx context.Context, h *relaypb.ClientHello) (*relaypb.ServerMessage, error) {
	if err := ctx.Err(); err != nil {
		_ = l.Close()
		return nil, l.failure(Unreachable, err)
	}
	h.ProtocolVersion = relaypb.ProtocolVersion
	h.ApiKey = l.apiKey
	if err := l.writeFrame(h); err != nil {
		_ = l.Close()
		return nil, l.failure(Unreachable, err)
	}

	type answer struct {
		msg *relaypb.ServerMessage
		err error
	}
	answers := make(chan answer, 1)
	go func() {
		msg := new(relaypb.ServerMessage)
		err := l.recv(msg)
		answers <- answer{msg: msg, err: err}
	}()

	expired := make(chan struct{})
	stop := l.afterFunc(answerTimeout, func() { close(expired) })
	defer stop()

	select {
	case a := <-answers:
		if a.err != nil {
			_ = l.Close()
			return nil, l.failure(Unreachable, a.err)
		}
		return a.msg, nil
	case <-ctx.Done():
		_ = l.Close()
		<-answers
		return nil, l.failure(Unreachable, ctx.Err())
	case <-expired:
		_ = l.Close()
		<-answers
		return nil, l.failure(Unreachable, errAnswerTimeout)
	}
}

func (l *leg) exportKeyingMaterial() ([]byte, error) {
	st := l.conn.ConnectionState()
	return st.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
}

// send is safe to call from several goroutines and concurrently with recv.
func (l *leg) send(m *relaypb.ClientMessage) error {
	return l.writeFrame(m)
}

func (l *leg) writeFrame(m proto.Message) error {
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	return relaypb.WriteFrame(l.conn, m)
}

// recv permits one reader at a time.
func (l *leg) recv(m *relaypb.ServerMessage) error {
	if err := relaypb.ReadFrame(l.conn, m); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return errRelayClosed
		}
		return err
	}
	return nil
}

func (l *leg) joined() net.Conn {
	return l
}

func (l *leg) Close() error {
	l.closeOnce.Do(func() { l.closeErr = l.conn.Close() })
	return l.closeErr
}

func (l *leg) Read(p []byte) (int, error) { return l.conn.Read(p) }

func (l *leg) Write(p []byte) (int, error) { return l.conn.Write(p) }

func (l *leg) LocalAddr() net.Addr { return l.conn.LocalAddr() }

func (l *leg) RemoteAddr() net.Addr { return l.remoteAddr }

func (l *leg) SetDeadline(t time.Time) error { return l.conn.SetDeadline(t) }

func (l *leg) SetReadDeadline(t time.Time) error { return l.conn.SetReadDeadline(t) }

func (l *leg) SetWriteDeadline(t time.Time) error { return l.conn.SetWriteDeadline(t) }
