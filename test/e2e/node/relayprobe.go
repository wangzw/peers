package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

const (
	relayProbeDefaultTimeout = 15 * time.Second
	// relayProbeSystemCABundle is read on every probe: x509.SystemCertPool is
	// loaded once per process, before a test can install its authority.
	relayProbeSystemCABundle = "/etc/ssl/certs/ca-certificates.crt"
	relayProbeIDLength       = 32
	relayProbeIDAlphabet     = "0123456789abcdefghjkmnpqrstvwxyz"
)

// RelayProbeSpec describes one probe of a relay from a node.
type RelayProbeSpec struct {
	// Addr is the relay's host:port.
	Addr string
	// ServerName overrides the name verified in the relay's certificate; empty
	// uses the host of Addr.
	ServerName string
	// Fingerprint pins the leaf's SubjectPublicKeyInfo fingerprint, in either
	// letter case, instead of verifying a chain; empty verifies the chain.
	Fingerprint string
	// RootCAsPEM holds the roots the chain is verified against; nil reads the
	// node's system bundle at this probe.
	RootCAsPEM []byte
	// NoALPN offers no ALPN protocol.
	NoALPN bool
	// APIKey sends a Dial with this key; empty stops after the TLS handshake.
	APIKey string
	// DialID is the rendezvous id the Dial names; empty draws a fresh random id.
	DialID string
	// Timeout bounds the whole probe; zero uses 15 seconds.
	Timeout time.Duration
}

// RelayProbeResult reports what a relay probe observed.
type RelayProbeResult struct {
	// HandshakeErr is the dial, TLS or verification failure; empty when the
	// handshake completed and the relay was verified.
	HandshakeErr string
	// ALPN is the negotiated ALPN protocol.
	ALPN string
	// Fingerprint is the SubjectPublicKeyInfo fingerprint of the leaf the relay
	// presented.
	Fingerprint string
	// Answer is "joined", a refusal reason name, "closed", "timeout",
	// "bad frame" or "unexpected <ServerMessage field name>"; empty when no
	// request was sent.
	Answer string
	// RetryAfter is the refusal's retry_after_ms.
	RetryAfter time.Duration
}

// ProbeRelay connects to a relay, verifies it and, with a key, sends one Dial
// and reads its one answer. A handshake or verification failure is reported in
// the result; an error means the probe could not be carried out.
func ProbeRelay(ctx context.Context, spec RelayProbeSpec) (RelayProbeResult, error) {
	timeout := spec.Timeout
	if timeout <= 0 {
		timeout = relayProbeDefaultTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cfg, err := relayProbeTLSConfig(spec)
	if err != nil {
		return RelayProbeResult{}, err
	}

	var result RelayProbeResult
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", spec.Addr)
	if err != nil {
		result.HandshakeErr = fmt.Sprintf("dial %s: %v", spec.Addr, err)
		return result, nil
	}

	conn := tls.Client(raw, cfg)
	defer func() { _ = conn.Close() }()
	if err := conn.HandshakeContext(ctx); err != nil {
		result.HandshakeErr = err.Error()
		return result, nil
	}

	state := conn.ConnectionState()
	result.ALPN = state.NegotiatedProtocol
	if len(state.PeerCertificates) > 0 {
		result.Fingerprint = relayProbeSPKIFingerprint(state.PeerCertificates[0])
	}
	if spec.APIKey == "" {
		return result, nil
	}
	if err := relayProbeDial(ctx, conn, spec, &result); err != nil {
		return RelayProbeResult{}, err
	}
	return result, nil
}

func relayProbeTLSConfig(spec RelayProbeSpec) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS13}
	if !spec.NoALPN {
		cfg.NextProtos = []string{relaypb.ALPN}
	}
	if spec.Fingerprint != "" {
		want := spec.Fingerprint
		cfg.InsecureSkipVerify = true // The pin replaces chain verification.
		cfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return errors.New("relay presented no certificate")
			}
			leaf, err := x509.ParseCertificate(rawCerts[0])
			if err != nil {
				return fmt.Errorf("parsing the relay certificate: %w", err)
			}
			got := relayProbeSPKIFingerprint(leaf)
			if !strings.EqualFold(got, want) {
				return fmt.Errorf("relay certificate fingerprint %s does not match the pin %s", got, want)
			}
			return nil
		}
		return cfg, nil
	}

	roots := spec.RootCAsPEM
	if roots == nil {
		data, err := os.ReadFile(relayProbeSystemCABundle)
		if err != nil {
			return nil, fmt.Errorf("node: relay probe: reading the system bundle %s: %w", relayProbeSystemCABundle, err)
		}
		roots = data
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(roots) {
		return nil, errors.New("node: relay probe: the root bundle holds no certificate")
	}
	cfg.RootCAs = pool
	cfg.ServerName = spec.ServerName
	if cfg.ServerName == "" {
		host, _, err := net.SplitHostPort(spec.Addr)
		if err != nil {
			return nil, fmt.Errorf("node: relay probe: address %q has no host: %w", spec.Addr, err)
		}
		cfg.ServerName = host
	}
	return cfg, nil
}

func relayProbeDial(ctx context.Context, conn *tls.Conn, spec RelayProbeSpec, result *RelayProbeResult) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return fmt.Errorf("node: relay probe: setting the probe deadline: %w", err)
		}
	}
	dialID := spec.DialID
	if dialID == "" {
		id, err := relayProbeRandomID()
		if err != nil {
			return err
		}
		dialID = id
	}
	hello := &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          spec.APIKey,
		Request: &relaypb.ClientHello_Dial{
			Dial: &relaypb.Dial{RendezvousId: dialID},
		},
	}
	if err := relaypb.WriteFrame(conn, hello); err != nil {
		return fmt.Errorf("node: relay probe: sending the dial: %w", err)
	}

	for {
		message := &relaypb.ServerMessage{}
		if err := relaypb.ReadFrame(conn, message); err != nil {
			switch {
			case relayProbeTimedOut(err):
				result.Answer = "timeout"
			case relayProbeBadFrame(err):
				result.Answer = "bad frame"
			default:
				result.Answer = "closed"
			}
			return nil
		}
		switch field := message.GetMessage().(type) {
		case *relaypb.ServerMessage_Joined:
			result.Answer = "joined"
			return nil
		case *relaypb.ServerMessage_Refused:
			refused := field.Refused
			result.Answer = refused.GetReason().String()
			result.RetryAfter = time.Duration(refused.GetRetryAfterMs()) * time.Millisecond
			return nil
		case nil:
			// An empty message carries no answer.
			result.Answer = "bad frame"
			return nil
		default:
			result.Answer = "unexpected " + relayProbeUnexpectedField(message)
			return nil
		}
	}
}

// relayProbeUnexpectedField returns the ServerMessage field name of a member
// the Dial answer does not expect.
func relayProbeUnexpectedField(message *relaypb.ServerMessage) string {
	switch message.GetMessage().(type) {
	case *relaypb.ServerMessage_Registered:
		return "registered"
	case *relaypb.ServerMessage_Refused:
		return "refused"
	case *relaypb.ServerMessage_JoinOffer:
		return "join_offer"
	case *relaypb.ServerMessage_Joined:
		return "joined"
	case *relaypb.ServerMessage_Superseded:
		return "superseded"
	case *relaypb.ServerMessage_Pong:
		return "pong"
	default:
		return "message"
	}
}

// relayProbeBadFrame reports whether err is a frame that did not decode rather
// than the connection ending.
func relayProbeBadFrame(err error) bool {
	if errors.Is(err, io.EOF) {
		return false
	}
	if errors.Is(err, relaypb.ErrFrameTooLarge) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	return !errors.As(err, &netErr)
}

func relayProbeTimedOut(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func relayProbeRandomID() (string, error) {
	raw := make([]byte, relayProbeIDLength)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("node: relay probe: generating a rendezvous id: %w", err)
	}
	id := make([]byte, len(raw))
	for i, b := range raw {
		id[i] = relayProbeIDAlphabet[int(b)%len(relayProbeIDAlphabet)]
	}
	return string(id), nil
}

func relayProbeSPKIFingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}
