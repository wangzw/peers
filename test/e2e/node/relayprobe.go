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
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

const (
	relayProbeDefaultTimeout = 15 * time.Second
	relayProbeIDLength       = 32
	relayProbeIDAlphabet     = "0123456789abcdefghjkmnpqrstvwxyz"
)

// relayProbeSystemCABundle is read on every probe: x509.SystemCertPool is
// loaded once per process, before a test can install its authority. The probe
// also trusts every file in the trust directory it is given; both are package
// variables so a test can redirect them. The agent passes the directory its
// child processes get; a direct call reads none by default. A platform without
// this bundle, as macOS is, contributes no system roots and the pool holds only
// the trust directory.
var (
	relayProbeSystemCABundle = "/etc/ssl/certs/ca-certificates.crt"
	relayProbeTrustDir       = ""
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
	// node's system bundle and the trust directory its processes get.
	RootCAsPEM []byte
	// KeyOnly sends APIKey in a ClientHello with no request, so the relay only
	// authenticates the key: a known key is refused for the missing request and
	// an unknown one as a rejected key. No Dial or Register is made, so no
	// attempt quota is spent.
	KeyOnly bool
	// NoALPN offers no ALPN protocol.
	NoALPN bool
	// APIKey sends a Dial with this key; with KeyOnly it sends the key alone.
	// Empty stops after the TLS handshake.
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
	// ClientHello was sent.
	Answer string
	// RetryAfter is the refusal's retry_after_ms.
	RetryAfter time.Duration
}

// ProbeRelay connects to a relay, verifies it and, with a key, sends one
// ClientHello and reads its one answer: a Dial, or with KeyOnly the key alone.
// A handshake or verification failure is reported in the result; an error means
// the probe could not be carried out.
func ProbeRelay(ctx context.Context, spec RelayProbeSpec) (RelayProbeResult, error) {
	return probeRelay(ctx, spec, relayProbeTrustDir, directDial)
}

// probeRelay is ProbeRelay trusting trustDir in addition to the system bundle
// and dialing through dial. The agent passes the directory its child processes
// get as SSL_CERT_DIR and the node's one dial path.
func probeRelay(ctx context.Context, spec RelayProbeSpec, trustDir string, dial dialFunc) (RelayProbeResult, error) {
	timeout := spec.Timeout
	if timeout <= 0 {
		timeout = relayProbeDefaultTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cfg, err := relayProbeTLSConfig(spec, trustDir)
	if err != nil {
		return RelayProbeResult{}, err
	}

	var result RelayProbeResult
	raw, err := dial(ctx, "tcp", spec.Addr)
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
	if spec.APIKey == "" && !spec.KeyOnly {
		return result, nil
	}
	if err := relayProbeHello(ctx, conn, spec, &result); err != nil {
		return RelayProbeResult{}, err
	}
	return result, nil
}

func relayProbeTLSConfig(spec RelayProbeSpec, trustDir string) (*tls.Config, error) {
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

	var pool *x509.CertPool
	if spec.RootCAsPEM != nil {
		pool = x509.NewCertPool()
		if !pool.AppendCertsFromPEM(spec.RootCAsPEM) {
			return nil, errors.New("node: relay probe: the root bundle holds no certificate")
		}
	} else {
		var err error
		pool, err = relayProbeRoots(trustDir)
		if err != nil {
			return nil, err
		}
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

// relayProbeRoots builds the pool a probe without explicit roots verifies
// against: the system bundle plus every file in trustDir. A missing trust
// directory is not an error, a file it cannot read is skipped as Go's system
// root loader skips it, and a probe with no certificate anywhere fails.
func relayProbeRoots(trustDir string) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	added, err := appendTrustRoots(pool, trustDir)
	if err != nil {
		return nil, err
	}
	if !added {
		return nil, errors.New("node: relay probe: the root bundle holds no certificate")
	}
	return pool, nil
}

// appendTrustRoots adds the system bundle and every readable file in trustDir
// to pool and reports whether any certificate was added. A missing system
// bundle is not an error: a platform without the Linux bundle, as macOS is,
// contributes no system roots and the pool holds only the trust directory. A
// missing trust directory is not an error either, a file it cannot read is
// skipped as Go's system root loader skips it, and any other error reading
// either path is returned.
func appendTrustRoots(pool *x509.CertPool, trustDir string) (bool, error) {
	added := false
	data, err := os.ReadFile(relayProbeSystemCABundle)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		// A platform without the Linux bundle, as macOS is, has no system
		// roots here; the product falls back to its own when the pool is empty.
	case err != nil:
		return false, fmt.Errorf("node: relay probe: reading the system bundle %s: %w", relayProbeSystemCABundle, err)
	default:
		added = pool.AppendCertsFromPEM(data)
	}

	if trustDir != "" {
		entries, err := os.ReadDir(trustDir)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			// A node that trusts no test authority has no directory.
		case err != nil:
			return false, fmt.Errorf("node: relay probe: reading the trust directory %s: %w", trustDir, err)
		default:
			for _, entry := range entries {
				file := filepath.Join(trustDir, entry.Name())
				data, err := os.ReadFile(file)
				if err != nil {
					// A directory, a symlink to one or an unreadable file is
					// skipped rather than failing every probe.
					continue
				}
				if pool.AppendCertsFromPEM(data) {
					added = true
				}
			}
		}
	}
	return added, nil
}

// relayProbeHello sends one ClientHello and reads its one answer. A Dial names
// dialID, or a fresh random id when it is empty; a key-only probe sends no
// request at all.
func relayProbeHello(ctx context.Context, conn *tls.Conn, spec RelayProbeSpec, result *RelayProbeResult) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return fmt.Errorf("node: relay probe: setting the probe deadline: %w", err)
		}
	}
	hello := &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          spec.APIKey,
	}
	if !spec.KeyOnly {
		dialID := spec.DialID
		if dialID == "" {
			id, err := relayProbeRandomID()
			if err != nil {
				return err
			}
			dialID = id
		}
		hello.Request = &relaypb.ClientHello_Dial{
			Dial: &relaypb.Dial{RendezvousId: dialID},
		}
	}
	if err := relaypb.WriteFrame(conn, hello); err != nil {
		return fmt.Errorf("node: relay probe: sending the hello: %w", err)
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
