package node

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// relayProbeDefaultTimeout bounds a probe whose spec names no timeout.
const relayProbeDefaultTimeout = 15 * time.Second

// relayProbeMaxBody bounds the body one probe reads.
const relayProbeMaxBody = 64 << 10

// relayProbeSystemCABundle is the Linux bundle file, read on every probe
// because x509.SystemCertPool is loaded once per process, before a test can
// install its authority. A host without this file, as macOS is, falls back to
// x509.SystemCertPool, which verifies against the platform's roots. The probe
// also trusts every file in the trust directory it is given; both are package
// variables so a test can redirect them. The agent passes the directory its
// child processes get; a direct call reads none by default.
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
	// RootCAsPEM holds the roots the chain is verified against; nil reads the
	// node's system bundle and the trust directory its processes get.
	RootCAsPEM []byte
	// TrustSelfSigned also accepts a leaf that is self-issued, carries a valid
	// signature by its own key, is within its validity period and names
	// ServerName or the host of Addr. The chain is verified first.
	TrustSelfSigned bool
	// NoALPN offers no ALPN protocol; otherwise the probe offers ALPN, or
	// http/1.1 when ALPN is empty.
	NoALPN bool
	// ALPN lists the protocols the probe offers, in preference order; empty
	// offers http/1.1. NoALPN overrides it.
	ALPN []string
	// APIKey authenticates the request the probe sends. Empty sends GET
	// /v2/info; a key with no DialID sends GET /v2/me instead.
	APIKey string
	// DialID names the rendezvous id of the dial the probe sends when both
	// APIKey and DialID are set.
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
	// LeafSelfSigned reports whether the leaf is self-issued and carries a
	// valid signature by its own key.
	LeafSelfSigned bool
	// LeafNotAfter is the end of the leaf's validity period.
	LeafNotAfter time.Time
	// LeafSHA256 is the hex SHA-256 of the leaf's DER encoding, the identifier
	// that tells two certificates apart.
	LeafSHA256 string
	// LeafHosts are the names the leaf carries: its DNS names and then its IP
	// addresses.
	LeafHosts []string
	// Answer is "ok" for a 2xx answer, the error code of an error answer,
	// "closed", "timeout", or "bad answer" for one that does not decode.
	Answer string
	// Status is the HTTP status of the answer; zero when there was none.
	Status int
	// RetryAfter is the error answer's retry_after_ms.
	RetryAfter time.Duration
	// Versions is the versions GET /v2/info returned.
	Versions []int
	// User, KeyID and Address are what GET /v2/me returned.
	User, KeyID, Address string
	// Limits are the relay user's limits GET /v2/me returned.
	Limits relayproto.MeLimits
}

// ProbeRelay connects to a relay, verifies it and sends one request: GET
// /v2/info without a key, GET /v2/me with a key, or POST /v2/dials with both a
// key and a dial id. A handshake or verification failure is reported in the
// result; an error means the probe could not be carried out.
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
		leaf := state.PeerCertificates[0]
		result.LeafSelfSigned = relayProbeLeafSelfSigned(leaf)
		result.LeafNotAfter = leaf.NotAfter
		result.LeafHosts = relayProbeLeafHosts(leaf)
		sum := sha256.Sum256(leaf.Raw)
		result.LeafSHA256 = hex.EncodeToString(sum[:])
	}
	if err := relayProbeAsk(ctx, conn, spec, &result); err != nil {
		return RelayProbeResult{}, err
	}
	return result, nil
}

// relayProbeTLSConfig builds the client configuration one probe uses: TLS 1.3,
// ALPN http/1.1 unless NoALPN, and either the relay's chain verified against
// the roots or, with TrustSelfSigned, the chain and then the self-signed rule.
func relayProbeTLSConfig(spec RelayProbeSpec, trustDir string) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS13}
	if !spec.NoALPN {
		if len(spec.ALPN) > 0 {
			cfg.NextProtos = append([]string(nil), spec.ALPN...)
		} else {
			cfg.NextProtos = []string{"http/1.1"}
		}
	}
	serverName := spec.ServerName
	if serverName == "" {
		host, _, err := net.SplitHostPort(spec.Addr)
		if err != nil {
			return nil, fmt.Errorf("node: relay probe: address %q has no host: %w", spec.Addr, err)
		}
		serverName = host
	}
	cfg.ServerName = serverName

	pool, err := relayProbePool(spec, trustDir)
	if err != nil {
		return nil, err
	}

	if !spec.TrustSelfSigned {
		cfg.RootCAs = pool
		return cfg, nil
	}
	cfg.InsecureSkipVerify = true // The chain and the self-signed rule run in VerifyConnection.
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return errors.New("relay presented no certificate")
		}
		leaf := state.PeerCertificates[0]
		chainErr := relayProbeVerifyChain(leaf, state.PeerCertificates[1:], pool, serverName)
		if chainErr == nil {
			return nil
		}
		selfSignedErr := relayProbeVerifySelfSigned(leaf, serverName)
		if selfSignedErr == nil {
			return nil
		}
		if relayProbeLeafSelfIssued(leaf) {
			return selfSignedErr
		}
		return chainErr
	}
	return cfg, nil
}

// relayProbePool builds the roots a probe verifies against: RootCAsPEM when it
// is given, and the host's system roots and trust directory otherwise. With
// TrustSelfSigned an empty pool is not an error, because the self-signed rule
// needs no roots.
func relayProbePool(spec RelayProbeSpec, trustDir string) (*x509.CertPool, error) {
	if spec.RootCAsPEM != nil {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(spec.RootCAsPEM) {
			return nil, errors.New("node: relay probe: the root bundle holds no certificate")
		}
		return pool, nil
	}
	pool, err := relayProbeRoots(trustDir)
	if err == nil {
		return pool, nil
	}
	if spec.TrustSelfSigned {
		return x509.NewCertPool(), nil
	}
	return nil, err
}

// relayProbeVerifyChain verifies the leaf against roots for serverName, through
// the certificates the relay presented beside it.
func relayProbeVerifyChain(leaf *x509.Certificate, rest []*x509.Certificate, roots *x509.CertPool, serverName string) error {
	intermediates := x509.NewCertPool()
	for _, cert := range rest {
		intermediates.AddCert(cert)
	}
	_, err := leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		DNSName:       serverName,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	return err
}

// relayProbeVerifySelfSigned applies the rule a Broker accepts a self-signed
// relay by: the leaf is self-issued, its signature verifies with its own key,
// it is within its validity period and it names serverName.
func relayProbeVerifySelfSigned(leaf *x509.Certificate, serverName string) error {
	if !relayProbeLeafSelfIssued(leaf) {
		return errors.New("relay certificate is not self-issued")
	}
	if err := leaf.CheckSignature(leaf.SignatureAlgorithm, leaf.RawTBSCertificate, leaf.Signature); err != nil {
		return fmt.Errorf("relay certificate's signature does not verify with its own key: %w", err)
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return fmt.Errorf("relay certificate is valid from %s to %s, outside its validity period", leaf.NotBefore.UTC().Format(time.RFC3339), leaf.NotAfter.UTC().Format(time.RFC3339))
	}
	if err := leaf.VerifyHostname(serverName); err != nil {
		return fmt.Errorf("relay certificate does not name %s: %w", serverName, err)
	}
	return nil
}

// relayProbeLeafSelfIssued reports whether the leaf's issuer is its subject.
func relayProbeLeafSelfIssued(leaf *x509.Certificate) bool {
	return bytes.Equal(leaf.RawSubject, leaf.RawIssuer)
}

// relayProbeLeafSelfSigned reports whether the leaf is self-issued and its
// signature verifies with its own key.
func relayProbeLeafSelfSigned(leaf *x509.Certificate) bool {
	return relayProbeLeafSelfIssued(leaf) &&
		leaf.CheckSignature(leaf.SignatureAlgorithm, leaf.RawTBSCertificate, leaf.Signature) == nil
}

// relayProbeLeafHosts lists the names the leaf carries: DNS names first, then
// IP addresses.
func relayProbeLeafHosts(leaf *x509.Certificate) []string {
	hosts := make([]string, 0, len(leaf.DNSNames)+len(leaf.IPAddresses))
	hosts = append(hosts, leaf.DNSNames...)
	for _, ip := range leaf.IPAddresses {
		hosts = append(hosts, ip.String())
	}
	return hosts
}

// relayProbeAsk sends the one request the spec names and reads its answer into
// result. A closed connection, a timeout and an undecodable answer are reported
// in Answer rather than as an error.
func relayProbeAsk(ctx context.Context, conn *tls.Conn, spec RelayProbeSpec, result *RelayProbeResult) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return fmt.Errorf("node: relay probe: setting the probe deadline: %w", err)
		}
	}

	method, path := http.MethodGet, relayproto.PathInfo
	var body []byte
	switch {
	case spec.APIKey == "":
		// GET /v2/info
	case spec.DialID == "":
		path = relayproto.PathMe
	default:
		method = http.MethodPost
		path = relayproto.PathDials
		encoded, err := json.Marshal(relayproto.DialRequest{RendezvousID: spec.DialID, Purpose: relayproto.PurposeLink})
		if err != nil {
			return fmt.Errorf("node: relay probe: encoding the dial request: %w", err)
		}
		body = encoded
	}

	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://"+spec.Addr+path, reader)
	if err != nil {
		return fmt.Errorf("node: relay probe: building the request: %w", err)
	}
	if spec.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+spec.APIKey)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if err := req.Write(conn); err != nil {
		result.Answer = relayProbeFailureAnswer(err)
		return nil
	}

	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		result.Answer = relayProbeReadFailureAnswer(err)
		return nil
	}
	defer func() { _ = resp.Body.Close() }()
	result.Status = resp.StatusCode

	data, err := io.ReadAll(io.LimitReader(resp.Body, relayProbeMaxBody))
	if err != nil {
		result.Answer = relayProbeFailureAnswer(err)
		return nil
	}

	if resp.StatusCode/100 == 2 {
		relayProbeDecodeAnswer(path, data, result)
		return nil
	}
	refusal, err := relayproto.DecodeErrorBody(data)
	if err != nil {
		result.Answer = "bad answer"
		return nil
	}
	result.Answer = string(refusal.Error.Code)
	if refusal.Error.RetryAfterMS != nil {
		result.RetryAfter = time.Duration(*refusal.Error.RetryAfterMS) * time.Millisecond
	}
	return nil
}

// relayProbeDecodeAnswer reads the body of a 2xx answer for the request path.
func relayProbeDecodeAnswer(path string, data []byte, result *RelayProbeResult) {
	switch path {
	case relayproto.PathInfo:
		answer, err := relayproto.DecodeInfo(data)
		if err != nil {
			result.Answer = "bad answer"
			return
		}
		result.Versions = answer.Versions
	case relayproto.PathMe:
		answer, err := relayproto.DecodeMe(data)
		if err != nil {
			result.Answer = "bad answer"
			return
		}
		result.User, result.KeyID, result.Address = answer.User, answer.KeyID, answer.Address
		result.Limits = answer.Limits
	case relayproto.PathDials:
		answer, err := relayproto.DecodeDialResponse(data)
		if err != nil {
			result.Answer = "bad answer"
			return
		}
		result.Address = answer.Address
	default:
		result.Answer = "bad answer"
		return
	}
	result.Answer = "ok"
}

// relayProbeFailureAnswer names the answer for a write or body read that did not
// complete.
func relayProbeFailureAnswer(err error) string {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	return "closed"
}

// relayProbeReadFailureAnswer names the answer for a read that produced no
// response: a timeout, a closed connection or a response that does not parse.
func relayProbeReadFailureAnswer(err error) string {
	var netErr net.Error
	switch {
	case errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "closed"
	case errors.As(err, &netErr):
		return "closed"
	}
	return "bad answer"
}

// relayProbeRoots builds the pool a probe without explicit roots verifies
// against: the host's system roots plus every file in trustDir. A missing trust
// directory is not an error, a file it cannot read is skipped as Go's system
// root loader skips it, and a pool that stays empty is not an error either: the
// handshake reports the verification failure.
func relayProbeRoots(trustDir string) (*x509.CertPool, error) {
	pool, err := relayProbeSystemRoots()
	if err != nil {
		return nil, err
	}
	if _, err := appendTrustDir(pool, trustDir); err != nil {
		return nil, err
	}
	return pool, nil
}

// relayProbeSystemRoots returns the host's system roots: the Linux bundle file
// when it exists, and x509.SystemCertPool otherwise, because a host without
// that file, as macOS is, keeps them in the platform store. An error reading
// the bundle file is returned. A failing x509.SystemCertPool leaves the pool
// empty, so the handshake reports the verification failure rather than the
// probe failing before the dial.
func relayProbeSystemRoots() (*x509.CertPool, error) {
	data, err := os.ReadFile(relayProbeSystemCABundle)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		sys, sysErr := x509.SystemCertPool()
		if sysErr != nil {
			return x509.NewCertPool(), nil
		}
		return sys, nil
	case err != nil:
		return nil, fmt.Errorf("node: relay probe: reading the system bundle %s: %w", relayProbeSystemCABundle, err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(data)
	return pool, nil
}

// appendTrustDir adds every readable file in trustDir to pool and reports
// whether any certificate was added. A missing trust directory is not an error,
// a file it cannot read is skipped rather than failing every probe, and any
// other error reading it is returned.
func appendTrustDir(pool *x509.CertPool, trustDir string) (bool, error) {
	if trustDir == "" {
		return false, nil
	}
	entries, err := os.ReadDir(trustDir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		// A node that trusts no test authority has no directory.
		return false, nil
	case err != nil:
		return false, fmt.Errorf("node: relay probe: reading the trust directory %s: %w", trustDir, err)
	}
	added := false
	for _, entry := range entries {
		file := filepath.Join(trustDir, entry.Name())
		data, err := os.ReadFile(file)
		if err != nil {
			// A directory, a symlink to one or an unreadable file is skipped.
			continue
		}
		if pool.AppendCertsFromPEM(data) {
			added = true
		}
	}
	return added, nil
}

// appendTrustRoots adds the system bundle and every readable file in trustDir
// to pool and reports whether any certificate was added. A missing system
// bundle is not an error: a platform without the Linux bundle, as macOS is,
// contributes no system roots and the pool holds only the trust directory,
// which lets the relay dialer leave the product's own system roots in place
// when nothing is added. A missing trust directory is not an error either, a
// file it cannot read is skipped, and any other error is returned.
func appendTrustRoots(pool *x509.CertPool, trustDir string) (bool, error) {
	added := false
	data, err := os.ReadFile(relayProbeSystemCABundle)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		// A platform without the Linux bundle, as macOS is, has no system
		// roots here.
	case err != nil:
		return false, fmt.Errorf("node: relay probe: reading the system bundle %s: %w", relayProbeSystemCABundle, err)
	default:
		added = pool.AppendCertsFromPEM(data)
	}
	dirAdded, err := appendTrustDir(pool, trustDir)
	if err != nil {
		return false, err
	}
	return added || dirAdded, nil
}

func relayProbeSPKIFingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}
