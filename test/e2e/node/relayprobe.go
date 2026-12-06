package node

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// relayProbeDefaultTimeout bounds a probe whose spec names no timeout.
const relayProbeDefaultTimeout = 15 * time.Second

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
	// RootCAsPEM holds the roots the chain is verified against; nil reads the
	// node's system bundle and the trust directory its processes get.
	RootCAsPEM []byte
	// TrustSelfSigned also accepts a leaf that is self-issued, carries a valid
	// signature by its own key, is within its validity period and names
	// ServerName or the host of Addr. The chain is verified first.
	TrustSelfSigned bool
	// NoALPN offers no ALPN protocol; otherwise the probe offers http/1.1.
	NoALPN bool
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
	return RelayProbeResult{}, errors.New("node: relay probe: not implemented")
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

func relayProbeSPKIFingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}
