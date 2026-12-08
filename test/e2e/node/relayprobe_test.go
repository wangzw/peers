package node

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

type relayProbeTestCert struct {
	caPEM []byte
	cert  tls.Certificate
}

// newRelayProbeTestCert issues a throwaway authority and one leaf under it for
// the given hosts.
func newRelayProbeTestCert(t *testing.T, hosts ...string) relayProbeTestCert {
	t.Helper()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("node: generating the test authority key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "relay probe test authority"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("node: creating the test authority certificate: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("node: parsing the test authority certificate: %v", err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("node: generating the test leaf key: %v", err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "relay probe test relay"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	for _, host := range hosts {
		if ip := net.ParseIP(host); ip != nil {
			leafTemplate.IPAddresses = append(leafTemplate.IPAddresses, ip)
		} else {
			leafTemplate.DNSNames = append(leafTemplate.DNSNames, host)
		}
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("node: creating the test leaf certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatalf("node: parsing the test leaf certificate: %v", err)
	}
	return relayProbeTestCert{
		caPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		cert:  tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey, Leaf: leaf},
	}
}

// serveRelayProbeTLS serves TLS for a relay probe stand-in and returns its
// address. A nil handler closes the connection once the handshake completes.
func serveRelayProbeTLS(t *testing.T, cfg *tls.Config, handle func(*tls.Conn)) string {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	if err != nil {
		t.Fatalf("node: listening for the relay probe stand-in: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				server := conn.(*tls.Conn)
				if err := server.Handshake(); err != nil {
					return
				}
				if handle != nil {
					handle(server)
				}
			}()
		}
	}()
	return listener.Addr().String()
}

// redirectRelayProbeRoots points the probe's system bundle and trust directory
// at the given paths for the rest of the test.
func redirectRelayProbeRoots(t *testing.T, bundle, dir string) {
	t.Helper()
	oldBundle, oldDir := relayProbeSystemCABundle, relayProbeTrustDir
	relayProbeSystemCABundle = bundle
	relayProbeTrustDir = dir
	t.Cleanup(func() {
		relayProbeSystemCABundle = oldBundle
		relayProbeTrustDir = oldDir
	})
}

// startRelayProbeCAWithRelay starts a faulty relay over HTTPS with a leaf from
// a fresh test authority for 127.0.0.1 and returns the relay, the authority's
// PEM and the leaf.
func startRelayProbeCAWithRelay(t *testing.T) (*FaultyRelay, []byte, *x509.Certificate) {
	t.Helper()
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("node: NewTestCA: %v", err)
	}
	issued, err := ca.Issue(LeafOptions{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatalf("node: Issue: %v", err)
	}
	cert, err := tls.X509KeyPair(issued.CertPEM, issued.KeyPEM)
	if err != nil {
		t.Fatalf("node: parsing the relay certificate: %v", err)
	}
	relay := startFaultyRelayWith(t, FaultyRelaySpec{Listen: "127.0.0.1:0", Cert: cert})
	block, _ := pem.Decode(issued.CertPEM)
	parsed, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("node: parsing the leaf: %v", err)
	}
	return relay, ca.CertPEM(), parsed
}

// startRelayProbeCA is startRelayProbeCAWithRelay by address.
func startRelayProbeCA(t *testing.T) (addr string, caPEM []byte, leaf *x509.Certificate) {
	t.Helper()
	relay, caPEM, leaf := startRelayProbeCAWithRelay(t)
	return relay.Addr(), caPEM, leaf
}

// startRelayProbeSelfSigned starts a faulty relay over HTTPS with the given
// self-signed leaf for 127.0.0.1.
func startRelayProbeSelfSigned(t *testing.T, leaf Leaf) string {
	t.Helper()
	cert, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatalf("node: parsing the self-signed leaf: %v", err)
	}
	return startRelayProbeWithCert(t, cert)
}

// startRelayProbeWithCert starts a faulty relay over HTTPS with the given
// certificate.
func startRelayProbeWithCert(t *testing.T, cert tls.Certificate) string {
	t.Helper()
	relay := startFaultyRelayWith(t, FaultyRelaySpec{Listen: "127.0.0.1:0", Cert: cert})
	return relay.Addr()
}

// writeRelayProbeFile writes data to path, failing the test on error.
func writeRelayProbeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("node: writing %s: %v", path, err)
	}
}

// TestRelayProbeVerifiesTheChain checks verification against an explicit root
// set, against the system bundle and trust directory, and the failures for an
// untrusted authority and a wrong server name, together with the leaf facts
// and the GET /v2/info answer.
func TestRelayProbeVerifiesTheChain(t *testing.T) {
	addr, caPEM, leaf := startRelayProbeCA(t)
	other := newRelayProbeTestCert(t, "127.0.0.1")

	t.Run("root set", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: caPEM,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
		if result.ALPN != "http/1.1" {
			t.Errorf("ALPN = %q, want http/1.1", result.ALPN)
		}
		if result.Answer != "ok" || result.Status != 200 {
			t.Errorf("answer = %q status %d, want ok 200", result.Answer, result.Status)
		}
		if len(result.Versions) != 1 || result.Versions[0] != 2 {
			t.Errorf("versions = %v, want [2]", result.Versions)
		}
		if result.LeafSelfSigned {
			t.Error("a leaf issued by an authority is reported as self-signed")
		}
		if !result.LeafNotAfter.Equal(leaf.NotAfter) {
			t.Errorf("leaf not after = %s, want %s", result.LeafNotAfter, leaf.NotAfter)
		}
		if len(result.LeafHosts) != 1 || result.LeafHosts[0] != "127.0.0.1" {
			t.Errorf("leaf hosts = %v, want [127.0.0.1]", result.LeafHosts)
		}
	})

	t.Run("trust directory", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeRelayProbeFile(t, bundle, other.caPEM)
		dir := t.TempDir()
		writeRelayProbeFile(t, filepath.Join(dir, "test-ca.crt"), caPEM)
		redirectRelayProbeRoots(t, bundle, dir)

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:    addr,
			Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
	})

	t.Run("untrusted authority", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: other.caPEM,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("a probe verified a relay against an authority that did not issue its leaf")
		}
	})

	t.Run("wrong server name", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			ServerName: "wrong.example",
			RootCAsPEM: caPEM,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("a probe with a wrong server name verified the relay")
		}
	})
}

// TestRelayProbeTrustSelfSigned checks the self-signed trust rule: a leaf that
// names the verified host is accepted, while one that names another host, is
// expired, or carries a signature that does not verify is refused, as is a
// self-signed leaf without the trust control.
func TestRelayProbeTrustSelfSigned(t *testing.T) {
	other := newRelayProbeTestCert(t, "127.0.0.1")

	t.Run("naming the host", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeRelayProbeFile(t, bundle, other.caPEM)
		redirectRelayProbeRoots(t, bundle, "")

		leaf, err := SelfSignedLeaf(LeafOptions{Hosts: []string{"127.0.0.1"}})
		if err != nil {
			t.Fatalf("node: SelfSignedLeaf: %v", err)
		}
		addr := startRelayProbeSelfSigned(t, leaf)

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:            addr,
			TrustSelfSigned: true,
			Timeout:         5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
		if !result.LeafSelfSigned {
			t.Error("a self-signed leaf was not reported as self-signed")
		}
		if len(result.LeafHosts) != 1 || result.LeafHosts[0] != "127.0.0.1" {
			t.Errorf("leaf hosts = %v, want [127.0.0.1]", result.LeafHosts)
		}
		if result.Answer != "ok" {
			t.Errorf("answer = %q, want ok", result.Answer)
		}
	})

	t.Run("naming the server name", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeRelayProbeFile(t, bundle, other.caPEM)
		redirectRelayProbeRoots(t, bundle, "")

		leaf, err := SelfSignedLeaf(LeafOptions{Hosts: []string{"relay.example.test"}})
		if err != nil {
			t.Fatalf("node: SelfSignedLeaf: %v", err)
		}
		addr := startRelayProbeSelfSigned(t, leaf)

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:            addr,
			ServerName:      "relay.example.test",
			TrustSelfSigned: true,
			Timeout:         5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
	})

	t.Run("naming another host", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeRelayProbeFile(t, bundle, other.caPEM)
		redirectRelayProbeRoots(t, bundle, "")

		leaf, err := SelfSignedLeaf(LeafOptions{Hosts: []string{"elsewhere.test"}})
		if err != nil {
			t.Fatalf("node: SelfSignedLeaf: %v", err)
		}
		addr := startRelayProbeSelfSigned(t, leaf)

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:            addr,
			TrustSelfSigned: true,
			Timeout:         5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("a self-signed leaf naming another host was accepted")
		}
	})

	t.Run("expired", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeRelayProbeFile(t, bundle, other.caPEM)
		redirectRelayProbeRoots(t, bundle, "")

		now := time.Now()
		leaf, err := SelfSignedLeaf(LeafOptions{
			Hosts:     []string{"127.0.0.1"},
			NotBefore: now.Add(-2 * time.Hour),
			NotAfter:  now.Add(-time.Hour),
		})
		if err != nil {
			t.Fatalf("node: SelfSignedLeaf: %v", err)
		}
		addr := startRelayProbeSelfSigned(t, leaf)

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:            addr,
			TrustSelfSigned: true,
			Timeout:         5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("an expired self-signed leaf was accepted")
		}
	})

	t.Run("signature does not verify", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeRelayProbeFile(t, bundle, other.caPEM)
		redirectRelayProbeRoots(t, bundle, "")

		leaf, err := SelfSignedLeaf(LeafOptions{Hosts: []string{"127.0.0.1"}})
		if err != nil {
			t.Fatalf("node: SelfSignedLeaf: %v", err)
		}
		addr := startRelayProbeWithCert(t, corruptRelayProbeLeaf(t, leaf))

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:            addr,
			TrustSelfSigned: true,
			Timeout:         5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("a self-signed leaf whose signature does not verify was accepted")
		}
	})

	t.Run("without the trust control", func(t *testing.T) {
		leaf, err := SelfSignedLeaf(LeafOptions{Hosts: []string{"127.0.0.1"}})
		if err != nil {
			t.Fatalf("node: SelfSignedLeaf: %v", err)
		}
		addr := startRelayProbeSelfSigned(t, leaf)

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: other.caPEM,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("a self-signed leaf was accepted without the trust control")
		}
	})
}

// corruptRelayProbeLeaf flips a bit in the leaf's signature and returns it with
// the matching private key, so the handshake completes but the self-signature
// no longer verifies.
func corruptRelayProbeLeaf(t *testing.T, leaf Leaf) tls.Certificate {
	t.Helper()
	block, _ := pem.Decode(leaf.CertPEM)
	if block == nil {
		t.Fatal("node: the self-signed leaf is not PEM")
	}
	der := append([]byte(nil), block.Bytes...)
	der[len(der)-1] ^= 0xff
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("node: parsing the corrupted leaf: %v", err)
	}
	keyBlock, _ := pem.Decode(leaf.KeyPEM)
	key, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
	if err != nil {
		t.Fatalf("node: parsing the leaf key: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: parsed}
}

// TestRelayProbeWithoutASystemBundle checks a probe on a host with no system
// bundle file, as macOS is: with the self-signed control it verifies a
// self-signed relay, and without the control it reports the verification
// failure as its handshake error instead of failing before the dial.
func TestRelayProbeWithoutASystemBundle(t *testing.T) {
	leaf, err := SelfSignedLeaf(LeafOptions{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatalf("node: SelfSignedLeaf: %v", err)
	}
	addr := startRelayProbeSelfSigned(t, leaf)
	redirectRelayProbeRoots(t, "", "")

	t.Run("self-signed control", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:            addr,
			TrustSelfSigned: true,
			Timeout:         5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
	})

	t.Run("without the control", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:    addr,
			Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("a self-signed relay was verified without the self-signed control")
		}
	})
}

// TestRelayProbeNoALPN checks that NoALPN offers nothing and that the probe
// otherwise offers http/1.1.
func TestRelayProbeNoALPN(t *testing.T) {
	addr, caPEM, _ := startRelayProbeCA(t)

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: caPEM,
		NoALPN:     true,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay with NoALPN: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	if result.ALPN != "" {
		t.Errorf("ALPN = %q, want none", result.ALPN)
	}
}

// TestRelayProbeReportsLeafSHA256 checks that the probe reports the SHA-256 of
// the certificate the relay actually served, so a test can tell whether a
// restart kept the same certificate or changed it.
func TestRelayProbeReportsLeafSHA256(t *testing.T) {
	addr, caPEM, leaf := startRelayProbeCA(t)

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: caPEM,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	sum := sha256.Sum256(leaf.Raw)
	if want := hex.EncodeToString(sum[:]); result.LeafSHA256 != want {
		t.Errorf("leaf SHA-256 = %q, want %q", result.LeafSHA256, want)
	}
}

// TestRelayProbeOffersChosenALPN checks that ALPN offers the listed protocols in
// order and reports the protocol the relay actually negotiated.
func TestRelayProbeOffersChosenALPN(t *testing.T) {
	addr, caPEM, _ := startRelayProbeCA(t)

	t.Run("a shared protocol", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: caPEM,
			ALPN:       []string{"h2", "http/1.1"},
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
		if result.ALPN != "http/1.1" {
			t.Errorf("ALPN = %q, want http/1.1 (the relay's protocol)", result.ALPN)
		}
	})

	t.Run("no shared protocol", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: caPEM,
			ALPN:       []string{"h2"},
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" && result.ALPN == "h2" {
			t.Errorf("the relay negotiated h2, which it does not offer (ALPN %q)", result.ALPN)
		}
		if result.ALPN != "" && result.ALPN != "http/1.1" {
			t.Errorf("ALPN = %q, want none or http/1.1", result.ALPN)
		}
	})
}

// TestRelayProbeMe checks that a key without a dial sends GET /v2/me and
// reports the relay user, key id and address, and that an error answer reports
// its code, status and retry advice.
func TestRelayProbeMe(t *testing.T) {
	addr, caPEM, _ := startRelayProbeCA(t)

	t.Run("ok", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: caPEM,
			APIKey:     faultyKeyA,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
		if result.Answer != "ok" || result.Status != 200 {
			t.Errorf("answer = %q status %d, want ok 200", result.Answer, result.Status)
		}
		if result.User != "faulty" {
			t.Errorf("user = %q, want faulty", result.User)
		}
		if want := faultyKeyA[4:12]; result.KeyID != want {
			t.Errorf("key id = %q, want %q", result.KeyID, want)
		}
		if result.Address != addr {
			t.Errorf("address = %q, want %q", result.Address, addr)
		}
	})

	t.Run("error answer", func(t *testing.T) {
		relay, caPEM, _ := startRelayProbeCAWithRelay(t)
		if err := relay.Refuse("me", FaultyRefusal{Code: "rate_limited", RetryAfter: 3 * time.Second}); err != nil {
			t.Fatalf("node: Refuse: %v", err)
		}

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       relay.Addr(),
			RootCAsPEM: caPEM,
			APIKey:     faultyKeyA,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.Answer != "rate_limited" {
			t.Errorf("answer = %q, want rate_limited", result.Answer)
		}
		if result.Status != 429 {
			t.Errorf("status = %d, want 429", result.Status)
		}
		if result.RetryAfter != 3*time.Second {
			t.Errorf("retry after = %s, want 3s", result.RetryAfter)
		}
	})
}

// TestRelayProbeMeLimits checks that the probe reports the limits GET /v2/me
// answered, field for field: it reads the same answer with a plain TLS client
// and compares the decoded limits.
func TestRelayProbeMeLimits(t *testing.T) {
	relay, caPEM, _ := startRelayProbeCAWithRelay(t)
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("node: appending the test authority")
	}
	ft := newFaultyRelayTest(t, relay, &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: "127.0.0.1",
		NextProtos: []string{"http/1.1"},
	})
	_, body := ft.must("GET", relayproto.PathMe, faultyKeyA, nil)
	answer, err := relayproto.DecodeMe(body)
	if err != nil {
		t.Fatalf("node: decoding the GET /v2/me answer: %v", err)
	}

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       relay.Addr(),
		RootCAsPEM: caPEM,
		APIKey:     faultyKeyA,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.Answer != "ok" {
		t.Fatalf("answer = %q, want ok", result.Answer)
	}
	if result.Limits != answer.Limits {
		t.Fatalf("probe limits = %+v, want the GET /v2/me answer %+v", result.Limits, answer.Limits)
	}
}

// TestRelayProbeDial checks that a key with a dial id sends POST /v2/dials
// naming it and reports the dial answer.
func TestRelayProbeDial(t *testing.T) {
	addr, caPEM, _ := startRelayProbeCA(t)

	t.Run("target not registered", func(t *testing.T) {
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: caPEM,
			APIKey:     faultyKeyB,
			DialID:     faultyIDOther,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.Answer != string(relayproto.CodeTargetNotRegistered) {
			t.Errorf("answer = %q, want %s", result.Answer, relayproto.CodeTargetNotRegistered)
		}
		if result.Status != 404 {
			t.Errorf("status = %d, want 404", result.Status)
		}
	})

	t.Run("accepted", func(t *testing.T) {
		ca, err := NewTestCA()
		if err != nil {
			t.Fatalf("node: NewTestCA: %v", err)
		}
		issued, err := ca.Issue(LeafOptions{Hosts: []string{"127.0.0.1"}})
		if err != nil {
			t.Fatalf("node: Issue: %v", err)
		}
		cert, err := tls.X509KeyPair(issued.CertPEM, issued.KeyPEM)
		if err != nil {
			t.Fatalf("node: parsing the relay certificate: %v", err)
		}
		relay := startFaultyRelayWith(t, FaultyRelaySpec{Listen: "127.0.0.1:0", Cert: cert})
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(ca.CertPEM())
		ft := newFaultyRelayTest(t, relay, &tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    pool,
			ServerName: "127.0.0.1",
			NextProtos: []string{"http/1.1"},
		})

		target := ft.register(faultyKeyA, faultyID)
		decodeFaultyEvent(t, target.next(t, 5*time.Second), relayproto.EventRegistered)

		type outcome struct {
			result RelayProbeResult
			err    error
		}
		done := make(chan outcome, 1)
		go func() {
			result, err := ProbeRelay(context.Background(), RelayProbeSpec{
				Addr:       relay.Addr(),
				RootCAsPEM: ca.CertPEM(),
				APIKey:     faultyKeyB,
				DialID:     faultyID,
				Timeout:    10 * time.Second,
			})
			done <- outcome{result: result, err: err}
		}()

		var dialEvent relayproto.Dial
		select {
		case ev, ok := <-target.events:
			if !ok {
				t.Fatal("node: the registration stream ended before a dial event")
			}
			dialEvent = decodeFaultyEvent(t, ev, relayproto.EventDial).(relayproto.Dial)
		case got := <-done:
			if got.err != nil {
				t.Fatalf("ProbeRelay: %v", got.err)
			}
			t.Fatalf("the probe answered %+v without a dial event", got.result)
		case <-time.After(10 * time.Second):
			t.Fatal("node: timed out waiting for the dial event")
		}
		ft.accept(faultyKeyA, dialEvent.DialID)

		got := <-done
		if got.err != nil {
			t.Fatalf("ProbeRelay: %v", got.err)
		}
		if got.result.Answer != "ok" || got.result.Status != 200 {
			t.Errorf("answer = %q status %d, want ok 200", got.result.Answer, got.result.Status)
		}
		if got.result.Address != relay.Addr() {
			t.Errorf("address = %q, want %q", got.result.Address, relay.Addr())
		}
	})
}

// TestRelayProbeAnswers checks the answers that are not a decoded body: a
// closed connection, a timeout and an answer that does not decode.
func TestRelayProbeAnswers(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")

	t.Run("closed", func(t *testing.T) {
		addr := serveRelayProbeTLS(t, &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{cert.cert},
			NextProtos:   []string{"http/1.1"},
		}, nil)
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: cert.caPEM,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
		if result.Answer != "closed" {
			t.Errorf("answer = %q, want closed", result.Answer)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		block := make(chan struct{})
		t.Cleanup(func() { close(block) })
		addr := serveRelayProbeTLS(t, &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{cert.cert},
			NextProtos:   []string{"http/1.1"},
		}, func(*tls.Conn) { <-block })
		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       addr,
			RootCAsPEM: cert.caPEM,
			Timeout:    500 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
		if result.Answer != "timeout" {
			t.Errorf("answer = %q, want timeout", result.Answer)
		}
	})

	t.Run("does not decode", func(t *testing.T) {
		relay, caPEM, _ := startRelayProbeCAWithRelay(t)
		// A redirect answers with no body, which is not an error object.
		if err := relay.Redirect("info", "/v2/info"); err != nil {
			t.Fatalf("node: Redirect: %v", err)
		}

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:       relay.Addr(),
			RootCAsPEM: caPEM,
			Timeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.Answer != "bad answer" {
			t.Errorf("answer = %q, want bad answer", result.Answer)
		}
		if result.Status != 307 {
			t.Errorf("status = %d, want 307", result.Status)
		}
	})
}

// TestAgentRelayProbeUsesItsOwnTrustDir checks that the agent's probe trusts
// the directory its child processes get and does not verify without it.
func TestAgentRelayProbeUsesItsOwnTrustDir(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
	}, nil)

	trustDir := t.TempDir()
	writeRelayProbeFile(t, filepath.Join(trustDir, "test-ca.crt"), cert.caPEM)

	probe := func(t *testing.T, extra map[string]string, wantVerified bool) {
		t.Helper()
		tb := NewTB("relay-probe", t.TempDir())
		agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: extra}, os.Args[0], t.TempDir())
		t.Cleanup(func() { _ = agent.Close() })

		result, err := agent.ProbeRelay(RelayProbeSpec{Addr: addr, Timeout: 5 * time.Second})
		verified := err == nil && result.HandshakeErr == ""
		if verified != wantVerified {
			t.Fatalf("verified = %v (err %v, handshake error %q), want %v", verified, err, result.HandshakeErr, wantVerified)
		}
	}

	probe(t, map[string]string{"SSL_CERT_DIR": trustDir}, true)
	probe(t, map[string]string{"SSL_CERT_DIR": t.TempDir()}, false)
}

// TestAgentRelayProbeRejectsTimeoutAboveItsBound checks that the agent refuses
// a probe whose timeout its own bound would cut short instead of answering
// "timeout" early.
func TestAgentRelayProbeRejectsTimeoutAboveItsBound(t *testing.T) {
	tb := NewTB("relay-probe", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir()}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	_, err := agent.ProbeRelay(RelayProbeSpec{
		Addr:    "127.0.0.1:1",
		Timeout: agentCallTimeout + time.Second,
	})
	if err == nil {
		t.Fatal("ProbeRelay accepted a timeout above the agent's bound")
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("ProbeRelay error = %v, want it to say the timeout exceeds the agent's bound", err)
	}
}
