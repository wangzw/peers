package node

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"strings"
	"testing"
	"time"
)

// TestNewTestCAIsCertificateAuthority checks that the authority is an ECDSA
// P-256 CA allowed to sign certificates, valid from one minute ago for 24 hours.
func TestNewTestCAIsCertificateAuthority(t *testing.T) {
	before := time.Now()
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("NewTestCA: %v", err)
	}
	after := time.Now()

	cert := parseCertPEM(t, ca.CertPEM())
	if !cert.IsCA {
		t.Fatal("the authority certificate is not a CA")
	}
	if !cert.BasicConstraintsValid {
		t.Fatal("the authority certificate has no basic constraints")
	}
	if cert.KeyUsage&x509.KeyUsageCertSign == 0 {
		t.Fatal("the authority certificate lacks the cert sign key usage")
	}
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok {
		t.Fatalf("the authority public key is %T, want ECDSA", cert.PublicKey)
	}
	if pub.Curve != elliptic.P256() {
		t.Fatalf("the authority curve is %v, want P-256", pub.Curve)
	}
	if cert.NotBefore.Before(before.Add(-2*time.Minute)) || cert.NotBefore.After(after) {
		t.Fatalf("NotBefore = %v, want about one minute before construction", cert.NotBefore)
	}
	if cert.NotAfter.Before(before.Add(23*time.Hour)) || cert.NotAfter.After(after.Add(25*time.Hour)) {
		t.Fatalf("NotAfter = %v, want about 24 hours after construction", cert.NotAfter)
	}
}

// TestTestCAIssuesVerifiableLeaf checks that a leaf loads with its key, verifies
// against the authority for each of its names, and fails for another name.
func TestTestCAIssuesVerifiableLeaf(t *testing.T) {
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("NewTestCA: %v", err)
	}
	leaf, err := ca.Issue(LeafOptions{Hosts: []string{"192.0.2.10", "relay1.peers.test"}})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	pair, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatalf("tls.X509KeyPair: %v", err)
	}
	if len(pair.Certificate) != 1 {
		t.Fatalf("the leaf PEM holds %d certificates, want the leaf alone", len(pair.Certificate))
	}
	if block, _ := pem.Decode(leaf.KeyPEM); block == nil || block.Type != "PRIVATE KEY" {
		t.Fatalf("the key PEM is not a PKCS #8 PRIVATE KEY block")
	}

	cert := parseDerCert(t, pair.Certificate[0])
	hasServerAuth, hasClientAuth := false, false
	for _, usage := range cert.ExtKeyUsage {
		switch usage {
		case x509.ExtKeyUsageServerAuth:
			hasServerAuth = true
		case x509.ExtKeyUsageClientAuth:
			hasClientAuth = true
		}
	}
	if !hasServerAuth || !hasClientAuth {
		t.Fatalf("ExtKeyUsage = %v, want server and client auth", cert.ExtKeyUsage)
	}

	roots := poolOf(t, ca.CertPEM())
	for _, name := range []string{"192.0.2.10", "relay1.peers.test"} {
		if _, err := cert.Verify(x509.VerifyOptions{Roots: roots, DNSName: name}); err != nil {
			t.Fatalf("verifying for %q: %v", name, err)
		}
	}
	if _, err := cert.Verify(x509.VerifyOptions{Roots: roots, DNSName: "other.peers.test"}); err == nil {
		t.Fatal("the leaf verified for a name it does not carry")
	}
}

// TestTestCARejectsAnotherAuthority checks that a leaf does not verify against
// the pool of a second authority.
func TestTestCARejectsAnotherAuthority(t *testing.T) {
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("NewTestCA: %v", err)
	}
	other, err := NewTestCA()
	if err != nil {
		t.Fatalf("NewTestCA (second): %v", err)
	}
	leaf, err := ca.Issue(LeafOptions{Hosts: []string{"relay1.peers.test"}})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	cert := parseCertPEM(t, leaf.CertPEM)
	_, err = cert.Verify(x509.VerifyOptions{Roots: poolOf(t, other.CertPEM()), DNSName: "relay1.peers.test"})
	var unknownAuth x509.UnknownAuthorityError
	if !errors.As(err, &unknownAuth) {
		t.Fatalf("verification against another authority returned %v, want an unknown authority error", err)
	}
}

// TestTestCAExpiredLeaf checks that a leaf whose NotAfter is in the past fails
// verification.
func TestTestCAExpiredLeaf(t *testing.T) {
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("NewTestCA: %v", err)
	}
	now := time.Now()
	leaf, err := ca.Issue(LeafOptions{
		Hosts:     []string{"192.0.2.10"},
		NotBefore: now.Add(-48 * time.Hour),
		NotAfter:  now.Add(-24 * time.Hour),
	})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	cert := parseCertPEM(t, leaf.CertPEM)
	_, err = cert.Verify(x509.VerifyOptions{Roots: poolOf(t, ca.CertPEM()), DNSName: "192.0.2.10"})
	var invalid x509.CertificateInvalidError
	if !errors.As(err, &invalid) || invalid.Reason != x509.Expired {
		t.Fatalf("verification returned %v, want an expired certificate error", err)
	}
}

// TestTestCALeafValidity checks the default validity of a leaf and that an
// explicit NotBefore and NotAfter are kept.
func TestTestCALeafValidity(t *testing.T) {
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("NewTestCA: %v", err)
	}

	before := time.Now()
	leaf, err := ca.Issue(LeafOptions{})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	after := time.Now()
	cert := parseCertPEM(t, leaf.CertPEM)
	if cert.NotBefore.Before(before.Add(-2*time.Minute)) || cert.NotBefore.After(after) {
		t.Fatalf("default NotBefore = %v, want about one minute before the issue", cert.NotBefore)
	}
	if cert.NotAfter.Before(before.Add(23*time.Hour)) || cert.NotAfter.After(after.Add(25*time.Hour)) {
		t.Fatalf("default NotAfter = %v, want about 24 hours after the issue", cert.NotAfter)
	}

	notBefore := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	notAfter := notBefore.Add(30 * time.Minute)
	leaf, err = ca.Issue(LeafOptions{Hosts: []string{"relay1.peers.test"}, NotBefore: notBefore, NotAfter: notAfter})
	if err != nil {
		t.Fatalf("Issue with explicit validity: %v", err)
	}
	cert = parseCertPEM(t, leaf.CertPEM)
	if !cert.NotBefore.Equal(notBefore) || !cert.NotAfter.Equal(notAfter) {
		t.Fatalf("validity = %v to %v, want %v to %v", cert.NotBefore, cert.NotAfter, notBefore, notAfter)
	}
}

// TestSPKIFingerprint checks that the fingerprint is the SHA-256 of the leaf's
// SubjectPublicKeyInfo, that Issue reports the same value, and that leaves with
// different keys differ.
func TestSPKIFingerprint(t *testing.T) {
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("NewTestCA: %v", err)
	}
	first, err := ca.Issue(LeafOptions{Hosts: []string{"relay1.peers.test"}})
	if err != nil {
		t.Fatalf("Issue (first): %v", err)
	}
	second, err := ca.Issue(LeafOptions{Hosts: []string{"relay1.peers.test"}})
	if err != nil {
		t.Fatalf("Issue (second): %v", err)
	}

	cert := parseCertPEM(t, first.CertPEM)
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	want := hex.EncodeToString(sum[:])
	if len(want) != 64 || strings.ToLower(want) != want {
		t.Fatalf("computed fingerprint %q is not 64 lowercase hex digits", want)
	}
	if got := SPKIFingerprint(cert); got != want {
		t.Fatalf("SPKIFingerprint = %q, want %q", got, want)
	}
	if first.Fingerprint != want {
		t.Fatalf("Leaf.Fingerprint = %q, want %q", first.Fingerprint, want)
	}
	if first.Fingerprint == second.Fingerprint {
		t.Fatalf("two leaves with different keys share fingerprint %q", first.Fingerprint)
	}
}

// TestSelfSignedLeaf checks that SelfSignedLeaf issues a leaf signed by its own
// key, naming its hosts within the stated validity, with its fingerprint.
func TestSelfSignedLeaf(t *testing.T) {
	notBefore := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	notAfter := notBefore.Add(30 * time.Minute)
	leaf, err := SelfSignedLeaf(LeafOptions{
		Hosts:     []string{"192.0.2.10", "relay1.peers.test"},
		NotBefore: notBefore,
		NotAfter:  notAfter,
	})
	if err != nil {
		t.Fatalf("SelfSignedLeaf: %v", err)
	}
	pair, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatalf("tls.X509KeyPair: %v", err)
	}
	cert := parseDerCert(t, pair.Certificate[0])
	if !bytes.Equal(cert.RawSubject, cert.RawIssuer) {
		t.Fatal("the leaf is not self-issued")
	}
	if err := cert.CheckSignature(cert.SignatureAlgorithm, cert.RawTBSCertificate, cert.Signature); err != nil {
		t.Fatalf("the leaf's signature does not verify with its own key: %v", err)
	}
	for _, name := range []string{"192.0.2.10", "relay1.peers.test"} {
		if err := cert.VerifyHostname(name); err != nil {
			t.Errorf("the leaf does not name %q: %v", name, err)
		}
	}
	if !cert.NotBefore.Equal(notBefore) || !cert.NotAfter.Equal(notAfter) {
		t.Errorf("validity = %v to %v, want %v to %v", cert.NotBefore, cert.NotAfter, notBefore, notAfter)
	}
	if got := SPKIFingerprint(cert); leaf.Fingerprint != got {
		t.Errorf("Leaf.Fingerprint = %q, want %q", leaf.Fingerprint, got)
	}

	current, err := SelfSignedLeaf(LeafOptions{Hosts: []string{"relay1.peers.test"}})
	if err != nil {
		t.Fatalf("SelfSignedLeaf with the default validity: %v", err)
	}
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("NewTestCA: %v", err)
	}
	_, err = parseCertPEM(t, current.CertPEM).Verify(x509.VerifyOptions{Roots: poolOf(t, ca.CertPEM()), DNSName: "relay1.peers.test"})
	var unknownAuth x509.UnknownAuthorityError
	if !errors.As(err, &unknownAuth) {
		t.Fatalf("verification against an authority returned %v, want an unknown authority error", err)
	}
}

// parseCertPEM decodes the first certificate in a PEM blob.
func parseCertPEM(t *testing.T, data []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatal("no PEM block to decode")
	}
	return parseDerCert(t, block.Bytes)
}

func parseDerCert(t *testing.T, der []byte) *x509.Certificate {
	t.Helper()
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing certificate: %v", err)
	}
	return cert
}

func poolOf(t *testing.T, pemData []byte) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		t.Fatal("the PEM holds no certificate")
	}
	return pool
}
