package relayclient

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/relayaddr"
)

// verifyCA is a test authority with its key and the pool that trusts it.
type verifyCA struct {
	cert  *x509.Certificate
	key   *ecdsa.PrivateKey
	roots *x509.CertPool
}

func newVerifyCA(t testing.TB) *verifyCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("verify: generate the CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "verify test CA"},
		NotBefore:             time.Now().Add(-24 * time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("verify: create the CA certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("verify: parse the CA certificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &verifyCA{cert: cert, key: key, roots: pool}
}

// leaf creates a certificate for dns and ips, valid from notBefore to notAfter,
// signed by the authority.
func (ca *verifyCA) leaf(t testing.TB, dns []string, ips []net.IP, notBefore, notAfter time.Time) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("verify: generate the leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "verify test relay"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		DNSNames:              dns,
		IPAddresses:           ips,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("verify: create the leaf certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("verify: parse the leaf certificate: %v", err)
	}
	return leaf
}

// leafWithUsage creates a certificate for dns issued by the authority with the
// given extended key usages.
func (ca *verifyCA) leafWithUsage(t testing.TB, dns []string, usage []x509.ExtKeyUsage, notBefore, notAfter time.Time) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("verify: generate the leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(4),
		Subject:               pkix.Name{CommonName: "verify test relay"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		DNSNames:              dns,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           usage,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("verify: create the leaf certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("verify: parse the leaf certificate: %v", err)
	}
	return leaf
}

// selfSigned creates a leaf signed by its own key.
func selfSigned(t testing.TB, dns []string, ips []net.IP, notBefore, notAfter time.Time) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("verify: generate the self-signed key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               pkix.Name{CommonName: "verify test relay"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		DNSNames:              dns,
		IPAddresses:           ips,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("verify: create the self-signed certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("verify: parse the self-signed certificate: %v", err)
	}
	return leaf
}

// tamperSignature flips one byte of the certificate's signature, so it stays
// self-issued but its signature no longer verifies.
func tamperSignature(t testing.TB, leaf *x509.Certificate) *x509.Certificate {
	t.Helper()
	leaf.Signature = append([]byte(nil), leaf.Signature...)
	leaf.Signature[0] ^= 0xff
	return leaf
}

func selfSignedSentence(name string) string {
	return fmt.Sprintf("the relay presents a self-signed certificate; if this relay is yours, trust it with peers config relay change %s --trust-self-signed, or set relays.%s.trust_self_signed: true in the configuration file", name, name)
}

// TestVerifyRelayCertificateSentences checks every row of the fixed-sentence
// table and the cases that are accepted.
func TestVerifyRelayCertificateSentences(t *testing.T) {
	now := time.Now()
	ca := newVerifyCA(t)
	other := newVerifyCA(t)
	valid := []time.Time{now.Add(-time.Hour), now.Add(time.Hour)}
	past := []time.Time{now.Add(-2 * time.Hour), now.Add(-time.Hour)}
	future := []time.Time{now.Add(time.Hour), now.Add(2 * time.Hour)}

	trusted := ca.leaf(t, []string{"relay.test"}, nil, valid[0], valid[1])
	expired := ca.leaf(t, []string{"relay.test"}, nil, past[0], past[1])
	notYet := ca.leaf(t, []string{"relay.test"}, nil, future[0], future[1])
	wrongName := ca.leaf(t, []string{"other.test"}, nil, valid[0], valid[1])
	untrusted := other.leaf(t, []string{"relay.test"}, nil, valid[0], valid[1])
	clientOnly := ca.leafWithUsage(t, []string{"relay.test"}, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, valid[0], valid[1])
	selfOK := selfSigned(t, []string{"relay.test"}, nil, valid[0], valid[1])
	selfOther := selfSigned(t, []string{"other.test"}, nil, valid[0], valid[1])
	selfOtherExpired := selfSigned(t, []string{"other.test"}, nil, past[0], past[1])
	selfExpired := selfSigned(t, []string{"relay.test"}, nil, past[0], past[1])
	selfFuture := selfSigned(t, []string{"relay.test"}, nil, future[0], future[1])
	selfIP := selfSigned(t, nil, []net.IP{net.ParseIP("127.0.0.1")}, valid[0], valid[1])
	selfOtherIP := selfSigned(t, nil, []net.IP{net.ParseIP("127.0.0.2")}, valid[0], valid[1])
	selfBadSignature := tamperSignature(t, selfSigned(t, []string{"relay.test"}, nil, valid[0], valid[1]))

	tests := []struct {
		name    string
		certs   []*x509.Certificate
		host    string
		trust   bool
		want    string
		wantNil bool
	}{
		{"trusted chain", []*x509.Certificate{trusted}, "relay.test", false, "", true},
		{"trusted chain with the control on", []*x509.Certificate{trusted}, "relay.test", true, "", true},
		{"unknown authority", []*x509.Certificate{untrusted}, "relay.test", false, "the certificate is signed by an untrusted authority", false},
		{"unknown authority with the control on", []*x509.Certificate{untrusted}, "relay.test", true, "the certificate is signed by an untrusted authority", false},
		{"signed by a trusted authority for another purpose", []*x509.Certificate{clientOnly}, "relay.test", false, "the certificate could not be verified", false},
		{"name mismatch", []*x509.Certificate{wrongName}, "relay.test", false, "the certificate does not name this host", false},
		{"expired", []*x509.Certificate{expired}, "relay.test", false, "the certificate has expired or is not yet valid", false},
		{"not yet valid", []*x509.Certificate{notYet}, "relay.test", false, "the certificate has expired or is not yet valid", false},
		{"self-signed with the control off", []*x509.Certificate{selfOK}, "relay.test", false, selfSignedSentence("home"), false},
		{"self-signed with the control on", []*x509.Certificate{selfOK}, "relay.test", true, "", true},
		{"self-signed naming another host", []*x509.Certificate{selfOther}, "relay.test", true, "the relay's self-signed certificate does not name this host", false},
		{"self-signed naming another host and expired", []*x509.Certificate{selfOtherExpired}, "relay.test", true, "the relay's self-signed certificate does not name this host", false},
		{"self-signed expired", []*x509.Certificate{selfExpired}, "relay.test", true, "the relay's self-signed certificate has expired or is not yet valid", false},
		{"self-signed not yet valid", []*x509.Certificate{selfFuture}, "relay.test", true, "the relay's self-signed certificate has expired or is not yet valid", false},
		{"self-signed for an IP address", []*x509.Certificate{selfIP}, "127.0.0.1", true, "", true},
		{"self-signed for another IP address", []*x509.Certificate{selfOtherIP}, "127.0.0.1", true, "the relay's self-signed certificate does not name this host", false},
		{"self-issued with a bad signature", []*x509.Certificate{selfBadSignature}, "relay.test", true, "the certificate is signed by an untrusted authority", false},
		{"no certificate", nil, "relay.test", false, "the certificate could not be verified", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := verifyRelayCertificate(tt.certs, "home", tt.host, tt.trust, ca.roots)
			if tt.wantNil {
				if err != nil {
					t.Fatalf("verifyRelayCertificate = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatal("verifyRelayCertificate accepted the certificate")
			}
			if got := err.Error(); got != tt.want {
				t.Errorf("sentence = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestVerifyRelayCertificateSentenceHidesCertificateText checks that no fixed
// sentence carries a name or string the certificate supplies.
func TestVerifyRelayCertificateSentenceHidesCertificateText(t *testing.T) {
	now := time.Now()
	const secret = "not-in-the-sentence"
	leaf := selfSigned(t, []string{secret + ".test"}, nil, now.Add(-time.Hour), now.Add(time.Hour))
	leaf.Subject.CommonName = secret
	leaf.Subject.Organization = []string{secret}

	for _, trust := range []bool{false, true} {
		err := verifyRelayCertificate([]*x509.Certificate{leaf}, "home", "relay.test", trust, nil)
		if err == nil {
			t.Fatalf("control %v accepted a self-signed certificate naming another host", trust)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("control %v sentence = %q, carries the certificate's text", trust, err.Error())
		}
	}
}

// TestLegSelfSignedRefusedWithoutTheControl checks that the handshake is
// aborted before the ClientHello when a self-signed certificate meets a control
// that is off.
func TestLegSelfSignedRefusedWithoutTheControl(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	e := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: "leg-secret-key"}
	clock := linktest.NewFakeClock(time.Now())

	l, err := dialLeg(context.Background(), newLegSpec(e, r.RootCAs(), 5*time.Second, clock.AfterFunc))
	if err == nil {
		_ = l.Close()
		t.Fatal("dialLeg accepted a self-signed certificate with the control off")
	}
	failure := legReasonOf(t, err)
	if failure.Reason != CertificateUnverified {
		t.Errorf("Reason = %v, want CertificateUnverified", failure.Reason)
	}
	want := "relay certificate could not be verified: relay home (" + r.Addr() + "): " + selfSignedSentence("home")
	if got := failure.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	legs := r.WaitLegs(t, 1)
	if legs[0].Kind != relaytest.KindNone || legs[0].APIKey != "" {
		t.Errorf("the relay recorded %+v, want no ClientHello and no key", legs[0])
	}
}

// TestClientSelfSignedControlOnRegisters checks that the control accepts a
// self-signed certificate, and that a new certificate after a renewal is
// accepted without any configuration change.
func TestClientSelfSignedControlOnRegisters(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true, Keys: []string{"k1"}})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: "k1", Register: true, TrustSelfSigned: true}
	settings := newFakeSettings(entry)
	c, clock, identity := regNewRelayClient(t, r, settings, nil)
	id, err := relayaddr.ID(r.Addr(), identity.Fingerprint())
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	c.Start()
	regWaitFor(t, "the first registration", func() bool { return r.Registered(id) })
	before := len(r.Legs())

	r.RenewSelfSignedCertificate(t)
	regWaitFor(t, "the first registration to drop", func() bool { return !r.Registered(id) })
	regWaitFailures(t, c, "home", 1)
	clock.Advance(regNextWait(t, clock, clock.Now()))
	regWaitFor(t, "the new registration", func() bool {
		return r.Registered(id) && len(r.Legs()) > before
	})
}

// TestRegSelfSignedCertificateFailureWaitsReconnectMax checks the state, the
// detail and the wait of a self-signed failure during registration.
func TestRegSelfSignedCertificateFailureWaitsReconnectMax(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: "k1", Register: true}
	settings := newFakeSettings(entry)
	c, clock, _ := regNewRelayClient(t, r, settings, nil)
	c.Start()

	regWaitFailures(t, c, "home", 1)
	status := statusOf(t, c, "home")
	if status.State != Registering {
		t.Errorf("state = %v, want registering", status.State)
	}
	if !strings.Contains(status.Detail, "the relay presents a self-signed certificate") {
		t.Errorf("detail = %q, want the self-signed sentence", status.Detail)
	}
	regCheckWait(t, regNextWait(t, clock, time.Time{}), settings.ReconnectMax())
}
