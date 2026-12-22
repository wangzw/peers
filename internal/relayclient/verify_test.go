package relayclient

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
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

// selfSignedTLS creates a self-signed server certificate for ips with the key
// that serves it.
func selfSignedTLS(t testing.TB, ips []net.IP) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("verify: generate the self-signed key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(5),
		Subject:               pkix.Name{CommonName: "verify test relay"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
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
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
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
	return fmt.Sprintf("the relay presents a self-signed certificate; if this relay is yours, trust it with peers relay change %s --trust-self-signed, or set relays.%s.trust_self_signed: true in relays.yaml", name, name)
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
			err := verifyRelayCertificate(tt.certs, "home", tt.host, tt.trust, ca.roots, EntryFromConfigFile, "")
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
		err := verifyRelayCertificate([]*x509.Certificate{leaf}, "home", "relay.test", trust, nil, EntryFromConfigFile, "")
		if err == nil {
			t.Fatalf("control %v accepted a self-signed certificate naming another host", trust)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("control %v sentence = %q, carries the certificate's text", trust, err.Error())
		}
	}
}

// selfSignedStartupSentence is the self-signed refusal for entries that came
// from startup options.
const selfSignedStartupSentence = "the relay presents a self-signed certificate; if this relay is yours, add trust_self_signed=true to its --relay option in the session's MCP server configuration and restart the session" + replacementEnd

// TestVerifyRelayCertificateSelfSignedSentence checks the self-signed refusal
// in both forms and that the startup-option form names no configuration file.
func TestVerifyRelayCertificateSelfSignedSentence(t *testing.T) {
	now := time.Now()
	leaf := selfSigned(t, []string{"relay.test"}, nil, now.Add(-time.Hour), now.Add(time.Hour))
	tests := []struct {
		name   string
		source EntrySource
		want   string
	}{
		{"config file", EntryFromConfigFile, selfSignedSentence("home")},
		{"startup option", EntryFromStartupOption, selfSignedStartupSentence},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := verifyRelayCertificate([]*x509.Certificate{leaf}, "home", "relay.test", false, nil, tt.source, "")
			if err == nil {
				t.Fatal("the self-signed leaf was accepted")
			}
			if got := err.Error(); got != tt.want {
				t.Errorf("sentence = %q, want %q", got, tt.want)
			}
			if tt.source == EntryFromStartupOption {
				for _, forbidden := range []string{"peers relay", "relays.", "configuration file"} {
					if strings.Contains(err.Error(), forbidden) {
						t.Errorf("startup-option sentence %q contains %q", err.Error(), forbidden)
					}
				}
			}
		})
	}
}

// TestVerifyRelayCertificateSelfSignedPersistDir checks the self-signed
// refusal for startup options with a persistence directory, which ends by
// naming the between-sessions change command.
func TestVerifyRelayCertificateSelfSignedPersistDir(t *testing.T) {
	now := time.Now()
	leaf := selfSigned(t, []string{"relay.test"}, nil, now.Add(-time.Hour), now.Add(time.Hour))
	err := verifyRelayCertificate([]*x509.Certificate{leaf}, "home", "relay.test", false, nil, EntryFromStartupOption, "/checkout/persist")
	if err == nil {
		t.Fatal("the self-signed leaf was accepted")
	}
	want := "the relay presents a self-signed certificate; if this relay is yours, add trust_self_signed=true to its --relay option in the session's MCP server configuration and restart the session; between sessions, peers relay change home --dir /checkout/persist changes the stored entry"
	if got := err.Error(); got != want {
		t.Errorf("sentence = %q, want %q", got, want)
	}
}

// TestSelfSignedRefusalShowsTheStartupOption checks that a client whose entries
// came from startup options shows the startup-option self-signed remedy in the
// status detail, and that the zero value keeps the configuration-file remedy.
func TestSelfSignedRefusalShowsTheStartupOption(t *testing.T) {
	tests := []struct {
		name   string
		source EntrySource
		want   string
	}{
		{"startup option", EntryFromStartupOption, selfSignedStartupSentence},
		{"config file", EntryFromConfigFile, selfSignedSentence("home")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := relaytest.New(t, relaytest.Options{SelfSigned: true})
			identity := relaytest.NewIdentity(t)
			entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
			c := newTestClientWithSource(t, r, entry, identity, nil, tt.source)
			c.Start()
			waitFor(t, 5*time.Second, "the certificate refusal", func() bool {
				states := c.States()
				return len(states) == 1 && strings.Contains(states[0].Detail, "relay certificate could not be verified")
			})
			if detail := c.States()[0].Detail; !strings.Contains(detail, tt.want) {
				t.Errorf("detail = %q, want %q", detail, tt.want)
			}
		})
	}
}
