package relay

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// selfSignedNow is the generation time the certificate tests use.
var selfSignedNow = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

// selfSignedFirst generates a pair and returns it with its notAfter.
func selfSignedFirst(t *testing.T, dir, host string) (tls.Certificate, time.Time) {
	t.Helper()
	cert, notAfter, generated, err := loadOrCreateSelfSigned(dir, host, selfSignedNow)
	if err != nil {
		t.Fatalf("load the self-signed certificate: %v", err)
	}
	if !generated {
		t.Fatal("the first call did not generate a pair")
	}
	return cert, notAfter
}

// selfSignedCheck checks the certificate fields of the decision.
func selfSignedCheck(t *testing.T, cert tls.Certificate, host string, now time.Time) {
	t.Helper()
	leaf := cert.Leaf
	if leaf == nil {
		t.Fatal("the certificate has no parsed leaf")
	}
	if leaf.Subject.CommonName != "peers relay" || leaf.Issuer.CommonName != "peers relay" {
		t.Fatalf("common names are %q and %q, want peers relay", leaf.Subject.CommonName, leaf.Issuer.CommonName)
	}
	if leaf.SerialNumber == nil || leaf.SerialNumber.Sign() <= 0 || leaf.SerialNumber.BitLen() > 128 {
		t.Fatalf("serial %v is not a positive 128-bit number", leaf.SerialNumber)
	}
	if leaf.KeyUsage != x509.KeyUsageDigitalSignature {
		t.Fatalf("key usage is %v, want digital signature", leaf.KeyUsage)
	}
	if len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth {
		t.Fatalf("extended key usage is %v, want server authentication", leaf.ExtKeyUsage)
	}
	if d := leaf.NotBefore.Sub(now.Add(-time.Hour)); d < -time.Second || d > time.Second {
		t.Fatalf("notBefore is %v, want an hour before now", leaf.NotBefore)
	}
	if !leaf.NotAfter.Equal(leaf.NotBefore.AddDate(10, 0, 0)) {
		t.Fatalf("validity ends %v, want ten years after %v", leaf.NotAfter, leaf.NotBefore)
	}
	if ip := net.ParseIP(host); ip != nil {
		if len(leaf.IPAddresses) != 1 || !leaf.IPAddresses[0].Equal(ip) || len(leaf.DNSNames) != 0 {
			t.Fatalf("names are %v and %v, want the IP address %s only", leaf.DNSNames, leaf.IPAddresses, host)
		}
	} else if len(leaf.DNSNames) != 1 || leaf.DNSNames[0] != host || len(leaf.IPAddresses) != 0 {
		t.Fatalf("names are %v and %v, want the DNS name %s only", leaf.DNSNames, leaf.IPAddresses, host)
	}
	if err := leaf.CheckSignature(leaf.SignatureAlgorithm, leaf.RawTBSCertificate, leaf.Signature); err != nil {
		t.Fatalf("the certificate is not self-signed: %v", err)
	}
	key, ok := cert.PrivateKey.(*ecdsa.PrivateKey)
	if !ok || key.Curve != elliptic.P256() {
		t.Fatalf("private key is %T, want an ECDSA P-256 key", cert.PrivateKey)
	}
}

// TestSelfSignedGeneratesPair checks the files, their modes and the certificate
// for a DNS host.
func TestSelfSignedGeneratesPair(t *testing.T) {
	dir := t.TempDir()
	cert, notAfter := selfSignedFirst(t, dir, "relay.example.test")
	selfSignedCheck(t, cert, "relay.example.test", selfSignedNow)
	if !notAfter.Equal(cert.Leaf.NotAfter) {
		t.Fatalf("returned notAfter %v differs from the certificate's %v", notAfter, cert.Leaf.NotAfter)
	}
	tlsDir := filepath.Join(dir, "tls")
	dirInfo, err := os.Stat(tlsDir)
	if err != nil {
		t.Fatalf("stat %s: %v", tlsDir, err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("tls directory mode is %04o, want 0700", perm)
	}
	for _, name := range []string{"key.pem", "cert.pem"} {
		info, err := os.Stat(filepath.Join(tlsDir, name))
		if err != nil {
			t.Fatalf("stat %s: %v", name, err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("%s mode is %04o, want 0600", name, perm)
		}
	}
}

// TestSelfSignedGeneratesIP checks the subject alternative names for an IPv4
// and an IPv6 host.
func TestSelfSignedGeneratesIP(t *testing.T) {
	for _, host := range []string{"192.0.2.10", "2001:db8::1"} {
		t.Run(host, func(t *testing.T) {
			cert, _ := selfSignedFirst(t, t.TempDir(), host)
			selfSignedCheck(t, cert, host, selfSignedNow)
		})
	}
}

// TestSelfSignedKeepsPair checks that a second call inside the validity
// returns the same pair.
func TestSelfSignedKeepsPair(t *testing.T) {
	dir := t.TempDir()
	first, notAfter := selfSignedFirst(t, dir, "relay.example.test")
	second, secondNotAfter, generated, err := loadOrCreateSelfSigned(dir, "relay.example.test", selfSignedNow.Add(time.Hour))
	if err != nil {
		t.Fatalf("load the certificate again: %v", err)
	}
	if generated {
		t.Fatal("a valid pair was regenerated")
	}
	if !bytes.Equal(first.Certificate[0], second.Certificate[0]) {
		t.Fatal("a valid pair changed")
	}
	if !notAfter.Equal(secondNotAfter) {
		t.Fatalf("notAfter is %v, want %v", secondNotAfter, notAfter)
	}
}

// TestSelfSignedRegeneratesMissingFile checks that either missing file
// regenerates the pair.
func TestSelfSignedRegeneratesMissingFile(t *testing.T) {
	for _, name := range []string{"key.pem", "cert.pem"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			selfSignedFirst(t, dir, "relay.example.test")
			if err := os.Remove(filepath.Join(dir, "tls", name)); err != nil {
				t.Fatalf("remove %s: %v", name, err)
			}
			if _, _, generated, err := loadOrCreateSelfSigned(dir, "relay.example.test", selfSignedNow.Add(time.Hour)); err != nil || !generated {
				t.Fatalf("generated=%v err=%v, want a new pair", generated, err)
			}
		})
	}
}

// selfSignedWrite writes data to a file under the pair's directory.
func selfSignedWrite(t *testing.T, dir, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "tls", name), data, 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// selfSignedWriteKey writes key in PKCS #8 PEM form.
func selfSignedWriteKey(t *testing.T, dir string, key any) {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal the key: %v", err)
	}
	selfSignedWrite(t, dir, "key.pem", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

// TestSelfSignedRegeneratesBadFiles checks that a file that does not parse is
// replaced.
func TestSelfSignedRegeneratesBadFiles(t *testing.T) {
	for _, name := range []string{"key.pem", "cert.pem"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			selfSignedFirst(t, dir, "relay.example.test")
			selfSignedWrite(t, dir, name, []byte("not a PEM block\n"))
			if _, _, generated, err := loadOrCreateSelfSigned(dir, "relay.example.test", selfSignedNow.Add(time.Hour)); err != nil || !generated {
				t.Fatalf("generated=%v err=%v, want a new pair", generated, err)
			}
		})
	}
}

// TestSelfSignedRegeneratesWrongKey checks that an RSA key and another curve
// regenerate the pair.
func TestSelfSignedRegeneratesWrongKey(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate the RSA key: %v", err)
	}
	p384Key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatalf("generate the P-384 key: %v", err)
	}
	for name, key := range map[string]any{"rsa": rsaKey, "p384": p384Key} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			selfSignedFirst(t, dir, "relay.example.test")
			selfSignedWriteKey(t, dir, key)
			if _, _, generated, err := loadOrCreateSelfSigned(dir, "relay.example.test", selfSignedNow.Add(time.Hour)); err != nil || !generated {
				t.Fatalf("generated=%v err=%v, want a new pair", generated, err)
			}
		})
	}
}

// TestSelfSignedRegeneratesMismatchedKey checks that a key of another pair
// regenerates the certificate.
func TestSelfSignedRegeneratesMismatchedKey(t *testing.T) {
	dir := t.TempDir()
	selfSignedFirst(t, dir, "relay.example.test")
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate the key: %v", err)
	}
	selfSignedWriteKey(t, dir, key)
	if _, _, generated, err := loadOrCreateSelfSigned(dir, "relay.example.test", selfSignedNow.Add(time.Hour)); err != nil || !generated {
		t.Fatalf("generated=%v err=%v, want a new pair", generated, err)
	}
}

// TestSelfSignedRegeneratesHostChange checks that another host regenerates the
// pair.
func TestSelfSignedRegeneratesHostChange(t *testing.T) {
	dir := t.TempDir()
	selfSignedFirst(t, dir, "relay.example.test")
	cert, _, generated, err := loadOrCreateSelfSigned(dir, "other.example.test", selfSignedNow.Add(time.Hour))
	if err != nil {
		t.Fatalf("load the certificate: %v", err)
	}
	if !generated {
		t.Fatal("a changed host kept the pair")
	}
	selfSignedCheck(t, cert, "other.example.test", selfSignedNow.Add(time.Hour))
}

// TestSelfSignedExpiryBoundary checks that 30 days before expiry regenerates
// and 31 days keeps the pair.
func TestSelfSignedExpiryBoundary(t *testing.T) {
	dir := t.TempDir()
	_, notAfter := selfSignedFirst(t, dir, "relay.example.test")
	if _, _, generated, err := loadOrCreateSelfSigned(dir, "relay.example.test", notAfter.Add(-31*24*time.Hour)); err != nil || generated {
		t.Fatalf("31 days before expiry: generated=%v err=%v, want the pair kept", generated, err)
	}
	if _, _, generated, err := loadOrCreateSelfSigned(dir, "relay.example.test", notAfter.Add(-30*24*time.Hour)); err != nil || !generated {
		t.Fatalf("30 days before expiry: generated=%v err=%v, want a new pair", generated, err)
	}
}

// TestSelfSignedTLSDirectoryFile checks that a regular file where tls must be
// is an error naming it.
func TestSelfSignedTLSDirectoryFile(t *testing.T) {
	dir := t.TempDir()
	tlsPath := filepath.Join(dir, "tls")
	if err := os.WriteFile(tlsPath, []byte("x"), 0o600); err != nil {
		t.Fatalf("write %s: %v", tlsPath, err)
	}
	_, _, _, err := loadOrCreateSelfSigned(dir, "relay.example.test", selfSignedNow)
	want := fmt.Sprintf("%s is not a directory; the relay keeps its self-signed certificate files there", tlsPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
}

// TestSelfSignedTLSDirectorySymlink checks that a symbolic link where tls must
// be is refused without following it.
func TestSelfSignedTLSDirectorySymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "elsewhere")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatalf("create the target directory: %v", err)
	}
	tlsPath := filepath.Join(dir, "tls")
	if err := os.Symlink(target, tlsPath); err != nil {
		t.Fatalf("create the symbolic link: %v", err)
	}
	_, _, _, err := loadOrCreateSelfSigned(dir, "relay.example.test", selfSignedNow)
	want := fmt.Sprintf("%s is not a directory; the relay keeps its self-signed certificate files there", tlsPath)
	if err == nil || err.Error() != want {
		t.Fatalf("error is %v, want %q", err, want)
	}
	info, lerr := os.Lstat(tlsPath)
	if lerr != nil {
		t.Fatalf("lstat %s: %v", tlsPath, lerr)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("the symbolic link was replaced")
	}
	entries, lerr := os.ReadDir(target)
	if lerr != nil {
		t.Fatalf("read %s: %v", target, lerr)
	}
	if len(entries) != 0 {
		t.Fatalf("%s holds %d entries, want none", target, len(entries))
	}
}

// TestSelfSignedHandshake checks that a client trusting the certificate
// completes a TLS handshake for the host.
func TestSelfSignedHandshake(t *testing.T) {
	cert, _, generated, err := loadOrCreateSelfSigned(t.TempDir(), "relay.example.test", time.Now())
	if err != nil || !generated {
		t.Fatalf("generated=%v err=%v, want a new pair", generated, err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert.Leaf)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()
	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer func() { _ = conn.Close() }()
		serverErr <- tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{cert}}).Handshake()
	}()
	raw, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = raw.Close() }()
	client := tls.Client(raw, &tls.Config{RootCAs: pool, ServerName: "relay.example.test", MinVersion: tls.VersionTLS12})
	if err := client.Handshake(); err != nil {
		t.Fatalf("client handshake: %v", err)
	}
	if err := <-serverErr; err != nil {
		t.Fatalf("server handshake: %v", err)
	}
}
