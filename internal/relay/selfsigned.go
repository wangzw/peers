package relay

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const (
	// selfSignedDir is the directory under the data directory that holds the
	// certificate pair.
	selfSignedDir = "tls"
	// keyPEMName and certPEMName are the pair's file names.
	keyPEMName  = "key.pem"
	certPEMName = "cert.pem"
	// selfSignedRenewBefore is how long before expiry a pair is replaced.
	selfSignedRenewBefore = 30 * 24 * time.Hour
)

// loadOrCreateSelfSigned returns the relay's self-signed certificate for host
// from <dir>/tls, generating and writing a new pair when no valid pair is
// kept. It returns the certificate, its notAfter and whether it generated the
// pair.
func loadOrCreateSelfSigned(dir, host string, now time.Time) (tls.Certificate, time.Time, bool, error) {
	tlsDir := filepath.Join(dir, selfSignedDir)
	removeTempFiles(tlsDir, keyPEMName)
	removeTempFiles(tlsDir, certPEMName)
	if err := ensureSelfSignedDir(tlsDir); err != nil {
		return tls.Certificate{}, time.Time{}, false, err
	}
	if cert, ok := loadSelfSignedPair(tlsDir, host, now); ok {
		return cert, cert.Leaf.NotAfter, false, nil
	}
	cert, err := generateSelfSigned(tlsDir, host, now)
	if err != nil {
		return tls.Certificate{}, time.Time{}, false, err
	}
	return cert, cert.Leaf.NotAfter, true, nil
}

// ensureSelfSignedDir creates tlsDir with mode 0700 when missing and refuses a
// path that exists and is not a directory, following no symbolic link.
func ensureSelfSignedDir(path string) error {
	info, err := os.Lstat(path)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory; the relay keeps its self-signed certificate files there", path)
		}
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("cannot use %s: %w", path, err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		return fmt.Errorf("cannot create %s: %w", path, err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		return fmt.Errorf("cannot set the mode of %s: %w", path, err)
	}
	return nil
}

// loadSelfSignedPair returns the kept pair when it is valid for host at now.
func loadSelfSignedPair(tlsDir, host string, now time.Time) (tls.Certificate, bool) {
	certData, err := readPEMFile(filepath.Join(tlsDir, certPEMName))
	if err != nil {
		return tls.Certificate{}, false
	}
	keyData, err := readPEMFile(filepath.Join(tlsDir, keyPEMName))
	if err != nil {
		return tls.Certificate{}, false
	}
	leaf, err := parseCertificatePEM(certData)
	if err != nil {
		return tls.Certificate{}, false
	}
	key, err := parsePrivateKeyPEM(keyData)
	if err != nil {
		return tls.Certificate{}, false
	}
	if !keyMatchesCertificate(key, leaf) {
		return tls.Certificate{}, false
	}
	if err := leaf.VerifyHostname(host); err != nil {
		return tls.Certificate{}, false
	}
	if !leaf.NotAfter.After(now.Add(selfSignedRenewBefore)) {
		return tls.Certificate{}, false
	}
	return tls.Certificate{Certificate: [][]byte{leaf.Raw}, PrivateKey: key, Leaf: leaf}, true
}

// readPEMFile reads path without following a symbolic link.
func readPEMFile(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	return io.ReadAll(f)
}

// decodePEMBlock returns the one block of the wanted type in data.
func decodePEMBlock(data []byte, want string) (*pem.Block, error) {
	block, rest := pem.Decode(data)
	if block == nil {
		return nil, errors.New("no PEM block")
	}
	if block.Type != want {
		return nil, fmt.Errorf("PEM block type is %q, want %q", block.Type, want)
	}
	if len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("more than one PEM block")
	}
	return block, nil
}

// parseCertificatePEM parses the certificate block of data.
func parseCertificatePEM(data []byte) (*x509.Certificate, error) {
	block, err := decodePEMBlock(data, "CERTIFICATE")
	if err != nil {
		return nil, err
	}
	return x509.ParseCertificate(block.Bytes)
}

// parsePrivateKeyPEM parses the PKCS #8 ECDSA P-256 key block of data.
func parsePrivateKeyPEM(data []byte) (*ecdsa.PrivateKey, error) {
	block, err := decodePEMBlock(data, "PRIVATE KEY")
	if err != nil {
		return nil, err
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok || key.Curve != elliptic.P256() {
		return nil, errors.New("not an ECDSA P-256 key")
	}
	return key, nil
}

// keyMatchesCertificate reports whether key is the private key of leaf.
func keyMatchesCertificate(key *ecdsa.PrivateKey, leaf *x509.Certificate) bool {
	public, ok := leaf.PublicKey.(*ecdsa.PublicKey)
	if !ok || public.Curve != key.Curve {
		return false
	}
	publicBytes, err := public.Bytes()
	if err != nil {
		return false
	}
	keyBytes, err := key.PublicKey.Bytes()
	if err != nil {
		return false
	}
	return bytes.Equal(publicBytes, keyBytes)
}

// generateSelfSigned writes a new pair under tlsDir and returns it.
func generateSelfSigned(tlsDir, host string, now time.Time) (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("cannot generate the self-signed certificate key: %w", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("cannot generate the self-signed certificate serial number: %w", err)
	}
	if serial.Sign() == 0 {
		serial = big.NewInt(1)
	}
	notBefore := now.Add(-time.Hour)
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "peers relay"},
		NotBefore:    notBefore,
		NotAfter:     notBefore.AddDate(10, 0, 0),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		template.IPAddresses = []net.IP{ip}
	} else {
		template.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("cannot create the self-signed certificate: %w", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("cannot parse the self-signed certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("cannot encode the self-signed certificate key: %w", err)
	}
	if err := writeFileAtomic(filepath.Join(tlsDir, keyPEMName), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})); err != nil {
		return tls.Certificate{}, err
	}
	if err := writeFileAtomic(filepath.Join(tlsDir, certPEMName), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})); err != nil {
		return tls.Certificate{}, err
	}
	if err := syncDir(tlsDir); err != nil {
		return tls.Certificate{}, fmt.Errorf("cannot sync %s: %w", tlsDir, err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, nil
}
