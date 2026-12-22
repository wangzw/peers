package pairing

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

func identityTestTime() time.Time {
	return time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
}

func identityMustLoad(t *testing.T, dir string) *identity {
	t.Helper()
	id, err := loadIdentity(dir, identityTestTime)
	if err != nil {
		t.Fatalf("loadIdentity(%q): %v", dir, err)
	}
	return id
}

func identityReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

func identityParseCertificate(t *testing.T, dir string) *x509.Certificate {
	t.Helper()
	data := identityReadFile(t, filepath.Join(dir, identityCertFileName))
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("%s is not PEM", identityCertFileName)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return cert
}

func identityWriteFile(t *testing.T, dir, name string, data []byte, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
	return path
}

// TestREQBrokerPairing001_IdentityStableAcrossReopen checks that reopening a
// data directory loads the same identity and fingerprint.
func TestREQBrokerPairing001_IdentityStableAcrossReopen(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	first := identityMustLoad(t, dir)
	keyBefore := identityReadFile(t, filepath.Join(dir, identityKeyFileName))
	certBefore := identityReadFile(t, filepath.Join(dir, identityCertFileName))
	pubBefore := first.publicKey()

	later := func() time.Time { return identityTestTime().Add(72 * time.Hour) }
	second, err := loadIdentity(dir, later)
	if err != nil {
		t.Fatalf("second loadIdentity: %v", err)
	}

	if got, want := second.fingerprint(), first.fingerprint(); got != want {
		t.Fatalf("fingerprint after reopen = %s, want %s", got, want)
	}
	if got, want := second.publicKey(), pubBefore; !bytes.Equal(got, want) {
		t.Fatalf("public key after reopen = %x, want %x", got, want)
	}
	if got := identityReadFile(t, filepath.Join(dir, identityKeyFileName)); !bytes.Equal(got, keyBefore) {
		t.Fatal("private key file changed across reopen")
	}
	if got := identityReadFile(t, filepath.Join(dir, identityCertFileName)); !bytes.Equal(got, certBefore) {
		t.Fatal("certificate file changed across reopen")
	}
	if !bytes.Equal(second.sign([]byte("same input")), first.sign([]byte("same input"))) {
		t.Fatal("signatures differ after reopen with the same key")
	}
}

func identityCertFingerprint(t *testing.T, dir string) Fingerprint {
	t.Helper()
	cert := identityParseCertificate(t, dir)
	return Fingerprint(sha256.Sum256(cert.RawSubjectPublicKeyInfo))
}

// TestIdentityFingerprintMatchesCertificatePublicKeyInfo checks that the
// identity fingerprint is the SHA-256 of the certificate's SubjectPublicKeyInfo.
func TestIdentityFingerprintMatchesCertificatePublicKeyInfo(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	id := identityMustLoad(t, dir)
	want := identityCertFingerprint(t, dir)
	if got := id.fingerprint(); got != want {
		t.Fatalf("identity fingerprint = %s, want SHA-256 of SubjectPublicKeyInfo %s", got, want)
	}

	cert := identityParseCertificate(t, dir)
	if got := Fingerprint(sha256.Sum256(cert.Raw)); got == want {
		t.Fatal("fingerprint equals SHA-256 of the whole certificate, want SubjectPublicKeyInfo only")
	}
}

// TestIdentityFilesUseOwnerOnlyPermissions checks that both identity files are
// mode 0600 and owned by the effective user.
func TestIdentityFilesUseOwnerOnlyPermissions(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	identityMustLoad(t, dir)
	for _, name := range []string{identityKeyFileName, identityCertFileName} {
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("%s mode = %#o, want 0600", name, got)
		}
		if sys, ok := info.Sys().(*syscall.Stat_t); ok {
			if euid := os.Geteuid(); int(sys.Uid) != euid {
				t.Errorf("%s owner = uid %d, want %d", name, int(sys.Uid), euid)
			}
		}
	}
}

// TestIdentityKeyFileIsPKCS8PEM checks that the key file is a PKCS#8 PEM
// Ed25519 key and the certificate file is a single CERTIFICATE PEM block.
func TestIdentityKeyFileIsPKCS8PEM(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	identityMustLoad(t, dir)
	block, rest := pem.Decode(identityReadFile(t, filepath.Join(dir, identityKeyFileName)))
	if block == nil {
		t.Fatal("private key file is not PEM")
	}
	if block.Type != identityKeyPEMType {
		t.Fatalf("private key PEM type = %q, want %q", block.Type, identityKeyPEMType)
	}
	if len(bytes.TrimSpace(rest)) != 0 {
		t.Fatal("private key file has trailing data")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		t.Fatalf("parse PKCS#8 private key: %v", err)
	}
	if _, ok := key.(ed25519.PrivateKey); !ok {
		t.Fatalf("private key type = %T, want ed25519.PrivateKey", key)
	}

	certBlock, certRest := pem.Decode(identityReadFile(t, filepath.Join(dir, identityCertFileName)))
	if certBlock == nil || certBlock.Type != identityCertPEMType {
		t.Fatalf("certificate PEM block = %v, want type %q", certBlock, identityCertPEMType)
	}
	if len(bytes.TrimSpace(certRest)) != 0 {
		t.Fatal("certificate file has trailing data")
	}
}

// TestIdentityRepairsLooseModes checks that loadIdentity repairs a loose key
// or certificate mode to 0600 and logs one mode_repaired line per file, instead
// of refusing it.
func TestIdentityRepairsLooseModes(t *testing.T) {
	for _, name := range []string{identityKeyFileName, identityCertFileName} {
		for _, mode := range []os.FileMode{0o644, 0o640, 0o604} {
			name, mode := name, mode
			t.Run(name+"/"+mode.String(), func(t *testing.T) {
				dir := t.TempDir()
				identityMustLoad(t, dir)
				path := filepath.Join(dir, name)
				if err := os.Chmod(path, mode); err != nil {
					t.Fatalf("chmod %s: %v", path, err)
				}
				var logs bytes.Buffer
				old := slog.Default()
				slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
				t.Cleanup(func() { slog.SetDefault(old) })

				if _, err := loadIdentity(dir, identityTestTime); err != nil {
					t.Fatalf("loadIdentity with %s mode %#o = %v, want nil", name, mode, err)
				}
				info, err := os.Stat(path)
				if err != nil {
					t.Fatalf("stat %s: %v", path, err)
				}
				if got := info.Mode().Perm(); got != 0o600 {
					t.Fatalf("%s mode after repair = %#o, want 0600", path, got)
				}
				lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
				repaired := 0
				for _, line := range lines {
					if strings.Contains(line, config.LogEventModeRepaired) && strings.Contains(line, path) {
						repaired++
					}
				}
				if repaired != 1 {
					t.Fatalf("mode_repaired lines for %s = %d, want 1 (logs: %q)", path, repaired, logs.String())
				}
			})
		}
	}
}

// TestIdentityRejectsSymbolicLink checks that loadIdentity rejects an identity
// file that is a symbolic link with ErrIdentity wrapping config.ErrNotOwned,
// names the path and leaves the link and its target unchanged.
func TestIdentityRejectsSymbolicLink(t *testing.T) {
	t.Parallel()
	for _, name := range []string{identityKeyFileName, identityCertFileName} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			src := t.TempDir()
			identityMustLoad(t, src)
			targetBefore := identityReadFile(t, filepath.Join(src, name))

			dir := t.TempDir()
			other := identityKeyFileName
			if name == identityKeyFileName {
				other = identityCertFileName
			}
			copyData := identityReadFile(t, filepath.Join(src, other))
			identityWriteFile(t, dir, other, copyData, 0o600)
			linkPath := filepath.Join(dir, name)
			if err := os.Symlink(filepath.Join(src, name), linkPath); err != nil {
				t.Fatalf("symlink: %v", err)
			}

			_, err := loadIdentity(dir, identityTestTime)
			if !errors.Is(err, ErrIdentity) {
				t.Fatalf("loadIdentity with a symlinked %s = %v, want ErrIdentity", name, err)
			}
			if !errors.Is(err, config.ErrNotOwned) {
				t.Fatalf("loadIdentity error = %v, want config.ErrNotOwned", err)
			}
			if !strings.Contains(err.Error(), linkPath) {
				t.Fatalf("loadIdentity error = %v, want it to name %s", err, linkPath)
			}
			if info, statErr := os.Lstat(linkPath); statErr != nil || info.Mode()&os.ModeSymlink == 0 {
				t.Fatalf("symlink after refusal = %v, %v, want it unchanged", info, statErr)
			}
			if got := identityReadFile(t, filepath.Join(src, name)); !bytes.Equal(got, targetBefore) {
				t.Fatal("the symlink target changed")
			}
		})
	}
}

// TestIdentityRejectsDirectoryInPlaceOfFile checks that loadIdentity rejects a
// directory where an identity file is expected with ErrIdentity wrapping
// config.ErrNotOwned and names the path.
func TestIdentityRejectsDirectoryInPlaceOfFile(t *testing.T) {
	t.Parallel()
	for _, name := range []string{identityKeyFileName, identityCertFileName} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			path := filepath.Join(dir, name)
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			_, err := loadIdentity(dir, identityTestTime)
			if !errors.Is(err, ErrIdentity) {
				t.Fatalf("loadIdentity with a directory as %s = %v, want ErrIdentity", name, err)
			}
			if !errors.Is(err, config.ErrNotOwned) {
				t.Fatalf("loadIdentity error = %v, want config.ErrNotOwned", err)
			}
			if !strings.Contains(err.Error(), path) {
				t.Fatalf("loadIdentity error = %v, want it to name %s", err, path)
			}
			if info, statErr := os.Stat(path); statErr != nil || !info.IsDir() {
				t.Fatalf("directory after refusal = %v, %v, want it unchanged", info, statErr)
			}
		})
	}
}

// TestIdentityRegeneratesMissingCertificate checks that losing the certificate
// reissues it from the existing key without changing the identity.
func TestIdentityRegeneratesMissingCertificate(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	first := identityMustLoad(t, dir)
	keyBefore := identityReadFile(t, filepath.Join(dir, identityKeyFileName))
	certPath := filepath.Join(dir, identityCertFileName)
	if err := os.Remove(certPath); err != nil {
		t.Fatalf("remove certificate: %v", err)
	}

	second, err := loadIdentity(dir, func() time.Time { return identityTestTime().Add(time.Hour) })
	if err != nil {
		t.Fatalf("loadIdentity after certificate loss: %v", err)
	}
	if got, want := second.fingerprint(), first.fingerprint(); got != want {
		t.Fatalf("fingerprint after certificate reissue = %s, want %s", got, want)
	}
	if got := identityReadFile(t, filepath.Join(dir, identityKeyFileName)); !bytes.Equal(got, keyBefore) {
		t.Fatal("private key changed when the certificate was reissued")
	}
	if info, err := os.Stat(certPath); err != nil {
		t.Fatalf("certificate was not recreated: %v", err)
	} else if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("reissued certificate mode = %#o, want 0600", got)
	}
}

// TestIdentityRejectsCertificateWithoutKey checks that loadIdentity rejects a
// certificate whose key is missing.
func TestIdentityRejectsCertificateWithoutKey(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	identityMustLoad(t, dir)
	if err := os.Remove(filepath.Join(dir, identityKeyFileName)); err != nil {
		t.Fatalf("remove key: %v", err)
	}
	if _, err := loadIdentity(dir, identityTestTime); !errors.Is(err, ErrIdentity) {
		t.Fatalf("loadIdentity with certificate but no key = %v, want ErrIdentity", err)
	}
}

// TestIdentityRejectsMismatchedKeyAndCertificate checks that loadIdentity
// rejects a certificate issued for a different key.
func TestIdentityRejectsMismatchedKeyAndCertificate(t *testing.T) {
	t.Parallel()

	keyDir := t.TempDir()
	certDir := t.TempDir()
	identityMustLoad(t, keyDir)
	identityMustLoad(t, certDir)

	dir := t.TempDir()
	identityWriteFile(t, dir, identityKeyFileName, identityReadFile(t, filepath.Join(keyDir, identityKeyFileName)), 0o600)
	identityWriteFile(t, dir, identityCertFileName, identityReadFile(t, filepath.Join(certDir, identityCertFileName)), 0o600)

	if _, err := loadIdentity(dir, identityTestTime); !errors.Is(err, ErrIdentity) {
		t.Fatalf("loadIdentity with a mismatched key and certificate = %v, want ErrIdentity", err)
	}
}

// TestIdentityRejectsMalformedFiles checks that loadIdentity rejects PEM
// blocks with a wrong type or trailing data and files that are not PEM.
func TestIdentityRejectsMalformedFiles(t *testing.T) {
	t.Parallel()

	validDir := t.TempDir()
	identityMustLoad(t, validDir)
	validKey := identityReadFile(t, filepath.Join(validDir, identityKeyFileName))
	validCert := identityReadFile(t, filepath.Join(validDir, identityCertFileName))

	tests := []struct {
		name string
		key  []byte
		cert []byte
	}{
		{"garbage key", []byte("not a key"), validCert},
		{"wrong key PEM type", bytes.Replace(validKey, []byte("PRIVATE KEY"), []byte("EC PRIVATE KEY"), 1), validCert},
		{"key trailing data", append(append([]byte(nil), validKey...), []byte("junk")...), validCert},
		{"garbage certificate", validKey, []byte("not a certificate")},
		{"wrong certificate PEM type", validKey, bytes.Replace(validCert, []byte("CERTIFICATE"), []byte("TRUSTED CERTIFICATE"), 1)},
		{"certificate trailing data", validKey, append(append([]byte(nil), validCert...), []byte("junk")...)},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			identityWriteFile(t, dir, identityKeyFileName, tt.key, 0o600)
			identityWriteFile(t, dir, identityCertFileName, tt.cert, 0o600)
			if _, err := loadIdentity(dir, identityTestTime); !errors.Is(err, ErrIdentity) {
				t.Fatalf("loadIdentity(%s) = %v, want ErrIdentity", tt.name, err)
			}
		})
	}
}

// TestIdentityCertificateProperties checks that the generated certificate is a
// self-signed Ed25519 leaf with no host names.
func TestIdentityCertificateProperties(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	identityMustLoad(t, dir)
	cert := identityParseCertificate(t, dir)

	if got, want := cert.Subject.CommonName, "peers"; got != want {
		t.Errorf("CommonName = %q, want %q", got, want)
	}
	if len(cert.DNSNames) != 0 || len(cert.IPAddresses) != 0 || len(cert.EmailAddresses) != 0 || len(cert.URIs) != 0 {
		t.Errorf("certificate carries host names: DNS=%v IP=%v email=%v URI=%v", cert.DNSNames, cert.IPAddresses, cert.EmailAddresses, cert.URIs)
	}
	if _, ok := cert.PublicKey.(ed25519.PublicKey); !ok {
		t.Errorf("certificate public key type = %T, want Ed25519", cert.PublicKey)
	}
	if cert.IsCA {
		t.Error("certificate is a CA, want a leaf certificate")
	}
	if !cert.BasicConstraintsValid {
		t.Error("certificate has no basic constraints")
	}
	if cert.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
		t.Error("certificate lacks KeyUsageDigitalSignature")
	}
	for _, want := range []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth} {
		found := false
		for _, got := range cert.ExtKeyUsage {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("certificate lacks ExtKeyUsage %v", want)
		}
	}
	if err := cert.CheckSignature(cert.SignatureAlgorithm, cert.RawTBSCertificate, cert.Signature); err != nil {
		t.Errorf("certificate is not self-signed: %v", err)
	}
	issued := identityTestTime()
	if !cert.NotBefore.Equal(issued.Add(-5 * time.Minute)) {
		t.Errorf("NotBefore = %s, want %s", cert.NotBefore, issued.Add(-5*time.Minute))
	}
	if !cert.NotAfter.Equal(issued.AddDate(100, 0, 0)) {
		t.Errorf("NotAfter = %s, want %s", cert.NotAfter, issued.AddDate(100, 0, 0))
	}
	if cert.SerialNumber == nil || cert.SerialNumber.Sign() <= 0 || cert.SerialNumber.BitLen() > 128 {
		t.Errorf("serial number = %v, want a positive 128-bit value", cert.SerialNumber)
	}
}

// TestFingerprintOfRawPublicKeyEqualsCertificateFingerprint checks that
// FingerprintOf agrees for a raw public key and a SubjectPublicKeyInfo and
// returns the zero value for other inputs.
func TestFingerprintOfRawPublicKeyEqualsCertificateFingerprint(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	id := identityMustLoad(t, dir)
	want := id.fingerprint()
	cert := identityParseCertificate(t, dir)

	if got := FingerprintOf(id.publicKey()); got != want {
		t.Fatalf("FingerprintOf(raw public key) = %s, want %s", got, want)
	}
	if got := FingerprintOf(cert.RawSubjectPublicKeyInfo); got != want {
		t.Fatalf("FingerprintOf(SubjectPublicKeyInfo) = %s, want %s", got, want)
	}
	if got := Fingerprint(sha256.Sum256(cert.Raw)); got == want {
		t.Fatal("FingerprintOf accepts the whole certificate DER as a public key")
	}

	for _, n := range []int{0, 1, ed25519.PublicKeySize - 1, ed25519.PublicKeySize + 1, 44 - 1, 44 + 1, 64} {
		if got := FingerprintOf(make([]byte, n)); got != (Fingerprint{}) {
			t.Errorf("FingerprintOf(%d zero bytes) = %s, want zero fingerprint", n, got)
		}
	}
	if got := FingerprintOf(make([]byte, 44)); got != (Fingerprint{}) {
		t.Errorf("FingerprintOf(garbage SubjectPublicKeyInfo) = %s, want zero fingerprint", got)
	}
}

// TestIdentitySignAndVerify checks that a signature verifies with the identity
// public key and that mismatched inputs are rejected.
func TestIdentitySignAndVerify(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	id := identityMustLoad(t, dir)
	cert := identityParseCertificate(t, dir)
	message := []byte("peers signature test")

	sig := id.sign(message)
	if got := len(sig); got != ed25519.SignatureSize {
		t.Fatalf("signature length = %d, want %d", got, ed25519.SignatureSize)
	}
	if !Verify(id.publicKey(), message, sig) {
		t.Fatal("Verify rejected a valid signature")
	}
	if !Verify(cert.RawSubjectPublicKeyInfo, message, sig) {
		t.Fatal("Verify rejected a valid signature with a SubjectPublicKeyInfo public key")
	}
	if !bytes.Equal(sig, id.sign(message)) {
		t.Fatal("Ed25519 signatures are nondeterministic")
	}
	if Verify(id.publicKey(), []byte("different message"), sig) {
		t.Fatal("Verify accepted a signature for a different message")
	}
	if Verify(id.publicKey(), message, append([]byte(nil), sig[:len(sig)-1]...)) {
		t.Fatal("Verify accepted a truncated signature")
	}
	if Verify(nil, message, sig) {
		t.Fatal("Verify accepted a nil public key")
	}
	if Verify(make([]byte, 31), message, sig) {
		t.Fatal("Verify accepted a 31-byte public key")
	}
	if Verify(id.publicKey(), message, nil) {
		t.Fatal("Verify accepted a nil signature")
	}

	other := identityMustLoad(t, t.TempDir())
	if Verify(other.publicKey(), message, sig) {
		t.Fatal("Verify accepted a signature under another identity's key")
	}
}

// TestIdentityPublicKeyReturnsCopy checks that mutating the returned public key
// does not change the identity.
func TestIdentityPublicKeyReturnsCopy(t *testing.T) {
	t.Parallel()

	id := identityMustLoad(t, t.TempDir())
	pub := id.publicKey()
	original := append([]byte(nil), pub...)
	pub[0] ^= 0xff
	if bytes.Equal(pub, original) {
		t.Fatal("test mutation did not change the copy")
	}
	if !bytes.Equal(id.publicKey(), original) {
		t.Fatal("mutating the returned public key changed the identity")
	}
}

// TestIdentityRejectsForeignOwner checks that identity.key and identity.crt
// refused by the openOwned seam as another account's or as changed while being
// opened are rejected as ErrIdentity wrapping config.ErrNotOwned and name the
// path.
func TestIdentityRejectsForeignOwner(t *testing.T) {
	reasons := []string{
		"it is owned by uid 4242, not 1",
		"it changed while it was being opened",
	}
	for _, name := range []string{identityKeyFileName, identityCertFileName} {
		for _, reason := range reasons {
			t.Run(name+"/"+reason, func(t *testing.T) {
				dir := t.TempDir()
				identityMustLoad(t, dir)
				path := filepath.Join(dir, name)
				old := openOwned
				t.Cleanup(func() { openOwned = old })
				openOwned = func(p string, d bool, flag int) (*os.File, error) {
					if p != path {
						return old(p, d, flag)
					}
					return nil, fmt.Errorf("%w: %s: %s; move it aside or remove it",
						config.ErrNotOwned, p, reason)
				}
				_, err := loadIdentity(dir, identityTestTime)
				if !errors.Is(err, ErrIdentity) {
					t.Fatalf("loadIdentity with %s refused = %v, want ErrIdentity", name, err)
				}
				if !errors.Is(err, config.ErrNotOwned) {
					t.Fatalf("loadIdentity error = %v, want it to wrap config.ErrNotOwned", err)
				}
				if !strings.Contains(err.Error(), path) {
					t.Fatalf("loadIdentity error = %v, want it to name %s", err, path)
				}
				if !strings.Contains(err.Error(), "move it aside or remove it") {
					t.Fatalf("loadIdentity error = %v, want the move-aside advice", err)
				}
			})
		}
	}
}

// TestIdentityAcceptsOwnOwner checks that loadIdentity opens key and certificate
// through the openOwned seam.
func TestIdentityAcceptsOwnOwner(t *testing.T) {
	dir := t.TempDir()
	want := identityMustLoad(t, dir)
	old := openOwned
	t.Cleanup(func() { openOwned = old })
	calls := 0
	openOwned = func(path string, dir bool, flag int) (*os.File, error) {
		calls++
		return old(path, dir, flag)
	}
	got, err := loadIdentity(dir, identityTestTime)
	if err != nil {
		t.Fatalf("loadIdentity with our own owner = %v", err)
	}
	if got.fingerprint() != want.fingerprint() {
		t.Fatalf("identity loaded through the owner seam has fingerprint %v, want %v", got.fingerprint(), want.fingerprint())
	}
	if calls != 2 {
		t.Fatalf("openOwned calls = %d, want 2 (key and certificate)", calls)
	}
}

// TestWriteIdentityFileExclusiveInstallsCompleteFile checks that linking a
// temporary file installs the complete data with mode 0600 and leaves no
// temporary file behind.
func TestWriteIdentityFileExclusiveInstallsCompleteFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, identityKeyFileName)
	data := []byte("private key material")
	if err := writeIdentityFileExclusive(dir, path, data); err != nil {
		t.Fatalf("writeIdentityFileExclusive: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read installed file: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("installed data = %q, want %q", got, data)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat installed file: %v", err)
	}
	if mode := info.Mode().Perm(); mode != identityFileMode {
		t.Fatalf("installed mode = %#o, want %#o", mode, identityFileMode)
	}
	temps, err := filepath.Glob(filepath.Join(dir, "."+identityKeyFileName+"-*"))
	if err != nil {
		t.Fatalf("glob temporary files: %v", err)
	}
	if len(temps) != 0 {
		t.Fatalf("temporary files left behind: %v", temps)
	}
}

// TestWriteIdentityFileExclusiveRejectsExistingTarget checks that an existing
// target is never overwritten and the temporary file is removed.
func TestWriteIdentityFileExclusiveRejectsExistingTarget(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, identityKeyFileName)
	existing := []byte("existing key")
	if err := os.WriteFile(path, existing, 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := writeIdentityFileExclusive(dir, path, []byte("replacement")); err == nil {
		t.Fatal("writeIdentityFileExclusive overwrote an existing target")
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read target: %v", err)
	}
	if !bytes.Equal(got, existing) {
		t.Fatalf("existing target changed to %q", got)
	}
	temps, err := filepath.Glob(filepath.Join(dir, "."+identityKeyFileName+"-*"))
	if err != nil {
		t.Fatalf("glob temporary files: %v", err)
	}
	if len(temps) != 0 {
		t.Fatalf("temporary files left behind: %v", temps)
	}
}

const identityWriteFailureEnv = "PEERS_TEST_IDENTITY_WRITE_FAILURE_DIR"

// TestGenerateIdentityWriteFailureLeavesNoPartialKey checks that a key write
// that fails partway leaves no identity.key and no temporary file.
func TestGenerateIdentityWriteFailureLeavesNoPartialKey(t *testing.T) {
	if dir := os.Getenv(identityWriteFailureEnv); dir != "" {
		identityWriteFailureChild(t, dir)
		return
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestGenerateIdentityWriteFailureLeavesNoPartialKey$")
	cmd.Env = append(os.Environ(), identityWriteFailureEnv+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child process failed: %v\n%s", err, out)
	}
}

func identityWriteFailureChild(t *testing.T, dir string) {
	t.Helper()

	// Go ignores SIGXFSZ, so the write returns EFBIG instead of terminating
	// the process once the file size limit is exceeded.
	var orig syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &orig); err != nil {
		t.Fatalf("get RLIMIT_FSIZE: %v", err)
	}
	// The PKCS#8 PEM private key is longer than this, so the write fails after
	// writing the limit and before the whole key reaches the file.
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: 64, Max: orig.Max}); err != nil {
		t.Fatalf("set RLIMIT_FSIZE: %v", err)
	}
	defer func() { _ = syscall.Setrlimit(syscall.RLIMIT_FSIZE, &orig) }()

	if _, err := generateIdentity(dir, identityTestTime); err == nil {
		t.Fatal("generateIdentity succeeded although the key write could not finish")
	}
	keyPath := filepath.Join(dir, identityKeyFileName)
	if info, err := os.Stat(keyPath); err == nil {
		t.Fatalf("failed key write left %s behind with %d bytes", keyPath, info.Size())
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat %s: %v", keyPath, err)
	}
	temps, err := filepath.Glob(filepath.Join(dir, "."+identityKeyFileName+"-*"))
	if err != nil {
		t.Fatalf("glob temporary files: %v", err)
	}
	if len(temps) != 0 {
		t.Fatalf("temporary files left behind: %v", temps)
	}
}

// TestLoadIdentityEmptyDataDir covers the explicit empty-directory refusal.
func TestLoadIdentityEmptyDataDir(t *testing.T) {
	t.Parallel()

	if _, err := loadIdentity("", identityTestTime); !errors.Is(err, ErrIdentity) {
		t.Fatalf("loadIdentity(\"\") = %v, want ErrIdentity", err)
	}
}

// TestLoadIdentityRecoversCertificateWithUnparsableKey checks that loadIdentity
// refuses to reissue a certificate over a stored key it cannot parse.
func TestLoadIdentityRecoversCertificateWithUnparsableKey(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	identityWriteFile(t, dir, identityKeyFileName, []byte("not a key"), 0o600)
	if _, err := loadIdentity(dir, identityTestTime); !errors.Is(err, ErrIdentity) {
		t.Fatalf("loadIdentity with an unparsable key = %v, want ErrIdentity", err)
	}
	if _, err := os.Stat(filepath.Join(dir, identityCertFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("certificate file state = %v, want it absent", err)
	}
}

// TestReadIdentityFileRejectsInspectError covers a stat failure that is not a
// missing file, here caused by a path whose parent is a regular file.
func TestReadIdentityFileRejectsInspectError(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	parent := filepath.Join(base, "file")
	if err := os.WriteFile(parent, nil, 0o600); err != nil {
		t.Fatalf("prepare file: %v", err)
	}
	_, err := readIdentityFile(filepath.Join(parent, identityKeyFileName))
	if !errors.Is(err, ErrIdentity) {
		t.Fatalf("readIdentityFile = %v, want ErrIdentity", err)
	}
	if !strings.Contains(err.Error(), "identity.key") {
		t.Fatalf("readIdentityFile error = %v, want it to name the path", err)
	}
}

// TestReadIdentityFileRejectsUnreadableFile reports ErrIdentity when the file
// cannot be opened.
func TestReadIdentityFileRejectsUnreadableFile(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("root can read a file with no permission bits")
	}
	dir := t.TempDir()
	path := identityWriteFile(t, dir, identityKeyFileName, []byte("secret"), 0o600)
	if err := os.Chmod(path, 0o000); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	_, err := readIdentityFile(path)
	if !errors.Is(err, ErrIdentity) {
		t.Fatalf("readIdentityFile = %v, want ErrIdentity", err)
	}
	if !strings.Contains(err.Error(), "open") {
		t.Fatalf("readIdentityFile error = %v, want it to name the open failure", err)
	}
}

func rsaCertificate(t *testing.T) (*x509.Certificate, []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "rsa"},
		NotBefore:    identityTestTime(),
		NotAfter:     identityTestTime().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create RSA certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse RSA certificate: %v", err)
	}
	return cert, der
}

// TestParseIdentityPrivateKeyErrors checks that parseIdentityPrivateKey rejects an
// unexpected PEM type, a malformed body and a key that is not Ed25519.
func TestParseIdentityPrivateKeyErrors(t *testing.T) {
	t.Parallel()

	wrongType := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: []byte{1, 2, 3}})
	if _, err := parseIdentityPrivateKey(wrongType); !errors.Is(err, ErrIdentity) || !strings.Contains(err.Error(), "PEM type") {
		t.Fatalf("wrong PEM type = %v, want ErrIdentity naming the PEM type", err)
	}

	badDER := pem.EncodeToMemory(&pem.Block{Type: identityKeyPEMType, Bytes: []byte("junk")})
	if _, err := parseIdentityPrivateKey(badDER); !errors.Is(err, ErrIdentity) || !strings.Contains(err.Error(), "parse private key") {
		t.Fatalf("bad PKCS#8 = %v, want ErrIdentity naming the parse", err)
	}

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA key: %v", err)
	}
	rsaDER, err := x509.MarshalPKCS8PrivateKey(rsaKey)
	if err != nil {
		t.Fatalf("marshal RSA key: %v", err)
	}
	rsaPEM := pem.EncodeToMemory(&pem.Block{Type: identityKeyPEMType, Bytes: rsaDER})
	if _, err := parseIdentityPrivateKey(rsaPEM); !errors.Is(err, ErrIdentity) || !strings.Contains(err.Error(), "not Ed25519") {
		t.Fatalf("RSA key = %v, want ErrIdentity saying not Ed25519", err)
	}
}

// TestParseIdentityCertificateErrors checks that the certificate and public-key
// parsers reject an unexpected PEM type, a malformed body and a non-Ed25519 key.
func TestParseIdentityCertificateErrors(t *testing.T) {
	t.Parallel()

	_, rsaDER := rsaCertificate(t)
	wrongType := pem.EncodeToMemory(&pem.Block{Type: "TRUSTED CERTIFICATE", Bytes: rsaDER})
	if _, err := parseIdentityCertificate(wrongType); !errors.Is(err, ErrIdentity) || !strings.Contains(err.Error(), "PEM type") {
		t.Fatalf("wrong PEM type = %v, want ErrIdentity naming the PEM type", err)
	}

	badDER := pem.EncodeToMemory(&pem.Block{Type: identityCertPEMType, Bytes: []byte("junk")})
	if _, err := parseIdentityCertificate(badDER); !errors.Is(err, ErrIdentity) || !strings.Contains(err.Error(), "parse certificate") {
		t.Fatalf("bad certificate DER = %v, want ErrIdentity naming the parse", err)
	}

	rsaPEM := pem.EncodeToMemory(&pem.Block{Type: identityCertPEMType, Bytes: rsaDER})
	if _, err := parseIdentityCertificate(rsaPEM); !errors.Is(err, ErrIdentity) || !strings.Contains(err.Error(), "not Ed25519") {
		t.Fatalf("RSA certificate = %v, want ErrIdentity saying not Ed25519", err)
	}

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA key: %v", err)
	}
	spki, err := x509.MarshalPKIXPublicKey(&rsaKey.PublicKey)
	if err != nil {
		t.Fatalf("marshal RSA public key: %v", err)
	}
	if _, err := parseEd25519PublicKeyInfo(spki); err == nil || !strings.Contains(err.Error(), "not an Ed25519 public key") {
		t.Fatalf("parseEd25519PublicKeyInfo(RSA) = %v, want a type error", err)
	}
}

// TestIdentityWriteHelpersSurfaceFilesystemErrors checks that every identity write
// helper reports a missing directory.
func TestIdentityWriteHelpersSurfaceFilesystemErrors(t *testing.T) {
	t.Parallel()

	missing := filepath.Join(t.TempDir(), "missing")
	keyPath := filepath.Join(missing, identityKeyFileName)
	certPath := filepath.Join(missing, identityCertFileName)

	if _, err := writeIdentityTempFile(missing, keyPath, []byte("x")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("writeIdentityTempFile in a missing directory = %v, want fs.ErrNotExist", err)
	}
	if err := writeIdentityFileExclusive(missing, keyPath, []byte("x")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("writeIdentityFileExclusive in a missing directory = %v, want fs.ErrNotExist", err)
	}
	if err := writeIdentityFileAtomic(missing, keyPath, []byte("x")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("writeIdentityFileAtomic in a missing directory = %v, want fs.ErrNotExist", err)
	}
	if err := writeIdentityCertificate(missing, certPath, []byte{1}); !errors.Is(err, ErrIdentity) {
		t.Fatalf("writeIdentityCertificate in a missing directory = %v, want ErrIdentity", err)
	}
	if _, err := generateIdentity(missing, identityTestTime); !errors.Is(err, ErrIdentity) {
		t.Fatalf("generateIdentity in a missing directory = %v, want ErrIdentity", err)
	}

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Ed25519 key: %v", err)
	}
	if _, err := generateCertificate(missing, priv, identityTestTime); !errors.Is(err, ErrIdentity) {
		t.Fatalf("generateCertificate in a missing directory = %v, want ErrIdentity", err)
	}
	if err := syncIdentityDir(missing); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("syncIdentityDir of a missing directory = %v, want fs.ErrNotExist", err)
	}

	dir := t.TempDir()
	written := filepath.Join(dir, "identity.crt")
	if err := writeIdentityFileAtomic(dir, written, []byte("ok")); err != nil {
		t.Fatalf("writeIdentityFileAtomic in a real directory = %v, want nil", err)
	}
	if data, err := os.ReadFile(written); err != nil || string(data) != "ok" {
		t.Fatalf("content after a successful atomic write = %q, %v, want ok", data, err)
	}
}

// TestWriteIdentityFileAtomicRenameFailure checks that writeIdentityFileAtomic
// returns the rename error over an existing directory and installs a file at a
// free path.
func TestWriteIdentityFileAtomicRenameFailure(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	target := filepath.Join(dir, "identity.crt")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatalf("prepare directory target: %v", err)
	}
	if err := writeIdentityFileAtomic(dir, target, []byte("x")); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("writeIdentityFileAtomic over a directory = %v, want fs.ErrExist", err)
	}

	free := filepath.Join(dir, "free.crt")
	if err := writeIdentityFileAtomic(dir, free, []byte("y")); err != nil {
		t.Fatalf("writeIdentityFileAtomic to a free path = %v, want nil", err)
	}
	if data, err := os.ReadFile(free); err != nil || string(data) != "y" {
		t.Fatalf("content after a successful rename = %q, %v, want y", data, err)
	}
}

// TestGenerateIdentityInMemory checks that an in-memory identity has a
// fingerprint and that two calls generate different identities.
func TestGenerateIdentityInMemory(t *testing.T) {
	first, err := generateIdentityInMemory(identityTestTime)
	if err != nil {
		t.Fatalf("generateIdentityInMemory: %v", err)
	}
	if first.fingerprint().IsZero() {
		t.Fatal("in-memory identity has a zero fingerprint")
	}
	if len(first.publicKey()) != ed25519.PublicKeySize {
		t.Fatalf("public key length = %d, want %d", len(first.publicKey()), ed25519.PublicKeySize)
	}

	second, err := generateIdentityInMemory(identityTestTime)
	if err != nil {
		t.Fatalf("generateIdentityInMemory: %v", err)
	}
	if first.fingerprint() == second.fingerprint() {
		t.Fatal("two in-memory identities share a fingerprint")
	}
}

// TestIdentityTempFileNamesMatchSweep checks that the temporary files the real
// identity writer produces carry the names RemoveStaleTemps sweeps.
func TestIdentityTempFileNamesMatchSweep(t *testing.T) {
	dir := t.TempDir()
	keyTmp, err := writeIdentityTempFile(dir, filepath.Join(dir, identityKeyFileName), []byte("key"))
	if err != nil {
		t.Fatalf("writeIdentityTempFile for the key: %v", err)
	}
	certTmp, err := writeIdentityTempFile(dir, filepath.Join(dir, identityCertFileName), []byte("cert"))
	if err != nil {
		t.Fatalf("writeIdentityTempFile for the certificate: %v", err)
	}
	if !identityKeyTempPattern.MatchString(filepath.Base(keyTmp)) {
		t.Fatalf("the key temporary %q does not match %q", filepath.Base(keyTmp), identityKeyTempPattern)
	}
	if !identityCertTempPattern.MatchString(filepath.Base(certTmp)) {
		t.Fatalf("the certificate temporary %q does not match %q", filepath.Base(certTmp), identityCertTempPattern)
	}

	if err := RemoveStaleTemps(dir); err != nil {
		t.Fatalf("RemoveStaleTemps = %v, want nil", err)
	}
	for _, path := range []string{keyTmp, certTmp} {
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s after the sweep = %v, want it removed", path, err)
		}
	}
}
