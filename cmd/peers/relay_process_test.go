package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io/fs"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// writeRelayCertificate writes a fresh self-signed certificate and its key and
// returns their paths.
func writeRelayCertificate(t *testing.T, dir string) (certPath, keyPath string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate certificate key: %v", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatalf("generate certificate serial: %v", err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "relay-process-test"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal private key: %v", err)
	}
	certPath = filepath.Join(dir, "relay.crt")
	keyPath = filepath.Join(dir, "relay.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write certificate: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

// relaySandboxConfig writes the relay's configuration file under the sandbox
// home.
func relaySandboxConfig(t *testing.T, sb *sandbox, body string) {
	t.Helper()
	dir := filepath.Join(sb.home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("create relay directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "relay.yaml"), []byte(body), 0o600); err != nil {
		t.Fatalf("write relay configuration: %v", err)
	}
}

// TestRelayProcessConfigNamesNoCertificate checks that a relay configuration
// naming no certificate exits 1 with relay.tls_cert_file and binds nothing.
func TestRelayProcessConfigNamesNoCertificate(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("service run --relay as root reads /etc/peers")
	}
	sb := newSandbox(t)
	relaySandboxConfig(t, sb, "relay:\n  listen: \"127.0.0.1:0\"\n")

	p := startBrokerTerminal(t, sb, "--relay")
	if code := p.wait(processTimeout); code != exitFailure {
		t.Fatalf("service run --relay exit code = %d, want %d (stderr: %s)", code, exitFailure, p.stderr.String())
	}
	if !strings.Contains(p.stderr.String(), "relay.tls_cert_file") {
		t.Errorf("stderr = %q, want it to name relay.tls_cert_file", p.stderr.String())
	}
	statusPath := filepath.Join(sb.runtimeDir(), "relay-status.json")
	if _, err := os.Stat(statusPath); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a relay that failed to start wrote a status record: %v", err)
	}
}

// TestRelayProcessServesAndStops checks that a relay with a certificate serves
// until SIGTERM, reporting its pid and level, and removes its status record on
// the orderly stop.
func TestRelayProcessServesAndStops(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("service run --relay as root reads /etc/peers")
	}
	sb := newSandbox(t)
	certPath, keyPath := writeRelayCertificate(t, sb.home)
	relaySandboxConfig(t, sb, "relay:\n  listen: \"127.0.0.1:0\"\n  tls_cert_file: \""+certPath+"\"\n  tls_key_file: \""+keyPath+"\"\n")
	if err := os.WriteFile(filepath.Join(sb.home, ".peers", "relay-users.yaml"), relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}

	p := startBrokerTerminal(t, sb, "--relay")
	statusPath := filepath.Join(sb.runtimeDir(), "relay-status.json")
	var st relay.Status
	deadline := time.Now().Add(processTimeout)
	for {
		select {
		case <-p.exited:
			t.Fatalf("the relay exited before writing its status record (stderr: %s)", p.stderr.String())
		default:
		}
		var err error
		st, err = relay.ReadStatus(statusPath)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no status record within %s (stderr: %s)", processTimeout, p.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st.PID != p.cmd.Process.Pid {
		t.Errorf("status pid = %d, want %d", st.PID, p.cmd.Process.Pid)
	}
	if st.Level != "user" {
		t.Errorf("status level = %q, want user", st.Level)
	}
	if st.Listen == "" {
		t.Error("status listen is empty")
	}

	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	if code := p.wait(processTimeout); code != exitOK {
		t.Fatalf("service run --relay exit code after SIGTERM = %d, want %d (stderr: %s)", code, exitOK, p.stderr.String())
	}
	if _, err := os.Stat(statusPath); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the status record survived the orderly stop: %v", err)
	}
}

// TestRelayProcessKeyIssueReturnsAfterAdoption checks that relay key issue
// returns only once the running relay has adopted the key: at that moment the
// status record counts the key and a fourth line says the relay adopted it.
func TestRelayProcessKeyIssueReturnsAfterAdoption(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("service run --relay as root reads /etc/peers")
	}
	sb := newSandbox(t)
	certPath, keyPath := writeRelayCertificate(t, sb.home)
	relaySandboxConfig(t, sb, "relay:\n  listen: \"127.0.0.1:0\"\n  tls_cert_file: \""+certPath+"\"\n  tls_key_file: \""+keyPath+"\"\n")
	if err := os.WriteFile(filepath.Join(sb.home, ".peers", "relay-users.yaml"), relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}

	p := startBrokerTerminal(t, sb, "--relay")
	statusPath := filepath.Join(sb.runtimeDir(), "relay-status.json")
	deadline := time.Now().Add(processTimeout)
	for {
		select {
		case <-p.exited:
			t.Fatalf("the relay exited before writing its status record (stderr: %s)", p.stderr.String())
		default:
		}
		if _, err := relay.ReadStatus(statusPath); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no status record within %s (stderr: %s)", processTimeout, p.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	if res := runCLI(t, sb, processTimeout, "relay", "user", "add", "alice"); res.code != exitOK {
		t.Fatalf("relay user add exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitOK, res.stdout, res.stderr)
	}

	res := runCLI(t, sb, processTimeout, "relay", "key", "issue", "alice")
	if res.code != exitOK {
		t.Fatalf("relay key issue exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitOK, res.stdout, res.stderr)
	}
	st, err := relay.ReadStatus(statusPath)
	if err != nil {
		t.Fatalf("read the status record: %v", err)
	}
	if st.Keys != 1 {
		t.Errorf("status keys = %d right after the command returned, want 1 (the relay had not adopted the key)", st.Keys)
	}
	lines := strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("stdout has %d lines, want 4:\n%s", len(lines), res.stdout)
	}
	want := "The running user-level relay (pid " + strconv.Itoa(p.cmd.Process.Pid) + ") has adopted the key; it is in effect now."
	if lines[3] != want {
		t.Errorf("fourth line = %q, want %q", lines[3], want)
	}
}

// TestRelayProcessKeyIssueWithoutRelay checks that key issue with no relay
// running still prints the key and returns at once with the not-running line.
func TestRelayProcessKeyIssueWithoutRelay(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the system level reads /etc/peers")
	}
	sb := newSandbox(t)
	dir := filepath.Join(sb.home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("create relay directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "relay-users.yaml"), relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}

	if res := runCLI(t, sb, processTimeout, "relay", "user", "add", "alice"); res.code != exitOK {
		t.Fatalf("relay user add exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitOK, res.stdout, res.stderr)
	}
	res := runCLI(t, sb, processTimeout, "relay", "key", "issue", "alice")
	if res.code != exitOK {
		t.Fatalf("relay key issue exit code = %d, want %d (stdout %q, stderr %q)", res.code, exitOK, res.stdout, res.stderr)
	}
	lines := strings.Split(strings.TrimSuffix(res.stdout, "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("stdout has %d lines, want 4:\n%s", len(lines), res.stdout)
	}
	if want := "No user-level relay is running; the key takes effect when the relay starts."; lines[3] != want {
		t.Errorf("fourth line = %q, want %q", lines[3], want)
	}
}
