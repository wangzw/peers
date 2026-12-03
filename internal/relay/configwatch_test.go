package relay

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// syncBuffer is a bytes.Buffer safe for the watcher and the server's
// connection log writing from different goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// count returns how many times sub appears in the buffer.
func (s *syncBuffer) count(sub string) int { return strings.Count(s.String(), sub) }

// writeWatchCertificate generates a fresh self-signed certificate and writes
// its PEM certificate chain and PKCS #8 private key under dir.
func writeWatchCertificate(t *testing.T, dir, prefix string) (certPath, keyPath string, cert tls.Certificate) {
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
		Subject:               pkix.Name{CommonName: prefix + "-relay"},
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
	certPath = filepath.Join(dir, prefix+".crt")
	keyPath = filepath.Join(dir, prefix+".key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write certificate: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return certPath, keyPath, tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}
}

// watchConfigText renders a minimal relay configuration.
func watchConfigText(listen, certPath, keyPath, extra string) string {
	return fmt.Sprintf("relay:\n  listen: %q\n  tls_cert_file: %q\n  tls_key_file: %q\n%s",
		listen, certPath, keyPath, extra)
}

// writeWatchConfig rewrites the configuration file at path.
func writeWatchConfig(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write configuration: %v", err)
	}
}

// watchUsersFile writes a users file holding one enabled user with key key.
func watchUsersFile(t *testing.T, dir, key string) string {
	t.Helper()
	content := fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: \"00000001\"\n        hash: %q\n",
		relayusers.HashKey(key))
	path := filepath.Join(dir, "relay-users.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}
	return path
}

// watchHarness is one running relay server with the configuration watcher.
type watchHarness struct {
	srv    *server
	w      *configWatcher
	cfg    string
	level  *slog.LevelVar
	logs   *syncBuffer
	cancel context.CancelFunc
}

// startWatchHarness loads the configuration and certificate pair, binds on
// loopback port 0 and starts the watcher.
func startWatchHarness(t *testing.T, cfgPath string) *watchHarness {
	t.Helper()
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	pair, err := loadCertificatePair(cfg, cfgPath)
	if err != nil {
		t.Fatalf("loadCertificatePair: %v", err)
	}
	users, err := relayusers.Load(filepath.Join(filepath.Dir(cfgPath), "relay-users.yaml"))
	if err != nil {
		t.Fatalf("load users: %v", err)
	}
	logs := new(syncBuffer)
	level := new(slog.LevelVar)
	level.Set(logLevelValue(cfg.logLevel))
	raw := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log := runLogger(raw, level)
	ctx, cancel := context.WithCancel(context.Background())
	s, err := startServer(ctx, cfg, &pair, newKeyState(users.KeySet()), log)
	if err != nil {
		cancel()
		t.Fatalf("start server: %v", err)
	}
	paths := Paths{ConfigFile: cfgPath, UsersFile: filepath.Join(filepath.Dir(cfgPath), "relay-users.yaml")}
	w := startConfigWatch(ctx, s, paths, log, level)
	h := &watchHarness{srv: s, w: w, cfg: cfgPath, level: level, logs: logs, cancel: cancel}
	t.Cleanup(func() {
		cancel()
		s.wait()
		w.stop()
	})
	return h
}

// waitFor polls cond until it holds or the timeout passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timed out waiting for %s", what)
	}
}

// peerFingerprint returns the SPKI fingerprint of the certificate the relay at
// addr presents.
func peerFingerprint(addr string) (string, error) {
	conn, err := tls.Dial("tcp", addr, testTLSConfig())
	if err != nil {
		return "", err
	}
	defer func() { _ = conn.Close() }()
	leaf := conn.ConnectionState().PeerCertificates[0]
	spki, err := x509.MarshalPKIXPublicKey(leaf.PublicKey)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(spki)
	return hex.EncodeToString(sum[:]), nil
}

// expectedFingerprint computes the SPKI fingerprint of a generated pair.
func expectedFingerprint(cert tls.Certificate) string {
	spki, err := x509.MarshalPKIXPublicKey(cert.Leaf.PublicKey)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(spki)
	return hex.EncodeToString(sum[:])
}

// TestConfigWatchAdoptsValidConfig checks that a changed configuration file is
// reread after the quiet period and its values apply while the relay runs.
func TestConfigWatchAdoptsValidConfig(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := writeWatchCertificate(t, dir, "cert")
	watchUsersFile(t, dir, "prk_test")
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath,
		"limits:\n  attempts_per_minute: 7\n"))
	h := startWatchHarness(t, cfgPath)

	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath,
		"limits:\n  attempts_per_minute: 3\n"))
	waitFor(t, 5*time.Second, "the lowered attempts_per_minute", func() bool {
		return h.srv.cfg.Load().limits.attemptsPerMinute == 3
	})
}

// TestConfigWatchRejectsInvalidConfig checks that an invalid file is logged
// with its path and reason and the previous values stay.
func TestConfigWatchRejectsInvalidConfig(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := writeWatchCertificate(t, dir, "cert")
	watchUsersFile(t, dir, "prk_test")
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath,
		"limits:\n  attempts_per_minute: 7\n"))
	h := startWatchHarness(t, cfgPath)

	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath,
		"  unknown_key: 1\nlimits:\n  attempts_per_minute: 3\n"))
	waitFor(t, 5*time.Second, "the configuration reload warning", func() bool {
		return strings.Contains(h.logs.String(), "configuration reload failed")
	})
	if got := h.srv.cfg.Load().limits.attemptsPerMinute; got != 7 {
		t.Fatalf("attempts_per_minute = %d after an invalid reload, want 7", got)
	}
	if !strings.Contains(h.logs.String(), cfgPath) {
		t.Fatalf("warning does not name the configuration file: %s", h.logs.String())
	}
}

// TestConfigWatchLogLevelAppliesAtOnce checks that log.level takes effect on
// the running logger: warn hides Info lines and debug lets Debug lines through.
func TestConfigWatchLogLevelAppliesAtOnce(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := writeWatchCertificate(t, dir, "cert")
	watchUsersFile(t, dir, "prk_test")
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath, ""))
	h := startWatchHarness(t, cfgPath)

	// At info, a changed relay.listen is an Info line.
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:1", certPath, keyPath, ""))
	waitFor(t, 5*time.Second, "the relay.listen Info line", func() bool {
		return h.logs.count("relay.listen changed") == 1
	})

	// Switching to warn keeps the listener and stops Info lines at once.
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:1", certPath, keyPath, "log:\n  level: warn\n"))
	waitFor(t, 5*time.Second, "the warn level", func() bool {
		return h.srv.cfg.Load().logLevel == "warn"
	})
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:2", certPath, keyPath, "log:\n  level: warn\n"))
	time.Sleep(500 * time.Millisecond)
	if got := h.logs.count("relay.listen changed"); got != 1 {
		t.Fatalf("relay.listen Info lines = %d at warn, want 1", got)
	}
	if got := h.logs.count("configuration reloaded"); got != 0 {
		t.Fatalf("configuration reloaded Debug lines = %d at warn, want 0", got)
	}

	// Switching to debug lets Debug lines through.
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:2", certPath, keyPath, "log:\n  level: debug\n"))
	waitFor(t, 5*time.Second, "a Debug line at debug", func() bool {
		return h.logs.count("configuration reloaded") >= 1
	})
	if got := h.srv.cfg.Load().logLevel; got != "debug" {
		t.Fatalf("log level = %q, want debug", got)
	}
}

// TestConfigWatchListenChangeKeepsListener checks that a changed relay.listen
// is logged and does not rebind the running listener.
func TestConfigWatchListenChangeKeepsListener(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := writeWatchCertificate(t, dir, "cert")
	watchUsersFile(t, dir, "prk_test")
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath, ""))
	h := startWatchHarness(t, cfgPath)
	bound := h.srv.addr()

	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:1", certPath, keyPath, ""))
	waitFor(t, 5*time.Second, "the relay.listen log line", func() bool {
		return h.logs.count("takes effect at the next start") == 1
	})
	if got := h.srv.addr(); got != bound {
		t.Fatalf("bound address = %q after a relay.listen change, want %q", got, bound)
	}
}

// TestConfigWatchIgnoresOtherFiles checks that another file in a watched
// directory causes no reread and no log line.
func TestConfigWatchIgnoresOtherFiles(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := writeWatchCertificate(t, dir, "cert")
	watchUsersFile(t, dir, "prk_test")
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath,
		"limits:\n  attempts_per_minute: 7\n"))
	h := startWatchHarness(t, cfgPath)
	before := h.logs.String()

	// The Broker's configuration file shares the directory.
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("rubbish: [\n"), 0o600); err != nil {
		t.Fatalf("write the Broker's configuration file: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	if got := h.logs.String(); got != before {
		t.Fatalf("a file the relay does not watch caused a log line: %q", strings.TrimPrefix(got, before))
	}
	if got := h.srv.cfg.Load().limits.attemptsPerMinute; got != 7 {
		t.Fatalf("attempts_per_minute = %d after another file changed, want 7", got)
	}
}

// TestCertificateReloadReplacesPair checks that replacing both files presents
// the new pair on later handshakes while an earlier connection keeps working.
func TestCertificateReloadReplacesPair(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, cert1 := writeWatchCertificate(t, dir, "cert")
	watchUsersFile(t, dir, "prk_test")
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath, ""))
	h := startWatchHarness(t, cfgPath)

	oldConn := dialTestClient(t, h.srv.addr())
	want1 := expectedFingerprint(cert1)
	if got, err := peerFingerprint(h.srv.addr()); err != nil || got != want1 {
		t.Fatalf("fingerprint before the reload = %q, %v; want %q", got, err, want1)
	}

	_, newKeyPath, cert2 := writeWatchCertificate(t, dir, "cert2")
	newCertPath := filepath.Join(dir, "cert2.crt")
	// Replace both files; a burst within the quiet period reloads once.
	if err := os.WriteFile(keyPath, mustReadFile(t, newKeyPath), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, mustReadFile(t, newCertPath), 0o600); err != nil {
		t.Fatal(err)
	}
	want2 := expectedFingerprint(cert2)
	waitFor(t, 5*time.Second, "the new certificate on a later handshake", func() bool {
		got, err := peerFingerprint(h.srv.addr())
		return err == nil && got == want2
	})

	// The connection opened before the replacement still works.
	oldConn.sendHello(testHello(relaypb.ProtocolVersion, "prk_test"))
	if got := oldConn.readMessage().GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST {
		t.Fatalf("refusal on the old connection = %v, want BAD_REQUEST", got)
	}
}

// TestCertificateReloadRejectsMismatch checks that a key that does not match
// keeps the previous pair and logs a warning naming the file and the reason.
func TestCertificateReloadRejectsMismatch(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, cert1 := writeWatchCertificate(t, dir, "cert")
	watchUsersFile(t, dir, "prk_test")
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath, ""))
	h := startWatchHarness(t, cfgPath)

	_, newKeyPath, _ := writeWatchCertificate(t, dir, "cert2")
	if err := os.WriteFile(keyPath, mustReadFile(t, newKeyPath), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the certificate reload warning", func() bool {
		return strings.Contains(h.logs.String(), "certificate reload failed")
	})
	if !strings.Contains(h.logs.String(), keyPath) {
		t.Fatalf("warning does not name the key file: %s", h.logs.String())
	}
	want1 := expectedFingerprint(cert1)
	if got, err := peerFingerprint(h.srv.addr()); err != nil || got != want1 {
		t.Fatalf("fingerprint after a mismatched key = %q, %v; want the previous %q", got, err, want1)
	}
}

// fakeRelayTicker is a certificate comparison ticker a test fires on command.
type fakeRelayTicker struct{ ch chan time.Time }

func (f fakeRelayTicker) C() <-chan time.Time { return f.ch }
func (f fakeRelayTicker) Stop()               {}

// TestCertificateReloadRetargetedSymlinkAtTick checks that retargeting a
// symbolic link in a directory the relay does not watch is adopted at the next
// minute comparison.
func TestCertificateReloadRetargetedSymlinkAtTick(t *testing.T) {
	root := t.TempDir()
	linksDir := filepath.Join(root, "links")
	targetsDir := filepath.Join(root, "targets")
	for _, d := range []string{linksDir, filepath.Join(targetsDir, "a"), filepath.Join(targetsDir, "b")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	_, _, cert1 := writeWatchCertificate(t, filepath.Join(targetsDir, "a"), "cert")
	_, _, cert2 := writeWatchCertificate(t, filepath.Join(targetsDir, "b"), "cert")
	if err := os.Symlink(filepath.Join(targetsDir, "a"), filepath.Join(targetsDir, "current")); err != nil {
		t.Fatal(err)
	}
	certLink := filepath.Join(linksDir, "cert.crt")
	keyLink := filepath.Join(linksDir, "key.key")
	if err := os.Symlink(filepath.Join(targetsDir, "current", "cert.crt"), certLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(targetsDir, "current", "cert.key"), keyLink); err != nil {
		t.Fatal(err)
	}
	watchUsersFile(t, linksDir, "prk_test")
	cfgPath := filepath.Join(linksDir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certLink, keyLink, ""))

	ticker := fakeRelayTicker{ch: make(chan time.Time, 4)}
	oldTicker := newCertificateTicker
	newCertificateTicker = func(time.Duration) relayTicker { return ticker }
	t.Cleanup(func() { newCertificateTicker = oldTicker })

	h := startWatchHarness(t, cfgPath)
	want1 := expectedFingerprint(cert1)
	if got, err := peerFingerprint(h.srv.addr()); err != nil || got != want1 {
		t.Fatalf("fingerprint before retargeting = %q, %v; want %q", got, err, want1)
	}

	// Retarget the directory symlink in a directory the relay does not watch.
	if err := os.Remove(filepath.Join(targetsDir, "current")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(targetsDir, "b"), filepath.Join(targetsDir, "current")); err != nil {
		t.Fatal(err)
	}
	want2 := expectedFingerprint(cert2)
	ticker.ch <- time.Now()
	waitFor(t, 5*time.Second, "the retargeted certificate at the minute tick", func() bool {
		got, err := peerFingerprint(h.srv.addr())
		return err == nil && got == want2
	})
}

// TestConfigWatchMovesCertificateWatches checks that changing the certificate
// paths moves the watches: the old directory no longer triggers reloads and
// the new one does.
func TestConfigWatchMovesCertificateWatches(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := writeWatchCertificate(t, dir, "cert")
	watchUsersFile(t, dir, "prk_test")
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", certPath, keyPath, ""))
	h := startWatchHarness(t, cfgPath)

	newDir := t.TempDir()
	newCertPath, newKeyPath, cert2 := writeWatchCertificate(t, newDir, "cert")
	writeWatchConfig(t, cfgPath, watchConfigText("127.0.0.1:0", newCertPath, newKeyPath, ""))
	want2 := expectedFingerprint(cert2)
	waitFor(t, 5*time.Second, "the pair at the new paths", func() bool {
		got, err := peerFingerprint(h.srv.addr())
		return err == nil && got == want2
	})

	// A change in the old directory is no longer watched.
	writeWatchCertificate(t, dir, "cert3")
	if err := os.WriteFile(certPath, mustReadFile(t, filepath.Join(dir, "cert3.crt")), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, mustReadFile(t, filepath.Join(dir, "cert3.key")), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if got, err := peerFingerprint(h.srv.addr()); err != nil || got != want2 {
		t.Fatalf("fingerprint after a change in the unwatched old directory = %q, %v; want %q", got, err, want2)
	}

	// A change at the new paths is adopted.
	_, _, cert4 := writeWatchCertificate(t, newDir, "cert4")
	if err := os.WriteFile(newCertPath, mustReadFile(t, filepath.Join(newDir, "cert4.crt")), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(newKeyPath, mustReadFile(t, filepath.Join(newDir, "cert4.key")), 0o600); err != nil {
		t.Fatal(err)
	}
	want4 := expectedFingerprint(cert4)
	waitFor(t, 5*time.Second, "the pair at the new paths after a change", func() bool {
		got, err := peerFingerprint(h.srv.addr())
		return err == nil && got == want4
	})
}

// TestRunSurvivesInvalidConfigChange checks that Run keeps serving after an
// invalid configuration change and returns after its context ends.
func TestRunSurvivesInvalidConfigChange(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := writeWatchCertificate(t, dir, "cert")
	usersPath := watchUsersFile(t, dir, "prk_test")
	listen, err := reserveAddr()
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "relay.yaml")
	writeWatchConfig(t, cfgPath, watchConfigText(listen, certPath, keyPath, ""))
	logs := new(syncBuffer)
	log := slog.New(slog.NewJSONHandler(logs, nil))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	paths := Paths{ConfigFile: cfgPath, UsersFile: usersPath}
	go func() { done <- Run(ctx, Options{Paths: paths, Version: "test", Logger: log}) }()

	waitFor(t, 5*time.Second, "the relay to bind", func() bool {
		conn, err := net.Dial("tcp", listen)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	})
	writeWatchConfig(t, cfgPath, watchConfigText(listen, certPath, keyPath, "  unknown_key: 1\n"))
	time.Sleep(500 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("Run returned after an invalid configuration change: %v", err)
	default:
	}
	if !strings.Contains(logs.String(), "configuration reload failed") {
		t.Fatalf("no reload warning: %s", logs.String())
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after its context ended")
	}
}

// reserveAddr reserves a loopback port and returns its address.
func reserveAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr, nil
}

// mustReadFile returns the content of path or fails the test.
func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}
