package relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// writeTestCertificate writes a self-signed certificate and its key as PEM and
// returns the certificate, the certificate path and the key path.
func writeTestCertificate(t *testing.T, dir string) (tls.Certificate, string, string) {
	t.Helper()
	cert := testRelayCert(t)
	certPath := filepath.Join(dir, "relay.crt")
	keyPath := filepath.Join(dir, "relay.key")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatalf("marshal private key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("write certificate: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return cert, certPath, keyPath
}

// writeTestUsers writes a users and keys file with alice's key and carol's
// disabled key.
func writeTestUsers(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "relay-users.yaml")
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: %q
  carol:
    disabled: true
    keys:
      - id: %s
        hash: %q
`, aliceKeyID, relayusers.HashKey(aliceKey), carolKeyID, relayusers.HashKey(carolKey))
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}
	return path
}

// writeTestConfig writes a relay configuration file.
func writeTestConfig(t *testing.T, dir, listen, certPath, keyPath string) string {
	t.Helper()
	path := filepath.Join(dir, "relay.yaml")
	body := fmt.Sprintf("relay:\n  listen: %q\n  tls_cert_file: %q\n  tls_key_file: %q\n", listen, certPath, keyPath)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write configuration: %v", err)
	}
	return path
}

// testPaths returns the paths of a relay started for a test, with the lock and
// status record files in dir.
func testPaths(dir, configPath, usersPath string) Paths {
	return Paths{
		ConfigFile: configPath,
		UsersFile:  usersPath,
		LockFile:   filepath.Join(dir, "relay.lock"),
		StatusFile: filepath.Join(dir, "relay-status.json"),
	}
}

// startedRun is one Run execution in a test.
type startedRun struct {
	addr   string
	srv    *server
	cancel context.CancelFunc
	errs   chan error
	done   chan struct{}
}

// startTestRun starts Run on a loopback port and returns its address and
// server.
func startTestRun(t *testing.T, opts Options) *startedRun {
	t.Helper()
	addrCh := make(chan string, 1)
	var srv *server
	opts.onServer = func(s *server) { srv = s }
	opts.onListen = func(addr string) { addrCh <- addr }
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		errs <- Run(ctx, opts)
		close(done)
	}()

	select {
	case addr := <-addrCh:
		run := &startedRun{addr: addr, srv: srv, cancel: cancel, errs: errs, done: done}
		t.Cleanup(func() {
			cancel()
			<-done
		})
		return run
	case err := <-errs:
		cancel()
		t.Fatalf("Run returned %v before listening", err)
	}
	return nil
}

// stop cancels the context and checks that Run returned nil.
func (r *startedRun) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	if err := <-r.errs; err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
}

// TestRunServes checks that a valid configuration starts, presents the
// configured certificate, accepts a registration with a listed key and rejects
// a disabled user's key.
func TestRunServes(t *testing.T) {
	dir := t.TempDir()
	cert, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	logs := new(bytes.Buffer)

	run := startTestRun(t, Options{
		Paths:  testPaths(dir, configPath, usersPath),
		Logger: slog.New(slog.NewJSONHandler(logs, nil)),
	})

	pub, priv := testBrokerIdentity(t)
	c := dialTestClient(t, run.addr)
	if got := c.conn.ConnectionState().PeerCertificates[0].Raw; !bytes.Equal(got, cert.Certificate[0]) {
		t.Fatal("the relay did not present the configured certificate")
	}
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, c, run.addr, pub, priv)}
	c.sendHello(hello)
	expectRegistered(t, c.readMessage())

	_, msg := registerWith(t, run.addr, carolKey, pub, priv)
	expectRefused(t, msg, relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)

	run.stop(t)
	c.expectClosed()
	line := findLogLine(t, &testRelay{log: logs}, "relay: connection closed", map[string]string{
		"kind":         string(connKindRegistration),
		"close_reason": closeRelayStopping,
	})
	if line == nil {
		t.Error("no registration line with relay_stopping")
	}
}

// TestRunDefaultListen checks that the loaded configuration's default address
// is :17444 when relay.listen is unset.
func TestRunDefaultListen(t *testing.T) {
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	configPath := filepath.Join(dir, "relay.yaml")
	body := fmt.Sprintf("relay:\n  tls_cert_file: %q\n  tls_key_file: %q\n", certPath, keyPath)
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := cfg.Listen(); got != ":17444" {
		t.Errorf("Listen() = %q, want :17444", got)
	}
}

// TestRunStartErrors checks each start failure returns an error naming the item
// or file at fault.
func TestRunStartErrors(t *testing.T) {
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)

	t.Run("no certificate keys", func(t *testing.T) {
		path := filepath.Join(dir, "no-cert.yaml")
		if err := os.WriteFile(path, []byte("relay:\n  listen: \"127.0.0.1:0\"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		err := Run(context.Background(), Options{Paths: testPaths(dir, path, usersPath)})
		if err == nil || !strings.Contains(err.Error(), "relay.tls_cert_file is not set") {
			t.Fatalf("Run = %v, want relay.tls_cert_file is not set", err)
		}
	})

	t.Run("no key file key", func(t *testing.T) {
		path := filepath.Join(dir, "no-key.yaml")
		body := fmt.Sprintf("relay:\n  listen: \"127.0.0.1:0\"\n  tls_cert_file: %q\n", certPath)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		err := Run(context.Background(), Options{Paths: Paths{ConfigFile: path, UsersFile: usersPath}})
		if err == nil || !strings.Contains(err.Error(), "relay.tls_key_file is not set") {
			t.Fatalf("Run = %v, want relay.tls_key_file is not set", err)
		}
	})

	t.Run("missing certificate file", func(t *testing.T) {
		path := writeTestConfig(t, dir, "127.0.0.1:0", filepath.Join(dir, "nope.crt"), keyPath)
		err := Run(context.Background(), Options{Paths: testPaths(dir, path, usersPath)})
		if err == nil || !strings.Contains(err.Error(), "relay.tls_cert_file") {
			t.Fatalf("Run = %v, want a relay.tls_cert_file error", err)
		}
	})

	t.Run("missing key file", func(t *testing.T) {
		path := writeTestConfig(t, dir, "127.0.0.1:0", certPath, filepath.Join(dir, "nope.key"))
		err := Run(context.Background(), Options{Paths: testPaths(dir, path, usersPath)})
		if err == nil || !strings.Contains(err.Error(), "relay.tls_key_file") {
			t.Fatalf("Run = %v, want a relay.tls_key_file error", err)
		}
	})

	t.Run("key does not match", func(t *testing.T) {
		_, _, otherKey := writeTestCertificate(t, t.TempDir())
		path := writeTestConfig(t, dir, "127.0.0.1:0", certPath, otherKey)
		err := Run(context.Background(), Options{Paths: testPaths(dir, path, usersPath)})
		if err == nil || !strings.Contains(err.Error(), "does not match") {
			t.Fatalf("Run = %v, want a does-not-match error", err)
		}
	})

	t.Run("missing configuration file", func(t *testing.T) {
		err := Run(context.Background(), Options{Paths: testPaths(dir, filepath.Join(dir, "nope.yaml"), usersPath)})
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Run = %v, want os.ErrNotExist", err)
		}
	})

	t.Run("invalid configuration file", func(t *testing.T) {
		path := filepath.Join(dir, "invalid.yaml")
		if err := os.WriteFile(path, []byte("bogus: 1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		err := Run(context.Background(), Options{Paths: testPaths(dir, path, usersPath)})
		if err == nil || !strings.Contains(err.Error(), path) {
			t.Fatalf("Run = %v, want the configuration path", err)
		}
	})

	t.Run("missing users file", func(t *testing.T) {
		path := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
		err := Run(context.Background(), Options{Paths: testPaths(dir, path, filepath.Join(dir, "nope-users.yaml"))})
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Run = %v, want os.ErrNotExist", err)
		}
	})

	t.Run("invalid users file", func(t *testing.T) {
		path := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
		bad := filepath.Join(dir, "bad-users.yaml")
		if err := os.WriteFile(bad, []byte("users: hello\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		err := Run(context.Background(), Options{Paths: testPaths(dir, path, bad)})
		if err == nil || !strings.Contains(err.Error(), bad) {
			t.Fatalf("Run = %v, want the users file path", err)
		}
	})

	t.Run("address in use", func(t *testing.T) {
		r := newTestRelay(t, nil)
		addr := r.start(t)
		path := writeTestConfig(t, dir, addr, certPath, keyPath)
		err := Run(context.Background(), Options{Paths: testPaths(dir, path, usersPath)})
		if err == nil || !strings.Contains(err.Error(), "relay.listen") {
			t.Fatalf("Run = %v, want a relay.listen error", err)
		}
	})
}

// TestRunStatusWriteFailure checks that a first status write into a missing
// directory fails the run, names the file, logs startup_failed once, and
// releases the listen address before returning.
func TestRunStatusWriteFailure(t *testing.T) {
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve an address: %v", err)
	}
	addr := probe.Addr().String()
	if err := probe.Close(); err != nil {
		t.Fatalf("release the reserved address: %v", err)
	}

	configPath := writeTestConfig(t, dir, addr, certPath, keyPath)
	paths := testPaths(dir, configPath, usersPath)
	paths.StatusFile = filepath.Join(dir, "missing", "relay-status.json")
	logs := new(syncBuffer)
	err = Run(context.Background(), Options{
		Paths:  paths,
		Logger: slog.New(slog.NewJSONHandler(logs, nil)),
	})
	if err == nil || !strings.Contains(err.Error(), paths.StatusFile) {
		t.Fatalf("Run = %v, want an error naming %s", err, paths.StatusFile)
	}
	if got := countLines(decodedLines([]byte(logs.String())), "startup_failed", nil); got != 1 {
		t.Errorf("startup_failed lines = %d, want 1:\n%s", got, logs.String())
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("net.Listen(%s) after Run returned: %v", addr, err)
	}
	_ = listener.Close()
}

// TestRunNilLogger checks that a nil Logger runs and writes the run log to
// standard error.
func TestRunNilLogger(t *testing.T) {
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)

	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = writer
	defer func() { os.Stderr = old }()

	run := startTestRun(t, Options{Paths: testPaths(dir, configPath, usersPath)})
	_ = dialTestClient(t, run.addr)
	run.stop(t)
	_ = writer.Close()
	os.Stderr = old

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(data, []byte("relay:")) {
		t.Errorf("the run log on standard error is %q, want a relay line", data)
	}
}
