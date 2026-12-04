package node

import (
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func init() {
	registerStub("tls-handshake", runTLSHandshakeStub)
}

// runTLSHandshakeStub is the child of TestBaseEnvTrustDirReachesAChild: it
// completes a TLS handshake with STUB_TLS_ADDR using the default roots, which
// on Linux include every file in SSL_CERT_DIR.
func runTLSHandshakeStub() int {
	addr := os.Getenv("STUB_TLS_ADDR")
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "tls-handshake stub: address %q has no host: %v\n", addr, err)
		return 1
	}
	raw, err := (&net.Dialer{}).Dial("tcp", addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "tls-handshake stub: dialing %s: %v\n", addr, err)
		return 1
	}
	defer func() { _ = raw.Close() }()
	conn := tls.Client(raw, &tls.Config{MinVersion: tls.VersionTLS13, ServerName: host})
	defer func() { _ = conn.Close() }()
	if err := conn.Handshake(); err != nil {
		fmt.Fprintf(os.Stderr, "tls-handshake stub: handshake: %v\n", err)
		return 1
	}
	return 0
}

// TestBaseEnvTrustDirReachesAChild checks the assumption the trust directory
// rests on: a child started with Build's environment, whose SSL_CERT_DIR is
// redirected to a directory holding a test authority, verifies a server that
// authority signed with the default roots; the same child without the file does
// not.
func TestBaseEnvTrustDirReachesAChild(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
	}, nil)

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("node: locating the test binary: %v", err)
	}
	base := BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}
	buildChildEnv := func(trustDir string) []string {
		env := base.Build(map[string]string{
			"E2E_NODE_STUB": "tls-handshake",
			"STUB_TLS_ADDR": addr,
		})
		redirected := false
		for i, entry := range env {
			if strings.HasPrefix(entry, "SSL_CERT_DIR=") {
				env[i] = "SSL_CERT_DIR=" + trustDir
				redirected = true
			}
		}
		if !redirected {
			t.Fatal("node: Build's environment holds no SSL_CERT_DIR to redirect")
		}
		return env
	}
	run := func(env []string) (string, error) {
		cmd := exec.Command(exe)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	trustDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(trustDir, "test-ca.crt"), cert.caPEM, 0o644); err != nil {
		t.Fatalf("node: writing the test authority: %v", err)
	}
	if out, err := run(buildChildEnv(trustDir)); err != nil {
		t.Fatalf("the child did not verify a server signed by the authority in its trust directory: %v\n%s", err, out)
	}

	out, err := run(buildChildEnv(t.TempDir()))
	if err == nil {
		t.Fatal("the child verified the server without the authority")
	}
	if !strings.Contains(out, "certificate") {
		t.Fatalf("the child failed for a reason other than verification: %v\n%s", err, out)
	}
}
