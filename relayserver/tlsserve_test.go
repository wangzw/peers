package relayserver

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
	"net/http"
	"testing"
	"time"
)

// testTLSConfig makes a self-signed certificate for relay.example.
func testTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"relay.example"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}}
}

func TestSelfSignedMode(t *testing.T) {
	cfg := validConfig()
	cfg.Mode = ModeSelfSigned
	cfg.TLS = testTLSConfig(t)
	srv, err := New(cfg, validDeps())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	addr, _ := serveOn(t, srv)
	defer func() { _ = srv.Shutdown(context.Background()) }()

	// Broker-like client: TLS 1.3 and ALPN http/1.1.
	conn, err := tls.Dial("tcp", addr, &tls.Config{
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("broker-like handshake: %v", err)
	}
	if _, err := fmt.Fprintf(conn, "GET /v2/info HTTP/1.1\r\nHost: relay.example\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("info status = %d", resp.StatusCode)
	}
	_ = resp.Body.Close()
	_ = conn.Close()

	// TLS 1.2 is refused.
	if c, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true, MaxVersion: tls.VersionTLS12}); err == nil {
		_ = c.Close()
		t.Fatal("a TLS 1.2 handshake succeeded")
	}
	// ALPN h2 alone is refused.
	if c, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}}); err == nil {
		_ = c.Close()
		t.Fatal("a handshake offering only h2 succeeded")
	}
	// A ClientHello offering only relay protocol version 1 is counted.
	if c, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13, NextProtos: []string{relayV1ALPN}}); err == nil {
		_ = c.Close()
		t.Fatal("a handshake offering only relay protocol version 1 succeeded")
	}
	// A client that rejects the certificate is counted.
	if c, err := tls.Dial("tcp", addr, &tls.Config{ServerName: "relay.example", MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}}); err == nil {
		_ = c.Close()
		t.Fatal("a client that should reject the certificate completed the handshake")
	}

	time.Sleep(100 * time.Millisecond)
	relayV1, alert := 0, 0
	for _, summary := range srv.admission.summaries() {
		relayV1 += summary.reasons[reasonTLSRelayV1]
		alert += summary.reasons[reasonTLSAlert]
	}
	if relayV1 == 0 {
		t.Error("no connection was counted tls_relay_v1")
	}
	if alert == 0 {
		t.Error("no connection was counted tls_alert")
	}
}
