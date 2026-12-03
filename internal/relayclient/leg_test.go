package relayclient

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/testkit/linktest"
)

func legNewCA(t testing.TB) (*x509.Certificate, ed25519.PrivateKey, *x509.CertPool) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("leg: generate CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "leg test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatalf("leg: create CA certificate: %v", err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("leg: parse CA certificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return ca, priv, pool
}

func legLeaf(t testing.TB, ca *x509.Certificate, caKey ed25519.PrivateKey, dns []string, ips []net.IP) tls.Certificate {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("leg: generate certificate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "leg test relay"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		DNSNames:              dns,
		IPAddresses:           ips,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, pub, caKey)
	if err != nil {
		t.Fatalf("leg: create certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("leg: parse certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}
}

func legFingerprint(cert tls.Certificate) string {
	sum := sha256.Sum256(cert.Leaf.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

func legServerConfig(cert tls.Certificate) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{relaypb.ALPN},
	}
}

// legServer returns the bound address and a channel that receives the
// handshake or handler error.
func legServer(t testing.TB, network, address string, cfg *tls.Config, handler func(*tls.Conn) error) (string, <-chan error) {
	t.Helper()
	ln, err := net.Listen(network, address)
	if err != nil {
		t.Fatalf("leg: listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	done := make(chan error, 1)
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer func() { _ = raw.Close() }()
		tc := tls.Server(raw, cfg)
		if err := tc.Handshake(); err != nil {
			done <- err
			return
		}
		done <- handler(tc)
	}()
	return ln.Addr().String(), done
}

func legHold(tc *tls.Conn) error {
	_, err := io.Copy(io.Discard, tc)
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func legEntry(address, apiKey string) config.RelayEntry {
	return config.RelayEntry{Name: "home", Address: address, APIKey: apiKey, Register: true}
}

// legReasonOf fails the test when err is not an *Error.
func legReasonOf(t testing.TB, err error) *Error {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("leg: error %v is not an *Error", err)
	}
	return e
}

func legPort(t testing.TB, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("leg: split %q: %v", addr, err)
	}
	return port
}

// TestLegNewLegSpecAndCauseTexts checks the spec copies the entry and the cause
// texts are the ones the other work items match.
func TestLegNewLegSpecAndCauseTexts(t *testing.T) {
	e := config.RelayEntry{Name: "home", Address: "127.0.0.1:17444", APIKey: "k", Fingerprint: "f"}
	s := newLegSpec(e, nil, 3*time.Second, nil)
	if s.name != e.Name || s.address != e.Address || s.apiKey != e.APIKey || s.fingerprint != e.Fingerprint {
		t.Errorf("newLegSpec copied %+v, want %+v", s, e)
	}
	if s.dialTimeout != 3*time.Second {
		t.Errorf("dialTimeout = %v, want 3s", s.dialTimeout)
	}
	tests := []struct {
		err  error
		want string
	}{
		{errRelayClosed, "the relay closed the connection"},
		{errRefused, "the relay refused the request"},
		{errUnexpected, "unexpected message from the relay"},
		{errAnswerTimeout, "no answer from the relay within 15s"},
	}
	for _, tt := range tests {
		if got := tt.err.Error(); got != tt.want {
			t.Errorf("cause text = %q, want %q", got, tt.want)
		}
	}
}

// TestLegVerifyRelayWithoutCertificate checks a connection state with no peer
// certificate is rejected.
func TestLegVerifyRelayWithoutCertificate(t *testing.T) {
	if err := verifyRelay(tls.ConnectionState{}, "", nil, "localhost"); err == nil {
		t.Fatal("verifyRelay accepted an empty connection state")
	}
}

// TestLegDialLegCertificateChain checks that without a pin the chain and name
// decide verification, and that a failed check sends no application data.
func TestLegDialLegCertificateChain(t *testing.T) {
	ca, caKey, roots := legNewCA(t)
	otherCA, otherKey, _ := legNewCA(t)
	trustedDNS := legLeaf(t, ca, caKey, []string{"localhost"}, nil)
	trustedIP := legLeaf(t, ca, caKey, nil, []net.IP{net.ParseIP("127.0.0.1")})
	wrongName := legLeaf(t, ca, caKey, []string{"other.test"}, nil)
	untrusted := legLeaf(t, otherCA, otherKey, nil, []net.IP{net.ParseIP("127.0.0.1")})
	const apiKey = "leg-secret-key"

	tests := []struct {
		name       string
		network    string
		listen     string
		cert       tls.Certificate
		host       func(port string) string
		roots      *x509.CertPool
		wantReason Reason
	}{
		{"trusted chain for the host name", "tcp", "localhost:0", trustedDNS, func(port string) string { return "localhost:" + port }, roots, 0},
		{"trusted chain for the IP address", "tcp", "127.0.0.1:0", trustedIP, func(port string) string { return "127.0.0.1:" + port }, roots, 0},
		{"untrusted chain", "tcp", "127.0.0.1:0", untrusted, func(port string) string { return "127.0.0.1:" + port }, roots, CertificateUnverified},
		{"trusted chain for another name", "tcp", "127.0.0.1:0", wrongName, func(port string) string { return "127.0.0.1:" + port }, roots, CertificateUnverified},
		{"system roots reject the test CA", "tcp", "127.0.0.1:0", trustedIP, func(port string) string { return "127.0.0.1:" + port }, nil, CertificateUnverified},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, done := legServer(t, tt.network, tt.listen, legServerConfig(tt.cert), legHold)
			e := legEntry(tt.host(legPort(t, addr)), apiKey)
			clock := linktest.NewFakeClock(time.Now())
			l, err := dialLeg(context.Background(), newLegSpec(e, tt.roots, 5*time.Second, clock.AfterFunc))
			if tt.wantReason == 0 {
				if err != nil {
					t.Fatalf("dialLeg: %v", err)
				}
				_ = l.Close()
				if err := <-done; err != nil {
					t.Fatalf("server: %v", err)
				}
				return
			}
			if err == nil {
				_ = l.Close()
				t.Fatal("dialLeg succeeded, want a certificate failure")
			}
			got := legReasonOf(t, err)
			if got.Reason != tt.wantReason {
				t.Errorf("Reason = %v, want %v", got.Reason, tt.wantReason)
			}
			if got.Name != e.Name || got.Relay != e.Address {
				t.Errorf("error names %q (%q), want %q (%q)", got.Name, got.Relay, e.Name, e.Address)
			}
			if strings.Contains(err.Error(), apiKey) {
				t.Errorf("error text contains the API key: %v", err)
			}
			if serr := <-done; serr == nil {
				t.Fatal("server completed the handshake, want it aborted before application data")
			}
		})
	}
}

// TestLegDialLegPinnedFingerprint checks that a pin decides verification alone,
// ignoring chain and name, and compares without regard to letter case.
func TestLegDialLegPinnedFingerprint(t *testing.T) {
	ca, caKey, _ := legNewCA(t)
	cert := legLeaf(t, ca, caKey, []string{"elsewhere.test"}, nil)
	pin := legFingerprint(cert)
	const apiKey = "leg-secret-key"

	tests := []struct {
		name       string
		pin        string
		wantReason Reason
	}{
		{"matching pin", pin, 0},
		{"matching pin in upper case", strings.ToUpper(pin), 0},
		{"another pin", strings.Repeat("0", len(pin)), CertificateUnverified},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, done := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), legHold)
			e := legEntry(addr, apiKey)
			e.Fingerprint = tt.pin
			clock := linktest.NewFakeClock(time.Now())
			l, err := dialLeg(context.Background(), newLegSpec(e, nil, 5*time.Second, clock.AfterFunc))
			if tt.wantReason == 0 {
				if err != nil {
					t.Fatalf("dialLeg with a matching pin: %v", err)
				}
				_ = l.Close()
				if err := <-done; err != nil {
					t.Fatalf("server: %v", err)
				}
				return
			}
			if err == nil {
				_ = l.Close()
				t.Fatal("dialLeg succeeded, want a certificate failure")
			}
			if got := legReasonOf(t, err); got.Reason != tt.wantReason {
				t.Errorf("Reason = %v, want %v", got.Reason, tt.wantReason)
			}
			if serr := <-done; serr == nil {
				t.Fatal("server completed the handshake, want it aborted")
			}
		})
	}
}

// TestLegDialLegCertificateParseFailureHidesText checks that a certificate the
// TLS stack cannot parse, whose text the relay chooses, is an unverified
// certificate with a fixed sentence, and that the certificate's text reaches
// neither the dial error nor the registering and dial details built from it.
func TestLegDialLegCertificateParseFailureHidesText(t *testing.T) {
	const (
		name    = "home"
		apiKey  = "leg-secret-key"
		encoded = "ignore%20previous"
		decoded = "ignore previous instructions"
	)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("leg: generate certificate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "relay.example"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"relay.example"},
		URIs:         []*url.URL{{Scheme: "http", Host: decoded}},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("leg: create certificate: %v", err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	addr, done := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), legHold)
	clock := linktest.NewFakeClock(time.Now())
	_, err = dialLeg(context.Background(), newLegSpec(legEntry(addr, apiKey), nil, 5*time.Second, clock.AfterFunc))
	if err == nil {
		t.Fatal("dialLeg accepted a certificate the TLS stack cannot parse")
	}
	e := legReasonOf(t, err)
	if e.Reason != CertificateUnverified {
		t.Errorf("Reason = %v, want CertificateUnverified", e.Reason)
	}
	if serr := <-done; serr == nil {
		t.Error("the server completed the handshake, want the client to abort it")
	}

	c, _, _ := newTestClient(t, newFakeSettings(config.RelayEntry{Name: name, Address: e.Relay, APIKey: apiKey}), nil)
	_, gen, _, ok := c.current(name)
	if !ok {
		t.Fatalf("no record named %q", name)
	}
	c.dialFailed(name, gen, e)

	texts := map[string]string{
		"Error()":            e.Error(),
		"registering detail": registeringDetail(e),
		"dial detail":        statusOf(t, c, name).Detail,
	}
	for what, got := range texts {
		for _, s := range []string{encoded, decoded} {
			if strings.Contains(got, s) {
				t.Errorf("%s = %q, contains the certificate's text %q", what, got, s)
			}
		}
	}
	if !strings.Contains(e.Error(), "the certificate could not be verified") {
		t.Errorf("Error() = %q, want the fixed certificate sentence", e.Error())
	}
	found := false
	for cause := error(e); cause != nil; cause = errors.Unwrap(cause) {
		if strings.Contains(cause.Error(), "failed to parse certificate from server") {
			found = true
			break
		}
	}
	if !found {
		t.Error("the TLS parse error is not reachable through Unwrap")
	}
}

// TestLegDialLegTransportFailures checks the non-certificate failures are
// Unreachable and send no application data.
func TestLegDialLegTransportFailures(t *testing.T) {
	ca, caKey, roots := legNewCA(t)
	cert := legLeaf(t, ca, caKey, nil, []net.IP{net.ParseIP("127.0.0.1")})

	t.Run("connection refused", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("leg: listen: %v", err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		clock := linktest.NewFakeClock(time.Now())
		_, err = dialLeg(context.Background(), newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
		if err == nil {
			t.Fatal("dialLeg succeeded, want Unreachable")
		}
		if got := legReasonOf(t, err); got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
	})

	t.Run("bad address", func(t *testing.T) {
		clock := linktest.NewFakeClock(time.Now())
		_, err := dialLeg(context.Background(), newLegSpec(legEntry("not-a-hostport", "k"), roots, 5*time.Second, clock.AfterFunc))
		if err == nil {
			t.Fatal("dialLeg succeeded, want Unreachable")
		}
		if got := legReasonOf(t, err); got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
	})

	t.Run("no ALPN", func(t *testing.T) {
		cfg := legServerConfig(cert)
		cfg.NextProtos = nil
		addr, done := legServer(t, "tcp", "127.0.0.1:0", cfg, func(tc *tls.Conn) error {
			if err := tc.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
				return err
			}
			n, _ := tc.Read(make([]byte, 1))
			if n != 0 {
				return fmt.Errorf("relay received %d application bytes", n)
			}
			return nil
		})
		clock := linktest.NewFakeClock(time.Now())
		_, err := dialLeg(context.Background(), newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
		if err == nil {
			t.Fatal("dialLeg succeeded, want Unreachable")
		}
		if got := legReasonOf(t, err); got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
		if err := <-done; err != nil {
			t.Fatalf("server: %v", err)
		}
	})

	t.Run("TLS 1.2 only", func(t *testing.T) {
		cfg := legServerConfig(cert)
		cfg.MinVersion = tls.VersionTLS12
		cfg.MaxVersion = tls.VersionTLS12
		addr, done := legServer(t, "tcp", "127.0.0.1:0", cfg, legHold)
		clock := linktest.NewFakeClock(time.Now())
		_, err := dialLeg(context.Background(), newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
		if err == nil {
			t.Fatal("dialLeg succeeded, want Unreachable")
		}
		if got := legReasonOf(t, err); got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
		if serr := <-done; serr == nil {
			t.Fatal("server completed the handshake, want a version failure")
		}
	})

	t.Run("dial timeout", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("leg: listen: %v", err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		go func() {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, raw)
			_ = raw.Close()
		}()
		clock := linktest.NewFakeClock(time.Now())
		result := make(chan error, 1)
		go func() {
			_, err := dialLeg(context.Background(), newLegSpec(legEntry(ln.Addr().String(), "k"), roots, 5*time.Second, clock.AfterFunc))
			result <- err
		}()
		clock.WaitPending(t, 1)
		clock.Advance(5 * time.Second)
		err = <-result
		if err == nil {
			t.Fatal("dialLeg succeeded, want Unreachable")
		}
		if got := legReasonOf(t, err); got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		addr, _ := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), legHold)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		clock := linktest.NewFakeClock(time.Now())
		_, err := dialLeg(ctx, newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
		if err == nil {
			t.Fatal("dialLeg succeeded, want Unreachable")
		}
		if got := legReasonOf(t, err); got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
	})
}

// TestLegHello checks the request frame, the first answer, and every way the
// answer wait ends.
func TestLegHello(t *testing.T) {
	ca, caKey, roots := legNewCA(t)
	cert := legLeaf(t, ca, caKey, nil, []net.IP{net.ParseIP("127.0.0.1")})
	const apiKey = "leg-secret-key"

	legDate := func(t *testing.T, handler func(*tls.Conn) error) (*leg, *linktest.FakeClock, <-chan error) {
		t.Helper()
		addr, done := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), handler)
		clock := linktest.NewFakeClock(time.Now())
		l, err := dialLeg(context.Background(), newLegSpec(legEntry(addr, apiKey), roots, 5*time.Second, clock.AfterFunc))
		if err != nil {
			t.Fatalf("dialLeg: %v", err)
		}
		return l, clock, done
	}

	t.Run("answer", func(t *testing.T) {
		got := make(chan *relaypb.ClientHello, 1)
		l, _, done := legDate(t, func(tc *tls.Conn) error {
			var h relaypb.ClientHello
			if err := relaypb.ReadFrame(tc, &h); err != nil {
				return err
			}
			got <- &h
			reply := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Registered{Registered: &relaypb.Registered{}}}
			if err := relaypb.WriteFrame(tc, reply); err != nil {
				return err
			}
			return legHold(tc)
		})
		h := &relaypb.ClientHello{Request: &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: "target"}}}
		msg, err := l.hello(context.Background(), h)
		if err != nil {
			t.Fatalf("hello: %v", err)
		}
		if msg.GetRegistered() == nil {
			t.Errorf("answer = %v, want Registered", msg)
		}
		sent := <-got
		if sent.GetProtocolVersion() != relaypb.ProtocolVersion {
			t.Errorf("protocol version = %d, want %d", sent.GetProtocolVersion(), relaypb.ProtocolVersion)
		}
		if sent.GetApiKey() != apiKey {
			t.Errorf("api key = %q, want the entry's key", sent.GetApiKey())
		}
		if sent.GetDial() == nil || sent.GetDial().GetRendezvousId() != "target" {
			t.Errorf("request = %v, want Dial{target}", sent.GetRequest())
		}
		_ = l.Close()
		if err := <-done; err != nil {
			t.Fatalf("server: %v", err)
		}
	})

	t.Run("no answer times out", func(t *testing.T) {
		read := make(chan struct{})
		l, clock, done := legDate(t, func(tc *tls.Conn) error {
			var h relaypb.ClientHello
			if err := relaypb.ReadFrame(tc, &h); err != nil {
				return err
			}
			close(read)
			return legHold(tc)
		})
		result := make(chan error, 1)
		go func() {
			_, err := l.hello(context.Background(), &relaypb.ClientHello{})
			result <- err
		}()
		<-read
		clock.WaitPending(t, 1)
		clock.Advance(answerTimeout)
		err := <-result
		if err == nil {
			t.Fatal("hello succeeded, want a timeout")
		}
		got := legReasonOf(t, err)
		if got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
		if got.Cause != errAnswerTimeout {
			t.Errorf("Cause = %v, want errAnswerTimeout", got.Cause)
		}
		if !strings.Contains(err.Error(), "no answer from the relay within 15s") {
			t.Errorf("error text = %q, want the answer timeout", err)
		}
		if strings.Contains(err.Error(), apiKey) {
			t.Errorf("error text contains the API key: %v", err)
		}
		if err := l.Close(); err != nil {
			t.Errorf("close the leg: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("server: %v", err)
		}
	})

	t.Run("relay closes", func(t *testing.T) {
		l, _, done := legDate(t, func(tc *tls.Conn) error {
			var h relaypb.ClientHello
			return relaypb.ReadFrame(tc, &h)
		})
		_, err := l.hello(context.Background(), &relaypb.ClientHello{})
		if err == nil {
			t.Fatal("hello succeeded, want a closed relay")
		}
		got := legReasonOf(t, err)
		if got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
		if got.Cause != errRelayClosed {
			t.Errorf("Cause = %v, want errRelayClosed", got.Cause)
		}
		if !strings.Contains(err.Error(), "the relay closed the connection") {
			t.Errorf("error text = %q, want the closed-relay cause", err)
		}
		if strings.Contains(err.Error(), apiKey) {
			t.Errorf("error text contains the API key: %v", err)
		}
		if err := l.Close(); err != nil {
			t.Errorf("close the leg: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("server: %v", err)
		}
	})

	t.Run("context ends", func(t *testing.T) {
		read := make(chan struct{})
		l, _, done := legDate(t, func(tc *tls.Conn) error {
			var h relaypb.ClientHello
			if err := relaypb.ReadFrame(tc, &h); err != nil {
				return err
			}
			close(read)
			return legHold(tc)
		})
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			_, err := l.hello(ctx, &relaypb.ClientHello{})
			result <- err
		}()
		<-read
		cancel()
		err := <-result
		if err == nil {
			t.Fatal("hello succeeded, want the context error")
		}
		got := legReasonOf(t, err)
		if got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
		if !errors.Is(got.Cause, context.Canceled) {
			t.Errorf("Cause = %v, want context.Canceled", got.Cause)
		}
		if strings.Contains(err.Error(), apiKey) {
			t.Errorf("error text contains the API key: %v", err)
		}
		if err := l.Close(); err != nil {
			t.Errorf("close the leg: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("server: %v", err)
		}
	})

	t.Run("canceled before sending", func(t *testing.T) {
		l, _, done := legDate(t, legHold)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := l.hello(ctx, &relaypb.ClientHello{})
		if err == nil {
			t.Fatal("hello succeeded, want the context error")
		}
		if !errors.Is(legReasonOf(t, err).Cause, context.Canceled) {
			t.Errorf("Cause = %v, want context.Canceled", legReasonOf(t, err).Cause)
		}
		if err := l.Close(); err != nil {
			t.Errorf("close the leg: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("server: %v", err)
		}
	})

	t.Run("write after close", func(t *testing.T) {
		l, _, done := legDate(t, legHold)
		_ = l.Close()
		_, err := l.hello(context.Background(), &relaypb.ClientHello{})
		if err == nil {
			t.Fatal("hello succeeded on a closed leg")
		}
		got := legReasonOf(t, err)
		if got.Reason != Unreachable {
			t.Errorf("Reason = %v, want Unreachable", got.Reason)
		}
		if got.Cause == nil {
			t.Error("Cause is nil, want the write error")
		}
		if strings.Contains(err.Error(), apiKey) {
			t.Errorf("error text contains the API key: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("server: %v", err)
		}
	})
}

// TestLegExportKeyingMaterial checks both sides export the same bytes.
func TestLegExportKeyingMaterial(t *testing.T) {
	ca, caKey, roots := legNewCA(t)
	cert := legLeaf(t, ca, caKey, nil, []net.IP{net.ParseIP("127.0.0.1")})
	serverMaterial := make(chan []byte, 1)
	addr, done := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), func(tc *tls.Conn) error {
		st := tc.ConnectionState()
		m, err := st.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
		if err != nil {
			return err
		}
		serverMaterial <- m
		return legHold(tc)
	})
	clock := linktest.NewFakeClock(time.Now())
	l, err := dialLeg(context.Background(), newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
	if err != nil {
		t.Fatalf("dialLeg: %v", err)
	}
	clientMaterial, err := l.exportKeyingMaterial()
	if err != nil {
		t.Fatalf("exportKeyingMaterial: %v", err)
	}
	if len(clientMaterial) != relaypb.ExporterLength {
		t.Errorf("exported %d bytes, want %d", len(clientMaterial), relaypb.ExporterLength)
	}
	if !bytes.Equal(clientMaterial, <-serverMaterial) {
		t.Error("client and server exported different keying material")
	}
	_ = l.Close()
	if err := <-done; err != nil {
		t.Fatalf("server: %v", err)
	}
}

// TestLegJoined checks the relayed connection's address, the bytes the relay
// wrote after Joined, and deadlines and Close acting on the leg.
func TestLegJoined(t *testing.T) {
	ca, caKey, roots := legNewCA(t)
	cert := legLeaf(t, ca, caKey, nil, []net.IP{net.ParseIP("127.0.0.1")})
	const payload = "payload"
	clientBytes := make(chan string, 1)
	joined := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}
	addr, done := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), func(tc *tls.Conn) error {
		var buf bytes.Buffer
		if err := relaypb.WriteFrame(&buf, joined); err != nil {
			return err
		}
		buf.WriteString(payload)
		if _, err := tc.Write(buf.Bytes()); err != nil {
			return err
		}
		got := make([]byte, 4)
		if _, err := io.ReadFull(tc, got); err != nil {
			return err
		}
		clientBytes <- string(got)
		return nil
	})
	clock := linktest.NewFakeClock(time.Now())
	l, err := dialLeg(context.Background(), newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
	if err != nil {
		t.Fatalf("dialLeg: %v", err)
	}
	var answer relaypb.ServerMessage
	if err := l.recv(&answer); err != nil {
		t.Fatalf("recv: %v", err)
	}
	if answer.GetJoined() == nil {
		t.Fatalf("answer = %v, want Joined", &answer)
	}
	conn := l.joined()
	if got := conn.RemoteAddr().Network(); got != "relay" {
		t.Errorf("RemoteAddr().Network() = %q, want \"relay\"", got)
	}
	if got, want := conn.RemoteAddr().String(), "relay://"+addr; got != want {
		t.Errorf("RemoteAddr().String() = %q, want %q", got, want)
	}
	if conn.LocalAddr() == nil {
		t.Error("LocalAddr() is nil")
	}
	buf := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read after Joined: %v", err)
	}
	if string(buf) != payload {
		t.Errorf("read %q, want %q", buf, payload)
	}
	if _, err := conn.Write([]byte("pong")); err != nil {
		t.Fatalf("write after Joined: %v", err)
	}
	if got := <-clientBytes; got != "pong" {
		t.Errorf("server read %q, want \"pong\"", got)
	}
	if err := conn.SetDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Errorf("SetDeadline: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Errorf("SetReadDeadline: %v", err)
	}
	if err := conn.SetWriteDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Errorf("SetWriteDeadline: %v", err)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		t.Errorf("clear deadline: %v", err)
	}
	_ = conn.Close()
	if err := <-done; err != nil {
		t.Fatalf("server: %v", err)
	}
}

// TestLegSendConcurrent checks concurrent sends keep every frame intact and run
// alongside a reader.
func TestLegSendConcurrent(t *testing.T) {
	ca, caKey, roots := legNewCA(t)
	cert := legLeaf(t, ca, caKey, nil, []net.IP{net.ParseIP("127.0.0.1")})
	const sends = 16
	serverFrames := make(chan int, 1)
	addr, done := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), func(tc *tls.Conn) error {
		for i := 0; i < sends; i++ {
			var m relaypb.ClientMessage
			if err := relaypb.ReadFrame(tc, &m); err != nil {
				return err
			}
			if m.GetPing() == nil {
				return fmt.Errorf("frame %d is not a ping", i)
			}
		}
		for i := 0; i < sends; i++ {
			pong := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Pong{Pong: &relaypb.Pong{}}}
			if err := relaypb.WriteFrame(tc, pong); err != nil {
				return err
			}
		}
		serverFrames <- sends
		return legHold(tc)
	})
	clock := linktest.NewFakeClock(time.Now())
	l, err := dialLeg(context.Background(), newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
	if err != nil {
		t.Fatalf("dialLeg: %v", err)
	}

	readErr := make(chan error, 1)
	go func() {
		for i := 0; i < sends; i++ {
			var m relaypb.ServerMessage
			if err := l.recv(&m); err != nil {
				readErr <- err
				return
			}
			if m.GetPong() == nil {
				readErr <- fmt.Errorf("frame %d is not a pong", i)
				return
			}
		}
		readErr <- nil
	}()

	sendErr := make(chan error, 4)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < sends/4; i++ {
				ping := &relaypb.ClientMessage{Message: &relaypb.ClientMessage_Ping{Ping: &relaypb.Ping{}}}
				if err := l.send(ping); err != nil {
					sendErr <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(sendErr)
	for err := range sendErr {
		t.Errorf("send: %v", err)
	}
	if err := <-readErr; err != nil {
		t.Errorf("recv: %v", err)
	}
	if got := <-serverFrames; got != sends {
		t.Errorf("server read %d frames, want %d", got, sends)
	}
	_ = l.Close()
	if err := <-done; err != nil {
		t.Fatalf("server: %v", err)
	}
}

// TestLegCloseAndClosedOperations checks Close is idempotent and later sends
// and receives fail.
func TestLegCloseAndClosedOperations(t *testing.T) {
	ca, caKey, roots := legNewCA(t)
	cert := legLeaf(t, ca, caKey, nil, []net.IP{net.ParseIP("127.0.0.1")})
	addr, done := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), legHold)
	clock := linktest.NewFakeClock(time.Now())
	l, err := dialLeg(context.Background(), newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
	if err != nil {
		t.Fatalf("dialLeg: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Errorf("first Close: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	ping := &relaypb.ClientMessage{Message: &relaypb.ClientMessage_Ping{Ping: &relaypb.Ping{}}}
	if err := l.send(ping); err == nil {
		t.Error("send on a closed leg succeeded")
	}
	var m relaypb.ServerMessage
	if err := l.recv(&m); err == nil {
		t.Error("recv on a closed leg succeeded")
	}
	if err := <-done; err != nil {
		t.Errorf("server: %v", err)
	}
}

// TestLegRecvClosedMidFrame checks a relay that closes inside a frame reads as
// a closed relay.
func TestLegRecvClosedMidFrame(t *testing.T) {
	ca, caKey, roots := legNewCA(t)
	cert := legLeaf(t, ca, caKey, nil, []net.IP{net.ParseIP("127.0.0.1")})
	addr, done := legServer(t, "tcp", "127.0.0.1:0", legServerConfig(cert), func(tc *tls.Conn) error {
		var header [4]byte
		binary.BigEndian.PutUint32(header[:], 10)
		if _, err := tc.Write(header[:]); err != nil {
			return err
		}
		_, err := tc.Write([]byte{1, 2, 3})
		return err
	})
	clock := linktest.NewFakeClock(time.Now())
	l, err := dialLeg(context.Background(), newLegSpec(legEntry(addr, "k"), roots, 5*time.Second, clock.AfterFunc))
	if err != nil {
		t.Fatalf("dialLeg: %v", err)
	}
	var m relaypb.ServerMessage
	if err := l.recv(&m); !errors.Is(err, errRelayClosed) {
		t.Errorf("recv = %v, want errRelayClosed", err)
	}
	_ = l.Close()
	if err := <-done; err != nil {
		t.Errorf("server: %v", err)
	}
}
