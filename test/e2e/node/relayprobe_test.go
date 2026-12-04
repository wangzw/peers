package node

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

type relayProbeTestCert struct {
	caPEM []byte
	cert  tls.Certificate
}

func newRelayProbeTestCert(t *testing.T, hosts ...string) relayProbeTestCert {
	t.Helper()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("node: generating the test authority key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "relay probe test authority"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("node: creating the test authority certificate: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("node: parsing the test authority certificate: %v", err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("node: generating the test leaf key: %v", err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "relay probe test relay"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	for _, host := range hosts {
		if ip := net.ParseIP(host); ip != nil {
			leafTemplate.IPAddresses = append(leafTemplate.IPAddresses, ip)
		} else {
			leafTemplate.DNSNames = append(leafTemplate.DNSNames, host)
		}
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("node: creating the test leaf certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatalf("node: parsing the test leaf certificate: %v", err)
	}
	return relayProbeTestCert{
		caPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		cert:  tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey, Leaf: leaf},
	}
}

func serveRelayProbeTLS(t *testing.T, cfg *tls.Config, handle func(*tls.Conn)) string {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	if err != nil {
		t.Fatalf("node: listening for the relay probe stand-in: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				server := conn.(*tls.Conn)
				if err := server.Handshake(); err != nil {
					return
				}
				if handle != nil {
					handle(server)
				}
			}()
		}
	}()
	return listener.Addr().String()
}

// redirectRelayProbeRoots points the probe's system bundle and trust directory
// at the given paths for the rest of the test.
func redirectRelayProbeRoots(t *testing.T, bundle, dir string) {
	t.Helper()
	oldBundle, oldDir := relayProbeSystemCABundle, relayProbeTrustDir
	relayProbeSystemCABundle = bundle
	relayProbeTrustDir = dir
	t.Cleanup(func() {
		relayProbeSystemCABundle = oldBundle
		relayProbeTrustDir = oldDir
	})
}

// TestProbeRelayReadsTheTrustDirectory checks that a probe without explicit
// roots verifies against the system bundle and every file in the trust
// directory, and fails when the authority is in neither.
func TestProbeRelayReadsTheTrustDirectory(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	other := newRelayProbeTestCert(t, "127.0.0.1")
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
		NextProtos:   []string{relaypb.ALPN},
	}, nil)

	writeFile := func(t *testing.T, path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatalf("node: writing %s: %v", path, err)
		}
	}

	t.Run("authority only in the trust directory", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeFile(t, bundle, other.caPEM)
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "test-ca.crt"), cert.caPEM)
		redirectRelayProbeRoots(t, bundle, dir)

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:    addr,
			Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
	})

	t.Run("authority only in the system bundle", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeFile(t, bundle, cert.caPEM)
		redirectRelayProbeRoots(t, bundle, t.TempDir())

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:    addr,
			Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
	})

	t.Run("authority in neither", func(t *testing.T) {
		bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		writeFile(t, bundle, other.caPEM)
		redirectRelayProbeRoots(t, bundle, t.TempDir())

		result, err := ProbeRelay(context.Background(), RelayProbeSpec{
			Addr:    addr,
			Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("a probe verified a relay whose authority is in neither place")
		}
	})
}

// TestAgentRelayProbeUsesItsOwnTrustDir checks that the agent's probe trusts
// the directory its child processes get and reads none when their environment
// carries no SSL_CERT_DIR.
func TestAgentRelayProbeUsesItsOwnTrustDir(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	other := newRelayProbeTestCert(t, "127.0.0.1")
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
	}, nil)
	bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
	if err := os.WriteFile(bundle, other.caPEM, 0o644); err != nil {
		t.Fatalf("node: writing the system bundle: %v", err)
	}
	redirectRelayProbeRoots(t, bundle, "")

	trustDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(trustDir, "test-ca.crt"), cert.caPEM, 0o644); err != nil {
		t.Fatalf("node: writing the test authority: %v", err)
	}

	probe := func(t *testing.T, extra map[string]string, wantErr bool) {
		t.Helper()
		tb := NewTB("relay-probe", t.TempDir())
		agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: extra}, os.Args[0], t.TempDir())
		t.Cleanup(func() { _ = agent.Close() })

		result, err := agent.ProbeRelay(RelayProbeSpec{Addr: addr, Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if wantErr && result.HandshakeErr == "" {
			t.Fatal("the probe verified the relay with no trust directory in the agent's environment")
		}
		if !wantErr && result.HandshakeErr != "" {
			t.Fatalf("handshake error: %s", result.HandshakeErr)
		}
	}

	probe(t, map[string]string{"SSL_CERT_DIR": trustDir}, false)
	probe(t, map[string]string{"SSL_CERT_DIR": ""}, true)
}

// TestProbeRelaySkipsUnreadableTrustDirEntries checks that a directory, a
// symlink to one, an unreadable file and a file that is not a certificate in
// the trust directory are skipped instead of failing the probe.
func TestProbeRelaySkipsUnreadableTrustDirEntries(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	other := newRelayProbeTestCert(t, "127.0.0.1")
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
	}, nil)
	bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
	if err := os.WriteFile(bundle, other.caPEM, 0o644); err != nil {
		t.Fatalf("node: writing the system bundle: %v", err)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "test-ca.crt"), cert.caPEM, 0o644); err != nil {
		t.Fatalf("node: writing the test authority: %v", err)
	}
	subdir := filepath.Join(dir, "subdir")
	if err := os.Mkdir(subdir, 0o755); err != nil {
		t.Fatalf("node: creating a subdirectory: %v", err)
	}
	if err := os.Symlink(subdir, filepath.Join(dir, "link-to-dir")); err != nil {
		t.Fatalf("node: creating a symlink to a directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "not-a-certificate"), []byte("not a certificate\n"), 0o644); err != nil {
		t.Fatalf("node: writing a non-certificate file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "unreadable.crt"), cert.caPEM, 0o000); err != nil {
		t.Fatalf("node: writing an unreadable file: %v", err)
	}
	redirectRelayProbeRoots(t, bundle, dir)

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:    addr,
		Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
}

// TestProbeRelayVerifiesRoots checks that a PEM root set verifies the leaf for
// its IP name and that another name fails.
func TestProbeRelayVerifiesRoots(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
		NextProtos:   []string{relaypb.ALPN},
	}, nil)

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: cert.caPEM,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	if result.ALPN != relaypb.ALPN {
		t.Errorf("ALPN = %q, want %q", result.ALPN, relaypb.ALPN)
	}
	if result.Answer != "" {
		t.Errorf("answer = %q, want empty", result.Answer)
	}
	sum := sha256.Sum256(cert.cert.Leaf.RawSubjectPublicKeyInfo)
	if want := hex.EncodeToString(sum[:]); result.Fingerprint != want {
		t.Errorf("fingerprint = %q, want %q", result.Fingerprint, want)
	}

	result, err = ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		ServerName: "wrong.example",
		RootCAsPEM: cert.caPEM,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay with a wrong server name: %v", err)
	}
	if result.HandshakeErr == "" {
		t.Fatal("a probe with a wrong server name completed the handshake")
	}
}

// TestProbeRelayPin checks that a pin matches in either letter case and that a
// wrong pin fails the handshake.
func TestProbeRelayPin(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
		NextProtos:   []string{relaypb.ALPN},
	}, nil)
	want := relayProbeSPKIFingerprint(cert.cert.Leaf)

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:        addr,
		Fingerprint: strings.ToUpper(want),
		Timeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay with a pin: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	if result.Fingerprint != want {
		t.Errorf("fingerprint = %q, want %q", result.Fingerprint, want)
	}

	result, err = ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:        addr,
		Fingerprint: strings.Repeat("0", 64),
		Timeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay with a wrong pin: %v", err)
	}
	if result.HandshakeErr == "" {
		t.Fatal("a probe with a wrong pin completed the handshake")
	}
}

// TestProbeRelayALPN checks that a relay without ALPN completes the handshake
// with none negotiated and that NoALPN offers none.
func TestProbeRelayALPN(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")

	// The relay offers no ALPN: the handshake completes with none negotiated.
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
	}, nil)
	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: cert.caPEM,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	if result.ALPN != "" {
		t.Errorf("ALPN = %q, want none", result.ALPN)
	}

	// NoALPN offers nothing to the relay.
	supported := make(chan []string, 1)
	addr = serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
		NextProtos:   []string{relaypb.ALPN},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			supported <- hello.SupportedProtos
			return nil, nil
		},
	}, nil)
	result, err = ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: cert.caPEM,
		NoALPN:     true,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay with NoALPN: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	if result.ALPN != "" {
		t.Errorf("ALPN = %q, want none", result.ALPN)
	}
	select {
	case offered := <-supported:
		if len(offered) != 0 {
			t.Errorf("the relay saw ALPN %v offered, want none", offered)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the relay never saw a ClientHello")
	}
}

// TestProbeRelayTLS12Only checks that a relay offering TLS 1.2 only fails the
// handshake.
func TestProbeRelayTLS12Only(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		MaxVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert.cert},
	}, nil)

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: cert.caPEM,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr == "" {
		t.Fatal("a probe of a TLS 1.2-only relay completed the handshake")
	}
}

// TestAgentProbeRelayRejectsTimeoutAboveItsBound checks that the agent refuses
// a probe whose timeout its own bound would cut short instead of answering
// "timeout" early.
func TestAgentProbeRelayRejectsTimeoutAboveItsBound(t *testing.T) {
	tb := NewTB("relay-probe", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir()}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	_, err := agent.ProbeRelay(RelayProbeSpec{
		Addr:    "127.0.0.1:1",
		Timeout: agentCallTimeout + time.Second,
	})
	if err == nil {
		t.Fatal("ProbeRelay accepted a timeout above the agent's bound")
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("ProbeRelay error = %v, want it to say the timeout exceeds the agent's bound", err)
	}
}

// TestProbeRelayDialAnswers checks that a key makes the probe send one Dial and
// that each server answer maps to its result.
func TestProbeRelayDialAnswers(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	cases := []struct {
		name      string
		answer    *relaypb.ServerMessage
		raw       []byte
		closeConn bool
		block     bool
		want      string
		wantRetry time.Duration
	}{
		{
			name:   "joined",
			answer: &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}},
			want:   "joined",
		},
		{
			name: "refused",
			answer: &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Refused{Refused: &relaypb.Refused{
				Reason:       relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT,
				RetryAfterMs: 3000,
			}}},
			want:      "REFUSE_REASON_USER_LIMIT",
			wantRetry: 3 * time.Second,
		},
		{
			name:   "unexpected pong",
			answer: &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Pong{Pong: &relaypb.Pong{}}},
			want:   "unexpected pong",
		},
		{
			name:   "unexpected join offer",
			answer: &relaypb.ServerMessage{Message: &relaypb.ServerMessage_JoinOffer{JoinOffer: &relaypb.JoinOffer{JoinId: make([]byte, 16)}}},
			want:   "unexpected join_offer",
		},
		{
			name:   "empty message",
			answer: &relaypb.ServerMessage{},
			want:   "bad frame",
		},
		{
			// A frame whose body does not decode is a bad frame, not a close.
			name: "bad frame",
			raw:  []byte{0, 0, 0, 2, 0xff, 0xff},
			want: "bad frame",
		},
		{name: "closed", closeConn: true, want: "closed"},
		{name: "timeout", block: true, want: "timeout"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hello := make(chan *relaypb.ClientHello, 1)
			block := make(chan struct{})
			t.Cleanup(func() { close(block) })
			addr := serveRelayProbeTLS(t, &tls.Config{
				MinVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{cert.cert},
				NextProtos:   []string{relaypb.ALPN},
			}, func(conn *tls.Conn) {
				first := &relaypb.ClientHello{}
				if err := relaypb.ReadFrame(conn, first); err != nil {
					return
				}
				select {
				case hello <- first:
				default:
				}
				if tc.block {
					<-block
					return
				}
				if tc.closeConn {
					return
				}
				if len(tc.raw) > 0 {
					_, _ = conn.Write(tc.raw)
					return
				}
				_ = relaypb.WriteFrame(conn, tc.answer)
			})

			timeout := 5 * time.Second
			if tc.block {
				timeout = 500 * time.Millisecond
			}
			result, err := ProbeRelay(context.Background(), RelayProbeSpec{
				Addr:       addr,
				RootCAsPEM: cert.caPEM,
				APIKey:     "prk_test_key",
				Timeout:    timeout,
			})
			if err != nil {
				t.Fatalf("ProbeRelay: %v", err)
			}
			if result.HandshakeErr != "" {
				t.Fatalf("handshake error: %s", result.HandshakeErr)
			}
			if result.Answer != tc.want {
				t.Errorf("answer = %q, want %q", result.Answer, tc.want)
			}
			if result.RetryAfter != tc.wantRetry {
				t.Errorf("retry after = %s, want %s", result.RetryAfter, tc.wantRetry)
			}

			select {
			case got := <-hello:
				if got.GetProtocolVersion() != relaypb.ProtocolVersion {
					t.Errorf("protocol_version = %d, want %d", got.GetProtocolVersion(), relaypb.ProtocolVersion)
				}
				if got.GetApiKey() != "prk_test_key" {
					t.Errorf("api_key = %q, want %q", got.GetApiKey(), "prk_test_key")
				}
				dial := got.GetDial()
				if dial == nil {
					t.Fatal("the ClientHello carries no Dial")
				}
				id := dial.GetRendezvousId()
				if len(id) != relayProbeIDLength {
					t.Fatalf("rendezvous id = %q, want %d characters", id, relayProbeIDLength)
				}
				for i := 0; i < len(id); i++ {
					if !strings.ContainsRune(relayProbeIDAlphabet, rune(id[i])) {
						t.Fatalf("rendezvous id %q holds %q, which is outside the alphabet", id, id[i])
					}
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the relay server received no ClientHello")
			}
		})
	}
}

// TestProbeRelayDialFrame checks that the Dial names the given rendezvous id
// and that the probe sends no second frame.
func TestProbeRelayDialFrame(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	const dialID = "0123456789abcdefghjkmnpqrstvwxyz"
	hello := make(chan *relaypb.ClientHello, 1)
	extra := make(chan bool, 1)
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
		NextProtos:   []string{relaypb.ALPN},
	}, func(conn *tls.Conn) {
		first := &relaypb.ClientHello{}
		if err := relaypb.ReadFrame(conn, first); err != nil {
			return
		}
		hello <- first
		joined := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}
		if err := relaypb.WriteFrame(conn, joined); err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		second := &relaypb.ServerMessage{}
		extra <- relaypb.ReadFrame(conn, second) == nil
	})

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: cert.caPEM,
		APIKey:     "prk_test_key",
		DialID:     dialID,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.Answer != "joined" {
		t.Fatalf("answer = %q, want joined", result.Answer)
	}

	select {
	case got := <-hello:
		if got.GetDial().GetRendezvousId() != dialID {
			t.Errorf("rendezvous id = %q, want %q", got.GetDial().GetRendezvousId(), dialID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the relay server received no ClientHello")
	}
	select {
	case second := <-extra:
		if second {
			t.Fatal("the probe sent a second frame")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the relay server did not finish reading")
	}
}

// TestProbeRelayKeyOnly checks that a key-only probe sends the key in a
// ClientHello with no request and reports the relay's authentication answer.
func TestProbeRelayKeyOnly(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	hello := make(chan *relaypb.ClientHello, 1)
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
		NextProtos:   []string{relaypb.ALPN},
	}, func(conn *tls.Conn) {
		first := &relaypb.ClientHello{}
		if err := relaypb.ReadFrame(conn, first); err != nil {
			return
		}
		hello <- first
		_ = relaypb.WriteFrame(conn, &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Refused{Refused: &relaypb.Refused{
			Reason: relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST,
		}}})
	})

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: cert.caPEM,
		APIKey:     "prk_test_key",
		KeyOnly:    true,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	if want := relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST.String(); result.Answer != want {
		t.Errorf("answer = %q, want %q", result.Answer, want)
	}
	select {
	case got := <-hello:
		if got.GetRequest() != nil {
			t.Fatalf("a key-only probe sent a request: %v", got.GetRequest())
		}
		if got.GetApiKey() != "prk_test_key" {
			t.Errorf("api_key = %q, want %q", got.GetApiKey(), "prk_test_key")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the relay server received no ClientHello")
	}
}

// TestProbeRelayNoKeySendsNothing checks that a probe without a key stops after
// the TLS handshake.
func TestProbeRelayNoKeySendsNothing(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	received := make(chan bool, 1)
	addr := serveRelayProbeTLS(t, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert.cert},
		NextProtos:   []string{relaypb.ALPN},
	}, func(conn *tls.Conn) {
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		message := &relaypb.ClientHello{}
		received <- relaypb.ReadFrame(conn, message) == nil
	})

	result, err := ProbeRelay(context.Background(), RelayProbeSpec{
		Addr:       addr,
		RootCAsPEM: cert.caPEM,
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	if result.Answer != "" {
		t.Errorf("answer = %q, want empty", result.Answer)
	}
	select {
	case got := <-received:
		if got {
			t.Fatal("a probe without a key sent a frame")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the relay server did not finish reading")
	}
}
