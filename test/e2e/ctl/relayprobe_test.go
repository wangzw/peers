package ctl_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// selfSignedRelayCert returns a self-signed relay certificate and its
// SubjectPublicKeyInfo fingerprint.
func selfSignedRelayCert(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	cert, err := node.NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node.NewSelfSignedCert: %v", err)
	}
	sum := sha256.Sum256(cert.Leaf.RawSubjectPublicKeyInfo)
	return cert, hex.EncodeToString(sum[:])
}

func serveCtlRelayProbe(t *testing.T, cert tls.Certificate, hellos chan<- *relaypb.ClientHello) string {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{relaypb.ALPN},
	})
	if err != nil {
		t.Fatalf("listening for the relay probe stand-in: %v", err)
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
				hello := &relaypb.ClientHello{}
				if err := relaypb.ReadFrame(server, hello); err != nil {
					return
				}
				hellos <- hello
				joined := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}
				_ = relaypb.WriteFrame(server, joined)
			}()
		}
	}()
	return listener.Addr().String()
}

// TestCtlRelayProbe checks that a probe driven through the control protocol
// sends the key and reports the relay's answer.
func TestCtlRelayProbe(t *testing.T) {
	_, client := newTestAgent(t)

	cert, fingerprint := selfSignedRelayCert(t)
	hellos := make(chan *relaypb.ClientHello, 1)
	addr := serveCtlRelayProbe(t, cert, hellos)

	result, err := client.ProbeRelay(context.Background(), ctl.RelayProbeRequest{
		Addr:        addr,
		Fingerprint: fingerprint,
		APIKey:      "prk_ctl_key",
		TimeoutMS:   5000,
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
	if result.Fingerprint != fingerprint {
		t.Errorf("fingerprint = %q, want %q", result.Fingerprint, fingerprint)
	}
	if result.Answer != "joined" {
		t.Errorf("answer = %q, want joined", result.Answer)
	}

	select {
	case hello := <-hellos:
		if hello.GetApiKey() != "prk_ctl_key" {
			t.Errorf("api_key = %q, want %q", hello.GetApiKey(), "prk_ctl_key")
		}
		if id := hello.GetDial().GetRendezvousId(); len(id) != 32 {
			t.Errorf("rendezvous id = %q, want 32 characters", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the relay stand-in received no ClientHello")
	}
}

// TestCtlRelayProbeVerifiesGivenRootsAndName checks that RootCAsPEM and
// ServerName reach the probe: a certificate naming only relay.test verifies
// against the test authority with that server name, though the probe dials an
// address that the certificate does not name.
func TestCtlRelayProbeVerifiesGivenRootsAndName(t *testing.T) {
	_, client := newTestAgent(t)

	ca, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("node.NewTestCA: %v", err)
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"relay.test"}})
	if err != nil {
		t.Fatalf("issuing the relay certificate: %v", err)
	}
	cert, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatalf("building the relay certificate: %v", err)
	}
	addr := serveCtlRelayProbe(t, cert, make(chan *relaypb.ClientHello, 1))

	result, err := client.ProbeRelay(context.Background(), ctl.RelayProbeRequest{
		Addr:       addr,
		ServerName: "relay.test",
		RootCAsPEM: ca.CertPEM(),
		TimeoutMS:  5000,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error with the given roots and name: %s", result.HandshakeErr)
	}
}

// TestCtlRelayProbeNoALPN checks that NoALPN reaches the probe: the relay
// offers an ALPN protocol, but the probe offers none, so none is negotiated.
func TestCtlRelayProbeNoALPN(t *testing.T) {
	_, client := newTestAgent(t)

	cert, fingerprint := selfSignedRelayCert(t)
	addr := serveCtlRelayProbe(t, cert, make(chan *relaypb.ClientHello, 1))

	result, err := client.ProbeRelay(context.Background(), ctl.RelayProbeRequest{
		Addr:        addr,
		Fingerprint: fingerprint,
		NoALPN:      true,
		TimeoutMS:   5000,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}
	if result.ALPN != "" {
		t.Fatalf("ALPN = %q, want none", result.ALPN)
	}
}

// TestCtlRelayProbeSendsGivenDialID checks that DialID reaches the probe: the
// relay receives exactly the id the request names.
func TestCtlRelayProbeSendsGivenDialID(t *testing.T) {
	_, client := newTestAgent(t)

	cert, fingerprint := selfSignedRelayCert(t)
	hellos := make(chan *relaypb.ClientHello, 1)
	addr := serveCtlRelayProbe(t, cert, hellos)

	const dialID = "the-given-dial-id-0123456789abc"
	result, err := client.ProbeRelay(context.Background(), ctl.RelayProbeRequest{
		Addr:        addr,
		Fingerprint: fingerprint,
		APIKey:      "prk_ctl_key",
		DialID:      dialID,
		TimeoutMS:   5000,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error: %s", result.HandshakeErr)
	}

	select {
	case hello := <-hellos:
		if got := hello.GetDial().GetRendezvousId(); got != dialID {
			t.Fatalf("rendezvous id = %q, want %q", got, dialID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the relay stand-in received no ClientHello")
	}
}
