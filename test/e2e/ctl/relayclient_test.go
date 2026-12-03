package ctl_test

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

func serveCtlRelayClient(t *testing.T, cert tls.Certificate) (string, <-chan *relaypb.ClientHello) {
	t.Helper()
	hellos := make(chan *relaypb.ClientHello, 4)
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{relaypb.ALPN},
	})
	if err != nil {
		t.Fatalf("listening for the relay client stand-in: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				server, ok := conn.(*tls.Conn)
				if !ok {
					return
				}
				if err := server.Handshake(); err != nil {
					return
				}
				hello := &relaypb.ClientHello{}
				if err := relaypb.ReadFrame(server, hello); err != nil {
					return
				}
				select {
				case hellos <- hello:
				default:
				}
				registered := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Registered{Registered: &relaypb.Registered{}}}
				if err := relaypb.WriteFrame(server, registered); err != nil {
					return
				}
				for {
					message := &relaypb.ClientMessage{}
					if err := relaypb.ReadFrame(server, message); err != nil {
						return
					}
				}
			}(conn)
		}
	}()
	return listener.Addr().String(), hellos
}

// TestCtlRelayClient drives the scripted relay client through the control
// protocol: an identity, a registration leg, its events and stats, closing it
// and an unknown leg.
func TestCtlRelayClient(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	cert, err := node.NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node.NewSelfSignedCert: %v", err)
	}
	fingerprint := node.SPKIFingerprint(cert.Leaf)
	addr, hellos := serveCtlRelayClient(t, cert)

	identity, err := client.RelayClientIdentity(ctx, ctl.RelayClientIdentityRequest{Name: "ctl"})
	if err != nil {
		t.Fatalf("RelayClientIdentity: %v", err)
	}
	if identity.Fingerprint == "" {
		t.Fatal("RelayClientIdentity returned an empty fingerprint")
	}

	opened, err := client.RelayClientOpen(ctx, ctl.RelayClientOpenRequest{
		Identity:    "ctl",
		Addr:        addr,
		Fingerprint: fingerprint,
		Kind:        "register",
		APIKey:      "prk_ctl",
		BoundMS:     5000,
	})
	if err != nil {
		t.Fatalf("RelayClientOpen: %v", err)
	}
	if opened.Leg == "" {
		t.Fatal("RelayClientOpen returned an empty leg")
	}
	if opened.Answer.Kind != "registered" {
		t.Fatalf("answer = %+v, want registered", opened.Answer)
	}
	if opened.Fingerprint != fingerprint {
		t.Errorf("presented fingerprint = %q, want %q", opened.Fingerprint, fingerprint)
	}

	select {
	case hello := <-hellos:
		register := hello.GetRegister()
		if register == nil {
			t.Fatalf("ClientHello carried no Register: %v", hello)
		}
		if len(register.GetPublicKey()) != ed25519.PublicKeySize {
			t.Errorf("public key = %d bytes, want %d", len(register.GetPublicKey()), ed25519.PublicKeySize)
		}
		if len(register.GetRendezvousId()) != relayaddr.IDLength {
			t.Errorf("rendezvous id = %q, want %d characters", register.GetRendezvousId(), relayaddr.IDLength)
		}
		if len(register.GetSignature()) != ed25519.SignatureSize {
			t.Errorf("signature = %d bytes, want %d", len(register.GetSignature()), ed25519.SignatureSize)
		}
		canonical, err := relayaddr.Canonical(addr)
		if err != nil {
			t.Fatalf("canonicalizing %s: %v", addr, err)
		}
		if register.GetRelayAddress() != canonical {
			t.Errorf("relay address = %q, want %q", register.GetRelayAddress(), canonical)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the relay stand-in received no ClientHello")
	}

	events, err := client.RelayClientEvents(ctx, ctl.RelayClientEventsRequest{Leg: opened.Leg})
	if err != nil {
		t.Fatalf("RelayClientEvents: %v", err)
	}
	if len(events.Events) != 0 || events.Closed {
		t.Fatalf("events = %+v, want none on an open leg", events)
	}

	stats, err := client.RelayClientStats(ctx, ctl.RelayClientStatsRequest{Leg: opened.Leg})
	if err != nil {
		t.Fatalf("RelayClientStats: %v", err)
	}
	if stats.BytesWritten != 0 || stats.BytesRead != 0 {
		t.Fatalf("stats = %+v, want no bytes", stats)
	}

	if err := client.RelayClientClose(ctx, ctl.RelayClientCloseRequest{Leg: opened.Leg}); err != nil {
		t.Fatalf("RelayClientClose: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		events, err = client.RelayClientEvents(ctx, ctl.RelayClientEventsRequest{Leg: opened.Leg})
		if err != nil {
			t.Fatalf("RelayClientEvents after close: %v", err)
		}
		if events.Closed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the leg did not close: %+v", events)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := client.RelayClientEvents(ctx, ctl.RelayClientEventsRequest{Leg: "missing"}); err == nil {
		t.Fatal("RelayClientEvents accepted an unknown leg")
	}
}
