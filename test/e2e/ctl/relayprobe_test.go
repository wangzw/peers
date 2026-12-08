package ctl_test

import (
	"context"
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestCtlRelayProbe checks that a probe driven through the control protocol
// verifies a relay by the self-signed rule and reports its info, me and error
// answers.
func TestCtlRelayProbe(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()
	addr := startCtlFaultyRelayTLS(t, client)

	info, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{Addr: addr, TrustSelfSigned: true, TimeoutMS: 5000})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if info.HandshakeErr != "" {
		t.Fatalf("handshake error with the self-signed control: %s", info.HandshakeErr)
	}
	if info.Answer != "ok" || len(info.Versions) != 1 || info.Versions[0] != relayproto.Version {
		t.Fatalf("info = %+v, want ok with version %d", info, relayproto.Version)
	}
	if info.ALPN != "http/1.1" {
		t.Errorf("ALPN = %q, want http/1.1", info.ALPN)
	}
	if !info.LeafSelfSigned {
		t.Error("the leaf was not reported self-signed")
	}

	untrusted, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{Addr: addr, TimeoutMS: 5000})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if untrusted.HandshakeErr == "" {
		t.Fatal("a self-signed relay was trusted without the self-signed control")
	}

	me, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{Addr: addr, TrustSelfSigned: true, APIKey: ctlKeyA, TimeoutMS: 5000})
	if err != nil {
		t.Fatalf("ProbeRelay(me): %v", err)
	}
	if me.Answer != "ok" || me.User != "faulty" {
		t.Fatalf("me = %+v, want ok for user faulty", me)
	}
	if want := ctlKeyA[len(relayproto.APIKeyPrefix) : len(relayproto.APIKeyPrefix)+8]; me.KeyID != want {
		t.Errorf("key id = %q, want %q", me.KeyID, want)
	}
	if me.Address != addr {
		t.Errorf("address = %q, want %q", me.Address, addr)
	}

	ctlControl(t, client, ctl.FaultyRelayControlRequest{
		Op: "refuse", Endpoint: "me", Code: string(relayproto.CodeRateLimited),
		Limit: string(relayproto.LimitControlConnections), RetryAfterMS: 30000,
	})
	refused, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{Addr: addr, TrustSelfSigned: true, APIKey: ctlKeyA, TimeoutMS: 5000})
	if err != nil {
		t.Fatalf("ProbeRelay(refused): %v", err)
	}
	if refused.Answer != string(relayproto.CodeRateLimited) || refused.Status != 429 || refused.RetryAfterMS != 30000 {
		t.Fatalf("refused answer = %+v, want rate_limited 429 with a 30000ms wait", refused)
	}
}

// TestCtlRelayProbeVerifiesGivenRootsAndName checks that RootCAsPEM and
// ServerName reach the probe: a certificate naming only relay.test verifies
// against the test authority with that server name, though the probe dials an
// address the certificate does not name.
func TestCtlRelayProbeVerifiesGivenRootsAndName(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	ca, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("node.NewTestCA: %v", err)
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"relay.test"}})
	if err != nil {
		t.Fatalf("issuing the relay certificate: %v", err)
	}
	addr := startCtlFaultyRelay(t, client, ctl.FaultyRelayStartRequest{CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM}).Addr

	result, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{
		Addr: addr, ServerName: "relay.test", RootCAsPEM: ca.CertPEM(), TimeoutMS: 5000,
	})
	if err != nil {
		t.Fatalf("ProbeRelay: %v", err)
	}
	if result.HandshakeErr != "" {
		t.Fatalf("handshake error with the given roots and name: %s", result.HandshakeErr)
	}
	if result.Answer != "ok" {
		t.Fatalf("answer = %q, want ok", result.Answer)
	}

	wrong, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{
		Addr: addr, ServerName: "wrong.test", RootCAsPEM: ca.CertPEM(), TimeoutMS: 5000,
	})
	if err != nil {
		t.Fatalf("ProbeRelay(wrong name): %v", err)
	}
	if wrong.HandshakeErr == "" {
		t.Fatal("the probe verified a certificate naming another host")
	}
}

// TestCtlRelayProbeTrustSelfSignedNamesHost checks that TrustSelfSigned reaches
// the probe: a self-signed leaf naming another host is refused and one naming
// the dialed host is accepted.
func TestCtlRelayProbeTrustSelfSignedNamesHost(t *testing.T) {
	ctx := context.Background()

	t.Run("names another host", func(t *testing.T) {
		_, client := newTestAgent(t)
		leaf, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: []string{"other.test"}})
		if err != nil {
			t.Fatalf("node.SelfSignedLeaf: %v", err)
		}
		addr := startCtlFaultyRelay(t, client, ctl.FaultyRelayStartRequest{CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM}).Addr
		result, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{Addr: addr, TrustSelfSigned: true, TimeoutMS: 5000})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr == "" {
			t.Fatal("TrustSelfSigned accepted a leaf naming another host")
		}
	})

	t.Run("names the host", func(t *testing.T) {
		_, client := newTestAgent(t)
		addr := startCtlFaultyRelayTLS(t, client)
		result, err := client.ProbeRelay(ctx, ctl.RelayProbeRequest{Addr: addr, TrustSelfSigned: true, TimeoutMS: 5000})
		if err != nil {
			t.Fatalf("ProbeRelay: %v", err)
		}
		if result.HandshakeErr != "" || result.Answer != "ok" {
			t.Fatalf("result = %+v, want the self-signed leaf accepted", result)
		}
		if !result.LeafSelfSigned {
			t.Error("the leaf was not reported self-signed")
		}
		if result.LeafNotAfter.IsZero() || len(result.LeafHosts) == 0 {
			t.Errorf("leaf facts = not-after %v hosts %v, want both", result.LeafNotAfter, result.LeafHosts)
		}
	})
}
