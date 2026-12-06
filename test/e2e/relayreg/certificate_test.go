//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"testing"

	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// waitNoKeyOnFaultyRelay waits until the faulty relay has accepted a connection
// that carried no ClientHello and therefore no key.
func waitNoKeyOnFaultyRelay(t *testing.T, faulty *harness.FaultyRelay) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay to accept the Broker's connection without a key", func() (bool, string) {
		legs := faulty.Legs(t)
		if len(legs) == 0 {
			return false, "no leg yet"
		}
		for _, leg := range legs {
			if leg.Kind != "none" {
				return false, fmt.Sprintf("leg kind is %q", leg.Kind)
			}
			if leg.APIKey != "" {
				return false, "a leg carried an API key"
			}
		}
		return true, ""
	})
}

// TestREQRelay006_UntrustedCertificateKeepsRegistering checks that a Broker
// verifies the relay's certificate against the public authorities for the
// entry's host: an untrusted authority's leaf, and a trusted authority's leaf
// for another host name, each leave it registering with no key sent, while a
// trusted leaf for the entry's host lets it register.
func TestREQRelay006_UntrustedCertificateKeepsRegistering(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  2,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	hosts := []string{rc.c.Addr("relay2", "net"), "relay2"}
	waitRelayState(t, hostA, "home", "registered", "")

	untrusted, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating the untrusted certificate authority: %v", err)
	}
	untrustedLeaf, err := untrusted.Issue(node.LeafOptions{Hosts: hosts})
	if err != nil {
		t.Fatalf("issuing the untrusted leaf: %v", err)
	}
	faulty := rc.c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  ":17445",
		CertPEM: untrustedLeaf.CertPEM,
		KeyPEM:  untrustedLeaf.KeyPEM,
	})
	faultyAddr := net.JoinHostPort(rc.c.Addr("relay2", "net"), "17445")

	setRelayEntry(t, hostA, harness.RelayEntry{Name: "home", Address: faultyAddr, APIKey: key, Register: true})
	waitRelayState(t, hostA, "home", "registering", "the certificate is signed by an untrusted authority")
	waitNoKeyOnFaultyRelay(t, faulty)

	// A certificate from a trusted authority for the entry's host lets the
	// Broker register.
	setRelayEntry(t, hostA, rn.Entry("home", key, true))
	waitRelayState(t, hostA, "home", "registered", "")

	// A trusted authority's certificate for another host name fails the same
	// way, because the entry's host is what the chain is checked for.
	faulty.Stop(t)
	wrongHostLeaf, err := rc.c.CA(t).Issue(node.LeafOptions{Hosts: []string{"elsewhere.test"}})
	if err != nil {
		t.Fatalf("issuing the trusted leaf for another host: %v", err)
	}
	faulty = rc.c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  ":17445",
		CertPEM: wrongHostLeaf.CertPEM,
		KeyPEM:  wrongHostLeaf.KeyPEM,
	})
	hostB := rc.broker(t, "hostB")
	setRelayEntry(t, hostB, harness.RelayEntry{Name: "home", Address: faultyAddr, APIKey: key, Register: true})
	waitRelayState(t, hostB, "home", "registering", "the certificate does not name this host")
	waitNoKeyOnFaultyRelay(t, faulty)
}

// TestREQRelay078_SelfSignedTrustControl checks that a self-signed relay is
// refused until the entry's control is on, that the control accepts a renewed
// certificate without a configuration change, and that a self-signed
// certificate naming another host is refused with the control on.
func TestREQRelay078_SelfSignedTrustControl(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  2,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	hosts := []string{rc.c.Addr("relay2", "net"), "relay2"}
	const listen = ":17445"
	addr := net.JoinHostPort(rc.c.Addr("relay2", "net"), "17445")

	leaf, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: hosts})
	if err != nil {
		t.Fatalf("creating the self-signed leaf: %v", err)
	}
	faulty := rc.c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  listen,
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})

	// The control is off: the Broker refuses the self-signed certificate and
	// names the remedy, and the relay receives no key.
	setRelayEntry(t, hostA, harness.RelayEntry{Name: "home", Address: addr, APIKey: key, Register: true})
	waitRelayState(t, hostA, "home", "registering",
		"the relay presents a self-signed certificate; if this relay is yours, trust it with peers config relay change home --trust-self-signed, or set relays.home.trust_self_signed: true in the configuration file")
	waitNoKeyOnFaultyRelay(t, faulty)

	// The control turned on in the file: the Broker registers.
	setRelayEntry(t, hostA, harness.RelayEntry{Name: "home", Address: addr, APIKey: key, Register: true, TrustSelfSigned: true})
	waitRelayState(t, hostA, "home", "registered", "")

	// The relay restarts with a new self-signed certificate; the Broker
	// registers again with no configuration change.
	faulty.Stop(t)
	renewed, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: hosts})
	if err != nil {
		t.Fatalf("creating the renewed self-signed leaf: %v", err)
	}
	if renewed.Fingerprint == leaf.Fingerprint {
		t.Fatal("the renewed self-signed leaf has the original fingerprint")
	}
	faulty = rc.c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  listen,
		CertPEM: renewed.CertPEM,
		KeyPEM:  renewed.KeyPEM,
	})
	id, err := relayaddr.ID(addr, brokerFingerprint(t, hostA))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	harness.Eventually(t, harness.EventTimeout, "the Broker to register under the renewed certificate", func() (bool, string) {
		if !faulty.Registered(t, id) {
			return false, "the renewed relay holds no registration"
		}
		return true, ""
	})
	waitRelayState(t, hostA, "home", "registered", "")

	// A self-signed certificate naming another host is refused with the control
	// on.
	faulty.Stop(t)
	wrongHost, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: []string{"elsewhere.test"}})
	if err != nil {
		t.Fatalf("creating the self-signed leaf for another host: %v", err)
	}
	faulty = rc.c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  listen,
		CertPEM: wrongHost.CertPEM,
		KeyPEM:  wrongHost.KeyPEM,
	})
	waitRelayState(t, hostA, "home", "registering", "the relay's self-signed certificate does not name this host")
}
