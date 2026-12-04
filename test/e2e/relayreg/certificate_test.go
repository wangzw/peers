//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestREQRelay006_UntrustedCertificateKeepsRegistering checks that a Broker
// without a pin verifies the relay against its system roots: a leaf from an
// untrusted authority leaves it registering and sends no key, while a leaf of
// the trusted authority lets it register.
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
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")

	untrusted, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating the untrusted certificate authority: %v", err)
	}
	leaf, err := untrusted.Issue(node.LeafOptions{Hosts: []string{rc.c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("issuing the untrusted leaf: %v", err)
	}
	faulty := rc.c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  ":17445",
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	faultyAddr := net.JoinHostPort(rc.c.Addr("relay2", "net"), "17445")

	setRelayEntry(t, rc.broker(t, "hostA"), harness.RelayEntry{
		Name: "home", Address: faultyAddr, APIKey: rc.key(t, "relay1", "alice"), Register: true,
	})
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registering", "certificate")

	harness.Eventually(t, harness.EventTimeout, "the untrusted relay to accept the Broker's connection", func() (bool, string) {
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

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", rc.key(t, "relay1", "alice"), true, false))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
}

// TestREQRelay007_PinMismatchKeepsRegistering checks that a pinned fingerprint
// admits only the matching certificate: a trusted leaf with another pin leaves
// the Broker registering, and the matching pin lets it register.
func TestREQRelay007_PinMismatchKeepsRegistering(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())

	leaf, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("issuing the relay leaf: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  ":17444",
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	addr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")
	const apiKey = "prk_relayreg_pin_mismatch"

	hostA := c.Node("hostA")
	mustStartBroker(t, hostA, harness.RelayEntriesYAML(harness.RelayEntry{
		Name: "home", Address: addr, APIKey: apiKey, Fingerprint: strings.Repeat("0", 64), Register: true,
	}))
	waitRelayState(t, hostA, "home", "registering", "certificate")
	harness.Eventually(t, harness.EventTimeout, "the relay to accept the Broker's connection without a valid pin", func() (bool, string) {
		legs := faulty.Legs(t)
		if len(legs) == 0 {
			return false, "no leg yet"
		}
		for _, leg := range legs {
			if leg.Kind != "none" {
				return false, fmt.Sprintf("leg kind is %q", leg.Kind)
			}
		}
		return true, ""
	})

	setRelayEntry(t, hostA, harness.RelayEntry{
		Name: "home", Address: addr, APIKey: apiKey, Fingerprint: leaf.Fingerprint, Register: true,
	})
	waitRelayState(t, hostA, "home", "registered", "")

	id, err := relayaddr.ID(addr, brokerFingerprint(t, hostA))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	if !faulty.Registered(t, id) {
		t.Errorf("the relay holds no registration under the Broker's rendezvous id %s", id)
	}
}

// TestREQRelay059_ProbeReportsCertificateFingerprint checks that a probe
// reports the configured certificate's fingerprint and that a Broker pinning it
// registers.
func TestREQRelay059_ProbeReportsCertificateFingerprint(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")

	res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: rn.Address(), Fingerprint: rn.Fingerprint()})
	if res.HandshakeErr != "" {
		t.Fatalf("the probe did not verify the pinned certificate: %s", res.HandshakeErr)
	}
	if res.Fingerprint != rn.Fingerprint() {
		t.Errorf("the probe reported fingerprint %q, want %q", res.Fingerprint, rn.Fingerprint())
	}

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", rc.key(t, "relay1", "alice"), true, true))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
}

// TestREQRelay061_CertificateReplacedWhileRunning checks that replacing the
// certificate and key files while the relay runs publishes the new
// fingerprint, that a Broker pinning it registers, and that the relay's pid is
// unchanged.
func TestREQRelay061_CertificateReplacedWhileRunning(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	before, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}

	leaf, err := rc.c.CA(t).Issue(node.LeafOptions{Hosts: []string{rc.c.Addr("relay1", "net"), "relay1"}})
	if err != nil {
		t.Fatalf("issuing the replacement leaf: %v", err)
	}
	home := rc.c.Node("relay1").AccountHome()
	replaceFileAsAccount(t, rc.c.Node("relay1").Exec, filepath.Join(home, ".peers", "relay.crt"), leaf.CertPEM, 0o644)
	replaceFileAsAccount(t, rc.c.Node("relay1").Exec, filepath.Join(home, ".peers", "relay.key"), leaf.KeyPEM, 0o600)

	var observed harness.RelayProbeResult
	harness.Eventually(t, harness.EventTimeout, "the relay to present the replacement certificate", func() (bool, string) {
		observed = rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: rn.Address()})
		if observed.HandshakeErr != "" {
			return false, observed.HandshakeErr
		}
		return observed.Fingerprint == leaf.Fingerprint, "fingerprint is " + observed.Fingerprint
	})
	after, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after the replacement")
	}
	if after.PID != before.PID {
		t.Errorf("the relay pid changed from %d to %d", before.PID, after.PID)
	}

	setRelayEntry(t, rc.broker(t, "hostB"), harness.RelayEntry{
		Name: "home", Address: rn.Address(), APIKey: rc.key(t, "relay1", "alice"), Fingerprint: leaf.Fingerprint, Register: true,
	})
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")
}
