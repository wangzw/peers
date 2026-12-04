//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"strconv"
	"syscall"
	"testing"

	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestREQRelay034_KeyRefusedStopsConnections checks that a rejected key on a
// registration attempt stops every connection from the Broker to that relay,
// and that a peer whose only path is that relay stays not connected.
func TestREQRelay034_KeyRefusedStopsConnections(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "bob", Name: "home", Register: true}},
		},
		BrokerConfig: map[string]string{"hostA": fastReconnect, "hostB": fastReconnect},
	})
	rn := rc.relay(t, "relay1")
	hostA, hostB := rc.broker(t, "hostA"), rc.broker(t, "hostB")
	waitRelayState(t, hostA, "home", "registered", "")
	waitRelayState(t, hostB, "home", "registered", "")

	dialer := rc.peer(t, "hostA", "stop34dialer")
	target := rc.peer(t, "hostB", "stop34target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	targetAlias := relayedPeerAlias(t, hostB)

	rn.Command(t, "key", "revoke", rc.keyID(t, "relay1", "alice"))
	waitRelayState(t, hostA, "home", "registration failed", "relay rejected the API key")
	waitLinkNotConnected(t, hostB, targetAlias)
	noNewConnections(t, rc.c, "relay1", "hostA", relayPortNumber(t, rn))
	waitLinkNotConnected(t, hostB, targetAlias)
}

// TestREQRelay034_SupersededStopsConnections checks that a relay registration
// superseded by another registration under the same identity stops the Broker's
// connections, and that a Broker restart resumes it.
func TestREQRelay034_SupersededStopsConnections(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())

	leaf, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("issuing the relay leaf: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen: ":17444", CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM,
	})
	addr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")
	hostA := c.Node("hostA")
	config := harness.ConfigYAML(fastReconnect, harness.RelayEntriesYAML(harness.RelayEntry{
		Name: "home", Address: addr, APIKey: "prk_relayreg_superseded", Fingerprint: leaf.Fingerprint, Register: true,
	}))
	mustStartBroker(t, hostA, config)
	waitRelayState(t, hostA, "home", "registered", "")

	id, err := relayaddr.ID(addr, brokerFingerprint(t, hostA))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	if !faulty.Supersede(t, id) {
		t.Fatalf("the faulty relay holds no registration under %s", id)
	}
	waitRelayState(t, hostA, "home", "registration failed", "superseded by another registration under the same identity")
	noNewConnections(t, c, "relay2", "hostA", 17444)

	hostA.StopBroker(t, syscall.SIGTERM)
	mustStartBroker(t, hostA, config)
	waitRelayState(t, hostA, "home", "registered", "")
}

// TestREQRelay034_RegistrationOffDialRefused checks that a refused dial stops
// the Broker's connections while its registration stays off, and that changing
// the entry or restarting the Broker resumes the dial.
func TestREQRelay034_RegistrationOffDialRefused(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "bob", Name: "home", Register: true}},
		},
		BrokerConfig: map[string]string{"hostA": fastReconnect, "hostB": fastReconnect},
	})
	rn := rc.relay(t, "relay1")
	hostA, hostB := rc.broker(t, "hostA"), rc.broker(t, "hostB")
	waitRelayState(t, hostA, "home", "registered", "")
	waitRelayState(t, hostB, "home", "registered", "")

	dialer := rc.peer(t, "hostA", "stop34cdialer")
	target := rc.peer(t, "hostB", "stop34ctarget")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	peerAlias := relayedPeerAlias(t, hostA)

	setRelayEntry(t, hostA, harness.RelayEntry{
		Name: "home", Address: rn.Address(), APIKey: rc.key(t, "relay1", "alice"), Register: false,
	})
	waitRelayState(t, hostA, "home", "registration off", "")
	rn.Command(t, "key", "revoke", rc.keyID(t, "relay1", "alice"))

	// Cut the link and restart B: A redials through the relay, whose refusal of
	// A's key stops A's connections there.
	hostB.StopBroker(t, syscall.SIGTERM)
	mustStartBroker(t, hostB, string(hostB.ReadConfig(t)))
	waitRelayState(t, hostB, "home", "registered", "")
	waitRelayState(t, hostA, "home", "registration off", "relay rejected the API key")
	waitLinkNotConnected(t, hostA, peerAlias)
	noNewConnections(t, rc.c, "relay1", "hostA", relayPortNumber(t, rn))
	waitLinkNotConnected(t, hostA, peerAlias)

	// Resuming through a changed entry: the new key is valid, so A dials through
	// the relay again without a restart.
	pid := hostA.BrokerPID(t)
	newKey, _ := rn.IssueKey(t, "alice")
	setRelayEntry(t, hostA, harness.RelayEntry{Name: "home", Address: rn.Address(), APIKey: newKey, Register: false})
	harness.Eventually(t, harness.EventTimeout, "the link to "+peerAlias+" to be relayed again", func() (bool, string) {
		return linkConnected(t, hostA, peerAlias), "the link is not connected"
	})
	if got := hostA.BrokerPID(t); got != pid {
		t.Fatalf("the Broker pid changed from %d to %d without a restart", pid, got)
	}

	// Stopping the connections again, then making the key valid at the relay and
	// restarting the Broker, resumes the dial as well.
	rn.Command(t, "user", "disable", "alice")
	waitRelayState(t, hostA, "home", "registration off", "relay rejected the API key")
	waitLinkNotConnected(t, hostA, peerAlias)
	rn.Command(t, "user", "enable", "alice")
	probeAuthenticates(t, rc, rn, newKey)
	hostA.StopBroker(t, syscall.SIGTERM)
	mustStartBroker(t, hostA, string(hostA.ReadConfig(t)))
	harness.Eventually(t, harness.EventTimeout, "the link to "+peerAlias+" to be relayed after the restart", func() (bool, string) {
		return linkConnected(t, hostA, peerAlias), "the link is not connected"
	})
}

// TestREQRelay036_ResumeAfterKeyChange checks the registration-on resume: a
// changed key registers the Broker without a restart, and a restarted Broker
// registers after its user was disabled and enabled.
func TestREQRelay036_ResumeAfterKeyChange(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
		BrokerConfig: map[string]string{"hostA": fastReconnect},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	waitRelayState(t, hostA, "home", "registered", "")

	rn.Command(t, "key", "revoke", rc.keyID(t, "relay1", "alice"))
	waitRelayState(t, hostA, "home", "registration failed", "relay rejected the API key")

	newKey, _ := rn.IssueKey(t, "alice")
	pid := hostA.BrokerPID(t)
	setRelayEntry(t, hostA, harness.RelayEntry{Name: "home", Address: rn.Address(), APIKey: newKey, Register: true})
	waitRelayState(t, hostA, "home", "registered", "")
	if got := hostA.BrokerPID(t); got != pid {
		t.Fatalf("the Broker pid changed from %d to %d without a restart", pid, got)
	}

	rn.Command(t, "user", "disable", "alice")
	waitRelayState(t, hostA, "home", "registration failed", "relay rejected the API key")
	rn.Command(t, "user", "enable", "alice")
	probeAuthenticates(t, rc, rn, newKey)
	hostA.StopBroker(t, syscall.SIGTERM)
	mustStartBroker(t, hostA, string(hostA.ReadConfig(t)))
	waitRelayState(t, hostA, "home", "registered", "")
}

// relayPortNumber returns the relay's listen port.
func relayPortNumber(t testing.TB, rn *harness.RelayNode) int {
	t.Helper()
	_, text, err := net.SplitHostPort(rn.Address())
	if err != nil {
		t.Fatalf("relay address %q: %v", rn.Address(), err)
	}
	port, err := strconv.Atoi(text)
	if err != nil {
		t.Fatalf("relay port %q: %v", text, err)
	}
	return port
}

// noNewConnections checks that no connection from fromNode reaches the relay's
// port for the plan's no-connection period.
func noNewConnections(t *testing.T, c *harness.Cluster, relayNode, fromNode string, port int) {
	t.Helper()
	counter := c.SYNCounter(t, relayNode, harness.Inbound, c.Addr(fromNode, "net"), port)
	base := counter()
	harness.Consistently(t, noConnectionPeriod, fmt.Sprintf("no connection from %s to the relay", fromNode), func() (bool, string) {
		got := counter()
		return got == base, fmt.Sprintf("%d SYNs, started from %d", got, base)
	})
}
