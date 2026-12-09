//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestREQRelay034_KeyRefusedStopsConnections checks case (a) of REQ-relay-034: a
// registration attempt refused for the Broker's relay API key stops every
// connection from the Broker to that relay, and a peer whose only path is that
// relay stays not connected.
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

	// Give A's entry a key R rejects while its registration is set on: the next
	// registration attempt is refused, which is case (a), not a statement on a
	// registration the Broker holds.
	aClient := rc.c.Addr("hostA", "net")
	beforeRefused := countRefusedRequests(t, rn, aClient)
	setRelayEntry(t, hostA, harness.RelayEntry{
		Name: "home", Address: rn.Address(), APIKey: unissuedKey, Register: true,
	})
	harness.Eventually(t, harness.EventTimeout, "R sees A's refused registration or probe request", func() (bool, string) {
		got := countRefusedRequests(t, rn, aClient)
		return got > beforeRefused, fmt.Sprintf("%d registration and probe requests from A, want more than %d", got, beforeRefused)
	})
	waitRelayState(t, hostA, "home", "registration failed", "relay rejected the API key")
	// Cut the relayed link: A sends no further request to R, so it cannot
	// re-establish the link and B holds the peer not connected.
	hostB.StopBroker(t, syscall.SIGTERM)
	mustStartBroker(t, hostB, string(hostB.ReadConfig(t)))
	waitLinkNotConnected(t, hostB, targetAlias)
	noNewRequestsFrom(t, rc.c, "hostA", rn)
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
	// The entry names the node's address, so the faulty relay must state that
	// address as its canonical one; a relay that states its wildcard listen
	// address is refused before it can be superseded.
	addr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")
	faulty := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen: ":17444", Address: addr, CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM,
	})
	hostA := c.Node("hostA")
	config := harness.ConfigYAML(fastReconnect)
	relays := harness.RelayEntriesYAML(harness.RelayEntry{
		Name: "home", Address: addr, APIKey: unissuedKey, Register: true,
	})
	mustStartBroker(t, hostA, config, relays)
	waitRelayState(t, hostA, "home", "registered", "")

	id, err := relayaddr.ID(addr, brokerFingerprint(t, hostA))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	if !faulty.Supersede(t, id) {
		t.Fatalf("the faulty relay holds no registration under %s", id)
	}
	waitRelayState(t, hostA, "home", "registration failed", "superseded by another registration under the same identity")
	noNewLegsFrom(t, faulty)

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
	noNewRequestsFrom(t, rc.c, "hostA", rn)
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

// countRefusedRequests counts the registration and probe requests the relay's
// gateway read from client.
func countRefusedRequests(t *testing.T, rn *harness.RelayNode, client string) int {
	t.Helper()
	n := 0
	for _, req := range rn.Gateway().RequestUpstreams(t) {
		if recordSource(req.Client) != client {
			continue
		}
		if strings.HasPrefix(req.Line, "POST "+relayproto.PathRegistrations+" ") || strings.HasPrefix(req.Line, "GET "+relayproto.PathMe+" ") {
			n++
		}
	}
	return n
}

// noNewRequestsFrom checks that no request from the Broker on fromNode reaches
// the relay behind its gateway for the plan's no-connection period. It counts
// request lines, not TCP connections, so a keepalive or registration on an
// already pooled connection is caught.
func noNewRequestsFrom(t *testing.T, c *harness.Cluster, fromNode string, rn *harness.RelayNode) {
	t.Helper()
	client := c.Addr(fromNode, "net")
	count := func() int {
		n := 0
		for _, req := range rn.Gateway().RequestUpstreams(t) {
			if recordSource(req.Client) == client {
				n++
			}
		}
		return n
	}
	base := count()
	if base == 0 {
		t.Fatalf("the hostA filter matched no request from %s, so the quiet window would prove nothing", fromNode)
	}
	harness.Consistently(t, noConnectionPeriod, fmt.Sprintf("no request from %s to the relay", fromNode), func() (bool, string) {
		got := count()
		return got == base, fmt.Sprintf("%d requests, started from %d", got, base)
	})
}

// noNewLegsFrom checks that the scripted relay handles no request from the
// Broker for the plan's no-connection period.
func noNewLegsFrom(t *testing.T, faulty *harness.FaultyRelay) {
	t.Helper()
	base := len(faulty.Legs(t))
	harness.Consistently(t, noConnectionPeriod, "no request from the Broker to the relay", func() (bool, string) {
		got := len(faulty.Legs(t))
		return got == base, fmt.Sprintf("%d legs, started from %d", got, base)
	})
}
