//go:build e2e

package e2e

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestJourneyPairThroughRelay covers journey-pair-through-relay: two hosts that
// cannot reach each other pair through a relay, list the relayed link, and
// exchange messages; then its alternate paths.
func TestJourneyPairThroughRelay(t *testing.T) {
	t.Parallel()

	t.Run("steps and outcome", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		keyA, _ := relay.IssueKey(t, "alice")
		relay.AddUser(t, "bob")
		keyB, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry("r", keyA, true)), rstEntryRelays(relay.Entry("r", keyA, true)))
		rstStartBroker(t, hostB, rstEntryConfig(relay.Entry("r", keyB, false)), rstEntryRelays(relay.Entry("r", keyB, false)))
		rsWaitRegistered(t, relay, 1)
		c.BlockPair(t, "hostA", "hostB")

		alice := rjAgent(t, hostA, "alice")
		defer alice.End(t)
		bob := rjAgent(t, hostB, "bob")
		defer bob.End(t)
		pairJoin(t, alice, "topic")
		pairJoin(t, bob, "topic")

		key := pairCreateKey(t, alice)
		address := rjRelayAddress(t, key.Addresses)
		if !strings.Contains(key.ConnectPrompt, address) {
			t.Fatalf("the connect prompt %q does not carry the relay address %s", key.ConnectPrompt, address)
		}
		connected := pairConnect(t, bob, address, key.Key)
		if connected.Alias != "hostA.peer" {
			t.Fatalf("connect_broker alias = %q, want hostA.peer", connected.Alias)
		}
		if connected.Fingerprint != rsIdentityFingerprint(t, hostA) {
			t.Fatalf("connect_broker fingerprint = %q, want A's identity", connected.Fingerprint)
		}
		if connected.LinkOutcome != "established" || connected.LinkPath != "relayed" {
			t.Fatalf("connect_broker link_outcome = %q, link_path = %q, want established and relayed",
				connected.LinkOutcome, connected.LinkPath)
		}
		if connected.RelayAddress != relay.Address() {
			t.Fatalf("connect_broker relay_address = %q, want %q", connected.RelayAddress, relay.Address())
		}
		rjWaitRelayed(t, alice, "hostB.peer", relay.Address())
		rjWaitRelayed(t, bob, "hostA.peer", relay.Address())

		const toBob = "hello through the relay"
		r := alice.Call(t, "send_message", map[string]any{"to": "bob@hostB.peer", "message": toBob})
		r.MustOK(t)
		frame := bob.WaitFrame(t, harness.EventTimeout)
		if !senderFieldHas(t, frame.FromName, "alice@hostA.peer") || !strings.Contains(frame.Content, toBob) {
			t.Fatalf("bob received %q from %q", frame.Content, frame.FromName)
		}

		const toAlice = "hello back through the relay"
		r = bob.Call(t, "send_message", map[string]any{"to": "alice@hostA.peer", "message": toAlice})
		r.MustOK(t)
		frame = alice.WaitFrame(t, harness.EventTimeout)
		if !senderFieldHas(t, frame.FromName, "bob@hostB.peer") || !strings.Contains(frame.Content, toAlice) {
			t.Fatalf("alice received %q from %q", frame.Content, frame.FromName)
		}
	})

	t.Run("B has no relay R configured", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		keyA, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry("r", keyA, true)), rstEntryRelays(relay.Entry("r", keyA, true)))
		rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		rsWaitRegistered(t, relay, 1)
		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		key := rstCreateKey(t, opA)
		rstPairFails(t, "no relay at B", hostB, opB, rstRelayAddress(t, key), key.Key, []string{
			"no API key for the relay named in the address"})
		rstAssertNeitherLists(t, hostA, hostB)
	})

	t.Run("A lost its registration at R", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		ca := c.CA(t)
		leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
		if err != nil {
			t.Fatalf("issuing the faulty relay certificate: %v", err)
		}
		faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
			Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39987"),
			CertPEM: leaf.CertPEM,
			KeyPEM:  leaf.KeyPEM,
		})
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(harness.RelayEntry{Name: "r", Address: faulty.Addr(), APIKey: relayKeyOf("a"), Register: true}), rstEntryRelays(harness.RelayEntry{Name: "r", Address: faulty.Addr(), APIKey: relayKeyOf("a"), Register: true}))
		rstStartBroker(t, hostB, rstEntryConfig(harness.RelayEntry{Name: "r", Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: false}), rstEntryRelays(harness.RelayEntry{Name: "r", Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: false}))
		idA := rsRendezvousID(t, faulty.Addr(), rsIdentityFingerprint(t, hostA))
		rweWaitRegistered(t, faulty, idA)

		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		key := rstCreateKey(t, opA)
		if !faulty.Supersede(t, idA) {
			t.Fatalf("the faulty relay has no registration %s to supersede", idA)
		}
		rstPairFails(t, "target lost at R", hostB, opB, rstRelayAddress(t, key), key.Key, []string{
			"target not registered at the relay"})
		rstAssertNeitherLists(t, hostA, hostB)
	})

	t.Run("direct path becomes available after pairing", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		keyA, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		probe := "link:\n  direct_probe_interval: 2s\n"
		// B registers; A, the dialer, holds a key with registration off.
		rstStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, probe), harness.RelayEntriesYAML(
			harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyA, Register: false}))
		rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, probe), harness.RelayEntriesYAML(
			harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyA, Register: true}))
		rsWaitRegistered(t, relay, 1)
		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		undo := c.BlockPair(t, "hostA", "hostB")
		key := rstCreateKey(t, opB)
		r := opA.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, key), "key": key.Key})
		r.MustOK(t)
		rjWaitRelayed(t, opA, "hostB.peer", relay.Address())
		undo()
		// Both users see the link move to direct: the dialer A and the acceptor B.
		rpkWaitPath(t, 30*time.Second, opA, "hostB.peer", "direct", "")
		rpkWaitPath(t, 30*time.Second, opB, "hostA.peer", "direct", "")
	})

	t.Run("B's connection to R goes down and comes back", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		keyA, _ := relay.IssueKey(t, "alice")
		relay.AddUser(t, "bob")
		keyB, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry("r", keyA, true)), rstEntryRelays(relay.Entry("r", keyA, true)))
		rstStartBroker(t, hostB, rstEntryConfig(relay.Entry("r", keyB, false)), rstEntryRelays(relay.Entry("r", keyB, false)))
		rsWaitRegistered(t, relay, 1)
		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		c.BlockPair(t, "hostA", "hostB")
		key := rstCreateKey(t, opA)
		r := opB.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, key), "key": key.Key})
		r.MustOK(t)
		rjWaitRelayed(t, opB, "hostA.peer", relay.Address())

		// Block the relay first so no redial slips past, then reset every open
		// connection to it. The block's reset_on_data rule may already have
		// dropped the link, and the dialler's pooled relay-request connection
		// stays open for about 30 s beside the data one, so
		// reset by the relay address instead of one captured connection that the
		// strict ResetConn would fail to find once the block has closed it.
		undo := c.Block(t, "hostB", c.Addr("relay1", "net"))
		c.ResetConnsTo(t, "hostB", relay.Address())
		rweWaitNotConnected(t, hostB, "hostA.peer")
		undo()
		// Both users see the link connected and relayed through R again.
		rjWaitRelayed(t, opB, "hostA.peer", relay.Address())
		rjWaitRelayed(t, opA, "hostB.peer", relay.Address())
	})

	t.Run("A's Broker also listens", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		keyA, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry("r", keyA, true)), rstEntryRelays(relay.Entry("r", keyA, true)))
		rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
			harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyA, Register: false}))
		rsWaitRegistered(t, relay, 1)
		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		key := rstCreateKey(t, opA)
		r := opB.Call(t, "connect_broker", map[string]any{"address": rstDirectAddress(t, key), "key": key.Key})
		r.MustOK(t)
		// Both users see the direct link at step 6.
		rpkWaitPath(t, harness.EventTimeout, opB, "hostA.peer", "direct", "")
		rpkWaitPath(t, harness.EventTimeout, opA, "hostB.peer", "direct", "")
	})
}

// rjAgent starts a session and joins a shared topic.
func rjAgent(t *testing.T, host *harness.Node, name string) *harness.Session {
	t.Helper()
	ws := host.Workspace(t, "plain", "", "")
	s := host.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true, Workdir: ws})
	pairWaitRegistered(t, s, name)
	return s
}

// rjRelayAddress returns the relay address in addresses.
func rjRelayAddress(t *testing.T, addresses []string) string {
	t.Helper()
	for _, address := range addresses {
		if strings.Contains(address, "relay://") {
			return address
		}
	}
	t.Fatalf("the pairing key shows no relay address: %v", addresses)
	return ""
}

// rjWaitRelayed waits until list_brokers shows alias connected and relayed
// through relayAddr.
func rjWaitRelayed(t *testing.T, session *harness.Session, alias, relayAddr string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the link to "+alias+" is relayed through "+relayAddr, func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		state := rpkPathStateOf(out, alias, "relayed", relayAddr)
		return state == "", state
	})
}
