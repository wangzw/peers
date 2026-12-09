//go:build e2e

package e2e

import (
	"net"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestRelayPairingJSONOutput covers a relayed pairing with --json: the connect
// document keeps the relay address's :443 port, and broker list --json shows
// the relayed peer with that address equal to the list_brokers entry.
func TestRelayPairingJSONOutput(t *testing.T) {
	t.Parallel()

	const peers = "/usr/local/bin/peers"
	c := harness.Up(t, harness.TopoRelay(2, 1))
	// The relay's canonical address keeps its :443 port, so the document must
	// not strip it. Docker lets the unprivileged account bind it.
	relayAddr := net.JoinHostPort(c.Addr("relay1", "net"), "443")
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
		Address: relayAddr,
		Listen:  relayAddr,
	})
	ca := c.CA(t)
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay.AddUser(t, "alice")
	apiKey, _ := relay.IssueKey(t, "alice")
	rsWaitKeys(t, relay, 1)

	config := harness.ConfigYAML(harness.FastTimers)
	relays := harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relayAddr, APIKey: apiKey, Register: true})
	rstStartBroker(t, aNode, config, relays)
	rstStartBroker(t, bNode, config, relays)

	opA := rstOperator(t, aNode)
	defer opA.End(t)
	rsWaitState(t, opA, "r", rsRegistered)

	key := rstCreateKey(t, opA)
	address := rstRelayAddress(t, key)

	t.Run("REQ-broker-pairing-070 relayed pairing", func(t *testing.T) {
		res := bNode.Exec(t, []string{peers, "broker", "connect", address, "--key", key.Key, "--json"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker connect --json exited %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		doc := decodeOneLineJSON[brokerConnectJSONDoc](t, "peers broker connect --json", res.Stdout)
		if doc.Format != 1 {
			t.Errorf("format = %d, want 1", doc.Format)
		}
		if doc.Level != "user" {
			t.Errorf("level = %q, want user", doc.Level)
		}
		if doc.LinkOutcome != "established" {
			t.Errorf("link_outcome = %q, want established", doc.LinkOutcome)
		}
		if doc.LinkPath != "relayed" {
			t.Errorf("link_path = %q, want relayed", doc.LinkPath)
		}
		if doc.RelayAddress != relayAddr {
			t.Errorf("relay_address = %q, want %q keeping its :443 port", doc.RelayAddress, relayAddr)
		}
		if doc.Alias != "hostA.peer" {
			t.Errorf("alias = %q, want hostA.peer", doc.Alias)
		}
		if len(doc.Fingerprint) != 64 {
			t.Errorf("fingerprint = %q, want 64 hex digits", doc.Fingerprint)
		}
		for _, stream := range []string{res.Stdout, res.Stderr} {
			if strings.Contains(stream, key.Key) {
				t.Fatalf("the --key value appears in a stream:\n%s", stream)
			}
		}
	})

	t.Run("REQ-broker-discovery-038 relayed peer", func(t *testing.T) {
		rweWaitConnected(t, bNode, "hostA.peer")

		res := bNode.Exec(t, []string{peers, "broker", "list", "--json"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker list --json exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		doc := decodeOneLineJSON[brokerListJSONDoc](t, "peers broker list --json", res.Stdout)
		entry, ok := findBrokerOut(doc.Brokers, "hostA.peer")
		if !ok {
			t.Fatalf("the document does not list hostA.peer: %s", res.Stdout)
		}
		if !entry.IsPeer {
			t.Error("hostA.peer is not a peer")
		}
		if entry.LinkPath != "relayed" {
			t.Errorf("link_path = %q, want relayed", entry.LinkPath)
		}
		if entry.RelayAddress != relayAddr {
			t.Errorf("relay_address = %q, want %q keeping its :443 port", entry.RelayAddress, relayAddr)
		}

		resp, detail := bNode.Oracle().ListBrokers(t)
		if detail != nil {
			t.Fatalf("list_brokers: %s", detail.GetMessage())
		}
		var toolOut mcpserver.ListBrokersOut
		for _, b := range resp.GetBrokers() {
			toolOut.Brokers = append(toolOut.Brokers, mcpserver.BrokerOutOf(b))
		}
		toolEntry, ok := findBrokerOut(toolOut.Brokers, "hostA.peer")
		if !ok {
			t.Fatal("list_brokers does not list hostA.peer")
		}
		if got, want := stableBrokerOutJSON(t, entry), stableBrokerOutJSON(t, toolEntry); got != want {
			t.Errorf("the document entry = %s, want the list_brokers entry %s", got, want)
		}
	})
}
