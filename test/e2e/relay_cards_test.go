//go:build e2e

package e2e

import (
	"fmt"
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/fakepeer/fakerec"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQBrokerDiscovery021_RelayAddressUsableWithKey checks that a relay
// address counts as a usable advertised address only when the Broker holds a
// relay API key for its relay, with nothing listening at the relay.
func TestREQBrokerDiscovery021_RelayAddressUsableWithKey(t *testing.T) {
	t.Parallel()

	const relayHostport = "198.51.100.9:17444"
	relay, err := relayaddr.Canonical(relayHostport)
	if err != nil {
		t.Fatalf("canonicalizing the relay address: %v", err)
	}
	relaysYAML := "relays:\n  home:\n    address: " + relay +
		"\n    api_key: " + relayKeyOf("relay-cards") + "\n    register: false\n"

	b := discNewNodeRelays(t, "relay-cards-b", "", relaysYAML, false)
	c := discNewNode(t, "relay-cards-c", "", false)
	discPair(t, b, c)

	a := startFakePeer(t)
	a.Pair(t, b.addr, hostilePairKey(t, b))
	a.WaitLinked(t, harness.EventTimeout)

	const seed = "relay-usable-card"
	publisher := fakerec.PublisherOf(seed)
	id, err := relayaddr.ID(relay, publisher)
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	address := relayaddr.Format(relay, id)
	a.Records(t, limCard(t, seed, "card-relay-usable", []fakerec.Addr{{Kind: "relay", Addr: address}}, 1))

	fp := limFingerprintHex(publisher)
	for _, want := range []struct {
		node   *discNode
		status localpb.BrokerStatus
	}{
		{b, localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE},
		{c, localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE},
	} {
		discWaitBroker(t, want.node, fp, discBound(2), func(info *localpb.BrokerInfo) string {
			if info.GetIsPeer() {
				return "the card is listed as a peer"
			}
			if info.GetStatus() != want.status {
				return fmt.Sprintf("status is %v, want %v", info.GetStatus(), want.status)
			}
			addrs := info.GetAdvertisedAddresses()
			if len(addrs) != 1 || addrs[0].GetKind() != "relay" || addrs[0].GetAddr() != address {
				return fmt.Sprintf("advertised addresses are %v, want the relay item %s", addrs, address)
			}
			return ""
		})
	}
}
