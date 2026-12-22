//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// lsabAddressStrings renders a list_brokers advertised address list as
// "kind addr" items.
func lsabAddressStrings(peer mcpserver.BrokerOut) []string {
	out := make([]string, 0, len(peer.Addresses))
	for _, address := range peer.Addresses {
		out = append(out, address.Kind+" "+address.Addr)
	}
	return out
}

// lsabSameSet reports whether got holds exactly the items of want, ignoring
// order.
func lsabSameSet(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	seen := make(map[string]bool, len(got))
	for _, item := range got {
		seen[item] = true
	}
	if len(seen) != len(got) {
		return false
	}
	for _, item := range want {
		if !seen[item] {
			return false
		}
	}
	return true
}

// lsabFindFingerprint returns the entry with fingerprint in out, ignoring case.
func lsabFindFingerprint(out mcpserver.ListBrokersOut, fingerprint string) (mcpserver.BrokerOut, bool) {
	for _, broker := range out.Brokers {
		if strings.EqualFold(broker.Fingerprint, fingerprint) {
			return broker, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

// TestREQBrokerPairing089 checks REQ-broker-pairing-089: the acceptor holds the
// dialer's advertised address list from pairing, across an added address, a
// restart, and a refused over-limit update.
func TestREQBrokerPairing089(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := lsdStartRelay(t, c, "hostA", "hostB")
	keyB := lsdRelayKey(t, relay, "bob")
	rsWaitKeys(t, relay, 1)

	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	configA := lsdConfig(lsdDefaultListen)
	configB := lsdConfig(lsdDefaultListen, "broker:\n  advertise: \"192.0.2.20:17443\"\n")
	relaysB := harness.RelayEntriesYAML(relay.Entry("r", keyB, true))
	lsdStartBroker(t, aNode, configA)
	lsdStartBroker(t, bNode, configB, relaysB)
	opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
	defer opB.End(t)
	rsWaitState(t, opB, "r", "registered")

	direct := "192.0.2.20:17443"
	relayURL := rpRelayURL(t, bNode, relay.Address())
	want := []string{"direct " + direct, "relay " + relayURL}

	// B initiates pairing with A's direct address.
	key := lsdCreateKey(t, opA)
	lsdConnect(t, opB, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
	lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
	lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
	lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), want)

	// While the link is up, add the advertised address b.vpn.example to B:
	// within 5 seconds A's result has all three items.
	lsdSetConfig(t, opB, "broker.advertise_extra", "[b.vpn.example]")
	want = append(want, "direct b.vpn.example:17443")
	within5s := time.Now().Add(5 * time.Second)
	harness.EventuallyPoll(t, harness.EventTimeout, "A shows all three addresses within 5 seconds", func(deadline time.Time) (bool, string) {
		if time.Now().After(within5s) {
			t.Fatalf("A's advertised list did not hold all three items within 5 seconds of adding b.vpn.example")
		}
		out, err := rsListBrokers(t, opA, deadline)
		if err != nil {
			return false, err.Error()
		}
		peer, ok := lsdFindBroker(out, lsdAlias("hostB"))
		if !ok {
			return false, "B is not listed"
		}
		if got := lsabAddressStrings(peer); !lsabSameSet(got, want) {
			return false, fmt.Sprintf("A's advertised address list is %v, want the three items %v", got, want)
		}
		return true, ""
	})

	// Restart A: the list is the same.
	opA.End(t)
	lsdStopBroker(t, aNode)
	lsdStartBroker(t, aNode, configA)
	opA = lsdOperator(t, aNode)
	lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
	lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
	lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), want)

	// A Broker never advertises more than 8 direct items, so a test dialer
	// paired with A tells the three items at pairing and then sends an update
	// holding 9 direct items: A refuses it whole as REQ-broker-pairing-048
	// specifies, keeps the three items, and states the refusal in
	// status_detail (REQ-broker-discovery-026).
	fake := startFakePeerOnNode(t, aNode, "")
	three := []fakePeerWireAddress{
		{Kind: "direct", Addr: direct},
		{Kind: "relay", Addr: relayURL},
		{Kind: "direct", Addr: "b.vpn.example:17443"},
	}
	fake.SetAdvertised(t, three, 0)
	fakeKey := lsdCreateKey(t, opA)
	fake.Pair(t, lsdShownAddress(t, c, "hostA", fakeKey.Addresses), fakeKey.Key)
	fake.WaitLinked(t, harness.EventTimeout)

	waitFake := func(what string, check func(mcpserver.BrokerOut) (bool, string)) mcpserver.BrokerOut {
		t.Helper()
		var got mcpserver.BrokerOut
		harness.EventuallyPoll(t, harness.EventTimeout, what, func(deadline time.Time) (bool, string) {
			out, err := rsListBrokers(t, opA, deadline)
			if err != nil {
				return false, err.Error()
			}
			peer, ok := lsabFindFingerprint(out, fake.fingerprint)
			if !ok {
				return false, "the fake dialer is not listed"
			}
			ok, state := check(peer)
			if !ok {
				return false, state
			}
			got = peer
			return true, ""
		})
		return got
	}
	waitFake("A holds the fake dialer's three items from pairing", func(peer mcpserver.BrokerOut) (bool, string) {
		if got := lsabAddressStrings(peer); !lsabSameSet(got, want) {
			return false, fmt.Sprintf("A's advertised address list is %v, want the three items %v", got, want)
		}
		if peer.Status != lsdStatusConnected {
			return false, "the fake dialer's status is " + peer.Status
		}
		return true, ""
	})

	nine := make([]fakePeerWireAddress, 0, 9)
	nineSet := make(map[string]bool, 9)
	for i := 0; i < 9; i++ {
		addr := fmt.Sprintf("198.51.100.%d:17443", 10+i)
		nine = append(nine, fakePeerWireAddress{Kind: "direct", Addr: addr})
		nineSet["direct "+addr] = true
	}
	fake.SetAdvertised(t, nine, 1)
	refused := waitFake("A refuses the fake dialer's over-limit list", func(peer mcpserver.BrokerOut) (bool, string) {
		got := lsabAddressStrings(peer)
		for _, item := range got {
			if nineSet[item] {
				t.Fatalf("A adopted the over-limit address %q: %v", item, got)
			}
		}
		if !lsabSameSet(got, want) {
			t.Fatalf("A's advertised address list is %v, want the three items %v", got, want)
		}
		if !strings.Contains(peer.StatusDetail, lsdRefusedListText) {
			return false, fmt.Sprintf("status_detail is %q, want the refused-list text", peer.StatusDetail)
		}
		return true, ""
	})
	if refused.Status != lsdStatusConnected {
		t.Fatalf("the fake dialer's status is %q after the refused update, want connected", refused.Status)
	}
}
