//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQBrokerConfig077_AdvertisedRelayAddresses checks that the advertised
// list holds a relay address for exactly the entries set to register, whatever
// their state, in both a dialer's result and a non-peer's card, and that a
// Broker with no direct listen still advertises its relay address.
func TestREQBrokerConfig077_AdvertisedRelayAddresses(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 4,
		Relays:  2,
		Users:   map[string][]string{"relay1": {"alice"}, "relay2": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {
				{Relay: "relay1", User: "alice", Name: "r1", Register: true},
				{Relay: "relay2", User: "alice", Name: "r2", Register: true},
			},
			"hostD": {{Relay: "relay1", User: "alice", Name: "r1", Register: true}},
		},
		BrokerConfig: map[string]string{
			"hostA": "broker:\n  public: true\ndirectory:\n  reconcile_interval: 1s\n",
			"hostB": "directory:\n  reconcile_interval: 1s\n",
			"hostC": "directory:\n  reconcile_interval: 1s\n",
			"hostD": "broker:\n  listen: \"\"\ndirectory:\n  reconcile_interval: 1s\n",
		},
	})
	rn1, rn2 := rc.relay(t, "relay1"), rc.relay(t, "relay2")
	hostA, hostD := rc.broker(t, "hostA"), rc.broker(t, "hostD")
	waitRelayState(t, hostA, "r1", "registered", "")
	waitRelayState(t, hostA, "r2", "registered", "")
	waitRelayState(t, hostD, "r1", "registered", "")

	// A Broker without a direct listen advertises its relay address at R1.
	if got := relayAddressOf(t, hostD, "r1"); !strings.HasPrefix(got, "relay://"+rn1.Address()+"/") {
		t.Errorf("the Broker without a direct listen advertises %q, want its relay address at %s", got, rn1.Address())
	}

	a := rc.peer(t, "hostA", "advA")
	b := rc.peer(t, "hostB", "advB")
	c := rc.peer(t, "hostC", "advC")
	aliasA := pairDirectly(t, rc.c, b, a)
	pairDirectly(t, rc.c, c, b)

	// The non-peer C learns A's card through B; A is public.
	harness.EventuallyPoll(t, harness.EventTimeout, "the non-peer to list A's card", func(deadline time.Time) (bool, string) {
		card, ok, err := brokerCard(t, c.sess, deadline, aliasA)
		if err != nil {
			return false, err.Error()
		}
		if !ok {
			return false, "A is not listed"
		}
		if card.IsPeer {
			return false, "A is listed as a peer"
		}
		return true, ""
	})

	want := advertisedSet(t, hostA)
	if !setHasRelayAt(want, rn1.Address()) || !setHasRelayAt(want, rn2.Address()) {
		t.Fatalf("the Broker's own advertised list lacks a relay address at R1 or R2: %v", want)
	}
	dialerCard := requireBrokerCard(t, b, aliasA)
	nonPeerCard := requireBrokerCard(t, c, aliasA)
	checkAdvertisedSet(t, "the dialer's card", dialerCard, want)
	checkAdvertisedSet(t, "the non-peer's card", nonPeerCard, want)

	// A third relay set not to register adds no address anywhere.
	dead := net.JoinHostPort(rc.c.Addr("relay1", "net"), "17445")
	setRelayEntry(t, hostA, harness.RelayEntry{
		Name: "r3", Address: dead, APIKey: rc.key(t, "relay1", "alice"), Register: false,
	})
	waitRelayState(t, hostA, "r3", "registration off", "")
	want = advertisedSet(t, hostA)
	checkAdvertisedSet(t, "the dialer's card with a third entry off", requireBrokerCard(t, b, aliasA), want)
	checkAdvertisedSet(t, "the non-peer's card with a third entry off", requireBrokerCard(t, c, aliasA), want)
	if setHasRelayAt(want, dead) {
		t.Errorf("the advertised list holds an address at the non-registering relay %s: %v", dead, want)
	}

	// R2 unreachable leaves the relay state registering and its address in
	// both lists.
	rejectRelayDials(t, rc.c, "hostA", rn2)
	rn2.Restart(t)
	waitRelayState(t, hostA, "r2", "registering", "relay unreachable")
	want = advertisedSet(t, hostA)
	if !setHasRelayAt(want, rn2.Address()) {
		t.Fatalf("the advertised list dropped the unreachable relay's address: %v", want)
	}
	checkAdvertisedSet(t, "the dialer's card with R2 unreachable", requireBrokerCard(t, b, aliasA), want)
	checkAdvertisedSet(t, "the non-peer's card with R2 unreachable", requireBrokerCard(t, c, aliasA), want)
}

// pairDirectly pairs dialer with target through target's direct address and
// waits for the link, returning the target's alias.
func pairDirectly(t *testing.T, c *harness.Cluster, dialer, target *relayPeer) string {
	t.Helper()
	res := target.sess.Call(t, "create_pairing_key", map[string]any{})
	res.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(res.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := net.JoinHostPort(c.Addr(target.name, "net"), "17443")
	connect := dialer.sess.Call(t, "connect_broker", map[string]any{"address": address, "key": out.Key})
	connect.MustOK(t)
	connected, err := harness.Decode[mcpserver.ConnectBrokerOut](string(connect.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	harness.Eventually(t, harness.EventTimeout, "the link to "+connected.Alias+" to connect", func() (bool, string) {
		return linkConnected(t, dialer.node, connected.Alias), "the link is not connected"
	})
	return connected.Alias
}

// brokerCard returns the card a session's list_brokers shows for alias.
func brokerCard(t *testing.T, sess *harness.Session, deadline time.Time, alias string) (mcpserver.BrokerOut, bool, error) {
	t.Helper()
	res, err := sess.PollCall(t, deadline, "list_brokers", map[string]any{})
	if err != nil {
		return mcpserver.BrokerOut{}, false, err
	}
	if res.IsError {
		return mcpserver.BrokerOut{}, false, fmt.Errorf("list_brokers: %s", res.Text)
	}
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(res.Structured))
	if err != nil {
		return mcpserver.BrokerOut{}, false, err
	}
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker, true, nil
		}
	}
	return mcpserver.BrokerOut{}, false, nil
}

// requireBrokerCard fails the test unless the session lists alias, and returns
// its card.
func requireBrokerCard(t *testing.T, peer *relayPeer, alias string) mcpserver.BrokerOut {
	t.Helper()
	card, ok, err := brokerCard(t, peer.sess, time.Now().Add(harness.EventTimeout), alias)
	if err != nil {
		t.Fatalf("list_brokers on %s: %v", peer.name, err)
	}
	if !ok {
		t.Fatalf("the Broker lists no card for %s on %s", alias, peer.name)
	}
	return card
}

// advertisedSet returns the Broker's advertised addresses as sorted
// kind-address strings.
func advertisedSet(t *testing.T, broker *harness.Node) []string {
	t.Helper()
	resp, detail := broker.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("status failed: %s", detail.GetMessage())
	}
	out := make([]string, 0, len(resp.GetAdvertisedAddresses()))
	for _, item := range resp.GetAdvertisedAddresses() {
		out = append(out, item.GetKind()+" "+item.GetAddr())
	}
	sort.Strings(out)
	return out
}

// checkAdvertisedSet compares a card's advertised addresses with want.
func checkAdvertisedSet(t *testing.T, what string, card mcpserver.BrokerOut, want []string) {
	t.Helper()
	got := make([]string, 0, len(card.Addresses))
	for _, item := range card.Addresses {
		got = append(got, item.Kind+" "+item.Addr)
	}
	sort.Strings(got)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("%s advertises:\n%s\nwant:\n%s", what, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// setHasRelayAt reports whether set holds a relay item at host:port.
func setHasRelayAt(set []string, hostPort string) bool {
	prefix := "relay relay://" + hostPort + "/"
	for _, item := range set {
		if strings.HasPrefix(item, prefix) {
			return true
		}
	}
	return false
}
