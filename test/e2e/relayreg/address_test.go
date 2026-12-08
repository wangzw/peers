//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay010_RelayAddressesDifferAndSurviveRestart checks that a Broker
// with two relays shows two relay addresses whose rendezvous ids differ, and
// that both are unchanged after the Broker restarts.
func TestREQRelay010_RelayAddressesDifferAndSurviveRestart(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  2,
		Users:   map[string][]string{"relay1": {"alice"}, "relay2": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {
				{Relay: "relay1", User: "alice", Name: "one", Register: true},
				{Relay: "relay2", User: "alice", Name: "two", Register: true},
			},
		},
	})
	hostA := rc.broker(t, "hostA")
	waitRelayState(t, hostA, "one", "registered", "")
	waitRelayState(t, hostA, "two", "registered", "")

	first, second := relayAddressOf(t, hostA, "one"), relayAddressOf(t, hostA, "two")
	checkRelayAddress(t, rc, hostA, first, "relay1")
	checkRelayAddress(t, rc, hostA, second, "relay2")
	_, firstID, err := relayaddr.Parse(first)
	if err != nil {
		t.Fatalf("parsing %s: %v", first, err)
	}
	_, secondID, err := relayaddr.Parse(second)
	if err != nil {
		t.Fatalf("parsing %s: %v", second, err)
	}
	if firstID == secondID {
		t.Fatalf("both relays use the rendezvous id %s", firstID)
	}

	fp := brokerFingerprint(t, hostA)
	hostA.StopBroker(t, syscall.SIGTERM)
	mustStartBroker(t, hostA, string(hostA.ReadConfig(t)))
	waitRelayState(t, hostA, "one", "registered", "")
	waitRelayState(t, hostA, "two", "registered", "")

	if got := relayAddressOf(t, hostA, "one"); got != first {
		t.Errorf("the address at relay1 changed from %s to %s", first, got)
	}
	if got := relayAddressOf(t, hostA, "two"); got != second {
		t.Errorf("the address at relay2 changed from %s to %s", second, got)
	}
	// REQ-relay-043: the id at each relay stays the Broker's id there.
	checkRelayAddressWithFingerprint(t, rc, hostA, first, "relay1", fp)
	checkRelayAddressWithFingerprint(t, rc, hostA, second, "relay2", fp)
}

// checkRelayAddress checks that address is the Broker's relay address at the
// named relay, with an id derived from its current identity.
func checkRelayAddress(t *testing.T, rc *relayCluster, broker *harness.Node, address, relayName string) {
	t.Helper()
	checkRelayAddressWithFingerprint(t, rc, broker, address, relayName, brokerFingerprint(t, broker))
}

// checkRelayAddressWithFingerprint checks address against the relay's canonical
// address and the id fp derives there.
func checkRelayAddressWithFingerprint(t *testing.T, rc *relayCluster, broker *harness.Node, address, relayName string, fp [32]byte) {
	t.Helper()
	inner := address
	if open := strings.Index(inner, "("); open >= 0 && strings.HasSuffix(inner, ")") {
		inner = inner[open+1 : len(inner)-1]
	}
	relayPart, id, err := relayaddr.Parse(inner)
	if err != nil {
		t.Fatalf("parsing %s: %v", address, err)
	}
	canonical, err := relayaddr.Canonical(rc.relay(t, relayName).Address())
	if err != nil {
		t.Fatalf("canonicalizing the relay address: %v", err)
	}
	if relayPart != canonical {
		t.Errorf("relay address %s names %s, want %s", address, relayPart, canonical)
	}
	wantID, err := relayaddr.ID(canonical, fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	if id != wantID {
		t.Errorf("relay address %s has id %s, want %s", address, id, wantID)
	}
}

// TestREQRelay011_RelayAddressForm checks that the relay address uses the
// documented form in the advertised list, in a card a third Broker lists and in
// a pairing key's result.
func TestREQRelay011_RelayAddressForm(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 3,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	hostA := rc.broker(t, "hostA")
	rn := rc.relay(t, "relay1")
	waitRelayState(t, hostA, "home", "registered", "")

	address := relayAddressOf(t, hostA, "home")
	checkRelayAddress(t, rc, hostA, address, "relay1")

	opA := rc.peer(t, "hostA", "relay11opA")
	key := opA.sess.Call(t, "create_pairing_key", map[string]any{})
	key.MustOK(t)
	pairKey, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(key.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	shown := relayAddressIn(t, pairKey.Addresses, rn.Address())
	checkRelayAddress(t, rc, hostA, shown, "relay1")

	opC := rc.peer(t, "hostC", "relay11opC")
	direct := net.JoinHostPort(rc.c.Addr("hostA", "net"), "17443")
	connect := opC.sess.Call(t, "connect_broker", map[string]any{"address": direct, "key": pairKey.Key})
	connect.MustOK(t)
	connected, err := harness.Decode[mcpserver.ConnectBrokerOut](string(connect.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}

	harness.EventuallyPoll(t, harness.EventTimeout, "the card of "+connected.Alias+" to hold the relay address", func(deadline time.Time) (bool, string) {
		list, err := opC.sess.PollCall(t, deadline, "list_brokers", map[string]any{})
		if err != nil {
			return false, err.Error()
		}
		if list.IsError {
			return false, list.Text
		}
		out, err := harness.Decode[mcpserver.ListBrokersOut](string(list.Structured))
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias != connected.Alias {
				continue
			}
			for _, item := range broker.Addresses {
				if item.Kind == "relay" && item.Addr == address {
					return true, ""
				}
			}
			return false, fmt.Sprintf("the addresses are %v", broker.Addresses)
		}
		return false, "the peer is missing"
	})
}
