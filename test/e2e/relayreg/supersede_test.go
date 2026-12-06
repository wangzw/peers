//go:build e2e

package relayreg

import (
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay047And048_SupersedingRegistration checks that a second
// registration under one identity takes effect, ends the first and states the
// supersession on it, and that a dial reaches the second connection.
func TestREQRelay047And048_SupersedingRegistration(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")

	fpText := rc.c.RelayClientIdentity(t, "hostA", "supersedeA")
	fpBytes, err := hex.DecodeString(fpText)
	if err != nil || len(fpBytes) != 32 {
		t.Fatalf("the identity fingerprint %q is not 32 hex bytes: %v", fpText, err)
	}
	var fp [32]byte
	copy(fp[:], fpBytes)
	id, err := relayaddr.ID(rn.Address(), fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}

	spec := harness.RelayClientLegSpec{
		Identity: "supersedeA", Addr: rn.Address(), Kind: "register", APIKey: key,
		Bound: harness.EventTimeout,
	}
	first := rc.c.RelayClientOpen(t, "hostA", spec)
	if first.Answer.Kind != "registered" {
		t.Fatalf("the first registration answered %q (%s), want registered", first.Answer.Kind, first.Answer.Reason)
	}
	// Only the second connection answers a join offer, so the test can tell
	// which registration the relay routed the dial to.
	spec.AutoAccept = true
	second := rc.c.RelayClientOpen(t, "hostA", spec)
	if second.Answer.Kind != "registered" {
		t.Fatalf("the second registration answered %q (%s), want registered", second.Answer.Kind, second.Answer.Reason)
	}

	harness.Eventually(t, harness.EventTimeout, "the first registration to receive Superseded", func() (bool, string) {
		events := rc.c.RelayClientEvents(t, "hostA", first.Leg)
		for _, event := range events.Events {
			if event.Kind == "superseded" {
				if event.At.IsZero() {
					return false, "superseded arrives with no time"
				}
				return true, ""
			}
		}
		return false, "the event is missing"
	})
	harness.Eventually(t, harness.EventTimeout, "the first registration to close", func() (bool, string) {
		events := rc.c.RelayClientEvents(t, "hostA", first.Leg)
		return events.Closed && !events.ClosedAt.IsZero(), "the first leg is still open"
	})

	probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: id, Timeout: harness.EventTimeout,
	})
	if probe.Answer != "ok" {
		t.Errorf("a dial naming %s answered %q, want ok", id, probe.Answer)
	}

	firstEvents := rc.c.RelayClientEvents(t, "hostA", first.Leg)
	if joinOfferCount(firstEvents) != 0 {
		t.Errorf("the superseded registration received a join offer: %+v", firstEvents.Events)
	}
	// The second registration must receive the dial notification, so the dial
	// reached the registration that took the first one's place.
	harness.Eventually(t, harness.EventTimeout, "the second registration to receive the dial", func() (bool, string) {
		events := rc.c.RelayClientEvents(t, "hostA", second.Leg)
		for _, event := range events.Events {
			if event.Kind == "dial" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d events", len(events.Events))
	})
}

// joinOfferCount returns how many dial notifications events holds.
func joinOfferCount(events harness.RelayClientEvents) int {
	count := 0
	for _, event := range events.Events {
		if event.Kind == "dial" {
			count++
		}
	}
	return count
}

// TestREQRelay050_SupersededOnOldConnectionIsIgnored checks that a Broker whose
// stalled registration connection is superseded stays registered and reachable
// through the relay.
func TestREQRelay050_SupersededOnOldConnectionIsIgnored(t *testing.T) {
	const keepalive = `link:
  keepalive_interval: 5s
  keepalive_timeout: 2s
`
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
		BrokerConfig: map[string]string{"hostA": harness.ConfigYAML(fastReconnect, keepalive)},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	waitRelayState(t, hostA, "home", "registered", "")

	conns := rc.c.Conns(t, "hostA", rn.Address())
	if len(conns) == 0 {
		t.Fatalf("the Broker has no established connection to the relay")
	}
	rc.c.StallConn(t, "hostA", conns[0])

	waitCloseReason(t, rn, "registration", "superseded")
	waitRelayState(t, hostA, "home", "registered", "")
	harness.Consistently(t, 2*reconnectMax, "the relay state to stay registered", func() (bool, string) {
		state, detail := relayState(t, hostA, "home")
		return state == "registered" && detail == "", state + " " + detail
	})

	id, err := relayaddr.ID(rn.Address(), brokerFingerprint(t, hostA))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: id, Timeout: harness.EventTimeout,
	})
	if probe.Answer != "joined" {
		t.Errorf("a dial naming %s answered %q, want joined", id, probe.Answer)
	}
}
