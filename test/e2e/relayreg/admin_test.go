//go:build e2e

package relayreg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay017_AdministratorCreatesUserAndKey checks that a relay
// administrator can create a user and issue a key through peers relay, and that
// a Broker configured with the key registers.
func TestREQRelay017_AdministratorCreatesUserAndKey(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")

	rn.AddUser(t, "alice")
	key, _ := rn.IssueKey(t, "alice")
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true, false))

	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	harness.Eventually(t, harness.EventTimeout, "the relay to count the registration", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= 1, fmt.Sprintf("registrations = %d", status.Registrations)
	})
}

// TestREQRelay040_IssuedKeyIsShownAndRegisters checks that the issuing
// command's output shows the key's value, and that a Broker configured with
// that value registers.
func TestREQRelay040_IssuedKeyIsShownAndRegisters(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")

	rn.AddUser(t, "bob")
	res := rn.Command(t, "key", "issue", "bob")
	if res.ExitCode != 0 {
		t.Fatalf("peers relay key issue bob: exit code %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	var key string
	for _, line := range strings.Split(res.Stdout, "\n") {
		if line = strings.TrimSpace(line); strings.HasPrefix(line, "prk_") {
			key = line
		}
	}
	if key == "" {
		t.Fatalf("the issuing command printed no key value: %q", res.Stdout)
	}
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true, false))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
}

// TestREQRelay041_TwoKeysForOneUser checks that one relay user holds several
// keys, that Brokers with either key register at the same time, and that
// listing the user's keys shows both, the first with its note.
func TestREQRelay041_TwoKeysForOneUser(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")

	rn.AddUser(t, "alice")
	firstKey, firstID := issueKeyWithNote(t, rn, "alice", "laptop")
	secondKey, secondID := rn.IssueKey(t, "alice")

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", firstKey, true, false))
	setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", secondKey, true, false))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")
	// Neither key's registration ended when the other registered.
	harness.Consistently(t, time.Second, "both keys' registrations to stay up", func() (bool, string) {
		for _, node := range []string{"hostA", "hostB"} {
			if state, detail := relayState(t, rc.broker(t, node), "home"); state != "registered" || detail != "" {
				return false, fmt.Sprintf("%s is %s (%s)", node, state, detail)
			}
		}
		return true, ""
	})

	list := rn.Command(t, "key", "list", "alice")
	if list.ExitCode != 0 {
		t.Fatalf("peers relay key list alice: exit code %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
	}
	if !strings.Contains(list.Stdout, firstID) || !strings.Contains(list.Stdout, secondID) {
		t.Fatalf("the listing does not show both key ids %s and %s:\n%s", firstID, secondID, list.Stdout)
	}
	firstRow := rowWithField(list.Stdout, firstID)
	if !strings.Contains(firstRow, "laptop") {
		t.Errorf("the first key's row does not show its note:\n%s", firstRow)
	}
	secondRow := rowWithField(list.Stdout, secondID)
	if strings.Contains(secondRow, "laptop") {
		t.Errorf("the second key's row shows the first key's note:\n%s", secondRow)
	}
}

// rowWithField returns the line of a table that holds field.
func rowWithField(text, field string) string {
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, field) {
			return line
		}
	}
	return ""
}

// TestREQRelay027_ConnectionLogRecord checks that a relayed link between two
// Brokers logs one relayed record with the user, rendezvous id, byte counts,
// duration and close reason, and no message content.
func TestREQRelay027_ConnectionLogRecord(t *testing.T) {
	const (
		body       = "relayreg-secret-body-85"
		dialerName = "relayregdialer85"
		targetName = "relayregtarget85"
	)
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")

	dialer := rc.peer(t, "hostA", dialerName)
	target := rc.peer(t, "hostB", targetName)
	pairThroughRelay(t, rc.c, dialer, target, rn)
	peerAlias := relayedPeerAlias(t, dialer.node)
	waitAgentVisible(t, dialer.sess, targetName)

	sent := dialer.sess.Call(t, "send_message", map[string]any{
		"to":      targetName + "@" + peerAlias,
		"message": body,
	})
	sent.MustOK(t)

	disconnect := dialer.sess.Call(t, "disconnect_broker", map[string]any{"broker": peerAlias})
	disconnect.MustOK(t)

	var relayed []harness.RelayConnRecord
	harness.Eventually(t, harness.EventTimeout, "the relay to log the closed relayed connection", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		relayed = relayed[:0]
		for _, record := range records {
			if record.Kind == "relayed" {
				relayed = append(relayed, record)
			}
		}
		return len(relayed) == 1, fmt.Sprintf("%d relayed records", len(relayed))
	})
	record := relayed[0]
	// The connection is logged once, not once per leg.
	harness.Consistently(t, time.Second, "one relayed record for the connection", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		count := 0
		for _, candidate := range records {
			if candidate.Kind == "relayed" {
				count++
			}
		}
		return count == 1, fmt.Sprintf("%d relayed records", count)
	})
	if record.User != "alice" {
		t.Errorf("relayed record user = %q, want %q", record.User, "alice")
	}
	if record.RendezvousID == "" {
		t.Errorf("relayed record has no rendezvous id: %v", record.Fields)
	}
	if record.BytesUp <= 0 || record.BytesDown <= 0 {
		t.Errorf("relayed record byte counts are up=%d down=%d, want both positive", record.BytesUp, record.BytesDown)
	}
	if record.Duration <= 0 {
		t.Errorf("relayed record duration = %v, want positive", record.Duration)
	}
	if record.CloseReason == "" {
		t.Errorf("relayed record has no close reason: %v", record.Fields)
	}

	log := string(rn.Log(t))
	for _, secret := range []string{body, dialerName, targetName} {
		if strings.Contains(log, secret) {
			t.Errorf("the relay log holds the message content %q", secret)
		}
	}
}

// relayedPeerAlias returns the alias of the Broker's relayed peer.
func relayedPeerAlias(t *testing.T, broker *harness.Node) string {
	t.Helper()
	resp, detail := broker.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("list_brokers failed: %s", detail.GetMessage())
	}
	for _, peer := range resp.GetBrokers() {
		if peer.GetIsPeer() && peer.GetLinkPath() == localpb.LinkPath_LINK_PATH_RELAYED {
			return peer.GetAlias()
		}
	}
	t.Fatalf("the Broker has no relayed peer: %v", resp.GetBrokers())
	return ""
}
