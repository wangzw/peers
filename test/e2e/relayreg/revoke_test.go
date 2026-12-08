//go:build e2e

package relayreg

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
	"gopkg.in/yaml.v3"
)

// TestREQRelay018_RevokingKeyClosesRegistrationAndLink checks that revoking a
// key closes the registration and the relayed link under it, that the Broker
// reports the rejection, and that reconnecting with the key is refused.
func TestREQRelay018_RevokingKeyClosesRegistrationAndLink(t *testing.T) {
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
	key := rc.key(t, "relay1", "alice")
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")

	dialer := rc.peer(t, "hostA", "revoke18dialer")
	target := rc.peer(t, "hostB", "revoke18target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	peerAlias := relayedPeerAlias(t, dialer.node)

	// Before the key is revoked, take a data-connection token for a dial that has
	// not opened its data connection, and open a registration that will observe
	// the key's revocation.
	pendingID := rcRendezvousID(t, rc.c, "hostA", "revoke18pending", rn.Address())
	pendingTarget := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "revoke18pending", Addr: rn.Address(), Kind: "register", APIKey: key,
		AutoAccept: true, Bound: harness.EventTimeout,
	})
	if pendingTarget.Answer.Kind != "registered" {
		t.Fatalf("the pending target's registration answered %q (%s), want registered", pendingTarget.Answer.Kind, pendingTarget.Answer.Reason)
	}
	pendingDial := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: key, DialID: pendingID, NoData: true, Bound: harness.EventTimeout,
	})
	if pendingDial.Answer.Kind != "dialed" || pendingDial.Answer.Token == "" {
		t.Fatalf("the pending dial answered %q (%s) with token %q, want dialed with a token",
			pendingDial.Answer.Kind, pendingDial.Answer.Reason, pendingDial.Answer.Token)
	}
	pendingEndpoint := relayWebSocketEndpoint(t, pendingDial.Answer.Endpoints)
	stream := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "revoke18stream", Addr: rn.Address(), Kind: "register", APIKey: key, Bound: harness.EventTimeout,
	})
	if stream.Answer.Kind != "registered" {
		t.Fatalf("the observing registration answered %q (%s), want registered", stream.Answer.Kind, stream.Answer.Reason)
	}

	revoke := rn.Command(t, "key", "revoke", rc.keyID(t, "relay1", "alice"))
	if revoke.ExitCode != 0 {
		t.Fatalf("peers relay key revoke: exit code %d: %s%s", revoke.ExitCode, revoke.Stdout, revoke.Stderr)
	}

	// The registration under the revoked key learns of it on its event stream and
	// is closed before the revoke command returns: the command waits for the relay
	// to adopt the revocation, by which point the relay has sent key_invalid and
	// closed the stream. Only a very short upper bound allows for the event's
	// delivery over the local socket.
	harness.Eventually(t, 2*time.Second, "the registration under the revoked key to receive key_invalid and close when the command returns", func() (bool, string) {
		events := rc.c.RelayClientEvents(t, "hostA", stream.Leg)
		keyInvalid := false
		for _, event := range events.Events {
			if event.Kind == "key_invalid" {
				keyInvalid = true
			}
		}
		return keyInvalid && events.Closed, fmt.Sprintf("closed=%t events=%+v", events.Closed, events.Events)
	})
	pending := openDataplaneConnect(t, rc.c, "hostA", pendingEndpoint, pendingDial.Answer.Token)
	if pending.Answer.Kind != "refused" {
		t.Errorf("a data connection with a token issued before the revocation answered %q (%s), want refused",
			pending.Answer.Kind, pending.Answer.Reason)
	}

	for _, node := range []string{"hostA", "hostB"} {
		waitRelayState(t, rc.broker(t, node), "home", "registration failed", "relay rejected the API key")
	}
	waitLinkNotConnected(t, dialer.node, peerAlias)
	waitCloseReason(t, rn, "registration", "key_invalid")
	waitCloseReason(t, rn, "relayed", "key_invalid")

	res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: "revoke18dial", Timeout: harness.EventTimeout,
	})
	if res.Answer != "key_revoked" {
		t.Errorf("a dial with the revoked key answered %q, want key_revoked", res.Answer)
	}
}

// TestREQRelay018_AcceptingKeyRevoked checks that revoking the key that
// accepted a dial closes the relayed connection on both sides although the
// target registered under another key of the same user.
func TestREQRelay018_AcceptingKeyRevoked(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
	})
	rn := rc.relay(t, "relay1")
	registerKey, _ := rn.IssueKey(t, "alice")
	acceptKey, acceptID := rn.IssueKey(t, "alice")
	dialerKey := rc.key(t, "relay1", "bob")

	id := rcRendezvousID(t, rc.c, "hostA", "revoke18btarget", rn.Address())
	target := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "revoke18btarget", Addr: rn.Address(), Kind: "register", APIKey: registerKey,
		Bound: harness.EventTimeout,
	})
	if target.Answer.Kind != "registered" {
		t.Fatalf("the registration answered %q (%s), want registered", target.Answer.Kind, target.Answer.Reason)
	}
	// The relay answers the dialer only once the target has accepted, so the
	// dial is opened in a goroutine while the target answers with the key whose
	// revocation the test checks.
	dialerCh := make(chan harness.RelayClientLeg, 1)
	go func() {
		dialerCh <- rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "dial", APIKey: dialerKey, DialID: id,
			Bound: harness.EventTimeout,
		})
	}()
	var dialID string
	harness.Eventually(t, harness.EventTimeout, "the target to receive the dial notification", func() (bool, string) {
		for _, event := range rc.c.RelayClientEvents(t, "hostA", target.Leg).Events {
			if event.Kind == "dial" && event.DialID != "" {
				dialID = event.DialID
				return true, ""
			}
		}
		return false, "no dial notification"
	})
	accepted := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "accept", APIKey: acceptKey, AcceptID: dialID,
		Bound: harness.EventTimeout,
	})
	if accepted.Answer.Kind != "joined" {
		t.Fatalf("the accept leg answered %q (%s), want joined", accepted.Answer.Kind, accepted.Answer.Reason)
	}
	dialer := <-dialerCh
	if dialer.Answer.Kind != "joined" {
		t.Fatalf("the dialer's leg answered %q (%s), want joined", dialer.Answer.Kind, dialer.Answer.Reason)
	}
	payload := []byte("carried before the revocation")
	rc.c.RelayClientWrite(t, "hostA", dialer.Leg, payload)
	harness.Eventually(t, harness.EventTimeout, "the target to read the dialer's bytes", func() (bool, string) {
		stats := rc.c.RelayClientStats(t, "hostA", accepted.Leg)
		return stats.BytesRead >= int64(len(payload)), "the accept leg read no bytes"
	})

	revoke := rn.Command(t, "key", "revoke", acceptID)
	if revoke.ExitCode != 0 {
		t.Fatalf("peers relay key revoke: exit code %d: %s%s", revoke.ExitCode, revoke.Stdout, revoke.Stderr)
	}
	for _, leg := range []string{dialer.Leg, accepted.Leg} {
		harness.Eventually(t, harness.EventTimeout, "the relayed connection to close on both sides", func() (bool, string) {
			return rc.c.RelayClientEvents(t, "hostA", leg).Closed, "the leg is open"
		})
	}
	waitCloseReason(t, rn, "relayed", "key_invalid")
}

// TestREQRelay019_DisablingUserClosesBothKeys checks that disabling a relay
// user closes the registrations and relayed links of both its keys while another
// user's registration and link stay up.
func TestREQRelay019_DisablingUserClosesBothKeys(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 4, Relays: 1})
	rn := rc.relay(t, "relay1")
	rn.AddUser(t, "alice")
	aliceFirst, _ := rn.IssueKey(t, "alice")
	aliceSecond, _ := rn.IssueKey(t, "alice")
	rn.AddUser(t, "bob")
	bobKey, _ := rn.IssueKey(t, "bob")

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", aliceFirst, true))
	setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", aliceSecond, true))
	setRelayEntry(t, rc.broker(t, "hostC"), rn.Entry("home", bobKey, true))
	setRelayEntry(t, rc.broker(t, "hostD"), rn.Entry("home", bobKey, true))
	for _, node := range []string{"hostA", "hostB", "hostC", "hostD"} {
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}

	aliceDialer := rc.peer(t, "hostA", "disable19adialer")
	aliceTarget := rc.peer(t, "hostB", "disable19atarget")
	pairThroughRelay(t, rc.c, aliceDialer, aliceTarget, rn)
	alicePeer := relayedPeerAlias(t, aliceDialer.node)

	// A second link is dialed with alice's second key, so both keys hold a
	// relayed link of their own.
	fpText := rc.c.RelayClientIdentity(t, "hostA", "disable19secondtarget")
	fpBytes, err := hex.DecodeString(fpText)
	if err != nil || len(fpBytes) != 32 {
		t.Fatalf("the identity fingerprint %q is not 32 hex bytes: %v", fpText, err)
	}
	var fp [32]byte
	copy(fp[:], fpBytes)
	secondID, err := relayaddr.ID(rn.Address(), fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	secondTarget := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "disable19secondtarget", Addr: rn.Address(),
		Kind: "register", APIKey: aliceSecond, AutoAccept: true, Bound: harness.EventTimeout,
	})
	if secondTarget.Answer.Kind != "registered" {
		t.Fatalf("the second key's registration answered %q (%s), want registered", secondTarget.Answer.Kind, secondTarget.Answer.Reason)
	}
	secondDial := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: aliceSecond, DialID: secondID, Bound: harness.EventTimeout,
	})
	if secondDial.Answer.Kind != "joined" {
		t.Fatalf("the second key's dial answered %q (%s), want joined", secondDial.Answer.Kind, secondDial.Answer.Reason)
	}
	secondDialLeg := secondDial.Leg

	bobDialer := rc.peer(t, "hostC", "disable19bdialer")
	bobTarget := rc.peer(t, "hostD", "disable19btarget")
	pairThroughRelay(t, rc.c, bobDialer, bobTarget, rn)
	bobPeer := relayedPeerAlias(t, bobDialer.node)

	disable := rn.Command(t, "user", "disable", "alice")
	if disable.ExitCode != 0 {
		t.Fatalf("peers relay user disable alice: exit code %d: %s%s", disable.ExitCode, disable.Stdout, disable.Stderr)
	}

	for _, node := range []string{"hostA", "hostB"} {
		waitRelayState(t, rc.broker(t, node), "home", "registration failed", "relay rejected the API key")
	}
	waitLinkNotConnected(t, aliceDialer.node, alicePeer)
	for _, leg := range []string{secondDialLeg, secondTarget.Leg} {
		harness.Eventually(t, harness.EventTimeout, "the link dialed by alice's second key to close", func() (bool, string) {
			return rc.c.RelayClientEvents(t, "hostA", leg).Closed, "the leg is open"
		})
	}
	for _, key := range []string{aliceFirst, aliceSecond} {
		res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: rn.Address(), APIKey: key, DialID: "disable19dial", Timeout: harness.EventTimeout,
		})
		if res.Answer != "user_disabled" {
			t.Errorf("a dial with a disabled user's key answered %q, want user_disabled", res.Answer)
		}
	}

	harness.Consistently(t, 3*harness.FastReconnectMax, "bob's relays and link to stay up", func() (bool, string) {
		for _, node := range []string{"hostC", "hostD"} {
			if state, detail := relayState(t, rc.broker(t, node), "home"); state != "registered" || detail != "" {
				return false, fmt.Sprintf("%s is %s (%s)", node, state, detail)
			}
		}
		if !linkConnected(t, bobDialer.node, bobPeer) {
			return false, "bob's link is not connected"
		}
		return true, ""
	})
}

// relayState returns the named relay entry's state name and detail.
func relayState(t testing.TB, broker *harness.Node, name string) (string, string) {
	t.Helper()
	resp, detail := broker.Oracle().Status(t)
	if detail != nil {
		return "", detail.GetMessage()
	}
	for _, info := range resp.GetRelays() {
		if info.GetName() == name {
			return localpb.RelayStateName(info.GetState()), info.GetDetail()
		}
	}
	return "missing", ""
}

// linkConnected reports whether broker lists alias as a connected peer.
func linkConnected(t testing.TB, broker *harness.Node, alias string) bool {
	t.Helper()
	resp, detail := broker.Oracle().ListBrokers(t)
	if detail != nil {
		return false
	}
	for _, peer := range resp.GetBrokers() {
		if peer.GetAlias() == alias {
			return peer.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED
		}
	}
	return false
}

// waitLinkNotConnected waits until broker no longer lists alias as connected.
func waitLinkNotConnected(t *testing.T, broker *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+alias+" to close", func() (bool, string) {
		if linkConnected(t, broker, alias) {
			return false, "the link is still connected"
		}
		return true, ""
	})
}

// waitCloseReason waits until the relay's connection log holds a record of kind
// with close_reason reason.
func waitCloseReason(t *testing.T, rn *harness.RelayNode, kind, reason string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("a %s record closed with %s", kind, reason), func() (bool, string) {
		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.Kind == kind && record.CloseReason == reason {
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d records", len(records))
	})
}

// usersFilePath returns the relay's users and keys file.
func (rc *relayCluster) usersFilePath(t *testing.T, relayName string) string {
	t.Helper()
	paths, ok := rc.paths[relayName]
	if !ok {
		t.Fatalf("no relay named %q", relayName)
	}
	return paths.UsersFile
}

// editUsersFile rewrites the relay's users and keys file with edit, saving it
// the way an editor does: a temporary file in the same directory, renamed over
// the original. The relay reloads the file without a restart.
func editUsersFile(t *testing.T, rc *relayCluster, relayName string, edit func([]byte) []byte) {
	t.Helper()
	node := rc.c.Node(rc.relay(t, relayName).Node())
	path := rc.usersFilePath(t, relayName)
	replaced := edit(append([]byte(nil), node.ReadFile(t, path)...))
	if replaced == nil {
		t.Fatalf("editUsersFile: the edit returned nil")
	}
	replaceFileAsAccount(t, node.Exec, path, replaced, 0o600)
}

// setUserDisabled rewrites a users and keys file with the named user's disabled
// flag set.
func setUserDisabled(t testing.TB, data []byte, user string, disabled bool) []byte {
	t.Helper()
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decoding the users and keys file: %v", err)
	}
	users, ok := doc["users"].(map[string]any)
	if !ok {
		t.Fatalf("the users and keys file has no users mapping")
	}
	fields, ok := users[user].(map[string]any)
	if !ok {
		t.Fatalf("the users and keys file has no user %q", user)
	}
	fields["disabled"] = disabled
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		t.Fatalf("encoding the users and keys file: %v", err)
	}
	return buf.Bytes()
}
