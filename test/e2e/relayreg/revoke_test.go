//go:build e2e

package relayreg

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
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

	revoke := rn.Command(t, "key", "revoke", rc.keyID(t, "relay1", "alice"))
	if revoke.ExitCode != 0 {
		t.Fatalf("peers relay key revoke: exit code %d: %s%s", revoke.ExitCode, revoke.Stdout, revoke.Stderr)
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
	if res.Answer != relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String() {
		t.Errorf("a dial with the revoked key answered %q, want %q", res.Answer, relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)
	}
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

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", aliceFirst, true, false))
	setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", aliceSecond, true, false))
	setRelayEntry(t, rc.broker(t, "hostC"), rn.Entry("home", bobKey, true, false))
	setRelayEntry(t, rc.broker(t, "hostD"), rn.Entry("home", bobKey, true, false))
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
		Identity: "disable19secondtarget", Addr: rn.Address(), Fingerprint: rn.Fingerprint(),
		Kind: "register", APIKey: aliceSecond, AutoAccept: true, Bound: harness.EventTimeout,
	})
	if secondTarget.Answer.Kind != "registered" {
		t.Fatalf("the second key's registration answered %q (%s), want registered", secondTarget.Answer.Kind, secondTarget.Answer.Reason)
	}
	secondDial := openScriptedDial(t, rc.c, "hostA", rn, aliceSecond, secondID)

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
	for _, leg := range []string{secondDial, secondTarget.Leg} {
		harness.Eventually(t, harness.EventTimeout, "the link dialed by alice's second key to close", func() (bool, string) {
			return rc.c.RelayClientEvents(t, "hostA", leg).Closed, "the leg is open"
		})
	}
	for _, key := range []string{aliceFirst, aliceSecond} {
		res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: rn.Address(), APIKey: key, DialID: "disable19dial", Timeout: harness.EventTimeout,
		})
		if res.Answer != relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String() {
			t.Errorf("a dial with a disabled user's key answered %q, want %q", res.Answer, relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)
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
