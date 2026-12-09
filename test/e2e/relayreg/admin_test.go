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
// administrator can create a user and issue a key through peers-relay, and that
// a Broker configured with the key registers.
func TestREQRelay017_AdministratorCreatesUserAndKey(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")

	rn.AddUser(t, "alice")
	key, _ := rn.IssueKey(t, "alice")
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true))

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
		t.Fatalf("peers-relay key issue bob: exit code %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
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
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
}

// TestREQRelay040_KeyWrittenToFile checks that a key written to a file appears
// only there, with mode 0600, and that an existing path issues no key.
func TestREQRelay040_KeyWrittenToFile(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")
	rn.AddUser(t, "alice")
	home := rc.c.Node(rn.Node()).AccountHome()
	keyFile := home + "/alice.key"

	res := rn.Command(t, "key", "issue", "alice", "--key-file", keyFile)
	if res.ExitCode != 0 {
		t.Fatalf("peers-relay key issue --key-file: exit code %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if strings.Contains(res.Stdout, "prk_") || strings.Contains(res.Stderr, "prk_") {
		t.Fatalf("the command's output holds the key value:\n%s%s", res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "Wrote relay API key ") {
		t.Errorf("the output does not say where the key was written:\n%s", res.Stdout)
	}
	data := rc.c.Node(rn.Node()).ReadFile(t, keyFile)
	key := strings.TrimSpace(string(data))
	if !strings.HasPrefix(key, "prk_") {
		t.Fatalf("the key file holds %q, want one relay API key", data)
	}
	mode, uid := fileModeAndOwner(t, rc.c.Node(rn.Node()), keyFile)
	if mode != "600" {
		t.Errorf("the key file mode is %s, want 600", mode)
	}
	if want := accountUID(t, rc.c.Node(rn.Node())); uid != want {
		t.Errorf("the key file owner is uid %s, want %s", uid, want)
	}
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")

	before := string(rc.c.Node(rn.Node()).ReadFile(t, keyFile))
	again := rn.Command(t, "key", "issue", "alice", "--key-file", keyFile)
	if again.ExitCode == 0 {
		t.Fatalf("peers-relay key issue --key-file over an existing file succeeded")
	}
	if !strings.Contains(again.Stderr, "the file exists; no key was issued") {
		t.Errorf("the failure does not name the existing file: %s", again.Stderr)
	}
	if after := string(rc.c.Node(rn.Node()).ReadFile(t, keyFile)); after != before {
		t.Errorf("the existing key file changed:\nbefore %q\nafter  %q", before, after)
	}
}

// TestREQRelay105_UserAddIssuesKey checks that user add --issue-key creates the
// user and one key, waits for adoption, and writes the key to a file when asked.
func TestREQRelay105_UserAddIssuesKey(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")
	res := rn.Command(t, "user", "add", "alice", "--issue-key", "--key-note", "laptop")
	if res.ExitCode != 0 {
		t.Fatalf("peers-relay user add --issue-key: exit code %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "Created relay user alice") || !strings.Contains(res.Stdout, "has adopted the key") {
		t.Errorf("the output lacks the created user or the adoption line:\n%s", res.Stdout)
	}
	key, id := parseIssueKeyOutput(t, rn.Node(), "alice", res.Stdout)
	probeKeyAcceptedAtOnce(t, rc, rn, key)
	if line := rowWithField(rn.Command(t, "key", "list", "alice").Stdout, id); !strings.Contains(line, "laptop") {
		t.Errorf("the key's row does not show its note: %q", line)
	}
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")

	home := rc.c.Node(rn.Node()).AccountHome()
	keyFile := home + "/bob.key"
	fileRes := rn.Command(t, "user", "add", "bob", "--issue-key", "--key-file", keyFile)
	if fileRes.ExitCode != 0 {
		t.Fatalf("peers-relay user add --issue-key --key-file: exit code %d: %s%s", fileRes.ExitCode, fileRes.Stdout, fileRes.Stderr)
	}
	if strings.Contains(fileRes.Stdout, "prk_") {
		t.Errorf("the output holds the key value:\n%s", fileRes.Stdout)
	}
	bobKey := strings.TrimSpace(string(rc.c.Node(rn.Node()).ReadFile(t, keyFile)))
	if !strings.HasPrefix(bobKey, "prk_") {
		t.Fatalf("the key file holds %q, want one relay API key", bobKey)
	}
	setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", bobKey, true))
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")
}

// fileModeOwnerGroup returns the octal mode, uid and gid of path as stat prints
// them.
func fileModeOwnerGroup(t *testing.T, node *harness.Node, path string) (mode, uid, gid string) {
	t.Helper()
	res := node.Exec(t, []string{"stat", "-c", "%a %u %g", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("stat %s: exit code %d: %s", path, res.ExitCode, res.Stderr)
	}
	fields := strings.Fields(res.Stdout)
	if len(fields) != 3 {
		t.Fatalf("stat %s printed %q, want mode, uid and gid", path, res.Stdout)
	}
	return fields[0], fields[1], fields[2]
}

// fileModeAndOwner returns the octal mode and uid of path as stat prints them.
func fileModeAndOwner(t *testing.T, node *harness.Node, path string) (mode, uid string) {
	t.Helper()
	mode, uid, _ = fileModeOwnerGroup(t, node, path)
	return mode, uid
}

// accountUID returns the node account's uid.
func accountUID(t *testing.T, node *harness.Node) string {
	t.Helper()
	res := node.Exec(t, []string{"id", "-u"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("id -u: exit code %d: %s", res.ExitCode, res.Stderr)
	}
	return strings.TrimSpace(res.Stdout)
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

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", firstKey, true))
	setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", secondKey, true))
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
		t.Fatalf("peers-relay key list alice: exit code %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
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
	key := rc.key(t, "relay1", "alice")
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
	if record.PeerUser != "alice" {
		t.Errorf("relayed record peer user = %q, want %q", record.PeerUser, "alice")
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
	// The log holds neither the API key that opened the connection nor a relay
	// token.
	for _, secret := range []string{key, "prk_", "prt_"} {
		if strings.Contains(log, secret) {
			t.Errorf("the relay log holds the secret %q", secret)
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
