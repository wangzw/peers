//go:build e2e

package relayreg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// relayStatusRewriteBound is how long a test waits for the relay's status
// record to show a users-file change. design-relay "Status Record File" says
// the relay rewrites a changed record at most once a second and at least every
// 10 seconds, so the removed user and key are counted within 10 seconds;
// EventTimeout is margin.
const relayStatusRewriteBound = 10*time.Second + harness.EventTimeout

// TestREQRelay038_AdministeringRunningRelay checks each peers relay command
// against a running relay: listing, disabling, enabling, revoking and removing,
// with the effect each has on authentication and registration.
func TestREQRelay038_AdministeringRunningRelay(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")

	rn.AddUser(t, "alice")
	key, id := rn.IssueKey(t, "alice")
	setRelayEntry(t, hostA, rn.Entry("home", key, true, false))
	waitRelayState(t, hostA, "home", "registered", "")

	users := rn.Command(t, "user", "list")
	if users.ExitCode != 0 {
		t.Fatalf("peers relay user list: exit code %d: %s%s", users.ExitCode, users.Stdout, users.Stderr)
	}
	if !strings.Contains(users.Stdout, "alice") || !strings.Contains(users.Stdout, "enabled") {
		t.Errorf("the user listing does not show alice enabled:\n%s", users.Stdout)
	}
	keys := rn.Command(t, "key", "list", "alice")
	if !strings.Contains(keys.Stdout, id) {
		t.Errorf("the key listing does not show %s:\n%s", id, keys.Stdout)
	}

	mustCommand(t, rn.Command(t, "user", "disable", "alice"), "user disable alice")
	waitRelayState(t, hostA, "home", "registration failed", "relay rejected the API key")
	if out := rn.Command(t, "user", "list").Stdout; !strings.Contains(rowWithField(out, "alice"), "disabled") {
		t.Errorf("the user listing does not show alice disabled:\n%s", out)
	}
	probeRefused(t, rc, rn, key)

	mustCommand(t, rn.Command(t, "user", "enable", "alice"), "user enable alice")
	if out := rn.Command(t, "user", "list").Stdout; !strings.Contains(rowWithField(out, "alice"), "enabled") {
		t.Errorf("the user listing does not show alice enabled again:\n%s", out)
	}
	probeAuthenticates(t, rc, rn, key)

	mustCommand(t, rn.Command(t, "key", "revoke", id), "key revoke")
	if out := rn.Command(t, "key", "list", "alice").Stdout; strings.Contains(out, id) {
		t.Errorf("the key listing still shows the revoked key %s:\n%s", id, out)
	}
	probeRefused(t, rc, rn, key)

	newKey, _ := rn.IssueKey(t, "alice")
	setRelayEntry(t, hostA, rn.Entry("home", newKey, true, false))
	waitRelayState(t, hostA, "home", "registered", "")

	mustCommand(t, rn.Command(t, "user", "remove", "alice"), "user remove alice")
	waitRelayState(t, hostA, "home", "registration failed", "relay rejected the API key")
	if out := rn.Command(t, "user", "list").Stdout; strings.Contains(out, "alice") {
		t.Errorf("the user listing still shows the removed user:\n%s", out)
	}
	probeRefused(t, rc, rn, newKey)
	harness.Eventually(t, relayStatusRewriteBound, "the status record to count no users or keys", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Users == 0 && status.Keys == 0, fmt.Sprintf("users = %d, keys = %d", status.Users, status.Keys)
	})
}

// TestREQRelay039_UsersFileEditDisablesWithoutRestart checks that disabling a
// user by editing the users and keys file closes its registrations and relayed
// connections, that a key issued through peers relay registers a Broker, and
// that the relay's pid does not change.
func TestREQRelay039_UsersFileEditDisablesWithoutRestart(t *testing.T) {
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

	dialer := rc.peer(t, "hostA", "admin39dialer")
	target := rc.peer(t, "hostB", "admin39target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	peerAlias := relayedPeerAlias(t, dialer.node)

	before, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	editUsersFile(t, rc, "relay1", func(data []byte) []byte {
		return setUserDisabled(t, data, "alice", true)
	})

	for _, node := range []string{"hostA", "hostB"} {
		waitRelayState(t, rc.broker(t, node), "home", "registration failed", "relay rejected the API key")
	}
	waitLinkNotConnected(t, dialer.node, peerAlias)
	waitCloseReason(t, rn, "registration", "key_invalid")
	waitCloseReason(t, rn, "relayed", "key_invalid")
	probeRefused(t, rc, rn, key)

	after, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after the edit")
	}
	if after.PID != before.PID {
		t.Errorf("the relay pid changed from %d to %d", before.PID, after.PID)
	}

	rn.AddUser(t, "bob")
	bobKey, _, issueOut := issueKeyNoWait(t, rn, "bob")
	if !strings.Contains(issueOut, "has adopted the key; it is in effect now.") {
		t.Errorf("peers relay key issue did not report the adoption:\n%s", issueOut)
	}
	probeKeyAcceptedAtOnce(t, rc, rn, bobKey)
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", bobKey, true, false))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")

	final, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after issuing the key")
	}
	if final.PID != before.PID {
		t.Errorf("the relay pid changed from %d to %d after issuing a key", before.PID, final.PID)
	}
}

// probeKeyAcceptedAtOnce checks that a key-only probe is accepted as soon as
// peers relay key issue has returned, retrying only answers that prove neither
// acceptance nor rejection.
func probeKeyAcceptedAtOnce(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key string) {
	t.Helper()
	accepted := relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST.String()
	rejected := relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String()
	harness.Eventually(t, harness.EventTimeout, "the key the command reported in effect to be accepted", func() (bool, string) {
		res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr:        rn.Address(),
			Fingerprint: rn.Fingerprint(),
			KeyOnly:     true,
			APIKey:      key,
			Timeout:     harness.EventTimeout,
		})
		if res.HandshakeErr != "" {
			return false, res.HandshakeErr
		}
		switch res.Answer {
		case accepted:
			return true, ""
		case rejected:
			t.Fatalf("the relay rejected a key the command reported in effect: %s", res.Answer)
			return false, res.Answer
		default:
			return false, "the relay did not authenticate or reject the key: " + res.Answer
		}
	})
}

// probeRefused checks that a dial with key is refused as a rejected key.
func probeRefused(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key string) {
	t.Helper()
	want := relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String()
	harness.Eventually(t, harness.EventTimeout, "a dial with the rejected key to be refused", func() (bool, string) {
		res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: rn.Address(), APIKey: key, DialID: "adminprobe", Timeout: harness.EventTimeout,
		})
		return res.Answer == want, res.Answer
	})
}

// probeAuthenticates checks that a registration with key is accepted: the relay
// answers registered.
func probeAuthenticates(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key string) {
	t.Helper()
	rc.c.RelayClientIdentity(t, "hostA", "adminenabled")
	harness.Eventually(t, harness.EventTimeout, "the enabled key to authenticate", func() (bool, string) {
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Identity: "adminenabled", Addr: rn.Address(), Fingerprint: rn.Fingerprint(), Kind: "register", APIKey: key,
		})
		if leg.Answer.Kind == "registered" {
			rc.c.RelayClientClose(t, "hostA", leg.Leg)
			return true, ""
		}
		return false, leg.Answer.Kind + " " + leg.Answer.Reason
	})
}

// mustCommand fails the test when res is nonzero.
func mustCommand(t testing.TB, res harness.ExecResult, what string) {
	t.Helper()
	if res.ExitCode != 0 {
		t.Fatalf("peers relay %s: exit code %d: %s%s", what, res.ExitCode, res.Stdout, res.Stderr)
	}
}
