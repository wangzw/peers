//go:build e2e

package e2e

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// The causes a rejected relay API key states, one per refusal.
const (
	rkrCauseRevoked  = "the key was revoked"
	rkrCauseDisabled = "the relay user of this key is disabled"
	rkrCauseUnknown  = "the relay does not know this key"
	// rkrRejected is the leading phrase every key rejection shares.
	rkrRejected = "relay rejected the API key"
	// rkrRelayName is the entry name in each Broker's configuration.
	rkrRelayName = "r"
	// rkrStoppedWindow is how long the test watches that a Broker whose key was
	// revoked sends no request; it exceeds link.reconnect_max under FastTimers.
	rkrStoppedWindow = 5 * time.Second
)

// rkrCase is one key refusal: the Broker that presents the key, the session on
// it, the entry, and the cause the refusal must name.
type rkrCase struct {
	name    string
	entry   string
	cause   string
	host    *harness.Node
	session *harness.Session
	text    string
}

// TestRelayKeyRefusalsDistinguishable checks the acceptance of REQ-relay-100 and
// case (d) of REQ-relay-034: a revoked key, a disabled relay user's key, a
// removed relay user's key and a key the relay never issued each leave the relay
// detail with their own cause, and a pairing through the relay from each Broker
// fails with "relay rejected the API key" stating that cause. A key revoked
// while its registration is live leaves the state registration failed and stops
// every further request.
func TestRelayKeyRefusalsDistinguishable(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(4, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})

	relay.AddUser(t, "alice")
	revokedKey, revokedID := relay.IssueKey(t, "alice")
	relay.Command(t, "key", "revoke", revokedID)
	relay.AddUser(t, "bob")
	disabledKey, _ := relay.IssueKey(t, "bob")
	relay.Command(t, "user", "disable", "bob")
	relay.AddUser(t, "carol")
	removedKey, _ := relay.IssueKey(t, "carol")
	relay.Command(t, "user", "remove", "carol")
	// The target Broker keeps a valid key and registers, so a pairing key made
	// on it shows an address at this relay; its key is revoked later for case
	// (d).
	relay.AddUser(t, "dave")
	targetKey, targetID := relay.IssueKey(t, "dave")
	neverKey := rsUnissuedKey("z")

	hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
	rpfStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rkrRelayName, Address: relay.Address(), APIKey: revokedKey, Register: false},
	)))
	rpfStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rkrRelayName, Address: relay.Address(), APIKey: disabledKey, Register: false},
	)))
	rpfStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rkrRelayName, Address: relay.Address(), APIKey: removedKey, Register: false},
	)))
	rpfStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rkrRelayName, Address: relay.Address(), APIKey: targetKey, Register: true},
	)))
	rsWaitRegistered(t, relay, 1)

	opA := rpfOperator(t, hostA)
	defer opA.End(t)
	opB := rpfOperator(t, hostB)
	defer opB.End(t)
	opC := rpfOperator(t, hostC)
	defer opC.End(t)
	opD := rpfOperator(t, hostD)
	defer opD.End(t)

	cases := []rkrCase{
		{name: "revoked", entry: rkrRelayName, cause: rkrCauseRevoked, host: hostA, session: opA},
		{name: "disabled", entry: rkrRelayName, cause: rkrCauseDisabled, host: hostB, session: opB},
		{name: "removed", entry: rkrRelayName, cause: rkrCauseUnknown, host: hostC, session: opC},
	}
	// A registration-off entry still probes GET /v2/me with its key, so each
	// Broker learns its own refusal. The state is registration failed, per
	// REQ-relay-034, and the detail names the cause.
	for i := range cases {
		rsWaitRelay(t, cases[i].session, cases[i].entry, rsRegistrationFail, rkrRejected)
		rsWaitRelay(t, cases[i].session, cases[i].entry, rsRegistrationFail, cases[i].cause)
		rsWaitStatusRelay(t, cases[i].host, cases[i].entry, rsRegistrationFail, cases[i].cause)
	}

	// A pairing through the relay from each refusing Broker fails with the
	// rejected key and its own cause.
	key := rpfCreateKey(t, opD)
	address := rpfAddressAt(t, key, relay.Address())
	for i := range cases {
		r := cases[i].session.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
		if !r.IsError {
			t.Fatalf("%s: connect_broker succeeded with a key the relay rejects: %s", cases[i].name, r.Text)
		}
		r.MustCode(t, "relay_failed")
		for _, phrase := range []string{rkrRejected, cases[i].cause} {
			if !strings.Contains(r.Text, phrase) {
				t.Fatalf("%s: the tool result %q does not state %q", cases[i].name, r.Text, phrase)
			}
		}
		cases[i].text = r.Text
	}

	// Each cause tells a case from a case with another cause; the two unknown
	// cases share their cause by design.
	for i := range cases {
		for j := range cases {
			if i == j || cases[i].cause == cases[j].cause {
				continue
			}
			if strings.Contains(cases[i].text, cases[j].cause) {
				t.Errorf("%s: the text also reads as %s (%q)", cases[i].name, cases[j].name, cases[j].cause)
			}
		}
	}

	// A key the relay never issued is reported as unknown too. hostC holds one
	// entry, so its key is replaced in place rather than added at the same
	// address.
	hostC.WriteConfig(t, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rkrRelayName, Address: relay.Address(), APIKey: neverKey, Register: false},
	)))
	rsWaitRelay(t, opC, rkrRelayName, rsRegistrationFail, rkrCauseUnknown)
	rsWaitStatusRelay(t, hostC, rkrRelayName, rsRegistrationFail, rkrCauseUnknown)
	r := opC.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	if !r.IsError || !strings.Contains(r.Text, rkrCauseUnknown) {
		t.Fatalf("a key the relay never issued returned %q, want %q", r.Text, rkrCauseUnknown)
	}

	// Case (d) of REQ-relay-034: revoke the target's key while its registration
	// is live. The relay ends the registration with the key-invalid statement;
	// the state is registration failed with the cause, and the Broker sends no
	// further request.
	if res := relay.Command(t, "key", "revoke", targetID); res.ExitCode != 0 {
		t.Fatalf("peers relay key revoke exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	rsWaitRelay(t, opD, rkrRelayName, rsRegistrationFail, rkrCauseRevoked)
	rsWaitStatusRelay(t, hostD, rkrRelayName, rsRegistrationFail, rkrCauseRevoked)
	requests := len(relay.Gateway().RequestLines(t))
	harness.Consistently(t, rkrStoppedWindow, "the Broker whose key was revoked sends no request", func() (bool, string) {
		got := len(relay.Gateway().RequestLines(t))
		return got == requests, "the gateway read " + strconv.Itoa(got) + " request lines, want " + strconv.Itoa(requests)
	})
}
