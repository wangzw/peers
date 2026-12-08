//go:build e2e

package e2e

import (
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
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
	if res := relay.Command(t, "key", "revoke", revokedID); res.ExitCode != 0 {
		t.Fatalf("peers relay key revoke exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	relay.AddUser(t, "bob")
	disabledKey, _ := relay.IssueKey(t, "bob")
	if res := relay.Command(t, "user", "disable", "bob"); res.ExitCode != 0 {
		t.Fatalf("peers relay user disable exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	relay.AddUser(t, "carol")
	removedKey, _ := relay.IssueKey(t, "carol")
	if res := relay.Command(t, "user", "remove", "carol"); res.ExitCode != 0 {
		t.Fatalf("peers relay user remove exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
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
	// Broker learns its own refusal. REQ-relay-034 case (c) keeps the state
	// registration off when the entry is set not to register, and the detail
	// names the cause.
	for i := range cases {
		rsWaitRelay(t, cases[i].session, cases[i].entry, rsRegistrationOff, rkrRejected)
		rsWaitRelay(t, cases[i].session, cases[i].entry, rsRegistrationOff, cases[i].cause)
		rsWaitStatusRelay(t, cases[i].host, cases[i].entry, rsRegistrationOff, cases[i].cause)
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

	// A key the relay never issued is reported as unknown too. hostC is restarted
	// with that key, so its relay detail starts empty and the cause cannot survive
	// from the removed-user case; hostC holds one entry, so the key replaces the
	// removed one in place.
	if code := hostC.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostC's Broker exited %d", code)
	}
	hostC.WriteConfig(t, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rkrRelayName, Address: relay.Address(), APIKey: neverKey, Register: false},
	)))
	rpfStartBroker(t, hostC, string(hostC.ReadConfig(t)))
	opC = rpfOperator(t, hostC)
	defer opC.End(t)
	rsWaitRelay(t, opC, rkrRelayName, rsRegistrationOff, rkrRejected, rkrCauseUnknown)
	rsWaitStatusRelay(t, hostC, rkrRelayName, rsRegistrationOff, rkrCauseUnknown)
	r := opC.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	if !r.IsError {
		t.Fatalf("a pairing from a Broker whose key the relay never issued succeeded: %s", r.Text)
	}
	for _, phrase := range []string{rkrRejected, rkrCauseUnknown} {
		if !strings.Contains(r.Text, phrase) {
			t.Fatalf("a key the relay never issued returned %q, want it to state %q", r.Text, phrase)
		}
	}

	// Case (d) of REQ-relay-034: revoke the target's key while its registration
	// is live. The relay ends the registration with the key-invalid statement;
	// the state is registration failed with the cause, and the Broker sends no
	// further registration, dial or probe request. The count is taken before the
	// revoke and excludes keepalive paths, which ride the existing connection.
	requests, err := rkrCountRequests(relay.Gateway())
	if err != nil {
		t.Fatalf("counting the Broker's requests before the revoke: %v", err)
	}
	if res := relay.Command(t, "key", "revoke", targetID); res.ExitCode != 0 {
		t.Fatalf("peers relay key revoke exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	rsWaitRelay(t, opD, rkrRelayName, rsRegistrationFail, rkrRejected, rkrCauseRevoked)
	rsWaitStatusRelay(t, hostD, rkrRelayName, rsRegistrationFail, rkrCauseRevoked)
	harness.Consistently(t, rkrStoppedWindow, "the Broker whose key was revoked sends no request", func() (bool, string) {
		got, err := rkrCountRequests(relay.Gateway())
		if err != nil {
			return false, err.Error()
		}
		return got == requests, "the gateway read " + strconv.Itoa(got) + " registration, dial and probe requests, want " + strconv.Itoa(requests)
	})
}

// rkrCountRequests counts the registration, dial and probe requests a relay's
// gateway read, excluding every keepalive and other sub-path of them.
func rkrCountRequests(gateway *harness.TestGateway) (int, error) {
	lines, err := gateway.RequestLinesOK()
	if err != nil {
		return 0, err
	}
	n := 0
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[1] {
		case relayproto.PathRegistrations, relayproto.PathDials, relayproto.PathMe:
			n++
		}
	}
	return n, nil
}
