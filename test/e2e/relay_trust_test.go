//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestRelayCertificateVerifiedAtGateway checks REQ-relay-006: a Broker verifies
// the certificate of a relay's gateway against the authorities its host trusts
// and the host of the entry's address, sends no relay API key to a gateway that
// fails that check, keeps the relay registering with the cause in its detail,
// and registers with a certificate a trusted authority issued for the entry's
// host.
func TestRelayCertificateVerifiedAtGateway(t *testing.T) {
	t.Parallel()

	// TopoRelay provides two relay nodes; the third relay runs on hostC, which
	// runs no Broker in this scenario.
	c := harness.Up(t, harness.TopoRelay(3, 2))
	clusterCA := c.CA(t)

	secondCA, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating the second certificate authority: %v", err)
	}
	untrustedLeaf, err := secondCA.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
	if err != nil {
		t.Fatalf("issuing the untrusted relay certificate: %v", err)
	}
	otherHostLeaf, err := clusterCA.Issue(node.LeafOptions{Hosts: []string{"elsewhere.invalid"}})
	if err != nil {
		t.Fatalf("issuing the other-host relay certificate: %v", err)
	}

	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Leaf: &untrustedLeaf})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{Leaf: &otherHostLeaf})
	relay3 := c.StartRelayNode(t, "hostC", harness.RelayNodeSpec{})

	c.TrustCA(t, "hostA", clusterCA.CertPEM())

	keys := make(map[string]string, 3)
	for name, relay := range map[string]*harness.RelayNode{"r1": relay1, "r2": relay2, "r3": relay3} {
		relay.AddUser(t, "alice")
		keys[name] = trlIssueKey(t, relay, "alice")
	}
	rsWaitKeys(t, relay1, 1)

	hostA := c.Node("hostA")
	rpfStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: keys["r1"], Register: true},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keys["r2"], Register: true},
		harness.RelayEntry{Name: "r3", Address: relay3.Address(), APIKey: keys["r3"], Register: true},
	)))

	op := rpfOperator(t, hostA)
	defer op.End(t)

	trlWaitRelay(t, op, "r1", rsRegistering,
		"relay certificate could not be verified", "untrusted authority")
	trlWaitRelay(t, op, "r2", rsRegistering,
		"relay certificate could not be verified", "the certificate does not name this host")

	// A TLS client that fails verification sends no HTTP request, so neither
	// gateway may have read a request line.
	for name, relay := range map[string]*harness.RelayNode{"r1": relay1, "r2": relay2} {
		if lines := relay.Gateway().RequestLines(t); len(lines) != 0 {
			t.Fatalf("the %s gateway received %v, want no request line", name, lines)
		}
	}

	rsWaitState(t, op, "r3", rsRegistered)
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at relay3", func() (bool, string) {
		status, ok := relay3.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= 1, fmt.Sprintf("%d registrations", status.Registrations)
	})
	if lines := relay3.Gateway().RequestLines(t); len(lines) == 0 {
		t.Fatal("the relay3 gateway received no request line, want the Broker's requests")
	}
}

// TestRelaySelfSignedTrustControl checks REQ-relay-078: with the self-signed
// trust control off, a Broker sends no key to a self-signed relay and states the
// remedy; with it on the Broker registers, registers again after the relay
// generates a new certificate, and still refuses a self-signed certificate that
// names another host.
func TestRelaySelfSignedTrustControl(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(3, 1))
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Mode: harness.RelayModeSelfSigned})
	relay1.AddUser(t, "alice")
	key, keyID := relay1.IssueKey(t, "alice")
	rpfWaitKeys(t, relay1, 1)

	hostA := c.Node("hostA")
	rpfStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: true},
	)))

	op := rsOperator(t, hostA)
	defer op.End(t)

	trlWaitRelay(t, op, "r", rsRegistering,
		"relay certificate could not be verified",
		"the relay presents a self-signed certificate",
		"peers config relay change r --trust-self-signed",
		"relays.r.trust_self_signed")
	if status, ok := relay1.Status(t); !ok {
		t.Fatal("the relay has no status record")
	} else if status.Registrations != 0 {
		t.Fatalf("the relay counts %d registrations, want 0 before the trust control is on", status.Registrations)
	}
	trlAssertNoKey(t, relay1, keyID)

	hostA.WriteConfig(t, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: true, TrustSelfSigned: true},
	)))
	rsWaitRegistered(t, relay1, 1)

	before, ok := relay1.Status(t)
	if !ok {
		t.Fatal("the relay has no status record before the restart")
	}
	if code := relay1.Stop(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping the relay exited %d", code)
	}
	host := c.Node("relay1")
	// The relay's certificate files must exist, so deleting them really makes
	// the relay generate a new certificate rather than leave an old one served.
	for _, name := range []string{"cert.pem", "key.pem"} {
		path := filepath.Join(relay1.Paths().DataDir, "tls", name)
		if res := host.Exec(t, []string{"test", "-f", path}, nil); res.ExitCode != 0 {
			t.Fatalf("%s does not exist before the restart", path)
		}
	}
	host.Exec(t, []string{"rm", "-f",
		filepath.Join(relay1.Paths().DataDir, "tls", "cert.pem"),
		filepath.Join(relay1.Paths().DataDir, "tls", "key.pem"),
	}, nil)
	start := relay1.Start(t)
	if !start.Running {
		t.Fatalf("the relay did not start again: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	harness.Eventually(t, harness.EventTimeout, "the Broker registers again with the relay's new certificate", func() (bool, string) {
		status, ok := relay1.Status(t)
		if !ok {
			return false, "no status record"
		}
		if status.PID == before.PID {
			return false, fmt.Sprintf("the status record still names pid %d", status.PID)
		}
		return status.Registrations >= 1, fmt.Sprintf("%d registrations", status.Registrations)
	})

	otherHostLeaf, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: []string{"other.invalid"}})
	if err != nil {
		t.Fatalf("issuing the other-host self-signed certificate: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39996"),
		CertPEM: otherHostLeaf.CertPEM,
		KeyPEM:  otherHostLeaf.KeyPEM,
	})

	hostB := c.Node("hostB")
	rpfStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "s", Address: faulty.Addr(), APIKey: relayKeyOf("s"), Register: true, TrustSelfSigned: true},
	)))
	opB := rpfOperator(t, hostB)
	defer opB.End(t)
	trlWaitRelay(t, opB, "s", rsRegistering,
		"relay certificate could not be verified",
		"the relay's self-signed certificate does not name this host")

	// A pairing through the self-signed relay from a Broker whose trust control
	// is off fails certificate verification and names the self-signed remedy,
	// through both connect_broker and peers broker connect (REQ-relay-016).
	hostC := c.Node("hostC")
	rpfStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: false},
	)))
	opC := rpfOperator(t, hostC)
	defer opC.End(t)
	pairing := rpfCreateKey(t, op)
	pairAddress := rpfAddressAt(t, pairing, relay1.Address())
	remedy := []string{
		"relay certificate could not be verified",
		"peers config relay change r --trust-self-signed",
		"relays.r.trust_self_signed",
	}
	tool := opC.Call(t, "connect_broker", map[string]any{"address": pairAddress, "key": pairing.Key})
	if !tool.IsError {
		t.Fatalf("a pairing through a self-signed relay with the trust control off succeeded: %s", tool.Text)
	}
	tool.MustCode(t, "relay_failed")
	for _, phrase := range remedy {
		if !strings.Contains(tool.Text, phrase) {
			t.Fatalf("the pairing result %q does not state %q", tool.Text, phrase)
		}
	}
	res := hostC.Exec(t, []string{"/usr/local/bin/peers", "broker", "connect", pairAddress, "--key", pairing.Key}, nil)
	if res.ExitCode == 0 {
		t.Fatalf("peers broker connect through a self-signed relay with the trust control off succeeded: %s", res.Stdout)
	}
	combined := res.Stdout + res.Stderr
	for _, phrase := range remedy {
		if !strings.Contains(combined, phrase) {
			t.Fatalf("peers broker connect printed %q, want it to state %q", combined, phrase)
		}
	}
}

// trlIssueKey issues a relay API key and waits until the relay's status record
// counts it. It does not carry RelayNode.IssueKey's probe, which would verify
// the gateway certificate these cases deliberately make unverifiable.
func trlIssueKey(t *testing.T, relay *harness.RelayNode, user string) string {
	t.Helper()
	before := 0
	if status, ok := relay.Status(t); ok {
		before = status.Keys
	}
	res := relay.Command(t, "key", "issue", user)
	if res.ExitCode != 0 {
		t.Fatalf("peers relay key issue %s exited %d: %s%s", user, res.ExitCode, res.Stdout, res.Stderr)
	}
	var key string
	for _, line := range strings.Split(res.Stdout, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, relayproto.APIKeyPrefix) {
			key = line
		}
	}
	if key == "" {
		t.Fatalf("peers relay key issue %s printed no key: %q", user, res.Stdout)
	}
	harness.Eventually(t, harness.EventTimeout, "the relay adopts the issued key", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Keys > before, fmt.Sprintf("%d keys", status.Keys)
	})
	return key
}

// trlWaitRelay waits until list_brokers shows the named relay in state with a
// detail stating every phrase.
func trlWaitRelay(t *testing.T, session *harness.Session, name, state string, phrases ...string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "list_brokers shows relay "+name+" as "+state, func() (bool, string) {
		got, detail, ok := trlRelay(t, session, name) // eventually-call-allow: the relay detail is read from a live Broker inside this wait
		if !ok {
			return false, "the relay is not listed"
		}
		if got != state {
			return false, fmt.Sprintf("state is %q (%s), want %q", got, detail, state)
		}
		for _, phrase := range phrases {
			if !strings.Contains(detail, phrase) {
				return false, fmt.Sprintf("detail is %q, want it to state %q", detail, phrase)
			}
		}
		return true, ""
	})
}

// trlRelay returns one relay's state and detail from list_brokers.
func trlRelay(t *testing.T, session *harness.Session, name string) (state, detail string, ok bool) {
	t.Helper()
	r := session.Call(t, "list_brokers", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_brokers: %v", err)
	}
	for _, relay := range out.Relays {
		if relay.Name == name {
			return relay.State, relay.Detail, true
		}
	}
	return "", "", false
}

// trlAssertNoKey checks that no connection the relay logged presented the key
// with keyID.
func trlAssertNoKey(t *testing.T, relay *harness.RelayNode, keyID string) {
	t.Helper()
	records, _ := relay.ConnLog(t)
	for _, record := range records {
		if record.KeyID == keyID {
			t.Fatalf("the relay log carries key id %s, so a request presented the key", keyID)
		}
	}
}
