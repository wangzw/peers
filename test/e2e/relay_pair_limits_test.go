//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	rplRelayName = "r"
	// rplQuietWindow covers the dialer's longest reconnect wait plus the
	// project-wide three-second margin, the window in which no automatic retry
	// may reach the relay after a refusal.
	rplQuietWindow = harness.FastReconnectMax + 3*time.Second
)

// TestRelayPairingLimitRefusals checks that a pairing through a relay fails for
// a limit at the relay: the dialer's relay user over its relayed connections,
// the target's relay user over its own, and the relay at its total connection
// limit. The first reports that the relay user exceeded a limit; the other two
// report that the relay cannot join, name neither relay user nor the limit, and
// are not retried automatically.
func TestRelayPairingLimitRefusals(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(4, 2))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
		ConfigYAML: "user_limits:\n  alice:\n    relayed_connections: 1\n  bob:\n    relayed_connections: 1\n",
	})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{
		ConfigYAML: "relay:\n  max_connections: 2\n",
	})

	relay1.AddUser(t, "alice")
	keyA1, _ := relay1.IssueKey(t, "alice")
	relay1.AddUser(t, "bob")
	keyB, _ := relay1.IssueKey(t, "bob")
	relay1.AddUser(t, "carol")
	keyC1, _ := relay1.IssueKey(t, "carol")
	relay2.AddUser(t, "alice")
	keyA2, _ := relay2.IssueKey(t, "alice")
	relay2.AddUser(t, "carol")
	keyC2, _ := relay2.IssueKey(t, "carol")
	rplWaitKeys(t, relay1, 3)
	rplWaitKeys(t, relay2, 2)

	hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
	rplStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyA1, Register: true},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyA2, Register: true},
	)))
	rplStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyB, Register: false},
	)))
	rplStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyC1, Register: false},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyC2, Register: false},
	)))
	rplStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyB, Register: false},
	)))
	rplWaitRegistered(t, relay1, 1)
	rplWaitRegistered(t, relay2, 1)

	opA := rplOperator(t, hostA)
	defer opA.End(t)
	opB := rplOperator(t, hostB)
	defer opB.End(t)
	opC := rplOperator(t, hostC)
	defer opC.End(t)
	opD := rplOperator(t, hostD)
	defer opD.End(t)

	// Pair B with A through relay1 and keep the link relayed, so the dialer's
	// and the target's relay users each hold one relayed connection: bob's user
	// at its limit, alice's user at its own.
	c.BlockPair(t, "hostA", "hostB")
	key := rplCreateKey(t, opA)
	r := opB.Call(t, "connect_broker", map[string]any{"address": rplAddressAt(t, key, relay1.Address()), "key": key.Key})
	r.MustOK(t)
	rplWaitConnected(t, hostA, "hostB.peer")
	rplWaitConnected(t, hostB, "hostA.peer")

	const limitReason = "relay refused: this relay user exceeded a limit"
	const cannotJoinReason = "relay cannot join the connection at this time"

	t.Run("REQ-relay-016 the dialer's relay user is over a limit", func(t *testing.T) {
		key := rplCreateKey(t, opA)
		address := rplAddressAt(t, key, relay1.Address())
		syns := c.SYNCounter(t, "hostD", harness.Outbound, c.Addr("relay1", "net"), 17444)
		text := rplCase(t, "the dialer's relay user", hostD, opD, address, key.Key, limitReason)
		rplNoSecrets(t, "the dialer's relay user", text)
		rplNoRetry(t, "the dialer's relay user", syns)
	})

	t.Run("REQ-relay-016 the target's relay user is over a limit", func(t *testing.T) {
		key := rplCreateKey(t, opA)
		address := rplAddressAt(t, key, relay1.Address())
		syns := c.SYNCounter(t, "hostC", harness.Outbound, c.Addr("relay1", "net"), 17444)
		text := rplCase(t, "the target's relay user", hostC, opC, address, key.Key, cannotJoinReason)
		rplNoSecrets(t, "the target's relay user", text)
		rplNoRetry(t, "the target's relay user", syns)
	})

	t.Run("REQ-relay-016 the relay is at its total connection limit", func(t *testing.T) {
		key := rplCreateKey(t, opA)
		address := rplAddressAt(t, key, relay2.Address())
		syns := c.SYNCounter(t, "hostC", harness.Outbound, c.Addr("relay2", "net"), 17444)
		text := rplCase(t, "the relay's total connection limit", hostC, opC, address, key.Key, cannotJoinReason)
		rplNoSecrets(t, "the relay's total connection limit", text)
		rplNoRetry(t, "the relay's total connection limit", syns)
	})
}

// rplCase runs one refusal through connect_broker and peers broker connect and
// returns the tool result text.
func rplCase(t *testing.T, name string, host *harness.Node, session *harness.Session, address, key, reason string) string {
	t.Helper()

	tool := session.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
	if !tool.IsError {
		t.Fatalf("%s: connect_broker succeeded: %s", name, tool.Text)
	}
	tool.MustCode(t, "relay_failed")
	if !strings.Contains(tool.Text, reason) {
		t.Fatalf("%s: the tool result %q does not state %q", name, tool.Text, reason)
	}

	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "connect", address, "--key", key}, nil)
	if res.ExitCode == 0 {
		t.Fatalf("%s: peers broker connect succeeded: %s", name, res.Stdout)
	}
	combined := res.Stdout + res.Stderr
	if !strings.Contains(combined, "relay_failed") || !strings.Contains(combined, reason) {
		t.Fatalf("%s: peers broker connect printed %q, want relay_failed and %q", name, combined, reason)
	}
	return tool.Text + "\n" + combined
}

// rplNoSecrets checks that a refusal names neither relay user nor the limit it
// reached.
func rplNoSecrets(t *testing.T, name, text string) {
	t.Helper()
	for _, forbidden := range []string{"alice", "bob", "carol", "relayed_connections", "max_connections", "user_limits"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("%s: the refusal %q names %q", name, text, forbidden)
		}
	}
}

// rplNoRetry checks that no new connection reaches the relay during the quiet
// window after the refusals.
func rplNoRetry(t *testing.T, name string, syns func() int64) {
	t.Helper()
	before := syns()
	harness.Consistently(t, rplQuietWindow, "no automatic retry of the refused pairing", func() (bool, string) {
		now := syns()
		return now == before, fmt.Sprintf("%d new TCP connections reached the relay", now-before)
	})
}

func rplCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func rplAddressAt(t *testing.T, key mcpserver.CreatePairingKeyOut, relayAddr string) string {
	t.Helper()
	want := "relay://" + relayAddr + "/"
	for _, address := range key.Addresses {
		if strings.Contains(address, want) {
			return address
		}
	}
	t.Fatalf("the pairing key shows no address at %s: %v", relayAddr, key.Addresses)
	return ""
}

func rplStartBroker(t *testing.T, host *harness.Node, config string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func rplOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func rplWaitKeys(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay adopts its issued keys", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Keys >= want, fmt.Sprintf("%d keys", status.Keys)
	})
}

func rplWaitRegistered(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the relay", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= want, fmt.Sprintf("%d registrations", status.Registrations)
	})
}

func rplWaitConnected(t *testing.T, host *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+alias+" is connected", func() (bool, string) {
		resp, detail := host.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() == alias && broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return true, ""
			}
		}
		return false, "the peer is not connected"
	})
}
