//go:build e2e

package e2e

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	rweRelayName   = "r"
	rweWrongPhrase = "is not the Broker the address names"
	rweAlias       = "hostA.peer"
)

// TestRelayWrongEndpoint checks a relay that joins a dial to another Broker:
// the first pairing fails with the wrong-endpoint reason and stores nothing,
// and a dialer re-establishing a known link keeps retrying until the relay
// joins its attempt to the named peer again.
func TestRelayWrongEndpoint(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(3, 1))
	ca := c.CA(t)
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39994"),
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	for _, name := range []string{"hostA", "hostB", "hostC"} {
		c.TrustCA(t, name, ca.CertPEM())
	}

	hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	// A does not listen, so B's only candidate for it is the relay address and
	// every re-establishment attempt reaches the relay.
	rweStartBroker(t, hostA, "a", faulty.Addr(), true, "broker:\n  listen: \"\"\n")
	rweStartBroker(t, hostB, "b", faulty.Addr(), false, "link:\n  reconnect_max: 3s\n")
	rweStartBroker(t, hostC, "c", faulty.Addr(), true)

	// C is registered at the relay, so a dial can be joined to it in place of A.
	idA := rsRendezvousID(t, faulty.Addr(), rsIdentityFingerprint(t, hostA))
	idC := rsRendezvousID(t, faulty.Addr(), rsIdentityFingerprint(t, hostC))
	rweWaitRegistered(t, faulty, idA)
	rweWaitRegistered(t, faulty, idC)

	opA := rweOperator(t, hostA)
	defer opA.End(t)
	opB := rweOperator(t, hostB)
	defer opB.End(t)

	// No direct path, so every link here is relayed.
	c.BlockPair(t, "hostA", "hostB")

	// The pairing scenario: B's dial of A's id is joined to C.
	key := rweCreateKey(t, opA)
	address := rweRelayAddress(t, key)
	faulty.JoinTo(t, idA, idC)

	since := time.Now()
	cFingerprint := rsIdentityFingerprint(t, hostC)
	bFingerprint := rsIdentityFingerprint(t, hostB)
	rweWrongThroughtoolAndCommand(t, "pairing", hostB, opB, address, key.Key)

	if rweLists(t, hostB, cFingerprint) {
		t.Fatalf("B stores C after a pairing that reached the wrong endpoint")
	}
	if rweLists(t, hostC, bFingerprint) {
		t.Fatalf("C stores B after a pairing that reached the wrong endpoint")
	}
	rweAssertNoAuditPeer(t, hostC, bFingerprint, since)

	// Establish a real relayed link between B and A, B the dialer.
	faulty.JoinTo(t, idA, "")
	key = rweCreateKey(t, opA)
	pairAddress := rweRelayAddress(t, key)
	r := opB.Call(t, "connect_broker", map[string]any{"address": pairAddress, "key": key.Key})
	r.MustOK(t)
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, rweAlias)

	// The re-establishment scenario: every attempt of B is joined to C.
	faulty.JoinTo(t, idA, idC)
	relayed := rweOneConn(t, c, "hostB", faulty.Addr())
	since = time.Now()
	c.ResetConn(t, "hostB", relayed)

	rweWaitDialAttempts(t, faulty, idA, since, 8)
	rweWaitNotConnected(t, hostB, rweAlias)
	rweWaitDetail(t, opB, rweAlias, rweWrongPhrase)
	rweWaitBrokerListDetail(t, hostB, rweAlias, rweWrongPhrase)
	rweWaitBrokerListNotConnected(t, hostB, rweAlias)
	if rweLists(t, hostC, bFingerprint) {
		t.Fatalf("C stores B while B's attempts are joined to it")
	}
	rweAssertNoAuditPeer(t, hostC, bFingerprint, since)

	// Joining the next attempt to A again restores the link with no user action.
	faulty.JoinTo(t, idA, "")
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, rweAlias)
}

// rweWrongThroughtoolAndCommand runs the pairing and requires the wrong-endpoint
// reason through connect_broker and through peers broker connect.
func rweWrongThroughtoolAndCommand(t *testing.T, name string, host *harness.Node, session *harness.Session, address, key string) {
	t.Helper()
	tool := session.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
	if !tool.IsError {
		t.Fatalf("%s: connect_broker succeeded: %s", name, tool.Text)
	}
	tool.MustCode(t, "relay_failed")
	if !strings.Contains(tool.Text, rweWrongPhrase) {
		t.Fatalf("%s: the tool result %q does not state %q", name, tool.Text, rweWrongPhrase)
	}

	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "connect", address, "--key", key}, nil)
	if res.ExitCode == 0 {
		t.Fatalf("%s: peers broker connect succeeded: %s", name, res.Stdout)
	}
	combined := res.Stdout + res.Stderr
	if !strings.Contains(combined, "relay_failed") || !strings.Contains(combined, rweWrongPhrase) {
		t.Fatalf("%s: peers broker connect printed %q, want relay_failed and %q", name, combined, rweWrongPhrase)
	}
}

func rweStartBroker(t *testing.T, host *harness.Node, name, relayAddr string, register bool, extra ...string) {
	t.Helper()
	parts := append([]string{harness.FastTimers}, extra...)
	parts = append(parts, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rweRelayName, Address: relayAddr, APIKey: "rwe-" + name, Register: register},
	))
	config := harness.ConfigYAML(parts...)
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func rweOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func rweCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func rweRelayAddress(t *testing.T, key mcpserver.CreatePairingKeyOut) string {
	t.Helper()
	for _, address := range key.Addresses {
		if strings.Contains(address, "relay://") {
			return address
		}
	}
	t.Fatalf("the pairing key shows no relay address: %v", key.Addresses)
	return ""
}

func rweWaitRegistered(t *testing.T, faulty *harness.FaultyRelay, id string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the faulty relay", func() (bool, string) {
		return faulty.Registered(t, id), "no registration"
	})
}

func rweOneConn(t *testing.T, c *harness.Cluster, node, remote string) harness.TCPConn {
	t.Helper()
	var conn harness.TCPConn
	harness.Eventually(t, harness.EventTimeout, "exactly one relayed connection from "+node, func() (bool, string) {
		conns := c.Conns(t, node, remote)
		if len(conns) != 1 {
			return false, fmt.Sprintf("%d established connections", len(conns))
		}
		conn = conns[0]
		return true, ""
	})
	return conn
}

// rweWaitTolerance covers the time one attempt adds to the backoff wait: the
// TCP, TLS and wrong-endpoint rejection round trip through the faulty relay.
// The project-wide margin is three seconds.
const rweWaitTolerance = 3 * time.Second

// rweReconnectMax is link.reconnect_max in this test's configuration. It is
// longer than FastReconnectMax so the first wait stays well below the cap even
// when one attempt's round trip is slow.
const rweReconnectMax = 3 * time.Second

// rweWaitDialAttempts waits until the faulty relay has accepted want dials
// naming id after since, then checks REQ-relay-037: the first waits strictly
// grow and no wait exceeds link.reconnect_max by more than the tolerance.
// Attempts before since belong to the pairing and do not share the reset
// link's backoff sequence.
func rweWaitDialAttempts(t *testing.T, faulty *harness.FaultyRelay, id string, since time.Time, want int) {
	t.Helper()
	var attempts []time.Time
	harness.Eventually(t, harness.EventTimeout, "the dialer keeps reaching the relay", func() (bool, string) {
		attempts = attempts[:0]
		for _, leg := range faulty.Legs(t) {
			if leg.Kind == "dial" && leg.RendezvousID == id && leg.At.After(since) {
				attempts = append(attempts, leg.At)
			}
		}
		return len(attempts) >= want, fmt.Sprintf("%d dial attempts since the reset", len(attempts))
	})
	rweAssertBackoff(t, attempts)
}

// rweAssertBackoff checks the gaps between attempts in arrival order: the
// backoff starts at link.reconnect_min, so the first gap is below the cap; it
// grows to link.reconnect_max, so the last gap reaches the cap; and no gap
// exceeds the cap plus the tolerance. A constant cap fails the first check and
// a missing cap fails the third.
func rweAssertBackoff(t *testing.T, attempts []time.Time) {
	t.Helper()
	gaps := make([]time.Duration, 0, len(attempts)-1)
	for i := 1; i < len(attempts); i++ {
		gaps = append(gaps, attempts[i].Sub(attempts[i-1]))
	}
	if len(gaps) < 3 {
		t.Fatalf("only %d waits between attempts, want at least 3", len(gaps))
	}
	if gaps[0] >= rweReconnectMax {
		t.Fatalf("the first wait is %s, already at link.reconnect_max %s; the backoff does not grow", gaps[0], rweReconnectMax)
	}
	if last := gaps[len(gaps)-1]; last < rweReconnectMax {
		t.Fatalf("the waits stop at %s, below link.reconnect_max %s", last, rweReconnectMax)
	}
	for i, gap := range gaps {
		if gap > rweReconnectMax+rweWaitTolerance {
			t.Fatalf("wait %d is %s, above link.reconnect_max %s plus %s", i+1, gap, rweReconnectMax, rweWaitTolerance)
		}
	}
}

func rweWaitConnected(t *testing.T, host *harness.Node, alias string) {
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

func rweWaitNotConnected(t *testing.T, host *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+alias+" is not connected", func() (bool, string) {
		resp, detail := host.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() == alias && broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "the peer is still connected"
			}
		}
		return true, ""
	})
}

// rweWaitDetail waits until the session's list_brokers result states want in
// alias's status_detail and reports alias as not connected.
func rweWaitDetail(t *testing.T, session *harness.Session, alias, want string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "list_brokers states the wrong endpoint for "+alias, func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias != alias {
				continue
			}
			if broker.Status == "connected" {
				return false, "the peer is still connected"
			}
			return strings.Contains(broker.StatusDetail, want), "status_detail is " + broker.StatusDetail
		}
		return false, "the peer is not listed"
	})
}

// rweWaitBrokerListNotConnected waits until peers broker list shows alias with
// a STATUS other than connected.
func rweWaitBrokerListNotConnected(t *testing.T, host *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peers broker list shows "+alias+" as not connected", func() (bool, string) {
		res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
		}
		header, rows, ok := sdSplitTable(res.Stdout)
		if !ok {
			return false, "the output is not a table"
		}
		statusAt := sdColumnIndex(header, "STATUS")
		if statusAt < 0 {
			return false, fmt.Sprintf("the table has no STATUS column: %v", header)
		}
		row := sdRowByAlias(header, rows, alias)
		if row == nil {
			return false, "no row for " + alias
		}
		return row[statusAt] != "connected", "STATUS is " + row[statusAt]
	})
}

func rweWaitBrokerListDetail(t *testing.T, host *harness.Node, alias, want string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peers broker list states the wrong endpoint for "+alias, func() (bool, string) {
		res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
		}
		header, rows, ok := sdSplitTable(res.Stdout)
		if !ok {
			return false, "the output is not a table"
		}
		detailAt := sdColumnIndex(header, "DETAIL")
		if detailAt < 0 {
			return false, fmt.Sprintf("the table has no DETAIL column: %v", header)
		}
		row := sdRowByAlias(header, rows, alias)
		if row == nil {
			return false, "no row for " + alias
		}
		return strings.Contains(row[detailAt], want), "DETAIL is " + row[detailAt]
	})
}

// rweLists reports whether the Broker's peer list holds fingerprint.
func rweLists(t *testing.T, host *harness.Node, fingerprint string) bool {
	t.Helper()
	resp, detail := host.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if hex.EncodeToString(broker.GetFingerprint()) == fingerprint {
			return true
		}
	}
	return false
}

// rweAssertNoAuditPeer checks that no audit event since names fingerprint.
func rweAssertNoAuditPeer(t *testing.T, host *harness.Node, fingerprint string, since time.Time) {
	t.Helper()
	events, detail := host.Oracle().Audit(t, since, 0)
	if detail != nil {
		t.Fatalf("reading the audit: %s", detail.GetMessage())
	}
	want, err := hex.DecodeString(fingerprint)
	if err != nil {
		t.Fatalf("fingerprint %q is not hex: %v", fingerprint, err)
	}
	for _, event := range events {
		if bytes.Equal(event.GetPeer().GetFingerprint(), want) {
			t.Fatalf("the audit records an event naming the wrong endpoint at %s: %s", event.GetTime().AsTime(), event.GetDetail())
		}
	}
}
