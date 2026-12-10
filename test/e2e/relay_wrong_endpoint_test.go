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
	"github.com/wangzw/peers/internal/netdial"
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
	rweStartBroker(t, hostB, "b", faulty.Addr(), false, fmt.Sprintf("link:\n  reconnect_max: 3s\n  reconnect_grace: %s\n", rweReconnectGrace))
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

	rweWaitDialAttempts(t, faulty, idA, since, rweMinAttempts)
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
	config := harness.ConfigYAML(append([]string{harness.FastTimers}, extra...)...)
	relays := harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rweRelayName, Address: relayAddr, APIKey: relayKeyOf(name), Register: register},
	)
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: relays})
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

// rweOneConn waits until exactly one relayed data connection from node to
// remote is open and returns it. A dialer that is not registered still keeps
// its pooled request connection to the relay for requestIdleTimeout after its
// last request, so counting every established TCP connection to the relay
// races that idle timeout; the dial proxy records each connection's purpose,
// and relay-data names the relayed connection on its own.
func rweOneConn(t *testing.T, c *harness.Cluster, node, remote string) harness.TCPConn {
	t.Helper()
	var conn harness.TCPConn
	harness.Eventually(t, harness.EventTimeout, "exactly one relayed data connection from "+node, func() (bool, string) {
		var data []harness.DialConn
		for _, dc := range c.DialProxy(t, node).Conns(remote, false) {
			if dc.Purpose == string(netdial.PurposeRelayData) && dc.State == "open" {
				data = append(data, dc)
			}
		}
		if len(data) != 1 {
			return false, fmt.Sprintf("%d relayed data connections", len(data))
		}
		conn = harness.TCPConn{Local: data[0].Local, Remote: data[0].Remote}
		return true, ""
	})
	return conn
}

// rweWaitTolerance covers the time one attempt adds to the backoff wait: the
// TCP, TLS and wrong-endpoint rejection round trip through the faulty relay.
// The project-wide margin is three seconds, so a gap may exceed 1.5 times
// link.reconnect_max only by that margin.
const rweWaitTolerance = 3 * time.Second

// rweReconnectMax is link.reconnect_max in this test's configuration. It is
// longer than FastReconnectMax so the first gap stays well below the cap even
// when one attempt's round trip is slow.
const rweReconnectMax = 3 * time.Second

// rweReconnectGrace is link.reconnect_grace on the dialer. The default of two
// minutes outlasts this test, and FastTimers leaves the grace at the default;
// the short value here lets the growth after the grace period happen inside the
// test. Every wait inside the grace period is link.reconnect_min (100ms) plus
// an offset, so at most two waits after the first can begin inside 200ms and
// the growth starts from link.reconnect_min well within the test.
const rweReconnectGrace = 200 * time.Millisecond

// rweMinAttempts is how many attempts the backoff assertions need. The wait
// before the first attempt is not measured, so eleven attempts give ten gaps.
// With at most two gaps inside the grace period, at least eight gaps carry the
// growth: from link.reconnect_min (100ms in FastTimers) it doubles up to
// link.reconnect_max (3s here), so the last gaps sit at the cap. Without the
// cap the intervals after it are 3.2s, 6.4s and 12.8s; an offset can keep 6.4s
// below the 1.5 times the cap plus tolerance bound of 7.5s, so the third
// interval past the cap, at least 12.8s, must be among the gaps for the check
// to fail a doubling without a cap. Fewer attempts would leave that case
// passing by the luck of a small offset.
const rweMinAttempts = 11

// rweWaitDialAttempts waits until the faulty relay has accepted want dials
// naming id after since, then checks REQ-relay-037 through rweAssertBackoff.
// Attempts before since belong to the pairing and do not share the reset
// link's backoff sequence.
func rweWaitDialAttempts(t *testing.T, faulty *harness.FaultyRelay, id string, since time.Time, want int) {
	t.Helper()
	var attempts []time.Time
	harness.Eventually(t, harness.EventTimeout, "the dialer keeps reaching the relay", func() (bool, string) {
		attempts = attempts[:0]
		for _, leg := range faulty.Legs(t) {
			if leg.Kind == "dials" && leg.RendezvousID == id && leg.At.After(since) {
				attempts = append(attempts, leg.At)
			}
		}
		return len(attempts) >= want, fmt.Sprintf("%d dial attempts since the reset", len(attempts))
	})
	rweAssertBackoff(t, attempts)
}

// rweAssertBackoff checks REQ-relay-037: the growth starts at
// link.reconnect_min after link.reconnect_grace, so the first gap is below the
// cap; the gaps reach link.reconnect_max; and none exceeds 1.5 times it beyond
// the tolerance. A backoff that starts at the cap fails the first check, gaps
// that never grow fail the second, and a doubling without a cap fails the
// third.
func rweAssertBackoff(t *testing.T, attempts []time.Time) {
	t.Helper()
	gaps := make([]time.Duration, 0, len(attempts)-1)
	for i := 1; i < len(attempts); i++ {
		gaps = append(gaps, attempts[i].Sub(attempts[i-1]))
	}
	if len(gaps) < rweMinAttempts-1 {
		t.Fatalf("only %d waits between attempts, want at least %d", len(gaps), rweMinAttempts-1)
	}
	if gaps[0] >= rweReconnectMax {
		t.Fatalf("the first wait is %s, already at link.reconnect_max %s; the backoff does not grow", gaps[0], rweReconnectMax)
	}
	if last := gaps[len(gaps)-1]; last < rweReconnectMax {
		t.Fatalf("the waits stop at %s, below link.reconnect_max %s", last, rweReconnectMax)
	}
	limit := rweReconnectMax*3/2 + rweWaitTolerance
	for i, gap := range gaps {
		if gap > limit {
			t.Fatalf("wait %d is %s, above 1.5 times link.reconnect_max %s plus %s", i+1, gap, rweReconnectMax, rweWaitTolerance)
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

// detailStartsWith reports whether the first text of detail, the part before
// the first "; ", contains phrase. A status detail whose reason comes first
// puts the reachability reason there.
func detailStartsWith(detail, phrase string) bool {
	if at := strings.Index(detail, "; "); at >= 0 {
		detail = detail[:at]
	}
	return strings.Contains(detail, phrase)
}

// rweWaitDetail waits until the session's list_brokers result states want in
// alias's status_detail, reports alias as reconnecting or unreachable, and
// starts the detail with the reason that carries want.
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
			if broker.Reachability != "reconnecting" && broker.Reachability != "unreachable" {
				return false, "reachability is " + broker.Reachability
			}
			if !detailStartsWith(broker.StatusDetail, want) {
				return false, "status_detail is " + broker.StatusDetail
			}
			return true, ""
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
	harness.Eventually(t, harness.EventTimeout, "peers broker list states \""+want+"\" for "+alias, func() (bool, string) {
		res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
		}
		header, rows, ok := sdSplitTable(res.Stdout)
		if !ok {
			return false, "the output is not a table"
		}
		reachAt := sdColumnIndex(header, "REACHABILITY")
		detailAt := sdColumnIndex(header, "DETAIL")
		if reachAt < 0 || detailAt < 0 {
			return false, fmt.Sprintf("the table has no REACHABILITY or DETAIL column: %v", header)
		}
		row := sdRowByAlias(header, rows, alias)
		if row == nil {
			return false, "no row for " + alias
		}
		if row[reachAt] != "reconnecting" && row[reachAt] != "unreachable" {
			return false, "REACHABILITY is " + row[reachAt]
		}
		if !detailStartsWith(row[detailAt], want) {
			return false, "DETAIL is " + row[detailAt]
		}
		return true, ""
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
