//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestRelayCandidates checks that a dialer keeps every direct and relay item of
// a peer's advertised list as a candidate for re-establishing the link, and
// never dials a relay for which it holds no key.
func TestRelayCandidates(t *testing.T) {
	t.Parallel()

	t.Run("REQ-broker-pairing-045 twelve items", func(t *testing.T) {
		t.Parallel()
		rpcCandidatesTwelveItems(t)
	})

	t.Run("REQ-broker-pairing-045 recorded list after empty state directory", func(t *testing.T) {
		t.Parallel()
		rpcRecordedAfterEmptyState(t)
	})

	t.Run("REQ-relay-056 no key no dial", func(t *testing.T) {
		t.Parallel()
		rpcNoKeyNoDial(t)
	})
}

func rpcCandidatesTwelveItems(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	ca := c.CA(t)
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39989"),
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1.AddUser(t, "alice")
	k1, _ := relay1.IssueKey(t, "alice")
	relay2.AddUser(t, "carol")
	k4, _ := relay2.IssueKey(t, "carol")
	rsWaitKeys(t, relay1, 1)
	rsWaitKeys(t, relay2, 1)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	realAddr := net.JoinHostPort(c.Addr("hostA", "net"), "17443")
	noListener := net.JoinHostPort(c.Addr("relay1", "net"), "39988")
	addrBlock := fmt.Sprintf("broker:\n  advertise: a1.example\n  advertise_extra: [a2.example, a3.example, a4.example, a5.example, a6.example, a7.example, %q]\n", realAddr)
	// The first three relays share relay1's address, so one block makes all
	// three unreachable from B; the fourth is relay2's relay.
	entriesA := harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: k1, Register: true},
		harness.RelayEntry{Name: "r2", Address: faulty.Addr(), APIKey: relayKeyOf("faulty"), Register: true},
		harness.RelayEntry{Name: "r3", Address: noListener, APIKey: relayKeyOf("nolistener"), Register: true},
		harness.RelayEntry{Name: "r4", Address: relay2.Address(), APIKey: k4, Register: true},
	)
	rstStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, "link:\n  dial_timeout: 1s\n", addrBlock), entriesA)
	entriesB := harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: k1, Register: false},
		harness.RelayEntry{Name: "r2", Address: faulty.Addr(), APIKey: relayKeyOf("faulty"), Register: false},
		harness.RelayEntry{Name: "r3", Address: noListener, APIKey: relayKeyOf("nolistener"), Register: false},
		harness.RelayEntry{Name: "r4", Address: relay2.Address(), APIKey: k4, Register: false},
	)
	rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "link:\n  dial_timeout: 1s\n"), entriesB)

	opA := rstOperator(t, hostA)
	defer opA.End(t)
	opB := rstOperator(t, hostB)
	defer opB.End(t)

	key := rstCreateKey(t, opA)
	r := opB.Call(t, "connect_broker", map[string]any{"address": realAddr, "key": key.Key})
	r.MustOK(t)
	rweWaitConnected(t, hostB, "hostA.peer")
	rweWaitConnected(t, hostA, "hostB.peer")

	// All 12 items reached B.
	rpcWaitAdvertised(t, opB, "hostA.peer", 8, 4)

	// The first seven direct items lead nowhere; the eighth is A's real address.
	// Cutting the link re-establishes it over that eighth item. Wait for the
	// replacement connection before checking the path: an early poll could read
	// the old connection's state.
	old := rstOneConn(t, c, "hostB", realAddr)
	c.ResetConn(t, "hostB", old)
	rpcWaitNewConn(t, c, "hostB", realAddr, old.Local)
	rpkWaitPath(t, harness.EventTimeout, opB, "hostA.peer", "direct", "")

	// Blocking the real direct address and relay1 makes only the fourth relay
	// reachable, so the link comes back relayed through it.
	c.Block(t, "hostB", c.Addr("hostA", "net"))
	c.Block(t, "hostB", c.Addr("relay1", "net"))
	c.ResetConn(t, "hostB", rstOneConn(t, c, "hostB", realAddr))
	rpkWaitPath(t, harness.EventTimeout, opB, "hostA.peer", "relayed", relay2.Address())
}

// rpcWaitNewConn waits until node holds exactly one connection to remote whose
// local port is not oldLocal, so a check after a reset reads the replacement,
// not the connection that was just cut.
func rpcWaitNewConn(t *testing.T, c *harness.Cluster, node, remote, oldLocal string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "a new connection from "+node+" to "+remote, func() (bool, string) {
		conns := c.Conns(t, node, remote)
		if len(conns) != 1 {
			return false, fmt.Sprintf("%d established connections", len(conns))
		}
		return conns[0].Local != oldLocal, "the connection is the one that was reset"
	})
}

func rpcNoKeyNoDial(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	ca := c.CA(t)
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1.AddUser(t, "alice")
	k1, _ := relay1.IssueKey(t, "alice")
	relay2.AddUser(t, "carol")
	k2, _ := relay2.IssueKey(t, "carol")
	rsWaitKeys(t, relay1, 1)
	rsWaitKeys(t, relay2, 1)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	realAddr := net.JoinHostPort(c.Addr("hostA", "net"), "17443")
	rstStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, "link:\n  dial_timeout: 1s\n"), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: k1, Register: true},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: k2, Register: true},
	))
	// B holds a key for R1 only.
	rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "link:\n  dial_timeout: 1s\n"), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: k1, Register: false},
	))
	rsWaitRegistered(t, relay1, 1)
	rsWaitRegistered(t, relay2, 1)

	opA := rstOperator(t, hostA)
	defer opA.End(t)
	opB := rstOperator(t, hostB)
	defer opB.End(t)

	key := rstCreateKey(t, opA)
	r := opB.Call(t, "connect_broker", map[string]any{"address": realAddr, "key": key.Key})
	r.MustOK(t)
	rweWaitConnected(t, hostB, "hostA.peer")

	syns := c.DialCounter(t, "hostB", relay2.Address())
	before := syns()

	// Cut the direct path: the link comes back through R1, never R2.
	c.Block(t, "hostB", c.Addr("hostA", "net"))
	c.ResetConn(t, "hostB", rstOneConn(t, c, "hostB", realAddr))
	rpkWaitPath(t, harness.EventTimeout, opB, "hostA.peer", "relayed", relay1.Address())
	if after := syns(); after != before {
		t.Fatalf("the dialer opened %d connections to relay2, for which it holds no key", after-before)
	}

	// With R1 unreachable too the link stays down and still no connection reaches
	// R2. The block's reset_on_data rule may already have closed the R1
	// connection, so reset it by the addresses recorded before the block.
	relayConn := rstDataConn(t, c, "hostB", relay1.Address())
	c.Block(t, "hostB", c.Addr("relay1", "net"))
	c.DialProxy(t, "hostB").Reset(harness.DialMatch{Local: relayConn.Local, Remote: relayConn.Remote})
	rweWaitNotConnected(t, hostB, "hostA.peer")
	before = syns()
	harness.Consistently(t, 3*time.Second, "the link stays down and relay2 is never dialed", func() (bool, string) {
		if after := syns(); after != before {
			return false, fmt.Sprintf("%d connections reached relay2", after-before)
		}
		resp, detail := hostB.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() == "hostA.peer" && broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "the link is still connected"
			}
		}
		return true, ""
	})
}

// rpcRecordedAfterEmptyState checks that a dialer whose state directory starts
// empty re-establishes its link through a relay item of its recorded list when
// every recorded direct item is blocked.
func rpcRecordedAfterEmptyState(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	ca := c.CA(t)
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1.AddUser(t, "alice")
	k1, _ := relay1.IssueKey(t, "alice")
	relay2.AddUser(t, "carol")
	k2, _ := relay2.IssueKey(t, "carol")
	rsWaitKeys(t, relay1, 1)
	rsWaitKeys(t, relay2, 1)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	realAddr := net.JoinHostPort(c.Addr("hostA", "net"), "17443")
	configA := harness.ConfigYAML(harness.FastTimers,
		"link:\n  dial_timeout: 1s\n",
		fmt.Sprintf("broker:\n  advertise: a2.example\n  advertise_extra: [%s]\n", realAddr))
	configB := harness.ConfigYAML(harness.FastTimers, "link:\n  dial_timeout: 1s\n")
	rstStartBroker(t, hostA, configA, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: k1, Register: true},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: k2, Register: true},
	))
	entriesB := harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: k1, Register: false},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: k2, Register: false},
	)
	rstStartBroker(t, hostB, configB, entriesB)
	rsWaitRegistered(t, relay1, 1)
	rsWaitRegistered(t, relay2, 1)

	opA := rstOperator(t, hostA)
	defer opA.End(t)
	opB := rstOperator(t, hostB)

	key := rstCreateKey(t, opA)
	r := opB.Call(t, "connect_broker", map[string]any{"address": realAddr, "key": key.Key})
	r.MustOK(t)
	rweWaitConnected(t, hostB, "hostA.peer")
	rweWaitConnected(t, hostA, "hostB.peer")
	rpcWaitAdvertised(t, opB, "hostA.peer", 2, 2)

	out, err := rsListBrokers(t, opB, time.Now().Add(harness.EventTimeout))
	if err != nil {
		t.Fatalf("list_brokers on B: %v", err)
	}
	var directAddrs []string
	for _, broker := range out.Brokers {
		if broker.Alias != "hostA.peer" {
			continue
		}
		for _, address := range broker.Addresses {
			if address.Kind == "direct" {
				directAddrs = append(directAddrs, address.Addr)
			}
		}
	}
	if len(directAddrs) != 2 {
		t.Fatalf("A's direct advertised items = %v, want 2", directAddrs)
	}

	opB.End(t)
	hostB.StopBroker(t, syscall.SIGTERM)
	lkRemoveStateDir(t, hostB)
	for _, addr := range directAddrs {
		undo := c.Block(t, "hostB", addr)
		t.Cleanup(undo)
	}

	rstStartBroker(t, hostB, configB, entriesB)
	opB2 := rstOperator(t, hostB)
	defer opB2.End(t)
	rpkWaitPath(t, harness.EventTimeout, opB2, "hostA.peer", "relayed", relay1.Address())
	rweWaitConnected(t, hostA, "hostB.peer")
}

// rpcWaitAdvertised waits until list_brokers shows alias with direct direct
// items and relay relay items.
func rpcWaitAdvertised(t *testing.T, session *harness.Session, alias string, direct, relay int) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the advertised list of "+alias+" holds 8 direct and 4 relay items", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias != alias {
				continue
			}
			var gotDirect, gotRelay int
			for _, address := range broker.Addresses {
				switch address.Kind {
				case "direct":
					gotDirect++
				case "relay":
					gotRelay++
				}
			}
			if gotDirect != direct || gotRelay != relay {
				return false, fmt.Sprintf("%d direct and %d relay items, want %d and %d", gotDirect, gotRelay, direct, relay)
			}
			return true, ""
		}
		return false, alias + " is not listed"
	})
}
