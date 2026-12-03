//go:build e2e

package e2e

// These probes check whether the end-to-end harness can separate two Broker
// nodes while both still reach a relay node, and end or stall one connection
// alone.

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// relayPathsPort is the port the relay stand-in holds.
const relayPathsPort = 17444

// relayPathsDialBound and relayPathsFailBound bound the dials: the success
// path answers at once, so the second only decides how long a probe that never
// answers takes to fail.
const (
	relayPathsDialBound = harness.EventTimeout
	relayPathsFailBound = time.Second
)

// relayPathsStallWindow is the consistency window for a stalled connection.
// It covers several retransmission timers, so a packet the DROP rules miss
// delivers the queued byte within the window and fails the check.
const relayPathsStallWindow = 3 * time.Second

// relayPathConn is one established TCP connection as ss lists it on a node.
type relayPathConn struct {
	localHost, localPort string
	peerHost, peerPort   string
	recvQ, sendQ         int64
}

func (conn relayPathConn) local() string { return net.JoinHostPort(conn.localHost, conn.localPort) }
func (conn relayPathConn) peer() string  { return net.JoinHostPort(conn.peerHost, conn.peerPort) }

// reversed returns the connection as the peer node lists it.
func (conn relayPathConn) reversed() relayPathConn {
	return relayPathConn{
		localHost: conn.peerHost, localPort: conn.peerPort,
		peerHost: conn.localHost, peerPort: conn.localPort,
		recvQ: conn.recvQ, sendQ: conn.sendQ,
	}
}

func (conn relayPathConn) sameEndpoints(other relayPathConn) bool {
	return conn.localHost == other.localHost && conn.localPort == other.localPort &&
		conn.peerHost == other.peerHost && conn.peerPort == other.peerPort
}

// TestInfraRelayPathsSeparateDirectPath checks that rejecting every packet
// between hostA and hostB on both nodes leaves both paths to hostC, and an
// established hostA-hostC connection, working.
func TestInfraRelayPathsSeparateDirectPath(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	c.HoldPort(t, "hostB", fmt.Sprintf(":%d", relayPathsPort))
	c.HoldPort(t, "hostC", fmt.Sprintf(":%d", relayPathsPort))

	hostAIP := c.Addr("hostA", "net")
	hostBIP := c.Addr("hostB", "net")
	aToB := net.JoinHostPort(hostBIP, strconv.Itoa(relayPathsPort))
	bToA := net.JoinHostPort(hostAIP, strconv.Itoa(relayPathsPort))
	aToC := net.JoinHostPort(c.Addr("hostC", "net"), strconv.Itoa(relayPathsPort))
	bToC := aToC

	pairID, pairConn := relayPathOpen(t, c, "hostA", aToB)
	relayID, relayConn := relayPathOpen(t, c, "hostA", aToC)
	_ = pairID
	relayPathFindEventual(t, c, "hostB", pairConn.reversed())
	relayPathFindEventual(t, c, "hostC", relayConn.reversed())

	relayPathRejectPair(t, c, "hostA", hostAIP, "hostB", hostBIP)
	for _, node := range []struct{ name, peer string }{{"hostA", hostBIP}, {"hostB", hostAIP}} {
		for _, selector := range []string{"dst", "src"} {
			if _, err := c.RootOK(t, node.name, "ss", "-K", selector, node.peer); err != nil {
				t.Logf("node %s: ss -K %s %s: %v", node.name, selector, node.peer, err)
			}
		}
	}

	if c.TCPReachable(t, "hostA", aToB, relayPathsFailBound) {
		t.Fatalf("hostA still reaches hostB at %s after the pair was separated", aToB)
	}
	if c.TCPReachable(t, "hostB", bToA, relayPathsFailBound) {
		t.Fatalf("hostB still reaches hostA at %s after the pair was separated", bToA)
	}
	harness.Eventually(t, relayPathsDialBound, "the established hostA-hostB connection to be gone on both nodes", func() (bool, string) {
		onA := relayPathConnsTo(t, c, "hostA", fmt.Sprintf("%s:%d", hostBIP, relayPathsPort))
		onB := relayPathConnsTo(t, c, "hostB", fmt.Sprintf("%s:%d", hostAIP, relayPathsPort))
		return len(onA) == 0 && len(onB) == 0, fmt.Sprintf("hostA lists %d, hostB lists %d", len(onA), len(onB))
	})

	if !c.TCPReachable(t, "hostA", aToC, relayPathsDialBound) {
		t.Fatalf("hostA cannot reach hostC at %s; separating hostA from hostB broke its relay path", aToC)
	}
	if !c.TCPReachable(t, "hostB", bToC, relayPathsDialBound) {
		t.Fatalf("hostB cannot reach hostC at %s; separating hostA from hostB broke its relay path", bToC)
	}
	relayPathCarriesData(t, c, "hostA", "hostC", relayID, relayConn)
}

// TestInfraRelayPathsReadFourTuple checks that ss reports the two connections
// from hostA to hostC with their local ports, so a later command can name one
// of them exactly.
func TestInfraRelayPathsReadFourTuple(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	c.HoldPort(t, "hostC", fmt.Sprintf(":%d", relayPathsPort))
	aToC := net.JoinHostPort(c.Addr("hostC", "net"), strconv.Itoa(relayPathsPort))

	_, first := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", first.reversed())
	_, second := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", second.reversed())

	if first.localPort == second.localPort {
		t.Fatalf("both connections have local port %s; ss cannot tell them apart", first.localPort)
	}
	conns := relayPathConnsTo(t, c, "hostA", aToC)
	if len(conns) != 2 {
		t.Fatalf("hostA lists %d connections to %s, want 2: %v", len(conns), aToC, conns)
	}
	if !relayPathContains(conns, first) || !relayPathContains(conns, second) {
		t.Fatalf("hostA does not list both four-tuples %v and %v: %v", first, second, conns)
	}
}

// TestInfraRelayPathsEndOneConnection checks that an ss -K filtered by one
// four-tuple ends exactly that connection and leaves the other one and a later
// one working.
func TestInfraRelayPathsEndOneConnection(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	c.HoldPort(t, "hostC", fmt.Sprintf(":%d", relayPathsPort))
	aToC := net.JoinHostPort(c.Addr("hostC", "net"), strconv.Itoa(relayPathsPort))

	_, first := relayPathOpen(t, c, "hostA", aToC)
	secondID, second := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", first.reversed())
	relayPathFindEventual(t, c, "hostC", second.reversed())

	c.Root(t, "hostA", "ss", "-K", relayPathResetFilter(first))
	harness.Eventually(t, relayPathsDialBound, "the ended connection to disappear from both nodes", func() (bool, string) {
		_, onA := relayPathFind(t, c, "hostA", first)
		_, onC := relayPathFind(t, c, "hostC", first.reversed())
		return !onA && !onC, fmt.Sprintf("hostA lists it: %t, hostC lists it: %t", onA, onC)
	})

	relayPathCarriesData(t, c, "hostA", "hostC", secondID, second)
	_, third := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", third.reversed())
}

// TestInfraRelayPathsStallOneConnection checks that four-tuple DROP rules stop
// one connection carrying data without ending it, while the other connection
// and a later one work, and that removing the rules delivers the queued byte.
func TestInfraRelayPathsStallOneConnection(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	c.HoldPort(t, "hostC", fmt.Sprintf(":%d", relayPathsPort))
	aToC := net.JoinHostPort(c.Addr("hostC", "net"), strconv.Itoa(relayPathsPort))

	firstID, first := relayPathOpen(t, c, "hostA", aToC)
	secondID, second := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", first.reversed())
	relayPathFindEventual(t, c, "hostC", second.reversed())

	undo := relayPathDropConn(t, c, "hostA", first)
	t.Cleanup(undo)

	before, ok := relayPathFind(t, c, "hostC", first.reversed())
	if !ok {
		t.Fatalf("hostC does not list the connection to stall: %v", first)
	}
	c.ConnAlive(t, "hostA", firstID) // the write queues the byte; the result is ignored because a HoldPort listener never echoes
	harness.Consistently(t, relayPathsStallWindow, "the stalled connection to stay stalled", func() (bool, string) {
		recv, onC := relayPathFind(t, c, "hostC", first.reversed())
		send, onA := relayPathFind(t, c, "hostA", first)
		switch {
		case !onC:
			return false, "hostC no longer lists the connection; a reset reached it"
		case !onA:
			return false, "hostA no longer lists the connection; it was reset locally"
		case recv.recvQ != before.recvQ:
			return false, fmt.Sprintf("hostC's Recv-Q grew from %d to %d; the byte was delivered", before.recvQ, recv.recvQ)
		case send.sendQ == 0:
			return false, "hostA's Send-Q is 0; the byte left the node"
		}
		return true, ""
	})

	relayPathCarriesData(t, c, "hostA", "hostC", secondID, second)
	_, third := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", third.reversed())

	undo()
	harness.Eventually(t, harness.EventTimeout, "the stalled connection to deliver its queued byte", func() (bool, string) {
		recv, ok := relayPathFind(t, c, "hostC", first.reversed())
		if !ok {
			return false, "hostC no longer lists the connection"
		}
		return recv.recvQ == before.recvQ+1, fmt.Sprintf("hostC's Recv-Q is %d, want %d", recv.recvQ, before.recvQ+1)
	})
}

// relayPathConns lists the established TCP connections on node.
func relayPathConns(t testing.TB, c *harness.Cluster, node string) []relayPathConn {
	t.Helper()
	out := c.Root(t, node, "ss", "-Htn", "state", "established")
	var conns []relayPathConn
	for _, line := range strings.Split(out, "\n") {
		if conn, ok := relayPathParseSS(line); ok {
			conns = append(conns, conn)
		}
	}
	return conns
}

// relayPathParseSS parses one line of ss -Htn. The address columns begin at the
// first field holding a host:port; the queue columns are the numeric fields
// before it, and a state column appears only when no state filter is given.
func relayPathParseSS(line string) (relayPathConn, bool) {
	fields := strings.Fields(line)
	if len(fields) < 4 {
		return relayPathConn{}, false
	}
	at := -1
	for i, field := range fields {
		if strings.Contains(field, ":") {
			at = i
			break
		}
	}
	if at < 0 || at+1 >= len(fields) {
		return relayPathConn{}, false
	}
	localHost, localPort, err := net.SplitHostPort(fields[at])
	if err != nil {
		return relayPathConn{}, false
	}
	peerHost, peerPort, err := net.SplitHostPort(fields[at+1])
	if err != nil {
		return relayPathConn{}, false
	}
	var queues []int64
	for _, field := range fields[:at] {
		if value, err := strconv.ParseInt(field, 10, 64); err == nil {
			queues = append(queues, value)
		}
	}
	if len(queues) < 2 {
		return relayPathConn{}, false
	}
	return relayPathConn{
		localHost: relayPathNormalizeHost(localHost), localPort: localPort,
		peerHost: relayPathNormalizeHost(peerHost), peerPort: peerPort,
		recvQ: queues[len(queues)-2], sendQ: queues[len(queues)-1],
	}, true
}

// relayPathNormalizeHost spells an IPv4-mapped IPv6 address as plain IPv4. A
// dual-stack listener reports its side of the connection as [::ffff:a.b.c.d]
// while the dialing side reports a.b.c.d, and the two must compare equal.
func relayPathNormalizeHost(host string) string {
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			return v4.String()
		}
		return ip.String()
	}
	return host
}

// relayPathConnsTo lists node's established connections whose peer is addr.
func relayPathConnsTo(t testing.TB, c *harness.Cluster, node, addr string) []relayPathConn {
	t.Helper()
	peerHost, peerPort, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("harness: bad peer address %q: %v", addr, err)
	}
	var out []relayPathConn
	for _, conn := range relayPathConns(t, c, node) {
		if conn.peerHost == peerHost && conn.peerPort == peerPort {
			out = append(out, conn)
		}
	}
	return out
}

// relayPathFind returns the established connection matching want's endpoints.
func relayPathFind(t testing.TB, c *harness.Cluster, node string, want relayPathConn) (relayPathConn, bool) {
	t.Helper()
	for _, conn := range relayPathConns(t, c, node) {
		if conn.sameEndpoints(want) {
			return conn, true
		}
	}
	return relayPathConn{}, false
}

// relayPathFindEventual waits until node lists the connection.
func relayPathFindEventual(t *testing.T, c *harness.Cluster, node string, want relayPathConn) {
	t.Helper()
	harness.Eventually(t, relayPathsDialBound, fmt.Sprintf("%s to list the connection %s -> %s", node, want.local(), want.peer()), func() (bool, string) {
		if _, ok := relayPathFind(t, c, node, want); ok {
			return true, ""
		}
		return false, "not listed"
	})
}

// relayPathOpen opens a connection from fromNode to addr and returns its
// identifier and the four-tuple ss lists on fromNode, identifying the new
// connection as the entry that was not listed before it opened.
func relayPathOpen(t *testing.T, c *harness.Cluster, fromNode, addr string) (string, relayPathConn) {
	t.Helper()
	before := relayPathConnsTo(t, c, fromNode, addr)
	id := c.OpenConn(t, fromNode, addr)
	var found relayPathConn
	harness.Eventually(t, relayPathsDialBound, fmt.Sprintf("%s to list a new connection to %s", fromNode, addr), func() (bool, string) {
		now := relayPathConnsTo(t, c, fromNode, addr)
		for _, conn := range now {
			if !relayPathContains(before, conn) {
				found = conn
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d connections to %s", len(now), addr)
	})
	return id, found
}

func relayPathContains(conns []relayPathConn, want relayPathConn) bool {
	for _, conn := range conns {
		if conn.sameEndpoints(want) {
			return true
		}
	}
	return false
}

// relayPathCarriesData writes one byte on the connection through the node agent
// and waits for it in the receiver's receive queue with the sender's send queue
// empty. The write's result is ignored: a HoldPort listener never echoes, so
// ConnAlive always reports false against it.
func relayPathCarriesData(t *testing.T, c *harness.Cluster, fromNode, toNode, id string, conn relayPathConn) {
	t.Helper()
	before, ok := relayPathFind(t, c, toNode, conn.reversed())
	if !ok {
		t.Fatalf("%s does not list the connection %s -> %s", toNode, conn.local(), conn.peer())
	}
	c.ConnAlive(t, fromNode, id) // the result is ignored: a HoldPort listener never echoes
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the connection %s -> %s to carry a byte", conn.local(), conn.peer()), func() (bool, string) {
		recv, onTo := relayPathFind(t, c, toNode, conn.reversed())
		if !onTo {
			return false, "the receiver no longer lists the connection"
		}
		send, onFrom := relayPathFind(t, c, fromNode, conn)
		if !onFrom {
			return false, "the sender no longer lists the connection"
		}
		return recv.recvQ == before.recvQ+1 && send.sendQ == 0,
			fmt.Sprintf("receiver Recv-Q %d (want %d), sender Send-Q %d", recv.recvQ, before.recvQ+1, send.sendQ)
	})
}

// relayPathResetFilter builds the ss -K filter that matches only conn.
func relayPathResetFilter(conn relayPathConn) string {
	return fmt.Sprintf("src %s sport = :%s dst %s dport = :%s", conn.localHost, conn.localPort, conn.peerHost, conn.peerPort)
}

// relayPathRejectPair rejects every packet between the two endpoints in both
// directions on both nodes: TCP with a reset and the rest with ICMP host
// unreachable.
func relayPathRejectPair(t *testing.T, c *harness.Cluster, a, aIP, b, bIP string) {
	t.Helper()
	for _, node := range []struct{ name, peer string }{{a, bIP}, {b, aIP}} {
		c.Root(t, node.name, "iptables", "-I", "INPUT", "1", "-s", node.peer, "-j", "REJECT", "--reject-with", "icmp-host-unreachable")
		c.Root(t, node.name, "iptables", "-I", "INPUT", "1", "-s", node.peer, "-p", "tcp", "-j", "REJECT", "--reject-with", "tcp-reset")
		c.Root(t, node.name, "iptables", "-I", "OUTPUT", "1", "-d", node.peer, "-j", "REJECT", "--reject-with", "icmp-host-unreachable")
		c.Root(t, node.name, "iptables", "-I", "OUTPUT", "1", "-d", node.peer, "-p", "tcp", "-j", "REJECT", "--reject-with", "tcp-reset")
	}
}

// relayPathDropConn inserts DROP rules on node for conn's four-tuple in both
// directions and returns a function that removes them. The function is
// idempotent and also runs from the test cleanup.
func relayPathDropConn(t *testing.T, c *harness.Cluster, node string, conn relayPathConn) (undo func()) {
	t.Helper()
	rules := []struct {
		chain string
		spec  []string
	}{
		{"OUTPUT", []string{"-p", "tcp", "-s", conn.localHost, "--sport", conn.localPort, "-d", conn.peerHost, "--dport", conn.peerPort, "-j", "DROP"}},
		{"INPUT", []string{"-p", "tcp", "-s", conn.peerHost, "--sport", conn.peerPort, "-d", conn.localHost, "--dport", conn.localPort, "-j", "DROP"}},
	}
	for _, rule := range rules {
		c.Root(t, node, append([]string{"iptables", "-I", rule.chain, "1"}, rule.spec...)...)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			for i := len(rules) - 1; i >= 0; i-- {
				if _, err := c.RootOK(t, node, append([]string{"iptables", "-D", rules[i].chain}, rules[i].spec...)...); err != nil {
					t.Logf("node %s: removing the DROP rule from %s: %v", node, rules[i].chain, err)
				}
			}
		})
	}
}
