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
// It covers several polls, so a byte the proxy releases early reaches the
// receiver within the window and fails the check.
const relayPathsStallWindow = 3 * time.Second

// TestInfraRelayPathsSeparateDirectPath checks that refusing every dial between
// hostA and hostB on both nodes leaves both paths to hostC, and an established
// hostA-hostC connection, working.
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

	_, pairConn := relayPathOpen(t, c, "hostA", aToB)
	relayID, relayConn := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostB", relayPathReverse(pairConn))
	relayPathFindEventual(t, c, "hostC", relayPathReverse(relayConn))

	c.BlockPair(t, "hostA", "hostB")

	if c.TCPReachable(t, "hostA", aToB, relayPathsFailBound) {
		t.Fatalf("hostA still reaches hostB at %s after the pair was separated", aToB)
	}
	if c.TCPReachable(t, "hostB", bToA, relayPathsFailBound) {
		t.Fatalf("hostB still reaches hostA at %s after the pair was separated", bToA)
	}
	harness.Eventually(t, relayPathsDialBound, "the established hostA-hostB connection to be gone on both nodes", func() (bool, string) {
		onA := c.Conns(t, "hostA", aToB)
		// hostB sees the connection's far end as hostA's ephemeral port, the
		// reverse of the four-tuple hostA lists.
		onB := c.Conns(t, "hostB", pairConn.Local)
		return len(onA) == 0 && len(onB) == 0, fmt.Sprintf("hostA lists %d, hostB lists %d", len(onA), len(onB))
	})

	if !c.TCPReachable(t, "hostA", aToC, relayPathsDialBound) {
		t.Fatalf("hostA cannot reach hostC at %s; separating hostA from hostB broke its relay path", aToC)
	}
	if !c.TCPReachable(t, "hostB", aToC, relayPathsDialBound) {
		t.Fatalf("hostB cannot reach hostC at %s; separating hostA from hostB broke its relay path", aToC)
	}
	relayPathCarriesData(t, c, "hostA", "hostC", relayID, relayConn)
}

// TestInfraRelayPathsReadFourTuple checks that ss reports the two connections
// from hostA to hostC with their local endpoints, so a later command can name
// one of them exactly.
func TestInfraRelayPathsReadFourTuple(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	c.HoldPort(t, "hostC", fmt.Sprintf(":%d", relayPathsPort))
	aToC := net.JoinHostPort(c.Addr("hostC", "net"), strconv.Itoa(relayPathsPort))

	_, first := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", relayPathReverse(first))
	_, second := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", relayPathReverse(second))

	if first.Local == second.Local {
		t.Fatalf("both connections have local endpoint %s; ss cannot tell them apart", first.Local)
	}
	conns := c.Conns(t, "hostA", aToC)
	if len(conns) != 2 {
		t.Fatalf("hostA lists %d connections to %s, want 2: %v", len(conns), aToC, conns)
	}
	if !relayPathContains(conns, first) || !relayPathContains(conns, second) {
		t.Fatalf("hostA does not list both four-tuples %v and %v: %v", first, second, conns)
	}
}

// TestInfraRelayPathsEndOneConnection checks that ResetConn ends exactly one
// connection, leaves the other one and a later one working, and that the dial
// proxy counts the byte the surviving connection carries.
func TestInfraRelayPathsEndOneConnection(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	c.HoldPort(t, "hostC", fmt.Sprintf(":%d", relayPathsPort))
	aToC := net.JoinHostPort(c.Addr("hostC", "net"), strconv.Itoa(relayPathsPort))

	_, first := relayPathOpen(t, c, "hostA", aToC)
	secondID, second := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", relayPathReverse(first))
	relayPathFindEventual(t, c, "hostC", relayPathReverse(second))

	c.ResetConn(t, "hostA", first)
	harness.Eventually(t, relayPathsDialBound, "the ended connection to disappear from both nodes", func() (bool, string) {
		_, onA := relayPathFind(t, c, "hostA", first)
		_, onC := relayPathFind(t, c, "hostC", relayPathReverse(first))
		return !onA && !onC, fmt.Sprintf("hostA lists it: %t, hostC lists it: %t", onA, onC)
	})

	upBefore, _ := c.DialBytes(t, "hostA", aToC)()
	relayPathCarriesData(t, c, "hostA", "hostC", secondID, second)
	harness.Eventually(t, relayPathsDialBound, "hostA's dial proxy to count the carried byte", func() (bool, string) {
		up, _ := c.DialBytes(t, "hostA", aToC)()
		return up >= upBefore+1, fmt.Sprintf("DialBytes up is %d, want at least %d", up, upBefore+1)
	})
	_, third := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", relayPathReverse(third))
}

// TestInfraRelayPathsStallOneConnection checks that StallConn stops one
// connection carrying data without ending it, while the other connection and a
// later one work, and that releasing the hold delivers the queued byte.
func TestInfraRelayPathsStallOneConnection(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	c.HoldPort(t, "hostC", fmt.Sprintf(":%d", relayPathsPort))
	aToC := net.JoinHostPort(c.Addr("hostC", "net"), strconv.Itoa(relayPathsPort))

	firstID, first := relayPathOpen(t, c, "hostA", aToC)
	secondID, second := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", relayPathReverse(first))
	relayPathFindEventual(t, c, "hostC", relayPathReverse(second))

	undo := c.StallConn(t, "hostA", first)

	before, _, ok := relayPathQueues(t, c, "hostC", relayPathReverse(first))
	if !ok {
		t.Fatalf("hostC does not list the connection to stall: %v", first)
	}
	c.ConnAlive(t, "hostA", firstID) // the write queues the byte; the result is ignored because a HoldPort listener never echoes
	harness.Eventually(t, relayPathsDialBound, "hostA's dial proxy to hold the stalled byte", func() (bool, string) {
		held, listed := relayPathHeld(t, c, "hostA", first)
		return listed && held >= 1, fmt.Sprintf("held %d bytes, listed %t", held, listed)
	})
	harness.Consistently(t, relayPathsStallWindow, "the stalled connection to stay stalled", func() (bool, string) {
		recv, _, onC := relayPathQueues(t, c, "hostC", relayPathReverse(first))
		_, _, onA := relayPathQueues(t, c, "hostA", first)
		held, listed := relayPathHeld(t, c, "hostA", first)
		switch {
		case !onC:
			return false, "hostC no longer lists the connection; a reset reached it"
		case !onA:
			return false, "hostA no longer lists the connection; it was reset locally"
		case recv != before:
			return false, fmt.Sprintf("hostC's Recv-Q grew from %d to %d; the byte was delivered", before, recv)
		case !listed:
			return false, "hostA's dial proxy no longer lists the connection"
		case held < 1:
			return false, "hostA's dial proxy holds no byte; the byte left the proxy"
		}
		return true, ""
	})

	relayPathCarriesData(t, c, "hostA", "hostC", secondID, second)
	_, third := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", relayPathReverse(third))

	undo()
	harness.Eventually(t, harness.EventTimeout, "the stalled connection to deliver its queued byte", func() (bool, string) {
		recv, _, ok := relayPathQueues(t, c, "hostC", relayPathReverse(first))
		if !ok {
			return false, "hostC no longer lists the connection"
		}
		return recv == before+1, fmt.Sprintf("hostC's Recv-Q is %d, want %d", recv, before+1)
	})

	// The reverse direction: hostC dials a port hostA holds, so StallConn
	// silences the connection at the proxy that carries hostC's dial and a
	// byte hostC writes is held there.
	c.HoldPort(t, "hostA", fmt.Sprintf(":%d", relayPathsPort))
	cToA := net.JoinHostPort(c.Addr("hostA", "net"), strconv.Itoa(relayPathsPort))
	remoteID, remote := relayPathOpen(t, c, "hostC", cToA)
	onA := relayPathReverse(remote)
	relayPathFindEventual(t, c, "hostA", onA)

	undoReverse := c.StallConn(t, "hostA", onA)
	beforeReverse, _, ok := relayPathQueues(t, c, "hostA", onA)
	if !ok {
		t.Fatalf("hostA does not list the connection whose peer sends are to be stalled: %v", onA)
	}
	c.ConnAlive(t, "hostC", remoteID) // the write queues the byte on hostC; the result is ignored because hostA's held port never echoes
	harness.Eventually(t, relayPathsDialBound, "hostC's dial proxy to hold the peer's byte", func() (bool, string) {
		held, listed := relayPathHeld(t, c, "hostC", remote)
		return listed && held >= 1, fmt.Sprintf("held %d bytes, listed %t", held, listed)
	})
	harness.Consistently(t, relayPathsStallWindow, "the stalled connection to stay stalled in the reverse direction", func() (bool, string) {
		recv, _, onLocal := relayPathQueues(t, c, "hostA", onA)
		_, _, onRemote := relayPathQueues(t, c, "hostC", remote)
		held, listed := relayPathHeld(t, c, "hostC", remote)
		switch {
		case !onLocal:
			return false, "hostA no longer lists the connection; it was reset locally"
		case !onRemote:
			return false, "hostC no longer lists the connection; a reset reached it"
		case recv != beforeReverse:
			return false, fmt.Sprintf("hostA's Recv-Q grew from %d to %d; the peer's byte was delivered", beforeReverse, recv)
		case !listed:
			return false, "hostC's dial proxy no longer lists the connection"
		case held < 1:
			return false, "hostC's dial proxy holds no byte; the peer's byte left the proxy"
		}
		return true, ""
	})

	undoReverse()
	harness.Eventually(t, harness.EventTimeout, "the peer's queued byte to arrive at hostA once the hold is released", func() (bool, string) {
		recv, _, ok := relayPathQueues(t, c, "hostA", onA)
		if !ok {
			return false, "hostA no longer lists the connection"
		}
		return recv == beforeReverse+1, fmt.Sprintf("hostA's Recv-Q is %d, want %d", recv, beforeReverse+1)
	})
}

// TestInfraRelayPathsBlockTwoPairs checks that two pairs can be blocked at
// once, that a path between one node of each pair still works, and that undoing
// one block leaves the other in place.
func TestInfraRelayPathsBlockTwoPairs(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(4))
	for _, node := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.HoldPort(t, node, fmt.Sprintf(":%d", relayPathsPort))
	}
	at := func(node string) string {
		return net.JoinHostPort(c.Addr(node, "net"), strconv.Itoa(relayPathsPort))
	}

	undoAB := c.BlockPair(t, "hostA", "hostB")
	c.BlockPair(t, "hostC", "hostD")

	for _, probe := range []struct{ from, to string }{
		{"hostA", "hostB"}, {"hostB", "hostA"}, {"hostC", "hostD"}, {"hostD", "hostC"},
	} {
		if c.TCPReachable(t, probe.from, at(probe.to), relayPathsFailBound) {
			t.Fatalf("%s still reaches %s at %s; the pair was not blocked", probe.from, probe.to, at(probe.to))
		}
	}
	if !c.TCPReachable(t, "hostA", at("hostC"), relayPathsDialBound) {
		t.Fatalf("hostA cannot reach hostC at %s; blocking the two pairs cut another path", at("hostC"))
	}

	undoAB()
	harness.Eventually(t, relayPathsDialBound, "hostA to reach hostB after one block was undone", func() (bool, string) {
		if c.TCPReachable(t, "hostA", at("hostB"), relayPathsFailBound) &&
			c.TCPReachable(t, "hostB", at("hostA"), relayPathsFailBound) {
			return true, ""
		}
		return false, "still unreachable"
	})
	if c.TCPReachable(t, "hostC", at("hostD"), relayPathsFailBound) {
		t.Fatalf("hostC reaches hostD; undoing the other pair removed its rules")
	}
	if !c.TCPReachable(t, "hostA", at("hostC"), relayPathsDialBound) {
		t.Fatalf("hostA cannot reach hostC at %s after one block was undone", at("hostC"))
	}
}

// TestInfraRelayPathsBlockPairWithCut checks that BlockPair and Cut can be
// active together and that restoring one does not restore the other.
func TestInfraRelayPathsBlockPairWithCut(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	for _, node := range []string{"hostA", "hostB", "hostC"} {
		c.HoldPort(t, node, fmt.Sprintf(":%d", relayPathsPort))
	}
	at := func(node string) string {
		return net.JoinHostPort(c.Addr(node, "net"), strconv.Itoa(relayPathsPort))
	}

	undoAB := c.BlockPair(t, "hostA", "hostB")
	c.Cut(t, "hostA", "hostC")

	if c.TCPReachable(t, "hostA", at("hostB"), relayPathsFailBound) {
		t.Fatalf("hostA still reaches hostB at %s", at("hostB"))
	}
	if c.TCPReachable(t, "hostA", at("hostC"), relayPathsFailBound) {
		t.Fatalf("hostA still reaches hostC at %s", at("hostC"))
	}
	if !c.TCPReachable(t, "hostB", at("hostC"), relayPathsDialBound) {
		t.Fatalf("hostB cannot reach hostC at %s; neither cut names it", at("hostC"))
	}

	c.Restore(t)
	harness.Eventually(t, relayPathsDialBound, "hostA to reach hostC after Restore", func() (bool, string) {
		if c.TCPReachable(t, "hostA", at("hostC"), relayPathsFailBound) {
			return true, ""
		}
		return false, "still unreachable"
	})
	if c.TCPReachable(t, "hostA", at("hostB"), relayPathsFailBound) {
		t.Fatalf("restoring Cut also unblocked hostA from hostB")
	}

	undoAB()
	harness.Eventually(t, relayPathsDialBound, "hostA to reach hostB after the pair was unblocked", func() (bool, string) {
		if c.TCPReachable(t, "hostA", at("hostB"), relayPathsFailBound) {
			return true, ""
		}
		return false, "still unreachable"
	})
}

// TestInfraRelayPathsStallAndReset checks that a stalled and a reset connection
// can be held in those states in one test without affecting each other or a
// third connection.
func TestInfraRelayPathsStallAndReset(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	c.HoldPort(t, "hostC", fmt.Sprintf(":%d", relayPathsPort))
	aToC := net.JoinHostPort(c.Addr("hostC", "net"), strconv.Itoa(relayPathsPort))

	firstID, first := relayPathOpen(t, c, "hostA", aToC)
	_, second := relayPathOpen(t, c, "hostA", aToC)
	thirdID, third := relayPathOpen(t, c, "hostA", aToC)
	relayPathFindEventual(t, c, "hostC", relayPathReverse(first))
	relayPathFindEventual(t, c, "hostC", relayPathReverse(second))
	relayPathFindEventual(t, c, "hostC", relayPathReverse(third))

	undo := c.StallConn(t, "hostA", first)
	c.ResetConn(t, "hostA", second)
	harness.Eventually(t, relayPathsDialBound, "the reset connection to disappear from both nodes", func() (bool, string) {
		_, onA := relayPathFind(t, c, "hostA", second)
		_, onC := relayPathFind(t, c, "hostC", relayPathReverse(second))
		return !onA && !onC, fmt.Sprintf("hostA lists it: %t, hostC lists it: %t", onA, onC)
	})

	before, _, ok := relayPathQueues(t, c, "hostC", relayPathReverse(first))
	if !ok {
		t.Fatalf("hostC does not list the connection to stall: %v", first)
	}
	c.ConnAlive(t, "hostA", firstID) // the write queues the byte; the result is ignored because a HoldPort listener never echoes
	harness.Eventually(t, relayPathsDialBound, "hostA's dial proxy to hold the stalled byte", func() (bool, string) {
		held, listed := relayPathHeld(t, c, "hostA", first)
		return listed && held >= 1, fmt.Sprintf("held %d bytes, listed %t", held, listed)
	})
	harness.Consistently(t, relayPathsStallWindow, "the stalled connection to stay stalled beside the reset one", func() (bool, string) {
		recv, _, onC := relayPathQueues(t, c, "hostC", relayPathReverse(first))
		_, _, onA := relayPathQueues(t, c, "hostA", first)
		held, listed := relayPathHeld(t, c, "hostA", first)
		switch {
		case !onC:
			return false, "hostC no longer lists the stalled connection; a reset reached it"
		case !onA:
			return false, "hostA no longer lists the stalled connection; it was reset locally"
		case recv != before:
			return false, fmt.Sprintf("hostC's Recv-Q grew from %d to %d; the byte was delivered", before, recv)
		case !listed:
			return false, "hostA's dial proxy no longer lists the connection"
		case held < 1:
			return false, "hostA's dial proxy holds no byte; the byte left the proxy"
		}
		return true, ""
	})

	relayPathCarriesData(t, c, "hostA", "hostC", thirdID, third)

	undo()
	harness.Eventually(t, harness.EventTimeout, "the stalled connection to deliver its queued byte", func() (bool, string) {
		recv, _, ok := relayPathQueues(t, c, "hostC", relayPathReverse(first))
		if !ok {
			return false, "hostC no longer lists the connection"
		}
		return recv == before+1, fmt.Sprintf("hostC's Recv-Q is %d, want %d", recv, before+1)
	})
}

// TestInfraRelayPathsBlockPairCleanup checks that BlockPair's cleanup removes
// its rules when the test does not call undo.
func TestInfraRelayPathsBlockPairCleanup(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(2))
	c.HoldPort(t, "hostA", fmt.Sprintf(":%d", relayPathsPort))
	c.HoldPort(t, "hostB", fmt.Sprintf(":%d", relayPathsPort))
	aToB := net.JoinHostPort(c.Addr("hostB", "net"), strconv.Itoa(relayPathsPort))

	if !c.TCPReachable(t, "hostA", aToB, relayPathsDialBound) {
		t.Fatalf("hostA cannot reach hostB at %s before the block", aToB)
	}

	t.Run("the subtest's cleanup removes the block", func(t *testing.T) {
		c.BlockPair(t, "hostA", "hostB")
		if c.TCPReachable(t, "hostA", aToB, relayPathsFailBound) {
			t.Fatalf("hostA still reaches hostB at %s inside the subtest", aToB)
		}
	})

	harness.Eventually(t, relayPathsDialBound, "hostA to reach hostB after the subtest cleanup", func() (bool, string) {
		if c.TCPReachable(t, "hostA", aToB, relayPathsFailBound) {
			return true, ""
		}
		return false, "still unreachable"
	})
}

// relayPathOpen opens a connection from fromNode to addr and returns its
// identifier and the four-tuple Conns lists on fromNode, identifying the new
// connection as the entry that was not listed before it opened.
func relayPathOpen(t *testing.T, c *harness.Cluster, fromNode, addr string) (string, harness.TCPConn) {
	t.Helper()
	before := c.Conns(t, fromNode, addr)
	id := c.OpenConn(t, fromNode, addr)
	var found harness.TCPConn
	harness.Eventually(t, relayPathsDialBound, fmt.Sprintf("%s to list a new connection to %s", fromNode, addr), func() (bool, string) {
		now := c.Conns(t, fromNode, addr)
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

// relayPathFind returns the established connection matching want's endpoints.
func relayPathFind(t testing.TB, c *harness.Cluster, node string, want harness.TCPConn) (harness.TCPConn, bool) {
	t.Helper()
	for _, conn := range c.Conns(t, node, want.Remote) {
		if conn.Local == want.Local {
			return conn, true
		}
	}
	return harness.TCPConn{}, false
}

// relayPathFindEventual waits until node lists the connection.
func relayPathFindEventual(t *testing.T, c *harness.Cluster, node string, want harness.TCPConn) {
	t.Helper()
	harness.Eventually(t, relayPathsDialBound, fmt.Sprintf("%s to list the connection %s -> %s", node, want.Local, want.Remote), func() (bool, string) {
		if _, ok := relayPathFind(t, c, node, want); ok {
			return true, ""
		}
		return false, "not listed"
	})
}

// relayPathReverse returns conn as the far node lists it.
func relayPathReverse(conn harness.TCPConn) harness.TCPConn {
	return harness.TCPConn{Local: conn.Remote, Remote: conn.Local}
}

func relayPathContains(conns []harness.TCPConn, want harness.TCPConn) bool {
	for _, conn := range conns {
		if conn == want {
			return true
		}
	}
	return false
}

// relayPathCarriesData writes one byte on the connection through the node agent
// and waits for it in the receiver's receive queue with the sender's send queue
// empty. The write's result is ignored: a HoldPort listener never echoes, so
// ConnAlive always reports false against it.
func relayPathCarriesData(t *testing.T, c *harness.Cluster, fromNode, toNode, id string, conn harness.TCPConn) {
	t.Helper()
	before, _, ok := relayPathQueues(t, c, toNode, relayPathReverse(conn))
	if !ok {
		t.Fatalf("%s does not list the connection %s -> %s", toNode, conn.Local, conn.Remote)
	}
	c.ConnAlive(t, fromNode, id) // the result is ignored: a HoldPort listener never echoes
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the connection %s -> %s to carry a byte", conn.Local, conn.Remote), func() (bool, string) {
		recv, _, onTo := relayPathQueues(t, c, toNode, relayPathReverse(conn))
		if !onTo {
			return false, "the receiver no longer lists the connection"
		}
		_, send, onFrom := relayPathQueues(t, c, fromNode, conn)
		if !onFrom {
			return false, "the sender no longer lists the connection"
		}
		return recv == before+1 && send == 0,
			fmt.Sprintf("receiver Recv-Q %d (want %d), sender Send-Q %d", recv, before+1, send)
	})
}

// relayPathHeld returns the bytes the dial proxy at proxyNode holds for conn,
// and whether that proxy lists the connection. A stalled byte waits in the
// proxy rather than in the kernel, so BytesHeld is where its presence shows.
func relayPathHeld(t testing.TB, c *harness.Cluster, proxyNode string, conn harness.TCPConn) (held int64, listed bool) {
	t.Helper()
	for _, dc := range c.DialProxy(t, proxyNode).ConnsIncludingAgent("", false) {
		if dc.State != "open" {
			continue
		}
		if (dc.Local == conn.Local && dc.Remote == conn.Remote) || (dc.Local == conn.Remote && dc.Remote == conn.Local) {
			return dc.BytesHeld, true
		}
	}
	return 0, false
}

// relayPathQueues returns the Recv-Q and Send-Q ss lists for conn on node. The
// two endpoint ports identify the connection among those the test opens.
func relayPathQueues(t testing.TB, c *harness.Cluster, node string, conn harness.TCPConn) (recv, send int64, ok bool) {
	t.Helper()
	_, localPort, err := net.SplitHostPort(conn.Local)
	if err != nil {
		t.Fatalf("bad local address %q: %v", conn.Local, err)
	}
	_, remotePort, err := net.SplitHostPort(conn.Remote)
	if err != nil {
		t.Fatalf("bad remote address %q: %v", conn.Remote, err)
	}
	out := c.Node(node).Exec(t, []string{"ss", "-Htn", "state", "established"}, nil)
	if out.ExitCode != 0 {
		t.Fatalf("%s: listing established connections: exit %d: %s", node, out.ExitCode, strings.TrimSpace(out.Stderr))
	}
	for _, line := range strings.Split(out.Stdout, "\n") {
		fields := strings.Fields(line)
		at := -1
		for i, field := range fields {
			if strings.Contains(field, ":") {
				at = i
				break
			}
		}
		if at < 1 || at+1 >= len(fields) {
			continue
		}
		_, lineLocalPort, err := net.SplitHostPort(fields[at])
		if err != nil || lineLocalPort != localPort {
			continue
		}
		_, lineRemotePort, err := net.SplitHostPort(fields[at+1])
		if err != nil || lineRemotePort != remotePort {
			continue
		}
		var queues []int64
		for _, field := range fields[:at] {
			if value, err := strconv.ParseInt(field, 10, 64); err == nil {
				queues = append(queues, value)
			}
		}
		if len(queues) < 2 {
			continue
		}
		return queues[len(queues)-2], queues[len(queues)-1], true
	}
	return 0, 0, false
}
