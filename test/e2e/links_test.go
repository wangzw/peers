//go:build e2e

package e2e

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	lkRelinkBound = harness.FastReconnectMax + harness.FastDialTimeout + harness.EventTimeout
	lkWaitBound   = harness.EventTimeout

	// lkNoRedialWindow is five reconnect intervals (5 * 400ms): a Broker that
	// keeps redialing makes at least four attempts inside it, while a stopped
	// one makes none.
	lkNoRedialWindow = 2000 * time.Millisecond
	// lkBrokerIdleWindow is also five reconnect intervals, forty harness polls
	// at 50ms: a Broker that would exit with its last client is seen still
	// alive, and B keeps seeing the link connected.
	lkBrokerIdleWindow = 2000 * time.Millisecond
	// lkRelinkSlack is the extra second when a link takes one more hop; no
	// product timer governs it.
	lkRelinkSlack = time.Second
)

const lkTopic = "t"

// TestLinks covers link survival, redial after a cut, the acceptor never
// dialing, restart recovery, address-list changes, unpairing and the Broker
// states list_brokers reports.
func TestLinks(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	lkStartBroker(t, aNode, lkConfig())
	lkStartBroker(t, bNode, lkConfig())
	opA, opB := lkOperator(t, aNode), lkOperator(t, bNode)

	// An empty target counts every dial, and the counter is installed before
	// pairing so a dial during setup is counted.
	outDials := c.DialCounter(t, "hostA", "")
	bDials := c.DialCounter(t, "hostB", "")

	a1 := lkSession(t, aNode, "a1")
	b1 := lkSession(t, bNode, "b1")
	var (
		a1Ended bool
		b1Ended bool
	)
	defer func() {
		if !a1Ended {
			a1.End(t)
		}
		if !b1Ended {
			b1.End(t)
		}
	}()

	addrA := c.PublicAddr("hostA", "17443")
	key := lkCreateKey(t, opA)
	lkConnect(t, opB, addrA, key.Key).MustOK(t)
	lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound)
	lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound)

	t.Run("REQ-broker-pairing-016 relink without key", func(t *testing.T) {
		lkCutAndWaitDown(t, c, aNode, bNode)
		c.Restore(t)
		lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound)
		lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound)

		r := lkConnect(t, opB, addrA, key.Key)
		r.MustCode(t, "pairing_rejected")
		if !r.HasPrefix("Not connected") {
			t.Fatalf("the reused key error is %q, want it to start with Not connected", r.Text)
		}
	})

	t.Run("REQ-broker-pairing-018 redial after restore", func(t *testing.T) {
		lkCutAndWaitDown(t, c, aNode, bNode)
		c.Restore(t)
		lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound)
		lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound)
	})

	t.Run("REQ-broker-pairing-027 acceptor never dials", func(t *testing.T) {
		if got := bDials(); got == 0 {
			t.Fatal("B's dial counter read zero although B dialed A; the counter is blind")
		}

		// The cut and restore cycles above must already show A never dialing:
		// outDials counts from startup, so this subtest cannot run alone or move
		// earlier.
		if got := outDials(); got != 0 {
			t.Fatalf("A dialed %d times while it was only the acceptor", got)
		}

		undo := c.Block(t, "hostB", addrA)
		t.Cleanup(undo)
		lkCutAndWaitDown(t, c, aNode, bNode)
		c.Restore(t)

		harness.Consistently(t, lkNoRedialWindow, "the link stays down and A never dials", func() (bool, string) {
			if got := outDials(); got != 0 {
				return false, fmt.Sprintf("A dialed %d times", got)
			}
			if lkStatus(t, bNode, "hostA.peer") == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "B considers the link connected although its path is blocked"
			}
			return true, ""
		})
		undo()
		lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound)
	})

	t.Run("REQ-broker-config-014 broker outlives last session", func(t *testing.T) {
		a1.End(t)
		a1Ended = true
		b1.End(t)
		b1Ended = true
		// End the operator sessions too, so no tool client of either Broker
		// remains while the window observes the idle Brokers.
		opA.End(t)
		opB.End(t)

		harness.Consistently(t, lkBrokerIdleWindow, "A's Broker outlives its last session and B still sees it connected", func() (bool, string) {
			if got := lkBrokerProcesses(t, c, "hostA"); got < 1 {
				return false, fmt.Sprintf("A has %d Broker processes after both sessions ended", got)
			}
			if got := lkStatus(t, bNode, "hostA.peer"); got != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, fmt.Sprintf("B sees A as %s", got)
			}
			return true, ""
		})
	})

	t.Run("REQ-broker-pairing-017 survives restart", func(t *testing.T) {
		lkRestart(t, c, "hostA", lkConfig(), opA)
		opA = lkOperator(t, aNode)
		opB = lkOperator(t, bNode)

		if _, ok := lkFindPeer(lkPeers(t, aNode), "hostB.peer"); !ok {
			t.Fatal("A does not list B immediately after the restart")
		}
		lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound)

		a1 = lkSession(t, aNode, "a1")
		b1 = lkSession(t, bNode, "b1")
		a1Ended, b1Ended = false, false
	})

	t.Run("REQ-broker-discovery-012 peers listed", func(t *testing.T) {
		peersB := lkPeers(t, bNode)
		if len(peersB) != 1 {
			t.Fatalf("B lists %d brokers, want one", len(peersB))
		}
		peer := peersB[0]
		if peer.GetAlias() != "hostA.peer" || !peer.GetIsPeer() {
			t.Fatalf("B lists %q (is_peer=%v), want the peer hostA.peer", peer.GetAlias(), peer.GetIsPeer())
		}
		if got := hex.EncodeToString(peer.GetFingerprint()); len(got) != 64 || !lkLowerHex(got) {
			t.Fatalf("B sees A's fingerprint as %q, want 64 lowercase hex digits", got)
		}
		if peer.GetRole() != localpb.PeerRole_PEER_ROLE_DIALER {
			t.Fatalf("B's role is %s, want DIALER", peer.GetRole())
		}
		want := addrA
		addrs := peer.GetAdvertisedAddresses()
		if len(addrs) != 1 || addrs[0].GetKind() != "direct" || addrs[0].GetAddr() != want {
			t.Fatalf("B sees A's addresses as %v, want [direct %s]", lkAddressStrings(addrs), want)
		}

		peersA := lkPeers(t, aNode)
		if len(peersA) != 1 {
			t.Fatalf("A lists %d brokers, want one", len(peersA))
		}
		peerB := peersA[0]
		if peerB.GetAlias() != "hostB.peer" || !peerB.GetIsPeer() {
			t.Fatalf("A lists %q (is_peer=%v), want the peer hostB.peer", peerB.GetAlias(), peerB.GetIsPeer())
		}
		if peerB.GetRole() != localpb.PeerRole_PEER_ROLE_ACCEPTOR {
			t.Fatalf("A's role is %s, want ACCEPTOR", peerB.GetRole())
		}
		// A now holds the list B told at pairing and in Hello; behind NAT, B
		// advertises no address, so the list is empty.
		if bAddrs := peerB.GetAdvertisedAddresses(); len(bAddrs) != 0 {
			t.Fatalf("A sees the NAT dialer's addresses as %v, want none", lkAddressStrings(bAddrs))
		}
	})

	t.Run("REQ-broker-discovery-013 three statuses", func(t *testing.T) {
		c.Cut(t, "hostA", "hostB")
		harness.Eventually(t, lkWaitBound, "the two sides report the cut", func() (bool, string) {
			if got := lkStatus(t, bNode, "hostA.peer"); got != localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE {
				return false, fmt.Sprintf("B sees A as %s, want CONNECTABLE", got)
			}
			if got := lkStatus(t, aNode, "hostB.peer"); got != localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE {
				return false, fmt.Sprintf("A sees B as %s, want NOT_DIRECTLY_REACHABLE while NAT hides B's addresses", got)
			}
			return true, ""
		})
		if len(lkPeers(t, aNode)) != 1 || len(lkPeers(t, bNode)) != 1 {
			t.Fatal("a peer is listed more than once or missing while the network is cut")
		}

		c.Restore(t)
		lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound)
		lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound)
	})

	t.Run("REQ-broker-pairing-021 disconnect", func(t *testing.T) {
		r := opA.Call(t, "disconnect_broker", map[string]any{"broker": "hostB.peer"})
		r.MustOK(t)

		harness.Eventually(t, harness.EventTimeout, "B no longer sees A as connected", func() (bool, string) {
			got := lkStatus(t, bNode, "hostA.peer")
			return got != localpb.BrokerStatus_BROKER_STATUS_CONNECTED, fmt.Sprintf("B sees A as %s", got)
		})
		harness.Eventually(t, harness.EventTimeout, "A's connection on 17443 is gone", func() (bool, string) {
			if got := establishedOn(t, c, "hostA", 17443); got != 0 {
				return false, fmt.Sprintf("A still has %d established connections on 17443", got)
			}
			return true, ""
		})

		harness.Eventually(t, lkWaitBound, "A forgets B", func() (bool, string) {
			if _, ok := lkFindPeer(lkPeers(t, aNode), "hostB.peer"); ok {
				return false, "A still lists B"
			}
			return true, ""
		})
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "B's session disappears from A's list", func(deadline time.Time) (bool, string) {
			out, state := lkListAgentsPoll(t, deadline, a1)
			if state != "" {
				return false, state
			}
			if lkHasAgent(out, "b1") {
				return false, "A still lists b1"
			}
			return true, ""
		})
	})

	t.Run("REQ-broker-discovery-014 peer flag", func(t *testing.T) {
		if peerB, ok := lkFindPeer(lkPeers(t, bNode), "hostA.peer"); !ok || !peerB.GetIsPeer() {
			t.Fatalf("B lists A as present=%v is_peer=%v after A unpaired B; B never unpaired A", ok, peerB.GetIsPeer())
		}
		for _, peer := range lkPeers(t, aNode) {
			if peer.GetIsPeer() {
				t.Fatalf("A still marks %q as a peer after unpairing B", peer.GetAlias())
			}
			if peer.GetAlias() == "hostB.peer" && peer.GetIsPeer() {
				t.Fatalf("A lists the unpaired B as a peer")
			}
		}
	})

	t.Run("REQ-broker-pairing-035 rejected dialer stops", func(t *testing.T) {
		harness.Eventually(t, lkWaitBound, "B marks the link to A as rejected", func() (bool, string) {
			peer, ok := lkFindPeer(lkPeers(t, bNode), "hostA.peer")
			if !ok {
				return false, "A is not listed"
			}
			if peer.GetLinkState() != localpb.LinkState_LINK_STATE_REJECTED {
				return false, fmt.Sprintf("link_state is %s", peer.GetLinkState())
			}
			if !strings.Contains(peer.GetStatusDetail(), "unpaired") {
				return false, fmt.Sprintf("status_detail is %q", peer.GetStatusDetail())
			}
			return true, ""
		})

		dials := c.DialCounter(t, "hostB", "")
		before := dials()
		harness.Consistently(t, lkNoRedialWindow, "B stops dialing A", func() (bool, string) {
			if got := dials(); got != before {
				return false, fmt.Sprintf("B dialed A %d more times", got-before)
			}
			return true, ""
		})
	})

	t.Run("REQ-broker-pairing-022 re-pair after unpair", func(t *testing.T) {
		fresh := lkCreateKey(t, opA)
		lkConnect(t, opB, addrA, fresh.Key).MustOK(t)
		lkWaitConnected(t, bNode, "hostA.peer", lkWaitBound)
		lkWaitConnected(t, aNode, "hostB.peer", lkWaitBound)
	})

	t.Run("REQ-broker-pairing-034 acceptor addresses change", func(t *testing.T) {
		second := c.PublicAddr2("hostA", "17443")
		extra, _, err := net.SplitHostPort(second)
		if err != nil {
			t.Fatalf("splitting %q: %v", second, err)
		}
		aNode.WriteConfig(t, lkConfig("broker:\n  advertise_extra: ["+extra+"]\n"))

		first := c.PublicAddr("hostA", "17443")
		harness.Eventually(t, lkWaitBound, "B sees both of A's addresses", func() (bool, string) {
			peer, ok := lkFindPeer(lkPeers(t, bNode), "hostA.peer")
			if !ok {
				return false, "A is not listed"
			}
			addrs := peer.GetAdvertisedAddresses()
			if len(addrs) != 2 || addrs[0].GetAddr() != first || addrs[1].GetAddr() != second {
				return false, fmt.Sprintf("addresses are %v, want [%s %s]", lkAddressStrings(addrs), first, second)
			}
			return true, ""
		})

		secondDials := c.DialCounter(t, "hostB", second)
		before := secondDials()
		undo := c.Block(t, "hostB", first)
		t.Cleanup(undo)
		lkCutAndWaitDown(t, c, aNode, bNode)
		c.Restore(t)
		lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound+lkRelinkSlack)
		if got := secondDials(); got <= before {
			t.Fatalf("B never dialed A's second address: %d dials, want more than %d", got, before)
		}
		undo()
	})

	t.Run("REQ-broker-pairing-034 recorded list after empty state directory", func(t *testing.T) {
		c := harness.Up(t, harness.TopoNAT)
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		first := c.PublicAddr("hostA", "17443")
		second := c.PublicAddr2("hostA", "17443")
		extra, _, err := net.SplitHostPort(second)
		if err != nil {
			t.Fatalf("splitting %q: %v", second, err)
		}
		// A advertises both addresses at pairing, so B's recorded list holds both.
		lkStartBroker(t, aNode, lkConfig("broker:\n  advertise_extra: ["+extra+"]\n"))
		lkStartBroker(t, bNode, lkConfig())
		opA, opB := lkOperator(t, aNode), lkOperator(t, bNode)

		key := lkCreateKey(t, opA)
		lkConnect(t, opB, first, key.Key).MustOK(t)
		lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound)
		lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound)
		harness.Eventually(t, lkWaitBound, "B sees both of A's recorded addresses", func() (bool, string) {
			peer, ok := lkFindPeer(lkPeers(t, bNode), "hostA.peer")
			if !ok {
				return false, "A is not listed"
			}
			got := lkAddressStrings(peer.GetAdvertisedAddresses())
			want := []string{"direct " + first, "direct " + second}
			if strings.Join(got, ",") != strings.Join(want, ",") {
				return false, fmt.Sprintf("addresses are %v, want %v", got, want)
			}
			return true, ""
		})

		// Stop B, remove its state directory, and move A's current list to a third
		// address that only a fresh list can reveal.
		opB.End(t)
		bNode.StopBroker(t, syscall.SIGTERM)
		lkRemoveStateDir(t, bNode)
		aNode.WriteConfig(t, lkConfig("broker:\n  advertise_extra: ["+extra+", a3.example]\n"))

		// Every recorded direct address except the second is blocked, so the link
		// can come back only over the second address from B's recorded list.
		undo := c.Block(t, "hostB", first)
		t.Cleanup(undo)
		secondDials := c.DialCounter(t, "hostB", second)
		before := secondDials()
		lkStartBroker(t, bNode, lkConfig())
		lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound+lkRelinkSlack)
		lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound+lkRelinkSlack)
		if got := secondDials(); got <= before {
			t.Fatalf("B never dialed A's second recorded address: %d dials, want more than %d", got, before)
		}
		third := net.JoinHostPort("a3.example", "17443")
		harness.Eventually(t, lkWaitBound, "B lists A's current address list", func() (bool, string) {
			peer, ok := lkFindPeer(lkPeers(t, bNode), "hostA.peer")
			if !ok {
				return false, "A is not listed"
			}
			got := lkAddressStrings(peer.GetAdvertisedAddresses())
			want := []string{"direct " + first, "direct " + second, "direct " + third}
			if strings.Join(got, ",") != strings.Join(want, ",") {
				return false, fmt.Sprintf("addresses are %v, want %v", got, want)
			}
			return true, ""
		})
	})
}

// TestLinksRestartWithTwoPeers restarts a Broker that is the dialer for one
// peer and the acceptor for another; both links must come back.
func TestLinksRestartWithTwoPeers(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	xNode, yNode, zNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	for _, node := range []*harness.Node{xNode, yNode, zNode} {
		lkStartBroker(t, node, lkConfig())
	}
	opX, opY, opZ := lkOperator(t, xNode), lkOperator(t, yNode), lkOperator(t, zNode)

	keyY := lkCreateKey(t, opY)
	lkConnect(t, opX, lkShownAddress(t, c, "hostB", opY), keyY.Key).MustOK(t)
	lkWaitConnected(t, yNode, "hostA.peer", lkRelinkBound)

	keyX := lkCreateKey(t, opX)
	lkConnect(t, opZ, lkShownAddress(t, c, "hostA", opX), keyX.Key).MustOK(t)
	lkWaitConnected(t, xNode, "hostC.peer", lkRelinkBound)

	lkRestart(t, c, "hostA", lkConfig(), opX)

	harness.Eventually(t, lkRelinkBound, "X restores both links after the restart", func() (bool, string) {
		peers := lkPeers(t, xNode)
		y, okY := lkFindPeer(peers, "hostB.peer")
		z, okZ := lkFindPeer(peers, "hostC.peer")
		if !okY || !okZ {
			return false, fmt.Sprintf("X lists %v", lkPeerAliases(peers))
		}
		if y.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED ||
			z.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, fmt.Sprintf("Y=%s Z=%s", y.GetStatus(), z.GetStatus())
		}
		return true, ""
	})
}

// lkUnauthPerSource and lkUnauthGlobal must match maxUnauthenticatedPerSource
// and maxUnauthenticated in internal/link.
const (
	lkUnauthPerSource = 8
	lkUnauthGlobal    = 64
)

// lkFloodSources holds more than twice the global limit across sources that
// each stay at the per-source limit, so the first eviction is a global one.
const lkFloodSources = 2*lkUnauthGlobal/lkUnauthPerSource + 1

// Staying exactly at the per-source limit keeps source_limit evictions out, so
// a global_limit record proves the global limit fired.
const lkFloodPerSource = lkUnauthPerSource

// TestLinksSourceFlood covers a link rebuild and a one-time-key pairing while
// the acceptor's listener is over its global unauthenticated connection limit.
func TestLinksSourceFlood(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	lkStartBroker(t, aNode, lkConfig())
	// B logs at debug level so the test can read the eviction records: the
	// link writes them only at Debug.
	lkStartBroker(t, bNode, lkConfig("log:\n  level: debug\n"))
	lkStartBroker(t, cNode, lkConfig())
	opA, opB, opC := lkOperator(t, aNode), lkOperator(t, bNode), lkOperator(t, cNode)
	defer opA.End(t)
	defer opB.End(t)
	defer opC.End(t)

	addrB := lkAddr(c, "hostB", "net")

	keyA := lkCreateKey(t, opB)
	lkConnect(t, opA, addrB, keyA.Key).MustOK(t)
	lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound)
	lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound)

	// B generates the key the third source pairs with before the flood starts,
	// so what the flood must not block is the pairing call itself.
	keyC := lkCreateKey(t, opB)

	t.Run("REQ-broker-pairing-039 source flood keeps links and pairing", func(t *testing.T) {
		c.StartFlood(t, "hostB", ctl.FloodStartRequest{
			Addr:      net.JoinHostPort("127.0.0.1", "17443"),
			Sources:   lkFloodSources,
			PerSource: lkFloodPerSource,
		})
		defer c.StopFlood(t, "hostB")

		harness.Eventually(t, lkWaitBound, "the flood overflows B's global unauthenticated limit", func() (bool, string) {
			if strings.Contains(string(bNode.BrokerLog(t)), `"cause":"global_limit"`) {
				return true, ""
			}
			st := c.FloodStats(t, "hostB")
			return false, fmt.Sprintf("no global_limit eviction yet: dialed=%d open=%d max_open=%d closed=%d",
				st.Dialed, st.Open, st.MaxOpen, st.Closed)
		})

		lkCutAndWaitDown(t, c, aNode, bNode)
		c.Restore(t)
		lkWaitConnected(t, bNode, "hostA.peer", lkRelinkBound)
		lkWaitConnected(t, aNode, "hostB.peer", lkRelinkBound)

		lkConnect(t, opC, addrB, keyC.Key).MustOK(t)
		lkWaitConnected(t, cNode, "hostB.peer", lkWaitBound)
		lkWaitConnected(t, bNode, "hostC.peer", lkWaitBound)
	})
}

// lkRemoveStateDir removes the user Broker's state directory and every file in
// it, without recursing, running as the node's account.
func lkRemoveStateDir(t *testing.T, node *harness.Node) {
	t.Helper()
	dir := filepath.Join(node.AccountHome(), ".peers", "state")
	script := "set -e\n" +
		"d=" + bdQuotePath(dir) + "\n" +
		"if [ -d \"$d\" ]; then\n" +
		"  for f in \"$d\"/* \"$d\"/.[!.]* \"$d\"/..?*; do\n" +
		"    [ -e \"$f\" ] || continue\n" +
		"    rm -f -- \"$f\"\n" +
		"  done\n" +
		"  rmdir \"$d\"\n" +
		"fi\n"
	if res := node.Exec(t, []string{"sh", "-c", script}, nil); res.ExitCode != 0 {
		t.Fatalf("removing the state directory %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
	if res := node.Exec(t, []string{"sh", "-c", "test ! -e " + bdQuotePath(dir)}, nil); res.ExitCode != 0 {
		t.Fatalf("state directory %s still exists after removal", dir)
	}
}

func lkConfig(parts ...string) string {
	return harness.ConfigYAML(append([]string{harness.FastTimers}, parts...)...)
}

func lkAddr(c *harness.Cluster, node, network string) string {
	return net.JoinHostPort(c.Addr(node, network), "17443")
}

func lkShownAddress(t *testing.T, c *harness.Cluster, node string, op *harness.Session) string {
	t.Helper()
	want := net.JoinHostPort(c.Addr(node, "net"), "17443")
	key := lkCreateKey(t, op)
	for _, address := range key.Addresses {
		if address == want {
			return address
		}
	}
	if len(key.Addresses) > 0 {
		return key.Addresses[0]
	}
	t.Fatalf("create_pairing_key on %s returned no shown address", node)
	return ""
}

func lkStartBroker(t *testing.T, node *harness.Node, config string, env ...map[string]string) {
	t.Helper()
	spec := harness.BrokerSpec{ConfigYAML: config}
	for _, extra := range env {
		for key, value := range extra {
			if spec.Env == nil {
				spec.Env = map[string]string{}
			}
			spec.Env[key] = value
		}
	}
	start := node.StartBroker(t, spec)
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func lkRestart(t *testing.T, c *harness.Cluster, node string, config string, stop ...*harness.Session) {
	t.Helper()
	// End the MCP server processes before stopping the Broker.
	for _, s := range stop {
		s.End(t)
	}
	n := c.Node(node)
	n.StopBroker(t, syscall.SIGTERM)
	lkStartBroker(t, n, config)
}

func lkOperator(t *testing.T, node *harness.Node) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, lkWaitBound)
	return s
}

func lkSession(t *testing.T, node *harness.Node, name string) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true})
	registrationWaitRegistered(t, s, name)
	s.Call(t, "join_topic", map[string]any{"name": lkTopic}).MustOK(t)
	return s
}

func lkCreateKey(t *testing.T, op *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := op.Call(t, "create_pairing_key", map[string]any{})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func lkConnect(t *testing.T, op *harness.Session, address, key string) harness.Result {
	t.Helper()
	return op.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
}

func lkPeers(t *testing.T, node *harness.Node) []*localpb.BrokerInfo {
	t.Helper()
	resp, detail := node.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("list_brokers: %s", detail.GetMessage())
	}
	return resp.GetBrokers()
}

func lkFindPeer(peers []*localpb.BrokerInfo, alias string) (*localpb.BrokerInfo, bool) {
	for _, peer := range peers {
		if peer.GetAlias() == alias {
			return peer, true
		}
	}
	return nil, false
}

func lkStatus(t *testing.T, node *harness.Node, alias string) localpb.BrokerStatus {
	t.Helper()
	peer, ok := lkFindPeer(lkPeers(t, node), alias)
	if !ok {
		return localpb.BrokerStatus_BROKER_STATUS_UNSPECIFIED
	}
	return peer.GetStatus()
}

func lkWaitConnected(t *testing.T, node *harness.Node, alias string, bound time.Duration) {
	t.Helper()
	harness.Eventually(t, bound, "the link to "+alias+" is connected", func() (bool, string) {
		return lkStatus(t, node, alias) == localpb.BrokerStatus_BROKER_STATUS_CONNECTED, fmt.Sprintf("status is %s", lkStatus(t, node, alias))
	})
}

func lkCutAndWaitDown(t *testing.T, c *harness.Cluster, aNode, bNode *harness.Node) {
	t.Helper()
	c.Cut(t, "hostA", "hostB")
	harness.Eventually(t, lkWaitBound, "both sides notice the cut", func() (bool, string) {
		a := lkStatus(t, aNode, "hostB.peer")
		b := lkStatus(t, bNode, "hostA.peer")
		if a == localpb.BrokerStatus_BROKER_STATUS_CONNECTED || b == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, fmt.Sprintf("A sees B as %s, B sees A as %s", a, b)
		}
		return true, ""
	})
}

func lkListAgentsPoll(t *testing.T, deadline time.Time, s *harness.Session) (mcpserver.ListAgentsOut, string) {
	t.Helper()
	return pollDecode[mcpserver.ListAgentsOut](t, deadline, s, "list_agents", map[string]any{})
}

func lkHasAgent(out mcpserver.ListAgentsOut, name string) bool {
	for _, agent := range out.Agents {
		if lkAgentName(agent.Address) == name {
			return true
		}
	}
	return false
}

func lkAgentName(address string) string {
	before, _, _ := strings.Cut(address, "@")
	if i := strings.Index(before, " ["); i >= 0 {
		before = before[:i]
	}
	return strings.TrimSpace(before)
}

// Count Broker processes through the control protocol: node.ListProcs reads
// the host's /proc, the wrong namespace for a container.
func lkBrokerProcesses(t *testing.T, c *harness.Cluster, node string) int {
	t.Helper()
	client := ctl.Dial(filepath.Join(c.CTLDir(t, node), "ctl.sock"))
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), lkWaitBound)
	defer cancel()
	procs, err := client.Procs(ctx, ctl.ProcsRequest{Kind: "broker"})
	if err != nil {
		t.Fatalf("listing the Broker processes of %s: %v", node, err)
	}
	return len(procs)
}

func lkPeerAliases(peers []*localpb.BrokerInfo) []string {
	out := make([]string, 0, len(peers))
	for _, peer := range peers {
		out = append(out, peer.GetAlias())
	}
	return out
}

func lkAddressStrings(addrs []*localpb.AdvertisedAddress) []string {
	out := make([]string, 0, len(addrs))
	for _, address := range addrs {
		out = append(out, address.GetKind()+" "+address.GetAddr())
	}
	return out
}

func lkLowerHex(s string) bool {
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return s != ""
}

// TestREQBrokerPairing053_RedialPresentsNoCertificateToAnotherHost checks that
// a dialer whose peer's address now leads to another host presents no
// certificate there, and reconnects once the address leads to the peer again.
func TestREQBrokerPairing053_RedialPresentsNoCertificateToAnotherHost(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(3))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	const advertisedHost = "puba.example"
	advertisedAddr := net.JoinHostPort(advertisedHost, journeyBrokerPort)
	aConfig := lkConfig("broker:\n  advertise: \"" + advertisedAddr + "\"")
	lkStartBroker(t, aNode, aConfig)
	lkStartBroker(t, bNode, lkConfig())
	c.DialProxy(t, "hostB").SetHosts(map[string]string{advertisedHost: c.Addr("hostA", "net")})

	opA, opB := lkOperator(t, aNode), lkOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

	key := lkCreateKey(t, opA)
	lkConnect(t, opB, advertisedAddr, key.Key).MustOK(t)
	lkWaitPeerConnected(t, bNode, "hostA.peer")
	lkWaitPeerConnected(t, aNode, "hostB.peer")

	aNode.StopBroker(t, syscall.SIGTERM)
	recorder := certRecorderStart(t, c, "hostC", ":"+journeyBrokerPort)
	c.DialProxy(t, "hostB").SetHosts(map[string]string{advertisedHost: c.Addr("hostC", "net")})

	stats := certRecorderWaitHandshakes(t, recorder, 2)
	if stats.ClientCertificates != 0 {
		t.Fatalf("the recorder counted %d client certificates over %d handshakes, want none: %+v",
			stats.ClientCertificates, stats.Handshakes, stats)
	}
	if stats.BytesAfterHandshake != 0 {
		t.Fatalf("the recorder read %d bytes after the handshakes, want none: %+v", stats.BytesAfterHandshake, stats)
	}
	if got := lkStatus(t, bNode, "hostA.peer"); got == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
		t.Fatalf("B considers the link to A connected while the address leads elsewhere")
	}

	c.DialProxy(t, "hostB").SetHosts(map[string]string{advertisedHost: c.Addr("hostA", "net")})
	lkStartBroker(t, aNode, aConfig)
	lkWaitPeerConnected(t, bNode, "hostA.peer")
	lkWaitPeerConnected(t, aNode, "hostB.peer")
}

// lkWaitPeerConnected waits until node reports alias connected, over the
// relink bound.
func lkWaitPeerConnected(t *testing.T, node *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, lkRelinkBound, "the link to "+alias+" is connected", func() (bool, string) {
		status := lkStatus(t, node, alias)
		return status == localpb.BrokerStatus_BROKER_STATUS_CONNECTED, "status is " + status.String()
	})
}

// certRecorderStart starts the certificate recorder on node listening on
// listen and returns a control client for it.
func certRecorderStart(t *testing.T, c *harness.Cluster, node, listen string) *ctl.Client {
	t.Helper()
	client := ctl.Dial(filepath.Join(c.CTLDir(t, node), "ctl.sock"))
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(context.Background(), harness.EventTimeout)
	defer cancel()
	if err := client.CertRecorderStart(ctx, ctl.CertRecorderStartRequest{Listen: listen}); err != nil {
		t.Fatalf("starting the certificate recorder on %s: %v", node, err)
	}
	return client
}

func certRecorderStats(t *testing.T, client *ctl.Client) ctl.CertRecorderStatsResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), harness.EventTimeout)
	defer cancel()
	stats, err := client.CertRecorderStats(ctx)
	if err != nil {
		t.Fatalf("reading the certificate recorder: %v", err)
	}
	if !pairIsFingerprint(stats.Fingerprint) {
		t.Fatalf("the certificate recorder reports fingerprint %q, want 64 lowercase hex digits", stats.Fingerprint)
	}
	return stats
}

// certRecorderWaitHandshakes waits until the recorder has counted at least
// want TLS handshakes and returns the last reading.
func certRecorderWaitHandshakes(t *testing.T, client *ctl.Client, want int) ctl.CertRecorderStatsResult {
	t.Helper()
	var last ctl.CertRecorderStatsResult
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the certificate recorder counts %d handshakes", want), func() (bool, string) {
		last = certRecorderStats(t, client)
		if last.Handshakes < want {
			return false, fmt.Sprintf("handshakes %d", last.Handshakes)
		}
		return true, ""
	})
	return last
}
