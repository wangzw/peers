//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// lsolHeldAttempt returns a held product attempt of proxy to target started at
// or after since, or nil.
func lsolHeldAttempt(proxy *harness.DialProxy, target string, since time.Time) *harness.DialConn {
	for _, attempt := range lsdProductAttemptsSince(proxy, target, since) {
		if attempt.State == "held" && attempt.Outcome == "" {
			found := attempt
			return &found
		}
	}
	return nil
}

// lsolAttemptIDs returns the ids of every product attempt both proxies hold.
func lsolAttemptIDs(proxies ...*harness.DialProxy) map[string]bool {
	out := map[string]bool{}
	for _, proxy := range proxies {
		for _, attempt := range proxy.Attempts() {
			if attempt.Origin == "product" {
				out[attempt.ID] = true
			}
		}
	}
	return out
}

// lsolOpenLinkCount returns the number of open connected product link
// connections across both proxies.
func lsolOpenLinkCount(proxyA *harness.DialProxy, bAddr string, proxyB *harness.DialProxy, aAddr string) int {
	return len(lsdOpenLinkConns(proxyA, bAddr, "")) + len(lsdOpenLinkConns(proxyB, aAddr, ""))
}

// lsolWaitOneLink waits until both Brokers list each other connected with
// exactly one open link connection between them, both within bound of since,
// and returns the side that opened it, "A" or "B", and the moment the one link
// was observed.
func lsolWaitOneLink(t *testing.T, bound time.Duration, since time.Time, aNode, bNode *harness.Node, proxyA, proxyB *harness.DialProxy, aAddr, bAddr string) (string, time.Time) {
	t.Helper()
	deadline := since.Add(bound)
	var opener string
	var observedAt time.Time
	harness.Eventually(t, bound+5*time.Second, "both list each other connected with exactly one open link", func() (bool, string) {
		if time.Now().After(deadline) {
			return false, "not within " + bound.String()
		}
		peerA := lsdOraclePeer(t, aNode, lsdAlias("hostB"))
		if peerA == nil || peerA.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, "A does not list B connected yet"
		}
		peerB := lsdOraclePeer(t, bNode, lsdAlias("hostA"))
		if peerB == nil || peerB.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, "B does not list A connected yet"
		}
		openA := lsdOpenLinkConns(proxyA, bAddr, "")
		openB := lsdOpenLinkConns(proxyB, aAddr, "")
		if len(openA)+len(openB) != 1 {
			return false, fmt.Sprintf("the proxies together hold %d open link connections", len(openA)+len(openB))
		}
		if len(openA) == 1 {
			opener = "A"
		} else {
			opener = "B"
		}
		observedAt = time.Now()
		return true, ""
	})
	return opener, observedAt
}

// lsolAssertOneLinkQuiet checks over window from start that the proxies keep
// exactly one open link connection between the two nodes, that both Brokers
// stay connected, and that no product connection whose id is not in known
// reaches connected.
func lsolAssertOneLinkQuiet(t *testing.T, window time.Duration, start time.Time, aNode, bNode *harness.Node, proxyA, proxyB *harness.DialProxy, aAddr, bAddr string, known map[string]bool) {
	t.Helper()
	deadline := start.Add(window)
	nextStatus := time.Time{}
	for {
		for _, side := range []struct {
			name   string
			proxy  *harness.DialProxy
			target string
		}{{"A", proxyA, bAddr}, {"B", proxyB, aAddr}} {
			for _, attempt := range side.proxy.Attempts() {
				if attempt.Origin != "product" || attempt.Target != side.target {
					continue
				}
				if attempt.Outcome == "connected" && !known[attempt.ID] {
					t.Fatalf("%s opened a further link connection %s to %s that reached connected within %s", side.name, attempt.ID, side.target, window)
				}
			}
		}
		if got := lsolOpenLinkCount(proxyA, bAddr, proxyB, aAddr); got != 1 {
			t.Fatalf("the proxies together hold %d open link connections during the quiet window, want exactly 1", got)
		}
		if now := time.Now(); !now.Before(nextStatus) {
			peerA := lsdOraclePeer(t, aNode, lsdAlias("hostB"))
			peerB := lsdOraclePeer(t, bNode, lsdAlias("hostA"))
			if peerA == nil || peerA.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED ||
				peerB == nil || peerB.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				t.Fatal("a Broker stopped listing the other connected during the quiet window")
			}
			nextStatus = now.Add(time.Second)
		}
		if !time.Now().Before(deadline) {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// lsolPairDirect starts A and B on a flat topology with the link wait divisor,
// pairs them with B dialing A, and returns the nodes and their direct
// addresses.
func lsolPairDirect(t *testing.T, c *harness.Cluster, config string) (aNode, bNode *harness.Node, aAddr, bAddr string) {
	t.Helper()
	aNode, bNode = c.Node("hostA"), c.Node("hostB")
	lsdStartBrokerEnv(t, aNode, config, lsdLinkWaitDivisorEnv())
	lsdStartBrokerEnv(t, bNode, config, lsdLinkWaitDivisorEnv())
	opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)
	key := lsdCreateKey(t, opA)
	lsdConnect(t, opB, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
	lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
	lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
	return aNode, bNode, lsdAddr(c, "hostA"), lsdAddr(c, "hostB")
}

// TestREQBrokerPairing090_Startup checks REQ-broker-pairing-090 over ten
// repetitions run as five pairs of Brokers at once, two repetitions per pair:
// both Brokers start with every attempt between them held and release them
// together, leaving one link, no further connection for 30 seconds, and
// messages delivered each way.
func TestREQBrokerPairing090_Startup(t *testing.T) {
	t.Parallel()
	const (
		pairs        = 5
		repsPerPair  = 2
		quietSeconds = 30
	)
	for pair := 1; pair <= pairs; pair++ {
		pair := pair
		t.Run(fmt.Sprintf("pair %02d", pair), func(t *testing.T) {
			t.Parallel()
			config := lsdConfig(lsdDefaultListen)
			c := harness.Up(t, harness.TopoFlat(2))
			aNode, bNode, aAddr, bAddr := lsolPairDirect(t, c, config)
			proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")

			for rep := 1; rep <= repsPerPair; rep++ {
				number := (pair-1)*repsPerPair + rep
				// Both Brokers are connected now, from pairing or from the
				// previous repetition's quiet window. Hold every attempt while
				// both still run, stop both, then start both with the holds in
				// force.
				ruleA := proxyA.AddRule(harness.DialRule{Targets: []string{bAddr}, Action: "hold"})
				ruleB := proxyB.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "hold"})
				lsdStopBroker(t, aNode)
				lsdStopBroker(t, bNode)
				repStart := time.Now()
				lsdStartBrokerEnv(t, aNode, config, lsdLinkWaitDivisorEnv())
				lsdStartBrokerEnv(t, bNode, config, lsdLinkWaitDivisorEnv())

				harness.Eventually(t, 30*time.Second, "both proxies hold an attempt", func() (bool, string) {
					heldA := lsolHeldAttempt(proxyA, bAddr, repStart)
					heldB := lsolHeldAttempt(proxyB, aAddr, repStart)
					if heldA == nil || heldB == nil {
						return false, fmt.Sprintf("held A=%v held B=%v", heldA != nil, heldB != nil)
					}
					return true, ""
				})
				known := lsolAttemptIDs(proxyA, proxyB)
				releaseAt := time.Now()
				proxyA.RemoveRule(ruleA)
				proxyB.RemoveRule(ruleB)

				opener, observedAt := lsolWaitOneLink(t, lsdStartBound, releaseAt, aNode, bNode, proxyA, proxyB, aAddr, bAddr)
				t.Logf("repetition %d: the remaining connection was opened by %s", number, opener)

				lsdExchangeMessages(t, aNode, bNode, lsdAlias("hostA"), lsdAlias("hostB"))
				lsolAssertOneLinkQuiet(t, quietSeconds*time.Second, observedAt, aNode, bNode, proxyA, proxyB, aAddr, bAddr, known)
			}
			lsdStopBroker(t, aNode)
			lsdStopBroker(t, bNode)
		})
	}
}

// TestREQBrokerPairing090_Redial checks REQ-broker-pairing-090's redial case
// over ten repetitions, one per parallel pair: both Brokers run with the link
// down, peers broker connect <broker> runs on both at once, and the same
// one-connection outcome holds.
func TestREQBrokerPairing090_Redial(t *testing.T) {
	t.Parallel()
	const pairs = 10
	for pair := 1; pair <= pairs; pair++ {
		pair := pair
		t.Run(fmt.Sprintf("pair %02d", pair), func(t *testing.T) {
			t.Parallel()
			config := lsdConfig(lsdDefaultListen)
			c := harness.Up(t, harness.TopoFlat(2))
			aNode, bNode, aAddr, bAddr := lsolPairDirect(t, c, config)
			proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")

			ruleA := proxyA.AddRule(harness.DialRule{Targets: []string{bAddr}, Action: "hold"})
			ruleB := proxyB.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "hold"})
			// Break the established link while both Brokers run; the hold rules keep
			// B's automatic redial and both Brokers' redials from connecting.
			breakAt := time.Now()
			c.ResetConnsTo(t, "hostA", bAddr)
			c.ResetConnsTo(t, "hostB", aAddr)
			harness.Eventually(t, harness.EventTimeout, "both Brokers notice the link is down", func() (bool, string) {
				peerA := lsdOraclePeer(t, aNode, lsdAlias("hostB"))
				peerB := lsdOraclePeer(t, bNode, lsdAlias("hostA"))
				if peerA == nil || peerB == nil {
					return false, "a peer is not listed"
				}
				if peerA.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED ||
					peerB.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
					return false, "a side still lists the link connected"
				}
				return true, ""
			})

			cmdStart := time.Now()
			cmdA := aNode.StartProgram(t, harness.ProgramSpec{
				Path: "/usr/local/bin/peers",
				Args: []string{"broker", "connect", lsdAlias("hostB")},
			})
			cmdB := bNode.StartProgram(t, harness.ProgramSpec{
				Path: "/usr/local/bin/peers",
				Args: []string{"broker", "connect", lsdAlias("hostA")},
			})

			harness.Eventually(t, 15*time.Second, "both proxies hold a redial attempt", func() (bool, string) {
				// B's automatic redial started before the command, and the round in
				// progress at the Redial call counts as its first round.
				heldA := lsolHeldAttempt(proxyA, bAddr, cmdStart)
				heldB := lsolHeldAttempt(proxyB, aAddr, breakAt)
				if heldA == nil || heldB == nil {
					return false, fmt.Sprintf("held A=%v held B=%v", heldA != nil, heldB != nil)
				}
				return true, ""
			})
			known := lsolAttemptIDs(proxyA, proxyB)
			proxyA.RemoveRule(ruleA)
			proxyB.RemoveRule(ruleB)

			opener, observedAt := lsolWaitOneLink(t, lsdStartBound, cmdStart, aNode, bNode, proxyA, proxyB, aAddr, bAddr)
			t.Logf("pair %02d redial: the remaining connection was opened by %s", pair, opener)

			for name, cmd := range map[string]*harness.Chat{"A": cmdA, "B": cmdB} {
				exit, stderr := cmd.Wait(t, 25*time.Second)
				output := strings.Join(cmd.Lines(), "\n")
				if exit != 0 {
					t.Fatalf("peers broker connect on %s exited %d: %s%s", name, exit, output, stderr)
				}
				if !strings.Contains(output, "Link established") {
					t.Fatalf("peers broker connect on %s printed %q, want a link established line", name, output)
				}
			}

			lsdExchangeMessages(t, aNode, bNode, lsdAlias("hostA"), lsdAlias("hostB"))
			lsolAssertOneLinkQuiet(t, 30*time.Second, observedAt, aNode, bNode, proxyA, proxyB, aAddr, bAddr, known)
		})
	}
}

// TestREQBrokerPairing091 checks REQ-broker-pairing-091: when both Brokers
// added the other's card with --role acceptor, A's restarted startup dial is
// refused and A holds B unreachable at once with the both-acceptors reason,
// shown by list_brokers and peers broker list and in a send's immediate error.
func TestREQBrokerPairing091(t *testing.T) {
	t.Parallel()
	config := lsdConfig(lsdDefaultListen)
	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	lsdStartBroker(t, aNode, config)
	lsdStartBroker(t, bNode, config)

	// Each holds the other as a peer with this side as the acceptor, from the
	// other's card.
	aCard := lsdPeerCard(t, aNode)
	bCard := lsdPeerCard(t, bNode)
	lsdAddPeerCardOK(t, aNode, bCard, "acceptor")
	lsdAddPeerCardOK(t, bNode, aCard, "acceptor")
	for _, side := range []struct {
		name string
		node *harness.Node
		peer string
	}{{"A", aNode, lsdAlias("hostB")}, {"B", bNode, lsdAlias("hostA")}} {
		peer := lsdOraclePeer(t, side.node, side.peer)
		if peer == nil || peer.GetRole() != localpb.PeerRole_PEER_ROLE_ACCEPTOR {
			t.Fatalf("%s does not hold %s as a peer with itself as the acceptor", side.name, side.peer)
		}
	}

	b1 := srSession(t, bNode, "b1")
	defer b1.End(t)

	bAddr := lsdAddr(c, "hostB")
	proxyA := c.DialProxy(t, "hostA")
	hold := proxyA.AddRule(harness.DialRule{Targets: []string{bAddr}, Action: "hold"})

	lsdStopBroker(t, aNode)
	startAt := time.Now()
	lsdStartBroker(t, aNode, config)
	opA := lsdOperator(t, aNode)
	defer opA.End(t)
	a1 := srSession(t, aNode, "a1")
	defer a1.End(t)

	// Wait for a held attempt of A's startup dial, release it, and wait for the
	// refusal B sends to close it.
	var held harness.DialConn
	harness.Eventually(t, 90*time.Second, "A holds a startup attempt to B", func() (bool, string) {
		for _, attempt := range lsdProductAttemptsSince(proxyA, bAddr, startAt) {
			if attempt.State == "held" {
				held = attempt
				return true, ""
			}
		}
		return false, "no held attempt yet"
	})
	proxyA.RemoveRule(hold)

	var refusalAt time.Time
	harness.Eventually(t, 10*time.Second, "B's refusal closes A's attempt", func() (bool, string) {
		for _, attempt := range proxyA.Attempts() {
			if attempt.ID != held.ID {
				continue
			}
			if attempt.Outcome == "connected" && attempt.State == "closed" && !attempt.ClosedAt.IsZero() {
				refusalAt = attempt.ClosedAt
				return true, ""
			}
			return false, fmt.Sprintf("attempt is outcome %q state %q", attempt.Outcome, attempt.State)
		}
		return false, "the attempt is gone"
	})

	// Within 2 seconds of the refusal A's list_brokers result and peers broker
	// list output both show B unreachable with the reason. Both reads happen in
	// one poll, each started before the 2-second bound; the terminal command may
	// finish after it, and its output reflects the state it read when it ran.
	deadline := refusalAt.Add(2 * time.Second)
	harness.EventuallyPoll(t, harness.EventTimeout, "list_brokers and peers broker list show B unreachable with the reason within 2 seconds", func(waitDeadline time.Time) (bool, string) {
		if time.Now().After(deadline) {
			t.Fatalf("list_brokers and peers broker list did not show B unreachable within 2 seconds of the refusal")
		}
		out, err := rsListBrokers(t, opA, waitDeadline)
		if err != nil {
			return false, err.Error()
		}
		peer, ok := lsdFindBroker(out, lsdAlias("hostB"))
		if !ok {
			return false, "B is not listed"
		}
		if peer.Reachability != lsdReachUnreachable {
			return false, "reachability is " + peer.Reachability
		}
		if !strings.Contains(peer.StatusDetail, lsdBothAcceptorsReason) {
			return false, fmt.Sprintf("status_detail is %q, want the both-acceptors reason", peer.StatusDetail)
		}
		if time.Now().After(deadline) {
			t.Fatalf("peers broker list did not start within 2 seconds of the refusal")
		}
		res := aNode.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker list exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		header, rows, ok := sdSplitTable(res.Stdout)
		if !ok {
			return false, "peers broker list printed no table:\n" + res.Stdout
		}
		reachAt := sdColumnIndex(header, "REACHABILITY")
		detailAt := sdColumnIndex(header, "DETAIL")
		if reachAt < 0 || detailAt < 0 {
			t.Fatalf("peers broker list has no REACHABILITY or DETAIL column: %v", header)
		}
		row := sdRowByAlias(header, rows, lsdAlias("hostB"))
		if row == nil {
			return false, "peers broker list has no row for " + lsdAlias("hostB") + ":\n" + res.Stdout
		}
		if row[reachAt] != lsdReachUnreachable {
			return false, fmt.Sprintf("peers broker list REACHABILITY is %q, want %q", row[reachAt], lsdReachUnreachable)
		}
		if !strings.Contains(row[detailAt], lsdBothAcceptorsReason) {
			return false, fmt.Sprintf("peers broker list DETAIL is %q, want the both-acceptors reason", row[detailAt])
		}
		return true, ""
	})

	// A send from A to an agent of B fails at once stating that reason.
	sendStart := time.Now()
	send := a1.Call(t, "send_message", map[string]any{"to": "b1@" + lsdAlias("hostB"), "message": srMark("lsd091-")})
	if elapsed := time.Since(sendStart); elapsed > 2*time.Second {
		t.Fatalf("the send took %s to fail, want at once", elapsed)
	}
	send.MustCode(t, "peer_unreachable")
	if !strings.Contains(send.Text, lsdBothAcceptorsReason) {
		t.Fatalf("the send error %q does not state the both-acceptors reason %q", send.Text, lsdBothAcceptorsReason)
	}
}
