//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"sort"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// lsrTwoAddressConfig returns B's configuration advertising its address on the
// shared network at two ports, both hosts inside A's interface network.
func lsrTwoAddressConfig(c *harness.Cluster, bNode string) (first, second, config string) {
	bIP := c.Addr(bNode, "net")
	first = net.JoinHostPort(bIP, lsdPort)
	second = net.JoinHostPort(bIP, "17444")
	config = lsdConfig(lsdDefaultListen, fmt.Sprintf("broker:\n  advertise: %s\n  advertise_extra: [%s]\n",
		yamlString(first), yamlString(second)))
	return first, second, config
}

// lsrPairAcceptorA starts A and B with B advertising two addresses on A's
// network, has B initiate pairing with A (A is the acceptor), and returns the
// two addresses and the nodes.
func lsrPairAcceptorA(t *testing.T, c *harness.Cluster) (aNode, bNode *harness.Node, first, second string) {
	t.Helper()
	aNode, bNode = c.Node("hostA"), c.Node("hostB")
	first, second, configB := lsrTwoAddressConfig(c, "hostB")
	configA := lsdConfig(lsdDefaultListen, "link:\n  reconnect_min: 1s\n")
	lsdStartBrokerEnv(t, aNode, configA, lsdLinkWaitDivisorEnv())
	lsdStartBroker(t, bNode, configB)
	opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)
	key := lsdCreateKey(t, opA)
	lsdConnect(t, opB, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
	lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
	lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
	lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), []string{"direct " + first, "direct " + second})
	return aNode, bNode, first, second
}

// lsrAttemptsFor returns the product attempts to target at or after since.
func lsrAttemptsFor(proxy *harness.DialProxy, target string, since time.Time) []harness.DialConn {
	return lsdProductAttemptsSince(proxy, target, since)
}

// lsrHoldSettle is how long an overlap must last to count attempts as held at
// once. The dial proxy sets an abandoned attempt's ClosedAt when its goroutine
// observes the client's close, which can trail the product's own close: the
// next round, started on the freed slot, can reach the proxy first. A round
// that really is held alongside four others stays held for seconds, until
// link.dial_timeout.
const lsrHoldSettle = time.Second

// lsrPeakHeld returns the greatest number of attempts of attempts held at once
// for at least lsrHoldSettle between from and to. A held attempt starts at its
// At and ends at its ClosedAt, when the proxy observed the product abandon it;
// one not yet closed is held until to. An attempt whose At is before from or
// whose end is after to is clamped to the window.
func lsrPeakHeld(attempts []harness.DialConn, from, to time.Time) int {
	if !to.After(from) {
		return 0
	}
	type event struct {
		at    time.Time
		delta int
	}
	var events []event
	for _, attempt := range attempts {
		// A held attempt has no outcome: the proxy records none while it
		// holds the dial, and an abandoned one keeps the empty outcome. An
		// attempt released from a hold has connected, refused or failed by
		// then and is not counted.
		if attempt.Origin != "product" || attempt.Outcome != "" {
			continue
		}
		start := attempt.At
		end := attempt.ClosedAt
		if end.IsZero() {
			end = to
		}
		if !start.Before(to) || !end.After(from) {
			continue
		}
		if start.Before(from) {
			start = from
		}
		if end.After(to) {
			end = to
		}
		if !end.After(start) {
			continue
		}
		events = append(events, event{start, +1}, event{end, -1})
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].at.Equal(events[j].at) {
			return events[i].delta < events[j].delta
		}
		return events[i].at.Before(events[j].at)
	})
	cur, peak := 0, 0
	var segmentStart time.Time
	for i, e := range events {
		if i > 0 && cur > peak && e.at.Sub(segmentStart) >= lsrHoldSettle {
			peak = cur
		}
		cur += e.delta
		segmentStart = e.at
	}
	return peak
}

// TestREQBrokerPairing087_Startup checks REQ-broker-pairing-087 startup half:
// an acceptor restarted with B stopped under the wait divisor makes at most 3
// attempts to each of B's addresses within 30 seconds and none in the next 60
// seconds, and lists B as waiting; as B's dialer, A's attempts continue after
// the first 3 rounds.
func TestREQBrokerPairing087_Startup(t *testing.T) {
	t.Parallel()

	t.Run("acceptor makes at most 3 attempts per address", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoFlat(2))
		aNode, bNode, first, second := lsrPairAcceptorA(t, c)
		configA := lsdConfig(lsdDefaultListen, "link:\n  reconnect_min: 1s\n")

		lsdStopBroker(t, bNode)
		proxyA := c.DialProxy(t, "hostA")
		lsdStopBroker(t, aNode)
		startAt := time.Now()
		lsdStartBrokerEnv(t, aNode, configA, lsdLinkWaitDivisorEnv())
		opA := lsdOperator(t, aNode)

		// Observe the 30-second startup window and the 60 quiet seconds after.
		until := startAt.Add(90 * time.Second)
		for time.Now().Before(until) {
			for _, target := range []string{first, second} {
				attempts := lsrAttemptsFor(proxyA, target, startAt)
				if len(attempts) > 3 {
					t.Fatalf("A made %d attempts to %s within the startup window, want at most 3: %v", len(attempts), target, attempts)
				}
				for _, attempt := range attempts {
					if attempt.At.After(startAt.Add(30 * time.Second)) {
						t.Fatalf("A attempted %s at %s after its start, in the quiet 60 seconds", target, attempt.At.Sub(startAt))
					}
				}
			}
			time.Sleep(500 * time.Millisecond)
		}
		// The acceptor's three startup rounds are due at its start, about 5
		// seconds and about 20 seconds after it, each trying each address once.
		// B stays stopped, so each address gets exactly one attempt per round
		// and none before its round's earliest due time.
		earliest := []time.Duration{0, 5 * time.Second, 20 * time.Second}
		for _, target := range []string{first, second} {
			attempts := lsrAttemptsFor(proxyA, target, startAt)
			if len(attempts) != 3 {
				t.Fatalf("A made %d attempts to %s, want 3, one per startup round: %v", len(attempts), target, attempts)
			}
			for i, attempt := range attempts {
				if attempt.At.Before(startAt.Add(earliest[i])) {
					t.Fatalf("attempt %d to %s was at %s after A's start, before the earliest due time %s", i+1, target, attempt.At.Sub(startAt), earliest[i])
				}
				if attempt.At.After(startAt.Add(30 * time.Second)) {
					t.Fatalf("A attempted %s at %s after its start, want all within 30 seconds", target, attempt.At.Sub(startAt))
				}
			}
		}
		lsdWaitLinkState(t, harness.EventTimeout, opA, lsdAlias("hostB"), lsdStateWaiting)
	})

	t.Run("dialer continues after the first 3 rounds", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoFlat(2))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		first, second, configB := lsrTwoAddressConfig(c, "hostB")
		configA := lsdConfig(lsdDefaultListen, "link:\n  reconnect_min: 1s\n")
		lsdStartBrokerEnv(t, aNode, configA, lsdLinkWaitDivisorEnv())
		lsdStartBroker(t, bNode, configB)

		// A initiates pairing with B, so A is B's dialer.
		opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
		key := lsdCreateKey(t, opB)
		lsdConnect(t, opA, first, key.Key).MustOK(t)
		lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
		lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
		opA.End(t)
		opB.End(t)

		lsdStopBroker(t, bNode)
		proxyA := c.DialProxy(t, "hostA")
		lsdStopBroker(t, aNode)
		startAt := time.Now()
		lsdStartBrokerEnv(t, aNode, configA, lsdLinkWaitDivisorEnv())

		harness.Eventually(t, 60*time.Second, "A's attempts continue after the first 3 rounds", func() (bool, string) {
			firstN := len(lsrAttemptsFor(proxyA, first, startAt))
			secondN := len(lsrAttemptsFor(proxyA, second, startAt))
			if firstN < 4 || secondN < 4 {
				return false, fmt.Sprintf("%d attempts to %s and %d to %s, want at least 4 to each", firstN, first, secondN, second)
			}
			return true, ""
		})
	})
}

// TestREQBrokerPairing087_Redial checks REQ-broker-pairing-087 redial half:
// under the wait divisor, peers broker connect on the acceptor after its
// startup rounds makes at most 3 further attempts to each address within 30
// seconds and none in the next 60.
func TestREQBrokerPairing087_Redial(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode, first, second := lsrPairAcceptorA(t, c)
	configA := lsdConfig(lsdDefaultListen, "link:\n  reconnect_min: 1s\n")

	lsdStopBroker(t, bNode)
	proxyA := c.DialProxy(t, "hostA")
	lsdStopBroker(t, aNode)
	startAt := time.Now()
	lsdStartBrokerEnv(t, aNode, configA, lsdLinkWaitDivisorEnv())

	// Wait out the acceptor's three startup rounds and their 30-second window.
	if wait := time.Until(startAt.Add(30 * time.Second)); wait > 0 {
		time.Sleep(wait)
	}

	redialStart := time.Now()
	chat := aNode.StartProgram(t, harness.ProgramSpec{
		Path: "/usr/local/bin/peers",
		Args: []string{"broker", "connect", lsdAlias("hostB")},
	})
	// The command waits up to 15 seconds for the link and reports not
	// established; it must finish even while later rounds remain.
	_, _ = chat.Wait(t, 25*time.Second)

	until := redialStart.Add(90 * time.Second)
	for time.Now().Before(until) {
		for _, target := range []string{first, second} {
			attempts := lsrAttemptsFor(proxyA, target, redialStart)
			if len(attempts) > 3 {
				t.Fatalf("A made %d further attempts to %s, want at most 3: %v", len(attempts), target, attempts)
			}
			for _, attempt := range attempts {
				if attempt.At.After(redialStart.Add(30 * time.Second)) {
					t.Fatalf("A attempted %s at %s after the redial, in the quiet 60 seconds", target, attempt.At.Sub(redialStart))
				}
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	for _, target := range []string{first, second} {
		attempts := lsrAttemptsFor(proxyA, target, redialStart)
		if len(attempts) == 0 {
			t.Fatalf("A made no further attempt to %s after peers broker connect", target)
		}
		if len(attempts) > 3 {
			t.Fatalf("A made %d further attempts to %s, want at most 3: %v", len(attempts), target, attempts)
		}
		for _, attempt := range attempts {
			if attempt.At.After(redialStart.Add(30 * time.Second)) {
				t.Fatalf("A attempted %s at %s after the redial, want all within 30 seconds", target, attempt.At.Sub(redialStart))
			}
		}
	}
}

// lsrCountingIgnoresObservationLag checks how lsrPeakHeld treats a handoff
// between rounds. The dial proxy records a held attempt's ClosedAt when its
// goroutine observes the client's close, which can trail the product's own
// close, after the next round's attempt on the freed slot has arrived at the
// proxy. That short boundary overlap is not a fifth round. Five rounds that
// really run at once stay held together for seconds, not milliseconds.
func lsrCountingIgnoresObservationLag(t *testing.T) {
	t.Helper()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	deadline := base.Add(5 * time.Second)
	var handoff []harness.DialConn
	for i := 0; i < 4; i++ {
		handoff = append(handoff, harness.DialConn{
			Origin:   "product",
			At:       base,
			ClosedAt: deadline.Add(10 * time.Millisecond),
		})
	}
	handoff = append(handoff, harness.DialConn{
		Origin:   "product",
		At:       deadline,
		ClosedAt: deadline.Add(5 * time.Second),
	})
	if peak := lsrPeakHeld(handoff, base, deadline.Add(5*time.Second)); peak > 4 {
		t.Fatalf("a handoff overlap of 10ms counted as %d attempts held at once, want at most 4", peak)
	}
	var concurrent []harness.DialConn
	for i := 0; i < 5; i++ {
		concurrent = append(concurrent, harness.DialConn{
			Origin:   "product",
			At:       base,
			ClosedAt: deadline,
		})
	}
	if peak := lsrPeakHeld(concurrent, base, deadline); peak != 5 {
		t.Fatalf("5 attempts held together for 5s counted as %d, want 5", peak)
	}
}

// TestREQBrokerPairing088 checks REQ-broker-pairing-088: at most 4 rounds are
// in progress at once across A's peers, and each peer is attempted within 1
// minute, both at startup and after link loss of the three A dials.
func TestREQBrokerPairing088(t *testing.T) {
	t.Parallel()

	if !t.Run("held count ignores close observation lag", lsrCountingIgnoresObservationLag) {
		t.FailNow()
	}

	t.Run("at most four rounds and each peer within a minute", func(t *testing.T) {
		// REQ-broker-pairing-088's acceptance names seven nodes: A and six peers,
		// each advertising one address on A's network.
		c := harness.Up(t, harness.TopoFlat(7))
		aNode := c.Node("hostA")
		peers := []string{"hostB", "hostC", "hostD", "hostE", "hostF", "hostG"}
		peerNodes := make([]*harness.Node, len(peers))
		config := lsdConfig(lsdDefaultListen)
		configA := lsdConfig(lsdDefaultListen, "link:\n  reconnect_min: 1s\n  dial_timeout: 5s\n")

		lsdStartBroker(t, aNode, configA)
		opA := lsdOperator(t, aNode)
		for i, name := range peers {
			peerNodes[i] = c.Node(name)
			lsdStartBroker(t, peerNodes[i], config)
		}

		// A pairs as initiator with the first three peers and as acceptor with
		// the last three.
		for _, i := range []int{0, 1, 2} {
			op := lsdOperator(t, peerNodes[i])
			key := lsdCreateKey(t, op)
			lsdConnect(t, opA, lsdShownAddress(t, c, peers[i], key.Addresses), key.Key).MustOK(t)
			lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias(peers[i]))
			lsdWaitConnected(t, harness.EventTimeout, op, lsdAlias("hostA"))
			op.End(t)
		}
		for _, i := range []int{3, 4, 5} {
			op := lsdOperator(t, peerNodes[i])
			key := lsdCreateKey(t, opA)
			lsdConnect(t, op, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
			lsdWaitConnected(t, harness.EventTimeout, op, lsdAlias("hostA"))
			lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias(peers[i]))
			op.End(t)
		}
		for _, name := range peers {
			lsdStopBroker(t, c.Node(name))
		}

		proxyA := c.DialProxy(t, "hostA")
		targets := make([]string, 0, len(peers))
		for _, name := range peers {
			targets = append(targets, lsdAddr(c, name))
		}
		hold := proxyA.AddRule(harness.DialRule{Targets: targets, Action: "hold"})

		// Restart A with every attempt held: at no time more than 4 attempts are
		// held, and within 1 minute each of the six peers receives an attempt.
		opA.End(t)
		lsdStopBroker(t, aNode)
		startAt := time.Now()
		lsdStartBroker(t, aNode, configA)
		firstWindowEnd := startAt.Add(time.Minute)
		for time.Now().Before(firstWindowEnd) {
			if peak := lsrPeakHeld(proxyA.Attempts(), startAt, time.Now()); peak > 4 {
				t.Fatalf("A held %d attempts at once at startup, want at most 4", peak)
			}
			time.Sleep(200 * time.Millisecond)
		}
		if peak := lsrPeakHeld(proxyA.Attempts(), startAt, firstWindowEnd); peak > 4 {
			t.Fatalf("A held %d attempts at once at startup, want at most 4", peak)
		}
		for _, target := range targets {
			attempts := lsrAttemptsFor(proxyA, target, startAt)
			if len(attempts) == 0 || attempts[0].At.After(firstWindowEnd) {
				t.Fatalf("peer at %s received no attempt within 1 minute of A's start", target)
			}
		}

		// Start the six Brokers and wait until all six links are established while
		// A's own attempts stay held: the three peers A paired with as initiator
		// are acceptors whose startup dial reaches A, and the other three peers
		// are dialers that reach A.
		for _, peer := range peerNodes {
			lsdStartBroker(t, peer, config)
		}
		for _, name := range peers {
			lsdWaitOracleConnected(t, 2*time.Minute, aNode, lsdAlias(name))
		}
		for _, peer := range peerNodes {
			lsdWaitOracleConnected(t, 30*time.Second, peer, lsdAlias("hostA"))
		}

		// Remove the hold, hold again, and stop the six Brokers at once: at no
		// time more than 4 attempts are held, and each of the three peers A paired
		// with as initiator receives an attempt within 1 minute.
		proxyA.RemoveRule(hold)
		hold2At := time.Now()
		hold2 := proxyA.AddRule(harness.DialRule{Targets: targets, Action: "hold"})
		for _, peer := range peerNodes {
			lsdStopBroker(t, peer)
		}
		secondWindowEnd := hold2At.Add(time.Minute)
		for time.Now().Before(secondWindowEnd) {
			if peak := lsrPeakHeld(proxyA.Attempts(), hold2At, time.Now()); peak > 4 {
				t.Fatalf("A held %d attempts at once after link loss, want at most 4", peak)
			}
			time.Sleep(200 * time.Millisecond)
		}
		if peak := lsrPeakHeld(proxyA.Attempts(), hold2At, secondWindowEnd); peak > 4 {
			t.Fatalf("A held %d attempts at once after link loss, want at most 4", peak)
		}
		for _, i := range []int{0, 1, 2} {
			target := targets[i]
			attempts := lsrAttemptsFor(proxyA, target, hold2At)
			if len(attempts) == 0 || attempts[0].At.After(secondWindowEnd) {
				t.Fatalf("peer at %s received no attempt within 1 minute after link loss", target)
			}
		}
		proxyA.RemoveRule(hold2)
	})
}
