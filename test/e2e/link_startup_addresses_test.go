//go:build e2e

package e2e

import (
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// lsdaProductAttemptsSince returns every product dial attempt of proxy whose At
// is not before since.
func lsdaProductAttemptsSince(proxy *harness.DialProxy, since time.Time) []harness.DialConn {
	var out []harness.DialConn
	for _, attempt := range proxy.Attempts() {
		if attempt.Origin == "product" && !attempt.At.Before(since) {
			out = append(out, attempt)
		}
	}
	return out
}

// lsdaAssertOutsideNodeNetworks fails unless ipStr lies outside every IPv4
// interface network of node.
func lsdaAssertOutsideNodeNetworks(t *testing.T, node *harness.Node, ipStr string) {
	t.Helper()
	ip := net.ParseIP(ipStr)
	if ip == nil {
		t.Fatalf("%q is not an IP address", ipStr)
	}
	res := node.Exec(t, []string{"ip", "-4", "-o", "addr", "show"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("ip addr exited %d: %s", res.ExitCode, res.Stderr)
	}
	fields := strings.Fields(res.Stdout)
	for i, field := range fields {
		if field != "inet" || i+1 >= len(fields) {
			continue
		}
		_, cidr, err := net.ParseCIDR(fields[i+1])
		if err != nil {
			continue
		}
		if cidr.Contains(ip) {
			t.Fatalf("%s lies inside the node's interface network %s", ipStr, cidr)
		}
	}
}

// lsdaWaitAttemptAndConnected waits until proxy records an attempt to target
// at or after since, the other side lists the link connected, and both happen
// within bound of since.
func lsdaWaitAttemptAndConnected(t *testing.T, bound time.Duration, since time.Time, proxy *harness.DialProxy, target string, lister *harness.Session, alias string) harness.DialConn {
	t.Helper()
	var found harness.DialConn
	deadline := since.Add(bound)
	harness.Eventually(t, bound+5*time.Second, "an attempt to "+target+" and the established link within "+bound.String(), func() (bool, string) {
		if time.Now().After(deadline) {
			return false, "not observed within " + bound.String()
		}
		attempts := lsdProductAttemptsSince(proxy, target, since)
		if len(attempts) == 0 {
			return false, "no attempt to " + target + " yet"
		}
		out, err := rsListBrokers(t, lister, time.Now().Add(harness.EventTimeout))
		if err != nil {
			return false, err.Error()
		}
		peer, ok := lsdFindBroker(out, alias)
		if !ok {
			return false, alias + " is not listed"
		}
		if peer.Status != lsdStatusConnected {
			return false, alias + " status is " + peer.Status
		}
		found = attempts[0]
		return true, ""
	})
	if found.At.After(deadline) {
		t.Fatalf("the attempt to %s was made at %s after the start, want within %s", target, found.At.Sub(since), bound)
	}
	return found
}

// TestREQBrokerPairing086_DirectA checks REQ-broker-pairing-086 acceptance (a):
// the startup test filters an unreachable private address and dials each
// accepted host kind.
func TestREQBrokerPairing086_DirectA(t *testing.T) {
	t.Parallel()
	runREQBrokerPairing086Direct(t, "a")
}

// TestREQBrokerPairing086_DirectBE checks REQ-broker-pairing-086 acceptances
// (b), (d) and (e): a shared-network address is dialed while an unreachable
// private one is not, the link returns to the last connected address, and the
// recorded pairing or card address is dialed with the state directory removed.
func TestREQBrokerPairing086_DirectBE(t *testing.T) {
	t.Parallel()
	runREQBrokerPairing086Direct(t, "be")
}

// runREQBrokerPairing086Direct runs the direct cases of REQ-broker-pairing-086
// that cases selects.
func runREQBrokerPairing086Direct(t *testing.T, cases string) {
	t.Helper()

	if cases == "a" {
		t.Run("(a) startup test filters a private address and dials each host kind", func(t *testing.T) {
			t.Parallel()
			c := harness.Up(t, harness.TopoFlat(2))
			aNode, bNode := c.Node("hostA"), c.Node("hostB")
			// B listens on every address with no default route, so it advertises no
			// address while it pairs with A.
			c.SetNetView(t, "hostB", harness.NetView{})
			config := lsdConfig(lsdDefaultListen)
			lsdStartBrokerEnv(t, aNode, config, lsdLinkWaitDivisorEnv())
			lsdStartBroker(t, bNode, config)
			opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
			defer opB.End(t)

			key := lsdCreateKey(t, opA)
			lsdConnect(t, opB, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
			lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
			lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
			lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), nil)

			bIP := c.Addr("hostB", "net")
			bAddr := lsdaHostPort(bIP)
			aAddr := lsdAddr(c, "hostA")
			if !c.TCPReachable(t, "hostA", bAddr, time.Second) {
				t.Fatalf("hostA cannot reach B's listener at %s", bAddr)
			}
			privateIP := "10.0.0.1"
			lsdaAssertOutsideNodeNetworks(t, aNode, privateIP)
			privateAddr := lsdaHostPort(privateIP)

			// While the link is up, B advertises only the private address, which A
			// keeps as B's only address.
			lsdSetConfig(t, opB, "broker.advertise", privateAddr)
			lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), []string{"direct " + privateAddr})

			proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")
			proxyA.SetHosts(map[string]string{
				"b.example.test": bIP,
				"b.local":        bIP,
				"b":              bIP,
				"203.0.113.20":   bIP,
			})
			refuseB := proxyB.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "refuse"})

			// Restart A; B's attempts to A are refused and A holds only the
			// unreachable private address of B, which the startup test rejects.
			opA.End(t)
			lsdStopBroker(t, aNode)
			restartAt := time.Now()
			lsdStartBrokerEnv(t, aNode, config, lsdLinkWaitDivisorEnv())
			opA = lsdOperator(t, aNode)

			observeUntil := restartAt.Add(30 * time.Second)
			for time.Now().Before(observeUntil) {
				if attempts := lsdaProductAttemptsSince(proxyA, restartAt); len(attempts) != 0 {
					t.Fatalf("A attempted B within 30 seconds of its start: %+v", attempts)
				}
				time.Sleep(500 * time.Millisecond)
			}
			if attempts := lsdaProductAttemptsSince(proxyA, restartAt); len(attempts) != 0 {
				t.Fatalf("A attempted B within 30 seconds of its start: %+v", attempts)
			}
			// The acceptor's three startup rounds have ended by 30 seconds under
			// the divisor, and it lists B as waiting.
			lsdWaitLinkState(t, harness.EventTimeout, opA, lsdAlias("hostB"), lsdStateWaiting)

			hosts := []string{"b.example.test", "b.local", "b", "203.0.113.20"}
			for i, host := range hosts {
				hostAddr := lsdaHostPort(host)
				// Let B's attempts to A through until the link is up.
				proxyB.RemoveRule(refuseB)
				harness.EventuallyPoll(t, 2*time.Minute, "the link is up before changing B's list", func(deadline time.Time) (bool, string) {
					out, err := rsListBrokers(t, opB, deadline)
					if err != nil {
						return false, err.Error()
					}
					peer, ok := lsdFindBroker(out, lsdAlias("hostA"))
					if !ok || peer.Status != lsdStatusConnected {
						return false, "B does not list A connected yet"
					}
					out, err = rsListBrokers(t, opA, deadline)
					if err != nil {
						return false, err.Error()
					}
					peer, ok = lsdFindBroker(out, lsdAlias("hostB"))
					if !ok || peer.Status != lsdStatusConnected {
						return false, "A does not list B connected yet"
					}
					return true, ""
				})

				// While the link is up, B's list becomes only H:17443.
				lsdSetConfig(t, opB, "broker.advertise", hostAddr)
				lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), []string{"direct " + hostAddr})

				// Refuse B's attempts to A again, together with A's attempts to the
				// hosts used before.
				refuseB = proxyB.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "refuse"})
				if i > 0 {
					targets := make([]string, 0, i)
					for _, prev := range hosts[:i] {
						targets = append(targets, lsdaHostPort(prev))
					}
					proxyA.AddRule(harness.DialRule{Targets: targets, Action: "refuse"})
				}

				// Restart A: within 10 seconds A attempts H:17443 and the link is
				// established.
				opA.End(t)
				lsdStopBroker(t, aNode)
				iterStart := time.Now()
				lsdStartBrokerEnv(t, aNode, config, lsdLinkWaitDivisorEnv())
				lsdaWaitAttemptAndConnected(t, lsdStartBound, iterStart, proxyA, hostAddr, opB, lsdAlias("hostA"))
				conn := lsdWaitOpenLink(t, 5*time.Second, proxyA, hostAddr, "")
				if conn.At.After(iterStart.Add(lsdStartBound)) {
					t.Fatalf("A's connection to %s was dialed at %s after its start, want within 10 seconds", hostAddr, conn.At.Sub(iterStart))
				}
				lsdAssertNoOpenLink(t, proxyB, aAddr, "")
				opA = lsdOperator(t, aNode)
			}
		})
	}

	if cases == "be" {
		t.Run("(b) shared-network address is dialed and private address is not", func(t *testing.T) {
			t.Parallel()
			c := harness.Up(t, harness.TopoFlat(2))
			aNode, bNode := c.Node("hostA"), c.Node("hostB")
			c.SetNetView(t, "hostB", harness.NetView{})
			config := lsdConfig(lsdDefaultListen)
			lsdStartBrokerEnv(t, aNode, config, lsdLinkWaitDivisorEnv())
			lsdStartBroker(t, bNode, config)
			opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)

			key := lsdCreateKey(t, opA)
			lsdConnect(t, opB, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
			lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
			lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))

			bIP := c.Addr("hostB", "net")
			bAddr := lsdaHostPort(bIP)
			privateIP := "10.0.0.1"
			lsdaAssertOutsideNodeNetworks(t, aNode, privateIP)
			privateAddr := lsdaHostPort(privateIP)

			// While the link is up, B advertises both the private address and its
			// shared-network address.
			lsdSetConfig(t, opB, "broker.advertise", privateAddr)
			lsdSetConfig(t, opB, "broker.advertise_extra", "["+bIP+"]")
			lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), []string{"direct " + privateAddr, "direct " + bAddr})

			opA.End(t)
			opB.End(t)
			lsdStopBroker(t, bNode)
			lsdStopBroker(t, aNode)
			proxyA := c.DialProxy(t, "hostA")
			restartAt := time.Now()
			lsdStartBrokerEnv(t, aNode, config, lsdLinkWaitDivisorEnv())

			deadline := restartAt.Add(30 * time.Second)
			for time.Now().Before(deadline) {
				if attempts := lsdProductAttemptsSince(proxyA, privateAddr, restartAt); len(attempts) != 0 {
					t.Fatalf("A attempted the 10.0.0.0/8 address within 30 seconds: %+v", attempts)
				}
				time.Sleep(250 * time.Millisecond)
			}
			if attempts := lsdProductAttemptsSince(proxyA, privateAddr, restartAt); len(attempts) != 0 {
				t.Fatalf("A attempted the 10.0.0.0/8 address within 30 seconds: %+v", attempts)
			}
			shared := lsdProductAttemptsSince(proxyA, bAddr, restartAt)
			if len(shared) == 0 {
				t.Fatalf("A recorded no attempt to the shared-network address %s within 30 seconds", bAddr)
			}
			for _, attempt := range shared {
				if attempt.At.After(restartAt.Add(30 * time.Second)) {
					t.Fatalf("A's attempt to %s was at %s after the 30-second window", bAddr, attempt.At.Sub(restartAt))
				}
			}
		})

		t.Run("(d) restart dials the last connected address", func(t *testing.T) {
			t.Parallel()
			c := harness.Up(t, harness.TopoFlat(2))
			aNode, bNode := c.Node("hostA"), c.Node("hostB")
			c.SetNetView(t, "hostB", harness.NetView{})
			config := lsdConfig(lsdDefaultListen)
			lsdStartBroker(t, aNode, config)
			lsdStartBroker(t, bNode, config)

			bIP := c.Addr("hostB", "net")
			proxyA := c.DialProxy(t, "hostA")
			proxyA.SetHosts(map[string]string{
				"10.9.9.9": bIP,
				"10.9.9.8": bIP,
			})
			oldAddr := "10.9.9.9:17443"
			newAddr := "10.9.9.8:17443"

			opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
			defer opB.End(t)
			keyB := lsdCreateKey(t, opB)
			lsdConnect(t, opA, oldAddr, keyB.Key).MustOK(t)
			lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
			lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
			// B advertised no address while A initiated pairing with it.
			lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), nil)

			// While the link is up, B's list becomes only 10.9.9.8:17443.
			lsdSetConfig(t, opB, "broker.advertise", newAddr)
			lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), []string{"direct " + newAddr})

			// Refuse A's attempts to the old address and reset the link: A's next
			// link is opened at the new address.
			proxyA.AddRule(harness.DialRule{Targets: []string{oldAddr}, Action: "refuse"})
			c.ResetConnsTo(t, "hostA", oldAddr)
			lsdWaitOpenLink(t, harness.EventTimeout, proxyA, newAddr, "")
			lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
			lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
			if conns := lsdOpenLinkConns(proxyA, oldAddr, ""); len(conns) != 0 {
				t.Fatalf("A holds an open connection to the old address %s: %+v", oldAddr, conns)
			}

			// Restart A with its state directory kept: within 10 seconds A dials
			// the last connected address and links.
			opA.End(t)
			lsdStopBroker(t, aNode)
			restartAt := time.Now()
			lsdStartBroker(t, aNode, config)
			lsdaWaitAttemptAndConnected(t, lsdStartBound, restartAt, proxyA, newAddr, opB, lsdAlias("hostA"))
			conn := lsdWaitOpenLink(t, 5*time.Second, proxyA, newAddr, "")
			if conn.At.After(restartAt.Add(lsdStartBound)) {
				t.Fatalf("A's connection to %s was dialed at %s after its start, want within 10 seconds", newAddr, conn.At.Sub(restartAt))
			}
		})

		t.Run("(e) recorded address is dialed with the state directory removed", func(t *testing.T) {
			t.Parallel()

			t.Run("pairing address", func(t *testing.T) {
				t.Parallel()
				c := harness.Up(t, harness.TopoFlat(2))
				aNode, bNode := c.Node("hostA"), c.Node("hostB")
				c.SetNetView(t, "hostB", harness.NetView{})
				config := lsdConfig(lsdDefaultListen)
				lsdStartBroker(t, aNode, config)
				lsdStartBroker(t, bNode, config)

				bIP := c.Addr("hostB", "net")
				proxyA := c.DialProxy(t, "hostA")
				proxyA.SetHosts(map[string]string{"10.9.9.9": bIP})
				addr := "10.9.9.9:17443"

				opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
				defer opB.End(t)
				key := lsdCreateKey(t, opB)
				lsdConnect(t, opA, addr, key.Key).MustOK(t)
				lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
				lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))

				opA.End(t)
				lsdStopBroker(t, aNode)
				if res := aNode.Exec(t, []string{"rm", "-rf", "/home/peer/.peers/state"}, nil); res.ExitCode != 0 {
					t.Fatalf("removing A's state directory exited %d: %s", res.ExitCode, res.Stderr)
				}
				startAt := time.Now()
				lsdStartBroker(t, aNode, config)
				lsdaWaitAttemptAndConnected(t, lsdStartBound, startAt, proxyA, addr, opB, lsdAlias("hostA"))
				conn := lsdWaitOpenLink(t, 5*time.Second, proxyA, addr, "")
				if conn.At.After(startAt.Add(lsdStartBound)) {
					t.Fatalf("A's connection to %s was dialed at %s after its start, want within 10 seconds", addr, conn.At.Sub(startAt))
				}
			})

			t.Run("card address with this side as dialer", func(t *testing.T) {
				t.Parallel()
				c := harness.Up(t, harness.TopoFlat(2))
				aNode, bNode := c.Node("hostA"), c.Node("hostB")
				configA := lsdConfig(lsdDefaultListen)
				configB := lsdConfig(lsdDefaultListen, "broker:\n  advertise: \"10.9.9.9:17443\"\n")
				lsdStartBroker(t, aNode, configA)
				lsdStartBroker(t, bNode, configB)

				bIP := c.Addr("hostB", "net")
				proxyA := c.DialProxy(t, "hostA")
				proxyA.SetHosts(map[string]string{"10.9.9.9": bIP})
				addr := "10.9.9.9:17443"

				opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
				aCard := lsdPeerCard(t, aNode)
				bCard := lsdPeerCard(t, bNode)
				lsdAddPeerCardOK(t, bNode, aCard, "acceptor")
				lsdAddPeerCardOK(t, aNode, bCard, "dialer")
				lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))
				lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))

				opA.End(t)
				lsdStopBroker(t, aNode)
				if res := aNode.Exec(t, []string{"rm", "-rf", "/home/peer/.peers/state"}, nil); res.ExitCode != 0 {
					t.Fatalf("removing A's state directory exited %d: %s", res.ExitCode, res.Stderr)
				}
				startAt := time.Now()
				lsdStartBroker(t, aNode, configA)
				lsdaWaitAttemptAndConnected(t, lsdStartBound, startAt, proxyA, addr, opB, lsdAlias("hostA"))
				conn := lsdWaitOpenLink(t, 5*time.Second, proxyA, addr, "")
				if conn.At.After(startAt.Add(lsdStartBound)) {
					t.Fatalf("A's connection to %s was dialed at %s after its start, want within 10 seconds", addr, conn.At.Sub(startAt))
				}
			})

			t.Run("card address with this side as acceptor", func(t *testing.T) {
				t.Parallel()
				c := harness.Up(t, harness.TopoFlat(2))
				aNode, bNode := c.Node("hostA"), c.Node("hostB")
				configA := lsdConfig(lsdDefaultListen)
				configB := lsdConfig(lsdDefaultListen, "broker:\n  advertise: \"10.9.9.9:17443\"\n")
				lsdStartBroker(t, aNode, configA)
				lsdStartBroker(t, bNode, configB)

				bIP := c.Addr("hostB", "net")
				aAddr := lsdAddr(c, "hostA")
				proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")
				proxyA.SetHosts(map[string]string{"10.9.9.9": bIP})
				proxyB.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "refuse"})
				addr := "10.9.9.9:17443"

				opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
				aCard := lsdPeerCard(t, aNode)
				bCard := lsdPeerCard(t, bNode)
				lsdAddPeerCardOK(t, aNode, bCard, "acceptor")
				lsdAddPeerCardOK(t, bNode, aCard, "dialer")
				opA.End(t)
				lsdStopBroker(t, aNode)
				if res := aNode.Exec(t, []string{"rm", "-rf", "/home/peer/.peers/state"}, nil); res.ExitCode != 0 {
					t.Fatalf("removing A's state directory exited %d: %s", res.ExitCode, res.Stderr)
				}
				startAt := time.Now()
				lsdStartBroker(t, aNode, configA)
				lsdaWaitAttemptAndConnected(t, lsdStartBound, startAt, proxyA, addr, opB, lsdAlias("hostA"))
				conn := lsdWaitOpenLink(t, 5*time.Second, proxyA, addr, "")
				if conn.At.After(startAt.Add(lsdStartBound)) {
					t.Fatalf("A's connection to %s was dialed at %s after its start, want within 10 seconds", addr, conn.At.Sub(startAt))
				}
				lsdAssertNoOpenLink(t, proxyB, aAddr, "")
			})
		})
	}
}

// TestREQBrokerPairing086_Relay checks REQ-broker-pairing-086 acceptance (c):
// a dialer with no relay entry for the peer's relay makes no attempt and does
// not stop, and adding the entry with peers relay add links through the relay
// within 10 seconds.
func TestREQBrokerPairing086_Relay(t *testing.T) {
	t.Parallel()
	const relayName = "r"
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := lsdStartRelay(t, c, "hostA", "hostB")
	keyA := lsdRelayKey(t, relay, "alice")
	keyB := lsdRelayKey(t, relay, "bob")
	rsWaitKeys(t, relay, 2)

	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	configA := lsdConfig("")
	configB := lsdConfig("")
	relaysA := harness.RelayEntriesYAML(relay.Entry(relayName, keyA, true))
	relaysB := harness.RelayEntriesYAML(relay.Entry(relayName, keyB, false))
	lsdStartBroker(t, aNode, configA, relaysA)
	lsdStartBroker(t, bNode, configB, relaysB)
	opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
	defer opA.End(t)
	rsWaitState(t, opA, relayName, "registered")

	key := lsdCreateKey(t, opA)
	lsdConnect(t, opB, rstRelayAddress(t, key), key.Key).MustOK(t)
	lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
	lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))

	// Remove B's relay entry so B has none for R at its restart.
	if res := bNode.Exec(t, []string{"/usr/local/bin/peers", "relay", "remove", relayName}, nil); res.ExitCode != 0 {
		t.Fatalf("peers relay remove exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	opB.End(t)
	lsdStopBroker(t, bNode)
	proxyB := c.DialProxy(t, "hostB")
	restartAt := time.Now()
	lsdStartBroker(t, bNode, configB)
	opB = lsdOperator(t, bNode)

	// No attempt of B within 30 seconds, and B does not list A as stopped.
	until := restartAt.Add(30 * time.Second)
	for time.Now().Before(until) {
		if attempts := lsdaProductAttemptsSince(proxyB, restartAt); len(attempts) != 0 {
			t.Fatalf("B attempted a dial within 30 seconds of its restart: %+v", attempts)
		}
		if state := lsdaPeerLinkState(t, opB, lsdAlias("hostA")); state == lsdStateStopped {
			t.Fatal("B lists A as stopped within 30 seconds of its restart")
		}
		time.Sleep(500 * time.Millisecond)
	}
	if attempts := lsdaProductAttemptsSince(proxyB, restartAt); len(attempts) != 0 {
		t.Fatalf("B attempted a dial within 30 seconds of its restart: %+v", attempts)
	}
	if state := lsdaPeerLinkState(t, opB, lsdAlias("hostA")); state == lsdStateStopped {
		t.Fatal("B lists A as stopped within 30 seconds of its restart")
	}

	// Add the relay entry for R on B with peers relay add: within 10 seconds
	// B's attempt reaches A through R and the link is established.
	keyPath := filepath.Join(bNode.AccountHome(), "relay.key")
	lsdWriteKeyFile(t, bNode, keyPath, keyB)
	addStart := time.Now()
	res := bNode.ExecTimeout(t, []string{"/usr/local/bin/peers", "relay", "add", relayName,
		"--address", relay.Address(), "--key-file", keyPath}, nil, 60*time.Second)
	if res.ExitCode != 0 {
		t.Fatalf("peers relay add exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	openBound := time.Until(addStart.Add(lsdStartBound))
	if openBound < 0 {
		t.Fatalf("peers relay add took %s, past the 10-second bound", time.Since(addStart))
	}
	conn := lsdWaitOpenLink(t, openBound+time.Second, proxyB, relay.Address(), lsdRelayDataPurpose)
	if conn.At.Sub(addStart) > lsdStartBound {
		t.Fatalf("B's relayed attempt was dialed at %s after peers relay add began, want within 10 seconds", conn.At.Sub(addStart))
	}
	deadline := addStart.Add(lsdStartBound)
	harness.Eventually(t, lsdStartBound+5*time.Second, "the link is established through R within 10 seconds", func() (bool, string) {
		if time.Now().After(deadline) {
			return false, "not established within 10 seconds"
		}
		peer := lsdOraclePeer(t, bNode, lsdAlias("hostA"))
		if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, "B does not list A connected yet"
		}
		peer = lsdOraclePeer(t, aNode, lsdAlias("hostB"))
		if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, "A does not list B connected yet"
		}
		return true, ""
	})
	opB.End(t)
	lsdStopBroker(t, bNode)
	lsdAssertRelayedOpener(t, relay, addStart, "bob", "alice")
}

// TestREQBrokerPairing094 checks REQ-broker-pairing-094: under the wait
// divisor the acceptor starts its three startup-dial rounds at the
// acceptance's divided times, the third round establishes the link after the
// dialer starts 14 seconds later, and the dialer's refused attempts do not
// establish it.
func TestREQBrokerPairing094(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	configA := lsdConfig(lsdDefaultListen)
	configB := lsdConfig(lsdDefaultListen)
	lsdStartBrokerEnv(t, aNode, configA, lsdLinkWaitDivisorEnv())
	lsdStartBroker(t, bNode, configB)

	opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
	key := lsdCreateKey(t, opA)
	lsdConnect(t, opB, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
	lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
	lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))

	aAddr := lsdAddr(c, "hostA")
	bAddr := lsdAddr(c, "hostB")
	lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), []string{"direct " + bAddr})

	opA.End(t)
	opB.End(t)
	lsdStopBroker(t, aNode)
	lsdStopBroker(t, bNode)
	proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")
	proxyB.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "refuse"})

	aStart := time.Now()
	lsdStartBrokerEnv(t, aNode, configA, lsdLinkWaitDivisorEnv())
	if wait := time.Until(aStart.Add(14 * time.Second)); wait > 0 {
		time.Sleep(wait)
	}
	lsdStartBroker(t, bNode, configB)

	harness.Eventually(t, 60*time.Second, "A's third attempt establishes the link", func() (bool, string) {
		peerA := lsdOraclePeer(t, aNode, lsdAlias("hostB"))
		peerB := lsdOraclePeer(t, bNode, lsdAlias("hostA"))
		if peerA == nil || peerA.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, "A does not list B connected yet"
		}
		if peerB == nil || peerB.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, "B does not list A connected yet"
		}
		return true, ""
	})

	attempts := lsdProductAttemptsSince(proxyA, bAddr, aStart)
	if len(attempts) != 3 {
		t.Fatalf("A made %d attempts to %s, want 3: %v", len(attempts), bAddr, attempts)
	}
	if d := attempts[0].At.Sub(aStart); d < 0 || d > lsdStartBound {
		t.Fatalf("the first attempt was %s after A's start, want within 10 seconds", d)
	}
	d2 := attempts[1].At.Sub(attempts[0].At)
	if d2 < 4*time.Second || d2 > 8*time.Second {
		t.Fatalf("the second attempt was %s after the first, want between 4 and 8 seconds", d2)
	}
	d3 := attempts[2].At.Sub(attempts[0].At)
	if d3 < 19*time.Second || d3 > 23*time.Second {
		t.Fatalf("the third attempt was %s after the first, want between 19 and 23 seconds", d3)
	}
	if attempts[2].Outcome != lsdStatusConnected || attempts[2].State != "open" {
		t.Fatalf("the third attempt is Outcome %q State %q, want connected and open", attempts[2].Outcome, attempts[2].State)
	}
}

// lsdaPeerLinkState returns the link_state of alias in list_brokers on s.
func lsdaPeerLinkState(t *testing.T, s *harness.Session, alias string) string {
	t.Helper()
	out := lsdListBrokers(t, s)
	peer, ok := lsdFindBroker(out, alias)
	if !ok {
		t.Fatalf("list_brokers does not list %s", alias)
	}
	return peer.LinkState
}

// lsdaHostPort returns host at the default Broker port.
func lsdaHostPort(host string) string {
	return net.JoinHostPort(host, lsdPort)
}
