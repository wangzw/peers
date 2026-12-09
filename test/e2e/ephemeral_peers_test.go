//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// epReconnectMin is the dialer's wait during the reconnect grace the ephemeral
// scenarios set, short enough that several dials reach the relay before an
// ephemeral peer is removed, within FastTimers' reconnect_max, and well inside
// the relay's attempt limit.
const epReconnectMin = 200 * time.Millisecond

// epGrace is the shortened link.reconnect_grace every scenario sets on the
// long-running Broker before a link goes down.
const epGrace = 5 * time.Second

// epInterrupt is how long a link stays down while the grace runs.
const epInterrupt = time.Second

// epQuiet is how long the dialer must keep from dialing an ephemeral peer after
// its removal; it is several times the dialer's reconnect wait.
const epQuiet = 4 * time.Second

// TestEphemeralPeers covers the ephemeral peer requirements end to end.
func TestEphemeralPeers(t *testing.T) {
	t.Parallel()

	t.Run("REQ-broker-pairing-066 kept in memory only", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 4, 1)
		hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostC")
		relay.AddUser(t, "alex")
		keyA, _ := relay.IssueKey(t, "alex")
		relay.AddUser(t, "gina")
		keyGina, _ := relay.IssueKey(t, "gina")
		rsWaitKeys(t, relay, 2)

		// A is a long-running Broker that dials G through R; it needs a relay
		// key but registers nowhere.
		configA := harness.ConfigYAML(harness.FastTimers)
		relaysA := harness.RelayEntriesYAML(
			harness.RelayEntry{Name: ebRelayName, Address: relay.Address(), APIKey: keyA, Register: false})
		ebStartBroker(t, hostA, configA, relaysA)
		aop := ebOperator(t, hostA)

		// F is a long-running Broker, so it is not ephemeral.
		ebStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers))
		fop := ebOperator(t, hostD)

		// G is an embedded Broker that registers at R, so A reaches it there.
		g := ebStartReady(t, hostC, ebSpec{
			Name: "g-em",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyGina},
		})
		rsWaitRegistered(t, relay, 1)

		// E is an embedded Broker without a persistence directory, so it
		// declares itself ephemeral; it initiates the pairing.
		e := ebStartReady(t, hostB, ebSpec{Name: "e-em"})

		known := map[string]bool{}
		key := pairCreateKey(t, aop)
		eConnected := pairConnect(t, e, rstDirectAddress(t, key), key.Key)
		ePeer := epIdentify(t, aop, 1, known)
		known[ePeer.Fingerprint] = true
		if !ePeer.Ephemeral {
			t.Fatalf("A did not mark E ephemeral: %+v", ePeer)
		}

		key = pairCreateKey(t, g)
		pairConnect(t, aop, rstRelayAddress(t, key), key.Key)
		gPeer := epIdentify(t, aop, 2, known)
		known[gPeer.Fingerprint] = true
		if !gPeer.Ephemeral {
			t.Fatalf("A did not mark G ephemeral: %+v", gPeer)
		}

		key = pairCreateKey(t, aop)
		pairConnect(t, fop, rstDirectAddress(t, key), key.Key)
		fPeer := epIdentify(t, aop, 3, known)
		if fPeer.Ephemeral {
			t.Fatalf("A marked F ephemeral: %+v", fPeer)
		}
		ebWaitPeerStatus(t, aop, fPeer.Alias, "connected")

		// broker list --json marks the ephemeral peers and equals list_brokers.
		res := hostA.Exec(t, []string{"/usr/local/bin/peers", "broker", "list", "--json"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker list --json exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		listDoc := decodeOneLineJSON[brokerListJSONDoc](t, "peers broker list --json", res.Stdout)
		toolOut, state := ebListBrokers(t, aop)
		if state != "" {
			t.Fatalf("list_brokers: %s", state)
		}
		for _, want := range []struct {
			alias     string
			ephemeral bool
		}{
			{ePeer.Alias, true},
			{gPeer.Alias, true},
			{fPeer.Alias, false},
		} {
			entry, ok := findBrokerOut(listDoc.Brokers, want.alias)
			if !ok {
				t.Fatalf("the document does not list %s: %s", want.alias, res.Stdout)
			}
			if entry.Ephemeral != want.ephemeral {
				t.Errorf("the entry for %s has ephemeral %v, want %v", want.alias, entry.Ephemeral, want.ephemeral)
			}
			toolEntry, ok := findBrokerOut(toolOut.Brokers, want.alias)
			if !ok {
				t.Fatalf("list_brokers does not list %s", want.alias)
			}
			if got, wantJSON := stableBrokerOutJSON(t, entry), stableBrokerOutJSON(t, toolEntry); got != wantJSON {
				t.Errorf("the document entry for %s = %s, want the list_brokers entry %s", want.alias, got, wantJSON)
			}
		}

		// Restarting A drops the ephemeral peers, which exist only in memory,
		// and keeps F, which A stored on its disk.
		hostA.StopBroker(t, syscall.SIGTERM)
		ebStartBroker(t, hostA, configA)
		aop2 := ebOperator(t, hostA)
		fps := ebWaitPeers(t, aop2, 1)
		if fps[0] != fPeer.Fingerprint {
			t.Fatalf("A lists %s after the restart, want F %s", ebShort(fps[0]), ebShort(fPeer.Fingerprint))
		}
		ebWaitPeerStatus(t, aop2, fPeer.Alias, "connected")

		// E keeps initiating to A, which no longer knows it: A refuses the
		// attempt as from a Broker it has not paired with.
		epWaitPeerDetail(t, e, eConnected.Alias, "no longer recognizes this Broker as its peer")
	})

	t.Run("REQ-broker-pairing-067 removed after the grace", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 3, 1)
		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostC")
		relay.AddUser(t, "alex")
		keyA, _ := relay.IssueKey(t, "alex")
		relay.AddUser(t, "gina")
		keyGina, _ := relay.IssueKey(t, "gina")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
			harness.RelayEntry{Name: ebRelayName, Address: relay.Address(), APIKey: keyA, Register: false}))
		aop := ebOperator(t, hostA)
		ebSetConfig(t, aop, "link.reconnect_grace", epGrace.String()).MustOK(t)
		ebSetConfig(t, aop, "link.reconnect_min", epReconnectMin.String()).MustOK(t)

		// G is embedded and registers at R, so A is its dialer.
		g := ebStartReady(t, hostC, ebSpec{
			Name: "g-em",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyGina},
		})
		rsWaitRegistered(t, relay, 1)

		known := map[string]bool{}
		key := pairCreateKey(t, g)
		pairConnect(t, aop, rstRelayAddress(t, key), key.Key)
		gPeer := epIdentify(t, aop, 1, known)
		known[gPeer.Fingerprint] = true
		if !gPeer.Ephemeral {
			t.Fatalf("A did not mark G ephemeral: %+v", gPeer)
		}
		ebWaitRelayed(t, aop, gPeer.Alias, relay.Address())

		// E is embedded and initiates to A, so A is its acceptor.
		e := ebStartReady(t, hostB, ebSpec{Name: "e-em"})
		key = pairCreateKey(t, aop)
		pairConnect(t, e, rstDirectAddress(t, key), key.Key)
		ePeer := epIdentify(t, aop, 2, known)
		if !ePeer.Ephemeral {
			t.Fatalf("A did not mark E ephemeral: %+v", ePeer)
		}
		ebWaitPeerStatus(t, aop, ePeer.Alias, "connected")

		// Interrupt E's link for less than the grace and restore it: A still
		// keeps E once the link returns.
		undo := c.BlockPair(t, "hostA", "hostB")
		time.Sleep(epInterrupt)
		undo()
		ebWaitPeerStatus(t, aop, ePeer.Alias, "connected")

		// Stop both embedded peers: once the grace has passed, A lists neither
		// and stops dialing G through R.
		dialsBefore := epDialCount(t, relay)
		e.StopMCP(t, syscall.SIGTERM)
		g.StopMCP(t, syscall.SIGTERM)
		epWaitPeersAbsent(t, aop, ePeer.Alias, gPeer.Alias)

		dialsAfter := epWaitDialCountStable(t, relay)
		if dialsAfter <= dialsBefore {
			t.Fatalf("A dialed G %d times between stopping it and its removal, want it to keep dialing during the grace",
				dialsAfter-dialsBefore)
		}
		harness.Consistently(t, epQuiet, "A sends no further dials to G after removing it", func() (bool, string) {
			if n := epDialCount(t, relay); n != dialsAfter {
				return false, fmt.Sprintf("A sent %d further dials", n-dialsAfter)
			}
			return true, ""
		})
	})

	t.Run("REQ-broker-pairing-068 marked in both listings", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 3)
		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")

		ebStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))
		aop := ebOperator(t, hostA)

		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers))
		fop := ebOperator(t, hostC)

		// E is in memory, so it declares itself ephemeral; F runs from disk and
		// does not.
		e := ebStartReady(t, hostB, ebSpec{Name: "e-em"})
		key := pairCreateKey(t, aop)
		pairConnect(t, e, rstDirectAddress(t, key), key.Key)
		ePeer := epIdentify(t, aop, 1, map[string]bool{})
		if !ePeer.Ephemeral {
			t.Fatalf("list_brokers marks E ephemeral=%v", ePeer.Ephemeral)
		}

		key = pairCreateKey(t, aop)
		pairConnect(t, fop, rstDirectAddress(t, key), key.Key)
		fPeer := epIdentify(t, aop, 2, map[string]bool{ePeer.Fingerprint: true})
		if fPeer.Ephemeral {
			t.Fatalf("list_brokers marks F ephemeral=%v", fPeer.Ephemeral)
		}

		epWaitBrokerListCell(t, hostA, ePeer.Alias, "yes")
		epWaitBrokerListCell(t, hostA, fPeer.Alias, "no")
	})
}

// epDialCount returns how many dial requests the relay's gateway has read.
func epDialCount(t *testing.T, relay *harness.RelayNode) int {
	t.Helper()
	n, err := rtnDialCount(relay.Gateway())
	if err != nil {
		t.Fatalf("counting the relay's dial requests: %v", err)
	}
	return n
}

// epWaitDialCountStable returns the relay's dial count once two reads
// epReconnectMin apart agree, so a dial still in flight when a peer was removed
// is counted in the baseline rather than inside the quiet window that follows.
func epWaitDialCountStable(t *testing.T, relay *harness.RelayNode) int {
	t.Helper()
	prev := epDialCount(t, relay)
	deadline := time.Now().Add(harness.EventTimeout)
	for {
		time.Sleep(epReconnectMin)
		next := epDialCount(t, relay)
		if next == prev {
			return next
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the relay's dial count did not settle within %s (%d, then %d)", harness.EventTimeout, prev, next)
		}
		prev = next
	}
}

// epPeerByFingerprint returns the list_brokers entry for fingerprint.
func epPeerByFingerprint(out mcpserver.ListBrokersOut, fingerprint string) (mcpserver.BrokerOut, bool) {
	for _, broker := range out.Brokers {
		if broker.Fingerprint == fingerprint {
			return broker, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

// epIdentify waits until the Broker lists want peers and returns the entry of
// the one peer whose fingerprint is not in known.
func epIdentify(t *testing.T, s *harness.Session, want int, known map[string]bool) mcpserver.BrokerOut {
	t.Helper()
	fps := ebWaitPeers(t, s, want)
	var fresh []string
	for _, fp := range fps {
		if !known[fp] {
			fresh = append(fresh, fp)
		}
	}
	if len(fresh) != 1 {
		t.Fatalf("the Broker lists %d new peers among %d, want 1: %v", len(fresh), want, fps)
	}
	out, state := ebListBrokers(t, s)
	if state != "" {
		t.Fatalf("list_brokers: %s", state)
	}
	entry, ok := epPeerByFingerprint(out, fresh[0])
	if !ok {
		t.Fatalf("list_brokers does not list the new peer %s", ebShort(fresh[0]))
	}
	return entry
}

// epWaitPeerDetail waits until list_brokers shows alias with substr in its
// status detail.
func epWaitPeerDetail(t *testing.T, s *harness.Session, alias, substr string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the peer "+alias+" reports "+substr, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		broker, ok := ebPeer(out, alias)
		if !ok {
			return false, "the peer is not listed"
		}
		if !strings.Contains(broker.StatusDetail, substr) {
			return false, "status_detail is " + broker.StatusDetail
		}
		return true, ""
	})
}

// epWaitPeerAbsent waits until list_brokers no longer lists alias.
func epWaitPeerAbsent(t *testing.T, s *harness.Session, alias string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, alias+" is no longer listed", func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		_, ok := ebPeer(out, alias)
		return !ok, "the peer is still listed"
	})
}

// epWaitPeersAbsent waits until list_brokers lists neither of two peers.
func epWaitPeersAbsent(t *testing.T, s *harness.Session, alias, other string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "neither "+alias+" nor "+other+" is listed", func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		if _, ok := ebPeer(out, alias); ok {
			return false, alias + " is still listed"
		}
		if _, ok := ebPeer(out, other); ok {
			return false, other + " is still listed"
		}
		return true, ""
	})
}

// epBrokerListEphemeral runs peers broker list on host and returns alias's
// EPHEMERAL cell, or an error state when the table or the row is missing.
func epBrokerListEphemeral(t *testing.T, host *harness.Node, alias string) (string, string) {
	t.Helper()
	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
	if res.ExitCode != 0 {
		return "", fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
	}
	header, rows, ok := sdSplitTable(res.Stdout)
	if !ok {
		return "", "the output is not a table: " + res.Stdout
	}
	at := sdColumnIndex(header, "EPHEMERAL")
	if at < 0 {
		return "", fmt.Sprintf("the table has no EPHEMERAL column: %v", header)
	}
	row := sdRowByAlias(header, rows, alias)
	if row == nil {
		return "", "no row for " + alias
	}
	return row[at], ""
}

// epWaitBrokerListCell waits until peers broker list shows alias with want in
// its EPHEMERAL cell.
func epWaitBrokerListCell(t *testing.T, host *harness.Node, alias, want string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peers broker list shows "+alias+" ephemeral "+want, func() (bool, string) {
		cell, state := epBrokerListEphemeral(t, host, alias)
		if state != "" {
			return false, state
		}
		return cell == want, "EPHEMERAL is " + cell
	})
}
