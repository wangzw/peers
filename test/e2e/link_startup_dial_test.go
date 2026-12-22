//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// lsdPort is the default Broker port in the container topologies.
	lsdPort = "17443"

	// lsdDefaultListen is the default listen address of a Broker in the
	// container image.
	lsdDefaultListen = ":17443"

	// lsdStartBound is the ten seconds the startup-dial requirements allow
	// from a Broker's or a session's start to the link.
	lsdStartBound = 10 * time.Second

	// lsdGrace and lsdRedialFor are the link timers the unchanged acceptances
	// of REQ-relay-136 and REQ-file-transfer-121 name.
	lsdGrace     = 20 * time.Second
	lsdRedialFor = time.Minute

	// lsd085Grace and lsd085RedialFor are the link timers
	// REQ-broker-pairing-085's acceptance names.
	lsd085Grace     = 10 * time.Second
	lsd085RedialFor = 20 * time.Second

	// lsdLinkWaitDivisor is the test build's wait divisor the acceptances set
	// on the Brokers whose startup and redial rounds they time.
	lsdLinkWaitDivisor = 6

	// lsdRelayDataPurpose is the dial proxy purpose of a relayed data
	// connection, which carries a relayed link or a file-transfer connection.
	lsdRelayDataPurpose = "relay-data"

	// The link_state, status and reachability words of list_brokers.
	lsdStateWaiting     = "waiting"
	lsdStateEstablished = "established"
	lsdStateStopped     = "stopped"
	lsdStatusConnected  = "connected"
	lsdReachUnreachable = "unreachable"

	// lsdBothAcceptorsReason is the reason text of a pair whose two Brokers
	// both consider themselves the acceptor.
	lsdBothAcceptorsReason = "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles"

	// lsdRefusedListText is the status detail of a peer whose advertised
	// address list exceeded the caps.
	lsdRefusedListText = "the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted"
)

// lsdAlias returns the default alias of the user Broker on node: the hostname
// segment and the account name peer.
func lsdAlias(node string) string { return node + ".peer" }

// lsdAddr returns node's address on the shared network at the default port.
func lsdAddr(c *harness.Cluster, node string) string {
	return net.JoinHostPort(c.Addr(node, "net"), lsdPort)
}

// lsdConfig returns a configuration for a Broker listening at listen with the
// given YAML fragments merged after it.
func lsdConfig(listen string, parts ...string) string {
	base := "broker:\n  listen: " + yamlString(listen) + "\n"
	return harness.ConfigYAML(append([]string{base}, parts...)...)
}

// lsdTimersYAML returns the link timer fragment an acceptance names.
func lsdTimersYAML(grace, redialFor time.Duration) string {
	var b strings.Builder
	b.WriteString("link:\n")
	if grace > 0 {
		fmt.Fprintf(&b, "  reconnect_grace: %s\n", grace)
	}
	if redialFor > 0 {
		fmt.Fprintf(&b, "  redial_for: %s\n", redialFor)
	}
	return b.String()
}

// lsdLinkWaitDivisorEnv returns a fresh environment that divides node's link
// wait times by lsdLinkWaitDivisor in a test build.
func lsdLinkWaitDivisorEnv() map[string]string {
	return map[string]string{"PEERS_TEST_LINK_WAIT_DIVISOR": fmt.Sprint(lsdLinkWaitDivisor)}
}

// lsdStartBroker starts a Broker on node with config and the relay entries
// file text relays, and fails the test when it does not start.
func lsdStartBroker(t *testing.T, node *harness.Node, config string, relays ...string) harness.BrokerStart {
	t.Helper()
	return lsdStartBrokerEnv(t, node, config, nil, relays...)
}

// lsdStartBrokerEnv is lsdStartBroker with env added to the Broker's
// environment.
func lsdStartBrokerEnv(t *testing.T, node *harness.Node, config string, env map[string]string, relays ...string) harness.BrokerStart {
	t.Helper()
	start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, Env: env, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start
}

// lsdStopBroker stops node's Broker with SIGTERM and requires a clean exit.
func lsdStopBroker(t *testing.T, node *harness.Node) {
	t.Helper()
	if code := node.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping the Broker exited %d, want 0", code)
	}
}

// lsdOperator starts an operator session on node without an inbox socket and
// waits until its MCP server is connected to the Broker.
func lsdOperator(t *testing.T, node *harness.Node) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

// lsdCreateKey creates a one-time pairing key through an operator session.
func lsdCreateKey(t *testing.T, op *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := op.Call(t, "create_pairing_key", map[string]any{})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

// lsdConnect calls connect_broker with address and key.
func lsdConnect(t *testing.T, op *harness.Session, address, key string) harness.Result {
	t.Helper()
	return op.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
}

// lsdShownAddress returns the shown address of a pairing key that names node's
// address on net at the default port, or the first shown address otherwise.
func lsdShownAddress(t *testing.T, c *harness.Cluster, node string, shown []string) string {
	t.Helper()
	want := lsdAddr(c, node)
	for _, address := range shown {
		if address == want {
			return address
		}
	}
	if len(shown) > 0 {
		return shown[0]
	}
	t.Fatalf("create_pairing_key on %s returned no shown address", node)
	return ""
}

// lsdSetConfig sets a configuration key on a session's Broker.
func lsdSetConfig(t *testing.T, s *harness.Session, key, value string) {
	t.Helper()
	s.Call(t, "set_config", map[string]any{"key": key, "value": value}).MustOK(t)
}

// lsdFindBroker returns alias's entry in a list_brokers result.
func lsdFindBroker(out mcpserver.ListBrokersOut, alias string) (mcpserver.BrokerOut, bool) {
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

// lsdListBrokers calls list_brokers on s.
func lsdListBrokers(t *testing.T, s *harness.Session) mcpserver.ListBrokersOut {
	t.Helper()
	r := s.Call(t, "list_brokers", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_brokers: %v", err)
	}
	return out
}

// lsdWaitPeer waits until list_brokers on s lists alias and check accepts its
// entry, and returns the accepted entry.
func lsdWaitPeer(t *testing.T, bound time.Duration, s *harness.Session, alias, what string, check func(mcpserver.BrokerOut) (bool, string)) mcpserver.BrokerOut {
	t.Helper()
	var got mcpserver.BrokerOut
	harness.EventuallyPoll(t, bound, what, func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, s, deadline)
		if err != nil {
			return false, err.Error()
		}
		peer, ok := lsdFindBroker(out, alias)
		if !ok {
			return false, alias + " is not listed"
		}
		ok, state := check(peer)
		if !ok {
			return false, state
		}
		got = peer
		return true, ""
	})
	return got
}

// lsdWaitConnected waits until list_brokers on s shows alias connected.
func lsdWaitConnected(t *testing.T, bound time.Duration, s *harness.Session, alias string) mcpserver.BrokerOut {
	t.Helper()
	return lsdWaitPeer(t, bound, s, alias, "the link to "+alias+" is connected", func(peer mcpserver.BrokerOut) (bool, string) {
		return peer.Status == lsdStatusConnected, fmt.Sprintf("status is %q", peer.Status)
	})
}

// lsdAssertTerminalLinkState runs peers broker list on node and requires the
// LINK column of alias's row to equal linkState.
func lsdAssertTerminalLinkState(t *testing.T, node *harness.Node, alias, linkState string) {
	t.Helper()
	res := node.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers broker list exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	header, rows, ok := sdSplitTable(res.Stdout)
	if !ok {
		t.Fatalf("peers broker list output is not a table:\n%s", res.Stdout)
	}
	linkAt := sdColumnIndex(header, "LINK")
	if linkAt < 0 {
		t.Fatalf("peers broker list has no LINK column: %v", header)
	}
	row := sdRowByAlias(header, rows, alias)
	if row == nil {
		t.Fatalf("peers broker list has no row for %s:\n%s", alias, res.Stdout)
	}
	if row[linkAt] != linkState {
		t.Fatalf("peers broker list LINK for %s is %q, want %q:\n%s", alias, row[linkAt], linkState, res.Stdout)
	}
}

// lsdWaitLinkState waits until list_brokers on s shows alias in link state
// want.
func lsdWaitLinkState(t *testing.T, bound time.Duration, s *harness.Session, alias, want string) mcpserver.BrokerOut {
	t.Helper()
	return lsdWaitPeer(t, bound, s, alias, "the link to "+alias+" is "+want, func(peer mcpserver.BrokerOut) (bool, string) {
		return peer.LinkState == want, fmt.Sprintf("link_state is %q, want %q", peer.LinkState, want)
	})
}

// lsdWaitAdvertised waits until list_brokers on s shows alias with exactly the
// advertised address list want, each item written "kind addr".
func lsdWaitAdvertised(t *testing.T, bound time.Duration, s *harness.Session, alias string, want []string) mcpserver.BrokerOut {
	t.Helper()
	wantSet := append([]string(nil), want...)
	return lsdWaitPeer(t, bound, s, alias, "the advertised address list of "+alias, func(peer mcpserver.BrokerOut) (bool, string) {
		got := make([]string, 0, len(peer.Addresses))
		for _, address := range peer.Addresses {
			got = append(got, address.Kind+" "+address.Addr)
		}
		if len(got) != len(wantSet) {
			return false, fmt.Sprintf("advertised addresses are %v, want %v", got, wantSet)
		}
		for i := range got {
			found := false
			for _, w := range wantSet {
				if got[i] == w {
					found = true
					break
				}
			}
			if !found {
				return false, fmt.Sprintf("advertised addresses are %v, want %v", got, wantSet)
			}
		}
		return true, ""
	})
}

// lsdOraclePeer returns alias's entry from node's local interface, or nil when
// it is not listed.
func lsdOraclePeer(t *testing.T, node *harness.Node, alias string) *localpb.BrokerInfo {
	t.Helper()
	resp, detail := node.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("list_brokers on the node: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if broker.GetAlias() == alias {
			return broker
		}
	}
	return nil
}

// lsdWaitOracleConnected waits until node's local interface lists alias
// connected.
func lsdWaitOracleConnected(t *testing.T, bound time.Duration, node *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, bound, "the link to "+alias+" is connected", func() (bool, string) {
		peer := lsdOraclePeer(t, node, alias)
		if peer == nil {
			return false, alias + " is not listed"
		}
		return peer.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED, fmt.Sprintf("status is %s", peer.GetStatus())
	})
}

// lsdAttemptsTo returns every product dial attempt of proxy whose requested
// target equals target, held and closed ones included, in arrival order.
func lsdAttemptsTo(proxy *harness.DialProxy, target string) []harness.DialConn {
	var out []harness.DialConn
	for _, attempt := range proxy.Attempts() {
		if attempt.Origin == "product" && attempt.Target == target {
			out = append(out, attempt)
		}
	}
	return out
}

// lsdProductAttemptsSince returns every product dial attempt of proxy whose
// requested target equals target and whose At is not before since.
func lsdProductAttemptsSince(proxy *harness.DialProxy, target string, since time.Time) []harness.DialConn {
	var out []harness.DialConn
	for _, attempt := range lsdAttemptsTo(proxy, target) {
		if !attempt.At.Before(since) {
			out = append(out, attempt)
		}
	}
	return out
}

// lsdOpenLinkConns returns the open connected product connections of proxy to
// target with the dial purpose purpose; an empty purpose matches a dial with
// none.
func lsdOpenLinkConns(proxy *harness.DialProxy, target, purpose string) []harness.DialConn {
	var out []harness.DialConn
	for _, conn := range proxy.Conns(target, false) {
		if conn.Origin != "product" || conn.State != "open" || conn.Outcome != "connected" || conn.Purpose != purpose {
			continue
		}
		out = append(out, conn)
	}
	return out
}

// lsdWaitOpenLink waits until proxy records exactly one open linked product
// connection to target with purpose and returns it.
func lsdWaitOpenLink(t *testing.T, bound time.Duration, proxy *harness.DialProxy, target, purpose string) harness.DialConn {
	t.Helper()
	var found harness.DialConn
	harness.Eventually(t, bound, "one open link connection to "+target, func() (bool, string) {
		conns := lsdOpenLinkConns(proxy, target, purpose)
		if len(conns) != 1 {
			return false, fmt.Sprintf("%d open link connections", len(conns))
		}
		found = conns[0]
		return true, ""
	})
	return found
}

// lsdAssertNoOpenLink fails when proxy records an open connected product
// connection to target with purpose.
func lsdAssertNoOpenLink(t *testing.T, proxy *harness.DialProxy, target, purpose string) {
	t.Helper()
	if conns := lsdOpenLinkConns(proxy, target, purpose); len(conns) != 0 {
		t.Fatalf("the peer's dial proxy records an open link connection to %s: %+v", target, conns)
	}
}

// lsdAssertRelayedOpener waits until the relay's connection log records a
// relayed connection closed since that was dialed by openerUser to peerUser.
// Both sides of a relayed link open a relay-data connection to the relay, so
// the dial proxies alone do not name its opener; the relay log names the
// dialer. Call it after the relayed connection has closed.
func lsdAssertRelayedOpener(t *testing.T, relay *harness.RelayNode, since time.Time, openerUser, peerUser string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay records the relayed connection dialed by "+openerUser, func() (bool, string) {
		records, _ := relay.ConnLog(t)
		for _, record := range records {
			if record.Kind == "relayed" && record.User == openerUser && record.PeerUser == peerUser && !record.Time.Before(since) {
				return true, ""
			}
		}
		return false, fmt.Sprintf("no relayed connection from %s to %s closed since %s", openerUser, peerUser, since.Format(time.RFC3339))
	})
}

// lsdStartRelay starts the product relay on relay1 in gateway mode and makes
// nodes trust its test CA.
func lsdStartRelay(t *testing.T, c *harness.Cluster, nodes ...string) *harness.RelayNode {
	t.Helper()
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	ca := c.CA(t)
	for _, node := range nodes {
		c.TrustCA(t, node, ca.CertPEM())
	}
	return relay
}

// lsdRelayKey adds a relay user and issues one key for it.
func lsdRelayKey(t *testing.T, relay *harness.RelayNode, user string) string {
	t.Helper()
	relay.AddUser(t, user)
	key, _ := relay.IssueKey(t, user)
	return key
}

// lsdWriteKeyFile writes a relay API key to path in node with mode 0600 as
// peers relay add requires.
func lsdWriteKeyFile(t *testing.T, node *harness.Node, path, key string) {
	t.Helper()
	script := fmt.Sprintf("umask 077; printf '%%s' '%s' > '%s'", key, path)
	if res := node.Exec(t, []string{"/bin/sh", "-c", script}, nil); res.ExitCode != 0 {
		t.Fatalf("writing %s exited %d: %s", path, res.ExitCode, res.Stderr)
	}
	res := node.Exec(t, []string{"stat", "-c", "%a", path}, nil)
	if got := strings.TrimSpace(res.Stdout); got != "600" {
		t.Fatalf("%s has mode %q, want 600", path, got)
	}
}

// lsdPeerCard prints node's running Broker card.
func lsdPeerCard(t *testing.T, node *harness.Node, extra ...string) string {
	t.Helper()
	args := append([]string{"/usr/local/bin/peers", "broker", "card"}, extra...)
	res := node.Exec(t, args, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers broker card %v exited %d: %s%s", extra, res.ExitCode, res.Stdout, res.Stderr)
	}
	return strings.TrimSpace(res.Stdout)
}

// lsdAddPeerCard runs peers broker add card --role role with extra flags.
func lsdAddPeerCard(t *testing.T, node *harness.Node, card, role string, extra ...string) harness.ExecResult {
	t.Helper()
	args := append([]string{"/usr/local/bin/peers", "broker", "add", card, "--role", role}, extra...)
	return node.Exec(t, args, nil)
}

// lsdAddPeerCardOK is lsdAddPeerCard that requires exit code 0.
func lsdAddPeerCardOK(t *testing.T, node *harness.Node, card, role string, extra ...string) {
	t.Helper()
	res := lsdAddPeerCard(t, node, card, role, extra...)
	if res.ExitCode != 0 {
		t.Fatalf("peers broker add --role %s %v exited %d: %s%s", role, extra, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// lsdInitDir initialises a persistence directory with peers-broker init.
func lsdInitDir(t *testing.T, node *harness.Node, dir, alias string) {
	t.Helper()
	res := node.ExecProgram(t, []string{"/usr/local/bin/peers", "init", "--dir", dir, "--alias", alias}, progname.Broker, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker init --dir %s exited %d: %s%s", dir, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// lsdExchangeMessages starts one agent on each Broker, waits until each sees
// the other, and sends one message in each direction.
func lsdExchangeMessages(t *testing.T, aNode, bNode *harness.Node, aAlias, bAlias string) {
	t.Helper()
	a := srSession(t, aNode, "a1")
	defer a.End(t)
	b := srSession(t, bNode, "b1")
	defer b.End(t)
	srWaitRoster(t, a, "a1", b, "b1")
	fromA := srMark("lsd-a-")
	r := a.Call(t, "send_message", map[string]any{"to": "b1@" + bAlias, "message": fromA})
	r.MustOK(t)
	frame := b.WaitFrame(t, harness.EventTimeout)
	if body := srEnvelopeBody(t, frame.Content); body != fromA {
		t.Fatalf("B received %q, want %q", body, fromA)
	}
	fromB := srMark("lsd-b-")
	r = b.Call(t, "send_message", map[string]any{"to": "a1@" + aAlias, "message": fromB})
	r.MustOK(t)
	frame = a.WaitFrame(t, harness.EventTimeout)
	if body := srEnvelopeBody(t, frame.Content); body != fromB {
		t.Fatalf("A received %q, want %q", body, fromB)
	}
}

// TestREQBrokerPairing085_StartupDialDirect checks the direct topology cases of
// REQ-broker-pairing-085: (a) the acceptor started while the dialer is stopped
// opens the link and messages cross it, and (c) the dialer restarted after 40
// seconds opens the link.
func TestREQBrokerPairing085_StartupDialDirect(t *testing.T) {
	t.Parallel()
	timers := lsdTimersYAML(lsd085Grace, lsd085RedialFor)
	config := lsdConfig(lsdDefaultListen, timers)

	t.Run("(a) acceptor opens the link after the dialer stopped", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoFlat(2))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		lsdStartBroker(t, aNode, config)
		lsdStartBroker(t, bNode, config)
		opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
		defer opB.End(t)

		key := lsdCreateKey(t, opA)
		lsdConnect(t, opB, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
		lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
		lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))

		// A is B's acceptor and B is the dialer: stop A, and B redials until
		// its redial window ends and it lists A as stopped.
		opA.End(t)
		lsdStopBroker(t, aNode)
		lsdWaitLinkState(t, 45*time.Second, opB, lsdAlias("hostA"), lsdStateStopped)

		bAddr := lsdAddr(c, "hostB")
		proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")
		startAt := time.Now()
		lsdStartBroker(t, aNode, config)
		harness.Eventually(t, lsdStartBound+5*time.Second, "the link is established within 10 seconds of A's start", func() (bool, string) {
			if time.Since(startAt) > lsdStartBound {
				return false, "the link was not established within 10 seconds"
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

		conn := lsdWaitOpenLink(t, 5*time.Second, proxyA, bAddr, "")
		if conn.At.After(startAt.Add(lsdStartBound)) {
			t.Fatalf("A's connection to B was dialed at %s after A's start, want within 10 seconds", conn.At.Sub(startAt))
		}
		lsdAssertNoOpenLink(t, proxyB, lsdAddr(c, "hostA"), "")
		lsdWaitPeer(t, harness.EventTimeout, opB, lsdAlias("hostA"), "list_brokers on B shows A's link established", func(peer mcpserver.BrokerOut) (bool, string) {
			if peer.Status != lsdStatusConnected {
				return false, "status is " + peer.Status
			}
			if peer.LinkState != lsdStateEstablished {
				return false, "link_state is " + peer.LinkState
			}
			return true, ""
		})
		lsdAssertTerminalLinkState(t, bNode, lsdAlias("hostA"), lsdStateEstablished)
		lsdExchangeMessages(t, aNode, bNode, lsdAlias("hostA"), lsdAlias("hostB"))
	})

	t.Run("(c) dialer opens the link after restarting 40 seconds later", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoFlat(2))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		lsdStartBroker(t, aNode, config)
		lsdStartBroker(t, bNode, config)
		opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
		defer opA.End(t)

		key := lsdCreateKey(t, opA)
		lsdConnect(t, opB, lsdShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
		lsdWaitConnected(t, harness.EventTimeout, opA, lsdAlias("hostB"))
		lsdWaitConnected(t, harness.EventTimeout, opB, lsdAlias("hostA"))

		// B is the dialer: stop it for 40 seconds, twice link.redial_for, while
		// A, the acceptor, waits, then start it and require B to open the link
		// within 10 seconds.
		opB.End(t)
		lsdStopBroker(t, bNode)
		time.Sleep(2 * lsd085RedialFor)
		aAddr := lsdAddr(c, "hostA")
		proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")
		startAt := time.Now()
		lsdStartBroker(t, bNode, config)
		harness.Eventually(t, lsdStartBound+5*time.Second, "the link is established within 10 seconds of B's start", func() (bool, string) {
			if time.Since(startAt) > lsdStartBound {
				return false, "the link was not established within 10 seconds"
			}
			peer := lsdOraclePeer(t, aNode, lsdAlias("hostB"))
			if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "A does not list B connected yet"
			}
			peer = lsdOraclePeer(t, bNode, lsdAlias("hostA"))
			if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "B does not list A connected yet"
			}
			return true, ""
		})
		conn := lsdWaitOpenLink(t, 5*time.Second, proxyB, aAddr, "")
		if conn.At.After(startAt.Add(lsdStartBound)) {
			t.Fatalf("B's connection to A was dialed at %s after B's start, want within 10 seconds", conn.At.Sub(startAt))
		}
		lsdAssertNoOpenLink(t, proxyA, lsdAddr(c, "hostB"), "")
		lsdExchangeMessages(t, aNode, bNode, lsdAlias("hostA"), lsdAlias("hostB"))
	})
}

// TestREQBrokerPairing085_StartupDialRelay checks the relay topology cases of
// REQ-broker-pairing-085: (b) the acceptor started while the dialer is stopped
// opens the link through the relay, and (c) the dialer restarted 40 seconds
// later opens the link through the relay.
func TestREQBrokerPairing085_StartupDialRelay(t *testing.T) {
	t.Parallel()
	timers := lsdTimersYAML(lsd085Grace, lsd085RedialFor)

	t.Run("(b) acceptor opens the relayed link after the dialer stopped", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := lsdStartRelay(t, c, "hostA", "hostB")
		keyA := lsdRelayKey(t, relay, "alice")
		keyB := lsdRelayKey(t, relay, "bob")
		rsWaitKeys(t, relay, 2)
		config := lsdConfig("", timers)
		relaysA := harness.RelayEntriesYAML(relay.Entry("r", keyA, true))
		relaysB := harness.RelayEntriesYAML(relay.Entry("r", keyB, true))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		lsdStartBroker(t, aNode, config, relaysA)
		lsdStartBroker(t, bNode, config, relaysB)
		opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
		defer opB.End(t)
		rsWaitState(t, opA, "r", "registered")
		rsWaitState(t, opB, "r", "registered")

		key := lsdCreateKey(t, opA)
		relayA := rstRelayAddress(t, key)
		lsdConnect(t, opB, relayA, key.Key).MustOK(t)
		rpkWaitPath(t, harness.EventTimeout, opB, lsdAlias("hostA"), "relayed", relay.Address())
		rpkWaitPath(t, harness.EventTimeout, opA, lsdAlias("hostB"), "relayed", relay.Address())

		opA.End(t)
		lsdStopBroker(t, aNode)
		lsdWaitLinkState(t, 45*time.Second, opB, lsdAlias("hostA"), lsdStateStopped)

		proxyA := c.DialProxy(t, "hostA")
		startAt := time.Now()
		lsdStartBroker(t, aNode, config, relaysA)
		harness.Eventually(t, lsdStartBound+5*time.Second, "the relayed link is established within 10 seconds of A's start", func() (bool, string) {
			if time.Since(startAt) > lsdStartBound {
				return false, "the link was not established within 10 seconds"
			}
			peer := lsdOraclePeer(t, bNode, lsdAlias("hostA"))
			if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED ||
				peer.GetLinkPath() != localpb.LinkPath_LINK_PATH_RELAYED || peer.GetRelayAddress() != relay.Address() {
				return false, "B does not list A relayed through R yet"
			}
			peer = lsdOraclePeer(t, aNode, lsdAlias("hostB"))
			if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED ||
				peer.GetLinkPath() != localpb.LinkPath_LINK_PATH_RELAYED || peer.GetRelayAddress() != relay.Address() {
				return false, "A does not list B relayed through R yet"
			}
			return true, ""
		})
		conn := lsdWaitOpenLink(t, 5*time.Second, proxyA, relay.Address(), lsdRelayDataPurpose)
		if conn.At.After(startAt.Add(lsdStartBound)) {
			t.Fatalf("A's relayed connection was dialed at %s after A's start, want within 10 seconds", conn.At.Sub(startAt))
		}
		lsdExchangeMessages(t, aNode, bNode, lsdAlias("hostA"), lsdAlias("hostB"))
		opA.End(t)
		lsdStopBroker(t, aNode)
		lsdAssertRelayedOpener(t, relay, startAt, "alice", "bob")
	})

	t.Run("(c) dialer opens the relayed link after restarting 40 seconds later", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := lsdStartRelay(t, c, "hostA", "hostB")
		keyA := lsdRelayKey(t, relay, "alice")
		keyB := lsdRelayKey(t, relay, "bob")
		rsWaitKeys(t, relay, 2)
		config := lsdConfig("", timers)
		relaysA := harness.RelayEntriesYAML(relay.Entry("r", keyA, true))
		relaysB := harness.RelayEntriesYAML(relay.Entry("r", keyB, true))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		lsdStartBroker(t, aNode, config, relaysA)
		lsdStartBroker(t, bNode, config, relaysB)
		opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
		defer opA.End(t)
		rsWaitState(t, opA, "r", "registered")
		rsWaitState(t, opB, "r", "registered")

		key := lsdCreateKey(t, opA)
		lsdConnect(t, opB, rstRelayAddress(t, key), key.Key).MustOK(t)
		rpkWaitPath(t, harness.EventTimeout, opB, lsdAlias("hostA"), "relayed", relay.Address())
		rpkWaitPath(t, harness.EventTimeout, opA, lsdAlias("hostB"), "relayed", relay.Address())

		opB.End(t)
		lsdStopBroker(t, bNode)
		time.Sleep(2 * lsd085RedialFor)
		proxyB := c.DialProxy(t, "hostB")
		startAt := time.Now()
		lsdStartBroker(t, bNode, config, relaysB)
		harness.Eventually(t, lsdStartBound+5*time.Second, "the relayed link is established within 10 seconds of B's start", func() (bool, string) {
			if time.Since(startAt) > lsdStartBound {
				return false, "the link was not established within 10 seconds"
			}
			peer := lsdOraclePeer(t, aNode, lsdAlias("hostB"))
			if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED ||
				peer.GetLinkPath() != localpb.LinkPath_LINK_PATH_RELAYED || peer.GetRelayAddress() != relay.Address() {
				return false, "A does not list B relayed through R yet"
			}
			peer = lsdOraclePeer(t, bNode, lsdAlias("hostA"))
			if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED ||
				peer.GetLinkPath() != localpb.LinkPath_LINK_PATH_RELAYED || peer.GetRelayAddress() != relay.Address() {
				return false, "B does not list A relayed through R yet"
			}
			return true, ""
		})
		conn := lsdWaitOpenLink(t, 5*time.Second, proxyB, relay.Address(), lsdRelayDataPurpose)
		if conn.At.After(startAt.Add(lsdStartBound)) {
			t.Fatalf("B's relayed connection was dialed at %s after B's start, want within 10 seconds", conn.At.Sub(startAt))
		}
		lsdExchangeMessages(t, aNode, bNode, lsdAlias("hostA"), lsdAlias("hostB"))
		lsdStopBroker(t, bNode)
		lsdAssertRelayedOpener(t, relay, startAt, "bob", "alice")
	})
}

// TestREQBrokerPairing085_PersistenceDirectory checks REQ-broker-pairing-085
// acceptance (d): a session on a persistence directory whose state directory is
// gone dials through its relay entry at startup and opens the link to a dialer
// that stopped redialing.
func TestREQBrokerPairing085_PersistenceDirectory(t *testing.T) {
	t.Parallel()
	const (
		persistDir = "/home/peer/p2dir"
		p2Alias    = "p2dir"
		relayName  = "r"
		relayVar   = "PEERS_RELAY_API_KEY_R"
	)
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := lsdStartRelay(t, c, "hostA", "hostB")
	keyB := lsdRelayKey(t, relay, "bob")
	keyP := lsdRelayKey(t, relay, "p2")
	rsWaitKeys(t, relay, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	configB := lsdConfig("", lsdTimersYAML(lsd085Grace, lsd085RedialFor))
	relaysB := harness.RelayEntriesYAML(relay.Entry(relayName, keyB, true))
	lsdStartBroker(t, hostB, configB, relaysB)
	opB := lsdOperator(t, hostB)
	defer opB.End(t)
	rsWaitState(t, opB, relayName, "registered")

	// The persistence directory is initialised with an alias and a relay entry
	// set to register; its card lists its relay address at R.
	lsdInitDir(t, hostA, persistDir, p2Alias)
	res := hostA.Exec(t, []string{"/usr/local/bin/peers", "relay", "add", relayName,
		"--address", relay.Address(), "--key-env", relayVar, "--dir", persistDir},
		map[string]string{relayVar: keyP})
	if res.ExitCode != 0 {
		t.Fatalf("peers relay add --dir exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	p2Card := lsdPeerCard(t, hostA, "--dir", persistDir)
	bCard := lsdPeerCard(t, hostB)

	// P2 is the acceptor and B its dialer.
	lsdAddPeerCardOK(t, hostA, bCard, "acceptor", "--dir", persistDir)
	dialFrom := time.Now()
	lsdAddPeerCardOK(t, hostB, p2Card, "dialer")

	// With no session running on P2, B's dials through R fail and B stops
	// trying once its redial window ends.
	lsdWaitLinkState(t, 45*time.Second, opB, p2Alias, lsdStateStopped)

	// B actually tried P2's relay address through R, and the relay refused
	// each dial because no session registered P2's address.
	harness.Eventually(t, harness.EventTimeout, "the relay records B's refused dial to P2 as target_not_registered", func() (bool, string) {
		records, _ := relay.ConnLog(t)
		for _, record := range records {
			if record.Kind == "refused" && record.User == "bob" && record.Endpoint == "dials" &&
				record.Code == "target_not_registered" && !record.Time.Before(dialFrom) {
				return true, ""
			}
		}
		return false, "no refused dial from bob to P2 yet"
	})
	records, _ := relay.ConnLog(t)
	for _, record := range records {
		if record.Kind == "registration" && record.User == "p2" {
			t.Fatalf("P2 registered at the relay before its session started: %+v", record)
		}
	}
	status, ok := relay.Status(t)
	if !ok {
		t.Fatal("the relay has no status record")
	}
	if status.Registrations != 1 {
		t.Fatalf("the relay counts %d registrations before P2's session, want only B's", status.Registrations)
	}

	// Remove P2/state as a fresh checkout has none. The path is a fixed literal
	// absolute container path, as CLAUDE.md "Recursive deletion" requires.
	if res := hostA.Exec(t, []string{"rm", "-rf", "/home/peer/p2dir/state"}, nil); res.ExitCode != 0 {
		t.Fatalf("removing P2/state exited %d: %s", res.ExitCode, res.Stderr)
	}

	proxyA := c.DialProxy(t, "hostA")
	sessionStart := time.Now()
	session := hostA.StartSession(t, harness.SessionSpec{
		Name:         "p2-session",
		StartMCP:     true,
		Workdir:      hostA.Workspace(t, "plain", "", ""),
		ExtraMCPArgs: []string{"--embedded-broker", "--persist-dir", persistDir},
		Env:          map[string]string{relayVar: keyP},
	})
	defer session.End(t)

	harness.Eventually(t, lsdStartBound+5*time.Second, "P2 links with B through R within 10 seconds of the session's start", func() (bool, string) {
		if time.Since(sessionStart) > lsdStartBound {
			return false, "the link was not established within 10 seconds of the session's start"
		}
		peer := lsdOraclePeer(t, hostB, p2Alias)
		if peer == nil || peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED ||
			peer.GetLinkPath() != localpb.LinkPath_LINK_PATH_RELAYED || peer.GetRelayAddress() != relay.Address() {
			return false, "B does not list P2 relayed through R yet"
		}
		return true, ""
	})
	conn := lsdWaitOpenLink(t, 5*time.Second, proxyA, relay.Address(), lsdRelayDataPurpose)
	if conn.At.After(sessionStart.Add(lsdStartBound)) {
		t.Fatalf("P2's relayed connection was dialed at %s after the session's start, want within 10 seconds", conn.At.Sub(sessionStart))
	}
	opB.End(t)
	lsdStopBroker(t, hostB)
	lsdAssertRelayedOpener(t, relay, sessionStart, "p2", "bob")
}
