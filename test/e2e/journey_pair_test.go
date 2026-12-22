//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

const pairBrokerPort = "17443"

// pairReconnectBound is ten seconds on the default timers: the cut is noticed
// within three seconds, the dialer's backoff has grown to at most four
// seconds, one dial and the accept side's catch-up follow, and the
// project-wide three-second margin brings the bound to ten.
const pairReconnectBound = 10 * time.Second

// TestJourneyPairBrokers covers two hosts pairing for the first time and the
// alias-conflict, unreachable-display-address and network-outage
// alternatives.
func TestJourneyPairBrokers(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoNAT)
	hostA := c.Node("hostA")
	hostB := c.Node("hostB")
	pairStartBroker(t, hostA, "")
	pairStartBroker(t, hostB, "")

	publicAddr := c.PublicAddr("hostA", pairBrokerPort)
	bLanb := net.JoinHostPort(c.Addr("hostB", "lanb"), pairBrokerPort)
	if c.TCPReachable(t, "hostA", bLanb, time.Second) {
		t.Fatalf("hostA reached hostB at %s; the two hosts must not be mutually reachable", bLanb)
	}
	if !c.TCPReachable(t, "hostB", publicAddr, harness.EventTimeout) {
		t.Fatalf("hostB cannot reach hostA at %s; the displayed address would not work either", publicAddr)
	}
	// The displayed hostname does not resolve on the dialing side, so an
	// implementation that dials it instead of the parenthesized address fails
	// the connect below.
	if result := hostB.Exec(t, []string{"getent", "hosts", "hostA"}, nil); result.ExitCode == 0 {
		t.Fatalf("hostB resolves hostA (%q); the displayed hostname check would not prove anything", strings.TrimSpace(result.Stdout))
	}

	wsA := hostA.Workspace(t, "plain", "", "")
	wsB := hostB.Workspace(t, "plain", "", "")
	alice := pairSession(t, hostA, "alice", wsA)
	defer alice.End(t)
	bob := pairSession(t, hostB, "bob", wsB)
	defer bob.End(t)
	pairWaitRegistered(t, alice, "alice")
	pairWaitRegistered(t, bob, "bob")

	for name, session := range map[string]*harness.Session{"alice": alice, "bob": bob} {
		out, state := pairListBrokers(t, session)
		if state != "" {
			t.Fatalf("%s: list_brokers failed: %s", name, state)
		}
		if len(out.Brokers) != 0 {
			t.Fatalf("%s knows %v before any pairing, want none", name, out.Brokers)
		}
	}

	key := pairCreateKey(t, alice)
	expires, err := time.Parse(time.RFC3339, key.ExpiresAt)
	if err != nil {
		t.Fatalf("create_pairing_key returned expires_at %q: %v", key.ExpiresAt, err)
	}
	if remaining := time.Until(expires); remaining < 9*time.Minute || remaining > 10*time.Minute {
		t.Fatalf("the key expires in %s, want between 9 and 10 minutes", remaining)
	}
	wantShown := []string{"hostA(" + publicAddr + ")"}
	if len(key.Addresses) != 1 || key.Addresses[0] != wantShown[0] {
		t.Fatalf("shown_addresses = %v, want %v", key.Addresses, wantShown)
	}
	publicHost, _, err := net.SplitHostPort(publicAddr)
	if err != nil {
		t.Fatalf("splitting the public address %q: %v", publicAddr, err)
	}
	if strings.Contains(key.Key, "hostA") || strings.Contains(key.Key, publicHost) {
		t.Fatalf("the key %q embeds the shown hostname or address", key.Key)
	}

	r := bob.Call(t, "connect_broker", map[string]any{"address": key.Addresses[0], "key": key.Key})
	r.MustOK(t)
	connected, err := harness.Decode[mcpserver.ConnectBrokerOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	if connected.Alias != "hostA.peer" {
		t.Fatalf("connect_broker alias = %q, want hostA.peer", connected.Alias)
	}
	if connected.Host != "hostA" {
		t.Fatalf("connect_broker shown_host = %q, want hostA", connected.Host)
	}
	if !pairIsFingerprint(connected.Fingerprint) {
		t.Fatalf("connect_broker fingerprint = %q, want 64 lowercase hex digits", connected.Fingerprint)
	}
	// Comparing the two reported fingerprints alone would only prove they
	// agree; check against A's certificate-derived identity instead.
	aIdentity := pkIdentityFingerprint(t, hostA)
	if connected.Fingerprint != aIdentity {
		t.Fatalf("connect_broker fingerprint = %q, want A's identity %q", connected.Fingerprint, aIdentity)
	}
	if connected.LinkOutcome != "established" || connected.LinkPath != "direct" {
		t.Fatalf("connect_broker link_outcome = %q, link_path = %q, want established and direct",
			connected.LinkOutcome, connected.LinkPath)
	}
	if connected.RelayAddress != "" {
		t.Fatalf("connect_broker relay_address = %q, want it left out for a direct link", connected.RelayAddress)
	}
	// REQ-broker-pairing-060: the call returns with the link up, so the first
	// list_brokers right after it sees the peer connected.
	bobOut, state := pairListBrokers(t, bob)
	if state != "" {
		t.Fatalf("list_brokers right after connect_broker: %s", state)
	}
	linkedPeer, ok := pairBrokerByAlias(bobOut, "hostA.peer")
	if !ok {
		t.Fatal("bob does not list hostA.peer right after connect_broker")
	}
	if linkedPeer.Status != "connected" {
		t.Fatalf("bob sees status %q right after connect_broker, want connected", linkedPeer.Status)
	}

	var bobView mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "both Brokers report the established link", func(deadline time.Time) (bool, string) {
		bobOut, state := pairListBrokersPoll(t, deadline, bob)
		if state != "" {
			return false, "bob: " + state
		}
		peerOfBob, ok := pairBrokerByAlias(bobOut, "hostA.peer")
		if !ok {
			return false, "bob does not list hostA.peer yet"
		}
		if !peerOfBob.IsPeer {
			return false, "bob's entry for hostA.peer is not a peer"
		}
		if peerOfBob.Status != "connected" {
			return false, "bob sees status " + peerOfBob.Status
		}
		if peerOfBob.LocalRole != "dialer" {
			return false, "bob's role is " + peerOfBob.LocalRole
		}
		if len(peerOfBob.Addresses) != 1 || peerOfBob.Addresses[0].Kind != "direct" || peerOfBob.Addresses[0].Addr != publicAddr {
			return false, fmt.Sprintf("bob sees advertised addresses %v, want [direct %s]", peerOfBob.Addresses, publicAddr)
		}
		bobView = peerOfBob

		aliceOut, state := pairListBrokersPoll(t, deadline, alice)
		if state != "" {
			return false, "alice: " + state
		}
		peerOfAlice, ok := pairBrokerByAlias(aliceOut, "hostB.peer")
		if !ok {
			return false, "alice does not list hostB.peer yet"
		}
		if !peerOfAlice.IsPeer {
			return false, "alice's entry for hostB.peer is not a peer"
		}
		if peerOfAlice.Status != "connected" {
			return false, "alice sees status " + peerOfAlice.Status
		}
		if peerOfAlice.LocalRole != "acceptor" {
			return false, "alice's role is " + peerOfAlice.LocalRole
		}
		// Alice holds the list Bob told at pairing and in Hello; behind NAT,
		// Bob advertises no address, so the list is empty.
		if len(peerOfAlice.Addresses) != 0 {
			return false, fmt.Sprintf("alice sees advertised addresses %v for the NAT dialer hostB, want none", peerOfAlice.Addresses)
		}
		return true, ""
	})

	if bobView.Fingerprint != aIdentity {
		t.Fatalf("bob lists hostA with fingerprint %q, want A's identity %q", bobView.Fingerprint, aIdentity)
	}
	pairCheckOraclePeer(t, hostA, "hostB.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR)
	pairCheckOraclePeer(t, hostB, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER)

	t.Run("repeated alias pairs without further input", func(t *testing.T) {
		flat := harness.Up(t, harness.TopoFlat(3))
		hostA := flat.Node("hostA")
		hostB := flat.Node("hostB")
		hostC := flat.Node("hostC")
		pairStartBroker(t, hostA, "")
		pairStartBroker(t, hostB, "broker:\n  alias: macbook\n")
		pairStartBroker(t, hostC, "broker:\n  alias: macbook\n")

		wsA := hostA.Workspace(t, "plain", "", "")
		wsB := hostB.Workspace(t, "plain", "", "")
		wsC := hostC.Workspace(t, "plain", "", "")
		opA := pairOperator(t, hostA, wsA)
		defer opA.End(t)
		opB := pairOperator(t, hostB, wsB)
		defer opB.End(t)
		opC := pairOperator(t, hostC, wsC)
		defer opC.End(t)

		keyAB := pairCreateKey(t, opA)
		pairConnect(t, opB, keyAB.Addresses[0], keyAB.Key)
		pairWaitOraclePeer(t, hostA, "macbook", localpb.PeerRole_PEER_ROLE_ACCEPTOR, harness.EventTimeout)

		keyC := pairCreateKey(t, opC)
		out := pairConnect(t, opA, keyC.Addresses[0], keyC.Key)
		if out.Alias != "macbook" {
			t.Fatalf("connect_broker alias = %q, want the peer's own alias macbook", out.Alias)
		}
		harness.Eventually(t, harness.EventTimeout, "hostA lists both peers as macbook", func() (bool, string) {
			if got := pairOracleBrokerCount(t, hostA); got != 2 {
				return false, fmt.Sprintf("hostA knows %d Brokers", got)
			}
			resp, detail := hostA.Oracle().ListBrokers(t)
			if detail != nil {
				return false, detail.GetMessage()
			}
			for _, broker := range resp.GetBrokers() {
				if broker.GetAlias() != "macbook" || broker.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
					return false, fmt.Sprintf("broker %x is %s", broker.GetFingerprint(), broker.GetAlias())
				}
			}
			return true, ""
		})

		sa := pairSession(t, hostA, "a1", wsA)
		defer sa.End(t)
		sb := pairSession(t, hostB, "b1", wsB)
		defer sb.End(t)
		sc := pairSession(t, hostC, "c1", wsC)
		defer sc.End(t)
		pairJoin(t, sa, "t")
		pairJoin(t, sb, "t")
		pairJoin(t, sc, "t")

		// Both peers report macbook, so their agents share the display
		// alias; the unique addresses tell the two agents apart.
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "a1 sees b1 and c1 under the shared alias macbook", func(deadline time.Time) (bool, string) {
			out, state := pairListAgentsPoll(t, deadline, sa)
			if state != "" {
				return false, state
			}
			aliases := map[string]string{}
			unique := map[string]string{}
			for _, agent := range out.Agents {
				name, alias := pairSplitAddress(agent.Address)
				aliases[name] = alias
				unique[name] = agent.UniqueAddress
			}
			if aliases["b1"] != "macbook" {
				return false, fmt.Sprintf("b1's address is %q, want the alias macbook", out.Agents)
			}
			if aliases["c1"] != "macbook" {
				return false, fmt.Sprintf("c1's address is %q, want the alias macbook", out.Agents)
			}
			if unique["b1"] == "" || unique["c1"] == "" || unique["b1"] == unique["c1"] {
				return false, fmt.Sprintf("unique addresses are b1=%q c1=%q", unique["b1"], unique["c1"])
			}
			return true, ""
		})
	})

	t.Run("displayed address unreachable", func(t *testing.T) {
		c := harness.Up(t, harness.TopoPortForward)
		hostA := c.Node("hostA")
		hostB := c.Node("hostB")
		pairStartBroker(t, hostA, "")
		pairStartBroker(t, hostB, "")

		wsA := hostA.Workspace(t, "plain", "", "")
		wsB := hostB.Workspace(t, "plain", "", "")
		opA := pairOperator(t, hostA, wsA)
		defer opA.End(t)
		opB := pairOperator(t, hostB, wsB)
		defer opB.End(t)

		key := pairCreateKey(t, opA)
		aLana := net.JoinHostPort(c.Addr("hostA", "lana"), pairBrokerPort)
		if len(key.Addresses) != 1 || key.Addresses[0] != "hostA("+aLana+")" {
			t.Fatalf("shown_addresses = %v, want [hostA(%s)]", key.Addresses, aLana)
		}

		r := opB.Call(t, "connect_broker", map[string]any{"address": key.Addresses[0], "key": key.Key})
		r.MustCode(t, "peer_unreachable")
		if !r.HasPrefix("Not connected") {
			t.Fatalf("the unreachable-address error %q does not start with Not connected", r.Text)
		}

		forwarded := c.PublicAddr("hostA", pairBrokerPort)
		pairConnect(t, opB, forwarded, key.Key)
		pairWaitOraclePeer(t, hostB, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER, harness.EventTimeout)
	})

	t.Run("network outage", func(t *testing.T) {
		c := harness.Up(t, harness.TopoNAT)
		hostA := c.Node("hostA")
		hostB := c.Node("hostB")
		pairStartBroker(t, hostA, "")
		pairStartBroker(t, hostB, "")

		wsA := hostA.Workspace(t, "plain", "", "")
		wsB := hostB.Workspace(t, "plain", "", "")
		opA := pairOperator(t, hostA, wsA)
		defer opA.End(t)
		opB := pairOperator(t, hostB, wsB)
		defer opB.End(t)
		key := pairCreateKey(t, opA)
		pairConnect(t, opB, key.Addresses[0], key.Key)
		pairWaitOraclePeer(t, hostA, "hostB.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, harness.EventTimeout)
		pairWaitOraclePeer(t, hostB, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER, harness.EventTimeout)

		c.Cut(t, "hostA", "hostB")
		harness.Eventually(t, harness.EventTimeout, "both Brokers notice the cut", func() (bool, string) {
			statusA, state := pairOracleStatus(t, hostA, "hostB.peer")
			if state != "" {
				return false, "hostA: " + state
			}
			statusB, state := pairOracleStatus(t, hostB, "hostA.peer")
			if state != "" {
				return false, "hostB: " + state
			}
			if statusA == localpb.BrokerStatus_BROKER_STATUS_CONNECTED || statusB == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "a Broker still reports CONNECTED"
			}
			return true, ""
		})

		c.Restore(t)
		harness.Eventually(t, pairReconnectBound, "both Brokers reconnect without any tool call", func() (bool, string) {
			statusA, state := pairOracleStatus(t, hostA, "hostB.peer")
			if state != "" {
				return false, "hostA: " + state
			}
			statusB, state := pairOracleStatus(t, hostB, "hostA.peer")
			if state != "" {
				return false, "hostB: " + state
			}
			if statusA != localpb.BrokerStatus_BROKER_STATUS_CONNECTED || statusB != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "both sides are not CONNECTED again"
			}
			return true, ""
		})
	})
}

func pairStartBroker(t *testing.T, node *harness.Node, config string) {
	t.Helper()
	start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func pairSession(t *testing.T, node *harness.Node, name, workdir string) *harness.Session {
	t.Helper()
	return node.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true, Workdir: workdir})
}

func pairOperator(t *testing.T, node *harness.Node, workdir string) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true, Workdir: workdir})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func pairWaitRegistered(t *testing.T, session *harness.Session, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "session "+name+" is registered", func(deadline time.Time) (bool, string) {
		out, state := pairListAgentsPoll(t, deadline, session)
		if state != "" {
			return false, state
		}
		if !strings.HasPrefix(out.Self, name+"@") {
			return false, "self_address is " + out.Self
		}
		return true, ""
	})
}

func pairCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func pairConnect(t *testing.T, session *harness.Session, address, key string) mcpserver.ConnectBrokerOut {
	t.Helper()
	r := session.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ConnectBrokerOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	return out
}

func pairListBrokers(t *testing.T, session *harness.Session) (mcpserver.ListBrokersOut, string) {
	t.Helper()
	r := session.Call(t, "list_brokers", nil)
	if r.IsError {
		return mcpserver.ListBrokersOut{}, r.Text
	}
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		return mcpserver.ListBrokersOut{}, "decoding list_brokers: " + err.Error()
	}
	return out, ""
}

func pairListBrokersPoll(t *testing.T, deadline time.Time, session *harness.Session) (mcpserver.ListBrokersOut, string) {
	t.Helper()
	return pollDecode[mcpserver.ListBrokersOut](t, deadline, session, "list_brokers", nil)
}

func pairListAgentsPoll(t *testing.T, deadline time.Time, session *harness.Session) (mcpserver.ListAgentsOut, string) {
	t.Helper()
	return pollDecode[mcpserver.ListAgentsOut](t, deadline, session, "list_agents", nil)
}

func pairJoin(t *testing.T, session *harness.Session, topic string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.TopicCallWaitBound, "join_topic "+topic, func(deadline time.Time) (bool, string) {
		r, err := session.PollCallWithin(t, deadline, harness.TopicCallPollBound, "join_topic", map[string]any{"name": topic})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		return true, ""
	})
}

func pairBrokerByAlias(out mcpserver.ListBrokersOut, alias string) (mcpserver.BrokerOut, bool) {
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

func pairSplitAddress(address string) (name, alias string) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return address, ""
	}
	return address[:at], address[at+1:]
}

func pairIsFingerprint(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func pairCheckOraclePeer(t *testing.T, node *harness.Node, alias string, role localpb.PeerRole) {
	t.Helper()
	resp, detail := node.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers through the local interface: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if broker.GetAlias() != alias {
			continue
		}
		if !broker.GetIsPeer() {
			t.Fatalf("the local interface does not mark %s as a peer", alias)
		}
		if broker.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			t.Fatalf("the local interface reports %s as %v, want CONNECTED", alias, broker.GetStatus())
		}
		if broker.GetRole() != role {
			t.Fatalf("the local interface reports role %v for %s, want %v", broker.GetRole(), alias, role)
		}
		return
	}
	t.Fatalf("the local interface does not list %s", alias)
}

func pairOracleBrokerCount(t *testing.T, node *harness.Node) int {
	t.Helper()
	resp, detail := node.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers through the local interface: %s", detail.GetMessage())
	}
	return len(resp.GetBrokers())
}

func pairOracleStatus(t *testing.T, node *harness.Node, alias string) (localpb.BrokerStatus, string) {
	t.Helper()
	resp, detail := node.Oracle().ListBrokers(t)
	if detail != nil {
		return localpb.BrokerStatus_BROKER_STATUS_UNSPECIFIED, detail.GetMessage()
	}
	for _, broker := range resp.GetBrokers() {
		if broker.GetAlias() == alias {
			return broker.GetStatus(), ""
		}
	}
	return localpb.BrokerStatus_BROKER_STATUS_UNSPECIFIED, "missing"
}

func pairWaitOraclePeer(t *testing.T, node *harness.Node, alias string, role localpb.PeerRole, bound time.Duration) {
	t.Helper()
	harness.Eventually(t, bound, "the local interface reports "+alias+" connected", func() (bool, string) {
		resp, detail := node.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() != alias {
				continue
			}
			if broker.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "status is not CONNECTED"
			}
			if broker.GetRole() != role {
				return false, fmt.Sprintf("role is %v, want %v", broker.GetRole(), role)
			}
			return true, ""
		}
		return false, "the peer is not listed"
	})
}
