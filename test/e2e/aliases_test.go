//go:build e2e

package e2e

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

const alWaitBound = harness.EventTimeout

const alRelinkBound = harness.FastReconnectMax + harness.FastDialTimeout + harness.EventTimeout

const alTopic = "t"

// TestAliases covers fingerprint stability, the default and configured alias, a
// Broker whose own alias equals a peer's, and unpairing by alias or prefix on a
// flat network.
func TestAliases(t *testing.T) {
	t.Parallel()
	// The default alias takes the first dot-separated label, so the topology's
	// hostname carries a domain.
	topo := harness.TopoFlat(2).
		WithHostImage("hostA", harness.AccountImage(t, "alice")).
		WithHostname("hostA", "hostA.example.com")
	c := harness.Up(t, topo)

	// hostA's image carries the alice account with the peer uid and home
	// directory; the Broker and sessions it starts run as alice.
	if got := strings.TrimSpace(c.Node("hostA").Exec(t, []string{"getent", "passwd", "alice"}, nil).Stdout); got == "" {
		t.Fatalf("hostA's account database has no alice entry")
	}

	nodes := map[string]*harness.Node{}
	for _, name := range []string{"hostA", "hostB"} {
		nodes[name] = c.Node(name)
		alStartBroker(t, nodes[name], alConfig())
	}
	ops := map[string]*harness.Session{}
	for _, name := range []string{"hostA", "hostB"} {
		ops[name] = alOperator(t, nodes[name])
	}
	xNode, yNode := nodes["hostA"], nodes["hostB"]
	opX, opY := ops["hostA"], ops["hostB"]

	x1 := alSession(t, xNode, "x1")
	y1 := alSession(t, yNode, "y1")
	defer func() {
		x1.End(t)
		y1.End(t)
	}()

	// X is the dialer: it pairs with Y, so changing X's own listener keeps X
	// responsible for rebuilding the link.
	pk := alCreateKey(t, opY)
	alConnect(t, opX, alShownAddress(t, c, "hostB", pk.Addresses), pk.Key).MustOK(t)
	alWaitConnected(t, xNode, "hostB.peer", alRelinkBound)
	alWaitConnected(t, yNode, "hostA.alice", alRelinkBound)

	t.Run("REQ-broker-pairing-002 default alias", func(t *testing.T) {
		alWaitAgentSuffix(t, y1, "x1", "@hostA.alice", harness.ListAgentsWaitBound)

		alRestart(t, c, "hostA", alConfig("broker:\n  advertise: a.example:443\n"), opX, x1)
		opX = alOperator(t, xNode)
		x1 = alSession(t, xNode, "x1")
		alWaitConnected(t, yNode, "hostA.alice", alRelinkBound)
		alWaitAgentSuffix(t, y1, "x1", "@hostA.alice", harness.ListAgentsWaitBound)

		alRestart(t, c, "hostA", alConfig("broker:\n  listen: \":17444\"\n"), opX, x1)
		opX = alOperator(t, xNode)
		x1 = alSession(t, xNode, "x1")
		alWaitConnected(t, yNode, "hostA.alice", alRelinkBound)
		alWaitAgentSuffix(t, y1, "x1", "@hostA.alice", harness.ListAgentsWaitBound)

		alRestart(t, c, "hostA", alConfig("broker:\n  listen: \"\"\n"), opX, x1)
		opX = alOperator(t, xNode)
		x1 = alSession(t, xNode, "x1")
		alWaitConnected(t, yNode, "hostA.alice", alRelinkBound)
		alWaitAgentSuffix(t, y1, "x1", "@hostA.alice", harness.ListAgentsWaitBound)
	})

	t.Run("REQ-broker-pairing-003 configured alias", func(t *testing.T) {
		alRestart(t, c, "hostA", alConfig("broker:\n  alias: build-box\n"), opX, x1)
		opX = alOperator(t, xNode)
		x1 = alSession(t, xNode, "x1")
		alWaitConnected(t, yNode, "build-box", alRelinkBound)

		self := alSelfAddress(t, x1, "x1")
		if !strings.HasSuffix(self, "@build-box") {
			t.Fatalf("self_address = %q, want it to end with @build-box", self)
		}
		alWaitAgentSuffix(t, y1, "x1", "@build-box", harness.ListAgentsWaitBound)
	})

	t.Run("REQ-broker-pairing-001 fingerprint stable", func(t *testing.T) {
		own := alIdentityFingerprint(t, xNode)
		if got := alOnlyPeerFingerprint(t, yNode); got != own {
			t.Fatalf("Y sees X's fingerprint as %q, want %q", got, own)
		}

		alRestart(t, c, "hostA", alConfig("broker:\n  alias: build-box\n"), opX, x1)
		opX = alOperator(t, xNode)
		x1 = alSession(t, xNode, "x1")
		alWaitConnected(t, yNode, "build-box", alRelinkBound)
		if got := alOnlyPeerFingerprint(t, yNode); got != own {
			t.Fatalf("the fingerprint changed after a restart: %q, want %q", got, own)
		}

		alRestart(t, c, "hostA", alConfig("broker:\n  alias: x2\n"), opX, x1)
		opX = alOperator(t, xNode)
		x1 = alSession(t, xNode, "x1")
		alWaitConnected(t, yNode, "x2", alRelinkBound)
		if got := alOnlyPeerFingerprint(t, yNode); got != own {
			t.Fatalf("the fingerprint changed after an alias change: %q, want %q", got, own)
		}

		alRestart(t, c, "hostA", alConfig("broker:\n  alias: x2\n  listen: \":17444\"\n"), opX, x1)
		opX = alOperator(t, xNode)
		x1 = alSession(t, xNode, "x1")
		alWaitConnected(t, yNode, "x2", alRelinkBound)
		if got := alOnlyPeerFingerprint(t, yNode); got != own {
			t.Fatalf("the fingerprint changed after a listen change: %q, want %q", got, own)
		}
	})

	t.Run("REQ-broker-pairing-056 own alias equal to a peer", func(t *testing.T) {
		alSetConfig(t, opX, "broker.alias", "hostB.peer")
		if got := alConfigValue(t, opX, "broker.alias"); got != "hostB.peer" {
			t.Fatalf("broker.alias = %q after set_config, want hostB.peer", got)
		}
		alWaitSelfSuffix(t, x1, "@hostB.peer", harness.ListAgentsWaitBound)
		alWaitAgentSuffix(t, x1, "y1", "@hostB.peer", harness.ListAgentsWaitBound)

		// Set it back, then adopt the same value again by editing the file: no
		// restart is needed.
		alSetConfig(t, opX, "broker.alias", "x2")
		xNode.WriteConfig(t, alConfig("broker:\n  alias: hostB.peer\n  listen: \":17444\"\n"))
		alWaitSelfSuffix(t, x1, "@hostB.peer", harness.ListAgentsWaitBound)
		alWaitAgentSuffix(t, x1, "y1", "@hostB.peer", harness.ListAgentsWaitBound)
		if got := alConfigValue(t, opX, "broker.alias"); got != "hostB.peer" {
			t.Fatalf("broker.alias = %q after the file edit, want hostB.peer", got)
		}
	})

	t.Run("REQ-broker-pairing-057 unpair by alias or prefix", func(t *testing.T) {
		pair := harness.Up(t, harness.TopoFlat(3))
		aNode, bNode, cNode := pair.Node("hostA"), pair.Node("hostB"), pair.Node("hostC")
		alStartBroker(t, aNode, alConfig())
		alStartBroker(t, bNode, alConfig("broker:\n  alias: hostB\n"))
		alStartBroker(t, cNode, alConfig("broker:\n  alias: hostB\n"))
		aOp, bOp, cOp := alOperator(t, aNode), alOperator(t, bNode), alOperator(t, cNode)
		defer func() {
			aOp.End(t)
			bOp.End(t)
			cOp.End(t)
		}()

		pairWith := func(op *harness.Session, nodeName string) {
			t.Helper()
			key := alCreateKey(t, op)
			alConnect(t, aOp, alShownAddress(t, pair, nodeName, key.Addresses), key.Key).MustOK(t)
		}
		pairWith(bOp, "hostB")
		pairWith(cOp, "hostC")
		alWaitPeerCount(t, aNode, 2, alRelinkBound)

		bFP := alIdentityFingerprint(t, bNode)
		cFP := alIdentityFingerprint(t, cNode)

		r := aOp.Call(t, "disconnect_broker", map[string]any{"broker": "hostB"})
		r.MustCode(t, "ambiguous")
		for _, want := range []string{"hostB (" + bFP + ")", "hostB (" + cFP + ")"} {
			if !strings.Contains(r.Text, want) {
				t.Fatalf("the ambiguous refusal %q does not name %q", r.Text, want)
			}
		}
		alWaitPeerCount(t, aNode, 2, harness.EventTimeout)

		aOp.Call(t, "disconnect_broker", map[string]any{"broker": strings.ToUpper(bFP[:8])}).MustOK(t)
		alWaitPeerCount(t, aNode, 1, alRelinkBound)
		if got := alOnlyPeerFingerprint(t, aNode); got != cFP {
			t.Fatalf("after disconnecting B by prefix the remaining peer is %s, want C %s", got, cFP)
		}

		// The full 64-digit fingerprint unpairs exactly the peer it names.
		pairWith(bOp, "hostB")
		alWaitPeerCount(t, aNode, 2, alRelinkBound)
		aOp.Call(t, "disconnect_broker", map[string]any{"broker": bFP}).MustOK(t)
		alWaitPeerCount(t, aNode, 1, alRelinkBound)
		if got := alOnlyPeerFingerprint(t, aNode); got != cFP {
			t.Fatalf("after disconnecting B by fingerprint the remaining peer is %s, want C %s", got, cFP)
		}

		aOp.Call(t, "disconnect_broker", map[string]any{"broker": "hostB"}).MustOK(t)
		alWaitPeerCount(t, aNode, 0, alRelinkBound)

		// The terminal command behaves the same way.
		pairWith(bOp, "hostB")
		pairWith(cOp, "hostC")
		alWaitPeerCount(t, aNode, 2, alRelinkBound)
		res := aNode.Exec(t, []string{"peers", "broker", "disconnect", "hostB"}, nil)
		if res.ExitCode != 1 || !strings.Contains(res.Stderr, "hostB ("+bFP+")") || !strings.Contains(res.Stderr, "hostB ("+cFP+")") {
			t.Fatalf("ambiguous disconnect exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		alWaitPeerCount(t, aNode, 2, harness.EventTimeout)
		if res := aNode.Exec(t, []string{"peers", "broker", "disconnect", strings.ToUpper(bFP[:8])}, nil); res.ExitCode != 0 {
			t.Fatalf("disconnect by prefix exited %d\nstderr:\n%s", res.ExitCode, res.Stderr)
		}
		alWaitPeerCount(t, aNode, 1, alRelinkBound)
		if res := aNode.Exec(t, []string{"peers", "broker", "disconnect", "hostB"}, nil); res.ExitCode != 0 {
			t.Fatalf("disconnect by alias exited %d\nstderr:\n%s", res.ExitCode, res.Stderr)
		}
		alWaitPeerCount(t, aNode, 0, alRelinkBound)
	})
}

// TestLongHostnameAlias checks that a long hostname is shortened before the
// account so the default alias stays at most 24 characters.
func TestLongHostnameAlias(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(2).WithHostname("hostA", "abcdefghijklmnopqrstuvwxyz0123"))
	xNode, yNode := c.Node("hostA"), c.Node("hostB")
	alStartBroker(t, xNode, alConfig())
	alStartBroker(t, yNode, alConfig())
	opX, opY := alOperator(t, xNode), alOperator(t, yNode)

	x1 := alSession(t, xNode, "x1")
	y1 := alSession(t, yNode, "y1")
	defer func() {
		x1.End(t)
		y1.End(t)
	}()

	key := alCreateKey(t, opY)
	alConnect(t, opX, alShownAddress(t, c, "hostB", key.Addresses), key.Key).MustOK(t)
	alWaitConnected(t, yNode, "abcdefghijklmnopqrs.peer", alRelinkBound)

	alWaitAgentSuffix(t, y1, "x1", "@abcdefghijklmnopqrs.peer", harness.ListAgentsWaitBound)
	if self := alSelfAddress(t, x1, "x1"); !strings.HasSuffix(self, "@abcdefghijklmnopqrs.peer") {
		t.Fatalf("self_address = %q, want it to end with @abcdefghijklmnopqrs.peer", self)
	}
}

func alConfig(parts ...string) string {
	return harness.ConfigYAML(append([]string{harness.FastTimers}, parts...)...)
}

func alStartBroker(t *testing.T, node *harness.Node, config string) {
	t.Helper()
	start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func alRestart(t *testing.T, c *harness.Cluster, node string, config string, stop ...*harness.Session) {
	t.Helper()
	for _, s := range stop {
		s.End(t)
	}
	n := c.Node(node)
	n.StopBroker(t, syscall.SIGTERM)
	alStartBroker(t, n, config)
}

func alOperator(t *testing.T, node *harness.Node) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, alWaitBound)
	return s
}

func alSession(t *testing.T, node *harness.Node, name string) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true})
	registrationWaitRegistered(t, s, name)
	s.Call(t, "join_topic", map[string]any{"name": alTopic}).MustOK(t)
	return s
}

func alCreateKey(t *testing.T, op *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := op.Call(t, "create_pairing_key", map[string]any{})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func alConnect(t *testing.T, op *harness.Session, address, key string) harness.Result {
	t.Helper()
	return op.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
}

func alConfigValue(t *testing.T, s *harness.Session, key string) string {
	t.Helper()
	r := s.Call(t, "get_config", map[string]any{"key": key})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.GetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding get_config: %v", err)
	}
	for _, entry := range out.Entries {
		if entry.Key == key {
			return entry.Value
		}
	}
	t.Fatalf("get_config returned no entry for %q", key)
	return ""
}

// alWaitPeerCount waits until node lists exactly n peers, all connected.
func alWaitPeerCount(t *testing.T, node *harness.Node, n int, bound time.Duration) {
	t.Helper()
	harness.Eventually(t, bound, fmt.Sprintf("the node lists %d connected peers", n), func() (bool, string) {
		peers := alPeers(t, node)
		if len(peers) != n {
			return false, fmt.Sprintf("it lists %d peers", len(peers))
		}
		for _, peer := range peers {
			if peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, fmt.Sprintf("peer %x is not connected", peer.GetFingerprint())
			}
		}
		return true, ""
	})
}

func alSetConfig(t *testing.T, s *harness.Session, key, value string) {
	t.Helper()
	s.Call(t, "set_config", map[string]any{"key": key, "value": value}).MustOK(t)
}

func alShownAddress(t *testing.T, c *harness.Cluster, node string, shown []string) string {
	t.Helper()
	want := net.JoinHostPort(c.Addr(node, "net"), "17443")
	for _, address := range shown {
		if address == want {
			return address
		}
	}
	if len(shown) > 0 {
		return shown[0]
	}
	t.Fatalf("create_pairing_key returned no shown address")
	return ""
}

func alPeers(t *testing.T, node *harness.Node) []*localpb.BrokerInfo {
	t.Helper()
	resp, detail := node.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("list_brokers: %s", detail.GetMessage())
	}
	return resp.GetBrokers()
}

func alWaitConnected(t *testing.T, node *harness.Node, alias string, bound time.Duration) {
	t.Helper()
	harness.Eventually(t, bound, "the link to "+alias+" is connected", func() (bool, string) {
		resp, detail := node.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, peer := range resp.GetBrokers() {
			if peer.GetAlias() != alias {
				continue
			}
			if peer.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, fmt.Sprintf("status is %s", peer.GetStatus())
			}
			return true, ""
		}
		return false, "the peer is not listed"
	})
}

func alOnlyPeerFingerprint(t *testing.T, node *harness.Node) string {
	t.Helper()
	peers := alPeers(t, node)
	if len(peers) != 1 {
		t.Fatalf("node has %d peers, want exactly one", len(peers))
	}
	return hex.EncodeToString(peers[0].GetFingerprint())
}

func alIdentityFingerprint(t *testing.T, node *harness.Node) string {
	t.Helper()
	path := filepath.Join(node.AccountHome(), ".peers", "identity.crt")
	data := node.ReadFile(t, path)
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("%s is not a PEM certificate", path)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

func alWaitAgentSuffix(t *testing.T, s *harness.Session, name, suffix string, bound time.Duration) {
	t.Helper()
	harness.EventuallyPoll(t, bound, "the address of "+name+" ends with "+suffix, func(deadline time.Time) (bool, string) {
		r, err := s.PollCall(t, deadline, "list_agents", map[string]any{})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
		if err != nil {
			return false, err.Error()
		}
		for _, agent := range out.Agents {
			if alAgentName(agent.Address) != name {
				continue
			}
			if strings.HasSuffix(agent.Address, suffix) {
				return true, ""
			}
			return false, fmt.Sprintf("address is %q", agent.Address)
		}
		return false, "the agent is not listed"
	})
}

// alWaitSelfSuffix waits until the session's own registered address ends with
// suffix.
func alWaitSelfSuffix(t *testing.T, s *harness.Session, suffix string, bound time.Duration) {
	t.Helper()
	harness.EventuallyPoll(t, bound, "self_address ends with "+suffix, func(deadline time.Time) (bool, string) {
		out, state := registrationListAgentsInWait(t, s, deadline, nil)
		if state != "" {
			return false, state
		}
		if strings.HasSuffix(out.Self, suffix) {
			return true, ""
		}
		return false, fmt.Sprintf("self_address is %q", out.Self)
	})
}

func alSelfAddress(t *testing.T, s *harness.Session, name string) string {
	t.Helper()
	return registrationWaitRegistered(t, s, name).Self
}

func alSelfUniqueAddress(t *testing.T, s *harness.Session, name string) string {
	t.Helper()
	return registrationWaitRegistered(t, s, name).SelfUniqueAddress
}

// An address is "<name> [ref]@<alias>"; the ref exists only while two agents
// share a name.
func alAgentName(address string) string {
	before, _, _ := strings.Cut(address, "@")
	if i := strings.Index(before, " ["); i >= 0 {
		before = before[:i]
	}
	return strings.TrimSpace(before)
}
