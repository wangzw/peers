//go:build e2e

package e2e

import (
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
	"github.com/wangzw/peers/test/e2e/harness"
)

// pfuStartBroker starts a Broker on node and fails when it does not become
// ready.
func pfuStartBroker(t *testing.T, node *harness.Node, spec harness.BrokerSpec) {
	t.Helper()
	start := node.StartBroker(t, spec)
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

// pfuShownAddress returns the address node advertises on the flat network from
// key's shown addresses.
func pfuShownAddress(t *testing.T, c *harness.Cluster, node string, key mcpserver.CreatePairingKeyOut) string {
	t.Helper()
	want := net.JoinHostPort(c.Addr(node, "net"), "17443")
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

// TestREQBrokerConfig173_EarlierPeersFile checks that a data directory whose
// peers.json an earlier release wrote keeps its peers and roles, re-establishes
// the links a dialer initiates at the pairing address, and dials only that
// pairing address after the upgrade.
func TestREQBrokerConfig173_EarlierPeersFile(t *testing.T) {
	t.Parallel()

	t.Run("dialer and acceptor links after upgrade", func(t *testing.T) {
		t.Parallel()
		image := harness.ReleaseImage(t, "v0.16.1")
		c := harness.Up(t, harness.TopoFlat(3).
			WithHostImage("hostA", image).
			WithHostImage("hostB", image).
			WithHostImage("hostC", image))
		aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		configA := harness.ConfigYAML(lkConfig(), c.SelfAdvertise("hostA", "net"), "broker:\n  alias: hostA.peer\n")
		configB := harness.ConfigYAML(lkConfig(), c.SelfAdvertise("hostB", "net"), "broker:\n  alias: hostB.peer\n")
		configC := harness.ConfigYAML(lkConfig(), c.SelfAdvertise("hostC", "net"), "broker:\n  alias: hostC.peer\n")
		pfuStartBroker(t, aNode, harness.BrokerSpec{ConfigYAML: configA})
		pfuStartBroker(t, bNode, harness.BrokerSpec{ConfigYAML: configB})
		pfuStartBroker(t, cNode, harness.BrokerSpec{ConfigYAML: configC})
		opA, opB, opC := lkOperator(t, aNode), lkOperator(t, bNode), lkOperator(t, cNode)
		defer opB.End(t)
		defer opC.End(t)

		// A initiates with B, so A is B's dialer; C initiates with A, so A is
		// C's acceptor.
		keyB := lkCreateKey(t, opB)
		lkConnect(t, opA, pfuShownAddress(t, c, "hostB", keyB), keyB.Key).MustOK(t)
		keyA := lkCreateKey(t, opA)
		lkConnect(t, opC, pfuShownAddress(t, c, "hostA", keyA), keyA.Key).MustOK(t)
		pairWaitOraclePeer(t, aNode, "hostB.peer", localpb.PeerRole_PEER_ROLE_DIALER, lkRelinkBound)
		pairWaitOraclePeer(t, aNode, "hostC.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, lkRelinkBound)
		pairWaitOraclePeer(t, bNode, "hostA.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, lkRelinkBound)
		pairWaitOraclePeer(t, cNode, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER, lkRelinkBound)

		opA.End(t)
		aNode.StopBroker(t, syscall.SIGTERM)
		peersPath := filepath.Join(aNode.AccountHome(), ".peers", "peers.json")
		peersBefore := aNode.ReadFile(t, peersPath)
		raInstallUnderTest(t, c, "hostA")
		pfuStartBroker(t, aNode, harness.BrokerSpec{Path: underTestPath})

		// Within one minute A lists B and C with their roles and re-establishes
		// both links without user action or a pairing key.
		pairWaitOraclePeer(t, aNode, "hostB.peer", localpb.PeerRole_PEER_ROLE_DIALER, time.Minute)
		pairWaitOraclePeer(t, aNode, "hostC.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, time.Minute)
		pairWaitOraclePeer(t, bNode, "hostA.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, time.Minute)
		pairWaitOraclePeer(t, cNode, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER, time.Minute)
		if peersAfter := aNode.ReadFile(t, peersPath); string(peersAfter) != string(peersBefore) {
			t.Fatal("A's peers.json changed although no management operation ran")
		}
	})

	t.Run("attempts use the pairing address only", func(t *testing.T) {
		t.Parallel()
		image := harness.ReleaseImage(t, "v0.16.1")
		c := harness.Up(t, harness.TopoFlat(2).
			WithHostImage("hostA", image).
			WithHostImage("hostB", image))
		aNode, dNode := c.Node("hostA"), c.Node("hostB")

		// D listens on an internal address; A1 and A2 are forwarded addresses on
		// D's node, so the test tools record the connections A makes to each.
		dIP := c.Addr("hostB", "net")
		a1 := net.JoinHostPort(dIP, "17443")
		a2 := net.JoinHostPort(dIP, "18443")
		internal := "127.0.0.1:19443"
		fwdA1 := c.StartForward(t, "hostB", "a1", harness.ForwardSpec{Listen: a1, Upstream: internal})
		fwdA2 := c.StartForward(t, "hostB", "a2", harness.ForwardSpec{Listen: a2, Upstream: internal})

		dConfig := func(extra string) string {
			cfg := "broker:\n  alias: hostD.peer\n  listen: \"" + internal + "\"\n  advertise: \"" + a1 + "\"\n"
			if extra != "" {
				cfg += "  advertise_extra: [" + extra + "]\n"
			}
			return harness.ConfigYAML(lkConfig(), cfg)
		}
		pfuStartBroker(t, dNode, harness.BrokerSpec{ConfigYAML: dConfig("")})
		aConfig := harness.ConfigYAML(lkConfig(), "broker:\n  alias: hostA.peer\n")
		pfuStartBroker(t, aNode, harness.BrokerSpec{ConfigYAML: aConfig})
		opA, opD := lkOperator(t, aNode), lkOperator(t, dNode)

		keyD := lkCreateKey(t, opD)
		lkConnect(t, opA, a1, keyD.Key).MustOK(t)
		pairWaitOraclePeer(t, aNode, "hostD.peer", localpb.PeerRole_PEER_ROLE_DIALER, lkRelinkBound)
		pairWaitOraclePeer(t, dNode, "hostA.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, lkRelinkBound)
		dFP := alIdentityFingerprint(t, dNode)

		// D advertises A2 after pairing: A, still the earlier release, records A2
		// with the relationship's observations.
		opD.End(t)
		dNode.StopBroker(t, syscall.SIGTERM)
		pfuStartBroker(t, dNode, harness.BrokerSpec{ConfigYAML: dConfig(a2)})
		opD = lkOperator(t, dNode)
		defer opD.End(t)
		harness.Eventually(t, lkRelinkBound, "A learns D's second address", func() (bool, string) {
			for _, broker := range lkPeers(t, aNode) {
				if broker.GetAlias() != "hostD.peer" {
					continue
				}
				addrs := lkAddressStrings(broker.GetAdvertisedAddresses())
				want := []string{"direct " + a1, "direct " + a2}
				if strings.Join(addrs, ",") != strings.Join(want, ",") {
					return false, fmt.Sprintf("addresses are %v, want %v", addrs, want)
				}
				return true, ""
			}
			return false, "D is not listed"
		})
		peersPath := filepath.Join(aNode.AccountHome(), ".peers", "peers.json")
		harness.Eventually(t, lkWaitBound, "A's earlier peers.json holds A2", func() (bool, string) {
			if strings.Contains(string(aNode.ReadFile(t, peersPath)), a2) {
				return true, ""
			}
			return false, "peers.json does not mention " + a2
		})

		// D now listens only at A2: the A1 forwarder is replaced by one whose
		// upstream is closed, so A1 records attempts without ever reaching D.
		fwdA1.Stop(t)
		deadA1 := c.StartForward(t, "hostB", "a1dead", harness.ForwardSpec{Listen: a1, Upstream: "127.0.0.1:1"})

		opA.End(t)
		aNode.StopBroker(t, syscall.SIGTERM)
		oldPeers := aNode.ReadFile(t, peersPath)
		a1Baseline := len(deadA1.Conns(t))
		a2Baseline := len(fwdA2.Conns(t))
		raInstallUnderTest(t, c, "hostA")
		pfuStartBroker(t, aNode, harness.BrokerSpec{Path: underTestPath})

		// A lists D with its role and keeps dialing only the pairing address A1.
		harness.Eventually(t, harness.EventTimeout, "A lists D as its dialer after the upgrade", func() (bool, string) {
			resp, detail := aNode.Oracle().ListBrokers(t)
			if detail != nil {
				return false, detail.GetMessage()
			}
			for _, broker := range resp.GetBrokers() {
				if hex.EncodeToString(broker.GetFingerprint()) != dFP {
					continue
				}
				if broker.GetRole() != localpb.PeerRole_PEER_ROLE_DIALER {
					return false, fmt.Sprintf("role is %v, want dialer", broker.GetRole())
				}
				if broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
					return false, "the link is connected although D is unreachable at A1"
				}
				return true, ""
			}
			return false, "D is not listed"
		})
		harness.Eventually(t, harness.EventTimeout, "A's attempts reach A1", func() (bool, string) {
			if n := len(deadA1.Conns(t)); n <= a1Baseline {
				return false, fmt.Sprintf("%d connections arrived at A1, want more than %d", n, a1Baseline)
			}
			return true, ""
		})
		harness.Consistently(t, 3*time.Second, "no attempt reaches A2", func() (bool, string) {
			if n := len(fwdA2.Conns(t)); n != a2Baseline {
				return false, fmt.Sprintf("%d connections arrived at A2, want %d", n, a2Baseline)
			}
			return true, ""
		})
		if after := aNode.ReadFile(t, peersPath); string(after) != string(oldPeers) {
			t.Fatal("A's peers.json changed although no management operation ran")
		}

		// Pairing again with a key D generates brings the link up at A2.
		key2 := lkCreateKey(t, opD)
		opA = raOperator(t, aNode, underTestPath)
		defer opA.End(t)
		lkConnect(t, opA, a2, key2.Key).MustOK(t)
		pairWaitOraclePeer(t, aNode, "hostD.peer", localpb.PeerRole_PEER_ROLE_DIALER, lkRelinkBound)
		pairWaitOraclePeer(t, dNode, "hostA.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, lkRelinkBound)
		if got := len(fwdA2.Conns(t)); got <= a2Baseline {
			t.Fatalf("connections through A2 after pairing = %d, want more than %d", got, a2Baseline)
		}
	})
}
