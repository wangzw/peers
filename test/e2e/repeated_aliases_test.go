//go:build e2e

package e2e

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

const raWaitBound = harness.EventTimeout

const raRelinkBound = harness.FastReconnectMax + harness.FastDialTimeout + harness.EventTimeout

const raTopic = "t"

// underTestPath is where the test copies the working tree's peers binary on a
// node running another release's image, so that node can start this build on
// its own data directory.
const underTestPath = "/home/peer/peers-under-test"

// TestRepeatedAliases covers pairing when aliases repeat, a peer renaming into
// another peer's alias, and a data directory moving between release 0.6.3 and
// this build.
func TestRepeatedAliases(t *testing.T) {
	t.Parallel()
	t.Run("REQ-broker-pairing-054 pairing with a repeated alias", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(4))
		aNode, bNode, cNode, dNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
		raStartBroker(t, aNode, harness.BrokerSpec{ConfigYAML: alConfig()})
		raStartBroker(t, bNode, harness.BrokerSpec{ConfigYAML: alConfig("broker:\n  alias: macbook\n")})
		raStartBroker(t, cNode, harness.BrokerSpec{ConfigYAML: alConfig("broker:\n  alias: macbook\n")})
		// D reports the alias B and C report.
		raStartBroker(t, dNode, harness.BrokerSpec{ConfigYAML: alConfig("broker:\n  alias: macbook\n")})
		aOp, bOp, cOp, dOp := alOperator(t, aNode), alOperator(t, bNode), alOperator(t, cNode), alOperator(t, dNode)

		// A initiates with B and with C, whose alias B already reports.
		keyB := alCreateKey(t, bOp)
		rB := alConnect(t, aOp, alShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key)
		rB.MustOK(t)
		outB := raDecodeConnect(t, rB)
		if outB.Alias != "macbook" || outB.Fingerprint != alIdentityFingerprint(t, bNode) {
			t.Fatalf("connecting B returned (%q, %q), want (macbook, %q)",
				outB.Alias, outB.Fingerprint, alIdentityFingerprint(t, bNode))
		}
		keyC := alCreateKey(t, cOp)
		rC := alConnect(t, aOp, alShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key)
		rC.MustOK(t)
		outC := raDecodeConnect(t, rC)
		if outC.Alias != "macbook" || outC.Fingerprint != alIdentityFingerprint(t, cNode) {
			t.Fatalf("connecting C returned (%q, %q), want (macbook, %q)",
				outC.Alias, outC.Fingerprint, alIdentityFingerprint(t, cNode))
		}

		// D, reporting macbook too, initiates the pairing with A.
		keyA := alCreateKey(t, aOp)
		alConnect(t, dOp, alShownAddress(t, c, "hostA", keyA.Addresses), keyA.Key).MustOK(t)

		peers := raWaitPeerAliases(t, aNode, []string{"macbook", "macbook", "macbook"}, raRelinkBound)
		fpB, okB := raPeerFingerprint(peers, alIdentityFingerprint(t, bNode))
		fpC, okC := raPeerFingerprint(peers, alIdentityFingerprint(t, cNode))
		fpD, okD := raPeerFingerprint(peers, alIdentityFingerprint(t, dNode))
		if !okB || !okC || !okD {
			t.Fatalf("A's peers = %v, want B, C and D by fingerprint", peers)
		}

		a1 := alSession(t, aNode, "a1")
		b1 := alSession(t, bNode, "b1")
		c1 := alSession(t, cNode, "c1")
		d1 := alSession(t, dNode, "d1")
		defer func() {
			a1.End(t)
			b1.End(t)
			c1.End(t)
			d1.End(t)
		}()

		alWaitAgentSuffix(t, a1, "b1", "@macbook", harness.ListAgentsWaitBound)
		alWaitAgentSuffix(t, a1, "c1", "@macbook", harness.ListAgentsWaitBound)
		alWaitAgentSuffix(t, a1, "d1", "@macbook", harness.ListAgentsWaitBound)

		out, state := vrListAgents(t, a1)
		if state != "" {
			t.Fatalf("list_agents on A: %s", state)
		}
		for _, want := range []struct {
			name   string
			prefix string
		}{{"b1", fpB}, {"c1", fpC}, {"d1", fpD}} {
			entry, ok := vrFindAgent(out, want.name)
			if !ok {
				t.Fatalf("A does not list %s", want.name)
			}
			if suffix := "@" + want.prefix[:12]; !strings.HasSuffix(entry.UniqueAddress, suffix) {
				t.Fatalf("%s's unique address = %q, want the suffix %q", want.name, entry.UniqueAddress, suffix)
			}
		}

		// A peer may report A's own alias: unpair D, give it A's alias, and let
		// it initiate again.
		aOp.Call(t, "disconnect_broker", map[string]any{"broker": fpD}).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"macbook", "macbook"}, raRelinkBound)
		dOp.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "hostA.peer"}).MustOK(t)
		keyA2 := alCreateKey(t, aOp)
		alConnect(t, dOp, alShownAddress(t, c, "hostA", keyA2.Addresses), keyA2.Key).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"macbook", "macbook", "hostA.peer"}, raRelinkBound)
		alWaitAgentSuffix(t, a1, "d1", "@hostA.peer", harness.ListAgentsWaitBound)
	})

	t.Run("REQ-broker-pairing-054 pairing through the command line", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		raStartBroker(t, aNode, harness.BrokerSpec{ConfigYAML: alConfig()})
		// B reports A's own alias, hostname and account in user mode.
		raStartBroker(t, bNode, harness.BrokerSpec{ConfigYAML: alConfig("broker:\n  alias: hostA.peer\n")})
		bOp := alOperator(t, bNode)

		key := alCreateKey(t, bOp)
		address := alShownAddress(t, c, "hostB", key.Addresses)
		res := aNode.Exec(t, []string{"peers", "broker", "connect", address, "--key", key.Key}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker connect exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		raWaitPeerAliases(t, aNode, []string{"hostA.peer"}, raRelinkBound)
		raWaitPeerAliases(t, bNode, []string{"hostA.peer"}, raRelinkBound)
	})

	t.Run("REQ-broker-pairing-055 a peer renames into another peer's alias", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(3))
		aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		raStartBroker(t, aNode, harness.BrokerSpec{ConfigYAML: alConfig()})
		raStartBroker(t, bNode, harness.BrokerSpec{ConfigYAML: alConfig("broker:\n  alias: hostB\n")})
		raStartBroker(t, cNode, harness.BrokerSpec{ConfigYAML: alConfig("broker:\n  alias: hostC\n")})
		aOp, bOp, cOp := alOperator(t, aNode), alOperator(t, bNode), alOperator(t, cNode)

		keyB := alCreateKey(t, bOp)
		alConnect(t, aOp, alShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
		keyC := alCreateKey(t, cOp)
		alConnect(t, aOp, alShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostC"}, raRelinkBound)

		a1 := alSession(t, aNode, "a1")
		b1 := alSession(t, bNode, "b1")
		c1 := alSession(t, cNode, "c1")
		defer func() {
			a1.End(t)
			b1.End(t)
			c1.End(t)
		}()
		alWaitAgentSuffix(t, a1, "b1", "@hostB", harness.ListAgentsWaitBound)

		out, state := vrListAgents(t, a1)
		if state != "" {
			t.Fatalf("list_agents on A: %s", state)
		}
		before, ok := vrFindAgent(out, "b1")
		if !ok || before.UniqueAddress == "" {
			t.Fatalf("A does not list b1 with a unique address: %v", out.Agents)
		}
		fpB := alIdentityFingerprint(t, bNode)

		bOp.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "hostC"}).MustOK(t)

		raWaitPeerAliases(t, aNode, []string{"hostC", "hostC"}, raRelinkBound)
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A shows b1 under hostC", func(deadline time.Time) (bool, string) {
			out, state := vrListAgentsPoll(t, deadline, a1)
			if state != "" {
				return false, state
			}
			entry, ok := vrFindAgent(out, "b1")
			if !ok {
				return false, "b1 is not listed"
			}
			if !strings.HasSuffix(entry.Address, "@hostC") {
				return false, "b1's address is " + entry.Address
			}
			if entry.UniqueAddress != before.UniqueAddress {
				return false, fmt.Sprintf("b1's unique address changed from %q to %q", before.UniqueAddress, entry.UniqueAddress)
			}
			return true, ""
		})

		marker := vrMark("renamed-")
		selfA := alSelfAddress(t, a1, "a1")
		b1.Call(t, "send_message", map[string]any{"to": selfA, "message": marker}).MustOK(t)
		frame := a1.WaitFrame(t, raWaitBound)
		if !senderFieldHas(t, frame.FromName, "b1@hostC") {
			t.Fatalf("the message is signed %q, want b1@hostC and a fingerprint", frame.FromName)
		}
		if got := senderFingerprint(t, frame.FromName); got != fpB[:12] {
			t.Fatalf("the sender field carries %q, want B's prefix %q", got, fpB[:12])
		}

		marker = vrMark("unique-")
		a1.Call(t, "send_message", map[string]any{"to": before.UniqueAddress, "message": marker}).MustOK(t)
		if body := vrEnvelopeBody(t, b1.WaitFrame(t, raWaitBound).Content); body != marker {
			t.Fatalf("b1 received %q through its unique address, want %q", body, marker)
		}
	})

	t.Run("REQ-broker-pairing-058 and 059 the 0.6.3 round trip", func(t *testing.T) {
		image := harness.ReleaseImage(t, "v0.6.3")
		c := harness.Up(t, harness.TopoFlat(3).
			WithHostImage("hostA", image).
			WithHostImage("hostB", image).
			WithHostImage("hostC", image))
		aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		raStartBroker(t, aNode, harness.BrokerSpec{Args: []string{"--user"}, ConfigYAML: alConfig()})
		// A v0.6.3 Broker has no injection point and the internal network has no
		// default route, so each one that creates a key is told what to advertise.
		raStartBroker(t, bNode, harness.BrokerSpec{Args: []string{"--user"},
			ConfigYAML: harness.ConfigYAML(alConfig("broker:\n  alias: hostB\n"), c.SelfAdvertise("hostB", "net"))})
		raStartBroker(t, cNode, harness.BrokerSpec{Args: []string{"--user"},
			ConfigYAML: harness.ConfigYAML(alConfig("broker:\n  alias: hostB\n"), c.SelfAdvertise("hostC", "net"))})
		aOp, bOp, cOp := alOperator(t, aNode), alOperator(t, bNode), alOperator(t, cNode)

		// Under 0.6.3 A assigns B its own alias and C a local alias.
		keyB := alCreateKey(t, bOp)
		aOp.Call(t, "connect_broker", map[string]any{
			"address":     alShownAddress(t, c, "hostB", keyB.Addresses),
			"key":         keyB.Key,
			"local_alias": "hostB",
		}).MustOK(t)
		keyC := alCreateKey(t, cOp)
		aOp.Call(t, "connect_broker", map[string]any{
			"address":     alShownAddress(t, c, "hostC", keyC.Addresses),
			"key":         keyC.Key,
			"local_alias": "hostB-2",
		}).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostB-2"}, raRelinkBound)

		b1 := vrStartSession(t, bNode, "b1", raTopic)
		c1 := vrStartSession(t, cNode, "c1", raTopic)
		defer func() {
			b1.End(t)
			c1.End(t)
		}()

		// The same data directory starts this build: both peers are shown under
		// the alias each reports, and the links come back without user action.
		raInstallUnderTest(t, c, "hostA")

		aOp.End(t)
		aNode.StopBroker(t, syscall.SIGTERM)
		raStartBroker(t, aNode, harness.BrokerSpec{Path: underTestPath})
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostB"}, raRelinkBound)

		// A rename forces this build to write peers.json; the dormant local_alias
		// read from 0.6.3 stays on C's entry.
		cFP := alIdentityFingerprint(t, cNode)
		cOp.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "hostC"}).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostC"}, raRelinkBound)
		if rec := raPeerRecordFor(t, aNode, cFP); rec.Alias != "hostC" {
			t.Fatalf("A's peers.json records C under alias %q after the rename, want hostC", rec.Alias)
		}
		cOp.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "hostB"}).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostB"}, raRelinkBound)
		if rec := raPeerRecordFor(t, aNode, cFP); rec.LocalAlias != "hostB-2" {
			t.Fatalf("C's local_alias after a rename under this build = %q, want hostB-2", rec.LocalAlias)
		}

		aOp = raOperator(t, aNode, underTestPath)
		a1 := raAgent(t, aNode, "a1", underTestPath)
		// The restarted Broker must receive c1's roster entry from C before it
		// can list c1; the established link does not imply it has arrived.
		alWaitAgentSuffix(t, a1, "c1", "@hostB", harness.ListAgentsWaitBound)
		out, state := vrListAgents(t, a1)
		if state != "" {
			t.Fatalf("list_agents on the Broker under test: %s", state)
		}
		target, ok := vrFindAgent(out, "c1")
		if !ok || target.UniqueAddress == "" {
			t.Fatalf("A does not list c1 with a unique address: %v", out.Agents)
		}
		marker := vrMark("to-unique-")
		a1.Call(t, "send_message", map[string]any{"to": target.UniqueAddress, "message": marker}).MustOK(t)
		if body := vrEnvelopeBody(t, c1.WaitFrame(t, raWaitBound).Content); body != marker {
			t.Fatalf("C's c1 received %q through its unique address, want %q", body, marker)
		}

		// Back on 0.6.3 the stored local aliases are still there.
		a1.End(t)
		aOp.End(t)
		aNode.StopBroker(t, syscall.SIGTERM)
		raStartBroker(t, aNode, harness.BrokerSpec{Args: []string{"--user"}})
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostB-2"}, raRelinkBound)

		a1 = raAgent(t, aNode, "a1", "")
		// A 0.6.3 Broker reports the link established before the peer's roster
		// has been replicated, so the send waits until A lists c1.
		alWaitAgentSuffix(t, a1, "c1", "@hostB-2", harness.ListAgentsWaitBound)
		marker = vrMark("to-063-")
		a1.Call(t, "send_message", map[string]any{"to": "c1@hostB-2", "message": marker}).MustOK(t)
		if body := vrEnvelopeBody(t, c1.WaitFrame(t, raWaitBound).Content); body != marker {
			t.Fatalf("C's c1 received %q under 0.6.3, want %q", body, marker)
		}
		a1.End(t)
	})

	t.Run("REQ-broker-pairing-059 a shared reported alias refuses the 0.6.3 table", func(t *testing.T) {
		image := harness.ReleaseImage(t, "v0.6.3")
		c := harness.Up(t, harness.TopoFlat(4).
			WithHostImage("hostA", image).
			WithHostImage("hostB", image).
			WithHostImage("hostC", image).
			WithHostImage("hostD", image))
		aNode, bNode, cNode, dNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
		raStartBroker(t, aNode, harness.BrokerSpec{Args: []string{"--user"}, ConfigYAML: alConfig()})
		raStartBroker(t, bNode, harness.BrokerSpec{Args: []string{"--user"},
			ConfigYAML: harness.ConfigYAML(alConfig("broker:\n  alias: hostB\n"), c.SelfAdvertise("hostB", "net"))})
		raStartBroker(t, cNode, harness.BrokerSpec{Args: []string{"--user"},
			ConfigYAML: harness.ConfigYAML(alConfig("broker:\n  alias: hostB\n"), c.SelfAdvertise("hostC", "net"))})
		raStartBroker(t, dNode, harness.BrokerSpec{Args: []string{"--user"},
			ConfigYAML: harness.ConfigYAML(alConfig("broker:\n  alias: hostB\n"), c.SelfAdvertise("hostD", "net"))})
		aOp, bOp, cOp, dOp := alOperator(t, aNode), alOperator(t, bNode), alOperator(t, cNode), alOperator(t, dNode)

		// Under 0.6.3 A assigns B its own alias and C a local alias.
		keyB := alCreateKey(t, bOp)
		aOp.Call(t, "connect_broker", map[string]any{
			"address":     alShownAddress(t, c, "hostB", keyB.Addresses),
			"key":         keyB.Key,
			"local_alias": "hostB",
		}).MustOK(t)
		keyC := alCreateKey(t, cOp)
		aOp.Call(t, "connect_broker", map[string]any{
			"address":     alShownAddress(t, c, "hostC", keyC.Addresses),
			"key":         keyC.Key,
			"local_alias": "hostB-2",
		}).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostB-2"}, raRelinkBound)

		// Under the Broker under test A pairs D, which reports hostB and gets no
		// assigned alias, so B and D resolve to the same alias on disk.
		raInstallUnderTest(t, c, "hostA")
		aOp.End(t)
		aNode.StopBroker(t, syscall.SIGTERM)
		raStartBroker(t, aNode, harness.BrokerSpec{Path: underTestPath})
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostB"}, raRelinkBound)
		aOp = raOperator(t, aNode, underTestPath)
		keyD := alCreateKey(t, dOp)
		alConnect(t, aOp, alShownAddress(t, c, "hostD", keyD.Addresses), keyD.Key).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostB", "hostB"}, raRelinkBound)

		// Back on 0.6.3 the shared alias refuses the table.
		aOp.End(t)
		aNode.StopBroker(t, syscall.SIGTERM)
		start := aNode.StartBroker(t, harness.BrokerSpec{Args: []string{"--user"}})
		if start.Running {
			t.Fatal("v0.6.3 started on a table where two peers resolve to hostB")
		}
		if !strings.Contains(start.StderrLast, "duplicate effective alias") {
			t.Fatalf("v0.6.3 refused the table with %q, want a duplicate effective alias error", strings.TrimSpace(start.StderrLast))
		}
	})

	t.Run("REQ-broker-pairing-059 a retired alias refuses the 0.6.3 table", func(t *testing.T) {
		image := harness.ReleaseImage(t, "v0.6.3")
		c := harness.Up(t, harness.TopoFlat(2).
			WithHostImage("hostA", image).
			WithHostImage("hostB", image))
		aNode, eNode := c.Node("hostA"), c.Node("hostB")
		raStartBroker(t, aNode, harness.BrokerSpec{Args: []string{"--user"}, ConfigYAML: alConfig()})
		raStartBroker(t, eNode, harness.BrokerSpec{Args: []string{"--user"},
			ConfigYAML: harness.ConfigYAML(alConfig("broker:\n  alias: hostX\n"), c.SelfAdvertise("hostB", "net"))})
		aOp, eOp := alOperator(t, aNode), alOperator(t, eNode)

		keyE := alCreateKey(t, eOp)
		alConnect(t, aOp, alShownAddress(t, c, "hostB", keyE.Addresses), keyE.Key).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostX"}, raRelinkBound)

		// Under 0.6.3 E renames to hostY, so A records hostX as an alias E used
		// before and retired.
		eOp.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "hostY"}).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostY"}, raRelinkBound)

		// Under this build E renames back to hostX; the retired alias 0.6.3 wrote
		// stays on the entry.
		raInstallUnderTest(t, c, "hostA")
		aOp.End(t)
		aNode.StopBroker(t, syscall.SIGTERM)
		raStartBroker(t, aNode, harness.BrokerSpec{Path: underTestPath})
		raWaitPeerAliases(t, aNode, []string{"hostY"}, raRelinkBound)
		eOp.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "hostX"}).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostX"}, raRelinkBound)

		// Back on 0.6.3 the retired alias refuses the table.
		aNode.StopBroker(t, syscall.SIGTERM)
		start := aNode.StartBroker(t, harness.BrokerSpec{Args: []string{"--user"}})
		if start.Running {
			t.Fatal("v0.6.3 started on a table whose current alias is a retired alias")
		}
		if !strings.Contains(start.StderrLast, "retires alias") {
			t.Fatalf("v0.6.3 refused the table with %q, want a retires-alias error", strings.TrimSpace(start.StderrLast))
		}
	})

	t.Run("REQ-agent-messaging-106 an unreachable Broker behind a shared alias", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(3))
		aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		shared := alConfig("broker:\n  alias: hostB\n", "link:\n  reconnect_grace: 5s\n")
		raStartBroker(t, aNode, harness.BrokerSpec{ConfigYAML: alConfig("link:\n  reconnect_grace: 5s\n")})
		raStartBroker(t, bNode, harness.BrokerSpec{ConfigYAML: shared})
		raStartBroker(t, cNode, harness.BrokerSpec{ConfigYAML: shared})
		aOp, bOp, cOp := alOperator(t, aNode), alOperator(t, bNode), alOperator(t, cNode)

		// A initiates with B and with C; both report the alias hostB.
		keyB := alCreateKey(t, bOp)
		alConnect(t, aOp, alShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
		keyC := alCreateKey(t, cOp)
		alConnect(t, aOp, alShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key).MustOK(t)
		raWaitPeerAliases(t, aNode, []string{"hostB", "hostB"}, raRelinkBound)

		// Only B has an agent api-worker, and it shares topic t with A's sender.
		a1 := srSession(t, aNode, "a1")
		bWorker := srSession(t, bNode, "api-worker")
		defer a1.End(t)
		defer bWorker.End(t)
		srWaitSessionVisible(t, a1, "api-worker")

		srCutAndWaitDown(t, c, aNode, bNode)
		downAt := time.Now()
		rsWaitGrace(t, 5*time.Second, downAt)

		// C is reachable but has no api-worker; B is unreachable behind the shared
		// alias. The not_found description names B and since when it is
		// unreachable, so a missing peer is not reported as a missing agent.
		res, elapsed := srSendWithin(t, a1, "api-worker@hostB", srMark("shared-alias-"))
		res.MustCode(t, "not_found")
		if elapsed > 2*time.Second {
			t.Fatalf("the send returned after %s, want at once", elapsed)
		}
		fpB := alIdentityFingerprint(t, bNode)
		suffix := "; Broker hostB (" + fpB + ") has been unreachable since "
		if !strings.Contains(res.Text, suffix) {
			t.Fatalf("the error is %q, want the unreachable-Broker suffix %q", res.Text, suffix)
		}
		if !strings.Contains(res.Text, "so its agents are not known") {
			t.Fatalf("the error %q does not state that B's agents are not known", res.Text)
		}
		c.Restore(t)
	})
}

// raInstallUnderTest copies this build onto node's control directory and
// installs it at underTestPath, so the node can start it on its data directory.
func raInstallUnderTest(t *testing.T, c *harness.Cluster, node string) {
	t.Helper()
	underTest := harness.BuildBinary(t, "linux", runtime.GOARCH, "peers_testenv")
	data, err := os.ReadFile(underTest)
	if err != nil {
		t.Fatalf("reading %s: %v", underTest, err)
	}
	// The control directory is mounted at /ctl and survives the Broker's
	// restarts, so the binary reaches the node without the request cap.
	if err := os.WriteFile(filepath.Join(c.CTLDir(t, node), "peers-under-test"), data, 0o755); err != nil {
		t.Fatalf("copying the binary into the control directory: %v", err)
	}
	if res := c.Node(node).Exec(t, []string{"install", "-m", "0755", "/ctl/peers-under-test", underTestPath}, nil); res.ExitCode != 0 {
		t.Fatalf("installing the binary on the node exited %d\nstderr:\n%s", res.ExitCode, res.Stderr)
	}
}

// raPeerRecord is the part of a peers.json entry this file reads back.
type raPeerRecord struct {
	Fingerprint    string   `json:"fingerprint"`
	Alias          string   `json:"alias"`
	LocalAlias     string   `json:"local_alias"`
	RetiredAliases []string `json:"retired_aliases"`
}

// raPeerRecordFor returns the peer record with fp from node's peers.json.
func raPeerRecordFor(t *testing.T, node *harness.Node, fp string) raPeerRecord {
	t.Helper()
	path := filepath.Join(node.AccountHome(), ".peers", "peers.json")
	var file struct {
		Peers []raPeerRecord `json:"peers"`
	}
	if err := json.Unmarshal(node.ReadFile(t, path), &file); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	for _, rec := range file.Peers {
		if rec.Fingerprint == fp {
			return rec
		}
	}
	t.Fatalf("%s has no record for %s", path, fp)
	return raPeerRecord{}
}

func raDecodeConnect(t *testing.T, r harness.Result) mcpserver.ConnectBrokerOut {
	t.Helper()
	out, err := harness.Decode[mcpserver.ConnectBrokerOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	return out
}

func raStartBroker(t *testing.T, node *harness.Node, spec harness.BrokerSpec) {
	t.Helper()
	start := node.StartBroker(t, spec)
	if !start.Running {
		t.Fatalf("the Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

// raOperator starts an operator session, running path as its peers binary when
// set.
func raOperator(t *testing.T, node *harness.Node, path string) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true, Path: path})
	harness.WaitConnected(t, s, raWaitBound)
	return s
}

// raAgent starts an agent session on raTopic, running path as its peers binary
// when set.
func raAgent(t *testing.T, node *harness.Node, name, path string) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true, Path: path})
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session is registered", func(deadline time.Time) (bool, string) {
		_, state := vrListAgentsPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		return true, ""
	})
	s.Call(t, "join_topic", map[string]any{"name": raTopic}).MustOK(t)
	return s
}

// raWaitPeerAliases waits until the Broker reports exactly the aliases in want,
// every link established, and returns its peer table.
func raWaitPeerAliases(t *testing.T, node *harness.Node, want []string, bound time.Duration) []*localpb.BrokerInfo {
	t.Helper()
	var peers []*localpb.BrokerInfo
	sorted := append([]string(nil), want...)
	sort.Strings(sorted)
	harness.Eventually(t, bound, "the peers are "+strings.Join(sorted, ", "), func() (bool, string) {
		resp, detail := node.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		peers = resp.GetBrokers()
		if len(peers) != len(want) {
			return false, fmt.Sprintf("%d peers", len(peers))
		}
		got := make([]string, 0, len(peers))
		for _, peer := range peers {
			got = append(got, peer.GetAlias())
			if peer.GetLinkState() != localpb.LinkState_LINK_STATE_ESTABLISHED {
				return false, fmt.Sprintf("%s's link is not established", peer.GetAlias())
			}
		}
		sort.Strings(got)
		if strings.Join(got, "\x00") != strings.Join(sorted, "\x00") {
			return false, fmt.Sprintf("aliases %v", got)
		}
		return true, ""
	})
	return peers
}

// raPeerFingerprint returns the hex fingerprint of the peer with fp.
func raPeerFingerprint(peers []*localpb.BrokerInfo, fp string) (string, bool) {
	for _, peer := range peers {
		if hex.EncodeToString(peer.GetFingerprint()) == fp {
			return fp, true
		}
	}
	return "", false
}
