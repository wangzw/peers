//go:build e2e

package e2e

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"net"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/test/e2e/harness"
)

// The tests below cover the two-address model end to end: unique addresses in
// list_agents, a fingerprint prefix naming a Broker, a sender field as the reply
// address, a non-prefix suffix after "#", the broker filter, and the v0.6.3
// interoperation.

// aaBase is the paired two-Broker topology and the sessions the address tests
// that share it start from.
type aaBase struct {
	aNode             *harness.Node
	a1, a2, b1, longB *harness.Session
	bEntry, longEntry mcpserver.AgentOut
	longName          string
	selfFP, peerFP    string
}

// aaStartBase pairs two Brokers, starts the agents the address tests assert on
// and waits until both addresses and the peer fingerprint are listed. The
// sessions end with the test.
func aaStartBase(t *testing.T) aaBase {
	t.Helper()
	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig())
	opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

	key := vrCreateKey(t, opA)
	vrConnect(t, opB, aaShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
	vrWaitConnected(t, bNode, "hostA.peer", vrRelinkBound)
	vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)

	a1 := vrStartSession(t, aNode, "a1", vrTopic)
	a2 := vrStartSession(t, aNode, "a2", vrTopic)
	b1 := vrStartSession(t, bNode, "b1", vrTopic)
	longName := strings.Repeat("q", 70)
	longB := vrStartSession(t, bNode, longName, vrTopic)
	t.Cleanup(func() {
		a1.End(t)
		a2.End(t)
		b1.End(t)
		longB.End(t)
	})

	var out mcpserver.ListAgentsOut
	var bEntry, longEntry mcpserver.AgentOut
	var selfFP, peerFP string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "both addresses and the peer fingerprint are listed", func(deadline time.Time) (bool, string) {
		got, state := slListAgentsPoll(t, deadline, a1, nil)
		if state != "" {
			return false, state
		}
		entry, ok := vrFindAgent(got, "b1")
		if !ok {
			return false, "a1 does not list b1"
		}
		if entry.Address != "b1@hostB.peer" {
			return false, "b1's display address is " + entry.Address
		}
		name, ref, fp, ok := uniqueAddressParts(entry.UniqueAddress)
		if !ok || name != "b1" || ref == "" {
			return false, "b1's unique address is " + entry.UniqueAddress
		}
		sname, sref, sfp, ok := uniqueAddressParts(got.SelfUniqueAddress)
		if !ok || sname != "a1" || sref == "" {
			return false, "self_unique_address is " + got.SelfUniqueAddress
		}
		long, ok := findAgentByUniqueName(got, longName)
		if !ok {
			return false, "the long-named agent is not listed"
		}
		lname, _, lfp, ok := uniqueAddressParts(long.UniqueAddress)
		if !ok || lname != longName || lfp != fp {
			return false, "the long name's unique address is " + long.UniqueAddress
		}
		brokers, state := pairListBrokersPoll(t, deadline, a1)
		if state != "" {
			return false, state
		}
		peer, ok := pairBrokerByAlias(brokers, "hostB.peer")
		if !ok || len(peer.Fingerprint) < 12 {
			return false, "list_brokers does not give hostB.peer's fingerprint"
		}
		if fp != peer.Fingerprint[:12] {
			return false, "b1's fingerprint segment is " + fp + ", want " + peer.Fingerprint[:12]
		}
		out, bEntry, longEntry, selfFP, peerFP = got, entry, long, sfp, peer.Fingerprint
		return true, ""
	})
	if !vrSees(t, b1, "a1") {
		t.Fatal("b1 does not list a1")
	}
	if selfFP == "" || out.SelfUniqueAddress == "" {
		t.Fatal("the address assertions did not run")
	}
	return aaBase{
		aNode: aNode,
		a1:    a1, a2: a2, b1: b1, longB: longB,
		bEntry: bEntry, longEntry: longEntry, longName: longName,
		selfFP: selfFP, peerFP: peerFP,
	}
}

// TestREQAgentMessaging093_UniqueAddressAlwaysRoutes checks that a unique
// address carries the whole name and the hosting Broker's fingerprint and
// reaches its agent from every Broker that lists it.
func TestREQAgentMessaging093_UniqueAddressAlwaysRoutes(t *testing.T) {
	t.Parallel()
	base := aaStartBase(t)

	// A 70-code-point name keeps its whole name in the unique address, and
	// the same address is listed on the hosting Broker.
	if name, _, _, ok := uniqueAddressParts(base.longEntry.UniqueAddress); !ok || name != base.longName {
		t.Fatalf("the long name's unique address is %q, want the whole name", base.longEntry.UniqueAddress)
	}
	onB, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), base.longB, nil)
	if state != "" {
		t.Fatalf("longB's list_agents failed: %s", state)
	}
	selfLong := onB.SelfUniqueAddress
	if selfLong != base.longEntry.UniqueAddress {
		t.Fatalf("B lists %q, A lists %q", selfLong, base.longEntry.UniqueAddress)
	}

	marker := vrMark("unique-")
	base.a1.Call(t, "send_message", map[string]any{"to": base.bEntry.UniqueAddress, "message": marker}).MustOK(t)
	frame := base.b1.WaitFrame(t, vrWaitBound)
	if body := vrEnvelopeBody(t, frame.Content); body != marker {
		t.Fatalf("b1 received %q, want %q", body, marker)
	}
	if got := senderFingerprint(t, frame.FromName); got != base.selfFP {
		t.Fatalf("the sender fingerprint is %q, want %q", got, base.selfFP)
	}

	markerLong := vrMark("unique-long-")
	base.a1.Call(t, "send_message", map[string]any{"to": base.longEntry.UniqueAddress, "message": markerLong}).MustOK(t)
	if body := vrEnvelopeBody(t, base.longB.WaitFrame(t, vrWaitBound).Content); body != markerLong {
		t.Fatalf("the long-named agent received %q, want %q", body, markerLong)
	}

	selfOut, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), base.a1, nil)
	if state != "" {
		t.Fatalf("A's list_agents failed: %s", state)
	}
	a2Entry, ok := vrFindAgent(selfOut, "a2")
	if !ok || a2Entry.UniqueAddress == "" {
		t.Fatal("a2's unique address is not listed")
	}
	markerLocal := vrMark("unique-local-")
	base.a1.Call(t, "send_message", map[string]any{"to": a2Entry.UniqueAddress, "message": markerLocal}).MustOK(t)
	if body := vrEnvelopeBody(t, base.a2.WaitFrame(t, vrWaitBound).Content); body != markerLocal {
		t.Fatalf("a2 received %q, want %q", body, markerLocal)
	}

	// C is paired with A and B and must list the same unique addresses that
	// A and B list for themselves.
	cc := harness.Up(t, harness.TopoFlat(3))
	ca, cb, cn := cc.Node("hostA"), cc.Node("hostB"), cc.Node("hostC")
	vrStartBroker(t, ca, vrConfig())
	vrStartBroker(t, cb, vrConfig())
	vrStartBroker(t, cn, vrConfig())
	cOpA, cOpB, cOpC := vrOperator(t, ca), vrOperator(t, cb), vrOperator(t, cn)
	keyB := vrCreateKey(t, cOpB)
	vrConnect(t, cOpA, aaShownAddress(t, cc, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
	keyCA := vrCreateKey(t, cOpC)
	vrConnect(t, cOpA, aaShownAddress(t, cc, "hostC", keyCA.Addresses), keyCA.Key).MustOK(t)
	keyCB := vrCreateKey(t, cOpC)
	vrConnect(t, cOpB, aaShownAddress(t, cc, "hostC", keyCB.Addresses), keyCB.Key).MustOK(t)
	vrWaitConnected(t, ca, "hostB.peer", vrRelinkBound)
	vrWaitConnected(t, ca, "hostC.peer", vrRelinkBound)
	vrWaitConnected(t, cb, "hostC.peer", vrRelinkBound)
	cA1 := vrStartSession(t, ca, "a1", vrTopic)
	cB1 := vrStartSession(t, cb, "b1", vrTopic)
	cC1 := vrStartSession(t, cn, "c1", vrTopic)
	defer cA1.End(t)
	defer cB1.End(t)
	defer cC1.End(t)

	var cA, cB string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "C lists A's and B's agents", func(deadline time.Time) (bool, string) {
		out, state := slListAgentsPoll(t, deadline, cC1, nil)
		if state != "" {
			return false, state
		}
		a, ok := vrFindAgent(out, "a1")
		if !ok {
			return false, "C does not list a1"
		}
		b, ok := vrFindAgent(out, "b1")
		if !ok {
			return false, "C does not list b1"
		}
		cA, cB = a.UniqueAddress, b.UniqueAddress
		return true, ""
	})
	selfA, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), cA1, nil)
	if state != "" {
		t.Fatalf("A's list_agents failed: %s", state)
	}
	selfB, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), cB1, nil)
	if state != "" {
		t.Fatalf("B's list_agents failed: %s", state)
	}
	if _, _, _, ok := uniqueAddressParts(cA); !ok {
		t.Fatalf("C's listing of A is not a unique address: %q", cA)
	}
	if _, _, _, ok := uniqueAddressParts(selfA.SelfUniqueAddress); !ok {
		t.Fatalf("A's self_unique_address is not a unique address: %q", selfA.SelfUniqueAddress)
	}
	if _, _, _, ok := uniqueAddressParts(cB); !ok {
		t.Fatalf("C's listing of B is not a unique address: %q", cB)
	}
	if _, _, _, ok := uniqueAddressParts(selfB.SelfUniqueAddress); !ok {
		t.Fatalf("B's self_unique_address is not a unique address: %q", selfB.SelfUniqueAddress)
	}
	if cA != selfA.SelfUniqueAddress || cB != selfB.SelfUniqueAddress {
		t.Fatalf("C lists A as %q and B as %q; A lists %q and B lists %q",
			cA, cB, selfA.SelfUniqueAddress, selfB.SelfUniqueAddress)
	}
}

// TestREQAgentMessaging094_PrefixNamesABroker checks that a fingerprint prefix
// names this Broker or a peer, a seven-digit value names none, and a non-peer's
// card does not make it reachable.
func TestREQAgentMessaging094_PrefixNamesABroker(t *testing.T) {
	t.Parallel()
	base := aaStartBase(t)

	for _, n := range []int{8, 12, 64} {
		marker := vrMark("prefix-")
		base.a1.Call(t, "send_message", map[string]any{"to": "b1@" + base.peerFP[:n], "message": marker}).MustOK(t)
		if body := vrEnvelopeBody(t, base.b1.WaitFrame(t, vrWaitBound).Content); body != marker {
			t.Fatalf("b1 did not receive the message sent to the %d-digit prefix", n)
		}
	}
	r := base.a1.Call(t, "send_message", map[string]any{"to": "b1@" + base.peerFP[:7], "message": "seven"})
	r.MustCode(t, "not_found")

	marker := vrMark("own-")
	base.a1.Call(t, "send_message", map[string]any{"to": "a2@" + base.selfFP, "message": marker}).MustOK(t)
	if body := vrEnvelopeBody(t, base.a2.WaitFrame(t, vrWaitBound).Content); body != marker {
		t.Fatalf("a2 received %q, want %q", body, marker)
	}

	// D is public but not a peer of A: A learns D's card through B, which is
	// paired with both. A send naming D's fingerprint prefix must fail.
	dc := harness.Up(t, harness.TopoFlat(3))
	da, db, dd := dc.Node("hostA"), dc.Node("hostB"), dc.Node("hostC")
	vrStartBroker(t, da, vrConfig("directory:\n  reconcile_interval: 1s"))
	vrStartBroker(t, db, journeyConfig(false, false))
	if start := dd.StartBroker(t, harness.BrokerSpec{ConfigYAML: journeyConfig(true, false)}); !start.Running {
		t.Fatalf("the public Broker D did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	dOpA, dOpB, dOpD := vrOperator(t, da), vrOperator(t, db), vrOperator(t, dd)
	keyA := vrCreateKey(t, dOpA)
	vrConnect(t, dOpB, aaShownAddress(t, dc, "hostA", keyA.Addresses), keyA.Key).MustOK(t)
	keyB := vrCreateKey(t, dOpB)
	vrConnect(t, dOpD, aaShownAddress(t, dc, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
	vrWaitConnected(t, da, "hostB.peer", vrRelinkBound)
	vrWaitConnected(t, dd, "hostB.peer", vrRelinkBound)

	var dFP string
	harness.EventuallyPoll(t, discBound(2), "A holds D's card", func(deadline time.Time) (bool, string) {
		out, state := pairListBrokersPoll(t, deadline, dOpA)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if !broker.IsPeer && len(broker.Fingerprint) == 64 {
				dFP = broker.Fingerprint
				return true, ""
			}
		}
		return false, "no non-peer card is listed"
	})
	dA1 := vrStartSession(t, da, "a1", vrTopic)
	defer dA1.End(t)
	r = dA1.Call(t, "send_message", map[string]any{"to": "b1@" + dFP[:8], "message": "stranger"})
	r.MustCode(t, "not_found")
	if !strings.Contains(r.Text, `no Broker is known as "`+dFP[:8]+`"`) {
		t.Fatalf("error = %q, want no Broker is known as %q", r.Text, dFP[:8])
	}
}

// TestREQAgentMessaging097_BrokerReadAfterHash checks that only the part after
// "#" picks the Broker, whatever the part between "@" and "#" says.
func TestREQAgentMessaging097_BrokerReadAfterHash(t *testing.T) {
	t.Parallel()

	// C reports B's alias, so only the fingerprint after "#" can pick B.
	c := harness.Up(t, harness.TopoFlat(3))
	aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig())
	vrStartBroker(t, cNode, vrConfig("broker:\n  alias: c-side"))
	opA, opB, opC := vrOperator(t, aNode), vrOperator(t, bNode), vrOperator(t, cNode)

	keyB := vrCreateKey(t, opB)
	vrConnect(t, opA, aaShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
	keyC := vrCreateKey(t, opC)
	vrConnect(t, opA, aaShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key).MustOK(t)
	vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)
	vrWaitConnected(t, aNode, "c-side", vrRelinkBound)

	// Read B's fingerprint before C renames into the same alias: once both
	// peers report it, the alias alone no longer names B.
	var bFP string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A lists B's fingerprint", func(deadline time.Time) (bool, string) {
		out, state := pairListBrokersPoll(t, deadline, opA)
		if state != "" {
			return false, state
		}
		broker, ok := pairBrokerByAlias(out, "hostB.peer")
		if !ok || len(broker.Fingerprint) < 12 {
			return false, "hostB.peer is not listed with a fingerprint"
		}
		bFP = broker.Fingerprint
		return true, ""
	})
	opC.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "hostB.peer"}).MustOK(t)

	a1 := vrStartSession(t, aNode, "a1", vrTopic)
	b1 := vrStartSession(t, bNode, "b1", vrTopic)
	cB1 := vrStartSession(t, cNode, "b1", vrTopic)
	defer a1.End(t)
	defer b1.End(t)
	defer cB1.End(t)
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A lists both b1 agents", func(deadline time.Time) (bool, string) {
		out, state := slListAgentsPoll(t, deadline, a1, nil)
		if state != "" {
			return false, state
		}
		if got := agentNames(out); len(got) < 2 || namesOf(got, "b1") != 2 {
			return false, "A does not list two b1 agents"
		}
		for _, agent := range out.Agents {
			if name, _, _, ok := uniqueAddressParts(agent.UniqueAddress); ok && name == "b1" && agent.Address != "b1@hostB.peer" {
				return false, "a b1 is listed as " + agent.Address + ", want b1@hostB.peer"
			}
		}
		return true, ""
	})

	for _, to := range []string{"b1@hostB.peer#" + bFP, "b1@anything#" + bFP} {
		marker := vrMark("hash-")
		a1.Call(t, "send_message", map[string]any{"to": to, "message": marker}).MustOK(t)
		if body := vrEnvelopeBody(t, b1.WaitFrame(t, vrWaitBound).Content); body != marker {
			t.Fatalf("b1 did not receive the message sent to %q", to)
		}
	}
	harness.Consistently(t, vrQuietWindow, "C's b1 receives nothing for a fingerprint that names B", func() (bool, string) {
		return len(cB1.Fake().Frames()) == 0, "C's b1 received a frame addressed by B's fingerprint"
	})

	count := len(b1.Fake().Frames())
	r := a1.Call(t, "send_message", map[string]any{"to": "b1@hostB.peer#hostB.peer", "message": "nowhere"})
	r.MustCode(t, "not_found")
	if !strings.Contains(r.Text, `no Broker is known as "hostB.peer#hostB.peer"`) {
		t.Fatalf("error = %q, want it to name the whole reference text", r.Text)
	}
	harness.Consistently(t, vrQuietWindow, "neither b1 receives anything for the refused address", func() (bool, string) {
		return len(b1.Fake().Frames()) == count && len(cB1.Fake().Frames()) == 0,
			"a b1 received a frame for the refused address"
	})
}

// TestREQAgentMessaging022_SenderFieldCarriesFingerprint checks that a delivered
// message carries the sending Broker's fingerprint after "#", which tells two
// Brokers sharing an alias apart.
func TestREQAgentMessaging022_SenderFieldCarriesFingerprint(t *testing.T) {
	t.Parallel()
	base := aaStartBase(t)

	marker := vrMark("sender-")
	base.a1.Call(t, "send_message", map[string]any{"to": base.bEntry.UniqueAddress, "message": marker}).MustOK(t)
	frame := base.b1.WaitFrame(t, vrWaitBound)
	if got := senderFingerprint(t, frame.FromName); got != base.selfFP {
		t.Fatalf("the sender fingerprint is %q, want A's %q", got, base.selfFP)
	}

	// The receiver's second peer reports the same alias, so only the part
	// after "#" tells the two Brokers' messages apart.
	shared := harness.Up(t, harness.TopoFlat(3))
	xNode, yNode, zNode := shared.Node("hostA"), shared.Node("hostB"), shared.Node("hostC")
	vrStartBroker(t, xNode, vrConfig())
	vrStartBroker(t, yNode, vrConfig())
	vrStartBroker(t, zNode, vrConfig("broker:\n  alias: hostA.peer"))
	opX, opY, opZ := vrOperator(t, xNode), vrOperator(t, yNode), vrOperator(t, zNode)

	// Both peers dial B and report hostA.peer, so only the part after "#"
	// tells the two Brokers' messages apart.
	keyX := vrCreateKey(t, opY)
	vrConnect(t, opX, aaShownAddress(t, shared, "hostB", keyX.Addresses), keyX.Key).MustOK(t)
	keyZ := vrCreateKey(t, opY)
	vrConnect(t, opZ, aaShownAddress(t, shared, "hostB", keyZ.Addresses), keyZ.Key).MustOK(t)

	x1 := vrStartSession(t, xNode, "x1", vrTopic)
	z1 := vrStartSession(t, zNode, "z1", vrTopic)
	yb := vrStartSession(t, yNode, "yb", vrTopic)
	defer x1.End(t)
	defer z1.End(t)
	defer yb.End(t)

	var toX, toZ string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "both hostA peers see the receiver", func(deadline time.Time) (bool, string) {
		outX, state := vrListAgentsPoll(t, deadline, x1)
		if state != "" {
			return false, state
		}
		entryX, ok := vrFindAgent(outX, "yb")
		if !ok {
			return false, "x1 does not list yb"
		}
		outZ, state := vrListAgentsPoll(t, deadline, z1)
		if state != "" {
			return false, state
		}
		entryZ, ok := vrFindAgent(outZ, "yb")
		if !ok {
			return false, "z1 does not list yb"
		}
		toX, toZ = entryX.UniqueAddress, entryZ.UniqueAddress
		return true, ""
	})

	xFP := alIdentityFingerprint(t, xNode)
	zFP := alIdentityFingerprint(t, zNode)
	x1.Call(t, "send_message", map[string]any{"to": toX, "message": vrMark("shared-x-")}).MustOK(t)
	fromX := yb.WaitFrame(t, vrWaitBound)
	if !senderFieldHas(t, fromX.FromName, "x1@hostA.peer") {
		t.Fatalf("x1's message is signed %q, want x1@hostA.peer and a fingerprint", fromX.FromName)
	}
	if got := senderFingerprint(t, fromX.FromName); got != xFP[:12] {
		t.Fatalf("x1's sender fingerprint is %q, want X's %q", got, xFP[:12])
	}

	z1.Call(t, "send_message", map[string]any{"to": toZ, "message": vrMark("shared-z-")}).MustOK(t)
	fromZ := yb.WaitFrame(t, vrWaitBound)
	if !senderFieldHas(t, fromZ.FromName, "z1@hostA.peer") {
		t.Fatalf("z1's message is signed %q, want z1@hostA.peer and a fingerprint", fromZ.FromName)
	}
	if got := senderFingerprint(t, fromZ.FromName); got != zFP[:12] {
		t.Fatalf("z1's sender fingerprint is %q, want Z's %q", got, zFP[:12])
	}
	if gotX, gotZ := senderFingerprint(t, fromX.FromName), senderFingerprint(t, fromZ.FromName); gotX == gotZ {
		t.Fatalf("both hostA peers signed after # with %q, want different fingerprints", gotX)
	}
}

// TestREQAgentMessaging143_ListAgentsOwnSenderField checks that the caller's
// self_sender_field from list_agents equals the sender field a local recipient
// and a paired peer see for its messages, including a disambiguator and after a
// broker.alias change.
func TestREQAgentMessaging143_ListAgentsOwnSenderField(t *testing.T) {
	t.Parallel()
	base := aaStartBase(t)

	dupA := vrStartSession(t, base.aNode, "dup", vrTopic)
	dupB := vrStartSession(t, base.aNode, "dup", vrTopic)
	t.Cleanup(func() {
		dupA.End(t)
		dupB.End(t)
	})

	var a1Out, dupAOut, dupBOut mcpserver.ListAgentsOut
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "both shared-name sessions list a disambiguated self_sender_field", func(deadline time.Time) (bool, string) {
		var state string
		if a1Out, state = slListAgentsPoll(t, deadline, base.a1, nil); state != "" {
			return false, state
		}
		if dupAOut, state = slListAgentsPoll(t, deadline, dupA, nil); state != "" {
			return false, state
		}
		if dupBOut, state = slListAgentsPoll(t, deadline, dupB, nil); state != "" {
			return false, state
		}
		_, refA, _ := slSplitAddress(dupAOut.SelfSenderField)
		_, refB, _ := slSplitAddress(dupBOut.SelfSenderField)
		if refA == "" || refB == "" {
			return false, "a shared-name self_sender_field has no disambiguator: " +
				dupAOut.SelfSenderField + ", " + dupBOut.SelfSenderField
		}
		if refA == refB {
			return false, "both shared-name sessions carry the disambiguator " + refA
		}
		return true, ""
	})

	aliasA := slAlias(t, a1Out.Self)
	a1Field := a1Out.SelfSenderField
	if want := "a1@" + aliasA + "#" + base.selfFP; a1Field != want {
		t.Fatalf("a1 self_sender_field = %q, want %q", a1Field, want)
	}
	senders := []struct {
		label   string
		session *harness.Session
		field   string
	}{
		{"a1", base.a1, a1Field},
		{"dupA", dupA, dupAOut.SelfSenderField},
		{"dupB", dupB, dupBOut.SelfSenderField},
	}
	for _, s := range senders[1:] {
		name, ref, alias := slSplitAddress(s.field)
		if name != "dup" || ref == "" || alias != aliasA {
			t.Fatalf("%s self_sender_field = %q, want dup [ref]@%s#%s", s.label, s.field, aliasA, base.selfFP)
		}
		if len(ref) < 6 || len(ref) > 12 || !arLowerHex(ref) {
			t.Fatalf("%s self_sender_field = %q has an invalid disambiguator %q", s.label, s.field, ref)
		}
		if got := senderFingerprint(t, s.field); got != base.selfFP {
			t.Fatalf("%s self_sender_field fingerprint = %q, want %q", s.label, got, base.selfFP)
		}
	}

	a2Out, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), base.a2, nil)
	if state != "" {
		t.Fatalf("a2 list_agents failed: %s", state)
	}
	toLocal := a2Out.SelfUniqueAddress
	if toLocal == "" {
		t.Fatal("a2's self_unique_address is empty")
	}
	for _, s := range senders {
		marker := vrMark("self-sender-" + s.label + "-")
		s.session.Call(t, "send_message", map[string]any{"to": toLocal, "message": marker}).MustOK(t)
		frame := base.a2.WaitFrame(t, vrWaitBound)
		if body := vrEnvelopeBody(t, frame.Content); body != marker {
			t.Fatalf("%s: a2 received %q, want %q", s.label, body, marker)
		}
		if frame.FromName != s.field {
			t.Fatalf("%s: a2 sees FromName %q, self_sender_field is %q", s.label, frame.FromName, s.field)
		}
	}

	peerMarker := vrMark("self-sender-peer-")
	base.a1.Call(t, "send_message", map[string]any{"to": base.bEntry.UniqueAddress, "message": peerMarker}).MustOK(t)
	peerFrame := base.b1.WaitFrame(t, vrWaitBound)
	if body := vrEnvelopeBody(t, peerFrame.Content); body != peerMarker {
		t.Fatalf("b1 received %q, want %q", body, peerMarker)
	}
	if peerFrame.FromName != a1Field {
		t.Fatalf("b1 sees FromName %q, a1 self_sender_field is %q", peerFrame.FromName, a1Field)
	}

	opA := vrOperator(t, base.aNode)
	defer opA.End(t)
	const newAlias = "renamed-a"
	opA.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": newAlias}).MustOK(t)
	var newField string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "a1's self_sender_field carries the new alias", func(deadline time.Time) (bool, string) {
		out, state := slListAgentsPoll(t, deadline, base.a1, nil)
		if state != "" {
			return false, state
		}
		want := "a1@" + newAlias + "#" + base.selfFP
		if out.SelfSenderField != want {
			return false, "self_sender_field is " + out.SelfSenderField + ", want " + want
		}
		newField = out.SelfSenderField
		return true, ""
	})
	if newField == a1Field {
		t.Fatalf("self_sender_field did not change after the alias change: %q", newField)
	}
	afterMarker := vrMark("self-sender-after-alias-")
	base.a1.Call(t, "send_message", map[string]any{"to": toLocal, "message": afterMarker}).MustOK(t)
	afterFrame := base.a2.WaitFrame(t, vrWaitBound)
	if body := vrEnvelopeBody(t, afterFrame.Content); body != afterMarker {
		t.Fatalf("a2 received %q, want %q", body, afterMarker)
	}
	if afterFrame.FromName != newField {
		t.Fatalf("a2 sees FromName %q after the alias change, self_sender_field is %q", afterFrame.FromName, newField)
	}
}

// TestREQAgentMessaging099_ListAgentsBrokerFilter checks the list_agents broker
// filter by alias, by fingerprint prefix and by a value that is both.
func TestREQAgentMessaging099_ListAgentsBrokerFilter(t *testing.T) {
	t.Parallel()
	base := aaStartBase(t)

	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the filters return the right sets", func(deadline time.Time) (bool, string) {
		byPrefix, state := slListAgentsPoll(t, deadline, base.a1, map[string]any{"broker": base.peerFP[:12]})
		if state != "" {
			return false, state
		}
		if got, want := agentNames(byPrefix), []string{"b1", base.longName}; !sameStrings(got, want) {
			return false, "the 12-digit prefix filter returned " + strings.Join(got, ",")
		}
		byAlias, state := slListAgentsPoll(t, deadline, base.a1, map[string]any{"broker": "hostB.peer"})
		if state != "" {
			return false, state
		}
		if got, want := agentNames(byAlias), []string{"b1", base.longName}; !sameStrings(got, want) {
			return false, "the alias filter returned " + strings.Join(got, ",")
		}
		bySelf, state := slListAgentsPoll(t, deadline, base.a1, map[string]any{"broker": base.selfFP[:12]})
		if state != "" {
			return false, state
		}
		if got, want := agentNames(bySelf), []string{"a2"}; !sameStrings(got, want) {
			return false, "this Broker's prefix filter returned " + strings.Join(got, ",")
		}
		return true, ""
	})

	// A separate topology covers a shared alias, a prefix two peers share,
	// and an alias equal to another peer's prefix.
	cc := harness.Up(t, harness.TopoFlat(4))
	aNode, bNode, cNode, dNode := cc.Node("hostA"), cc.Node("hostB"), cc.Node("hostC"), cc.Node("hostD")
	const firstKey = "testdata/colliding_identities/a/identity.key"
	const secondKey = "testdata/colliding_identities/b/identity.key"
	firstPrefix, firstFP := identityFingerprint(t, firstKey)
	secondPrefix, secondFP := identityFingerprint(t, secondKey)
	if firstPrefix[:8] != secondPrefix[:8] {
		t.Fatalf("the fixture identities do not share eight hex digits: %s, %s", firstPrefix, secondPrefix)
	}
	shared8 := firstPrefix[:8]
	installIdentity(t, bNode, "hostB", firstKey)
	installIdentity(t, cNode, "hostC", secondKey)
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig())
	vrStartBroker(t, cNode, vrConfig())
	vrStartBroker(t, dNode, vrConfig("broker:\n  alias: "+yamlString(firstPrefix)))
	opA, opB, opC, opD := vrOperator(t, aNode), vrOperator(t, bNode), vrOperator(t, cNode), vrOperator(t, dNode)

	keyB := vrCreateKey(t, opB)
	vrConnect(t, opA, aaShownAddress(t, cc, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
	keyC := vrCreateKey(t, opC)
	vrConnect(t, opA, aaShownAddress(t, cc, "hostC", keyC.Addresses), keyC.Key).MustOK(t)
	keyD := vrCreateKey(t, opD)
	vrConnect(t, opA, aaShownAddress(t, cc, "hostD", keyD.Addresses), keyD.Key).MustOK(t)

	// B and C take the same alias after the pairings.
	opB.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "shared"}).MustOK(t)
	opC.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "shared"}).MustOK(t)

	a1 := vrStartSession(t, aNode, "a1", vrTopic)
	b1 := vrStartSession(t, bNode, "b1", vrTopic)
	c1 := vrStartSession(t, cNode, "c1", vrTopic)
	d1 := vrStartSession(t, dNode, "d1", vrTopic)
	defer a1.End(t)
	defer b1.End(t)
	defer c1.End(t)
	defer d1.End(t)

	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A lists the shared alias and D's prefix", func(deadline time.Time) (bool, string) {
		out, state := slListAgentsPoll(t, deadline, a1, nil)
		if state != "" {
			return false, state
		}
		entry, ok := vrFindAgent(out, "b1")
		if !ok || entry.Address != "b1@shared" {
			return false, "b1 is not listed as b1@shared"
		}
		entry, ok = vrFindAgent(out, "c1")
		if !ok || entry.Address != "c1@shared" {
			return false, "c1 is not listed as c1@shared"
		}
		entry, ok = vrFindAgent(out, "d1")
		if !ok || entry.Address != "d1@"+firstPrefix {
			return false, "d1 is not listed under its prefix alias"
		}
		return true, ""
	})

	outAlias, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), a1, map[string]any{"broker": "shared"})
	if state != "" {
		t.Fatalf("list_agents with the shared alias failed: %s", state)
	}
	if got, want := agentNames(outAlias), []string{"b1", "c1"}; !sameStrings(got, want) {
		t.Fatalf("the shared alias filter returned %v, want %v", got, want)
	}

	if _, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), a1, map[string]any{"broker": shared8}); !strings.Contains(state, "matches several Brokers") ||
		!strings.Contains(state, firstFP) || !strings.Contains(state, secondFP) {
		t.Fatalf("list_agents by the shared prefix = %q, want the ambiguous error naming %s and %s", state, firstFP, secondFP)
	}

	outPrefix, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), a1, map[string]any{"broker": firstPrefix})
	if state != "" {
		t.Fatalf("list_agents with the prefix alias failed: %s", state)
	}
	if got, want := agentNames(outPrefix), []string{"b1", "d1"}; !sameStrings(got, want) {
		t.Fatalf("the alias-equals-prefix filter returned %v, want %v", got, want)
	}
}

// TestREQAgentMessaging009And011_HostingBrokerFingerprint checks that a local
// agent's unique address ends with this Broker's fingerprint and a peer lists it
// under the same one, both read from the peer's list_brokers.
func TestREQAgentMessaging009And011_HostingBrokerFingerprint(t *testing.T) {
	t.Parallel()
	base := aaStartBase(t)

	// The independent source is B's list_brokers: it names A's fingerprint.
	var aFP string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "B lists A's fingerprint", func(deadline time.Time) (bool, string) {
		out, state := pairListBrokersPoll(t, deadline, base.b1)
		if state != "" {
			return false, state
		}
		broker, ok := pairBrokerByAlias(out, "hostA.peer")
		if !ok || len(broker.Fingerprint) < 12 {
			return false, "hostA.peer is not listed with a fingerprint"
		}
		aFP = broker.Fingerprint
		return true, ""
	})

	selfA, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), base.a1, nil)
	if state != "" {
		t.Fatalf("A's list_agents failed: %s", state)
	}
	if !strings.HasSuffix(selfA.SelfUniqueAddress, "@"+aFP[:12]) {
		t.Fatalf("A's self_unique_address is %q, want it to end with %q", selfA.SelfUniqueAddress, aFP[:12])
	}
	onB, state := slListAgentsPoll(t, time.Now().Add(harness.ListAgentsWaitBound), base.b1, nil)
	if state != "" {
		t.Fatalf("B's list_agents failed: %s", state)
	}
	entry, ok := vrFindAgent(onB, "a2")
	if !ok || !strings.HasSuffix(entry.UniqueAddress, "@"+aFP[:12]) {
		t.Fatalf("B lists a2 as %q, want it to end with A's %q", entry.UniqueAddress, aFP[:12])
	}
}

// TestREQAgentMessaging095_AmbiguousFingerprintPrefix checks that a fingerprint
// prefix shared by two Brokers fails as ambiguous, while a longer one names one.
func TestREQAgentMessaging095_AmbiguousFingerprintPrefix(t *testing.T) {
	t.Parallel()

	const firstKey = "testdata/colliding_identities/a/identity.key"
	const secondKey = "testdata/colliding_identities/b/identity.key"
	firstPrefix, firstFP := identityFingerprint(t, firstKey)
	secondPrefix, secondFP := identityFingerprint(t, secondKey)
	if firstPrefix[:8] != secondPrefix[:8] {
		t.Fatalf("the fixture identities do not share eight hex digits: %s, %s", firstPrefix, secondPrefix)
	}
	shared := firstPrefix[:8]

	c := harness.Up(t, harness.TopoFlat(3))
	aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	installIdentity(t, bNode, "hostB", firstKey)
	installIdentity(t, cNode, "hostC", secondKey)
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig())
	vrStartBroker(t, cNode, vrConfig())
	opA, opB, opC := vrOperator(t, aNode), vrOperator(t, bNode), vrOperator(t, cNode)

	keyB := vrCreateKey(t, opB)
	vrConnect(t, opA, aaShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
	keyC := vrCreateKey(t, opC)
	vrConnect(t, opA, aaShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key).MustOK(t)
	vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)
	vrWaitConnected(t, aNode, "hostC.peer", vrRelinkBound)

	a1 := vrStartSession(t, aNode, "a1", vrTopic)
	xb := vrStartSession(t, bNode, "x", vrTopic)
	xc := vrStartSession(t, cNode, "x", vrTopic)
	defer a1.End(t)
	defer xb.End(t)
	defer xc.End(t)
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A lists both x agents", func(deadline time.Time) (bool, string) {
		out, state := slListAgentsPoll(t, deadline, a1, nil)
		if state != "" {
			return false, state
		}
		if namesOf(agentNames(out), "x") != 2 {
			return false, "A does not list two x agents"
		}
		return true, ""
	})

	r := a1.Call(t, "send_message", map[string]any{"to": "x@" + shared, "message": "ambiguous"})
	r.MustCode(t, "ambiguous")
	for _, want := range []string{"hostB.peer (" + firstFP + ")", "hostC.peer (" + secondFP + ")"} {
		if !strings.Contains(r.Text, want) {
			t.Fatalf("error = %q, want it to name %s", r.Text, want)
		}
	}
	harness.Consistently(t, vrQuietWindow, "neither x receives the ambiguous send", func() (bool, string) {
		return len(xb.Fake().Frames()) == 0 && len(xc.Fake().Frames()) == 0, "an x agent received the ambiguous send"
	})

	// The 12-digit prefix names B only.
	marker := vrMark("prefix12-")
	a1.Call(t, "send_message", map[string]any{"to": "x@" + firstPrefix, "message": marker}).MustOK(t)
	if body := vrEnvelopeBody(t, xb.WaitFrame(t, vrWaitBound).Content); body != marker {
		t.Fatalf("B's x received %q, want %q", body, marker)
	}
	harness.Consistently(t, vrQuietWindow, "C's x receives nothing for B's 12-digit prefix", func() (bool, string) {
		return len(xc.Fake().Frames()) == 0, "C's x received B's 12-digit prefix send"
	})

	// The sender field's part after "#" is the only Broker reference.
	beforeB, beforeC := len(xb.Fake().Frames()), len(xc.Fake().Frames())
	r = a1.Call(t, "send_message", map[string]any{"to": "x@hostB.peer#" + shared, "message": "ambiguous"})
	r.MustCode(t, "ambiguous")
	for _, want := range []string{"hostB.peer (" + firstFP + ")", "hostC.peer (" + secondFP + ")"} {
		if !strings.Contains(r.Text, want) {
			t.Fatalf("error = %q, want it to name %s", r.Text, want)
		}
	}
	harness.Consistently(t, vrQuietWindow, "neither x receives a sender field naming two Brokers", func() (bool, string) {
		return len(xb.Fake().Frames()) == beforeB && len(xc.Fake().Frames()) == beforeC,
			"an x agent received a sender field naming two Brokers"
	})
}

// TestREQAgentMessaging096_DisplayAddressOverSharedAlias checks that a display
// address over a shared alias is ambiguous only while two agents match it, and
// that each unique address reaches exactly its own agent.
func TestREQAgentMessaging096_DisplayAddressOverSharedAlias(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(3))
	aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig("broker:\n  alias: b-side"))
	vrStartBroker(t, cNode, vrConfig("broker:\n  alias: c-side"))
	opA, opB, opC := vrOperator(t, aNode), vrOperator(t, bNode), vrOperator(t, cNode)

	keyB := vrCreateKey(t, opB)
	vrConnect(t, opA, aaShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
	keyC := vrCreateKey(t, opC)
	vrConnect(t, opA, aaShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key).MustOK(t)
	vrWaitConnected(t, aNode, "b-side", vrRelinkBound)
	vrWaitConnected(t, aNode, "c-side", vrRelinkBound)

	// Both peers take the same alias after the pairings, so A shows the two
	// Brokers under one alias and a display address can name either.
	opB.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "shared"}).MustOK(t)
	opC.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "shared"}).MustOK(t)

	a1 := vrStartSession(t, aNode, "a1", vrTopic)
	b1 := vrStartSession(t, bNode, "b1", vrTopic)
	c1 := vrStartSession(t, cNode, "c1", vrTopic)
	defer a1.End(t)
	defer b1.End(t)
	defer c1.End(t)

	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "a1 lists both shared-alias agents", func(deadline time.Time) (bool, string) {
		out, state := slListAgentsPoll(t, deadline, a1, nil)
		if state != "" {
			return false, state
		}
		entry, ok := vrFindAgent(out, "b1")
		if !ok || entry.Address != "b1@shared" {
			return false, "b1 is not listed as b1@shared"
		}
		entry, ok = vrFindAgent(out, "c1")
		if !ok || entry.Address != "c1@shared" {
			return false, "c1 is not listed as c1@shared"
		}
		return true, ""
	})

	marker := vrMark("shared-one-")
	a1.Call(t, "send_message", map[string]any{"to": "b1@shared", "message": marker}).MustOK(t)
	if body := vrEnvelopeBody(t, b1.WaitFrame(t, vrWaitBound).Content); body != marker {
		t.Fatalf("b1 received %q, want %q", body, marker)
	}

	// A second b1 on C makes the display address name two agents.
	dup := vrStartSession(t, cNode, "b1", vrTopic)
	defer dup.End(t)
	var unique []string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "a1 lists both b1 agents", func(deadline time.Time) (bool, string) {
		got, state := slListAgentsPoll(t, deadline, a1, nil)
		if state != "" {
			return false, state
		}
		unique = unique[:0]
		for _, agent := range got.Agents {
			if name, _, _, ok := uniqueAddressParts(agent.UniqueAddress); ok && name == "b1" {
				unique = append(unique, agent.UniqueAddress)
			}
		}
		if len(unique) != 2 {
			return false, "a1 does not list two b1 unique addresses"
		}
		return true, ""
	})
	beforeB, beforeC := len(b1.Fake().Frames()), len(dup.Fake().Frames())
	r := a1.Call(t, "send_message", map[string]any{"to": "b1@shared", "message": "which b1"})
	r.MustCode(t, "ambiguous")
	for _, address := range unique {
		if !strings.Contains(r.Text, address) {
			t.Fatalf("error = %q, want it to list %q", r.Text, address)
		}
	}
	harness.Consistently(t, vrQuietWindow, "neither b1 receives the ambiguous send", func() (bool, string) {
		return len(b1.Fake().Frames()) == beforeB && len(dup.Fake().Frames()) == beforeC,
			"a b1 received the ambiguous send"
	})

	// Each unique address reaches exactly the agent that owns it.
	firstMarker := vrMark("unique-b1-first-")
	a1.Call(t, "send_message", map[string]any{"to": unique[0], "message": firstMarker}).MustOK(t)
	harness.Eventually(t, vrWaitBound, "exactly one b1 receives the first unique address", func() (bool, string) {
		n := len(b1.Fake().Frames()) + len(dup.Fake().Frames())
		return n == beforeB+beforeC+1, "more or fewer than one b1 received"
	})
	firstReceiver, firstOther := b1, dup
	if len(dup.Fake().Frames()) > beforeC {
		firstReceiver, firstOther = dup, b1
	}
	if body := vrEnvelopeBody(t, firstReceiver.WaitFrame(t, vrWaitBound).Content); body != firstMarker {
		t.Fatalf("the addressed b1 received %q, want %q", body, firstMarker)
	}
	otherBefore := len(firstOther.Fake().Frames())
	harness.Consistently(t, vrQuietWindow, "the other b1 receives nothing for the first unique address", func() (bool, string) {
		return len(firstOther.Fake().Frames()) == otherBefore, "the other b1 received the first unique address"
	})

	secondMarker := vrMark("unique-b1-second-")
	a1.Call(t, "send_message", map[string]any{"to": unique[1], "message": secondMarker}).MustOK(t)
	harness.Eventually(t, vrWaitBound, "the other b1 receives the second unique address", func() (bool, string) {
		return len(firstOther.Fake().Frames()) == otherBefore+1, "the other b1 did not receive the second unique address"
	})
	if body := vrEnvelopeBody(t, firstOther.WaitFrame(t, vrWaitBound).Content); body != secondMarker {
		t.Fatalf("the other b1 received %q, want %q", body, secondMarker)
	}
}

// TestREQAgentMessaging101_AliasThatIsAnotherPeersPrefix checks that an alias
// equal to another peer's fingerprint prefix is ambiguous, while the fingerprint
// forms name the peer.
func TestREQAgentMessaging101_AliasThatIsAnotherPeersPrefix(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(3))
	aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig())
	opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

	keyB := vrCreateKey(t, opB)
	vrConnect(t, opA, aaShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key).MustOK(t)
	vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)

	var peer mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A lists B's fingerprint", func(deadline time.Time) (bool, string) {
		out, state := pairListBrokersPoll(t, deadline, opA)
		if state != "" {
			return false, state
		}
		broker, ok := pairBrokerByAlias(out, "hostB.peer")
		if !ok || len(broker.Fingerprint) < 12 {
			return false, "hostB.peer is not listed with a fingerprint"
		}
		peer = broker
		return true, ""
	})
	prefix := peer.Fingerprint[:12]

	vrStartBroker(t, cNode, vrConfig("broker:\n  alias: "+yamlString(prefix)))
	opC := vrOperator(t, cNode)
	keyC := vrCreateKey(t, opC)
	vrConnect(t, opA, aaShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key).MustOK(t)
	vrWaitConnected(t, aNode, prefix, vrRelinkBound)

	var cFP string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A lists C's fingerprint", func(deadline time.Time) (bool, string) {
		out, state := pairListBrokersPoll(t, deadline, opA)
		if state != "" {
			return false, state
		}
		broker, ok := pairBrokerByAlias(out, prefix)
		if !ok || len(broker.Fingerprint) < 12 {
			return false, "the prefix alias is not listed with a fingerprint"
		}
		cFP = broker.Fingerprint
		return true, ""
	})

	a1 := vrStartSession(t, aNode, "a1", vrTopic)
	xb := vrStartSession(t, bNode, "x", vrTopic)
	defer a1.End(t)
	defer xb.End(t)
	harness.Eventually(t, vrWaitBound, "A lists B's x", func() (bool, string) {
		if !vrSees(t, a1, "x") {
			return false, "A does not list x"
		}
		return true, ""
	})

	r := a1.Call(t, "send_message", map[string]any{"to": "x@" + prefix, "message": "ambiguous"})
	r.MustCode(t, "ambiguous")
	for _, want := range []string{"hostB.peer (" + peer.Fingerprint + ")", prefix + " (" + cFP + ")"} {
		if !strings.Contains(r.Text, want) {
			t.Fatalf("error = %q, want it to name %s", r.Text, want)
		}
	}
	harness.Consistently(t, vrQuietWindow, "B's x receives nothing for the ambiguous address", func() (bool, string) {
		return len(xb.Fake().Frames()) == 0, "B's x received the ambiguous address"
	})

	for _, to := range []string{"x@anything#" + prefix, "x@" + peer.Fingerprint[:13]} {
		marker := vrMark("deliver-")
		a1.Call(t, "send_message", map[string]any{"to": to, "message": marker}).MustOK(t)
		if body := vrEnvelopeBody(t, xb.WaitFrame(t, vrWaitBound).Content); body != marker {
			t.Fatalf("B's x did not receive the message sent to %q", to)
		}
	}
}

// TestREQAgentMessaging100_InteroperationWith063 checks both directions of the
// interoperation with the v0.6.3 release, once with each side initiating.
func TestREQAgentMessaging100_InteroperationWith063(t *testing.T) {
	t.Parallel()

	t.Run("0.6.3 initiates", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoFlat(2).WithHostImage("hostB", harness.ReleaseImage(t, "v0.6.3")))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		vrStartBroker(t, aNode, vrConfig())
		// The v0.6.3 Broker has no injection point and the internal network
		// has no default route, so it is told what to advertise.
		start := bNode.StartBroker(t, harness.BrokerSpec{
			Args:       []string{"--user"},
			ConfigYAML: harness.ConfigYAML(vrConfig(), c.SelfAdvertise("hostB", "net")),
		})
		if !start.Running {
			t.Fatalf("the v0.6.3 Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
		opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

		key := vrCreateKey(t, opB)
		vrConnect(t, opA, aaShownAddress(t, c, "hostB", key.Addresses), key.Key).MustOK(t)
		vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)
		vrWaitConnected(t, bNode, "hostA.peer", vrRelinkBound)

		a1 := vrStartSession(t, aNode, "a1", vrTopic)
		b1 := vrStartSession(t, bNode, "b1", vrTopic)
		defer a1.End(t)
		defer b1.End(t)
		harness.Eventually(t, vrWaitBound, "the v0.6.3 pair sees each other", func() (bool, string) {
			if !vrSees(t, a1, "b1") {
				return false, "a1 does not list b1"
			}
			if !vrSees(t, b1, "a1") {
				return false, "b1 does not list a1"
			}
			return true, ""
		})

		toOld := vrMark("to-old-")
		a1.Call(t, "send_message", map[string]any{"to": "b1@hostB.peer", "message": toOld}).MustOK(t)
		if body := vrEnvelopeBody(t, b1.WaitFrame(t, vrWaitBound).Content); body != toOld {
			t.Fatalf("the v0.6.3 session received %q, want %q", body, toOld)
		}
		aaInteropExchange(t, a1, b1)
	})

	t.Run("0.7 initiates", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoFlat(2).WithHostImage("hostB", harness.ReleaseImage(t, "v0.6.3")))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		vrStartBroker(t, aNode, vrConfig())
		start := bNode.StartBroker(t, harness.BrokerSpec{Args: []string{"--user"}, ConfigYAML: vrConfig()})
		if !start.Running {
			t.Fatalf("the v0.6.3 Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
		opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

		key := vrCreateKey(t, opA)
		vrConnect(t, opB, aaShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
		vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)
		vrWaitConnected(t, bNode, "hostA.peer", vrRelinkBound)

		a1 := vrStartSession(t, aNode, "a1", vrTopic)
		b1 := vrStartSession(t, bNode, "b1", vrTopic)
		defer a1.End(t)
		defer b1.End(t)
		harness.Eventually(t, vrWaitBound, "the 0.7-initiated pair sees each other", func() (bool, string) {
			if !vrSees(t, a1, "b1") {
				return false, "a1 does not list b1"
			}
			if !vrSees(t, b1, "a1") {
				return false, "b1 does not list a1"
			}
			return true, ""
		})

		toOld := vrMark("a-to-old-")
		a1.Call(t, "send_message", map[string]any{"to": "b1@hostB.peer", "message": toOld}).MustOK(t)
		if body := vrEnvelopeBody(t, b1.WaitFrame(t, vrWaitBound).Content); body != toOld {
			t.Fatalf("the v0.6.3 session received %q, want %q", body, toOld)
		}
		aaInteropExchange(t, a1, b1)
	})
}

// aaShownAddress picks the shown address on the flat network.
func aaShownAddress(t *testing.T, c *harness.Cluster, node string, shown []string) string {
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
	t.Fatalf("create_pairing_key on %s returned no shown address", node)
	return ""
}

// uniqueAddressParts splits name [ref]@fingerprint and reports whether it has
// the unique form.
func uniqueAddressParts(address string) (name, ref, fp string, ok bool) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return "", "", "", false
	}
	fp = address[at+1:]
	head := address[:at]
	open := strings.LastIndexByte(head, '[')
	if open < 0 || !strings.HasSuffix(head, "]") {
		return "", "", "", false
	}
	name = strings.TrimSpace(head[:open])
	ref = head[open+1 : len(head)-1]
	if name == "" || len(ref) < 6 || len(ref) > 12 || len(fp) != 12 {
		return "", "", "", false
	}
	for i := 0; i < len(fp); i++ {
		c := fp[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return "", "", "", false
		}
	}
	return name, ref, fp, true
}

// senderFingerprint returns the 12 hex digits after the last "#" of a sender
// field, or "".
func senderFingerprint(t *testing.T, field string) string {
	t.Helper()
	hash := strings.LastIndexByte(field, '#')
	if hash < 0 || len(field)-hash-1 != 12 {
		t.Fatalf("sender field %q has no 12-digit fingerprint suffix", field)
	}
	return field[hash+1:]
}

// installIdentity writes a prepared identity.key into the node's data directory
// before its Broker starts.
func installIdentity(t *testing.T, node *harness.Node, name, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading identity %s: %v", path, err)
	}
	encoded := base64.StdEncoding.EncodeToString(data)
	script := `mkdir -p "$HOME/.peers" && chmod 700 "$HOME/.peers" && printf %s '` + encoded +
		`' | base64 -d > "$HOME/.peers/identity.key" && chmod 600 "$HOME/.peers/identity.key"`
	if res := node.Exec(t, []string{"sh", "-c", script}, nil); res.ExitCode != 0 {
		t.Fatalf("installing %s on %s: exit %d: %s", path, name, res.ExitCode, res.Stderr)
	}
}

// identityFingerprint reads a prepared Ed25519 identity and returns its 12-hex
// prefix and full 64-hex fingerprint.
func identityFingerprint(t *testing.T, path string) (prefix, full string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading identity %s: %v", path, err)
	}
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("identity %s is not PEM", path)
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		t.Fatalf("parsing identity %s: %v", path, err)
	}
	priv, ok := key.(ed25519.PrivateKey)
	if !ok {
		t.Fatalf("identity %s is %T, want an Ed25519 key", path, key)
	}
	fp := pairing.FingerprintOf(priv.Public().(ed25519.PublicKey))
	full = hex.EncodeToString(fp[:])
	return full[:12], full
}

// findAgentByUniqueName finds an entry by the full name in its unique address,
// which a long display address cannot carry.
func findAgentByUniqueName(out mcpserver.ListAgentsOut, name string) (mcpserver.AgentOut, bool) {
	for _, agent := range out.Agents {
		if got, _, _, ok := uniqueAddressParts(agent.UniqueAddress); ok && got == name {
			return agent, true
		}
	}
	return mcpserver.AgentOut{}, false
}

// agentNames returns the full names of the listed agents, sorted.
func agentNames(out mcpserver.ListAgentsOut) []string {
	names := make([]string, 0, len(out.Agents))
	for _, agent := range out.Agents {
		if name, _, _, ok := uniqueAddressParts(agent.UniqueAddress); ok {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// aaInteropExchange drives the four interoperation steps: a1 sends to b1's
// unique address, b1 replies to the arriving sender field, b1 sends to a1 by
// display address, and a1 replies to the sender field the 0.7 Broker composed.
func aaInteropExchange(t *testing.T, a1, b1 *harness.Session) {
	t.Helper()
	var bUnique string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "a1 lists b1's unique address", func(deadline time.Time) (bool, string) {
		out, state := slListAgentsPoll(t, deadline, a1, nil)
		if state != "" {
			return false, state
		}
		entry, ok := vrFindAgent(out, "b1")
		if !ok || entry.UniqueAddress == "" {
			return false, "b1's unique address is not listed"
		}
		bUnique = entry.UniqueAddress
		return true, ""
	})

	first := vrMark("interop-a-")
	a1.Call(t, "send_message", map[string]any{"to": bUnique, "message": first}).MustOK(t)
	arrived := b1.WaitFrame(t, vrWaitBound)
	if body := vrEnvelopeBody(t, arrived.Content); body != first {
		t.Fatalf("b1 received %q, want %q", body, first)
	}
	reply := vrMark("interop-a-reply-")
	b1.Call(t, "send_message", map[string]any{"to": arrived.FromName, "message": reply}).MustOK(t)
	if body := vrEnvelopeBody(t, a1.WaitFrame(t, vrWaitBound).Content); body != reply {
		t.Fatalf("a1 received %q, want the reply %q", body, reply)
	}

	back := vrMark("interop-b-")
	b1.Call(t, "send_message", map[string]any{"to": "a1@hostA.peer", "message": back}).MustOK(t)
	fromB := a1.WaitFrame(t, vrWaitBound)
	if body := vrEnvelopeBody(t, fromB.Content); body != back {
		t.Fatalf("a1 received %q, want %q", body, back)
	}
	if !strings.HasPrefix(fromB.FromName, "b1@hostB.peer#") {
		t.Fatalf("the 0.7 sender field is %q, want b1@hostB.peer and B's fingerprint", fromB.FromName)
	}
	var bFP string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A lists B's fingerprint", func(deadline time.Time) (bool, string) {
		out, state := pairListBrokersPoll(t, deadline, a1)
		if state != "" {
			return false, state
		}
		broker, ok := pairBrokerByAlias(out, "hostB.peer")
		if !ok || len(broker.Fingerprint) < 12 {
			return false, "hostB.peer is not listed with a fingerprint"
		}
		bFP = broker.Fingerprint
		return true, ""
	})
	if got := senderFingerprint(t, fromB.FromName); got != bFP[:12] {
		t.Fatalf("the sender fingerprint is %q, want B's %q", got, bFP[:12])
	}
	backReply := vrMark("interop-b-reply-")
	a1.Call(t, "send_message", map[string]any{"to": fromB.FromName, "message": backReply}).MustOK(t)
	if body := vrEnvelopeBody(t, b1.WaitFrame(t, vrWaitBound).Content); body != backReply {
		t.Fatalf("b1 received %q, want the reply %q", body, backReply)
	}
}

// namesOf counts how many names equal want.
func namesOf(names []string, want string) int {
	n := 0
	for _, name := range names {
		if name == want {
			n++
		}
	}
	return n
}
