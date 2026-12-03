//go:build e2e

package e2e

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestAgentAddresses covers the two-address model end to end: unique addresses
// in list_agents, a fingerprint prefix naming a Broker, a sender field as the
// reply address, a non-prefix suffix after "#", the broker filter, and the
// v0.6.3 interoperation.
func TestAgentAddresses(t *testing.T) {
	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig())
	opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

	key := vrCreateKey(t, opA)
	vrConnect(t, opB, aaShownAddress(t, c, "hostA", key.Addresses), key.Key, "").MustOK(t)
	vrWaitConnected(t, bNode, "hostA.peer", vrRelinkBound)
	vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)

	a1 := vrStartSession(t, aNode, "a1", vrTopic)
	b1 := vrStartSession(t, bNode, "b1", vrTopic)
	defer a1.End(t)
	defer b1.End(t)

	var out mcpserver.ListAgentsOut
	var bEntry mcpserver.AgentOut
	var selfFP, peerFP string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "both addresses are listed", func(deadline time.Time) (bool, string) {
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
		out, bEntry, selfFP, peerFP = got, entry, sfp, fp
		return true, ""
	})
	if !vrSees(t, b1, "a1") {
		t.Fatal("b1 does not list a1")
	}

	t.Run("REQ-agent-messaging-093 unique_address always routes", func(t *testing.T) {
		marker := vrMark("unique-")
		a1.Call(t, "send_message", map[string]any{"to": bEntry.UniqueAddress, "message": marker}).MustOK(t)
		frame := b1.WaitFrame(t, vrWaitBound)
		if body := vrEnvelopeBody(t, frame.Content); body != marker {
			t.Fatalf("b1 received %q, want %q", body, marker)
		}
		if !senderFieldHas(t, frame.FromName, "a1@hostA.peer") {
			t.Fatalf("the sender field is %q, want a1@hostA.peer and a fingerprint", frame.FromName)
		}
		if got := senderFingerprint(t, frame.FromName); got != selfFP {
			t.Fatalf("the sender fingerprint is %q, want %q", got, selfFP)
		}
	})

	t.Run("REQ-agent-messaging-094 a prefix names a Broker", func(t *testing.T) {
		marker := vrMark("prefix-")
		a1.Call(t, "send_message", map[string]any{"to": "b1@" + peerFP[:8], "message": marker}).MustOK(t)
		frame := b1.WaitFrame(t, vrWaitBound)
		if body := vrEnvelopeBody(t, frame.Content); body != marker {
			t.Fatalf("b1 received %q, want %q", body, marker)
		}
	})

	t.Run("REQ-agent-messaging-097 a non-prefix after # names no Broker", func(t *testing.T) {
		r := a1.Call(t, "send_message", map[string]any{"to": "b1@hostB.peer#hostB.peer", "message": "nowhere"})
		r.MustCode(t, "not_found")
		if !strings.Contains(r.Text, `no Broker is known as "hostB.peer#hostB.peer"`) {
			t.Fatalf("error = %q, want it to name the whole reference text", r.Text)
		}
	})

	t.Run("REQ-agent-messaging-099 list_agents broker filter", func(t *testing.T) {
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the filter returns b1", func(deadline time.Time) (bool, string) {
			byPrefix, state := slListAgentsPoll(t, deadline, a1, map[string]any{"broker": peerFP[:8]})
			if state != "" {
				return false, state
			}
			if _, ok := vrFindAgent(byPrefix, "b1"); !ok {
				return false, "the prefix filter does not list b1"
			}
			byAlias, state := slListAgentsPoll(t, deadline, a1, map[string]any{"broker": "hostB.peer"})
			if state != "" {
				return false, state
			}
			if _, ok := vrFindAgent(byAlias, "b1"); !ok {
				return false, "the alias filter does not list b1"
			}
			return true, ""
		})
	})

	t.Run("REQ-agent-messaging-100 interoperation with 0.6.3", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2).WithHostImage("hostB", harness.ReleaseImage(t, "v0.6.3")))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		vrStartBroker(t, aNode, vrConfig())
		start := bNode.StartBroker(t, harness.BrokerSpec{Args: []string{"--user"}, ConfigYAML: vrConfig()})
		if !start.Running {
			t.Fatalf("the v0.6.3 Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
		opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

		// hostB starts the first pairing.
		key := vrCreateKey(t, opB)
		vrConnect(t, opA, aaShownAddress(t, c, "hostB", key.Addresses), key.Key, "").MustOK(t)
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

		marker := vrMark("to-old-")
		a1.Call(t, "send_message", map[string]any{"to": "b1@hostB.peer", "message": marker}).MustOK(t)
		if body := vrEnvelopeBody(t, b1.WaitFrame(t, vrWaitBound).Content); body != marker {
			t.Fatalf("the v0.6.3 session received %q, want %q", body, marker)
		}
	})

	if selfFP == "" || out.SelfUniqueAddress == "" {
		t.Fatal("the address assertions did not run")
	}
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
