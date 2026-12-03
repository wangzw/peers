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
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/pairing"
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

	t.Run("REQ-agent-messaging-095 an ambiguous fingerprint prefix", func(t *testing.T) {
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
		vrConnect(t, opA, aaShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key, "").MustOK(t)
		keyC := vrCreateKey(t, opC)
		vrConnect(t, opA, aaShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key, "").MustOK(t)
		vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)
		vrWaitConnected(t, aNode, "hostC.peer", vrRelinkBound)

		a1 := vrStartSession(t, aNode, "a1", vrTopic)
		defer a1.End(t)
		r := a1.Call(t, "send_message", map[string]any{"to": "x@" + shared, "message": "ambiguous"})
		r.MustCode(t, "ambiguous")
		if !strings.Contains(r.Text, "matches several Brokers") {
			t.Fatalf("error = %q, want the several-Brokers text", r.Text)
		}
		for _, fp := range []string{firstFP, secondFP} {
			if !strings.Contains(r.Text, fp) {
				t.Fatalf("error = %q, want it to list fingerprint %s", r.Text, fp)
			}
		}
	})

	t.Run("REQ-agent-messaging-096 a display address over a shared alias", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(3))
		aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		vrStartBroker(t, aNode, vrConfig())
		vrStartBroker(t, bNode, vrConfig("broker:\n  alias: shared"))
		vrStartBroker(t, cNode, vrConfig("broker:\n  alias: shared"))
		opA, opB, opC := vrOperator(t, aNode), vrOperator(t, bNode), vrOperator(t, cNode)

		keyB := vrCreateKey(t, opB)
		vrConnect(t, opA, aaShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key, "").MustOK(t)
		keyC := vrCreateKey(t, opC)
		// C reports the same alias, so A needs a local alias to pair; the agent
		// addresses still use the alias C reports.
		vrConnect(t, opA, aaShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key, "c-local").MustOK(t)
		vrWaitConnected(t, aNode, "shared", vrRelinkBound)
		vrWaitConnected(t, aNode, "c-local", vrRelinkBound)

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
			if _, ok := vrFindAgent(out, "b1"); !ok {
				return false, "b1 is not listed"
			}
			if _, ok := vrFindAgent(out, "c1"); !ok {
				return false, "c1 is not listed"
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
		r := a1.Call(t, "send_message", map[string]any{"to": "b1@shared", "message": "which b1"})
		r.MustCode(t, "ambiguous")
		for _, address := range unique {
			if !strings.Contains(r.Text, address) {
				t.Fatalf("error = %q, want it to list %q", r.Text, address)
			}
		}
	})

	t.Run("REQ-agent-messaging-101 an alias that is another peer's prefix", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(3))
		aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		vrStartBroker(t, aNode, vrConfig())
		vrStartBroker(t, bNode, vrConfig())
		opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

		keyB := vrCreateKey(t, opB)
		vrConnect(t, opA, aaShownAddress(t, c, "hostB", keyB.Addresses), keyB.Key, "").MustOK(t)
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

		vrStartBroker(t, cNode, vrConfig("broker:\n  alias: "+prefix))
		opC := vrOperator(t, cNode)
		keyC := vrCreateKey(t, opC)
		vrConnect(t, opA, aaShownAddress(t, c, "hostC", keyC.Addresses), keyC.Key, "").MustOK(t)
		vrWaitConnected(t, aNode, prefix, vrRelinkBound)

		a1 := vrStartSession(t, aNode, "a1", vrTopic)
		defer a1.End(t)
		r := a1.Call(t, "send_message", map[string]any{"to": "x@" + prefix, "message": "ambiguous"})
		r.MustCode(t, "ambiguous")
		if !strings.Contains(r.Text, "matches several Brokers") || !strings.Contains(r.Text, prefix) {
			t.Fatalf("error = %q, want the several-Brokers text naming %s", r.Text, prefix)
		}
	})

	t.Run("REQ-agent-messaging-100 interoperation with 0.6.3", func(t *testing.T) {
		t.Run("0.6.3 initiates", func(t *testing.T) {
			c := harness.Up(t, harness.TopoFlat(2).WithHostImage("hostB", harness.ReleaseImage(t, "v0.6.3")))
			aNode, bNode := c.Node("hostA"), c.Node("hostB")
			vrStartBroker(t, aNode, vrConfig())
			start := bNode.StartBroker(t, harness.BrokerSpec{Args: []string{"--user"}, ConfigYAML: vrConfig()})
			if !start.Running {
				t.Fatalf("the v0.6.3 Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
			}
			opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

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

			toOld := vrMark("to-old-")
			a1.Call(t, "send_message", map[string]any{"to": "b1@hostB.peer", "message": toOld}).MustOK(t)
			if body := vrEnvelopeBody(t, b1.WaitFrame(t, vrWaitBound).Content); body != toOld {
				t.Fatalf("the v0.6.3 session received %q, want %q", body, toOld)
			}
			toNew := vrMark("to-new-")
			b1.Call(t, "send_message", map[string]any{"to": "a1@hostA.peer", "message": toNew}).MustOK(t)
			if body := vrEnvelopeBody(t, a1.WaitFrame(t, vrWaitBound).Content); body != toNew {
				t.Fatalf("the 0.7 session received %q, want %q", body, toNew)
			}
		})

		t.Run("0.7 initiates", func(t *testing.T) {
			c := harness.Up(t, harness.TopoFlat(2).WithHostImage("hostB", harness.ReleaseImage(t, "v0.6.3")))
			aNode, bNode := c.Node("hostA"), c.Node("hostB")
			vrStartBroker(t, aNode, vrConfig())
			start := bNode.StartBroker(t, harness.BrokerSpec{Args: []string{"--user"}, ConfigYAML: vrConfig()})
			if !start.Running {
				t.Fatalf("the v0.6.3 Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
			}
			opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)

			key := vrCreateKey(t, opA)
			vrConnect(t, opB, aaShownAddress(t, c, "hostA", key.Addresses), key.Key, "").MustOK(t)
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
			toNew := vrMark("old-to-a-")
			b1.Call(t, "send_message", map[string]any{"to": "a1@hostA.peer", "message": toNew}).MustOK(t)
			if body := vrEnvelopeBody(t, a1.WaitFrame(t, vrWaitBound).Content); body != toNew {
				t.Fatalf("the 0.7 session received %q, want %q", body, toNew)
			}
		})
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
