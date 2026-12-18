//go:build e2e

package e2e

import (
	"fmt"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/test/e2e/harness"
)

const acPeers = "/usr/local/bin/peers"

// acAddressBrokerDoc is the broker member of the peers address --json
// document.
type acAddressBrokerDoc struct {
	Alias       string `json:"alias"`
	Fingerprint string `json:"fingerprint"`
	Local       bool   `json:"local"`
}

// acAddressDoc is the peers address --json document.
type acAddressDoc struct {
	Format      int                `json:"format"`
	Name        string             `json:"name"`
	SenderField string             `json:"sender_field"`
	Broker      acAddressBrokerDoc `json:"broker"`
}

func acRun(t *testing.T, node *harness.Node, args ...string) harness.ExecResult {
	t.Helper()
	return node.Exec(t, append([]string{acPeers, "address"}, args...), nil)
}

func acDecodeAddressDoc(t *testing.T, what string, res harness.ExecResult) acAddressDoc {
	t.Helper()
	if res.ExitCode != 0 {
		t.Fatalf("%s exited %d, want 0\nstdout: %s\nstderr: %s", what, res.ExitCode, res.Stdout, res.Stderr)
	}
	if res.Stderr != "" {
		t.Fatalf("%s wrote to standard error: %q", what, res.Stderr)
	}
	return decodeOneLineJSON[acAddressDoc](t, what, res.Stdout)
}

func acAssertRefusal(t *testing.T, node *harness.Node, wantCode int, wantStderr string, args ...string) {
	t.Helper()
	run := strings.Join(args, " ")
	res := acRun(t, node, args...)
	if res.ExitCode != wantCode {
		t.Errorf("peers address %s exited %d, want %d\nstdout: %s\nstderr: %s",
			run, res.ExitCode, wantCode, res.Stdout, res.Stderr)
	}
	if res.Stdout != "" {
		t.Errorf("peers address %s wrote %q to standard output, want nothing", run, res.Stdout)
	}
	if res.Stderr != wantStderr {
		t.Errorf("peers address %s standard error = %q, want %q", run, res.Stderr, wantStderr)
	}
}

// TestREQAgentMessaging144_AddressCommandPrintsSenderField checks that peers
// address prints the sender field this Broker and a paired Broker render,
// that the printed field equals the from-name a receiver sees, and that the
// --json document carries the normalized name and the Broker's identity.
func TestREQAgentMessaging144_AddressCommandPrintsSenderField(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig())
	opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

	key := vrCreateKey(t, opA)
	vrConnect(t, opB, aaShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
	vrWaitConnected(t, bNode, "hostA.peer", vrRelinkBound)
	vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)

	aFP := alIdentityFingerprint(t, aNode)
	bFP := alIdentityFingerprint(t, bNode)
	localLine := "api-worker@hostA.peer#" + aFP[:12]

	// No session named api-worker is registered on A: the command prints the
	// field without consulting any registration.
	res := acRun(t, aNode, "api-worker")
	if res.ExitCode != 0 || res.Stderr != "" || res.Stdout != localLine+"\n" {
		t.Fatalf("peers address api-worker = exit %d, stdout %q, stderr %q; want 0, %q, empty",
			res.ExitCode, res.Stdout, res.Stderr, localLine+"\n")
	}

	// A run for a name no session holds succeeds as well.
	ghostLine := "ghost@hostA.peer#" + aFP[:12]
	res = acRun(t, aNode, "ghost")
	if res.ExitCode != 0 || res.Stderr != "" || res.Stdout != ghostLine+"\n" {
		t.Fatalf("peers address ghost = exit %d, stdout %q, stderr %q; want 0, %q, empty",
			res.ExitCode, res.Stdout, res.Stderr, ghostLine+"\n")
	}

	// --json carries this Broker's alias, fingerprint and local true.
	res = acRun(t, aNode, "api-worker", "--json")
	doc := acDecodeAddressDoc(t, "peers address api-worker --json", res)
	wantLocal := acAddressDoc{
		Format:      1,
		Name:        "api-worker",
		SenderField: localLine,
		Broker: acAddressBrokerDoc{
			Alias:       "hostA.peer",
			Fingerprint: aFP,
			Local:       true,
		},
	}
	if doc != wantLocal {
		t.Errorf("peers address api-worker --json = %+v, want %+v", doc, wantLocal)
	}

	// A local session of that name sends to another session on the same
	// Broker; the receiver's from-name equals the printed line.
	senderA := vrStartSession(t, aNode, "api-worker", vrTopic)
	sinkA := vrStartSession(t, aNode, "sink", vrTopic)
	defer senderA.End(t)
	defer sinkA.End(t)
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the local sender sees the receiver", func(deadline time.Time) (bool, string) {
		out, state := vrListAgentsPoll(t, deadline, senderA)
		if state != "" {
			return false, state
		}
		if _, ok := vrFindAgent(out, "sink"); !ok {
			return false, "sink is not listed"
		}
		return true, ""
	})
	localMarker := vrMark("local-")
	senderA.Call(t, "send_message", map[string]any{"to": "sink@hostA.peer", "message": localMarker}).MustOK(t)
	frame := sinkA.WaitFrame(t, vrWaitBound)
	if body := vrEnvelopeBody(t, frame.Content); body != localMarker {
		t.Fatalf("the receiver got body %q, want %q", body, localMarker)
	}
	if frame.FromName != localLine {
		t.Fatalf("the receiver's from-name is %q, want the printed line %q", frame.FromName, localLine)
	}

	// A name normalization changes is compared with the session registered
	// under the normalized name.
	norm := vrStartSession(t, aNode, "Upper Case", vrTopic)
	defer norm.End(t)
	normLine := "upper-case@hostA.peer#" + aFP[:12]
	res = acRun(t, aNode, "Upper Case")
	if res.ExitCode != 0 || res.Stderr != "" || res.Stdout != normLine+"\n" {
		t.Fatalf("peers address Upper Case = exit %d, stdout %q, stderr %q; want 0, %q, empty",
			res.ExitCode, res.Stdout, res.Stderr, normLine+"\n")
	}
	res = acRun(t, aNode, "Upper Case", "--json")
	normDoc := acDecodeAddressDoc(t, "peers address Upper Case --json", res)
	wantNorm := acAddressDoc{
		Format:      1,
		Name:        "upper-case",
		SenderField: normLine,
		Broker: acAddressBrokerDoc{
			Alias:       "hostA.peer",
			Fingerprint: aFP,
			Local:       true,
		},
	}
	if normDoc != wantNorm {
		t.Errorf("peers address Upper Case --json = %+v, want %+v", normDoc, wantNorm)
	}
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the normalized-name session sees the receiver", func(deadline time.Time) (bool, string) {
		out, state := vrListAgentsPoll(t, deadline, norm)
		if state != "" {
			return false, state
		}
		if _, ok := vrFindAgent(out, "sink"); !ok {
			return false, "sink is not listed"
		}
		return true, ""
	})
	normMarker := vrMark("normalized-")
	norm.Call(t, "send_message", map[string]any{"to": "sink@hostA.peer", "message": normMarker}).MustOK(t)
	frame = sinkA.WaitFrame(t, vrWaitBound)
	if body := vrEnvelopeBody(t, frame.Content); body != normMarker {
		t.Fatalf("the receiver got body %q, want %q", body, normMarker)
	}
	if frame.FromName != normLine {
		t.Fatalf("the normalized name's from-name is %q, want the printed line %q", frame.FromName, normLine)
	}

	// A session of that name on B sends to the session on A; the field the
	// command prints for B's alias and for a prefix of B's fingerprint equals
	// the receiver's from-name.
	senderB := vrStartSession(t, bNode, "api-worker", vrTopic)
	defer senderB.End(t)
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "A lists B's api-worker and B lists A's sink", func(deadline time.Time) (bool, string) {
		outA, state := vrListAgentsPoll(t, deadline, sinkA)
		if state != "" {
			return false, state
		}
		found := false
		for _, agent := range outA.Agents {
			if name, _, alias := vrSplitAddress(agent.Address); name == "api-worker" && alias == "hostB.peer" {
				found = true
				break
			}
		}
		if !found {
			return false, "A does not list api-worker@hostB.peer"
		}
		outB, state := vrListAgentsPoll(t, deadline, senderB)
		if state != "" {
			return false, state
		}
		if _, ok := vrFindAgent(outB, "sink"); !ok {
			return false, "B does not list sink"
		}
		return true, ""
	})

	peerLine := "api-worker@hostB.peer#" + bFP[:12]
	for _, ref := range []string{"hostB.peer", bFP[:12]} {
		res = acRun(t, aNode, "api-worker", "--broker", ref)
		if res.ExitCode != 0 || res.Stderr != "" || res.Stdout != peerLine+"\n" {
			t.Fatalf("peers address api-worker --broker %s = exit %d, stdout %q, stderr %q; want 0, %q, empty",
				ref, res.ExitCode, res.Stdout, res.Stderr, peerLine+"\n")
		}
	}
	for _, ref := range []string{"hostB.peer", bFP[:12]} {
		res = acRun(t, aNode, "api-worker", "--broker", ref, "--json")
		doc = acDecodeAddressDoc(t, "peers address api-worker --broker "+ref+" --json", res)
		wantPeer := acAddressDoc{
			Format:      1,
			Name:        "api-worker",
			SenderField: peerLine,
			Broker: acAddressBrokerDoc{
				Alias:       "hostB.peer",
				Fingerprint: bFP,
				Local:       false,
			},
		}
		if doc != wantPeer {
			t.Errorf("peers address api-worker --broker %s --json = %+v, want %+v", ref, doc, wantPeer)
		}
	}

	peerMarker := vrMark("paired-")
	senderB.Call(t, "send_message", map[string]any{"to": "sink@hostA.peer", "message": peerMarker}).MustOK(t)
	frame = sinkA.WaitFrame(t, vrWaitBound)
	if body := vrEnvelopeBody(t, frame.Content); body != peerMarker {
		t.Fatalf("the receiver got body %q, want %q", body, peerMarker)
	}
	if frame.FromName != peerLine {
		t.Fatalf("the paired sender's from-name is %q, want the printed line %q", frame.FromName, peerLine)
	}
}

// TestREQAgentMessaging145_AddressCommandRefuses checks that peers address
// writes nothing to standard output and exits with the stated status and a
// reason on standard error for each refusal, and that a name whose sender
// field would need a disambiguator or shortening is refused for that reason.
func TestREQAgentMessaging145_AddressCommandRefuses(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	vrStartBroker(t, aNode, vrConfig())
	vrStartBroker(t, bNode, vrConfig())
	opA, opB := vrOperator(t, aNode), vrOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

	key := vrCreateKey(t, opA)
	vrConnect(t, opB, aaShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
	vrWaitConnected(t, bNode, "hostA.peer", vrRelinkBound)
	vrWaitConnected(t, aNode, "hostB.peer", vrRelinkBound)
	aFP := alIdentityFingerprint(t, aNode)

	t.Run("name refusals", func(t *testing.T) {
		sink := vrStartSession(t, aNode, "sink", vrTopic)
		defer sink.End(t)

		acAssertRefusal(t, aNode, 2,
			"peers address: name \"api@worker\" is not usable: the name contains \"@\"\nRun 'peers address --help' for usage.\n",
			"api@worker")
		acAssertRefusal(t, aNode, 2,
			"peers address: name \"api*worker\" is not usable: the name contains \"*\"\nRun 'peers address --help' for usage.\n",
			"api*worker")

		const dirtyName = `a"b`
		acAssertRefusal(t, aNode, 2,
			"peers address: name \"a\\\"b\" changes when cleaned for sending; use a name cleaning leaves unchanged\nRun 'peers address --help' for usage.\n",
			dirtyName)

		// The harness can register a session under this name, so the test also
		// checks why the command refuses: the recipient's from-name carries a
		// disambiguator.
		dirty := vrStartSession(t, aNode, dirtyName, vrTopic)
		defer dirty.End(t)
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the cleaned-name session sees the receiver", func(deadline time.Time) (bool, string) {
			out, state := vrListAgentsPoll(t, deadline, dirty)
			if state != "" {
				return false, state
			}
			if _, ok := vrFindAgent(out, "sink"); !ok {
				return false, "sink is not listed"
			}
			return true, ""
		})
		dirtyMarker := vrMark("cleaned-")
		dirty.Call(t, "send_message", map[string]any{"to": "sink@hostA.peer", "message": dirtyMarker}).MustOK(t)
		frame := sink.WaitFrame(t, vrWaitBound)
		if body := vrEnvelopeBody(t, frame.Content); body != dirtyMarker {
			t.Fatalf("the receiver got body %q, want %q", body, dirtyMarker)
		}
		if !strings.HasPrefix(frame.FromName, "ab [") ||
			!strings.HasSuffix(frame.FromName, "]@hostA.peer#"+aFP[:12]) {
			t.Fatalf("the cleaned name's from-name is %q, want ab [<ref>]@hostA.peer#%s", frame.FromName, aFP[:12])
		}
		if envelope.CleanSignature(frame.FromName) != frame.FromName {
			t.Fatalf("the receiver would rewrite the sender field %q", frame.FromName)
		}

		longName := strings.Repeat("x", 50)
		acAssertRefusal(t, aNode, 2,
			"peers address: sender field for name \""+longName+"\" is too long: it must fit within 64 code points and 200 bytes\nRun 'peers address --help' for usage.\n",
			longName)

		// A session of that name registers, and the recipient's field is
		// shortened and carries the full ref.
		longSess := vrStartSession(t, aNode, longName, vrTopic)
		defer longSess.End(t)
		var fullRef string
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the long-named session is listed with its full ref", func(deadline time.Time) (bool, string) {
			out, state := vrListAgentsPoll(t, deadline, sink)
			if state != "" {
				return false, state
			}
			for _, agent := range out.Agents {
				if name, ref, _, ok := uniqueAddressParts(agent.UniqueAddress); ok && name == longName {
					fullRef = ref
					return true, ""
				}
			}
			return false, "the long-named agent is not listed"
		})
		if len(fullRef) != 12 {
			t.Fatalf("the long-named agent's ref is %q, want the full 12-character ref", fullRef)
		}
		longMarker := vrMark("long-")
		longSess.Call(t, "send_message", map[string]any{"to": "sink@hostA.peer", "message": longMarker}).MustOK(t)
		frame = sink.WaitFrame(t, vrWaitBound)
		if body := vrEnvelopeBody(t, frame.Content); body != longMarker {
			t.Fatalf("the receiver got body %q, want %q", body, longMarker)
		}
		if n := utf8.RuneCountInString(frame.FromName); n > 64 {
			t.Fatalf("the long name's sender field is %d code points, want at most 64: %q", n, frame.FromName)
		}
		open := strings.Index(frame.FromName, " [")
		closeAt := strings.Index(frame.FromName, "]@")
		if open <= 0 || closeAt <= open+2 {
			t.Fatalf("the long name's sender field %q carries no shortened name and ref", frame.FromName)
		}
		namePart := frame.FromName[:open]
		refPart := frame.FromName[open+2 : closeAt]
		if namePart == "" || !strings.HasPrefix(longName, namePart) || len(namePart) >= len(longName) {
			t.Fatalf("the long name's sender field name %q is not a shortened prefix of %q", namePart, longName)
		}
		if refPart != fullRef {
			t.Fatalf("the long name's sender field ref is %q, want the full ref %q", refPart, fullRef)
		}
		if suffix := frame.FromName[closeAt:]; suffix != "]@hostA.peer#"+aFP[:12] {
			t.Fatalf("the long name's sender field suffix is %q, want %q", suffix, "]@hostA.peer#"+aFP[:12])
		}
	})

	t.Run("paired Broker reference", func(t *testing.T) {
		for _, ref := range []string{"nope", "hostA.peer"} {
			acAssertRefusal(t, aNode, 2,
				"peers address: no paired Broker has the alias or fingerprint \""+ref+
					"\"; peers broker list shows the paired Brokers\nRun 'peers address --help' for usage.\n",
				"api-worker", "--broker", ref)
		}
	})

	t.Run("shared alias across two peers", func(t *testing.T) {
		shared := harness.Up(t, harness.TopoFlat(3))
		xNode, yNode, zNode := shared.Node("hostA"), shared.Node("hostB"), shared.Node("hostC")
		vrStartBroker(t, xNode, vrConfig())
		vrStartBroker(t, yNode, vrConfig())
		vrStartBroker(t, zNode, vrConfig("broker:\n  alias: hostA.peer"))
		opX, opY, opZ := vrOperator(t, xNode), vrOperator(t, yNode), vrOperator(t, zNode)
		defer opX.End(t)
		defer opY.End(t)
		defer opZ.End(t)

		keyX := vrCreateKey(t, opY)
		vrConnect(t, opX, aaShownAddress(t, shared, "hostB", keyX.Addresses), keyX.Key).MustOK(t)
		keyZ := vrCreateKey(t, opY)
		vrConnect(t, opZ, aaShownAddress(t, shared, "hostB", keyZ.Addresses), keyZ.Key).MustOK(t)

		wantFPs := []string{alIdentityFingerprint(t, xNode), alIdentityFingerprint(t, zNode)}
		sort.Strings(wantFPs)
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "Y lists both peers under hostA.peer", func(deadline time.Time) (bool, string) {
			out, state := pairListBrokersPoll(t, deadline, opY)
			if state != "" {
				return false, state
			}
			var got []string
			for _, broker := range out.Brokers {
				if broker.IsPeer && broker.Alias == "hostA.peer" {
					got = append(got, broker.Fingerprint)
				}
			}
			if len(got) != 2 {
				return false, fmt.Sprintf("Y lists %d peers under hostA.peer, want 2", len(got))
			}
			sort.Strings(got)
			if got[0] != wantFPs[0] || got[1] != wantFPs[1] {
				return false, fmt.Sprintf("Y lists %v under hostA.peer, want %v", got, wantFPs)
			}
			return true, ""
		})

		want := "peers address: \"hostA.peer\" names several paired Brokers: hostA.peer (" +
			wantFPs[0] + "), hostA.peer (" + wantFPs[1] +
			")\nRun 'peers address --help' for usage.\n"
		acAssertRefusal(t, yNode, 2, want, "api-worker", "--broker", "hostA.peer")
	})

	t.Run("no running Broker", func(t *testing.T) {
		if code := bNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping hostB's Broker exited %d, want 0", code)
		}
		want := "peers address: cannot reach the Broker: " +
			"no Broker is available for this account; if a system Broker is installed on this host, ask the administrator to start it. " +
			"Otherwise start a user Broker with `peers-broker install`, or run `peers-broker run` in a terminal outside the Claude Code session (a Broker started inside the session exits with code 6)\n"
		acAssertRefusal(t, bNode, 1, want, "api-worker")
	})
}
