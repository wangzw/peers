//go:build e2e

package e2e

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// journeyEmbeddedAlias is the default alias of an embedded Broker: the user
// form cut to 17 characters, then "-" and 6 hexadecimal digits of the
// fingerprint.
var journeyEmbeddedAlias = regexp.MustCompile(`-[0-9a-f]{6}$`)

// TestJourneyPairEmbeddedBrokerThroughRelay covers
// journey-pair-embedded-broker-through-relay: a session whose MCP server runs an
// embedded Broker pairs with a long-running Broker through a relay, marked
// ephemeral, exchanges messages, and is removed after it ends; then the
// journey's alternate paths.
func TestJourneyPairEmbeddedBrokerThroughRelay(t *testing.T) {
	t.Parallel()

	t.Run("steps and outcome", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		// B is the long-running Broker that registers at R and issues the key.
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")
		ebSetConfig(t, bop, "link.reconnect_grace", epGrace.String()).MustOK(t)

		// E's embedded Broker holds R with its key but registers nowhere: it
		// dials B through R.
		emb := ebStartReady(t, hostA, ebSpec{
			Name: "emb",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})

		// Steps 1 and 2: B's user generates a one-time key and sees its expiry
		// and B's relay address at R.
		key := pairCreateKey(t, bop)
		relayAddress := rstRelayAddress(t, key)
		if key.ExpiresAt == "" {
			t.Fatal("the pairing key states no expiry")
		}
		if !strings.Contains(key.ConnectPrompt, relayAddress) {
			t.Fatalf("the connect prompt %q does not carry the relay address %s", key.ConnectPrompt, relayAddress)
		}

		// Step 4: E's agent initiates pairing with the relay address and key.
		// Step 5: E sees B's alias and fingerprint in the result.
		connected := pairConnect(t, emb, relayAddress, key.Key)
		if connected.Alias != "hostB.peer" {
			t.Fatalf("connect_broker alias = %q, want hostB.peer", connected.Alias)
		}
		if connected.Fingerprint != rsIdentityFingerprint(t, hostB) {
			t.Fatalf("connect_broker fingerprint = %q, want B's identity", connected.Fingerprint)
		}
		if connected.LinkOutcome != "established" || connected.LinkPath != "relayed" || connected.RelayAddress != relay.Address() {
			t.Fatalf("connect_broker reported outcome %q, path %q, relay %q, want established, relayed, %s",
				connected.LinkOutcome, connected.LinkPath, connected.RelayAddress, relay.Address())
		}

		// Step 6: B lists E as an ephemeral peer whose alias ends in "-" and 6
		// hexadecimal digits, connected through R.
		embAlias := ebSinglePeerAlias(t, bop)
		if !journeyEmbeddedAlias.MatchString(embAlias) {
			t.Fatalf("the embedded peer alias %q does not end in - and 6 hexadecimal digits", embAlias)
		}
		ebWaitPeerEphemeral(t, bop, embAlias, true)
		ebWaitRelayed(t, bop, embAlias, relay.Address())
		ebWaitPeerStatus(t, bop, embAlias, "connected")

		// Step 7: each side sends a message to the other's agent.
		const topic = "journey-embedded"
		ebJoin(t, emb, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, emb, bagent, ebAgentAddress(t, emb, "bagent"), "from the embedded session")
		ebExchange(t, bagent, emb, ebAgentAddress(t, bagent, "emb"), "from the long-running Broker")

		// Steps 8 and 9: E ends; once the grace has passed B no longer lists it.
		emb.StopMCP(t, syscall.SIGTERM)
		epWaitPeerAbsent(t, bop, embAlias)
		if fps := ebWaitPeers(t, bop, 0); len(fps) != 0 {
			t.Fatalf("B still lists %d peers after removing E", len(fps))
		}
	})

	t.Run("the embedded side holds the key", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		ebSetConfig(t, bop, "link.reconnect_grace", epGrace.String()).MustOK(t)
		ebSetConfig(t, bop, "link.reconnect_min", epReconnectMin.String()).MustOK(t)

		// E holds a relay registration at R, its --relay entry leaving register
		// at its default, so B can dial it.
		emb := ebStartReady(t, hostA, ebSpec{
			Name: "emb",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 2)

		// E's agent generates the key and sees E's relay address at R.
		key := pairCreateKey(t, emb)
		address := rstRelayAddress(t, key)
		if !strings.Contains(address, relay.Address()) {
			t.Fatalf("the pairing key shows %q, want E's relay address at %s", address, relay.Address())
		}

		// B's agent initiates pairing with that address and key.
		pairConnect(t, bop, address, key.Key)

		// B lists E as ephemeral with B as the dialer, relayed through R.
		embAlias := ebSinglePeerAlias(t, bop)
		ebWaitPeerEphemeral(t, bop, embAlias, true)
		ebCheckDialer(t, bop, embAlias)
		ebWaitRelayed(t, bop, embAlias, relay.Address())

		// @step 9: E ends; B removes it after the grace and no longer dials it.
		dialsBefore := epDialCount(t, relay)
		emb.StopMCP(t, syscall.SIGTERM)
		epWaitPeerAbsent(t, bop, embAlias)

		dialsAfter := epWaitDialCountStable(t, relay)
		if dialsAfter <= dialsBefore {
			t.Fatalf("B sent no dial to E between its stop and its removal, want it to keep dialing during the grace")
		}
		harness.Consistently(t, epQuiet, "B sends no further dials to E after removing it", func() (bool, string) {
			if n := epDialCount(t, relay); n != dialsAfter {
				return false, fmt.Sprintf("B sent %d further dials", n-dialsAfter)
			}
			return true, ""
		})
	})

	t.Run("a persistence directory keeps the peer", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		ebSetConfig(t, bop, "link.reconnect_grace", epGrace.String()).MustOK(t)

		persistDir := ebPersistDir(t, hostA, "journey-persist")
		first := ebStartReady(t, hostA, ebSpec{
			Name: "persist",
			Args: []string{"--persist-dir", persistDir, "--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, first, rstRelayAddress(t, key), key.Key)
		ebWaitRelayed(t, first, connected.Alias, relay.Address())

		// Step 6: B lists E as a peer that is not ephemeral.
		embAlias := ebSinglePeerAlias(t, bop)
		ebWaitPeerEphemeral(t, bop, embAlias, false)
		ebWaitRelayed(t, bop, embAlias, relay.Address())
		fingerprint := ebWaitPeers(t, bop, 1)[0]

		// Step 9: E ends, but B keeps it past the grace because it is not
		// ephemeral.
		first.StopMCP(t, syscall.SIGTERM)
		harness.ConsistentlyPoll(t, epGrace+time.Second, harness.HandlerRPCPollBound, "B keeps the peer that is not ephemeral past the grace", nil, func(deadline time.Time) harness.Observation {
			out, state := ebListBrokersPoll(t, deadline, bop)
			if state != "" {
				return harness.Unobservable(state)
			}
			peer, ok := ebPeer(out, embAlias)
			if !ok {
				return harness.Observed(false, "B removed a peer that is not ephemeral")
			}
			if peer.Ephemeral {
				return harness.Observed(false, "B marks the peer ephemeral")
			}
			return harness.Observed(true, "")
		})

		// A new session with P has the same identity, and its link to B is
		// established without a pairing key.
		second := ebStartReady(t, hostA, ebSpec{
			Name: "persist-again",
			Args: []string{"--persist-dir", persistDir},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		ebWaitPeerStatus(t, bop, embAlias, "connected")
		out, state := ebListBrokers(t, bop)
		if state != "" {
			t.Fatalf("list_brokers: %s", state)
		}
		if peer, ok := ebPeer(out, embAlias); !ok {
			t.Fatal("B does not list the restarted peer")
		} else if peer.Fingerprint != fingerprint {
			t.Fatalf("the restarted session's fingerprint is %s, want %s", ebShort(peer.Fingerprint), ebShort(fingerprint))
		}

		// A second session started with P while the first runs reports P and the
		// first session's MCP server process on every tool call.
		pid := ebEmbeddedPID(t, c, "hostA", persistDir)
		lock := ebStart(t, hostA, ebSpec{
			Name: "persist-lock",
			Args: []string{"--persist-dir", persistDir},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		want := []string{persistDir, strconv.Itoa(pid)}
		harness.EventuallyPoll(t, harness.EventTimeout, "the second session reports the directory in use", func(deadline time.Time) (bool, string) {
			r, err := lock.PollCall(t, deadline, "list_brokers", nil)
			if err != nil {
				return false, err.Error()
			}
			if !r.IsError {
				return false, "list_brokers succeeded"
			}
			for _, part := range want {
				if !strings.Contains(r.Text, part) {
					return false, r.Text
				}
			}
			return true, ""
		})
		for _, tool := range []string{"get_config", "list_agents", "create_pairing_key"} {
			r := lock.Call(t, tool, nil)
			if !r.IsError {
				t.Fatalf("%s succeeded on the second session: %s", tool, r.Text)
			}
			for _, part := range want {
				if !strings.Contains(r.Text, part) {
					t.Fatalf("%s error %q does not name %q", tool, r.Text, part)
				}
			}
		}

		ebWaitPeerStatus(t, second, connected.Alias, "connected")
	})
}
