//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// pjcWaitBPeerListed waits until B's operator session lists a non-ephemeral
// peer with fingerprint fp, alias and local role, whatever its status.
func pjcWaitBPeerListed(t *testing.T, bop *harness.Session, fp, alias, role string) mcpserver.BrokerOut {
	t.Helper()
	var found mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "B lists "+alias+" as "+role, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, bop)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if broker.Fingerprint != fp {
				continue
			}
			if broker.Alias != alias {
				return false, "the alias is " + broker.Alias
			}
			if !broker.IsPeer || broker.Ephemeral {
				return false, fmt.Sprintf("is_peer=%v ephemeral=%v", broker.IsPeer, broker.Ephemeral)
			}
			if broker.LocalRole != role {
				return false, "B's role is " + broker.LocalRole
			}
			found = broker
			return true, ""
		}
		return false, "the peer is not listed"
	})
	return found
}

// pjcWaitBPeer waits until B's operator session lists a connected,
// non-ephemeral peer with fingerprint fp and alias, with local role role.
func pjcWaitBPeer(t *testing.T, bop *harness.Session, fp, alias, role string) mcpserver.BrokerOut {
	t.Helper()
	var found mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "B lists "+alias+" connected as "+role, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, bop)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if broker.Fingerprint != fp {
				continue
			}
			if broker.Alias != alias {
				return false, "the alias is " + broker.Alias
			}
			if !broker.IsPeer || broker.Ephemeral {
				return false, fmt.Sprintf("is_peer=%v ephemeral=%v", broker.IsPeer, broker.Ephemeral)
			}
			if broker.LocalRole != role {
				return false, "B's role is " + broker.LocalRole
			}
			if broker.Status != "connected" {
				return false, "status is " + broker.Status
			}
			found = broker
			return true, ""
		}
		return false, "the peer is not listed"
	})
	return found
}

// pjcWaitPairingOutcome waits until the session's run log carries
// embedded_broker_pairing with outcome.
func pjcWaitPairingOutcome(t *testing.T, host *harness.Node, s *harness.Session, outcome string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the run log reports embedded_broker_pairing "+outcome, func() (bool, string) {
		for _, line := range strings.Split(ebMCPLog(t, host, s), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				continue
			}
			if record["event"] == "embedded_broker_pairing" && record["outcome"] == outcome {
				return true, ""
			}
		}
		return false, "no event with outcome " + outcome + " yet"
	})
}

// pjcWaitFirstToolNotice retries a tool call only while it errors, then fails
// unless the first result that succeeds carries each wanted phrase once.
func pjcWaitFirstToolNotice(t *testing.T, s *harness.Session, wants ...string) harness.Result {
	t.Helper()
	args := map[string]any{"key": "broker.alias"}
	var got harness.Result
	harness.EventuallyPoll(t, harness.EventTimeout, "a tool call succeeds", func(deadline time.Time) (bool, string) {
		r, err := s.PollCall(t, deadline, "get_config", args)
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		got = r
		return true, ""
	})
	for _, want := range wants {
		if n := strings.Count(got.Text, want); n != 1 {
			t.Fatalf("the first successful tool result carries %q %d times, want once:\n%s", want, n, got.Text)
		}
	}
	return got
}

// pjcExists reports whether path exists on node.
func pjcExists(t *testing.T, node *harness.Node, path string) bool {
	t.Helper()
	res := node.Exec(t, []string{"test", "-e", path}, nil)
	if res.ExitCode == 0 {
		return true
	}
	if res.ExitCode == 1 {
		return false
	}
	t.Fatalf("test -e %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	return false
}

// pjcGrepNoKey fails unless no file under dir contains key.
func pjcGrepNoKey(t *testing.T, node *harness.Node, dir, key string) {
	t.Helper()
	res := node.Exec(t, []string{"grep", "-r", "-F", "--", key, dir}, nil)
	if res.ExitCode == 0 {
		t.Fatalf("a file under %s contains the relay API key:\n%s", dir, res.Stdout)
	}
	if res.ExitCode != 1 {
		t.Fatalf("grepping %s for the key exited %d: %s", dir, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
}

// pjcAuditEvents returns the event names of the running Broker's audit log.
func pjcAuditEvents(t *testing.T, node *harness.Node) []string {
	t.Helper()
	res := pdCommand(t, node, progname.Broker, nil, "audit", "--json")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker audit --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	var doc struct {
		Format int `json:"format"`
		Events []struct {
			Event string `json:"event"`
		} `json:"events"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &doc); err != nil {
		t.Fatalf("decoding peers-broker audit --json: %v\n%s", err, res.Stdout)
	}
	names := make([]string, 0, len(doc.Events))
	for _, ev := range doc.Events {
		names = append(names, ev.Event)
	}
	return names
}

// pjcNewPairingEvents returns the pairing event names appended to before.
func pjcNewPairingEvents(before, after []string) []string {
	if len(after) <= len(before) {
		return nil
	}
	var out []string
	for _, event := range after[len(before):] {
		if strings.HasPrefix(event, "pairing_") {
			out = append(out, event)
		}
	}
	return out
}

// TestJourneyCISessionWithPairedDirectory covers journey-ci-session-with-paired-directory.
func TestJourneyCISessionWithPairedDirectory(t *testing.T) {
	t.Parallel()

	t.Run("steps and outcome", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		relay.AddUser(t, "ci")
		keyCi, _ := relay.IssueKey(t, "ci")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		P := filepath.Join(hostA.AccountHome(), "ci-runner-repo")
		fp := pdInit(t, hostA, P, "ci-runner")

		res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		relays := string(hostA.ReadFile(t, filepath.Join(P, "relays.yaml")))
		if !strings.Contains(relays, "PEERS_RELAY_API_KEY_R") {
			t.Fatalf("P/relays.yaml does not name PEERS_RELAY_API_KEY_R:\n%s", relays)
		}
		if strings.Contains(relays, "api_key:") || strings.Contains(relays, keyCi) {
			t.Fatalf("P/relays.yaml stores a relay API key:\n%s", relays)
		}

		res = pdCommand(t, hostB, progname.Client, nil, "broker", "card")
		if res.ExitCode != 0 {
			t.Fatalf("peers broker card on B exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		cardB := strings.TrimSpace(res.Stdout)
		if cardB == "" || strings.Contains(cardB, "\n") {
			t.Fatalf("peers broker card on B printed %q, want one line", res.Stdout)
		}
		res = pdCommand(t, hostA, progname.Client, nil, "broker", "add", cardB, "--role", "dialer", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("broker add B's card --role dialer --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if !strings.Contains(res.Stdout, "--role acceptor") {
			t.Fatalf("the add output does not state B adds this side's card with --role acceptor:\n%s", res.Stdout)
		}

		res = pdCommand(t, hostA, progname.Client, nil, "broker", "card", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker card --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		cardP := strings.TrimSpace(res.Stdout)
		if cardP == "" || strings.Contains(cardP, "\n") {
			t.Fatalf("peers broker card --dir P printed %q, want one line", res.Stdout)
		}
		res = pdCommand(t, hostB, progname.Client, nil, "broker", "add", cardP, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("broker add P's card --role acceptor on B exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		pjcWaitBPeerListed(t, bop, fp, "ci-runner", "acceptor")

		pdGitRepo(t, hostA, P)
		res = hostA.Exec(t, []string{"git", "-C", P, "ls-files"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("git ls-files in P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		for _, line := range strings.Split(strings.TrimSpace(res.Stdout), "\n") {
			if line == "state" || strings.HasPrefix(line, "state/") {
				t.Fatalf("the committed repository tracks %s from state/", line)
			}
		}

		clone1 := filepath.Join(hostA.AccountHome(), "ci-runner-clone1")
		pdGitClone(t, hostA, P, clone1)
		if pjcExists(t, hostA, filepath.Join(clone1, "state")) {
			t.Fatalf("the fresh clone holds a state directory")
		}
		s1 := ebStartReady(t, hostA, ebSpec{
			Name: "ci-run-1",
			Args: []string{"--persist-dir", clone1},
			Env:  map[string]string{"PEERS_RELAY_API_KEY_R": keyCi},
		})
		rsWaitRegistered(t, relay, 2)
		pjcWaitBPeer(t, bop, fp, "ci-runner", "acceptor")
		if got := ebSelfFingerprint(t, s1); !strings.HasPrefix(fp, got) {
			t.Fatalf("run 1 reports fingerprint prefix %s, want a prefix of %s", got, fp)
		}
		if got := ebConfigValue(t, s1, "broker.alias"); got != "ci-runner" {
			t.Fatalf("run 1 broker.alias = %q, want ci-runner", got)
		}
		addr1 := rstRelayAddress(t, pairCreateKey(t, s1))
		const topic1 = "ci-journey-1"
		ebJoin(t, s1, topic1)
		ebJoin(t, bagent, topic1)
		ebExchange(t, s1, bagent, ebAgentAddress(t, s1, "bagent"), "from the CI session")
		ebExchange(t, bagent, s1, ebAgentAddress(t, bagent, "ci-run-1"), "from B")
		s1.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)
		pdGitClean(t, hostA, clone1)
		pjcGrepNoKey(t, hostA, P, keyCi)
		pjcGrepNoKey(t, hostA, clone1, keyCi)

		clone2 := filepath.Join(hostA.AccountHome(), "ci-runner-clone2")
		pdGitClone(t, hostA, P, clone2)
		if pjcExists(t, hostA, filepath.Join(clone2, "state")) {
			t.Fatalf("the fresh clone holds a state directory")
		}
		s2 := ebStartReady(t, hostA, ebSpec{
			Name: "ci-run-2",
			Args: []string{"--persist-dir", clone2},
			Env:  map[string]string{"PEERS_RELAY_API_KEY_R": keyCi},
		})
		rsWaitRegistered(t, relay, 2)
		pjcWaitBPeer(t, bop, fp, "ci-runner", "acceptor")
		if got := ebSelfFingerprint(t, s2); !strings.HasPrefix(fp, got) {
			t.Fatalf("run 2 reports fingerprint prefix %s, want a prefix of %s", got, fp)
		}
		if got := rstRelayAddress(t, pairCreateKey(t, s2)); got != addr1 {
			t.Fatalf("run 2 relay address %s differs from run 1's %s", got, addr1)
		}
		const topic2 = "ci-journey-2"
		ebJoin(t, s2, topic2)
		ebJoin(t, bagent, topic2)
		ebExchange(t, s2, bagent, ebAgentAddress(t, s2, "bagent"), "second CI run")
		ebExchange(t, bagent, s2, ebAgentAddress(t, bagent, "ci-run-2"), "from B again")
		s2.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)
		pdGitClean(t, hostA, clone2)
		pdGitClean(t, hostA, P)
		pjcGrepNoKey(t, hostA, P, keyCi)
		pjcGrepNoKey(t, hostA, clone2, keyCi)
	})

	t.Run("not pre-paired", func(t *testing.T) {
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
		fpB := rsIdentityFingerprint(t, hostB)
		aliasB := ebConfigValue(t, bop, "broker.alias")

		P := filepath.Join(hostA.AccountHome(), "ci-alt-dir")
		fpP := pdInit(t, hostA, P, "ci-alt")
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}

		key1 := pairCreateKey(t, bop)
		addr1 := rstRelayAddress(t, key1)
		s1 := ebStart(t, hostA, ebSpec{
			Name: "ci-alt-1",
			Args: []string{"--persist-dir", P},
			Env: map[string]string{
				"PEERS_RELAY_API_KEY_R": keyEmb,
				"PEERS_PAIR_ADDRESS":    addr1,
				"PEERS_PAIR_KEY":        key1.Key,
			},
		})
		pjcWaitBPeer(t, bop, fpP, "ci-alt", "acceptor")
		pjcWaitPairingOutcome(t, hostA, s1, "paired")
		r := pjcWaitFirstToolNotice(t, s1, "peers: paired with", aliasB, fpB, "Link established")
		if r.IsError {
			t.Fatalf("the first tool call after pairing reported an error: %s", r.Text)
		}
		s1.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)
		baseline := pjcAuditEvents(t, hostB)

		s2 := ebStart(t, hostA, ebSpec{
			Name: "ci-alt-2",
			Args: []string{"--persist-dir", P},
			Env: map[string]string{
				"PEERS_RELAY_API_KEY_R": keyEmb,
				"PEERS_PAIR_ADDRESS":    addr1,
				"PEERS_PAIR_KEY":        key1.Key,
			},
		})
		pjcWaitBPeer(t, bop, fpP, "ci-alt", "acceptor")
		pjcWaitPairingOutcome(t, hostA, s2, "skipped")
		r = pjcWaitFirstToolNotice(t, s2, "already paired", aliasB, fpB, "not used")
		if r.IsError {
			t.Fatalf("the later run's first tool call reported an error: %s", r.Text)
		}
		after := pjcAuditEvents(t, hostB)
		if fresh := pjcNewPairingEvents(baseline, after); len(fresh) != 0 {
			t.Fatalf("the later run made B write pairing events: %v", fresh)
		}
		s2.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)
	})
}
