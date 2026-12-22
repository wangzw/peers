//go:build e2e

package e2e

import (
	"fmt"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// pdrGrepNoKey fails unless no file under dir contains key.
func pdrGrepNoKey(t *testing.T, node *harness.Node, dir, key string) {
	t.Helper()
	res := node.Exec(t, []string{"grep", "-r", "-F", "--", key, dir}, nil)
	if res.ExitCode == 0 {
		t.Fatalf("a file under %s contains the relay API key:\n%s", dir, res.Stdout)
	}
	if res.ExitCode != 1 {
		t.Fatalf("grepping %s for the key exited %d: %s", dir, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
}

// pdrRelaysFile returns the content of dir/relays.yaml.
func pdrRelaysFile(t *testing.T, node *harness.Node, dir string) string {
	t.Helper()
	return string(node.ReadFile(t, filepath.Join(dir, "relays.yaml")))
}

func pdrPollTool(t *testing.T, deadline time.Time, s *harness.Session, tool string, args map[string]any) (harness.Result, error) {
	t.Helper()
	switch tool {
	case "list_agents":
		return s.PollCall(t, deadline, "list_agents", args)
	case "list_brokers":
		return s.PollCall(t, deadline, "list_brokers", args)
	case "get_config":
		return s.PollCall(t, deadline, "get_config", args)
	}
	t.Fatalf("unknown polled tool %q", tool)
	return harness.Result{}, nil
}

// pdrStoredKeyRefused fails unless every tool call returns an error naming the
// stored-key entry, the file, the variable requirement and the repair command.
func pdrStoredKeyRefused(t *testing.T, s *harness.Session, dir, key string) {
	t.Helper()
	path := filepath.Join(dir, "relays.yaml")
	for _, call := range []struct {
		tool string
		args map[string]any
	}{
		{"list_agents", nil},
		{"list_brokers", nil},
		{"get_config", nil},
	} {
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, call.tool+" reports the stored relay key", func(deadline time.Time) (bool, string) {
			r, err := pdrPollTool(t, deadline, s, call.tool, call.args)
			if err != nil {
				return false, err.Error()
			}
			if !r.IsError {
				return false, "the call succeeded: " + r.Text
			}
			if strings.Contains(r.Text, key) {
				return false, "the error carries the relay API key: " + r.Text
			}
			for _, want := range []string{"entry r", path, "api_key_env", "peers relay change r", "--key-env", "--dir", "variable"} {
				if !strings.Contains(r.Text, want) {
					return false, fmt.Sprintf("the error does not name %q: %s", want, r.Text)
				}
			}
			return true, ""
		})
	}
}

// pdrExpectRelay refuses unless the text lists an entry named name with addr.
func pdrExpectRelay(t *testing.T, what, out, name, addr string) {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), name+" ") && strings.Contains(line, addr) {
			return
		}
	}
	t.Fatalf("%s does not list %s at %s:\n%s", what, name, addr, out)
}

// TestPersistDirRelayKeys covers relay API keys and a persistence directory.
func TestPersistDirRelayKeys(t *testing.T) {
	t.Parallel()

	t.Run("REQ-embedded-broker-031 no relay API key written", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		host := c.Node("hostA")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 1)

		P := filepath.Join(host.AccountHome(), "pd-031")
		session := ebStartReady(t, host, ebSpec{
			Name: "pd-031-emb",
			Args: []string{"--persist-dir", P, "--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 1)
		if code := session.StopMCP(t, syscall.SIGTERM); code == -1 {
			t.Fatalf("the session ended with a signal")
		}

		pdrGrepNoKey(t, host, P, keyEmb)
		relays := pdrRelaysFile(t, host, P)
		if !strings.Contains(relays, ebRelayKeyEnv(ebRelayName)) {
			t.Fatalf("P/relays.yaml does not name %s:\n%s", ebRelayKeyEnv(ebRelayName), relays)
		}
		if strings.Contains(relays, "api_key:") || strings.Contains(relays, keyEmb) {
			t.Fatalf("P/relays.yaml stores a relay API key:\n%s", relays)
		}

		keyFile := filepath.Join(host.AccountHome(), "pd-031-keyfile")
		host.WriteFile(t, keyFile, []byte(keyEmb+"\n"), 0o600)
		const S = "198.51.100.9:17444"
		before := pdSnapshot(t, host, P)

		res := pdCommand(t, host, progname.Client, nil, "relay", "add", "s", "--address", S, "--key-file", keyFile, "--dir", P)
		if res.ExitCode != 1 {
			t.Fatalf("relay add --key-file --dir P exited %d, want 1: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		text := res.Stdout + res.Stderr
		for _, want := range []string{"persistence directory", "relay API key", "--key-env"} {
			if !strings.Contains(text, want) {
				t.Fatalf("relay add --key-file error does not state %q:\n%s", want, text)
			}
		}
		res = pdCommand(t, host, progname.Client, nil, "relay", "change", "r", "--key-file", keyFile, "--dir", P)
		if res.ExitCode != 1 {
			t.Fatalf("relay change --key-file --dir P exited %d, want 1: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		text = res.Stdout + res.Stderr
		for _, want := range []string{"persistence directory", "relay API key", "--key-env"} {
			if !strings.Contains(text, want) {
				t.Fatalf("relay change --key-file error does not state %q:\n%s", want, text)
			}
		}
		after := pdSnapshot(t, host, P)
		pdSameTree(t, before, after)

		res = pdCommand(t, host, progname.Client, nil, "relay", "add", "s", "--address", S, "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay add s --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		relays = pdrRelaysFile(t, host, P)
		if !strings.Contains(relays, "api_key_env: PEERS_RELAY_API_KEY_S") {
			t.Fatalf("P/relays.yaml after relay add s does not name PEERS_RELAY_API_KEY_S:\n%s", relays)
		}
		pdrGrepNoKey(t, host, P, keyEmb)
	})

	t.Run("REQ-embedded-broker-015 identity, peers and configuration kept in P", func(t *testing.T) {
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

		P := filepath.Join(hostA.AccountHome(), "pd-015")
		fp := pdInit(t, hostA, P, "ci-runner")
		first := ebStartReady(t, hostA, ebSpec{
			Name: "pd-015-first",
			Args: []string{"--persist-dir", P, "--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 2)

		key := pairCreateKey(t, bop)
		connected := pairConnect(t, first, rstRelayAddress(t, key), key.Key)
		ebWaitPeerStatus(t, first, connected.Alias, "connected")
		ebSetConfig(t, first, "broker.alias", "ci-renamed").MustOK(t)
		ebWaitPeerAlias(t, bop, fp, "ci-renamed")
		first.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)

		second := ebStartReady(t, hostA, ebSpec{
			Name: "pd-015-second",
			Args: []string{"--persist-dir", P},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 2)
		if got := ebSelfFingerprint(t, second); !strings.HasPrefix(fp, got) {
			t.Fatalf("the second session reports fingerprint prefix %s, want a prefix of %s", got, fp)
		}
		if got := ebConfigValue(t, second, "broker.alias"); got != "ci-renamed" {
			t.Fatalf("the second session's broker.alias = %q, want ci-renamed", got)
		}
		out, state := ebListBrokers(t, second)
		if state != "" {
			t.Fatalf("list_brokers: %s", state)
		}
		peer, ok := ebPeer(out, connected.Alias)
		if !ok || !peer.IsPeer {
			t.Fatalf("the second session does not list B %q as a peer: %+v", connected.Alias, out.Brokers)
		}
		ebWaitPeerStatus(t, second, connected.Alias, "connected")
		if got := ebWaitPeerEphemeral(t, bop, "ci-renamed", false); got != fp {
			t.Fatalf("B lists the embedded peer under fingerprint %s, want %s", got, fp)
		}

		allowed := map[string]bool{
			"config.yaml":  true,
			"relays.yaml":  true,
			"identity.key": true,
			"identity.crt": true,
			"peers.json":   true,
		}
		tree := pdSnapshot(t, hostA, P, "state")
		for rel := range tree.Entries {
			if !allowed[rel] {
				t.Fatalf("the embedded Broker wrote %s outside P/state", rel)
			}
		}
		if mode := pdcMode(t, hostA, P); mode != "700" {
			t.Fatalf("%s has mode %s, want 700", P, mode)
		}
		ebCheckPrivate(t, hostA, P)
	})

	t.Run("REQ-embedded-broker-032 stored key refused and repaired", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		host := c.Node("hostA")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relay.AddUser(t, "emb")
		keyR, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 1)

		stored := func(dir string) []byte {
			return []byte(fmt.Sprintf("relays:\n  r:\n    address: %s\n    api_key: %s\n    register: true\n", relay.Address(), keyR))
		}

		P := filepath.Join(host.AccountHome(), "pd-032")
		pdInit(t, host, P, "ci-stored")
		ebWriteFile(t, c, "hostA", filepath.Join(P, "relays.yaml"), stored(P))

		emb := ebStart(t, host, ebSpec{Name: "pd-032-stored", Args: []string{"--persist-dir", P}})
		pdrStoredKeyRefused(t, emb, P, keyR)
		if log := ebMCPLog(t, host, emb); strings.Contains(log, keyR) {
			t.Fatalf("the MCP server log contains the stored relay API key:\n%s", log)
		}
		emb.StopMCP(t, syscall.SIGTERM)

		res := pdCommand(t, host, progname.Client, nil, "relay", "list", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay list --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		pdrExpectRelay(t, "relay list --dir P", res.Stdout, "r", relay.Address())

		res = pdCommand(t, host, progname.Client, nil, "relay", "change", "r", "--key-env", "PEERS_RELAY_API_KEY_R", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay change r --key-env --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		relays := pdrRelaysFile(t, host, P)
		if !strings.Contains(relays, "api_key_env: PEERS_RELAY_API_KEY_R") || strings.Contains(relays, "api_key:") || strings.Contains(relays, keyR) {
			t.Fatalf("P/relays.yaml after the repair:\n%s", relays)
		}

		fixed := ebStartReady(t, host, ebSpec{
			Name: "pd-032-fixed",
			Args: []string{"--persist-dir", P},
			Env:  map[string]string{"PEERS_RELAY_API_KEY_R": keyR},
		})
		rsWaitRegistered(t, relay, 1)
		fixed.StopMCP(t, syscall.SIGTERM)

		Q := filepath.Join(host.AccountHome(), "pd-032-q")
		pdInit(t, host, Q, "ci-q")
		ebWriteFile(t, c, "hostA", filepath.Join(Q, "relays.yaml"), stored(Q))
		res = pdCommand(t, host, progname.Client, nil, "relay", "remove", "r", "--dir", Q)
		if res.ExitCode != 0 {
			t.Fatalf("relay remove r --dir Q exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if data := host.ReadFile(t, filepath.Join(Q, "relays.yaml")); strings.Contains(string(data), keyR) {
			t.Fatalf("Q/relays.yaml still contains the key after relay remove:\n%s", data)
		}
		ebStartReady(t, host, ebSpec{Name: "pd-032-q-session", Args: []string{"--persist-dir", Q}})
	})
}
