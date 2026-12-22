//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// pdcMode returns the numeric permission bits of path as stat reports them.
func pdcMode(t *testing.T, node *harness.Node, path string) string {
	t.Helper()
	res := node.Exec(t, []string{"stat", "-c", "%a", "--", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("stat %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return strings.TrimSpace(res.Stdout)
}

// pdcExists reports whether path exists on node.
func pdcExists(t *testing.T, node *harness.Node, path string) bool {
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

// pdcIsHex64 reports whether s is 64 lowercase hexadecimal digits.
func pdcIsHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// pdcWaitPeer waits until list_brokers on s shows a peer with fingerprint and
// alias, connected and not ephemeral, and returns it.
func pdcWaitPeer(t *testing.T, s *harness.Session, fingerprint, alias string) mcpserver.BrokerOut {
	t.Helper()
	var found mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "the Broker lists the peer "+alias, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if broker.Fingerprint != fingerprint {
				continue
			}
			if broker.Alias != alias {
				return false, "the alias is " + broker.Alias
			}
			if !broker.IsPeer || broker.Ephemeral {
				return false, fmt.Sprintf("is_peer=%v ephemeral=%v", broker.IsPeer, broker.Ephemeral)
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

// TestPersistDirCommands covers the --dir commands on a directory no Broker
// holds.
func TestPersistDirCommands(t *testing.T) {
	t.Parallel()

	t.Run("REQ-embedded-broker-026 init gives an identity without a Broker", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		P := filepath.Join(hostA.AccountHome(), "pd-026")

		res := pdCommand(t, hostA, progname.Broker, nil, "init", "--dir", P)
		if res.ExitCode != 2 {
			t.Fatalf("peers-broker init without --alias exited %d, want 2: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if pdcExists(t, hostA, P) {
			t.Fatalf("peers-broker init without --alias created %s", P)
		}

		fp := pdInit(t, hostA, P, "ci-runner")
		if !pdcIsHex64(fp) {
			t.Fatalf("peers-broker init printed fingerprint %q, want 64 lowercase hex digits", fp)
		}
		if mode := pdcMode(t, hostA, P); mode != "700" {
			t.Fatalf("%s has mode %s after init, want 700", P, mode)
		}
		pdNoBrokerLeft(t, hostA)
		if pdcExists(t, hostA, filepath.Join(P, ".gitignore")) {
			t.Fatalf("init wrote %s/.gitignore", P)
		}
		tree := pdSnapshot(t, hostA, P)
		if _, ok := tree.Entries[".gitignore"]; ok {
			t.Fatalf("init wrote .gitignore in %s", P)
		}

		card := pdCard(t, hostA, P)
		if card.Fingerprint != fp || card.Alias != "ci-runner" {
			t.Fatalf("peers broker card --dir P = fingerprint %s alias %q, want %s and ci-runner", card.Fingerprint, card.Alias, fp)
		}

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)

		session := ebStartReady(t, hostA, ebSpec{Name: "pd-026-session", Args: []string{"--persist-dir", P}})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, session, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, session, connected.Alias, "connected")
		pdcWaitPeer(t, bop, fp, "ci-runner")
	})

	t.Run("REQ-embedded-broker-027 init refuses an initialised directory", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		P := filepath.Join(host.AccountHome(), "pd-027")

		fp := pdInit(t, host, P, "first")
		before := pdSnapshot(t, host, P)
		res := pdCommand(t, host, progname.Broker, nil, "init", "--dir", P, "--alias", "other")
		if res.ExitCode != 1 {
			t.Fatalf("peers-broker init on an initialised directory exited %d, want 1: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if combined := res.Stdout + res.Stderr; !strings.Contains(combined, fp) {
			t.Fatalf("the refused init does not name the fingerprint %s:\n%s", fp, combined)
		}
		after := pdSnapshot(t, host, P)
		pdSameTree(t, before, after)

		card := pdCard(t, host, P)
		if card.Alias != "first" || card.Fingerprint != fp {
			t.Fatalf("peers broker card --dir P = alias %q fingerprint %s, want first and %s", card.Alias, card.Fingerprint, fp)
		}
	})

	t.Run("REQ-embedded-broker-028 commands act on the directory", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "ci")
		keyR, _ := relay.IssueKey(t, "ci")
		rsWaitKeys(t, relay, 1)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		P := filepath.Join(hostA.AccountHome(), "pd-028")
		pdInit(t, hostA, P, "ci")
		cardB := pdCard(t, hostB, "")

		beforeConns := pdRelayConns(t, relay)

		// config set and get.
		res := pdCommand(t, hostA, progname.Broker, nil, "config", "set", "broker.alias", "ci-2", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("config set --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if !strings.Contains(res.Stdout, "Broker of persistence directory "+P) {
			t.Fatalf("config set output does not name the persistence directory Broker:\n%s", res.Stdout)
		}
		res = pdCommand(t, hostA, progname.Broker, nil, "config", "get", "broker.alias", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("config get --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if !strings.Contains(res.Stdout, "broker.alias = ci-2") {
			t.Fatalf("config get broker.alias = %q, want broker.alias = ci-2", strings.TrimSpace(res.Stdout))
		}
		pdNoBrokerLeft(t, hostA)

		// relay add, list, change and remove.
		res = pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if !strings.Contains(res.Stdout, "No Broker runs on this directory; the change applies when an embedded Broker next starts with it.") {
			t.Fatalf("relay add --dir P output lacks the no-Broker line:\n%s", res.Stdout)
		}
		pdNoBrokerLeft(t, hostA)

		res = pdCommand(t, hostA, progname.Client, nil, "relay", "list", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay list --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		foundRow := false
		for _, line := range strings.Split(res.Stdout, "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "r ") && strings.Contains(line, relay.Address()) {
				foundRow = true
			}
		}
		if !foundRow {
			t.Fatalf("relay list --dir P does not list r at %s:\n%s", relay.Address(), res.Stdout)
		}

		res = pdCommand(t, hostA, progname.Client, nil, "relay", "list", "--json", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay list --json --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		var relayDoc struct {
			Format  int    `json:"format"`
			Level   string `json:"level"`
			File    string `json:"file"`
			Entries []struct {
				Name     string `json:"name"`
				Address  string `json:"address"`
				Register *bool  `json:"register"`
			} `json:"entries"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &relayDoc); err != nil {
			t.Fatalf("decoding relay list --json: %v\n%s", err, res.Stdout)
		}
		if relayDoc.Format != 1 || relayDoc.Level != "embedded" || relayDoc.File != filepath.Join(P, "relays.yaml") {
			t.Fatalf("relay list --json document = format %d level %q file %q", relayDoc.Format, relayDoc.Level, relayDoc.File)
		}
		if len(relayDoc.Entries) != 1 || relayDoc.Entries[0].Name != "r" || relayDoc.Entries[0].Address != relay.Address() {
			t.Fatalf("relay list --json entries = %+v, want r at %s", relayDoc.Entries, relay.Address())
		}
		if relayDoc.Entries[0].Register == nil || !*relayDoc.Entries[0].Register {
			t.Fatalf("relay r register = %v, want true", relayDoc.Entries[0].Register)
		}

		res = pdCommand(t, hostA, progname.Client, nil, "relay", "change", "r", "--register=false", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay change --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		res = pdCommand(t, hostA, progname.Client, nil, "relay", "list", "--json", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay list --json after change exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		relayDoc.Entries = nil
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &relayDoc); err != nil {
			t.Fatalf("decoding relay list --json after change: %v", err)
		}
		if len(relayDoc.Entries) != 1 || relayDoc.Entries[0].Register == nil || *relayDoc.Entries[0].Register {
			t.Fatalf("relay r after change --register=false = %+v", relayDoc.Entries)
		}

		res = pdCommand(t, hostA, progname.Client, nil, "relay", "remove", "r", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay remove --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		res = pdCommand(t, hostA, progname.Client, nil, "relay", "list", "--json", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay list --json after remove exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		relayDoc.Entries = nil
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &relayDoc); err != nil {
			t.Fatalf("decoding relay list --json after remove: %v", err)
		}
		if len(relayDoc.Entries) != 0 {
			t.Fatalf("relay list --json after remove still lists %+v", relayDoc.Entries)
		}
		pdNoBrokerLeft(t, hostA)

		// Leave one relay entry and add B's card.
		res = pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("relay add --dir P again exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		out, addRes := pdAdd(t, hostA, P, cardB.Card, "dialer")
		if addRes.ExitCode != 0 {
			t.Fatalf("broker add --dir P exited %d: %s", addRes.ExitCode, strings.TrimSpace(addRes.Stderr))
		}
		if out.Fingerprint != cardB.Fingerprint || out.Alias != cardB.Alias || out.Role != "dialer" || out.OtherRole != "acceptor" || out.Replaced {
			t.Fatalf("broker add --json = %+v, want B as dialer without replacement", out)
		}
		pdNoBrokerLeft(t, hostA)

		res = pdCommand(t, hostA, progname.Client, nil, "broker", "list", "--json", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("broker list --json --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		var listDoc struct {
			Format  int                   `json:"format"`
			Brokers []mcpserver.BrokerOut `json:"brokers"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &listDoc); err != nil {
			t.Fatalf("decoding broker list --json: %v\n%s", err, res.Stdout)
		}
		if listDoc.Format != 1 || len(listDoc.Brokers) != 1 {
			t.Fatalf("broker list --json --dir P = %+v, want one Broker", listDoc)
		}
		listed := listDoc.Brokers[0]
		if listed.Alias != cardB.Alias || listed.Fingerprint != cardB.Fingerprint || !listed.IsPeer || listed.LocalRole != "dialer" {
			t.Fatalf("broker list --json --dir P entry = %+v, want B peer as dialer", listed)
		}
		if len(listed.Addresses) != len(cardB.Addresses) {
			t.Fatalf("broker list --json --dir P addresses = %+v, want card addresses %+v", listed.Addresses, cardB.Addresses)
		}
		for i, addr := range cardB.Addresses {
			if listed.Addresses[i].Kind != addr.Kind || listed.Addresses[i].Addr != addr.Addr {
				t.Fatalf("address %d = %+v, want %+v", i, listed.Addresses[i], addr)
			}
		}
		if listed.LinkState != "" || listed.Reachability != "" {
			t.Fatalf("directory list entry carries link_state %q reachability %q, want both empty", listed.LinkState, listed.Reachability)
		}

		res = pdCommand(t, hostA, progname.Client, nil, "broker", "list", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("broker list --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		row := ""
		for _, line := range strings.Split(res.Stdout, "\n") {
			if strings.Contains(line, cardB.Fingerprint) {
				row = line
			}
		}
		if row == "" {
			t.Fatalf("broker list --dir P has no row for B:\n%s", res.Stdout)
		}
		fields := strings.Fields(row)
		if len(fields) < 10 {
			t.Fatalf("broker list --dir P row for B has %d fields: %q", len(fields), row)
		}
		if fields[5] != "-" || fields[8] != "-" {
			t.Fatalf("broker list --dir P row for B has REACHABILITY %q and LINK %q, want - and -", fields[5], fields[8])
		}
		if fields[7] != "dialer" {
			t.Fatalf("broker list --dir P row for B has DIRECTION %q, want dialer", fields[7])
		}

		res = pdCommand(t, hostA, progname.Client, nil, "broker", "disconnect", cardB.Alias, "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("broker disconnect --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		res = pdCommand(t, hostA, progname.Client, nil, "broker", "list", "--json", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("broker list --json after disconnect exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		listDoc.Brokers = nil
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &listDoc); err != nil {
			t.Fatalf("decoding broker list --json after disconnect: %v", err)
		}
		if len(listDoc.Brokers) != 0 {
			t.Fatalf("broker list --json --dir P after disconnect still lists %+v", listDoc.Brokers)
		}
		pdNoBrokerLeft(t, hostA)

		if after := pdRelayConns(t, relay); after != beforeConns {
			t.Fatalf("relay R received %d connection log records during the --dir commands, want unchanged %d", after-beforeConns, beforeConns)
		}

		session := ebStartReady(t, hostA, ebSpec{
			Name: "pd-028-session",
			Args: []string{"--persist-dir", P},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyR},
		})
		if got := ebConfigValue(t, session, "broker.alias"); got != "ci-2" {
			t.Fatalf("the session's broker.alias = %q, want ci-2", got)
		}
		outBrokers, state := ebListBrokers(t, session)
		if state != "" {
			t.Fatalf("list_brokers: %s", state)
		}
		foundRelay := false
		for _, r := range outBrokers.Relays {
			if r.Name == "r" && r.Address == relay.Address() {
				foundRelay = true
			}
		}
		if !foundRelay {
			t.Fatalf("the session does not list relay r at %s: %+v", relay.Address(), outBrokers.Relays)
		}
		for _, broker := range outBrokers.Brokers {
			if broker.IsPeer || broker.Fingerprint == cardB.Fingerprint {
				t.Fatalf("the session lists B %+v after disconnect --dir P", broker)
			}
		}
	})

	t.Run("REQ-embedded-broker-030 uninitialised directory refused", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")

		E := filepath.Join(host.AccountHome(), "pd-030-empty")
		res := host.Exec(t, []string{"mkdir", "-m", "0755", "--", E}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("creating %s: exit %d: %s", E, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		beforeE := pdSnapshot(t, host, E)
		for _, command := range []struct {
			program string
			args    []string
		}{
			{progname.Broker, []string{"config", "get", "broker.alias", "--dir", E}},
			{progname.Client, []string{"broker", "card", "--dir", E}},
		} {
			res := pdCommand(t, host, command.program, nil, command.args...)
			if res.ExitCode != 1 {
				t.Fatalf("%v on an uninitialised directory exited %d, want 1: %s", command.args, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			want := "peers-broker init --dir " + E
			if combined := res.Stdout + res.Stderr; !strings.Contains(combined, want) {
				t.Fatalf("%v does not name %q:\n%s", command.args, want, combined)
			}
		}
		afterE := pdSnapshot(t, host, E)
		pdSameTree(t, beforeE, afterE)
		if mode := pdcMode(t, host, E); mode != "755" {
			t.Fatalf("%s has mode %s, want 755", E, mode)
		}
		if len(afterE.Entries) != 0 {
			t.Fatalf("%s is not empty after the refused commands: %+v", E, afterE.Entries)
		}

		F := filepath.Join(host.AccountHome(), "pd-030-config")
		res = host.Exec(t, []string{"mkdir", "-m", "0755", "--", F}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("creating %s: exit %d: %s", F, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		host.WriteFile(t, filepath.Join(F, "config.yaml"), []byte("broker:\n  alias: f\n"), 0o600)
		beforeF := pdSnapshot(t, host, F)
		for _, command := range []struct {
			program string
			args    []string
		}{
			{progname.Broker, []string{"config", "get", "broker.alias", "--dir", F}},
			{progname.Client, []string{"broker", "card", "--dir", F}},
		} {
			res := pdCommand(t, host, command.program, nil, command.args...)
			if res.ExitCode != 1 {
				t.Fatalf("%v on a directory without identity exited %d, want 1: %s", command.args, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			want := "peers-broker init --dir " + F
			if combined := res.Stdout + res.Stderr; !strings.Contains(combined, want) {
				t.Fatalf("%v does not name %q:\n%s", command.args, want, combined)
			}
		}
		afterF := pdSnapshot(t, host, F)
		pdSameTree(t, beforeF, afterF)
		if len(afterF.Entries) != 1 || afterF.Entries["config.yaml"].Type != "f" {
			t.Fatalf("%s holds %+v, want only config.yaml", F, afterF.Entries)
		}
		pdNoBrokerLeft(t, host)
	})

	t.Run("REQ-embedded-broker-040 init JSON output", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		P := filepath.Join(host.AccountHome(), "pd-040")

		res := pdCommand(t, host, progname.Broker, nil, "init", "--dir", P, "--alias", "ci-json", "--json")
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker init --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		var doc struct {
			Format      int    `json:"format"`
			Dir         string `json:"dir"`
			Fingerprint string `json:"fingerprint"`
			Alias       string `json:"alias"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &doc); err != nil {
			t.Fatalf("decoding init --json output %q: %v", res.Stdout, err)
		}
		if doc.Format != 1 {
			t.Fatalf("init --json format = %d, want 1", doc.Format)
		}
		if doc.Dir != P {
			t.Fatalf("init --json dir = %q, want absolute path %s", doc.Dir, P)
		}
		if doc.Alias != "ci-json" || !pdcIsHex64(doc.Fingerprint) {
			t.Fatalf("init --json alias = %q fingerprint = %q", doc.Alias, doc.Fingerprint)
		}
		card := pdCard(t, host, P)
		if card.Fingerprint != doc.Fingerprint || card.Alias != doc.Alias {
			t.Fatalf("peers broker card --dir P = fingerprint %s alias %q, want init's %s and %q", card.Fingerprint, card.Alias, doc.Fingerprint, doc.Alias)
		}

		res = pdCommand(t, host, progname.Broker, nil, "init", "--dir", P, "--alias", "other", "--json")
		if res.ExitCode != 1 {
			t.Fatalf("refused init --json exited %d, want 1", res.ExitCode)
		}
		if res.Stdout != "" {
			t.Fatalf("refused init --json wrote to standard output: %q", res.Stdout)
		}
		if strings.TrimSpace(res.Stderr) == "" {
			t.Fatalf("refused init --json wrote no standard-error line")
		}
		if !strings.Contains(res.Stderr, doc.Fingerprint) {
			t.Fatalf("refused init --json standard error does not name the fingerprint %s: %s", doc.Fingerprint, res.Stderr)
		}
	})
}
