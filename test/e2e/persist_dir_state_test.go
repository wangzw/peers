//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// pdsAuditValue is the old or new value of an audit record in either form.
type pdsAuditValue struct {
	Kind  string          `json:"kind"`
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value"`
}

// pdsAuditEvent is one audit record.
type pdsAuditEvent struct {
	Time    string `json:"time"`
	Event   string `json:"event"`
	Actor   string `json:"actor"`
	Account string `json:"account"`
	Peer    *struct {
		Alias       string `json:"alias"`
		Fingerprint string `json:"fingerprint"`
	} `json:"peer"`
	Key      string         `json:"key"`
	Old      *pdsAuditValue `json:"old"`
	New      *pdsAuditValue `json:"new"`
	OldValue *pdsAuditValue `json:"old_value"`
	NewValue *pdsAuditValue `json:"new_value"`
	Detail   string         `json:"detail"`
}

// pdsMode returns the numeric permission bits of path.
func pdsMode(t *testing.T, node *harness.Node, path string) string {
	t.Helper()
	res := node.Exec(t, []string{"stat", "-c", "%a", "--", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("stat %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return strings.TrimSpace(res.Stdout)
}

// pdsExists reports whether path exists.
func pdsExists(t *testing.T, node *harness.Node, path string) bool {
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

// pdsFileEvents reads audit records from a JSON lines audit file.
func pdsFileEvents(t *testing.T, node *harness.Node, path string) ([]pdsAuditEvent, string) {
	t.Helper()
	raw := string(node.ReadFile(t, path))
	var events []pdsAuditEvent
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var ev pdsAuditEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("decoding audit line %q of %s: %v", line, path, err)
		}
		events = append(events, ev)
	}
	return events, raw
}

// pdsEventString returns the string value of a decoded audit value.
func pdsEventString(v *pdsAuditValue) (string, bool) {
	if v == nil || len(v.Value) == 0 {
		return "", false
	}
	var s string
	if err := json.Unmarshal(v.Value, &s); err != nil {
		return "", false
	}
	return s, true
}

// pdsHasConfigSet reports whether events hold a config_set record for key with
// the new value equal to value.
func pdsHasConfigSet(events []pdsAuditEvent, key, value string) bool {
	for _, ev := range events {
		if ev.Event != "config_set" || ev.Key != key {
			continue
		}
		newValue := ev.New
		if newValue == nil {
			newValue = ev.NewValue
		}
		if got, ok := pdsEventString(newValue); ok && got == value {
			return true
		}
	}
	return false
}

// pdsLogRecords decodes the JSON run log lines of log.
func pdsLogRecords(log string) []map[string]any {
	var records []map[string]any
	for _, line := range strings.Split(log, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		records = append(records, record)
	}
	return records
}

// pdsRepair is one mode_repaired log line.
type pdsRepair struct {
	Path string
	Old  string
	New  string
}

// pdsModeRepaired returns the mode_repaired records of log.
func pdsModeRepaired(log string) []pdsRepair {
	var out []pdsRepair
	for _, record := range pdsLogRecords(log) {
		if record["event"] != "mode_repaired" {
			continue
		}
		path, _ := record["path"].(string)
		oldMode, _ := record["old_mode"].(string)
		newMode, _ := record["new_mode"].(string)
		out = append(out, pdsRepair{Path: path, Old: oldMode, New: newMode})
	}
	return out
}

// pdsWarning is one state_file_ignored log line.
type pdsWarning struct {
	File     string
	StateDir string
}

// pdsIgnoredWarnings returns the state_file_ignored records of log.
func pdsIgnoredWarnings(log string) []pdsWarning {
	var out []pdsWarning
	for _, record := range pdsLogRecords(log) {
		if record["event"] != "state_file_ignored" {
			continue
		}
		file, _ := record["file"].(string)
		stateDir, _ := record["state_dir"].(string)
		out = append(out, pdsWarning{File: file, StateDir: stateDir})
	}
	return out
}

// pdsWaitPeerConnected waits until s lists a peer with fingerprint fp whose
// status is connected and returns it.
func pdsWaitPeerConnected(t *testing.T, s *harness.Session, fp string) mcpserver.BrokerOut {
	t.Helper()
	var found mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "the Broker lists peer "+ebShort(fp)+" connected", func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if broker.Fingerprint != fp {
				continue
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

// pdsWaitPeerListed waits until s lists a peer with fingerprint fp and returns
// it whatever its link status.
func pdsWaitPeerListed(t *testing.T, s *harness.Session, fp string) mcpserver.BrokerOut {
	t.Helper()
	var found mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "the Broker lists peer "+ebShort(fp), func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if broker.Fingerprint == fp {
				found = broker
				return true, ""
			}
		}
		return false, "the peer is not listed"
	})
	return found
}

// pdsCheckSinglePeer waits until s lists exactly one peer, with fingerprint fp,
// not ephemeral, and returns its entry.
func pdsCheckSinglePeer(t *testing.T, s *harness.Session, fp string) mcpserver.BrokerOut {
	t.Helper()
	var entry mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "the Broker lists one non-ephemeral peer "+ebShort(fp), func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		var peers []mcpserver.BrokerOut
		for _, broker := range out.Brokers {
			if broker.IsPeer {
				peers = append(peers, broker)
			}
		}
		if len(peers) != 1 {
			return false, fmt.Sprintf("%d peers", len(peers))
		}
		if peers[0].Fingerprint != fp {
			return false, "the peer fingerprint is " + peers[0].Fingerprint
		}
		if peers[0].Ephemeral {
			return false, "the peer is ephemeral"
		}
		entry = peers[0]
		return true, ""
	})
	return entry
}

// pdsRoleOf returns the local role s lists for the peer with fingerprint fp.
func pdsRoleOf(t *testing.T, s *harness.Session, fp string) string {
	t.Helper()
	entry := pdsWaitPeerListed(t, s, fp)
	return entry.LocalRole
}

func pdsPollTool(t *testing.T, deadline time.Time, s *harness.Session, tool string, args map[string]any) (harness.Result, error) {
	t.Helper()
	switch tool {
	case "list_agents":
		return s.PollCall(t, deadline, "list_agents", args)
	case "list_brokers":
		return s.PollCall(t, deadline, "list_brokers", args)
	case "get_config":
		return s.PollCall(t, deadline, "get_config", args)
	case "set_config":
		return s.PollCall(t, deadline, "set_config", args)
	}
	t.Fatalf("unknown polled tool %q", tool)
	return harness.Result{}, nil
}

// pdsSessionRefused fails unless every listed tool call returns an error whose
// text carries path and the move-aside sentence.
func pdsSessionRefused(t *testing.T, s *harness.Session, path string) {
	t.Helper()
	calls := []struct {
		tool string
		args map[string]any
	}{
		{"list_agents", nil},
		{"list_brokers", nil},
		{"get_config", nil},
		{"set_config", map[string]any{"key": "broker.alias", "value": "x"}},
	}
	for _, call := range calls {
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, call.tool+" reports the unusable path", func(deadline time.Time) (bool, string) {
			r, err := pdsPollTool(t, deadline, s, call.tool, call.args)
			if err != nil {
				return false, err.Error()
			}
			if !r.IsError {
				return false, "the call succeeded: " + r.Text
			}
			for _, want := range []string{path, "move it aside or remove it"} {
				if !strings.Contains(r.Text, want) {
					return false, fmt.Sprintf("the error does not name %q: %s", want, r.Text)
				}
			}
			return true, ""
		})
	}
}

// pdsObject is the lstat metadata and content of one path.
type pdsObject struct {
	Type    string
	Content string
	Mode    string
	Owner   string
}

// pdsLstat records the type, content digest or link target, mode and owner of
// path without following a symbolic link.
func pdsLstat(t *testing.T, node *harness.Node, path string) pdsObject {
	t.Helper()
	script := `set -eu
p=$1
if [ -L "$p" ]; then
  typ=l
  content=$(readlink -- "$p")
elif [ -d "$p" ]; then
  typ=d
  content=
elif [ -f "$p" ]; then
  typ=f
  content=$(sha256sum -- "$p" | cut -d' ' -f1)
else
  typ=o
  content=
fi
printf '%s\t%s\t%s\t%s\n' "$typ" "$content" "$(stat -c '%a' -- "$p")" "$(stat -c '%U' -- "$p")"`
	res := node.Exec(t, []string{"sh", "-c", script, "sh", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("lstat %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	fields := strings.SplitN(strings.TrimRight(res.Stdout, "\n"), "\t", 4)
	if len(fields) != 4 {
		t.Fatalf("lstat %s printed %q", path, res.Stdout)
	}
	return pdsObject{Type: fields[0], Content: fields[1], Mode: fields[2], Owner: fields[3]}
}

// TestPersistDirStateDirectory covers the state directory and the files of a
// persistence directory.
func TestPersistDirStateDirectory(t *testing.T) {
	t.Parallel()

	t.Run("REQ-broker-config-165 embedded Broker keeps state in P/state", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		P := filepath.Join(hostA.AccountHome(), "pd-165-emb")
		pdInit(t, hostA, P, "ci-165")
		before := pdSnapshot(t, hostA, P, "state")

		session := ebStartReady(t, hostA, ebSpec{Name: "pds165-emb", Args: []string{"--persist-dir", P}})
		pid := ebEmbeddedPID(t, c, "hostA", P)
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, session, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, session, connected.Alias, "connected")
		ebSetConfig(t, session, "broker.alias", "renamed-165").MustOK(t)
		const topic = "pd-165"
		ebJoin(t, session, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, session, bagent, ebAgentAddress(t, session, "bagent"), "from embedded")
		ebExchange(t, bagent, session, ebAgentAddress(t, bagent, "pds165-emb"), "from B")
		session.StopMCP(t, syscall.SIGTERM)

		lock := strings.TrimSpace(string(hostA.ReadFile(t, filepath.Join(P, "state", "lock"))))
		if want := "mcp " + strconv.Itoa(pid); lock != want {
			t.Fatalf("P/state/lock = %q, want %q", lock, want)
		}
		events, raw := pdsFileEvents(t, hostA, filepath.Join(P, "state", "audit.log"))
		if len(events) == 0 {
			t.Fatalf("P/state/audit.log holds no records:\n%s", raw)
		}
		if !pdsHasConfigSet(events, "broker.alias", "renamed-165") {
			t.Fatalf("P/state/audit.log holds no config_set record for broker.alias renamed-165:\n%s", raw)
		}

		allowed := map[string]bool{
			"config.yaml":  true,
			"relays.yaml":  true,
			"identity.key": true,
			"identity.crt": true,
			"peers.json":   true,
		}
		after := pdSnapshot(t, hostA, P, "state")
		for rel := range after.Entries {
			if !allowed[rel] {
				t.Fatalf("the embedded Broker wrote %s outside P/state", rel)
			}
		}
		for rel, entry := range before.Entries {
			if !allowed[rel] {
				t.Fatalf("P held %s outside P/state before the run (%+v)", rel, entry)
			}
		}
	})

	t.Run("REQ-broker-config-166 configuration and data unchanged by a run", func(t *testing.T) {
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

		P := filepath.Join(hostA.AccountHome(), "pd-166")
		pdInit(t, hostA, P, "ci-166")
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		pairSession := ebStartReady(t, hostA, ebSpec{
			Name: "pds166-pair",
			Args: []string{"--persist-dir", P, "--relay", ebRelayOption("r", relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyEmb},
		})
		rsWaitRegistered(t, relay, 2)
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, pairSession, rstRelayAddress(t, key), key.Key)
		ebWaitPeerStatus(t, pairSession, connected.Alias, "connected")
		pairSession.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)

		pdMoveAside(t, hostA, filepath.Join(P, "state"))
		if res := hostA.Exec(t, []string{"mkdir", "-m", "0700", "--", filepath.Join(P, "state")}, nil); res.ExitCode != 0 {
			t.Fatalf("creating empty P/state: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		pdGitRepo(t, hostA, P)
		before := pdSnapshot(t, hostA, P, "state", ".git")

		bagent := ebAgent(t, hostB, "bagent", "")
		s1 := ebStartReady(t, hostA, ebSpec{
			Name: "pds166-run1",
			Args: []string{"--persist-dir", P, "--relay", ebRelayOption("r", relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyEmb},
		})
		rsWaitRegistered(t, relay, 2)
		pdsWaitPeerConnected(t, s1, fpB)
		const topic1 = "pd-166-one"
		ebJoin(t, s1, topic1)
		ebJoin(t, bagent, topic1)
		ebExchange(t, s1, bagent, ebAgentAddress(t, s1, "bagent"), "first run to B")
		ebExchange(t, bagent, s1, ebAgentAddress(t, bagent, "pds166-run1"), "from B first run")
		ebSetConfig(t, bop, "broker.alias", "b-renamed").MustOK(t)
		ebSetConfig(t, bop, "broker.advertise_extra", "[127.0.0.1:27443]").MustOK(t)
		ebWaitPeerAlias(t, s1, fpB, "b-renamed")
		hostB.StopBroker(t, syscall.SIGTERM)
		ebWaitPeerNotStatus(t, s1, "b-renamed", "connected")
		ebStartBroker(t, hostB, "")
		pdsWaitPeerConnected(t, s1, fpB)
		ebWaitPeerAlias(t, s1, fpB, "b-renamed")
		bop2 := ebOperator(t, hostB)
		s1.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)

		after1 := pdSnapshot(t, hostA, P, "state", ".git")
		pdSameTree(t, before, after1)
		pdGitClean(t, hostA, P)

		pdMoveAside(t, hostA, filepath.Join(P, "state"))
		if res := hostA.Exec(t, []string{"mkdir", "-m", "0700", "--", filepath.Join(P, "state")}, nil); res.ExitCode != 0 {
			t.Fatalf("creating empty P/state for second run: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		bagent2 := ebAgent(t, hostB, "bagent2", "")
		s2 := ebStartReady(t, hostA, ebSpec{
			Name: "pds166-run2",
			Args: []string{"--persist-dir", P, "--relay", ebRelayOption("r", relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyEmb},
		})
		rsWaitRegistered(t, relay, 2)
		pdsWaitPeerConnected(t, s2, fpB)
		const topic2 = "pd-166-two"
		ebJoin(t, s2, topic2)
		ebJoin(t, bagent2, topic2)
		ebExchange(t, s2, bagent2, ebAgentAddress(t, s2, "bagent2"), "second run to B")
		ebExchange(t, bagent2, s2, ebAgentAddress(t, bagent2, "pds166-run2"), "from B second run")
		ebSetConfig(t, bop2, "broker.alias", "b-renamed2").MustOK(t)
		ebSetConfig(t, bop2, "broker.advertise_extra", "[127.0.0.1:27444]").MustOK(t)
		ebWaitPeerAlias(t, s2, fpB, "b-renamed2")
		hostB.StopBroker(t, syscall.SIGTERM)
		ebWaitPeerNotStatus(t, s2, "b-renamed2", "connected")
		ebStartBroker(t, hostB, "")
		pdsWaitPeerConnected(t, s2, fpB)
		ebWaitPeerAlias(t, s2, fpB, "b-renamed2")
		s2.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)

		after2 := pdSnapshot(t, hostA, P, "state", ".git")
		pdSameTree(t, before, after2)
		pdGitClean(t, hostA, P)
	})

	t.Run("REQ-broker-config-166 user Broker files change only by management", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		const relayAddr = "198.51.100.9:17444"
		relays := harness.RelayEntriesYAML(harness.RelayEntry{
			Name:     "r",
			Address:  relayAddr,
			APIKey:   relayKeyOf("pd166-user"),
			Register: false,
		})
		start := hostA.StartBroker(t, harness.BrokerSpec{ConfigYAML: harness.ConfigYAML(harness.FastTimers), RelaysYAML: relays})
		if !start.Running {
			t.Fatalf("the user Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		aop := ebOperator(t, hostA)
		bop := ebOperator(t, hostB)
		aagent := ebAgent(t, hostA, "aagent", "")
		bagent := ebAgent(t, hostB, "bagent", "")
		fpB := rsIdentityFingerprint(t, hostB)

		key := pairCreateKey(t, bop)
		connected := pairConnect(t, aop, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, aop, connected.Alias, "connected")

		dataDir := filepath.Join(hostA.AccountHome(), ".peers")
		before := pdSnapshot(t, hostA, dataDir, "state")
		const topic = "pd-166-user"
		ebJoin(t, aagent, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, aagent, bagent, ebAgentAddress(t, aagent, "bagent"), "from A")
		ebExchange(t, bagent, aagent, ebAgentAddress(t, bagent, "aagent"), "from B")
		ebSetConfig(t, bop, "broker.alias", "peer-renamed").MustOK(t)
		ebSetConfig(t, bop, "broker.advertise_extra", "[127.0.0.1:27443]").MustOK(t)
		ebWaitPeerAlias(t, aop, fpB, "peer-renamed")
		hostB.StopBroker(t, syscall.SIGTERM)
		ebWaitPeerNotStatus(t, aop, "peer-renamed", "connected")
		ebStartBroker(t, hostB, "")
		pdsWaitPeerConnected(t, aop, fpB)
		ebWaitPeerAlias(t, aop, fpB, "peer-renamed")
		after := pdSnapshot(t, hostA, dataDir, "state")
		pdSameTree(t, before, after)

		ebSetConfig(t, aop, "broker.alias", "managed-166").MustOK(t)
		afterConfig := pdSnapshot(t, hostA, dataDir, "state")
		if afterConfig.Entries["config.yaml"].Digest == before.Entries["config.yaml"].Digest {
			t.Fatalf("set_config did not change ~/.peers/config.yaml")
		}

		P2 := filepath.Join(hostA.AccountHome(), "pd-166-card")
		pdInit(t, hostA, P2, "card-src")
		card := pdCard(t, hostA, P2)
		res := pdCommand(t, hostA, progname.Client, nil, "broker", "add", card.Card, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("peers broker add on the user Broker exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		afterAdd := pdSnapshot(t, hostA, dataDir, "state")
		if afterAdd.Entries["peers.json"].Digest == afterConfig.Entries["peers.json"].Digest {
			t.Fatalf("peers broker add did not change ~/.peers/peers.json")
		}

		r := aagent.Call(t, "disconnect_broker", map[string]any{"broker": card.Alias})
		r.MustOK(t)
		afterDisconnect := pdSnapshot(t, hostA, dataDir, "state")
		if afterDisconnect.Entries["peers.json"].Digest == afterAdd.Entries["peers.json"].Digest {
			t.Fatalf("disconnect_broker did not change ~/.peers/peers.json")
		}
	})

	t.Run("REQ-broker-config-167 empty and removed state directory", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 3, 1)
		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB", "hostC")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		relay.AddUser(t, "carl")
		keyCarl, _ := relay.IssueKey(t, "carl")
		rsWaitKeys(t, relay, 3)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "broker:\n  listen: \"\"\n"),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers, "broker:\n  listen: \"\"\n"),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyCarl, true)))
		rsWaitRegistered(t, relay, 2)
		bop := ebOperator(t, hostB)
		cop := ebOperator(t, hostC)
		bagent := ebAgent(t, hostB, "bagent", "")
		cagent := ebAgent(t, hostC, "cagent", "")

		P := filepath.Join(hostA.AccountHome(), "pd-167")
		fpP := pdInit(t, hostA, P, "ci-167")
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		cardB := pdCard(t, hostB, "")
		cardC := pdCard(t, hostC, "")
		if _, res := pdAdd(t, hostA, P, cardB.Card, "dialer"); res.ExitCode != 0 {
			t.Fatalf("broker add B's card --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if _, res := pdAdd(t, hostA, P, cardC.Card, "acceptor"); res.ExitCode != 0 {
			t.Fatalf("broker add C's card --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		cardP := pdCard(t, hostA, P)
		res := pdCommand(t, hostB, progname.Client, nil, "broker", "add", cardP.Card, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("broker add P's card --role acceptor on B exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		res = pdCommand(t, hostC, progname.Client, nil, "broker", "add", cardP.Card, "--role", "dialer")
		if res.ExitCode != 0 {
			t.Fatalf("broker add P's card --role dialer on C exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}

		pdMoveAside(t, hostA, filepath.Join(P, "state"))
		if res := hostA.Exec(t, []string{"mkdir", "-m", "0700", "--", filepath.Join(P, "state")}, nil); res.ExitCode != 0 {
			t.Fatalf("creating empty P/state: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		s1 := ebStartReady(t, hostA, ebSpec{
			Name: "pds167-run1",
			Args: []string{"--persist-dir", P},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyEmb},
		})
		rsWaitRegistered(t, relay, 3)
		ebWaitRelayed(t, s1, cardB.Alias, relay.Address())
		ebWaitRelayed(t, s1, cardC.Alias, relay.Address())
		const topic = "pd-167"
		ebJoin(t, s1, topic)
		ebJoin(t, bagent, topic)
		ebJoin(t, cagent, topic)
		ebExchange(t, s1, bagent, ebAgentAddress(t, s1, "bagent"), "to B")
		ebExchange(t, bagent, s1, ebAgentAddress(t, bagent, "pds167-run1"), "from B")
		ebExchange(t, s1, cagent, ebAgentAddress(t, s1, "cagent"), "to C")
		ebExchange(t, cagent, s1, ebAgentAddress(t, cagent, "pds167-run1"), "from C")
		if got := ebSelfFingerprint(t, s1); !strings.HasPrefix(fpP, got) {
			t.Fatalf("run 1 reports fingerprint prefix %s, want a prefix of %s", got, fpP)
		}
		if got := ebConfigValue(t, s1, "broker.alias"); got != "ci-167" {
			t.Fatalf("run 1 broker.alias = %q, want ci-167", got)
		}
		config1 := ebConfigEntries(t, s1)
		if pdsRoleOf(t, s1, cardB.Fingerprint) != "dialer" || pdsRoleOf(t, s1, cardC.Fingerprint) != "acceptor" {
			t.Fatalf("run 1 roles for B and C are not dialer and acceptor")
		}
		relayAddr1 := rstRelayAddress(t, pairCreateKey(t, s1))
		out1, state := ebListBrokers(t, s1)
		if state != "" {
			t.Fatalf("list_brokers run 1: %s", state)
		}
		foundRelay := false
		for _, r := range out1.Relays {
			if r.Name == "r" && r.Address == relay.Address() {
				foundRelay = true
			}
		}
		if !foundRelay {
			t.Fatalf("run 1 lists no relay r at %s: %+v", relay.Address(), out1.Relays)
		}
		pdsCheckSinglePeer(t, bop, fpP)
		pdsCheckSinglePeer(t, cop, fpP)

		s1.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 2)
		pdMoveAside(t, hostA, filepath.Join(P, "state"))
		s2 := ebStartReady(t, hostA, ebSpec{
			Name: "pds167-run2",
			Args: []string{"--persist-dir", P},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyEmb},
		})
		rsWaitRegistered(t, relay, 3)
		ebWaitRelayed(t, s2, cardB.Alias, relay.Address())
		ebWaitRelayed(t, s2, cardC.Alias, relay.Address())
		if got := ebSelfFingerprint(t, s2); !strings.HasPrefix(fpP, got) {
			t.Fatalf("run 2 reports fingerprint prefix %s, want a prefix of %s", got, fpP)
		}
		if got := ebConfigValue(t, s2, "broker.alias"); got != "ci-167" {
			t.Fatalf("run 2 broker.alias = %q, want ci-167", got)
		}
		if config2 := ebConfigEntries(t, s2); !reflect.DeepEqual(config1, config2) {
			t.Fatalf("run 2 configuration differs:\nrun 1: %v\nrun 2: %v", config1, config2)
		}
		if got := rstRelayAddress(t, pairCreateKey(t, s2)); got != relayAddr1 {
			t.Fatalf("run 2 relay address %s differs from run 1's %s", got, relayAddr1)
		}
		if pdsRoleOf(t, s2, cardB.Fingerprint) != "dialer" || pdsRoleOf(t, s2, cardC.Fingerprint) != "acceptor" {
			t.Fatalf("run 2 roles for B and C changed")
		}
		pdsCheckSinglePeer(t, bop, fpP)
		pdsCheckSinglePeer(t, cop, fpP)
		const topic2 = "pd-167-run2"
		ebJoin(t, s2, topic2)
		ebJoin(t, bagent, topic2)
		ebJoin(t, cagent, topic2)
		ebExchange(t, s2, bagent, ebAgentAddress(t, s2, "bagent"), "run 2 to B")
		ebExchange(t, bagent, s2, ebAgentAddress(t, bagent, "pds167-run2"), "run 2 from B")
		ebExchange(t, s2, cagent, ebAgentAddress(t, s2, "cagent"), "run 2 to C")
		ebExchange(t, cagent, s2, ebAgentAddress(t, cagent, "pds167-run2"), "run 2 from C")

		pdMoveAside(t, hostA, filepath.Join(P, "state"))
		ebSetConfig(t, s2, "broker.alias", "ci-167-renamed").MustOK(t)
		if mode := pdsMode(t, hostA, filepath.Join(P, "state")); mode != "700" {
			t.Fatalf("P/state recreated with mode %s, want 700", mode)
		}
		events, raw := pdsFileEvents(t, hostA, filepath.Join(P, "state", "audit.log"))
		if !pdsHasConfigSet(events, "broker.alias", "ci-167-renamed") {
			t.Fatalf("P/state/audit.log after the alias change lacks the config_set record:\n%s", raw)
		}
		harness.ConsistentlyPoll(t, time.Second, harness.HandlerRPCPollBound, "the links with B and C stay connected after the state directory removal", nil, func(deadline time.Time) harness.Observation {
			out, state := ebListBrokersPoll(t, deadline, s2)
			if state != "" {
				return harness.Unobservable(state)
			}
			for _, fp := range []string{cardB.Fingerprint, cardC.Fingerprint} {
				found := false
				for _, broker := range out.Brokers {
					if broker.Fingerprint == fp && broker.Status == "connected" {
						found = true
					}
				}
				if !found {
					return harness.Observed(false, "the peer "+ebShort(fp)+" is not connected")
				}
			}
			return harness.Observed(true, "")
		})
	})

	t.Run("REQ-broker-config-167 user Broker state directory removed", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		ebStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		aop := ebOperator(t, hostA)
		bop := ebOperator(t, hostB)
		fpA := rsIdentityFingerprint(t, hostA)
		aliasA := ebConfigValue(t, aop, "broker.alias")
		fpB := rsIdentityFingerprint(t, hostB)
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, aop, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, aop, connected.Alias, "connected")
		if role := pdsRoleOf(t, aop, fpB); role != "dialer" {
			t.Fatalf("A lists B with role %q, want dialer", role)
		}

		hostA.StopBroker(t, syscall.SIGTERM)
		pdMoveAside(t, hostA, filepath.Join(hostA.AccountHome(), ".peers", "state"))
		ebStartBroker(t, hostA, "")
		aop2 := ebOperator(t, hostA)
		if got := rsIdentityFingerprint(t, hostA); got != fpA {
			t.Fatalf("the restarted A reports fingerprint %s, want %s", got, fpA)
		}
		if got := ebConfigValue(t, aop2, "broker.alias"); got != aliasA {
			t.Fatalf("the restarted A reports alias %q, want %q", got, aliasA)
		}
		if role := pdsRoleOf(t, aop2, fpB); role != "dialer" {
			t.Fatalf("A lists B with role %q after the state loss, want dialer", role)
		}
		pdsWaitPeerConnected(t, aop2, fpB)
		pdsWaitPeerConnected(t, bop, fpA)
		if mode := pdsMode(t, hostA, filepath.Join(hostA.AccountHome(), ".peers", "state")); mode != "700" {
			t.Fatalf("the recreated state directory has mode %s, want 700", mode)
		}
	})

	t.Run("REQ-broker-config-167 dialer without observed addresses", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostD, hostE := c.Node("hostA"), c.Node("hostB")
		listen := func() string { return net.JoinHostPort(c.Addr("hostB", "net"), "0") }
		fwd1 := c.StartForward(t, "hostB", "fwd-a1", harness.ForwardSpec{Listen: listen(), Upstream: "127.0.0.1:17443"})
		A1 := fwd1.Addr()
		fwd2 := c.StartForward(t, "hostB", "fwd-a2", harness.ForwardSpec{Listen: listen(), Upstream: "127.0.0.1:17443"})
		A2 := fwd2.Addr()
		_ = fwd2

		eConfig := func(advertise string) string {
			return harness.ConfigYAML(harness.FastTimers, fmt.Sprintf("broker:\n  listen: \"127.0.0.1:17443\"\n  advertise: %q\n", advertise))
		}
		ebStartBroker(t, hostE, eConfig(A1))
		eop := ebOperator(t, hostE)
		fpE := rsIdentityFingerprint(t, hostE)
		ebStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers))
		dop := ebOperator(t, hostD)

		key := pairCreateKey(t, eop)
		connected := pairConnect(t, dop, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, dop, connected.Alias, "connected")

		ebSetConfig(t, eop, "broker.advertise", A2).MustOK(t)
		hostE.StopBroker(t, syscall.SIGTERM)
		ebStartBroker(t, hostE, "")
		eop2 := ebOperator(t, hostE)
		pdsWaitPeerConnected(t, dop, fpE)
		harness.EventuallyPoll(t, harness.EventTimeout, "D has learned A2 from E's Hello", func(deadline time.Time) (bool, string) {
			out, state := ebListBrokersPoll(t, deadline, dop)
			if state != "" {
				return false, state
			}
			for _, broker := range out.Brokers {
				if broker.Fingerprint != fpE {
					continue
				}
				for _, addr := range broker.Addresses {
					if addr.Addr == A2 {
						return true, ""
					}
				}
				return false, fmt.Sprintf("E's addresses are %+v, want %s", broker.Addresses, A2)
			}
			return false, "E is not listed"
		})

		hostD.StopBroker(t, syscall.SIGTERM)
		pdMoveAside(t, hostD, filepath.Join(hostD.AccountHome(), ".peers", "state"))
		fwd1.Stop(t)
		countA1 := c.DialCounter(t, "hostA", A1)
		countA2 := c.DialCounter(t, "hostA", A2)
		ebStartBroker(t, hostD, "")
		dop2 := ebOperator(t, hostD)
		entry := pdsWaitPeerListed(t, dop2, fpE)
		if entry.LocalRole != "dialer" || !entry.IsPeer {
			t.Fatalf("D lists E as %+v, want a peer where D is the dialer", entry)
		}
		harness.Eventually(t, harness.EventTimeout, "D makes its dial attempts to A1", func() (bool, string) {
			n := countA1()
			return n >= 2, fmt.Sprintf("%d attempts to A1", n)
		})
		if n := countA2(); n != 0 {
			t.Fatalf("D dialed A2 %d times after losing its state directory, want only A1", n)
		}

		cardE := pdCard(t, hostE, "")
		res := pdCommand(t, hostD, progname.Client, nil, "broker", "add", cardE.Card, "--role", "dialer")
		if res.ExitCode != 0 {
			t.Fatalf("peers broker add E's fresh card on D exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		pdsWaitPeerConnected(t, dop2, fpE)
		// Keep the sessions referenced.
		_ = eop2
	})

	t.Run("REQ-broker-config-168 checked-out directory repaired", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		P := filepath.Join(host.AccountHome(), "pd-168-src")
		fp := pdInit(t, host, P, "ci-168")
		pdGitRepo(t, host, P)
		clone := filepath.Join(host.AccountHome(), "pd-168-clone")
		pdGitClone(t, host, P, clone)
		if mode := pdsMode(t, host, clone); mode != "755" {
			t.Fatalf("the clone has mode %s, want 755", mode)
		}
		for _, name := range []string{"config.yaml", "identity.key", "identity.crt"} {
			if mode := pdsMode(t, host, filepath.Join(clone, name)); mode != "644" {
				t.Fatalf("the clone's %s has mode %s, want 644", name, mode)
			}
		}
		host.WriteFile(t, filepath.Join(clone, "README"), []byte("readme\n"), 0o644)
		script := `printf 'README\n' >> "$1"`
		if res := host.Exec(t, []string{"sh", "-c", script, "sh", filepath.Join(clone, ".git", "info", "exclude")}, nil); res.ExitCode != 0 {
			t.Fatalf("excluding README from git status: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		pdGitClean(t, host, clone)
		gitMode := pdsMode(t, host, filepath.Join(clone, ".git"))
		readmeMode := pdsMode(t, host, filepath.Join(clone, "README"))
		ignoreMode := pdsMode(t, host, filepath.Join(clone, ".gitignore"))

		session := ebStartReady(t, host, ebSpec{Name: "pds168", Args: []string{"--persist-dir", clone}})
		if got := ebSelfFingerprint(t, session); !strings.HasPrefix(fp, got) {
			t.Fatalf("the session reports fingerprint prefix %s, want a prefix of %s", got, fp)
		}
		session.StopMCP(t, syscall.SIGTERM)

		if mode := pdsMode(t, host, clone); mode != "700" {
			t.Fatalf("the repaired directory has mode %s, want 700", mode)
		}
		if mode := pdsMode(t, host, filepath.Join(clone, "state")); mode != "700" {
			t.Fatalf("P/state has mode %s, want 700", mode)
		}
		for _, name := range []string{"config.yaml", "identity.key", "identity.crt", "relays.yaml", "peers.json"} {
			path := filepath.Join(clone, name)
			if !pdsExists(t, host, path) {
				continue
			}
			if mode := pdsMode(t, host, path); mode != "600" {
				t.Fatalf("%s has mode %s, want 600", name, mode)
			}
		}
		res := host.Exec(t, []string{"find", filepath.Join(clone, "state"), "-type", "f", "-printf", "%m %P\n"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("listing state files: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		for _, line := range strings.Split(strings.TrimSpace(res.Stdout), "\n") {
			if line == "" {
				continue
			}
			mode, name, _ := strings.Cut(line, " ")
			if mode != "600" {
				t.Fatalf("state file %s has mode %s, want 600", name, mode)
			}
		}

		repairs := pdsModeRepaired(ebMCPLog(t, host, session))
		want := map[string]pdsRepair{
			clone:                                {Path: clone, Old: "0755", New: "0700"},
			filepath.Join(clone, "config.yaml"):  {Path: filepath.Join(clone, "config.yaml"), Old: "0644", New: "0600"},
			filepath.Join(clone, "identity.key"): {Path: filepath.Join(clone, "identity.key"), Old: "0644", New: "0600"},
			filepath.Join(clone, "identity.crt"): {Path: filepath.Join(clone, "identity.crt"), Old: "0644", New: "0600"},
		}
		counts := map[string]int{}
		for _, repair := range repairs {
			counts[repair.Path]++
			w, ok := want[repair.Path]
			if !ok {
				t.Fatalf("unexpected mode_repaired for %s (%s -> %s)", repair.Path, repair.Old, repair.New)
			}
			if repair.Old != w.Old || repair.New != w.New {
				t.Fatalf("mode_repaired for %s is %s -> %s, want %s -> %s", repair.Path, repair.Old, repair.New, w.Old, w.New)
			}
		}
		for path := range want {
			if counts[path] != 1 {
				t.Fatalf("mode_repaired for %s appears %d times, want 1", path, counts[path])
			}
		}

		if got := pdsMode(t, host, filepath.Join(clone, ".git")); got != gitMode {
			t.Fatalf(".git mode changed from %s to %s", gitMode, got)
		}
		if got := pdsMode(t, host, filepath.Join(clone, "README")); got != readmeMode {
			t.Fatalf("README mode changed from %s to %s", readmeMode, got)
		}
		if got := pdsMode(t, host, filepath.Join(clone, ".gitignore")); got != ignoreMode {
			t.Fatalf(".gitignore mode changed from %s to %s", ignoreMode, got)
		}
		pdGitClean(t, host, clone)
	})

	t.Run("REQ-broker-config-169 unusable state and data files refused", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")

		checkCase := func(name, sessionName string, prepare func(P string) (refPath string, extra func())) {
			t.Helper()
			P := filepath.Join(host.AccountHome(), "pd-169-"+name)
			pdInit(t, host, P, "ci-169-"+name)
			refPath, extra := prepare(P)
			beforeTree := pdSnapshot(t, host, P, "state")
			beforeRef := pdsLstat(t, host, refPath)
			session := ebStart(t, host, ebSpec{Name: sessionName, Args: []string{"--persist-dir", P}})
			pdsSessionRefused(t, session, refPath)
			afterTree := pdSnapshot(t, host, P, "state")
			pdSameTree(t, beforeTree, afterTree)
			afterRef := pdsLstat(t, host, refPath)
			if afterRef != beforeRef {
				t.Fatalf("%s changed from %+v to %+v", refPath, beforeRef, afterRef)
			}
			if extra != nil {
				extra()
			}
			session.StopMCP(t, syscall.SIGTERM)
		}

		checkCase("symlink-state", "pds169-symlink-state", func(P string) (string, func()) {
			pdMoveAside(t, host, filepath.Join(P, "state"))
			target := filepath.Join(host.AccountHome(), "pd-169-target-dir")
			if res := host.Exec(t, []string{"mkdir", "-m", "0700", "--", target}, nil); res.ExitCode != 0 {
				t.Fatalf("creating %s: exit %d: %s", target, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			if res := host.Exec(t, []string{"ln", "-s", "--", target, filepath.Join(P, "state")}, nil); res.ExitCode != 0 {
				t.Fatalf("creating the state symlink: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			targetBefore := pdSnapshot(t, host, target)
			return filepath.Join(P, "state"), func() {
				pdSameTree(t, targetBefore, pdSnapshot(t, host, target))
			}
		})

		checkCase("file-state", "pds169-file-state", func(P string) (string, func()) {
			pdMoveAside(t, host, filepath.Join(P, "state"))
			host.WriteFile(t, filepath.Join(P, "state"), []byte("not a directory\n"), 0o644)
			return filepath.Join(P, "state"), nil
		})

		checkCase("symlink-peers", "pds169-symlink-peers", func(P string) (string, func()) {
			target := filepath.Join(host.AccountHome(), "pd-169-peers-target")
			host.WriteFile(t, target, []byte("peers-target\n"), 0o600)
			if res := host.Exec(t, []string{"ln", "-s", "--", target, filepath.Join(P, "peers.json")}, nil); res.ExitCode != 0 {
				t.Fatalf("creating the peers.json symlink: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			targetBefore := pdsLstat(t, host, target)
			return filepath.Join(P, "peers.json"), func() {
				if got := pdsLstat(t, host, target); got != targetBefore {
					t.Fatalf("the peers.json target changed from %+v to %+v", targetBefore, got)
				}
			}
		})

		checkCase("foreign-identity", "pds169-foreign-identity", func(P string) (string, func()) {
			drop := filepath.Join(host.AccountHome(), "pd-169-drop")
			if res := host.Exec(t, []string{"mkdir", "-m", "0777", "--", drop}, nil); res.ExitCode != 0 {
				t.Fatalf("creating %s: exit %d: %s", drop, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			source := filepath.Join(drop, "identity.key")
			res := c.ExecAs(t, "hostA", "other", nil, "sh", "-c", `printf 'foreign identity\n' > "$1"; chmod 0644 "$1"`, "sh", source)
			if res.ExitCode != 0 {
				t.Fatalf("creating an other-owned file at %s: exit %d: %s", source, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			if res := host.Exec(t, []string{"mv", "--", source, filepath.Join(P, "identity.key")}, nil); res.ExitCode != 0 {
				t.Fatalf("moving the foreign identity into P: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
			}
			return filepath.Join(P, "identity.key"), nil
		})
	})

	t.Run("REQ-broker-config-174 directory of an earlier release", func(t *testing.T) {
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

		old := harness.ReleaseBinaryFor(t, "v0.16.1", "linux")
		data, err := os.ReadFile(old)
		if err != nil {
			t.Fatalf("reading the v0.16.1 binary: %v", err)
		}
		oldBinary := filepath.Join(hostA.AccountHome(), "peers-v0.16.1")
		ebWriteFile(t, c, "hostA", oldBinary, data)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)

		P := ebPersistDir(t, hostA, "pd-174-old")
		hostA.WriteFile(t, filepath.Join(P, "config.yaml"), []byte("broker:\n  public: true\n"), 0o600)
		oldSession := ebStartReady(t, hostA, ebSpec{
			Name:   "pds174-old",
			Binary: oldBinary,
			Args:   []string{"--persist-dir", P, "--relay", ebRelayOption("r", relay.Address(), true)},
			Env:    map[string]string{ebRelayKeyEnv("r"): keyEmb},
		})
		rsWaitRegistered(t, relay, 2)
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, oldSession, rstRelayAddress(t, key), key.Key)
		ebWaitPeerStatus(t, oldSession, connected.Alias, "connected")
		ebSetConfig(t, oldSession, "broker.alias", "old-174").MustOK(t)
		oldSession.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)

		for _, name := range []string{"directory.json", "name-owners.json", "audit.log", "lock"} {
			if !pdsExists(t, hostA, filepath.Join(P, name)) {
				t.Fatalf("the v0.16.1 session left no %s in %s", name, P)
			}
		}
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "change", "r", "--key-env", "PEERS_RELAY_API_KEY_R", "--dir", P); res.ExitCode != 0 {
			t.Fatalf("repairing P/relays.yaml exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		skip := []string{"state", "config.yaml", "relays.yaml", "identity.key", "identity.crt", "peers.json"}
		before := pdSnapshot(t, hostA, P, skip...)
		var oldFiles []string
		for rel := range before.Entries {
			oldFiles = append(oldFiles, rel)
		}
		sort.Strings(oldFiles)

		newSession := ebStartReady(t, hostA, ebSpec{
			Name: "pds174-new",
			Args: []string{"--persist-dir", P},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyEmb},
		})
		ebSetConfig(t, newSession, "broker.alias", "new-174").MustOK(t)
		newSession.StopMCP(t, syscall.SIGTERM)

		log := ebMCPLog(t, hostA, newSession)
		warnings := pdsIgnoredWarnings(log)
		stateDir := filepath.Join(P, "state")
		counts := map[string]int{}
		for _, warning := range warnings {
			if warning.StateDir != stateDir {
				t.Fatalf("state_file_ignored names state directory %q, want %q", warning.StateDir, stateDir)
			}
			base := filepath.Base(warning.File)
			if warning.File != base && warning.File != filepath.Join(P, base) {
				t.Fatalf("state_file_ignored names file %q, want %s or its base name", warning.File, base)
			}
			counts[base]++
		}
		for _, name := range oldFiles {
			if counts[filepath.Base(name)] != 1 {
				t.Fatalf("state_file_ignored for %s appears %d times in the run log, want 1:\n%s", name, counts[filepath.Base(name)], log)
			}
		}
		if len(warnings) != len(oldFiles) {
			t.Fatalf("the run log has %d state_file_ignored warnings for %d old state files:\n%s", len(warnings), len(oldFiles), log)
		}

		after := pdSnapshot(t, hostA, P, skip...)
		pdSameTree(t, before, after)
		events, raw := pdsFileEvents(t, hostA, filepath.Join(P, "state", "audit.log"))
		if !pdsHasConfigSet(events, "broker.alias", "new-174") {
			t.Fatalf("P/state/audit.log holds no config_set record for broker.alias new-174:\n%s", raw)
		}
	})
}
