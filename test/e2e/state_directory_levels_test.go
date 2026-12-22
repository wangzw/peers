//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// pduAuditValue is the old or new value of an audit file record.
type pduAuditValue struct {
	Kind  string          `json:"kind"`
	Value json.RawMessage `json:"value"`
}

// pduAuditEvent is one audit file record.
type pduAuditEvent struct {
	Event string         `json:"event"`
	Key   string         `json:"key"`
	Old   *pduAuditValue `json:"old"`
	New   *pduAuditValue `json:"new"`
}

// pduAuditFile reads the JSON lines audit file at path.
func pduAuditFile(t *testing.T, node *harness.Node, path string) ([]pduAuditEvent, string) {
	t.Helper()
	raw := string(node.ReadFile(t, path))
	var events []pduAuditEvent
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var ev pduAuditEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("decoding audit line %q of %s: %v", line, path, err)
		}
		events = append(events, ev)
	}
	return events, raw
}

// pduHasConfigSet reports whether events hold a config_set record for key with
// new value equal to value.
func pduHasConfigSet(events []pduAuditEvent, key, value string) bool {
	for _, ev := range events {
		if ev.Event != "config_set" || ev.Key != key || ev.New == nil {
			continue
		}
		var got string
		if err := json.Unmarshal(ev.New.Value, &got); err == nil && got == value {
			return true
		}
	}
	return false
}

// pduLogRecords decodes the JSON run log lines of log.
func pduLogRecords(log string) []map[string]any {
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

// pduRepair is one mode_repaired log line.
type pduRepair struct {
	Path string
	Old  string
	New  string
}

// pduModeRepaired returns the mode_repaired records of log.
func pduModeRepaired(log string) []pduRepair {
	var out []pduRepair
	for _, record := range pduLogRecords(log) {
		if record["event"] != "mode_repaired" {
			continue
		}
		path, _ := record["path"].(string)
		oldMode, _ := record["old_mode"].(string)
		newMode, _ := record["new_mode"].(string)
		out = append(out, pduRepair{Path: path, Old: oldMode, New: newMode})
	}
	return out
}

// pduWarning is one state_file_ignored log line.
type pduWarning struct {
	File     string
	StateDir string
}

// pduIgnoredWarnings returns the state_file_ignored records of log.
func pduIgnoredWarnings(log string) []pduWarning {
	var out []pduWarning
	for _, record := range pduLogRecords(log) {
		if record["event"] != "state_file_ignored" {
			continue
		}
		file, _ := record["file"].(string)
		stateDir, _ := record["state_dir"].(string)
		out = append(out, pduWarning{File: file, StateDir: stateDir})
	}
	return out
}

func pduPollTool(t *testing.T, deadline time.Time, s *harness.Session, tool string, args map[string]any) (harness.Result, error) {
	t.Helper()
	switch tool {
	case "list_agents":
		return s.PollCall(t, deadline, "list_agents", args)
	case "send_message":
		return s.PollCall(t, deadline, "send_message", args)
	case "get_config":
		return s.PollCall(t, deadline, "get_config", args)
	}
	t.Fatalf("unknown polled tool %q", tool)
	return harness.Result{}, nil
}

// pduMode returns the numeric permission bits of path.
func pduMode(t *testing.T, node *harness.Node, path string) string {
	t.Helper()
	res := node.Exec(t, []string{"stat", "-c", "%a", "--", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("stat %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return strings.TrimSpace(res.Stdout)
}

// pduExists reports whether path exists.
func pduExists(t *testing.T, node *harness.Node, path string) bool {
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

// pduWaitConnected waits until s lists a peer with fingerprint fp connected.
func pduWaitConnected(t *testing.T, s *harness.Session, fp string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the peer "+ebShort(fp)+" is connected", func(deadline time.Time) (bool, string) {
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
			return true, ""
		}
		return false, "the peer is not listed"
	})
}

// TestStateDirectoryUserLevel covers the user Broker's state directory.
func TestStateDirectoryUserLevel(t *testing.T) {
	t.Parallel()

	t.Run("REQ-broker-config-141 stale temporaries swept", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		ebStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		aop := ebOperator(t, hostA)
		bop := ebOperator(t, hostB)
		fpA := rsIdentityFingerprint(t, hostA)
		fpB := rsIdentityFingerprint(t, hostB)
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, aop, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, aop, connected.Alias, "connected")
		hostA.StopBroker(t, syscall.SIGTERM)

		dataDir := filepath.Join(hostA.AccountHome(), ".peers")
		stateDir := filepath.Join(dataDir, "state")
		stale := []string{
			filepath.Join(dataDir, ".peers.json.tmp-0123456789abcdef"),
			filepath.Join(dataDir, ".identity.key-123456789"),
			filepath.Join(dataDir, ".identity.crt-987654321"),
			filepath.Join(stateDir, "directory.json.tmp-0123456789abcdef"),
			filepath.Join(stateDir, ".peers-observed.json.tmp-0123456789abcdef"),
			filepath.Join(stateDir, ".name-owners.json.tmp-123456789"),
		}
		nearMisses := []string{
			filepath.Join(dataDir, ".peers.json.tmp-0123456789abcde"),
			filepath.Join(dataDir, ".identity.key-12345678a"),
			filepath.Join(dataDir, ".identity.crt-123456789a"),
			filepath.Join(stateDir, "directory.json.tmp-0123456789abcde"),
			filepath.Join(stateDir, ".peers-observed.json.tmp-0123456789abcde"),
			filepath.Join(stateDir, ".name-owners.json.tmp-12345678a"),
		}
		for _, path := range stale {
			hostA.WriteFile(t, path, []byte("stale\n"), 0o600)
		}
		for _, path := range nearMisses {
			hostA.WriteFile(t, path, []byte("near\n"), 0o600)
		}

		ebStartBroker(t, hostA, "")
		aop2 := ebOperator(t, hostA)
		if got := rsIdentityFingerprint(t, hostA); got != fpA {
			t.Fatalf("the restarted Broker reports fingerprint %s, want %s", got, fpA)
		}
		pduWaitConnected(t, aop2, fpB)
		for _, path := range stale {
			if pduExists(t, hostA, path) {
				t.Fatalf("the stale temporary %s remains after start", path)
			}
		}
		for _, path := range nearMisses {
			if !pduExists(t, hostA, path) {
				t.Fatalf("the near-miss file %s was removed", path)
			}
			if got := strings.TrimSpace(string(hostA.ReadFile(t, path))); got != "near" {
				t.Fatalf("the near-miss file %s holds %q, want near", path, got)
			}
		}
	})

	t.Run("REQ-broker-config-165 user Broker keeps state in ~/.peers/state", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		ebStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		aop := ebOperator(t, hostA)
		bop := ebOperator(t, hostB)
		aagent := ebAgent(t, hostA, "aagent", "")
		bagent := ebAgent(t, hostB, "bagent", "")
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, aop, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, aop, connected.Alias, "connected")
		ebSetConfig(t, aop, "broker.alias", "renamed-165").MustOK(t)
		const topic = "pd-user-165"
		ebJoin(t, aagent, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, aagent, bagent, ebAgentAddress(t, aagent, "bagent"), "to B")
		ebExchange(t, bagent, aagent, ebAgentAddress(t, bagent, "aagent"), "from B")
		hostA.StopBroker(t, syscall.SIGTERM)

		dataDir := filepath.Join(hostA.AccountHome(), ".peers")
		allowed := map[string]bool{
			"config.yaml":  true,
			"relays.yaml":  true,
			"identity.key": true,
			"identity.crt": true,
			"peers.json":   true,
		}
		tree := pdSnapshot(t, hostA, dataDir, "state")
		for rel := range tree.Entries {
			if !allowed[rel] {
				t.Fatalf("the user Broker wrote %s outside ~/.peers/state", rel)
			}
		}
		events, raw := pduAuditFile(t, hostA, filepath.Join(dataDir, "state", "audit.log"))
		if len(events) == 0 {
			t.Fatalf("~/.peers/state/audit.log holds no records:\n%s", raw)
		}
		if !pduHasConfigSet(events, "broker.alias", "renamed-165") {
			t.Fatalf("~/.peers/state/audit.log holds no config_set record for broker.alias renamed-165:\n%s", raw)
		}
		for _, path := range []string{filepath.Join(dataDir, "lock"), filepath.Join(dataDir, "state", "lock")} {
			if pduExists(t, hostA, path) {
				t.Fatalf("the user Broker wrote a lock file at %s", path)
			}
		}
	})

	t.Run("REQ-broker-config-167 user Broker state directory removed while running", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		ebStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		aop := ebOperator(t, hostA)
		bop := ebOperator(t, hostB)
		fpA := rsIdentityFingerprint(t, hostA)
		fpB := rsIdentityFingerprint(t, hostB)
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, aop, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, aop, connected.Alias, "connected")

		stateDir := filepath.Join(hostA.AccountHome(), ".peers", "state")
		pdMoveAside(t, hostA, stateDir)
		ebSetConfig(t, aop, "broker.alias", "after-167").MustOK(t)
		if mode := pduMode(t, hostA, stateDir); mode != "700" {
			t.Fatalf("~/.peers/state recreated with mode %s, want 700", mode)
		}
		events, raw := pduAuditFile(t, hostA, filepath.Join(stateDir, "audit.log"))
		if !pduHasConfigSet(events, "broker.alias", "after-167") {
			t.Fatalf("the recreated audit.log holds no config_set record for after-167:\n%s", raw)
		}
		pduWaitConnected(t, aop, fpB)
		pduWaitConnected(t, bop, fpA)
	})

	t.Run("REQ-broker-config-168 user directory repaired", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		ebStartBroker(t, host, harness.ConfigYAML(harness.FastTimers))
		host.StopBroker(t, syscall.SIGTERM)

		dataDir := filepath.Join(host.AccountHome(), ".peers")
		for _, it := range []struct {
			path string
			mode string
		}{
			{dataDir, "0755"},
			{filepath.Join(dataDir, "identity.key"), "0644"},
			{filepath.Join(dataDir, "config.yaml"), "0644"},
		} {
			if res := host.Exec(t, []string{"chmod", it.mode, "--", it.path}, nil); res.ExitCode != 0 {
				t.Fatalf("chmod %s %s: exit %d: %s", it.mode, it.path, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
		}

		start := host.StartBroker(t, harness.BrokerSpec{})
		if !start.Running {
			t.Fatalf("the user Broker did not start after mode repair: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
		_ = ebOperator(t, host)
		if mode := pduMode(t, host, dataDir); mode != "700" {
			t.Fatalf("~/.peers has mode %s, want 700", mode)
		}
		for _, name := range []string{"identity.key", "config.yaml"} {
			if mode := pduMode(t, host, filepath.Join(dataDir, name)); mode != "600" {
				t.Fatalf("~/.peers/%s has mode %s, want 600", name, mode)
			}
		}
		repairs := pduModeRepaired(string(host.BrokerLog(t)))
		want := map[string]struct{ old, new string }{
			dataDir:                                {"0755", "0700"},
			filepath.Join(dataDir, "identity.key"): {"0644", "0600"},
			filepath.Join(dataDir, "config.yaml"):  {"0644", "0600"},
		}
		counts := map[string]int{}
		for _, repair := range repairs {
			counts[repair.Path]++
			w, ok := want[repair.Path]
			if !ok {
				t.Fatalf("unexpected mode_repaired for %s (%s -> %s)", repair.Path, repair.Old, repair.New)
			}
			if repair.Old != w.old || repair.New != w.new {
				t.Fatalf("mode_repaired for %s is %s -> %s, want %s -> %s", repair.Path, repair.Old, repair.New, w.old, w.new)
			}
		}
		for path := range want {
			if counts[path] != 1 {
				t.Fatalf("mode_repaired for %s appears %d times, want 1", path, counts[path])
			}
		}
	})

	t.Run("REQ-broker-config-169 user state directory refused", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		ebStartBroker(t, host, harness.ConfigYAML(harness.FastTimers))
		host.StopBroker(t, syscall.SIGTERM)

		dataDir := filepath.Join(host.AccountHome(), ".peers")
		stateDir := filepath.Join(dataDir, "state")
		pdMoveAside(t, host, stateDir)
		target := filepath.Join(host.AccountHome(), "pd-169-user-target")
		if res := host.Exec(t, []string{"mkdir", "-m", "0700", "--", target}, nil); res.ExitCode != 0 {
			t.Fatalf("creating %s: exit %d: %s", target, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if res := host.Exec(t, []string{"ln", "-s", "--", target, stateDir}, nil); res.ExitCode != 0 {
			t.Fatalf("creating the state symlink: exit %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}

		start := host.StartBroker(t, harness.BrokerSpec{})
		if start.Running {
			t.Fatalf("the foreground Broker started with %s a symbolic link", stateDir)
		}
		log := string(host.BrokerLog(t))
		for _, want := range []string{stateDir, "move it aside or remove it"} {
			if !strings.Contains(log, want) {
				t.Fatalf("the foreground Broker's refusal does not name %q:\n%s", want, log)
			}
		}

		degraded := host.StartBroker(t, harness.BrokerSpec{Args: []string{"--allow-degraded"}})
		if !degraded.Running {
			t.Fatalf("the degraded Broker did not answer: exit %d: %s", degraded.ExitCode, strings.TrimSpace(degraded.StderrLast))
		}
		resp := host.Oracle().EventuallyStatus(t, 10*time.Second, "the Broker runs diagnostics only", func(s *localpb.StatusResponse) (bool, string) {
			if s.GetDegraded() == nil || s.GetDegraded().GetLevel() != localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
				return false, fmt.Sprintf("degraded = %+v", s.GetDegraded())
			}
			return true, ""
		})
		if !strings.Contains(resp.GetDegraded().GetReason(), stateDir) {
			t.Fatalf("the reason %q does not name %s", resp.GetDegraded().GetReason(), stateDir)
		}
		if !strings.Contains(resp.GetDegraded().GetFix(), stateDir) || !strings.Contains(resp.GetDegraded().GetFix(), "move it aside or remove it") {
			t.Fatalf("the fix %q does not name %s and the move-aside remedy", resp.GetDegraded().GetFix(), stateDir)
		}

		status := pdCommand(t, host, progname.Broker, nil, "status")
		if status.ExitCode == 0 {
			t.Fatalf("peers-broker status exited 0 in diagnostics only:\n%s", status.Stdout)
		}
		if status.Stderr != "" {
			t.Fatalf("peers-broker status stderr = %q, want empty", status.Stderr)
		}
		for _, want := range []string{stateDir, "Fix:", "move it aside or remove it"} {
			if !strings.Contains(status.Stdout, want) {
				t.Fatalf("peers-broker status stdout lacks %q:\n%s", want, status.Stdout)
			}
		}

		session := host.StartSession(t, harness.SessionSpec{Name: "pd-169-user-diag", StartMCP: true})
		defer session.End(t)
		for _, call := range []struct {
			tool string
			args map[string]any
		}{
			{"list_agents", nil},
			{"send_message", map[string]any{"to": "nobody@hostA.peer", "message": "while degraded"}},
			{"get_config", nil},
		} {
			harness.EventuallyPoll(t, 2*harness.SendMessagePollBound, call.tool+" reports broker_degraded", func(deadline time.Time) (bool, string) {
				r, err := pduPollTool(t, deadline, session, call.tool, call.args)
				if err != nil {
					return false, err.Error()
				}
				if !r.IsError || r.Code() != "broker_degraded" {
					return false, "result = " + r.Text
				}
				if !strings.Contains(r.Text, stateDir) {
					return false, call.tool + " text does not carry the reason: " + r.Text
				}
				return true, ""
			})
		}
	})

	t.Run("REQ-broker-config-174 user Broker on an earlier release's data", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		old := harness.ReleaseBinaryFor(t, "v0.16.1", "linux")
		data, err := os.ReadFile(old)
		if err != nil {
			t.Fatalf("reading the v0.16.1 binary: %v", err)
		}
		oldBinary := filepath.Join(host.AccountHome(), "peers-v0.16.1")
		ebWriteFile(t, c, "hostA", oldBinary, data)

		oldConfig := "broker:\n  alias: old-174\n  public: true\nlog:\n  audit_max_mib: 1\n  audit_keep: 1\n"
		start := host.StartBroker(t, harness.BrokerSpec{
			Path:       oldBinary,
			ConfigYAML: oldConfig,
			Env:        map[string]string{auditRotationScaleEnv: "1"},
		})
		if !start.Running {
			t.Fatalf("the v0.16.1 user Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
		oldSession := host.StartSession(t, harness.SessionSpec{Name: "pds174-user-old", StartMCP: true, Path: oldBinary})
		harness.WaitRegistered(t, oldSession, harness.EventTimeout)

		dataDir := filepath.Join(host.AccountHome(), ".peers")
		for i := 0; i < 30; i++ {
			ebSetConfig(t, oldSession, "broker.alias", fmt.Sprintf("old174-%d", i)).MustOK(t)
			if pduExists(t, host, filepath.Join(dataDir, "audit.log.1")) {
				break
			}
		}
		if !pduExists(t, host, filepath.Join(dataDir, "audit.log.1")) {
			t.Fatalf("the v0.16.1 user Broker did not rotate its audit log")
		}
		oldSession.StopMCP(t, syscall.SIGTERM)
		host.StopBroker(t, syscall.SIGTERM)
		for _, name := range []string{"directory.json", "name-owners.json", "audit.log", "audit.log.1"} {
			if !pduExists(t, host, filepath.Join(dataDir, name)) {
				t.Fatalf("the v0.16.1 Broker left no %s in ~/.peers", name)
			}
		}
		skip := []string{"state", "config.yaml", "identity.key", "identity.crt", "peers.json", "relays.yaml"}
		beforeOld := pdSnapshot(t, host, dataDir, skip...)
		var oldFiles []string
		for rel := range beforeOld.Entries {
			oldFiles = append(oldFiles, rel)
		}

		ebStartBroker(t, host, "")
		log := string(host.BrokerLog(t))
		warnings := pduIgnoredWarnings(log)
		stateDir := filepath.Join(dataDir, "state")
		counts := map[string]int{}
		for _, warning := range warnings {
			if warning.StateDir != stateDir {
				t.Fatalf("state_file_ignored names state directory %q, want %q", warning.StateDir, stateDir)
			}
			base := filepath.Base(warning.File)
			if warning.File != base && warning.File != filepath.Join(dataDir, base) {
				t.Fatalf("state_file_ignored names file %q, want %s or its base name", warning.File, base)
			}
			counts[base]++
		}
		for _, name := range oldFiles {
			base := filepath.Base(name)
			if counts[base] != 1 {
				t.Fatalf("state_file_ignored for %s appears %d times, want 1:\n%s", name, counts[base], log)
			}
		}
		if len(warnings) != len(oldFiles) {
			t.Fatalf("the run log has %d state_file_ignored warnings for %d old files:\n%s", len(warnings), len(oldFiles), log)
		}

		newOp := ebOperator(t, host)
		ebSetConfig(t, newOp, "broker.alias", "new-174-user").MustOK(t)
		afterOld := pdSnapshot(t, host, dataDir, skip...)
		pdSameTree(t, beforeOld, afterOld)
		events, raw := pduAuditFile(t, host, filepath.Join(stateDir, "audit.log"))
		if !pduHasConfigSet(events, "broker.alias", "new-174-user") {
			t.Fatalf("~/.peers/state/audit.log holds no config_set record for new-174-user:\n%s", raw)
		}
	})
}
