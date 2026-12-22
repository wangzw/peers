//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	sdOldV0161Artifact = "state-directory-v0161-old"
	sdSystemConfig     = "/etc/peers/config.yaml"
	sdSystemRelays     = "/etc/peers/relays.yaml"
	sdSystemDataDir    = "/var/lib/peers"
	sdSystemStateDir   = "/var/lib/peers/state"
	sdSystemAuditPath  = "/var/log/peers/audit.log"
)

// sdClean removes the system Broker's files before a scenario. Recursive
// deletions name fixed literal paths.
func sdClean(t *testing.T) {
	t.Helper()
	if err := os.RemoveAll("/var/lib/peers"); err != nil {
		t.Fatalf("removing /var/lib/peers: %v", err)
	}
	if err := os.RemoveAll("/var/log/peers"); err != nil {
		t.Fatalf("removing /var/log/peers: %v", err)
	}
	_ = os.Remove("/etc/peers/config.yaml")
	_ = os.Remove("/etc/peers/relays.yaml")
}

// sdWriteSystemConfig writes the system configuration file owned by root with
// mode 0600.
func sdWriteSystemConfig(t *testing.T, content string) {
	t.Helper()
	if err := os.MkdirAll("/etc/peers", 0o755); err != nil {
		t.Fatalf("creating /etc/peers: %v", err)
	}
	if err := os.WriteFile(sdSystemConfig, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", sdSystemConfig, err)
	}
	if err := os.Chmod(sdSystemConfig, 0o600); err != nil {
		t.Fatalf("chmod %s: %v", sdSystemConfig, err)
	}
	if err := os.Chown(sdSystemConfig, 0, 0); err != nil {
		t.Fatalf("chown %s: %v", sdSystemConfig, err)
	}
}

// sdAuditValue is the old or new value of an audit record.
type sdAuditValue struct {
	Kind  string          `json:"kind"`
	Value json.RawMessage `json:"value"`
}

// sdAuditEvent is one audit record read from an audit file.
type sdAuditEvent struct {
	Event string        `json:"event"`
	Key   string        `json:"key"`
	New   *sdAuditValue `json:"new"`
}

// sdReadAudit reads the JSON lines audit file at path.
func sdReadAudit(t *testing.T, path string) ([]sdAuditEvent, string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	raw := string(data)
	var events []sdAuditEvent
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var ev sdAuditEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("decoding audit line %q of %s: %v", line, path, err)
		}
		events = append(events, ev)
	}
	return events, raw
}

// sdHasConfigSet reports whether events hold a config_set record for key with
// new value equal to value.
func sdHasConfigSet(events []sdAuditEvent, key, value string) bool {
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

// sdLogRecords decodes the JSON run log lines of log.
func sdLogRecords(log string) []map[string]any {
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

// sdCheckOutsideState fails when root holds an entry other than the allowed
// names at its top level.
func sdCheckOutsideState(t *testing.T, root string, allowed map[string]bool) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		t.Fatalf("reading %s: %v", root, err)
	}
	for _, entry := range entries {
		if entry.Name() == "state" {
			continue
		}
		if !allowed[entry.Name()] {
			t.Fatalf("%s holds unexpected entry %s outside the state directory", root, entry.Name())
		}
	}
}

// sdWaitNamed waits until session lists want agents base-named name and
// returns the latest list entries.
func sdWaitNamed(t *testing.T, session *syscontainer.Session, name string, want int) []sdAgentEntry {
	t.Helper()
	var entries []sdAgentEntry
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, fmt.Sprintf("%d agents named %q are listed", want, name), func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[sdListOut](t, deadline, session, "list_agents", map[string]any{})
		if state != "" {
			return false, state
		}
		entries = nil
		for _, entry := range out.Agents {
			if n, _ := sdSplitAddress(entry.Address); n == name {
				entries = append(entries, entry)
			}
		}
		if len(entries) != want {
			return false, fmt.Sprintf("%d agents named %q", len(entries), name)
		}
		return true, ""
	})
	return entries
}

type sdAgentEntry struct {
	Address string `json:"address"`
	Account string `json:"account"`
}

type sdListOut struct {
	Self   string         `json:"self_address"`
	Agents []sdAgentEntry `json:"agents"`
}

// sdSplitAddress splits a display address into its name and disambiguator.
func sdSplitAddress(address string) (name, ref string) {
	at := strings.LastIndex(address, "@")
	if at < 0 {
		return address, ""
	}
	namePart := address[:at]
	if strings.HasSuffix(namePart, "]") {
		if i := strings.LastIndex(namePart, " ["); i >= 0 {
			return namePart[:i], namePart[i+2 : len(namePart)-1]
		}
	}
	return namePart, ""
}

// sdIsHex reports whether s is non-empty lowercase hexadecimal digits.
func sdIsHex(s string) bool {
	if s == "" {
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

// sdProc is a system Broker process started by a test.
type sdProc struct {
	cmd     *exec.Cmd
	done    chan error
	log     bytes.Buffer
	stopped bool
}

// sdStartSystemBinary starts exe as the system Broker and arranges to stop it.
func sdStartSystemBinary(t *testing.T, exe string) *sdProc {
	t.Helper()
	cmd := syscontainer.CommandProgram("root", nil, exe, brokerProgram, "run")
	p := &sdProc{cmd: cmd, done: make(chan error, 1)}
	cmd.Stdout = &p.log
	cmd.Stderr = &p.log
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting %s as the system Broker: %v", exe, err)
	}
	go func() { p.done <- cmd.Wait() }()
	t.Cleanup(func() { p.stop(t) })
	return p
}

func (p *sdProc) stop(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	select {
	case err := <-p.done:
		_ = err
		return
	default:
	}
	_ = procsig.SendSignal(p.cmd.Process.Pid, syscall.SIGTERM)
	select {
	case err := <-p.done:
		_ = err
	case <-time.After(5 * time.Second):
		_ = p.cmd.Process.Kill()
		err := <-p.done
		_ = err
	}
}

// sdHasModeRepaired reports whether log holds a mode_repaired record for path.
func sdHasModeRepaired(log, path string) bool {
	for _, record := range sdLogRecords(log) {
		if record["event"] != "mode_repaired" {
			continue
		}
		if p, _ := record["path"].(string); p == path {
			return true
		}
	}
	return false
}

// sdWaitSystemStatus waits until the release status command reaches the
// system Broker.
func sdWaitSystemStatus(t *testing.T, what string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, what, func() (bool, string) {
		res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
		return res.ExitCode == 0, strings.TrimSpace(res.Stderr)
	})
}

// TestStateDirectorySystemLevel covers the system Broker's state directory,
// configuration and name ownership.
func TestStateDirectorySystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		old := harness.ReleaseBinaryFor(t, "v0.16.1", "linux")
		data, err := os.ReadFile(old)
		if err != nil {
			t.Fatalf("reading the v0.16.1 binary: %v", err)
		}
		syscontainer.StageReleaseArtifact(t, sdOldV0161Artifact, data, 0o755)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-165"))
		return
	}

	t.Run("REQ-broker-config-165 system Broker keeps state in /var/lib/peers/state", func(t *testing.T) {
		sdClean(t)
		systemBroker := syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
		t.Cleanup(func() { systemBroker.Stop(t) })
		writeAccountFile(t, "peer", "/home/peer/.peers/config.yaml",
			"broker:\n  listen: \"127.0.0.1:17445\"\n")
		peerBroker := syscontainer.StartUserBroker(t, "peer")
		t.Cleanup(func() { peerBroker.Stop(t) })

		//rootreq:allow REQ-broker-config-165 the session observes the system Broker that runs as root
		rootSession := syscontainer.NewSession(t, "root", "sys165-root")
		peerSession := syscontainer.NewSession(t, "peer", "peer165")
		e2eSysWaitRegistered(t, rootSession)
		e2eSysWaitRegistered(t, peerSession)

		key := createPairingKey(t, peerSession)
		alias := connectBroker(t, rootSession, "127.0.0.1:17445", key)
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the system Broker lists the user Broker linked", func(deadline time.Time) (bool, string) {
			out, state := sysPollDecode[mcpserver.ListBrokersOut](t, deadline, rootSession, "list_brokers", map[string]any{})
			if state != "" {
				return false, state
			}
			for _, broker := range out.Brokers {
				if broker.Alias == alias && broker.Status == "connected" {
					return true, ""
				}
			}
			return false, "the peer is not connected"
		})

		if text, isError := rootSession.Call(t, "set_config", map[string]any{"key": "broker.alias", "value": "sys-renamed"}); isError {
			t.Fatalf("set_config on the system Broker: %s", text)
		}
		const topic = "sd-165"
		e2eSysJoinTopic(t, rootSession, topic)
		e2eSysJoinTopic(t, peerSession, topic)
		rootSelf := e2eSysSelfAddress(t, rootSession)
		peerSelf := e2eSysSelfAddress(t, peerSession)
		e2eSysWaitVisible(t, rootSession, topic, peerSelf)
		e2eSysWaitVisible(t, peerSession, topic, rootSelf)
		if text, isError := rootSession.Call(t, "send_message", map[string]any{"to": peerSelf, "message": "sd165-ping"}); isError {
			t.Fatalf("send_message from system Broker session: %s", text)
		}
		frame, ok := peerSession.Fake.WaitFrame(harness.EventTimeout)
		if !ok || !strings.Contains(frame.Content, "sd165-ping") {
			t.Fatalf("peer session did not receive the message: %+v ok=%v", frame, ok)
		}
		if text, isError := peerSession.Call(t, "send_message", map[string]any{"to": rootSelf, "message": "sd165-pong"}); isError {
			t.Fatalf("send_message from peer session: %s", text)
		}
		reply, ok := rootSession.Fake.WaitFrame(harness.EventTimeout)
		if !ok || !strings.Contains(reply.Content, "sd165-pong") {
			t.Fatalf("system Broker session did not receive the reply: %+v ok=%v", reply, ok)
		}

		systemBroker.Stop(t)
		logDir := filepath.Dir(sdSystemAuditPath)
		logEntries, err := os.ReadDir(logDir)
		if err != nil {
			t.Fatalf("reading %s: %v", logDir, err)
		}
		for _, entry := range logEntries {
			name := entry.Name()
			rotation := name == "audit.log"
			if rest, cut := strings.CutPrefix(name, "audit.log."); cut && rest != "" && !entry.IsDir() {
				rotation = strings.Trim(rest, "0123456789") == ""
			}
			if !rotation {
				t.Fatalf("%s holds unexpected entry %s", logDir, name)
			}
		}
		allowedConfig := map[string]bool{"config.yaml": true, "relays.yaml": true}
		sdCheckOutsideState(t, "/etc/peers", allowedConfig)
		allowedData := map[string]bool{"identity.key": true, "identity.crt": true, "peers.json": true}
		sdCheckOutsideState(t, sdSystemDataDir, allowedData)

		events, raw := sdReadAudit(t, sdSystemAuditPath)
		if len(events) == 0 {
			t.Fatalf("%s holds no audit records", sdSystemAuditPath)
		}
		if !sdHasConfigSet(events, "broker.alias", "sys-renamed") {
			t.Fatalf("%s holds no config_set record for broker.alias sys-renamed:\n%s", sdSystemAuditPath, raw)
		}
		for _, path := range []string{filepath.Join(sdSystemDataDir, "lock"), filepath.Join(sdSystemStateDir, "lock")} {
			if _, err := os.Lstat(path); err == nil {
				t.Fatalf("the system Broker wrote a lock file at %s", path)
			} else if !os.IsNotExist(err) {
				t.Fatalf("stat %s: %v", path, err)
			}
		}
	})

	t.Run("REQ-broker-config-168 system configuration kept", func(t *testing.T) {
		sdClean(t)
		g := func() *user.Group {
			grp, err := user.LookupGroup("peers")
			if err == nil {
				return grp
			}
			if err := exec.Command("groupadd", "--system", "peers").Run(); err != nil {
				t.Fatalf("creating the peers group: %v", err)
			}
			grp, err = user.LookupGroup("peers")
			if err != nil {
				t.Fatalf("looking up the peers group: %v", err)
			}
			return grp
		}()
		gid, err := strconv.Atoi(g.Gid)
		if err != nil {
			t.Fatalf("parsing gid %q: %v", g.Gid, err)
		}
		if err := os.MkdirAll("/etc/peers", 0o755); err != nil {
			t.Fatalf("creating /etc/peers: %v", err)
		}
		if err := os.Chmod("/etc/peers", 0o755); err != nil {
			t.Fatalf("chmod /etc/peers: %v", err)
		}
		if err := os.WriteFile(sdSystemConfig, []byte("broker:\n  alias: sys\n"), 0o600); err != nil {
			t.Fatalf("writing %s: %v", sdSystemConfig, err)
		}
		if err := os.Chown(sdSystemConfig, 0, gid); err != nil {
			t.Fatalf("chown %s: %v", sdSystemConfig, err)
		}
		if err := os.Chmod(sdSystemConfig, 0o660); err != nil {
			t.Fatalf("chmod %s: %v", sdSystemConfig, err)
		}
		dirInfo, err := os.Stat("/etc/peers")
		if err != nil {
			t.Fatalf("stat /etc/peers: %v", err)
		}
		dirMode := dirInfo.Mode().Perm()

		broker := syscontainer.StartSystemBroker(t, "")
		t.Cleanup(func() { broker.Stop(t) })

		uid, gotGID, mode := fileOwnerAndMode(t, sdSystemConfig)
		if uid != 0 || int(gotGID) != gid || mode != 0o660 {
			t.Fatalf("%s is %d:%d with mode %#o, want 0:%d with mode 0660", sdSystemConfig, uid, gotGID, mode, gid)
		}
		afterInfo, err := os.Stat("/etc/peers")
		if err != nil {
			t.Fatalf("stat /etc/peers after start: %v", err)
		}
		if afterInfo.Mode().Perm() != dirMode {
			t.Fatalf("/etc/peers mode changed from %#o to %#o", dirMode, afterInfo.Mode().Perm())
		}
		if sdHasModeRepaired(broker.Stderr.String(), sdSystemConfig) {
			t.Fatalf("the system Broker logged mode_repaired for %s:\n%s", sdSystemConfig, broker.Stderr.String())
		}
	})

	t.Run("REQ-broker-config-174 system name ownership starts empty", func(t *testing.T) {
		sdClean(t)
		sdWriteSystemConfig(t, "broker:\n  alias: sys\n  public: true\n")
		oldExe := syscontainer.ReleaseArtifactPath(sdOldV0161Artifact)
		old := sdStartSystemBinary(t, oldExe)
		sdWaitSystemStatus(t, "the v0.16.1 system Broker answers")

		u1 := syscontainer.NewSession(t, "peer", "builder", syscontainer.WithMCPServer(oldExe, "mcp", "--agent-type", "claude-code"))
		e2eSysWaitRegistered(t, u1)
		if self := e2eSysSelfAddress(t, u1); !strings.HasPrefix(self, "builder@") {
			t.Fatalf("U1's self address is %q, want builder@...", self)
		}
		closeSession(t, u1)
		old.stop(t)

		oldFiles := []string{
			filepath.Join(sdSystemDataDir, "directory.json"),
			filepath.Join(sdSystemDataDir, "name-owners.json"),
		}
		beforeOld := map[string][]byte{}
		for _, path := range oldFiles {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading the old state file %s: %v", path, err)
			}
			beforeOld[path] = data
		}

		broker := syscontainer.StartSystemBroker(t, "")
		t.Cleanup(func() { broker.Stop(t) })
		log := broker.Stderr.String()
		for _, path := range oldFiles {
			found := false
			for _, record := range sdLogRecords(log) {
				if record["event"] != "state_file_ignored" {
					continue
				}
				file, _ := record["file"].(string)
				stateDir, _ := record["state_dir"].(string)
				if (file == filepath.Base(path) || file == path) && stateDir == sdSystemStateDir {
					found = true
				}
			}
			if !found {
				t.Fatalf("the run log has no state_file_ignored warning for %s naming %s:\n%s", path, sdSystemStateDir, log)
			}
		}
		for _, path := range oldFiles {
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading %s after the upgrade: %v", path, err)
			}
			if !bytes.Equal(beforeOld[path], after) {
				t.Fatalf("the old state file %s changed across the upgrade", path)
			}
		}

		const topic = "sd-174"
		u2 := syscontainer.NewSession(t, "other", "builder")
		e2eSysWaitRegistered(t, u2)
		e2eSysJoinTopic(t, u2, topic)
		self2 := e2eSysSelfAddress(t, u2)
		name2, ref2 := sdSplitAddress(self2)
		if name2 != "builder" || ref2 != "" {
			t.Fatalf("U2's address is %q, want builder with no disambiguator", self2)
		}
		u1b := syscontainer.NewSession(t, "peer", "builder")
		e2eSysWaitRegistered(t, u1b)
		e2eSysJoinTopic(t, u1b, topic)
		self1 := e2eSysSelfAddress(t, u1b)
		name1, ref1 := sdSplitAddress(self1)
		if name1 != "builder" || !sdIsHex(ref1) || len(ref1) < 6 || len(ref1) > 12 {
			t.Fatalf("U1's address is %q, want builder with a six to twelve digit disambiguator", self1)
		}

		//rootreq:allow REQ-broker-config-165 the session observes the system Broker that runs as root
		observer := syscontainer.NewSession(t, "root", "sd174-observer")
		e2eSysWaitRegistered(t, observer)
		e2eSysJoinTopic(t, observer, topic)
		entries := sdWaitNamed(t, observer, "builder", 2)
		for _, entry := range entries {
			name, ref := sdSplitAddress(entry.Address)
			if name != "builder" {
				t.Fatalf("listed address %q does not name builder", entry.Address)
			}
			switch entry.Account {
			case "other":
				if ref != "" {
					t.Fatalf("U2's listed address %q carries a disambiguator", entry.Address)
				}
			case "peer":
				if !sdIsHex(ref) || len(ref) < 6 || len(ref) > 12 {
					t.Fatalf("U1's listed address %q carries no valid disambiguator", entry.Address)
				}
			default:
				t.Fatalf("listed builder entry belongs to unexpected account %q", entry.Account)
			}
		}
	})
}
