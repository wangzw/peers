//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	systemFileAgentArtifact = "e2e-fileagent"
	systemFileTopic         = "e2e/files"
)

// stageSystemFileAgent builds the e2e-fileagent test adapter for the container
// and stages it where the container sees it.
func stageSystemFileAgent(t *testing.T) {
	t.Helper()
	bin := harness.BuildPackage(t, "./test/e2e/cmd/e2e-fileagent", "linux", runtime.GOARCH, "e2e", "peers_testenv")
	data, err := os.ReadFile(bin)
	if err != nil {
		t.Fatalf("reading the e2e-fileagent binary: %v", err)
	}
	syscontainer.StageReleaseArtifact(t, systemFileAgentArtifact, data, 0o755)
}

// sysFileAgent is one e2e-fileagent process inside the system container.
type sysFileAgent struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stderr bytes.Buffer

	mu    sync.Mutex
	lines []string
	done  chan struct{}
}

// startSysFileAgent starts e2e-fileagent as account. system selects the system
// Broker on /run/peers/broker.sock; otherwise socket names a user Broker socket.
func startSysFileAgent(t *testing.T, account string, system bool, socket string) *sysFileAgent {
	t.Helper()
	path := syscontainer.ReleaseArtifactPath(systemFileAgentArtifact)
	var args []string
	if system {
		args = append(args, "--system")
	} else if socket != "" {
		args = append(args, "--socket", socket)
	}
	cmd := syscontainer.Command(account, nil, path, args...)
	stdinReader, stdinWriter, err := os.Pipe()
	if err != nil {
		t.Fatalf("e2e-fileagent stdin pipe: %v", err)
	}
	cmd.Stdin = stdinReader
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("e2e-fileagent stdout pipe: %v", err)
	}
	fa := &sysFileAgent{t: t, cmd: cmd, stdin: stdinWriter, done: make(chan struct{})}
	cmd.Stderr = &fa.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting e2e-fileagent as %s: %v", account, err)
	}
	_ = stdinReader.Close()
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 64<<10), 32<<20)
		for scanner.Scan() {
			line := scanner.Text()
			fa.mu.Lock()
			fa.lines = append(fa.lines, line)
			fa.mu.Unlock()
		}
	}()
	go func() {
		_ = cmd.Wait()
		close(fa.done)
	}()
	t.Cleanup(func() {
		_ = stdinWriter.Close()
		select {
		case <-fa.done:
		case <-time.After(5 * time.Second):
			_ = procsig.SendSignal(cmd.Process.Pid, syscall.SIGKILL)
			select {
			case <-fa.done:
			case <-time.After(5 * time.Second):
				t.Errorf("e2e-fileagent as %s did not exit", account)
			}
		}
		if t.Failed() && fa.stderr.Len() > 0 {
			t.Logf("e2e-fileagent %s stderr:\n%s", account, fa.stderr.String())
		}
	})
	return fa
}

func (fa *sysFileAgent) Send(command map[string]any) {
	fa.t.Helper()
	data, err := json.Marshal(command)
	if err != nil {
		fa.t.Fatalf("encoding e2e-fileagent command: %v", err)
	}
	if _, err := fa.stdin.Write(append(data, '\n')); err != nil {
		fa.t.Fatalf("writing e2e-fileagent command: %v", err)
	}
}

func (fa *sysFileAgent) Mark() int {
	fa.mu.Lock()
	defer fa.mu.Unlock()
	return len(fa.lines)
}

func (fa *sysFileAgent) Lines() []string {
	fa.mu.Lock()
	defer fa.mu.Unlock()
	return append([]string(nil), fa.lines...)
}

func (fa *sysFileAgent) WaitEvent(from int, bound time.Duration, what string, match func(map[string]any) bool) map[string]any {
	fa.t.Helper()
	deadline := time.Now().Add(bound)
	for {
		lines := fa.Lines()
		if from > len(lines) {
			from = 0
		}
		for _, line := range lines[from:] {
			var event map[string]any
			if json.Unmarshal([]byte(line), &event) != nil {
				continue
			}
			if match(event) {
				return event
			}
		}
		if !time.Now().Before(deadline) {
			fa.t.Fatalf("%s: no matching event within %s; lines from %d: %v", what, bound, from, lines[min(from, len(lines)):])
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func sysEventString(ev map[string]any, key string) string {
	v, _ := ev[key].(string)
	return v
}

func sysEventBool(ev map[string]any, key string) bool {
	v, _ := ev[key].(bool)
	return v
}

func (fa *sysFileAgent) Register(key, name string, topics ...string) map[string]any {
	fa.t.Helper()
	from := fa.Mark()
	cmd := map[string]any{"cmd": "register", "agent": key, "name": name}
	if len(topics) > 0 {
		cmd["topics"] = topics
	}
	fa.Send(cmd)
	return fa.WaitEvent(from, 20*time.Second, "registered "+key, func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "registered" && sysEventString(ev, "agent") == key
	})
}

// sysAuditEvent is one event of the root audit JSON document.
type sysAuditEvent struct {
	Time    string `json:"time"`
	Event   string `json:"event"`
	Actor   string `json:"actor,omitempty"`
	Account string `json:"account,omitempty"`
	Count   uint64 `json:"count,omitempty"`
	Detail  string `json:"detail,omitempty"`
	Peer    *struct {
		Alias       string `json:"alias"`
		Fingerprint string `json:"fingerprint"`
	} `json:"peer,omitempty"`
	Target *struct {
		Address string `json:"address"`
		Account string `json:"account"`
	} `json:"target,omitempty"`
}

func sysAuditEvents(t *testing.T) []sysAuditEvent {
	t.Helper()
	res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "audit", "--json")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker audit --json: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	var doc struct {
		Events []sysAuditEvent `json:"events"`
	}
	if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
		t.Fatalf("decoding audit --json: %v\n%s", err, res.Stdout)
	}
	return doc.Events
}

// sysIdentityFingerprint returns the fingerprint of the identity certificate at
// path.
func sysIdentityFingerprint(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		t.Fatalf("%s is not a certificate PEM", path)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

// sysWaitAgentVisible waits until observer lists an agent named name in topic.
func sysWaitAgentVisible(t *testing.T, observer *syscontainer.Session, topic, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "agent "+name+" is visible to "+observer.Account, func(deadline time.Time) (bool, string) {
		out, state := e2eSysListAgentsPoll(t, deadline, observer, map[string]any{"topic": topic})
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if fileSendAgentName(agent.Address) == name {
				return true, ""
			}
		}
		return false, name + " is not listed"
	})
}

// TestREQFileTransfer028_OtherAccountTransfer checks that an e2e-fileagent of
// another account that knows the offer id of an accepted transfer opens a
// transfer for it and is refused with no byte, with a file_transfer_refused
// record.
func TestREQFileTransfer028_OtherAccountTransfer(t *testing.T) {
	if !syscontainer.InContainer() {
		stageSystemFileAgent(t)
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
	peerAgent := startSysFileAgent(t, "peer", true, "")
	alpha := peerAgent.Register("alpha", "alpha", systemFileTopic)
	beta := peerAgent.Register("beta", "beta", systemFileTopic)

	const offerID = "28282828-2828-4828-8828-282828282828"
	from := peerAgent.Mark()
	peerAgent.Send(map[string]any{
		"cmd": "offer", "agent": "alpha", "to": sysEventString(beta, "unique_address"),
		"offer_id": offerID, "file_name": "accepted.bin", "size": 1 << 20,
		"sha256": strings.Repeat("0", 64), "delivery": "channel",
		"media_type": "application/octet-stream",
	})
	peerAgent.WaitEvent(from, 20*time.Second, "offer sent", func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "offer_sent" && sysEventString(ev, "offer_id") == offerID && sysEventBool(ev, "ok")
	})
	peerAgent.WaitEvent(from, 20*time.Second, "offer at beta", func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "offer" && sysEventString(ev, "offer_id") == offerID && sysEventString(ev, "agent") == "beta"
	})
	acceptFrom := peerAgent.Mark()
	peerAgent.Send(map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offerID, "plan": "no_open"})
	peerAgent.WaitEvent(acceptFrom, 20*time.Second, "accept sent", func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "accept_sent" && sysEventString(ev, "offer_id") == offerID && sysEventBool(ev, "ok")
	})

	otherAgent := startSysFileAgent(t, "other", true, "")
	gamma := otherAgent.Register("gamma", "gamma", systemFileTopic)
	openFrom := otherAgent.Mark()
	otherAgent.Send(map[string]any{
		"cmd": "open_transfer", "agent": "gamma", "offer_id": offerID,
		"peer": sysEventString(alpha, "unique_address"),
	})
	opened := otherAgent.WaitEvent(openFrom, 20*time.Second, "open_transfer_result", func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "open_transfer_result" && sysEventString(ev, "offer_id") == offerID
	})
	if sysEventBool(opened, "ok") {
		t.Fatalf("the other account's transfer was opened: %v", opened)
	}
	if code := sysEventString(opened, "code"); code != "refused" {
		t.Fatalf("open_transfer_result code = %q, want refused: %v", code, opened)
	}

	var found bool
	for _, ev := range sysAuditEvents(t) {
		if ev.Event != "file_transfer_refused" || ev.Account != "other" {
			continue
		}
		if ev.Target == nil || ev.Target.Address != sysEventString(gamma, "unique_address") {
			continue
		}
		if !strings.Contains(ev.Detail, offerID) {
			t.Fatalf("audit detail %q does not name the refused offer %s", ev.Detail, offerID)
		}
		found = true
	}
	if !found {
		t.Fatal("the audit log holds no file_transfer_refused record for the other account's transfer")
	}
}

// TestREQFileTransfer066_ReportScope checks that the system Broker records a
// reported file_content_mismatch only for an accepted incoming offer of an agent
// of the reporting account, once per offer, and takes the peer from its offer
// record.
func TestREQFileTransfer066_ReportScope(t *testing.T) {
	if !syscontainer.InContainer() {
		stageSystemFileAgent(t)
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
	syscontainer.StartUserBroker(t, "peer", "--listen", ":17444")

	// The system Broker's config file is writable only by root, so a root system
	// session creates the pairing key that the user Broker uses to pair.
	pairer := syscontainer.NewSession(t, "root", "pairer")
	e2eSysWaitRegistered(t, pairer)
	e2eSysJoinTopic(t, pairer, systemFileTopic)
	text, isError := pairer.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key on the system Broker: %s", text)
	}
	var key struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal([]byte(text), &key); err != nil || key.Key == "" {
		t.Fatalf("decoding create_pairing_key %q: %v", text, err)
	}
	userop := syscontainer.NewSession(t, "peer", "userop")
	e2eSysWaitRegistered(t, userop)
	e2eSysJoinTopic(t, userop, systemFileTopic)
	if text, isError := userop.Call(t, "connect_broker", map[string]any{
		"address": "127.0.0.1:17443", "key": key.Key,
	}); isError {
		t.Fatalf("connect_broker on the user Broker: %s", text)
	}

	reporter := startSysFileAgent(t, "other", true, "")
	beta := reporter.Register("beta", "beta", systemFileTopic)
	sender := startSysFileAgent(t, "peer", false, syscontainer.UserSocketPath(t, "peer"))
	sender.Register("alpha", "alpha", systemFileTopic)

	sysWaitAgentVisible(t, pairer, systemFileTopic, "alpha")
	sysWaitAgentVisible(t, userop, systemFileTopic, "beta")

	const offerID = "66666666-6666-4666-8666-666666666666"
	from := sender.Mark()
	sender.Send(map[string]any{
		"cmd": "offer", "agent": "alpha", "to": sysEventString(beta, "unique_address"),
		"offer_id": offerID, "file_name": "linked.bin", "size": 1 << 20,
		"sha256": strings.Repeat("0", 64), "delivery": "channel",
		"media_type": "application/octet-stream",
	})
	sender.WaitEvent(from, 20*time.Second, "offer sent", func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "offer_sent" && sysEventString(ev, "offer_id") == offerID && sysEventBool(ev, "ok")
	})
	reporter.WaitEvent(0, 20*time.Second, "offer at beta", func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "offer" && sysEventString(ev, "offer_id") == offerID && sysEventString(ev, "agent") == "beta"
	})
	acceptFrom := reporter.Mark()
	reporter.Send(map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offerID, "plan": "no_open"})
	reporter.WaitEvent(acceptFrom, 20*time.Second, "accept sent", func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "accept_sent" && sysEventString(ev, "offer_id") == offerID && sysEventBool(ev, "ok")
	})
	sender.WaitEvent(from, 20*time.Second, "accept delivered to sender", func(ev map[string]any) bool {
		return sysEventString(ev, "event") == "accepted" && sysEventString(ev, "offer_id") == offerID
	})

	report := func(fa *sysFileAgent, agent, kind, offer, reportAgentID string) map[string]any {
		t.Helper()
		mark := fa.Mark()
		cmd := map[string]any{"cmd": "report_event", "agent": agent, "kind": kind, "offer_id": offer}
		if reportAgentID != "" {
			cmd["report_agent_id"] = reportAgentID
		}
		fa.Send(cmd)
		return fa.WaitEvent(mark, 20*time.Second, "event_reported", func(ev map[string]any) bool {
			return sysEventString(ev, "event") == "event_reported" && sysEventString(ev, "offer_id") == offer
		})
	}

	// Another account's adapter names beta's agent id: refused and no record.
	peerSystem := startSysFileAgent(t, "peer", true, "")
	peerSystem.Register("zeta", "zeta", systemFileTopic)
	ev := report(peerSystem, "zeta", "file_content_mismatch", offerID, sysEventString(beta, "agent_id"))
	if sysEventBool(ev, "ok") {
		t.Fatalf("a report for another account's agent was accepted: %v", ev)
	}
	// beta names an offer the Broker never carried: refused and no record.
	ev = report(reporter, "beta", "file_content_mismatch", "11111111-1111-4111-8111-111111111111", "")
	if sysEventBool(ev, "ok") {
		t.Fatalf("a report for an offer the Broker never carried was accepted: %v", ev)
	}
	// beta reports the accepted offer twice: only the first is recorded.
	ev = report(reporter, "beta", "file_content_mismatch", offerID, "")
	if !sysEventBool(ev, "ok") {
		t.Fatalf("the first report for the accepted offer failed: %v", ev)
	}
	ev = report(reporter, "beta", "file_content_mismatch", offerID, "")
	if sysEventBool(ev, "ok") {
		t.Fatalf("the second report for the accepted offer was accepted: %v", ev)
	}

	userFP := sysIdentityFingerprint(t, "/home/peer/.peers/identity.crt")
	var records []sysAuditEvent
	for _, ev := range sysAuditEvents(t) {
		if ev.Event == "file_content_mismatch" {
			records = append(records, ev)
		}
	}
	if len(records) != 1 {
		t.Fatalf("the audit log holds %d file_content_mismatch records, want exactly 1: %+v", len(records), records)
	}
	if records[0].Peer == nil || records[0].Peer.Fingerprint != userFP {
		t.Fatalf("the record's peer is %+v, want the user Broker %s that made the offer", records[0].Peer, userFP)
	}
}
