//go:build e2e

package e2e

import (
	"crypto/rand"
	"fmt"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// cxNewThread returns a canonical UUID for one simulated Codex session. Each
// session needs its own thread, because the thread is the agent's stable
// identity: two sessions on one Broker with the same thread are one agent.
func cxNewThread(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("generating a Codex thread id: %v", err)
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// cxHost starts a local node with a running Broker and returns it.
func cxHost(t *testing.T, name string) *harness.Node {
	t.Helper()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: name})
	registrationStartBroker(t, host, harness.ConfigYAML("broker:\n  listen: "+yamlString(host.FreeAddr(t))))
	return host
}

// cxWorkdir creates a plain workspace whose base name is name, so a Codex agent
// started in it is named from that base and joins no default topic.
func cxWorkdir(t *testing.T, name string) string {
	t.Helper()
	workdir, err := node.PlainWorkspace(filepath.Join(t.TempDir(), name))
	if err != nil {
		t.Fatalf("creating the workspace %q: %v", name, err)
	}
	return workdir
}

// cxGitWorkspace creates a git workspace whose base name is name and whose
// origin selects the default topic, so a Codex session and a Claude Code
// session in it share that topic.
func cxGitWorkspace(t *testing.T, name, origin string) string {
	t.Helper()
	workdir, err := node.GitWorkspace(filepath.Join(t.TempDir(), name), origin, registrationGitEnv(t))
	if err != nil {
		t.Fatalf("creating the git workspace %q: %v", name, err)
	}
	return workdir
}

// cxSender starts a registered Claude Code session joined to topic.
func cxSender(t *testing.T, host *harness.Node, name, topic string) *harness.Session {
	t.Helper()
	s := registrationSession(t, host, name, arPlain(t))
	registrationWaitRegistered(t, s, name)
	registrationJoin(t, s, topic)
	return s
}

// cxCodex is one simulated Codex session and the fake codex program behind it.
type cxCodex struct {
	s      *harness.Session
	fake   *harness.FakeCodex
	thread string
}

// cxStartCodex starts a Codex session in workdir with the fake codex staged on
// its PATH. It does not make a tool call, so the session is not yet registered.
func cxStartCodex(t *testing.T, host *harness.Node, workdir, logName string) *cxCodex {
	t.Helper()
	fake := harness.StartFakeCodex(t, t.TempDir())
	thread := cxNewThread(t)
	s := host.StartSession(t, harness.SessionSpec{
		Name:     logName,
		StartMCP: true,
		Workdir:  workdir,
		Codex:    &node.CodexSpec{ThreadID: thread, Env: fake.Env()},
	})
	return &cxCodex{s: s, fake: fake, thread: thread}
}

// cxWaitCodex waits until observer lists an agent named name and returns it.
func cxWaitCodex(t *testing.T, observer *harness.Session, name string) mcpserver.AgentOut {
	t.Helper()
	var entry mcpserver.AgentOut
	registrationEventually(t, harness.ListAgentsWaitBound, "the Codex agent "+name+" is listed", func(deadline time.Time) (bool, string) {
		out, state := registrationListAgentsInWait(t, observer, deadline, nil)
		if state != "" {
			return false, state
		}
		found, ok := registrationFindAgent(out, name)
		if !ok {
			return false, name + " is not listed"
		}
		entry = found
		return true, ""
	})
	return entry
}

// cxWaitCodexAbsent waits until observer no longer lists an agent named name.
func cxWaitCodexAbsent(t *testing.T, observer *harness.Session, name string) {
	t.Helper()
	registrationEventually(t, harness.EventTimeout, "the Codex agent "+name+" is gone from the list", func(deadline time.Time) (bool, string) {
		out, state := registrationListAgentsInWait(t, observer, deadline, nil)
		if state != "" {
			return false, state
		}
		if _, ok := registrationFindAgent(out, name); ok {
			return false, name + " is still listed"
		}
		return true, ""
	})
}

// cxSelfName returns the name part of the session's own address, from a
// list_agents call that registers the session.
func cxSelfName(t *testing.T, s *harness.Session) string {
	t.Helper()
	r := s.Call(t, "list_agents", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_agents: %v", err)
	}
	return registrationAddressName(out.Self)
}

// cxSenderAlias returns the alias part of the sender's own address.
func cxSenderAlias(t *testing.T, s *harness.Session) string {
	t.Helper()
	r := s.Call(t, "list_agents", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_agents: %v", err)
	}
	return registrationAlias(t, out.Self)
}

// cxEnvelopeBody returns the text between the envelope's opening line and its
// closing tag.
func cxEnvelopeBody(t *testing.T, message string) string {
	t.Helper()
	open := strings.IndexByte(message, '\n')
	closeTag := "\n</cross-session-message>"
	end := strings.LastIndex(message, closeTag)
	if open < 0 || end < 0 || end < open {
		t.Fatalf("the recorded message is not an envelope: %.160q", message)
	}
	return message[open+1 : end]
}

// cxEnvelopeFromName returns the from-name of the recorded envelope.
func cxEnvelopeFromName(t *testing.T, message string) string {
	t.Helper()
	const prefix = `<cross-session-message from-name="`
	if !strings.HasPrefix(message, prefix) {
		t.Fatalf("the recorded message does not start with the envelope: %.160q", message)
	}
	rest := strings.TrimPrefix(message, prefix)
	end := strings.IndexByte(rest, '"')
	if end < 0 {
		t.Fatalf("the recorded envelope has no closing quote in from-name: %.160q", message)
	}
	return rest[:end]
}

// cxQueueMessages returns the --message argument of every recorded queue call.
func cxQueueMessages(t *testing.T, fake *harness.FakeCodex) []string {
	t.Helper()
	var out []string
	for _, inv := range fake.QueueInvocations(t) {
		if msg, ok := inv.ArgValue("--message"); ok {
			out = append(out, msg)
		}
	}
	return out
}

// TestCodexAgentType covers the requirements whose scenarios share one Broker.
// Each subtest uses its own topic or default-topic workspace and its own thread,
// so one subtest's agents never stand in for another's.
func TestCodexAgentType(t *testing.T) {
	t.Parallel()
	host := cxHost(t, "codex-agent-type")

	t.Run("REQ-agent-messaging-108 registers on the first tool call", func(t *testing.T) {
		workdir := cxGitWorkspace(t, "cx108", "https://github.com/example/cx108")
		sender := registrationSession(t, host, "observer108", workdir)
		registrationWaitRegistered(t, sender, "observer108")

		codex := cxStartCodex(t, host, workdir, "cx108")
		// The first call is get_config, which does not need the agent identity;
		// the registration opens from it and the session joins the workspace's
		// default topic, so the other agent's next list contains it.
		codex.s.Call(t, "get_config", nil).MustOK(t)
		cxWaitCodex(t, sender, "cx108")
	})

	t.Run("REQ-agent-messaging-109 invisible before the first call", func(t *testing.T) {
		workdir := cxGitWorkspace(t, "cx109", "https://github.com/example/cx109")
		sender := registrationSession(t, host, "observer109", workdir)
		registrationWaitRegistered(t, sender, "observer109")
		alias := cxSenderAlias(t, sender)

		codex := cxStartCodex(t, host, workdir, "cx109")
		// The MCP process has completed its handshake and made no tool call, so
		// the observer's list does not contain the agent.
		out, state := registrationListAgents(t, sender, nil)
		if state != "" {
			t.Fatalf("listing the agents: %s", state)
		}
		if _, ok := registrationFindAgent(out, "cx109"); ok {
			t.Fatal("the Codex agent is listed before its first tool call")
		}
		// No tool call yet: the address the agent would register under does not
		// exist.
		r := sender.Call(t, "send_message", map[string]any{"to": "cx109@" + alias, "message": "before"})
		if !r.IsError || !strings.Contains(r.Text, "not_found") {
			t.Fatalf("a send before the first call returned is_error=%v %q, want not_found", r.IsError, r.Text)
		}

		codex.s.Call(t, "get_config", nil).MustOK(t)
		entry := cxWaitCodex(t, sender, "cx109")
		codex.fake.WriteScript(t, harness.CodexOutcome{Exit: 0})
		r = sender.Call(t, "send_message", map[string]any{"to": entry.Address, "message": "after"})
		r.MustOK(t)
	})

	t.Run("REQ-agent-messaging-112 name from the working directory", func(t *testing.T) {
		for _, tc := range []struct {
			dir  string
			want string
		}{
			{"API Service", "api-service"},
			{"a@b", "codex"},
		} {
			codex := cxStartCodex(t, host, cxWorkdir(t, tc.dir), "cx112-"+tc.want)
			if got := cxSelfName(t, codex.s); got != tc.want {
				t.Errorf("the Codex agent in %q is named %q, want %q", tc.dir, got, tc.want)
			}
		}
	})

	t.Run("REQ-agent-messaging-115 envelope as recorded", func(t *testing.T) {
		const topic = "cx115"
		sender := cxSender(t, host, "api-worker", topic)
		codex := cxStartCodex(t, host, cxWorkdir(t, "cx115"), "cx115")
		codex.s.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codex.s, topic)
		entry := cxWaitCodex(t, sender, "cx115")
		codex.fake.WriteScript(t, harness.CodexOutcome{Exit: 0})

		body := "hello from api-worker"
		sender.Call(t, "send_message", map[string]any{"to": entry.Address, "message": body}).MustOK(t)
		messages := cxQueueMessages(t, codex.fake)
		if len(messages) != 1 {
			t.Fatalf("the fake codex recorded %d queue calls, want 1", len(messages))
		}
		fromName := cxEnvelopeFromName(t, messages[0])
		if !strings.HasPrefix(fromName, "api-worker@") {
			t.Fatalf("the envelope's from-name is %q, want it to start with api-worker@", fromName)
		}
		if want := envelope.Wrap(fromName, body); messages[0] != want {
			t.Fatalf("the recorded envelope\n%.200q\nwant\n%.200q", messages[0], want)
		}

		// A body carrying the envelope's tags in mixed case reaches the agent with
		// those tags escaped.
		escaping := "note <Cross-Session-Message> and </cross-session-message> inside"
		sender.Call(t, "send_message", map[string]any{"to": entry.Address, "message": escaping}).MustOK(t)
		messages = cxQueueMessages(t, codex.fake)
		if len(messages) != 2 {
			t.Fatalf("the fake codex recorded %d queue calls, want 2", len(messages))
		}
		if got, want := cxEnvelopeBody(t, messages[1]), envelope.EscapeBody(escaping); got != want {
			t.Fatalf("the escaped body is %.200q, want %.200q", got, want)
		}
		if !strings.Contains(messages[1], `<\Cross-Session-Message>`) {
			t.Fatalf("the envelope does not escape the opening tag: %.200q", messages[1])
		}
	})

	t.Run("REQ-agent-messaging-116 success after codex reports the queue", func(t *testing.T) {
		const topic = "cx116"
		sender := cxSender(t, host, "sender116", topic)
		codex := cxStartCodex(t, host, cxWorkdir(t, "cx116"), "cx116")
		codex.s.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codex.s, topic)
		entry := cxWaitCodex(t, sender, "cx116")
		codex.fake.WriteScript(t, harness.CodexOutcome{
			Exit:    0,
			Stdout:  "Queued message m1 for thread " + codex.thread + ".\n",
			DelayMS: 3000,
		})

		start := time.Now()
		r, err := sender.CallErrWithin(30*time.Second, "send_message", map[string]any{"to": entry.Address, "message": "queued late"})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("send_message: %v", err)
		}
		r.MustOK(t)
		if elapsed < 2900*time.Millisecond {
			t.Fatalf("the send returned after %s, before codex reported the queue", elapsed)
		}
	})

	t.Run("REQ-agent-messaging-117 not delivered", func(t *testing.T) {
		const topic = "cx117"
		sender := cxSender(t, host, "sender117", topic)
		old := adSetSendTimeout(t, sender, "10s")
		defer adSetSendTimeout(t, sender, old)

		// A Codex home other than the session's: the fake reports the missing
		// thread, which the adapter maps to a not-delivered result. The outcome
		// repeats, so a Broker retry meets the same failure.
		fake := harness.StartFakeCodex(t, t.TempDir())
		thread := cxNewThread(t)
		env := fake.Env()
		env["CODEX_HOME"] = t.TempDir()
		codex := host.StartSession(t, harness.SessionSpec{
			Name: "cx117a", StartMCP: true, Workdir: cxWorkdir(t, "cx117a"),
			Codex: &node.CodexSpec{ThreadID: thread, Env: env},
		})
		codex.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codex, topic)
		entry := cxWaitCodex(t, sender, "cx117a")
		fake.WriteScript(t, harness.CodexOutcome{
			Exit:   1,
			Stderr: "failed to queue session message: no rollout found for thread id " + thread + " (code -32603)\n",
		})
		start := time.Now()
		r, err := sender.CallErrWithin(20*time.Second, "send_message", map[string]any{"to": entry.Address, "message": "missing"})
		if err != nil {
			t.Fatalf("send_message: %v", err)
		}
		if !r.HasPrefix("Not sent") {
			t.Fatalf("the missing-thread result is %q, want it to start with Not sent", r.Text)
		}
		if elapsed := time.Since(start); elapsed > 10*time.Second+srSendMargin {
			t.Fatalf("the send returned after %s, want within the 10s limit plus margin", elapsed)
		}

		// With no codex on the MCP process's PATH the start itself fails, which is
		// also not delivered.
		fake2 := harness.StartFakeCodex(t, t.TempDir())
		env2 := fake2.Env()
		env2["PATH"] = t.TempDir()
		codex2 := host.StartSession(t, harness.SessionSpec{
			Name: "cx117b", StartMCP: true, Workdir: cxWorkdir(t, "cx117b"),
			Codex: &node.CodexSpec{ThreadID: cxNewThread(t), Env: env2},
		})
		codex2.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codex2, topic)
		entry2 := cxWaitCodex(t, sender, "cx117b")
		r, err = sender.CallErrWithin(20*time.Second, "send_message", map[string]any{"to": entry2.Address, "message": "no codex"})
		if err != nil {
			t.Fatalf("send_message: %v", err)
		}
		if !r.HasPrefix("Not sent") {
			t.Fatalf("the missing-codex result is %q, want it to start with Not sent", r.Text)
		}
		if got := len(fake2.QueueInvocations(t)); got != 0 {
			t.Fatalf("the fake codex ran %d times without being on PATH", got)
		}
	})

	t.Run("REQ-agent-messaging-118 message size limit", func(t *testing.T) {
		const topic = "cx118"
		sender := cxSender(t, host, "sender118", topic)
		codex := cxStartCodex(t, host, cxWorkdir(t, "cx118"), "cx118")
		codex.s.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codex.s, topic)
		entry := cxWaitCodex(t, sender, "cx118")
		codex.fake.WriteScript(t, harness.CodexOutcome{Exit: 0}, harness.CodexOutcome{Exit: 0})

		// Learn the delivery's from-name from one small send.
		sender.Call(t, "send_message", map[string]any{"to": entry.Address, "message": "probe"}).MustOK(t)
		messages := cxQueueMessages(t, codex.fake)
		if len(messages) != 1 {
			t.Fatalf("the fake codex recorded %d queue calls, want 1", len(messages))
		}
		fromName := cxEnvelopeFromName(t, messages[0])
		fixed := len(envelope.Wrap(fromName, ""))

		deliverable := strings.Repeat("a", 131071-fixed)
		if got := len(envelope.Wrap(fromName, deliverable)); got != 131071 {
			t.Fatalf("the deliverable envelope is %d bytes, want 131071", got)
		}
		sender.Call(t, "send_message", map[string]any{"to": entry.Address, "message": deliverable}).MustOK(t)

		tooLong := strings.Repeat("a", 131072-fixed)
		if got := len(envelope.Wrap(fromName, tooLong)); got != 131072 {
			t.Fatalf("the oversized envelope is %d bytes, want 131072", got)
		}
		before := len(codex.fake.QueueInvocations(t))
		r := sender.Call(t, "send_message", map[string]any{"to": entry.Address, "message": tooLong})
		if !r.HasPrefix("Not sent") {
			t.Fatalf("the oversized result is %q, want it to start with Not sent", r.Text)
		}
		if after := len(codex.fake.QueueInvocations(t)); after != before {
			t.Fatalf("codex ran %d more times for an oversized message, want none", after-before)
		}
	})

	t.Run("REQ-agent-messaging-119 uncertain delivery", func(t *testing.T) {
		const topic = "cx119"
		sender := cxSender(t, host, "sender119", topic)
		old := adSetSendTimeout(t, sender, "3s")
		defer adSetSendTimeout(t, sender, old)

		codex := cxStartCodex(t, host, cxWorkdir(t, "cx119"), "cx119")
		codex.s.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codex.s, topic)
		entry := cxWaitCodex(t, sender, "cx119")
		codex.fake.WriteScript(t,
			harness.CodexOutcome{Exit: 1, Stderr: "unexpected failure\n"},
			harness.CodexOutcome{Exit: 0, DelayMS: 10000},
		)

		r := sender.Call(t, "send_message", map[string]any{"to": entry.Address, "message": "other error"})
		if !r.HasPrefix("Delivery unknown") {
			t.Fatalf("the other-error result is %q, want it to start with Delivery unknown", r.Text)
		}

		start := time.Now()
		r, err := sender.CallErrWithin(20*time.Second, "send_message", map[string]any{"to": entry.Address, "message": "runs past the limit"})
		if err != nil {
			t.Fatalf("send_message: %v", err)
		}
		if !r.HasPrefix("Delivery unknown") {
			t.Fatalf("the time-limit result is %q, want it to start with Delivery unknown", r.Text)
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second+srSendMargin {
			t.Fatalf("the send returned after %s, past the 3s limit plus margin", elapsed)
		}
	})

	t.Run("REQ-agent-messaging-120 codex home", func(t *testing.T) {
		const topic = "cx120"
		sender := cxSender(t, host, "sender120", topic)

		setHome := t.TempDir()
		fakeA := harness.StartFakeCodex(t, t.TempDir())
		envA := fakeA.Env()
		envA["CODEX_HOME"] = setHome
		codexA := host.StartSession(t, harness.SessionSpec{
			Name: "cx120a", StartMCP: true, Workdir: cxWorkdir(t, "cx120a"),
			Codex: &node.CodexSpec{ThreadID: cxNewThread(t), Env: envA},
		})
		codexA.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codexA, topic)
		entryA := cxWaitCodex(t, sender, "cx120a")
		fakeA.WriteScript(t, harness.CodexOutcome{Exit: 0})
		sender.Call(t, "send_message", map[string]any{"to": entryA.Address, "message": "with home"}).MustOK(t)
		if got := cxOnlyCodexHome(t, fakeA); got != setHome {
			t.Fatalf("the recorded CODEX_HOME is %q, want %q", got, setHome)
		}

		fakeB := harness.StartFakeCodex(t, t.TempDir())
		codexB := host.StartSession(t, harness.SessionSpec{
			Name: "cx120b", StartMCP: true, Workdir: cxWorkdir(t, "cx120b"),
			Codex: &node.CodexSpec{ThreadID: cxNewThread(t), Env: fakeB.Env()},
		})
		codexB.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codexB, topic)
		entryB := cxWaitCodex(t, sender, "cx120b")
		fakeB.WriteScript(t, harness.CodexOutcome{Exit: 0})
		sender.Call(t, "send_message", map[string]any{"to": entryB.Address, "message": "no home"}).MustOK(t)
		if got := cxOnlyCodexHome(t, fakeB); got != "" {
			t.Fatalf("the recorded CODEX_HOME is %q, want it empty", got)
		}
	})

	t.Run("REQ-agent-messaging-121 agent removed when the process ends", func(t *testing.T) {
		const topic = "cx121"
		sender := cxSender(t, host, "sender121", topic)
		codex := cxStartCodex(t, host, cxWorkdir(t, "cx121"), "cx121")
		codex.s.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codex.s, topic)
		cxWaitCodex(t, sender, "cx121")

		codex.s.StopMCP(t, syscall.SIGINT)
		cxWaitCodexAbsent(t, sender, "cx121")
	})

	t.Run("REQ-agent-messaging-123 accepted value and delivery", func(t *testing.T) {
		const topic = "cx123"
		sender := cxSender(t, host, "sender123", topic)
		codex := cxStartCodex(t, host, cxWorkdir(t, "cx123"), "cx123")
		// The session runs peers mcp --agent-type codex; its first tool call
		// registers it and the sender lists it in a shared topic.
		codex.s.Call(t, "list_agents", nil).MustOK(t)
		registrationJoin(t, codex.s, topic)
		entry := cxWaitCodex(t, sender, "cx123")

		codex.fake.WriteScript(t, harness.CodexOutcome{Exit: 0})
		sender.Call(t, "send_message", map[string]any{"to": entry.Address, "message": "hello codex"}).MustOK(t)
		if got := len(cxQueueMessages(t, codex.fake)); got != 1 {
			t.Fatalf("the fake codex recorded %d queue calls, want 1", got)
		}
	})
}

// TestCodexRegistrationFirstCallNoBroker covers REQ-agent-messaging-110 with its
// own Broker, because the scenario stops it.
func TestCodexRegistrationFirstCallNoBroker(t *testing.T) {
	t.Parallel()
	host := cxHost(t, "codex-first-call")
	const topic = "cx110"
	sender := cxSender(t, host, "sender110", topic)

	t.Run("REQ-agent-messaging-110 the first call waits for registration", func(t *testing.T) {
		codex := cxStartCodex(t, host, cxWorkdir(t, "cx110"), "cx110")
		// The first call is the one that opens the registration, so it must
		// succeed on its own: a wait that retried an error result would hide a
		// product that answers the first call before the registration completes.
		r := codex.s.Call(t, "list_agents", nil)
		r.MustOK(t)
		out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
		if err != nil {
			t.Fatalf("decoding list_agents: %v", err)
		}
		if got := registrationAddressName(out.Self); got != "cx110" {
			t.Fatalf("self_address is %q, want the name part cx110", out.Self)
		}
		if !strings.Contains(out.Self, "@") {
			t.Fatalf("self_address is %q, want a display address", out.Self)
		}
		if out.SelfUniqueAddress == "" {
			t.Fatal("the list result carries no self_unique_address")
		}
		registrationJoin(t, codex.s, topic)
		cxWaitCodex(t, sender, "cx110")
	})

	t.Run("REQ-agent-messaging-110 no Broker", func(t *testing.T) {
		if code := host.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("the Broker exited with %d on SIGTERM, want 0", code)
		}
		codex := cxStartCodex(t, host, cxWorkdir(t, "cx110-no-broker"), "cx110-no-broker")
		r, err := codex.s.CallErrWithin(30*time.Second, "list_agents", nil)
		if err != nil {
			t.Fatalf("list_agents: %v", err)
		}
		if !r.IsError {
			t.Fatalf("list_agents without a Broker succeeded: %q", r.Text)
		}
		for _, want := range []string{"no Broker is available", "peers-broker install"} {
			if !strings.Contains(r.Text, want) {
				t.Errorf("the no-Broker error %q does not name %q", r.Text, want)
			}
		}
	})
}

// cxOnlyCodexHome returns the CODEX_HOME of the one recorded queue call.
func cxOnlyCodexHome(t *testing.T, fake *harness.FakeCodex) string {
	t.Helper()
	queue := fake.QueueInvocations(t)
	if len(queue) != 1 {
		t.Fatalf("the fake codex recorded %d queue calls, want 1", len(queue))
	}
	return queue[0].CodexHome
}
