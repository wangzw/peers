//go:build realagent

package realagent

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/realagent/driver"
)

// claudeBin is where claude.Dockerfile installs the program.
const claudeBin = "/usr/local/bin/claude"

// claudeReadyMarker is text the Claude Code TUI shows once it accepts input:
// the footer's permission-mode hint. The first-run screens (theme, security
// notes, workspace trust, custom key approval) replace it until they are
// answered, so waiting for it also proves no dialog is open.
const claudeReadyMarker = "auto mode on"

// claudeOptions changes how the harness configures the session.
type claudeOptions struct {
	// peerMCP registers `peers mcp --agent-type claude-code` as the `peer`
	// server in the session's user-scope configuration.
	peerMCP bool
	// broker starts the account's Broker in the container, which the peers MCP
	// server registers with.
	broker bool
	// relay starts the scenario's relay and gives the account's Broker a relay
	// entry, so the Broker pairs through it as the lifecycle scenario needs.
	relay bool
	// env adds environment variables to the session's Claude Code process.
	env map[string]string
	// topics are declared in a .peers.yaml in the workspace, so the session's
	// adapter joins them at registration.
	topics []string
	// startArgs follow the claude program, such as --dangerously-skip-permissions.
	startArgs []string
	// agentName starts the session with -n agentName, which sets its name.
	agentName string
	// readyMarker is the footer text the session shows once it accepts input;
	// empty picks the marker for the start arguments.
	readyMarker string
	// settings merges into the configuration directory's settings.json, such as
	// crossSessionInbound or a permissions allow rule.
	settings map[string]any
	// allowPeerTools adds the `mcp__peer` allow rule. Auto mode's server-side
	// check is unreachable offline, so a scripted mcp__peer__* tool call needs
	// the rule to run without a per-action approval (Q1).
	allowPeerTools bool
}

// claudeHarness is one container with a stub model, a Claude Code session
// configuration directory under the container home, and a workspace.
type claudeHarness struct {
	t    *testing.T
	c    *driver.Container
	opts claudeOptions

	stubPort    int
	controlPath string
	stubLogPath string
	// homeRel and configRel are the session's HOME and CLAUDE_CONFIG_DIR,
	// relative to the mounted root.
	homeRel   string
	configRel string
	// relayKey is the key of the scenario's relay, when one started.
	relayKey string
	// firstStartDialog and firstStartScreen record the bypass-permissions
	// warning the harness answered, when one appeared.
	firstStartDialog bool
	firstStartScreen string
}

func newClaudeHarness(t *testing.T, opts claudeOptions) *claudeHarness {
	t.Helper()
	root := scenarioRoot(t)
	for _, dir := range []string{"work", "home", "stub", "tmux", "bin"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
	}
	image := driver.BuildImage(t, "claude.Dockerfile")
	c := driver.Start(t, image, root)
	h := &claudeHarness{
		t:           t,
		c:           c,
		opts:        opts,
		controlPath: filepath.Join(root, "stub", "control.json"),
		stubLogPath: filepath.Join(root, "stub", "requests.jsonl"),
		homeRel:     "home",
		configRel:   "home/.claude",
	}
	if opts.broker || opts.relay {
		h.buildPeers()
	}
	if opts.relay {
		h.relayKey = startRelayIn(t, c)
	}
	if opts.broker {
		h.startBroker()
	}
	h.stubPort = startStubModel(t, c)
	h.writeConfig()
	// Registered last, so this cleanup runs first, while the container and the
	// scenario directory still exist.
	t.Cleanup(func() { copyFailureArtifacts(t, h.c, h.stubLogPath) })
	return h
}

// buildPeers cross-builds this module's peers binary into the mounted
// directory and creates the program-name links the Broker starts under.
func (h *claudeHarness) buildPeers() {
	h.t.Helper()
	driver.BuildProgram(h.t, "./cmd/peers", h.c.HostPath("bin/peers"))
	for _, prog := range []string{"peers-broker", "peers-relay"} {
		if err := os.Symlink("peers", h.c.HostPath(filepath.Join("bin", prog))); err != nil && !os.IsExist(err) {
			h.t.Fatalf("creating the %s link: %v", prog, err)
		}
	}
}

// startBroker runs the account's Broker in the session's home and waits for its
// local socket. The MCP server registers with it. When the scenario started the
// relay, the Broker carries the relay entry it pairs through.
func (h *claudeHarness) startBroker() {
	h.t.Helper()
	if h.opts.relay {
		peers := h.c.HostPath(filepath.Join(h.homeRel, ".peers"))
		if err := os.MkdirAll(peers, 0o700); err != nil {
			h.t.Fatalf("creating the Broker's configuration directory: %v", err)
		}
		if err := os.WriteFile(filepath.Join(peers, "relays.yaml"), []byte(relaysFile(h.relayKey, false)), 0o600); err != nil {
			h.t.Fatalf("writing the Broker's relay entry: %v", err)
		}
		if err := os.WriteFile(filepath.Join(peers, "config.yaml"), nil, 0o600); err != nil {
			h.t.Fatalf("writing the Broker's configuration file: %v", err)
		}
	}
	env := []string{"HOME=" + h.c.Path(h.homeRel)}
	if err := h.c.StartDaemon(env, "broker.log", h.c.Path("bin/peers-broker"), "run"); err != nil {
		h.t.Fatalf("starting the Broker: %v", err)
	}
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	driver.WaitFor(h.t, 30*time.Second, "the Broker's local socket", func() (bool, error) {
		_, err := h.c.Exec(nil, "test", "-S", socket)
		return err == nil, nil
	})
	if data, err := os.ReadFile(h.c.HostPath("broker.log")); err == nil && strings.Contains(string(data), "startup_failed") {
		h.t.Fatalf("the Broker failed to start:\n%s", data)
	}
}

// writeConfig writes the session's configuration directory under the container
// home: onboarding done, the workspace trusted, and, when a scenario needs it,
// the peers MCP server in user scope. Claude Code writes the rest itself.
func (h *claudeHarness) writeConfig() {
	h.t.Helper()
	configDir := h.c.HostPath(h.configRel)
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		h.t.Fatalf("creating the session configuration directory: %v", err)
	}
	config := map[string]any{
		"hasCompletedOnboarding": true,
		"projects": map[string]any{
			h.c.Path("work"): map[string]any{
				"allowedTools":           []any{},
				"mcpContextUris":         []any{},
				"mcpServers":             map[string]any{},
				"enabledMcpjsonServers":  []any{},
				"disabledMcpjsonServers": []any{},
				"hasTrustDialogAccepted": true,
			},
		},
	}
	if h.opts.peerMCP {
		config["mcpServers"] = map[string]any{
			"peer": map[string]any{
				"type":    "stdio",
				"command": h.c.Path("bin/peers"),
				"args":    []any{"mcp", "--agent-type", "claude-code"},
				"env":     map[string]any{},
			},
		}
	}
	h.writeJSON(filepath.Join(configDir, ".claude.json"), config)
	// The theme is a first-run question; settings.json answers it so a session
	// with onboarding marked done shows no theme dialog either. A scenario's own
	// settings answer the inbound policy, a permission rule or the bypass-mode
	// warning.
	settings := map[string]any{"theme": "auto"}
	for key, value := range h.opts.settings {
		settings[key] = value
	}
	if h.opts.allowPeerTools {
		permissions, _ := settings["permissions"].(map[string]any)
		if permissions == nil {
			permissions = map[string]any{}
		}
		allow, _ := permissions["allow"].([]any)
		permissions["allow"] = append(allow, "mcp__peer")
		settings["permissions"] = permissions
	}
	h.writeJSON(filepath.Join(configDir, "settings.json"), settings)
	if len(h.opts.topics) > 0 {
		var b strings.Builder
		b.WriteString("topics:\n")
		for _, topic := range h.opts.topics {
			fmt.Fprintf(&b, "  - %s\n", topic)
		}
		if err := os.WriteFile(h.c.HostPath("work/.peers.yaml"), []byte(b.String()), 0o644); err != nil {
			h.t.Fatalf("writing the project configuration: %v", err)
		}
	}
}

func (h *claudeHarness) writeJSON(path string, value any) {
	h.t.Helper()
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		h.t.Fatalf("encoding %s: %v", path, err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		h.t.Fatalf("writing %s: %v", path, err)
	}
}

// StartClaude starts a Claude Code session in a tmux session, waits for its
// prompt, and reports how long that took. The session talks only to the stub:
// the base URL is the stub's loopback address and the token is a placeholder,
// with updates and non-essential traffic off.
func (h *claudeHarness) StartClaude(session string) time.Duration {
	h.t.Helper()
	return h.StartClaudeNamed(session, h.opts.agentName)
}

// StartClaudeNamed starts a session whose agent name is name (the -n argument),
// or an auto-generated name when name is empty.
func (h *claudeHarness) StartClaudeNamed(session, name string) time.Duration {
	h.t.Helper()
	env := []string{
		"HOME=" + h.c.Path(h.homeRel),
		"CLAUDE_CONFIG_DIR=" + h.c.Path(h.configRel),
		"TERM=xterm-256color",
		"LANG=C.UTF-8",
		"PATH=/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin",
		fmt.Sprintf("ANTHROPIC_BASE_URL=http://127.0.0.1:%d", h.stubPort),
		"ANTHROPIC_AUTH_TOKEN=stub-placeholder-token",
		"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
		"DISABLE_AUTOUPDATER=1",
		"DISABLE_UPDATES=1",
	}
	for key, value := range h.opts.env {
		env = append(env, key+"="+value)
	}
	command := []string{claudeBin}
	if name != "" {
		command = append(command, "-n", name)
	}
	command = append(command, h.opts.startArgs...)
	began := time.Now()
	if err := h.c.NewSession(session, h.c.Path("work"), env, command...); err != nil {
		h.t.Fatalf("starting Claude Code: %v", err)
	}
	h.waitReady(session)
	elapsed := time.Since(began)
	// Let the footer settle before the caller captures the screen.
	time.Sleep(time.Second)
	return elapsed
}

// claudeBypassReadyMarker is the footer's hint when the session skips permission
// confirmation; TestClaudeBypassPermissions records the text the footer shows.
const claudeBypassReadyMarker = "bypass permissions on"

// claudeBypassPrompt is the first-start warning --dangerously-skip-permissions
// opens until it is accepted.
const claudeBypassPrompt = "Yes, I accept"

// readyMarker returns the footer text the session shows once it accepts input.
func (h *claudeHarness) readyMarker() string {
	if h.opts.readyMarker != "" {
		return h.opts.readyMarker
	}
	if slices.Contains(h.opts.startArgs, "--dangerously-skip-permissions") {
		return claudeBypassReadyMarker
	}
	return claudeReadyMarker
}

// waitReady waits until the session accepts input. The bypass-permissions
// warning, which opens focused on "No, exit", is answered with Down and Enter;
// the harness records that it appeared for the probe that reports it.
func (h *claudeHarness) waitReady(session string) {
	h.t.Helper()
	marker := h.readyMarker()
	deadline := time.Now().Add(120 * time.Second)
	for {
		screen := h.Screen(session)
		if strings.Contains(screen, claudeBypassPrompt) {
			if !h.firstStartDialog {
				h.firstStartDialog = true
				h.firstStartScreen = screen
			}
			// The dialog draws its text before it handles keys, so Down and Enter
			// are each confirmed by their screen change before the next is sent.
			h.sendKeyConfirmed(session, "Down", "the dialog cursor on "+claudeBypassPrompt, dialogCursorOn(claudeBypassPrompt))
			h.sendKeyConfirmed(session, "Enter", "the bypass-permissions warning gone", dialogGone(claudeBypassPrompt))
			continue
		}
		if strings.Contains(screen, marker) {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("screen %s did not show the ready marker %q within 120s; last screen:\n%s", session, marker, screen)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// Send types one prompt and presses Enter.
func (h *claudeHarness) Send(session, text string) {
	h.t.Helper()
	h.SendAt(session, text)
}

// SendAt types one prompt, presses Enter, and returns the moment Enter was
// pressed, so a probe can time a transition from the action itself.
func (h *claudeHarness) SendAt(session, text string) time.Time {
	h.t.Helper()
	if err := h.c.SendText(session, text); err != nil {
		h.t.Fatalf("typing into %s: %v", session, err)
	}
	time.Sleep(300 * time.Millisecond)
	enterAt := time.Now()
	if err := h.c.SendKey(session, "Enter"); err != nil {
		h.t.Fatalf("pressing Enter in %s: %v", session, err)
	}
	return enterAt
}

// Screen returns the session's captured screen.
func (h *claudeHarness) Screen(session string) string {
	h.t.Helper()
	screen, err := h.c.Capture(session)
	if err != nil {
		h.t.Fatalf("capturing %s: %v", session, err)
	}
	return screen
}

// WaitScreen waits for a session's screen to contain want, and reports the
// last screen when it does not.
func (h *claudeHarness) WaitScreen(session, want string, timeout time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		screen := h.Screen(session)
		if strings.Contains(screen, want) {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("screen %s did not show %q within %s; last screen:\n%s", session, want, timeout, screen)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// SendKey presses one named key in a session.
func (h *claudeHarness) SendKey(session, key string) {
	h.t.Helper()
	if err := h.c.SendKey(session, key); err != nil {
		h.t.Fatalf("pressing %s in %s: %v", key, session, err)
	}
}

// keyConfirmSettle is how long one key press gets to show the screen change it
// must cause before it is pressed again, and keyConfirmAttempts bounds the
// presses before the test fails with the screen.
const (
	keyConfirmSettle   = 3 * time.Second
	keyConfirmAttempts = 5
)

// sendKeyConfirmed presses key in a session and returns once the screen shows
// the change the key must cause, which confirmed reports. A dialog draws its
// text before it handles keys, so a key pressed in between is dropped; when the
// change has not appeared within keyConfirmSettle, the key is pressed again. The
// screen is captured before every press, so a change the previous press caused
// late is seen rather than answered twice. After keyConfirmAttempts presses it
// fails with the last screen.
func (h *claudeHarness) sendKeyConfirmed(session, key, what string, confirmed func(screen string) bool) {
	h.t.Helper()
	for attempt := 1; attempt <= keyConfirmAttempts; attempt++ {
		if confirmed(h.Screen(session)) {
			return
		}
		h.SendKey(session, key)
		deadline := time.Now().Add(keyConfirmSettle)
		for {
			screen := h.Screen(session)
			if confirmed(screen) {
				return
			}
			if time.Now().After(deadline) {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	h.t.Fatalf("pressing %s in %s %d times did not show %s; last screen:\n%s", key, session, keyConfirmAttempts, what, h.Screen(session))
}

// dialogCursorOn reports whether a screen shows a dialog's cursor on option.
func dialogCursorOn(option string) func(screen string) bool {
	marker := "❯ " + option
	return func(screen string) bool { return strings.Contains(screen, marker) }
}

// dialogGone reports whether a screen no longer shows a dialog that carries
// prompt.
func dialogGone(prompt string) func(screen string) bool {
	return func(screen string) bool { return !strings.Contains(screen, prompt) }
}

// setSettings merges values into the session's settings.json while the session
// runs, so a probe can apply the change a notice asks for. Claude Code re-reads
// the file, so a value changed here takes effect without a restart. The new
// file is written beside the old one and renamed over it, so a read during the
// write never sees a partial file.
func (h *claudeHarness) setSettings(values map[string]any) {
	h.t.Helper()
	path := h.c.HostPath(filepath.Join(h.configRel, "settings.json"))
	settings := map[string]any{}
	if data, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(data, &settings); err != nil {
			h.t.Fatalf("parsing %s: %v", path, err)
		}
	}
	for key, value := range values {
		settings[key] = value
	}
	data, err := json.MarshalIndent(settings, "", "  ")
	if err != nil {
		h.t.Fatalf("encoding %s: %v", path, err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".settings-*.json")
	if err != nil {
		h.t.Fatalf("creating a temporary settings file: %v", err)
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		_ = tmp.Close()
		h.t.Fatalf("writing %s: %v", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		h.t.Fatalf("closing %s: %v", tmpPath, err)
	}
	if err := os.Chmod(tmpPath, 0o644); err != nil {
		h.t.Fatalf("setting the mode of %s: %v", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		h.t.Fatalf("replacing %s: %v", path, err)
	}
}

// QuitClaude types /exit, presses Enter, and waits for the tmux session to end.
// It returns the moment Enter was pressed, the moment tmux ended, and the
// largest gap between its samples, which is the resolution of the end time. A
// probe times the exit from the Enter press and reports the resolution with the
// bound.
func (h *claudeHarness) QuitClaude(session string) (enterAt, tmuxEnd time.Time, pollGap time.Duration) {
	h.t.Helper()
	if err := h.c.SendText(session, "/exit"); err != nil {
		h.t.Fatalf("typing /exit into %s: %v", session, err)
	}
	time.Sleep(900 * time.Millisecond)
	enterAt = time.Now()
	h.SendKey(session, "Enter")
	deadline := time.Now().Add(30 * time.Second)
	// The first sample's offset from the Enter press counts too, since the end
	// time is read at a sample and the session may already be gone at the first.
	last := enterAt
	for {
		ended := !h.sessionExists(session)
		now := time.Now()
		if gap := now.Sub(last); gap > pollGap {
			pollGap = gap
		}
		last = now
		if ended {
			return enterAt, now, pollGap
		}
		if now.After(deadline) {
			h.t.Fatalf("timed out after 30s waiting for the tmux session %s to end", session)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// sessionExists reports whether a tmux session still runs.
func (h *claudeHarness) sessionExists(session string) bool {
	ok, _ := h.c.HasSession(session)
	return ok
}

// panePID returns the pid of the process tmux runs in a session, which is the
// pid Claude Code writes to its session registry record.
func (h *claudeHarness) panePID(session string) int {
	h.t.Helper()
	out, err := h.c.Exec([]string{"TMUX_TMPDIR=" + driver.MountPath + "/tmux"},
		"tmux", "-L", driver.TmuxSocket, "list-panes", "-t", session, "-F", "#{pane_pid}")
	if err != nil {
		h.t.Fatalf("reading the pid of %s: %v\n%s", session, err, out)
	}
	first := strings.SplitN(strings.TrimSpace(out), "\n", 2)[0]
	pid, err := strconv.Atoi(first)
	if err != nil {
		h.t.Fatalf("the pid of %s is not a number: %q", session, out)
	}
	return pid
}

// waitSessionRecord waits for the session registry record of the claude process
// tmux runs in session and returns it.
func (h *claudeHarness) waitSessionRecord(session string) claudeSessionRecord {
	h.t.Helper()
	pid := h.panePID(session)
	var record claudeSessionRecord
	driver.WaitFor(h.t, 30*time.Second, "the session registry record of "+session, func() (bool, error) {
		candidate, ok := h.recordForPID(pid)
		if ok {
			record = candidate
		}
		return ok, nil
	})
	return record
}

// recordForPID returns the session registry record for a pid.
func (h *claudeHarness) recordForPID(pid int) (claudeSessionRecord, bool) {
	for _, record := range h.sessionRecords() {
		if record.PID == pid {
			return record, true
		}
	}
	return claudeSessionRecord{}, false
}

// startSenderNamed starts a fake sender on the Broker in its own home, waits
// until it registers, and has it join topic when one is named.
func (h *claudeHarness) startSenderNamed(homeRel, configRel, name, topic string, extraArgs []string, extraEnv map[string]string) *sender {
	h.t.Helper()
	h.buildPeers()
	s := startSenderIn(h.t, h.c, homeRel, configRel, name, extraArgs, extraEnv)
	s.waitRegistered(30 * time.Second)
	if topic != "" {
		s.callOK("join_topic", map[string]any{"name": topic})
	}
	return s
}

// startRelayPeer starts a fake sender whose MCP server runs an embedded Broker
// registered at the scenario's relay, so its Broker is a peer of the session's
// Broker.
func (h *claudeHarness) startRelayPeer(homeRel, configRel, name, topic string) *sender {
	h.t.Helper()
	if h.relayKey == "" {
		h.t.Fatal("the scenario started no relay for a peer sender")
	}
	return h.startSenderNamed(homeRel, configRel, name, topic,
		[]string{"--embedded-broker", "--relay", "r=" + relayListen + ",register=true,trust_self_signed=true"},
		map[string]string{"PEERS_RELAY_API_KEY_R": h.relayKey})
}

// waitRegisteredSession waits for the session record, starts a sender on the
// Broker in the same topic, and waits until the sender lists the session. It
// returns the record, the sender and the agent.
func (h *claudeHarness) waitRegisteredSession(session, topic string) (claudeSessionRecord, *sender, mcpserver.AgentOut) {
	h.t.Helper()
	record := h.waitSessionRecord(session)
	s := h.startPeerSender(topic)
	agent := waitAgentVisible(h.t, s, record.Name)
	return record, s, agent
}

// killProcess sends SIGKILL to one of the container's processes by recorded
// pid. The pid is in the container's own namespace, which procsig cannot
// reach, so the container's kill sends the signal.
func (h *claudeHarness) killProcess(pid string) {
	h.t.Helper()
	if out, err := h.c.Exec(nil, "kill", "-9", pid); err != nil {
		h.t.Fatalf("killing pid %s in the container: %v\n%s", pid, err, out)
	}
}

// claudeProcessAlive reports whether pid names a live process in the container.
// ps exits nonzero for a pid no process holds, so its success is the answer.
func (h *claudeHarness) claudeProcessAlive(pid int) bool {
	_, err := h.c.Exec(nil, "ps", "-p", strconv.Itoa(pid))
	return err == nil
}

// requireClaudeSessionAlive fails the test unless the tmux session and the
// claude process tmux runs there are both alive. A lifecycle check calls it
// wherever the killed adapter must not have ended the session.
func (h *claudeHarness) requireClaudeSessionAlive(session string, pid int, when string) {
	h.t.Helper()
	if !h.sessionExists(session) {
		h.t.Fatalf("the tmux session %s ended %s; the killed adapter must not end the Claude Code session\n%s", session, when, h.processListForProbe())
	}
	if !h.claudeProcessAlive(pid) {
		h.t.Fatalf("the claude process %d of session %s is gone %s; the killed adapter must not end Claude Code\n%s", pid, session, when, h.processListForProbe())
	}
}

// waitScriptedSleep waits until the container runs a process whose whole
// command line is command, and returns its pid and ps line. pgrep -fx matches
// the command line exactly, so the container's entry process (`sleep
// infinity`) cannot stand in for the scripted tool call.
func (h *claudeHarness) waitScriptedSleep(command string, timeout time.Duration) (pid, line string) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		out, _ := h.c.Exec(nil, "pgrep", "-fx", command)
		if pids := strings.Fields(out); len(pids) > 0 {
			candidate := pids[0]
			if ps, err := h.c.Exec(nil, "ps", "-o", "pid=,args=", "-p", candidate); err == nil {
				return candidate, strings.TrimSpace(ps)
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no process whose command line is %q within %s; processes:\n%s", command, timeout, h.processListForProbe())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// senderFieldFromList renders the sender field a sender's own listing implies:
// the display address, "#", and the fingerprint prefix its unique address ends
// with. A field over the address limits shortens the display's name from the
// end, keeping the full disambiguator, the alias and the fingerprint.
func senderFieldFromList(display, unique string) string {
	fingerprint := unique[strings.LastIndexByte(unique, '@')+1:]
	field := display + "#" + fingerprint
	if fitsAddress(field) {
		return field
	}
	at := strings.LastIndexByte(display, '@')
	alias := display[at+1:]
	nameRef := display[:at]
	i := strings.LastIndex(nameRef, " [")
	if i < 0 || !strings.HasSuffix(nameRef, "]") {
		return field
	}
	ref := nameRef[i+2 : len(nameRef)-1]
	runes := []rune(nameRef[:i])
	for len(runes) > 0 {
		candidate := string(runes) + " [" + ref + "]@" + alias + "#" + fingerprint
		if fitsAddress(candidate) {
			return candidate
		}
		runes = runes[:len(runes)-1]
	}
	return field
}

// fitsAddress reports whether s is within the 64-code-point and 200-byte
// limits of an address.
func fitsAddress(s string) bool {
	return utf8.RuneCountInString(s) <= 64 && len(s) <= 200
}

// transcriptFiles returns the session transcripts in the configuration
// directory, which Claude Code writes under projects/.
func (h *claudeHarness) transcriptFiles() []string {
	h.t.Helper()
	root := h.c.HostPath(filepath.Join(h.configRel, "projects"))
	var files []string
	_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !entry.IsDir() && strings.HasSuffix(path, ".jsonl") {
			files = append(files, path)
		}
		return nil
	})
	sort.Strings(files)
	return files
}

// deliveryRecord returns the transcript path and record of the peer delivery
// whose text carries marker, and whether one exists.
func (h *claudeHarness) deliveryRecord(marker string) (string, map[string]any, bool) {
	h.t.Helper()
	for _, path := range h.transcriptFiles() {
		for _, record := range readJSONLines(h.t, path) {
			if !strings.Contains(mustJSON(record), marker) || !peerOriginRecord(record) {
				continue
			}
			return path, record, true
		}
	}
	return "", nil, false
}

// waitDeliveryRecord waits for the transcript record of the peer delivery whose
// text carries marker.
func (h *claudeHarness) waitDeliveryRecord(marker string, timeout time.Duration) (string, map[string]any) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if path, record, ok := h.deliveryRecord(marker); ok {
			return path, record
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no transcript record carries %q within %s; transcripts: %v", marker, timeout, h.transcriptFiles())
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// peerOriginRecord reports whether a transcript record marks a peer delivery,
// either as a user record or as a queued_command attachment.
func peerOriginRecord(record map[string]any) bool {
	if turnOrigin, _ := record["turnOrigin"].(string); turnOrigin == "peer" {
		return true
	}
	return peerOrigin(record) != nil
}

// peerOrigin returns the origin object of a peer delivery record.
func peerOrigin(record map[string]any) map[string]any {
	if origin, ok := record["origin"].(map[string]any); ok {
		if kind, _ := origin["kind"].(string); kind == "peer" {
			return origin
		}
	}
	if attachment, ok := record["attachment"].(map[string]any); ok {
		if origin, ok := attachment["origin"].(map[string]any); ok {
			if kind, _ := origin["kind"].(string); kind == "peer" {
				return origin
			}
		}
	}
	return nil
}

// stubRequests returns the stub's logged model requests.
func (h *claudeHarness) stubRequests() []map[string]any {
	h.t.Helper()
	var out []map[string]any
	for _, entry := range readJSONLines(h.t, h.stubLogPath) {
		if entry["kind"] == "request" {
			out = append(out, entry)
		}
	}
	return out
}

// stubLog returns the raw request log for a failure message.
func (h *claudeHarness) stubLog() string {
	data, err := os.ReadFile(h.stubLogPath)
	if err != nil {
		return err.Error()
	}
	return strings.TrimSpace(string(data))
}

// mustJSON encodes value for a PROBE log line, or returns "null".
func mustJSON(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "null"
	}
	return string(data)
}

// isModelRequest reports whether a log entry is an answered POST /v1/messages.
func isModelRequest(entry map[string]any) bool {
	status, ok := entry["status"].(float64)
	return entry["kind"] == "request" && entry["method"] == "POST" && entry["path"] == "/v1/messages" && ok && status == http.StatusOK
}

// claudeSessionRecord is the part of one session registry record the probe
// reports. Claude Code writes the record under the session configuration
// directory's sessions/ directory; the inbox socket path is its
// messagingSocketPath.
type claudeSessionRecord struct {
	PID                 int    `json:"pid"`
	SessionID           string `json:"sessionId"`
	Name                string `json:"name"`
	Status              string `json:"status"`
	MessagingSocketPath string `json:"messagingSocketPath"`
}

// sessionRecords returns the session registry records Claude Code has written.
func (h *claudeHarness) sessionRecords() []claudeSessionRecord {
	h.t.Helper()
	dir := h.c.HostPath(filepath.Join(h.configRel, "sessions"))
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		h.t.Fatalf("reading the session registry %s: %v", dir, err)
	}
	var out []claudeSessionRecord
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			h.t.Fatalf("reading the session record %s: %v", entry.Name(), err)
		}
		var record claudeSessionRecord
		if err := json.Unmarshal(data, &record); err != nil {
			h.t.Fatalf("parsing the session record %s: %v", entry.Name(), err)
		}
		out = append(out, record)
	}
	return out
}

// peersMCPProcesses returns the pids of the container's peers MCP servers that
// serve a Claude Code session.
func (h *claudeHarness) peersMCPProcesses() []string {
	h.t.Helper()
	out, err := h.c.Exec(nil, "ps", "-eo", "pid,ppid,args")
	if err != nil {
		h.t.Fatalf("listing the container's processes: %v", err)
	}
	var pids []string
	for _, line := range strings.Split(out, "\n") {
		if !strings.Contains(line, "peers mcp --agent-type claude-code") || strings.Contains(line, "ps -eo") {
			continue
		}
		if fields := strings.Fields(line); len(fields) > 0 {
			pids = append(pids, fields[0])
		}
	}
	return pids
}

// processLine returns the container's ps line for a pid.
func (h *claudeHarness) processLine(pid string) string {
	h.t.Helper()
	out, err := h.c.Exec(nil, "ps", "-o", "pid=,ppid=,args=", "-p", pid)
	if err != nil {
		h.t.Fatalf("reading the process line of pid %s: %v", pid, err)
	}
	return strings.TrimSpace(out)
}

// parentLine returns the container's ps line for a pid's parent. A process the
// container runtime starts from outside its pid namespace has ppid 0, which
// names no process, so it has no parent line.
func (h *claudeHarness) parentLine(pid string) string {
	h.t.Helper()
	fields := strings.Fields(h.processLine(pid))
	if len(fields) < 2 || fields[1] == "0" {
		return ""
	}
	return h.processLine(fields[1])
}

// processEnvNames returns the sorted variable names, values redacted, in a
// container process's environment.
func (h *claudeHarness) processEnvNames(pid string) []string {
	h.t.Helper()
	out, err := h.c.Exec(nil, "sh", "-c", "tr '\\0' '\\n' < /proc/"+pid+"/environ")
	if err != nil {
		h.t.Fatalf("reading the environment of pid %s: %v", pid, err)
	}
	var names []string
	for _, entry := range strings.Split(out, "\n") {
		if i := strings.IndexByte(entry, '='); i > 0 {
			names = append(names, entry[:i])
		}
	}
	sort.Strings(names)
	return names
}

// startAgentLister starts a fake Claude Code sender on the same Broker, has it
// join topic, and returns a function that lists the Broker's agents, which
// include the real session's registration, together with the sender, whose
// session lists the peer tools the MCP server offers.
func (h *claudeHarness) startAgentLister(topic string) (func() mcpserver.ListAgentsOut, *sender) {
	h.t.Helper()
	s := h.startPeerSender(topic)
	list := func() mcpserver.ListAgentsOut {
		res := s.callOK("list_agents", nil)
		var out mcpserver.ListAgentsOut
		s.structured(res, &out)
		return out
	}
	return list, s
}

// peerToolNames lists the tools the peers MCP server offers through the
// sender's session, named as Claude Code names an MCP server's tools.
func (h *claudeHarness) peerToolNames(s *sender) []string {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := s.session.ListTools(ctx, nil)
	if err != nil {
		h.t.Fatalf("listing the peers MCP server's tools: %v", err)
	}
	names := make([]string, 0, len(res.Tools))
	for _, tool := range res.Tools {
		names = append(names, "mcp__peer__"+tool.Name)
	}
	sort.Strings(names)
	return names
}

// startPeerSender starts a fake Claude Code sender on the Broker, waits until it
// is registered, has it join topic, and returns it.
func (h *claudeHarness) startPeerSender(topic string) *sender {
	h.t.Helper()
	return h.startSenderNamed("senderhome", "sender", "probe-sender", topic, nil, nil)
}

// SetControl replaces the stub's script. The file is replaced in one rename,
// because the stub re-reads it while requests are in flight.
func (h *claudeHarness) SetControl(body string) {
	h.t.Helper()
	tmp := h.controlPath + ".tmp"
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		h.t.Fatalf("writing the control file: %v", err)
	}
	if err := os.Rename(tmp, h.controlPath); err != nil {
		h.t.Fatalf("replacing the control file: %v", err)
	}
}

// waitModelRequestAfter waits until the log holds a POST /v1/messages entry at
// index before or later, and returns the earliest such entry.
func (h *claudeHarness) waitModelRequestAfter(before int, timeout time.Duration) map[string]any {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		entries := h.stubRequests()
		for i := before; i < len(entries); i++ {
			if isModelRequest(entries[i]) {
				return entries[i]
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no /v1/messages request after log index %d within %s", before, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// waitModelRequestAfterContaining waits until a POST /v1/messages entry at index
// before or later carries want, and returns the earliest such entry.
func (h *claudeHarness) waitModelRequestAfterContaining(before int, want string, timeout time.Duration) map[string]any {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		entries := h.stubRequests()
		for i := before; i < len(entries); i++ {
			body, ok := entries[i]["body"].(map[string]any)
			if !ok || !isModelRequest(entries[i]) {
				continue
			}
			if strings.Contains(mustJSON(body), want) {
				return entries[i]
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no /v1/messages request after log index %d carried %q within %s", before, want, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// waitModelRequestWithToolResultAfter waits until a POST /v1/messages entry at
// index before or later carries an Anthropic tool_result block, and returns the
// earliest such entry.
func (h *claudeHarness) waitModelRequestWithToolResultAfter(before int, timeout time.Duration) map[string]any {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		entries := h.stubRequests()
		for i := before; i < len(entries); i++ {
			body, ok := entries[i]["body"].(map[string]any)
			if !ok || !isModelRequest(entries[i]) {
				continue
			}
			if requestHasToolResult(body) {
				return entries[i]
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no /v1/messages request carried a tool result after log index %d within %s", before, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// requestCount returns how many answered model requests target path.
func (h *claudeHarness) requestCount(path string) int {
	h.t.Helper()
	n := 0
	for _, entry := range h.stubRequests() {
		if entry["path"] == path && logStatusOK(entry) {
			n++
		}
	}
	return n
}

// waitAgentVisible waits until the sender sees the named agent in the Broker's
// list, which requires a shared topic, and returns it.
func waitAgentVisible(t *testing.T, s *sender, name string) mcpserver.AgentOut {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		res, err := s.call("list_agents", nil)
		if err == nil && !res.IsError {
			var out mcpserver.ListAgentsOut
			s.structured(res, &out)
			if agent, ok := findAgent(out, name); ok {
				return agent
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the sender did not see %q within 60s", name)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// namesWithPrefix returns the names that start with prefix.
func namesWithPrefix(names []string, prefix string) []string {
	var out []string
	for _, name := range names {
		if strings.HasPrefix(name, prefix) {
			out = append(out, name)
		}
	}
	return out
}
