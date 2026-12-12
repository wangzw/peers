//go:build realagent

package realagent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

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
	// env adds environment variables to the session's Claude Code process.
	env map[string]string
	// topics are declared in a .peers.yaml in the workspace, so the session's
	// adapter joins them at registration.
	topics []string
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
	if opts.broker {
		h.buildPeers()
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
// local socket. The MCP server registers with it.
func (h *claudeHarness) startBroker() {
	h.t.Helper()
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
	// with onboarding marked done shows no theme dialog either.
	h.writeJSON(filepath.Join(configDir, "settings.json"), map[string]any{"theme": "auto"})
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
	began := time.Now()
	if err := h.c.NewSession(session, h.c.Path("work"), env, claudeBin); err != nil {
		h.t.Fatalf("starting Claude Code: %v", err)
	}
	h.WaitScreen(session, claudeReadyMarker, 120*time.Second)
	elapsed := time.Since(began)
	// Let the footer settle before the caller captures the screen.
	time.Sleep(time.Second)
	return elapsed
}

// Send types one prompt and presses Enter.
func (h *claudeHarness) Send(session, text string) {
	h.t.Helper()
	if err := h.c.SendText(session, text); err != nil {
		h.t.Fatalf("typing into %s: %v", session, err)
	}
	time.Sleep(300 * time.Millisecond)
	if err := h.c.SendKey(session, "Enter"); err != nil {
		h.t.Fatalf("pressing Enter in %s: %v", session, err)
	}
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

// parentLine returns the container's ps line for a pid's parent.
func (h *claudeHarness) parentLine(pid string) string {
	h.t.Helper()
	fields := strings.Fields(h.processLine(pid))
	if len(fields) < 2 {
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
// include the real session's registration.
func (h *claudeHarness) startAgentLister(topic string) func() mcpserver.ListAgentsOut {
	h.t.Helper()
	h.buildPeers()
	s := startSenderIn(h.t, h.c, "senderhome", "sender", "probe-sender", nil, nil)
	s.waitRegistered(30 * time.Second)
	if topic != "" {
		s.callOK("join_topic", map[string]any{"name": topic})
	}
	return func() mcpserver.ListAgentsOut {
		res := s.callOK("list_agents", nil)
		var out mcpserver.ListAgentsOut
		s.structured(res, &out)
		return out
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

// mustJSON encodes value for a probe log line, or returns "null".
func mustJSON(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "null"
	}
	return string(data)
}
