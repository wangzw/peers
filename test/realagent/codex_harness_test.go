//go:build realagent

package realagent

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/realagent/driver"
)

// The stub's default answer; it mirrors stubmodel.DefaultText, which package
// main cannot be imported for.
const stubDefaultText = "STUB-REPLY-OK"

// artifactDirEnv names the directory a failing scenario copies its diagnostics
// into, so a CI run can upload them. Unset means no copy.
const artifactDirEnv = "REALAGENT_ARTIFACTS"

// harnessOptions configures one scenario's container.
type harnessOptions struct {
	// recorder registers the recording MCP server in the Codex home.
	recorder bool
	// queueProbe makes the recorder try codex queue on every tool call.
	queueProbe bool
	// queueWithHome passes CODEX_HOME to the recorder through the MCP server's
	// env table, the setup REQ-agent-messaging-120 requires for a non-default
	// home.
	queueWithHome bool
	// approvalNever runs the TUI without an approval prompt for tool calls, so a
	// scenario exercises delivery rather than the approval policy.
	approvalNever bool
	// broker starts the account's Broker in the container.
	broker bool
	// codexMCP registers `peers mcp --agent-type codex` as the session's MCP
	// server, with the session's CODEX_HOME in its env table.
	codexMCP bool
	// codexMCPArgs follow the mcp subcommand of the peers MCP server.
	codexMCPArgs []string
	// codexMCPEnv adds environment variables to the peers MCP server's env table.
	codexMCPEnv map[string]string
	// mcpCodexHome overrides the CODEX_HOME the peers MCP server receives; empty
	// passes the session's home. A scenario tests a home the session does not use.
	mcpCodexHome string
	// defaultCodexHome starts the TUI with Codex's default home, $HOME/.codex,
	// and no CODEX_HOME in the environment.
	defaultCodexHome bool
}

// harness is one container with a stub model, a Codex home and a workspace.
type harness struct {
	t    *testing.T
	c    *driver.Container
	opts harnessOptions

	stubPort    int
	controlPath string
	stubLogPath string
	codexHome   string
	recorderLog string
}

func newHarness(t *testing.T, opts harnessOptions) *harness {
	t.Helper()
	// The inbox Unix sockets live under the mounted root, and sun_path is 108
	// bytes. A short root keeps them inside it even when TMPDIR is long;
	// t.TempDir names its root after the test and can exceed that. The root is
	// removed after the container, because driver.Start registers its cleanup
	// later and cleanups run last-in-first-out.
	root, err := os.MkdirTemp("", "realagent")
	if err != nil {
		t.Fatalf("creating the scenario directory: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("removing the scenario directory %s: %v", root, err)
		}
	})
	for _, dir := range []string{"work", "home", "codexhome", "stub", "recorder", "tmux"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
	}
	image := driver.BuildImage(t, "codex.Dockerfile")
	c := driver.Start(t, image, root)

	codexHome := filepath.Join(root, "codexhome")
	if opts.defaultCodexHome {
		codexHome = filepath.Join(root, "home", ".codex")
		if err := os.MkdirAll(codexHome, 0o755); err != nil {
			t.Fatalf("creating the default Codex home: %v", err)
		}
	}
	h := &harness{
		t:           t,
		c:           c,
		opts:        opts,
		controlPath: filepath.Join(root, "stub", "control.json"),
		stubLogPath: filepath.Join(root, "stub", "requests.jsonl"),
		codexHome:   codexHome,
	}

	stubBinary := c.HostPath("stub/stubmodel")
	driver.BuildProgram(t, "./test/realagent/stubmodel", stubBinary)
	if err := c.StartDaemon(nil, "stub/stdout.log", c.Path("stub/stubmodel"),
		"-listen", "127.0.0.1:0",
		"-control", c.Path("stub/control.json"),
		"-log", c.Path("stub/requests.jsonl"),
		"-port-file", c.Path("stub/port"),
	); err != nil {
		t.Fatalf("starting the stub model: %v", err)
	}
	portFile := c.HostPath("stub/port")
	portDeadline := time.Now().Add(30 * time.Second)
	for {
		data, err := os.ReadFile(portFile)
		if err == nil {
			if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &h.stubPort); err == nil {
				break
			}
		}
		if time.Now().After(portDeadline) {
			diagnostics, _ := c.Exec(nil, "sh", "-c",
				"cat /ra/stub/stdout.log 2>&1; echo ---; ps -eo pid,ppid,args; echo ---; ls -la /ra/stub")
			t.Fatalf("the stub model wrote no port file within 30s: %v\ncontainer state:\n%s", err, diagnostics)
		}
		time.Sleep(300 * time.Millisecond)
	}

	if opts.recorder {
		driver.BuildProgram(t, "./test/realagent/recorder", c.HostPath("recorder/recorder"))
		h.recorderLog = filepath.Join(root, "recorder", "recorder.jsonl")
	}
	h.writeConfig()
	// Registered last, so this cleanup runs first, while the container and the
	// scenario directory still exist.
	if dir := os.Getenv(artifactDirEnv); dir != "" {
		t.Cleanup(func() {
			if t.Failed() {
				h.writeArtifacts(dir)
			}
		})
	}
	return h
}

// writeArtifacts copies a failing scenario's stub request log, stub output and
// each tmux screen into dir, so a CI run can upload them.
func (h *harness) writeArtifacts(dir string) {
	out := filepath.Join(dir, strings.NewReplacer("/", "_", " ", "_").Replace(h.t.Name()))
	if err := os.MkdirAll(out, 0o755); err != nil {
		h.t.Logf("writing artifacts: %v", err)
		return
	}
	files := map[string]string{
		"requests.jsonl":  h.stubLogPath,
		"stub-stdout.log": h.c.HostPath("stub/stdout.log"),
	}
	for name, path := range files {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if err := os.WriteFile(filepath.Join(out, name), data, 0o644); err != nil {
			h.t.Logf("writing artifact %s: %v", name, err)
		}
	}
	sessions, err := h.c.Sessions()
	if err != nil {
		h.t.Logf("listing tmux sessions for artifacts: %v", err)
		return
	}
	for _, session := range sessions {
		screen, err := h.c.Capture(session)
		if err != nil {
			continue
		}
		if err := os.WriteFile(filepath.Join(out, session+".screen"), []byte(screen), 0o644); err != nil {
			h.t.Logf("writing the screen of %s: %v", session, err)
		}
	}
}

// writeConfig writes the Codex home: the stub as the only model provider, and
// the recorder MCP server when the scenario needs one.
func (h *harness) writeConfig() {
	var b strings.Builder
	b.WriteString("model = \"stub-model\"\n")
	b.WriteString("model_provider = \"stub\"\n")
	if h.opts.approvalNever {
		b.WriteString("approval_policy = \"never\"\n")
		b.WriteString("sandbox_mode = \"danger-full-access\"\n")
	}
	b.WriteString("\n")
	b.WriteString("[projects.\"/ra/work\"]\ntrust_level = \"trusted\"\n\n")
	if h.opts.recorder {
		b.WriteString("[mcp_servers.recorder]\n")
		b.WriteString("command = \"/ra/recorder/recorder\"\n")
		b.WriteString("startup_timeout_sec = 20\n\n")
		b.WriteString("[mcp_servers.recorder.env]\n")
		b.WriteString("RECORDER_LOG = \"/ra/recorder/recorder.jsonl\"\n")
		if h.opts.queueProbe {
			b.WriteString("RECORDER_QUEUE = \"1\"\n")
			b.WriteString("RECORDER_QUEUE_MARKER = \"RECORDER-QUEUED\"\n")
		}
		if h.opts.queueWithHome {
			fmt.Fprintf(&b, "CODEX_HOME = \"%s\"\n", h.codexHomeContainer())
		}
		b.WriteString("\n")
	}
	if h.opts.codexMCP {
		b.WriteString("[mcp_servers.peers]\n")
		b.WriteString("command = \"" + h.c.Path("bin/peers") + "\"\n")
		b.WriteString("args = [\"mcp\", \"--agent-type\", \"codex\"")
		for _, arg := range h.opts.codexMCPArgs {
			fmt.Fprintf(&b, ", %q", arg)
		}
		b.WriteString("]\n")
		b.WriteString("startup_timeout_sec = 30\n\n")
		b.WriteString("[mcp_servers.peers.env]\n")
		mcpHome := h.codexHomeContainer()
		if h.opts.defaultCodexHome {
			// A default-home scenario sets none, so the adapter uses Codex's
			// default home.
			mcpHome = ""
		}
		if h.opts.mcpCodexHome != "" {
			mcpHome = h.opts.mcpCodexHome
		}
		if mcpHome != "" {
			fmt.Fprintf(&b, "CODEX_HOME = \"%s\"\n", mcpHome)
		}
		for key, value := range h.opts.codexMCPEnv {
			fmt.Fprintf(&b, "%s = %q\n", key, value)
		}
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "[model_providers.stub]\n")
	fmt.Fprintf(&b, "name = \"Stub\"\n")
	fmt.Fprintf(&b, "base_url = \"http://127.0.0.1:%d/v1\"\n", h.stubPort)
	fmt.Fprintf(&b, "wire_api = \"responses\"\n")
	fmt.Fprintf(&b, "requires_openai_auth = false\n")
	if err := os.WriteFile(filepath.Join(h.codexHome, "config.toml"), []byte(b.String()), 0o644); err != nil {
		h.t.Fatalf("writing the Codex configuration: %v", err)
	}
}

// SetControl replaces the stub's script. The file is replaced in one rename,
// because the stub re-reads it while requests are in flight.
func (h *harness) SetControl(body string) {
	h.t.Helper()
	tmp := h.controlPath + ".tmp"
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		h.t.Fatalf("writing the control file: %v", err)
	}
	if err := os.Rename(tmp, h.controlPath); err != nil {
		h.t.Fatalf("replacing the control file: %v", err)
	}
}

// codexHomeContainer returns the container path of the Codex home.
func (h *harness) codexHomeContainer() string {
	if h.opts.defaultCodexHome {
		return h.c.Path("home/.codex")
	}
	return h.c.Path("codexhome")
}

// tuiOptions overrides how one TUI starts.
type tuiOptions struct {
	// codexHome is the container path of the Codex home; empty uses the
	// harness's own.
	codexHome string
	// args follow the codex program, such as "resume <thread id>".
	args []string
}

// StartTUI starts codex in a tmux session and waits for its prompt.
func (h *harness) StartTUI(session string) {
	h.t.Helper()
	h.StartTUIWith(session, tuiOptions{})
}

// StartTUIWith starts codex with overrides and waits for its prompt.
func (h *harness) StartTUIWith(session string, opts tuiOptions) {
	h.t.Helper()
	env := []string{
		"HOME=" + h.c.Path("home"),
		"TERM=xterm-256color",
		"LANG=C.UTF-8",
		"PATH=/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin",
	}
	home := ""
	if !h.opts.defaultCodexHome {
		home = h.c.Path("codexhome")
	}
	if opts.codexHome != "" {
		home = opts.codexHome
	}
	if home != "" {
		env = append(env, "CODEX_HOME="+home)
	}
	command := append([]string{"/usr/local/bin/codex"}, opts.args...)
	if err := h.c.NewSession(session, h.c.Path("work"), env, command...); err != nil {
		h.t.Fatalf("starting Codex: %v", err)
	}
	h.waitReady(session)
}

// waitReady waits until the program accepts input. The prompt line appears
// before the program is ready; the footer's key hints appear after startup.
func (h *harness) waitReady(session string) {
	h.t.Helper()
	h.WaitScreen(session, "Ask Codex to do anything", 90*time.Second)
	h.WaitScreen(session, "← for agents", 90*time.Second)
	time.Sleep(time.Second)
}

// Send types one prompt and presses Enter.
func (h *harness) Send(session, text string) {
	h.t.Helper()
	if err := h.c.SendText(session, text); err != nil {
		h.t.Fatalf("typing into %s: %v", session, err)
	}
	time.Sleep(300 * time.Millisecond)
	if err := h.c.SendKey(session, "Enter"); err != nil {
		h.t.Fatalf("pressing Enter in %s: %v", session, err)
	}
}

// SendCommand types a slash command and submits it. The TUI opens the command
// palette as the text is typed, so the Enter needs a longer pause than a plain
// prompt's Enter.
func (h *harness) SendCommand(session, command string) {
	h.t.Helper()
	if err := h.c.SendText(session, command); err != nil {
		h.t.Fatalf("typing %q into %s: %v", command, session, err)
	}
	time.Sleep(900 * time.Millisecond)
	if err := h.c.SendKey(session, "Enter"); err != nil {
		h.t.Fatalf("submitting %q in %s: %v", command, session, err)
	}
}

// SendKey presses one named key in a session.
func (h *harness) SendKey(session, key string) {
	h.t.Helper()
	if err := h.c.SendKey(session, key); err != nil {
		h.t.Fatalf("pressing %s in %s: %v", key, session, err)
	}
}

// Screen returns the session's captured screen.
func (h *harness) Screen(session string) string {
	h.t.Helper()
	screen, err := h.c.Capture(session)
	if err != nil {
		h.t.Fatalf("capturing %s: %v", session, err)
	}
	return screen
}

// WaitScreen waits for a session's screen to contain want, and reports the
// last screen when it does not.
func (h *harness) WaitScreen(session, want string, timeout time.Duration) {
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

// QuitTUI asks Codex to quit and waits for the session to end.
func (h *harness) QuitTUI(session string) {
	h.t.Helper()
	_ = h.c.SendText(session, "/quit")
	time.Sleep(300 * time.Millisecond)
	_ = h.c.SendKey(session, "Enter")
	driver.WaitFor(h.t, 30*time.Second, "the tmux session "+session+" to end", func() (bool, error) {
		return !h.sessionExists(session), nil
	})
}

func (h *harness) sessionExists(session string) bool {
	ok, _ := h.c.HasSession(session)
	return ok
}

// StubLogContains reports whether the stub's request log contains text.
func (h *harness) StubLogContains(text string) bool {
	data, err := os.ReadFile(h.stubLogPath)
	return err == nil && strings.Contains(string(data), text)
}

// WaitStubContains waits for the stub's request log to contain text.
func (h *harness) WaitStubContains(text string, timeout time.Duration) {
	h.t.Helper()
	driver.WaitFor(h.t, timeout, "the stub's request log to contain "+text, func() (bool, error) {
		return h.StubLogContains(text), nil
	})
}

// StubRequestBodyContains returns the request-body text of the first logged
// model request that contains want.
func (h *harness) StubRequestBodyContains(want string) string {
	h.t.Helper()
	for _, entry := range h.readJSONLines(h.stubLogPath) {
		if entry["kind"] != "request" {
			continue
		}
		body, err := json.Marshal(entry["body"])
		if err != nil {
			continue
		}
		if strings.Contains(string(body), want) {
			return string(body)
		}
	}
	return ""
}

// RecorderEvents returns the recording MCP server's log entries.
func (h *harness) RecorderEvents() []map[string]any {
	h.t.Helper()
	return h.readJSONLines(h.recorderLog)
}

func (h *harness) readJSONLines(path string) []map[string]any {
	h.t.Helper()
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		h.t.Fatalf("opening %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	var out []map[string]any
	reader := bufio.NewReader(f)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				h.t.Fatalf("reading %s: %v", path, err)
			}
			// A last line without its newline is a write in progress; skip it
			// rather than parse half a line.
			return out
		}
		if line = strings.TrimSpace(line); line != "" {
			var entry map[string]any
			if jsonErr := json.Unmarshal([]byte(line), &entry); jsonErr != nil {
				h.t.Fatalf("log line in %s is not JSON: %v\n%s", path, jsonErr, line)
			}
			out = append(out, entry)
		}
	}
}
