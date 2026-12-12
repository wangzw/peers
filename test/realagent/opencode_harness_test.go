//go:build realagent

package realagent

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/realagent/driver"
)

// opencodeBin is where opencode.Dockerfile installs the program.
const opencodeBin = "/usr/local/bin/opencode"

// opencodeReadyMarker is text the opencode TUI shows once it accepts input.
const opencodeReadyMarker = "Ask anything"

// opencodeModelMarker is text the TUI's footer shows once it has resolved the
// configured model. Submitting a prompt before this appears opens the provider
// connection dialog instead of sending, so the harness waits for it.
const opencodeModelMarker = "Stub Model"

// opencodeHarness is one container with a stub model, an opencode home and a
// workspace. Each scenario gets its own isolated XDG directories and HOME, so
// nothing touches the running account's opencode state.
type opencodeHarness struct {
	t    *testing.T
	c    *driver.Container
	opts opencodeOptions

	stubPort    int
	controlPath string
	stubLogPath string
}

// opencodeOptions changes how the harness registers the peers MCP server.
type opencodeOptions struct {
	// mcpArgs follow the mcp subcommand, such as --embedded-broker and --relay.
	mcpArgs []string
	// mcpEnv adds environment variables to the MCP server, such as a relay key.
	mcpEnv map[string]string
}

func newOpencodeHarness(t *testing.T) *opencodeHarness {
	t.Helper()
	return newOpencodeHarnessWith(t, opencodeOptions{})
}

// withT returns a copy of the harness that reports through t, so a subtest's
// helper calls fail the subtest rather than the parent.
func (h *opencodeHarness) withT(t *testing.T) *opencodeHarness {
	hs := *h
	hs.t = t
	return &hs
}

func newOpencodeHarnessWith(t *testing.T, opts opencodeOptions) *opencodeHarness {
	t.Helper()
	root := scenarioRoot(t)
	for _, dir := range []string{"work", "home", "config/opencode", "data", "state", "cache", "stub", "tmux", "bin"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
	}
	// The project is its own small repository and the configuration sets
	// snapshot:false, so opencode never snapshots an enclosing worktree.
	work := filepath.Join(root, "work")
	gitEnv := scenarioGitEnv(filepath.Join(root, "home"))
	if out, err := runScenarioGit(gitEnv, work, "init", "-q"); err != nil {
		t.Fatalf("initializing the project repository: %v\n%s", err, out)
	}
	if out, err := runScenarioGit(gitEnv, work,
		"-c", "user.name=realagent", "-c", "user.email=realagent@localhost",
		"commit", "-q", "--allow-empty", "-m", "scenario project"); err != nil {
		t.Fatalf("committing the project repository: %v\n%s", err, out)
	}
	// A remote origin gives the project a default topic, which a registered
	// opencode session joins automatically.
	if out, err := runScenarioGit(gitEnv, work, "remote", "add", "origin", "https://github.com/org/repo"); err != nil {
		t.Fatalf("adding the project origin: %v\n%s", err, out)
	}

	image := driver.BuildImage(t, "opencode.Dockerfile")
	c := driver.Start(t, image, root)
	h := &opencodeHarness{
		t:           t,
		c:           c,
		opts:        opts,
		controlPath: filepath.Join(root, "stub", "control.json"),
		stubLogPath: filepath.Join(root, "stub", "requests.jsonl"),
	}
	h.buildPeers()
	h.stubPort = startStubModel(t, c)
	h.writeConfig()
	// Registered last, so this cleanup runs first, while the container and the
	// scenario directory still exist.
	t.Cleanup(func() { copyFailureArtifacts(t, h.c, h.stubLogPath) })
	return h
}

// scenarioGitEnv is the environment of the host git commands that set up the
// scenario project. HOME points inside the scenario, every GIT_* variable is
// dropped, XDG_CONFIG_HOME is unset and GIT_CONFIG_NOSYSTEM is set, so git
// reads only the scenario's repository and no account or system configuration.
// The account running the test cannot affect the setup with commit signing, a
// configured hooks path or a repository it points elsewhere.
func scenarioGitEnv(home string) []string {
	env := make([]string, 0, len(os.Environ())+2)
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "HOME=") || strings.HasPrefix(entry, "GIT_") || strings.HasPrefix(entry, "XDG_CONFIG_HOME=") {
			continue
		}
		env = append(env, entry)
	}
	return append(env, "HOME="+home, "GIT_CONFIG_NOSYSTEM=1")
}

// runScenarioGit runs one host git command against the scenario project.
func runScenarioGit(env []string, work string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-C", work}, args...)...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// buildPeers cross-builds this module's peers binary into the mounted
// directory, so opencode's configuration can run `peers mcp --agent-type
// opencode`, and creates the program-name links the Broker and the relay start
// under.
func (h *opencodeHarness) buildPeers() {
	h.t.Helper()
	driver.BuildProgram(h.t, "./cmd/peers", h.c.HostPath("bin/peers"))
	for _, prog := range []string{"peers-broker", "peers-relay"} {
		if err := os.Symlink("peers", h.c.HostPath(filepath.Join("bin", prog))); err != nil && !os.IsExist(err) {
			h.t.Fatalf("creating the %s link: %v", prog, err)
		}
	}
}

// startStubModel starts the stub model and returns its port.
func startStubModel(t *testing.T, c *driver.Container) int {
	t.Helper()
	driver.BuildProgram(t, "./test/realagent/stubmodel", c.HostPath("stub/stubmodel"))
	if err := c.StartDaemon(nil, "stub/stdout.log", c.Path("stub/stubmodel"),
		"-listen", "127.0.0.1:0",
		"-control", c.Path("stub/control.json"),
		"-log", c.Path("stub/requests.jsonl"),
		"-port-file", c.Path("stub/port"),
	); err != nil {
		t.Fatalf("starting the stub model: %v", err)
	}
	portFile := c.HostPath("stub/port")
	deadline := time.Now().Add(30 * time.Second)
	for {
		data, err := os.ReadFile(portFile)
		if err == nil {
			var port int
			if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &port); err == nil {
				return port
			}
		}
		if time.Now().After(deadline) {
			diag, _ := c.Exec(nil, "sh", "-c", "cat /ra/stub/stdout.log 2>&1; echo ---; ps -eo pid,ppid,args")
			t.Fatalf("the stub model wrote no port file within 30s: %v\ncontainer state:\n%s", err, diag)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// writeConfig writes the isolated opencode configuration: the stub as a custom
// OpenAI-compatible provider, and `peers mcp --agent-type opencode` registered
// as `peer`. The default `build` agent allows the stub-driven tool calls
// without a permission prompt, so no permission block is needed.
func (h *opencodeHarness) writeConfig() {
	h.t.Helper()
	peer := map[string]any{
		"type":    "local",
		"command": append([]string{h.c.Path("bin/peers"), "mcp", "--agent-type", "opencode"}, h.opts.mcpArgs...),
		"enabled": true,
	}
	if len(h.opts.mcpEnv) > 0 {
		peer["environment"] = h.opts.mcpEnv
	}
	config := map[string]any{
		"$schema":     "https://opencode.ai/config.json",
		"model":       "stub/stub-model",
		"small_model": "stub/stub-model",
		"autoupdate":  false,
		"share":       "disabled",
		"snapshot":    false,
		"provider": map[string]any{
			"stub": map[string]any{
				"npm":  "@ai-sdk/openai-compatible",
				"name": "Stub",
				"options": map[string]any{
					"baseURL": fmt.Sprintf("http://127.0.0.1:%d/v1", h.stubPort),
					"apiKey":  "local-stub",
				},
				"models": map[string]any{
					"stub-model": map[string]any{
						"name":        "Stub Model",
						"attachment":  false,
						"reasoning":   false,
						"temperature": false,
						"tool_call":   true,
						"limit":       map[string]any{"context": 32768, "output": 4096},
					},
				},
			},
		},
		"mcp": map[string]any{
			"servers": map[string]any{"peer": peer},
		},
	}
	data, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		h.t.Fatalf("encoding the opencode configuration: %v", err)
	}
	if err := os.WriteFile(h.c.HostPath("config/opencode/opencode.json"), append(data, '\n'), 0o644); err != nil {
		h.t.Fatalf("writing the opencode configuration: %v", err)
	}
}

// env is the environment of opencode, its background service and its MCP
// servers: the isolated XDG directories and HOME, and no network fetch.
func (h *opencodeHarness) env(extra ...string) []string {
	env := []string{
		"HOME=" + h.c.Path("home"),
		"XDG_CONFIG_HOME=" + h.c.Path("config"),
		"XDG_DATA_HOME=" + h.c.Path("data"),
		"XDG_STATE_HOME=" + h.c.Path("state"),
		"XDG_CACHE_HOME=" + h.c.Path("cache"),
		"TERM=xterm-256color",
		"LANG=C.UTF-8",
		"PATH=/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin",
		"OPENCODE_DISABLE_AUTOUPDATE=1",
		"OPENCODE_DISABLE_MODELS_FETCH=1",
	}
	return append(env, extra...)
}

// StartTUI starts opencode in a tmux session and waits until it accepts input.
func (h *opencodeHarness) StartTUI(session string, args ...string) {
	h.StartTUIEnv(session, nil, args...)
}

// StartTUIEnv starts opencode with extra environment variables, such as a
// private server's OPENCODE_PASSWORD, and waits until it accepts input.
func (h *opencodeHarness) StartTUIEnv(session string, extraEnv []string, args ...string) {
	h.t.Helper()
	command := append([]string{opencodeBin}, args...)
	if err := h.c.NewSession(session, h.c.Path("work"), h.env(extraEnv...), command...); err != nil {
		h.t.Fatalf("starting opencode: %v", err)
	}
	h.WaitScreen(session, opencodeReadyMarker, 120*time.Second)
	h.WaitScreen(session, opencodeModelMarker, 120*time.Second)
}

// Send types one prompt and presses Enter.
func (h *opencodeHarness) Send(session, text string) {
	h.t.Helper()
	if err := h.c.SendLine(session, text); err != nil {
		h.t.Fatalf("typing into %s: %v", session, err)
	}
}

// Run runs an opencode subcommand with the scenario's environment, such as
// `service restart` or `service stop`.
func (h *opencodeHarness) Run(args ...string) (string, error) {
	return h.c.Exec(h.env(), opencodeBin, args...)
}

// Screen returns the session's captured screen. When the session is gone, the
// failure carries the container's tmux sessions and the program's log tail.
func (h *opencodeHarness) Screen(session string) string {
	h.t.Helper()
	screen, err := h.c.Capture(session)
	if err != nil {
		sessions, _ := h.c.Sessions()
		log, _ := os.ReadFile(h.c.HostPath("data/opencode/log/opencode.log"))
		h.t.Fatalf("capturing %s: %v; tmux sessions %v; opencode log tail:\n%s", session, err, sessions, tailText(string(log)))
	}
	return screen
}

// tailText returns the last lines of text, for a failure message.
func tailText(text string) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if len(lines) > 20 {
		lines = lines[len(lines)-20:]
	}
	return strings.Join(lines, "\n")
}

// WaitScreen waits for a session's screen to contain want, and reports the last
// screen when it does not.
func (h *opencodeHarness) WaitScreen(session, want string, timeout time.Duration) {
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

// SetControl replaces the stub's script in one rename, because the stub
// re-reads it while requests are in flight.
func (h *opencodeHarness) SetControl(body string) {
	h.t.Helper()
	tmp := h.controlPath + ".tmp"
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		h.t.Fatalf("writing the control file: %v", err)
	}
	if err := os.Rename(tmp, h.controlPath); err != nil {
		h.t.Fatalf("replacing the control file: %v", err)
	}
}

// WaitStubContains waits for an answered model request's body in the stub's
// log to contain text.
func (h *opencodeHarness) WaitStubContains(text string, timeout time.Duration) {
	h.t.Helper()
	driver.WaitFor(h.t, timeout, "the stub's request log to contain "+text, func() (bool, error) {
		for _, entry := range readJSONLines(h.t, h.stubLogPath) {
			if entry["kind"] != "request" || !logStatusOK(entry) {
				continue
			}
			body, err := json.Marshal(entry["body"])
			if err == nil && strings.Contains(string(body), text) {
				return true, nil
			}
		}
		return false, nil
	})
}

// toolMessages returns the content of every chat tool-result message in the
// stub's log, across the requests the stub answered.
func (h *opencodeHarness) toolMessages() []string {
	h.t.Helper()
	var out []string
	for _, entry := range readJSONLines(h.t, h.stubLogPath) {
		if entry["kind"] != "request" || !logStatusOK(entry) {
			continue
		}
		body, ok := entry["body"].(map[string]any)
		if !ok {
			continue
		}
		messages, _ := body["messages"].([]any)
		for _, raw := range messages {
			message, ok := raw.(map[string]any)
			if !ok || message["role"] != "tool" {
				continue
			}
			if text, ok := message["content"].(string); ok {
				out = append(out, text)
			}
		}
	}
	return out
}

// WaitToolMessageContains waits until a chat tool-result message contains text,
// which proves the tool call reached the program that answered it.
func (h *opencodeHarness) WaitToolMessageContains(text string, timeout time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, message := range h.toolMessages() {
			if strings.Contains(message, text) {
				return
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no tool result contained %q within %s; stub log tail:\n%s", text, timeout, h.stubTail())
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// stubTail returns the last request-log lines, for a failure message.
func (h *opencodeHarness) stubTail() string {
	data, err := os.ReadFile(h.stubLogPath)
	if err != nil {
		return err.Error()
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) > 6 {
		lines = lines[len(lines)-6:]
	}
	return strings.Join(lines, "\n")
}

// startBroker runs the account's Broker in the container and waits for its
// local socket, so `peers mcp` tools such as get_config can answer.
func (h *opencodeHarness) startBroker() {
	h.t.Helper()
	if err := h.c.StartDaemon([]string{"HOME=" + h.c.Path("home")}, "broker.log", h.c.Path("bin/peers-broker"), "run"); err != nil {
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

// ServiceRecordPath returns the host path of the background service's record.
func (h *opencodeHarness) ServiceRecordPath() string {
	return h.c.HostPath("state/opencode/service.json")
}

// WaitServiceRecord waits for the background service to write its record.
func (h *opencodeHarness) WaitServiceRecord(timeout time.Duration) {
	h.t.Helper()
	driver.WaitFor(h.t, timeout, "the opencode service record", func() (bool, error) {
		_, err := os.Stat(h.ServiceRecordPath())
		return err == nil, nil
	})
}

// opencodeServiceRecord is the record the background service writes: its URL,
// its Basic authentication password and its pid.
type opencodeServiceRecord struct {
	URL      string `json:"url"`
	Password string `json:"password"`
	PID      int    `json:"pid"`
}

// readServiceRecord reads the background service's record.
func (h *opencodeHarness) readServiceRecord() (opencodeServiceRecord, error) {
	var rec opencodeServiceRecord
	data, err := os.ReadFile(h.ServiceRecordPath())
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return rec, fmt.Errorf("parsing %s: %w", h.ServiceRecordPath(), err)
	}
	if rec.URL == "" || rec.Password == "" {
		return rec, fmt.Errorf("%s names no url or password", h.ServiceRecordPath())
	}
	return rec, nil
}

// serviceAPIGet calls a GET route of the background service with the record's
// credentials. The password is never logged.
func (h *opencodeHarness) serviceAPIGet(t *testing.T, path string) string {
	t.Helper()
	rec, err := h.readServiceRecord()
	if err != nil {
		t.Fatalf("reading the service record: %v", err)
	}
	out, err := h.c.Exec(nil, "curl", "-sS", "--max-time", "10",
		"-u", "opencode:"+rec.Password, strings.TrimRight(rec.URL, "/")+path)
	if err != nil {
		t.Fatalf("GET %s on the opencode service: %v\n%s", path, err, out)
	}
	return out
}

// opencodeSessionInfo is one session the background service reports.
type opencodeSessionInfo struct {
	ID       string `json:"id"`
	ParentID string `json:"parentID"`
}

// sessions lists the background service's sessions.
func (h *opencodeHarness) sessions(t *testing.T) []opencodeSessionInfo {
	t.Helper()
	out := h.serviceAPIGet(t, "/api/session")
	var list struct {
		Data []opencodeSessionInfo `json:"data"`
	}
	if err := json.Unmarshal([]byte(out), &list); err != nil {
		t.Fatalf("decoding the session list %.300q: %v", out, err)
	}
	return list.Data
}

// waitSingleSession waits until the service reports exactly one session and
// returns its id.
func (h *opencodeHarness) waitSingleSession(t *testing.T, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		sessions := h.sessions(t)
		if len(sessions) == 1 {
			return sessions[0].ID
		}
		if time.Now().After(deadline) {
			t.Fatalf("the opencode service reported %d sessions within %s, want exactly one", len(sessions), timeout)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// startPrivateServer starts `opencode serve` without --service and returns the
// URL and password it reports. A TUI attaches to it with --server and the
// password in OPENCODE_PASSWORD. Its sessions' MCP server processes are not
// children of the account's background service, so the session is served by a
// private server.
func (h *opencodeHarness) startPrivateServer() (url, password string) {
	h.t.Helper()
	if err := os.MkdirAll(h.c.HostPath("private"), 0o755); err != nil {
		h.t.Fatalf("creating the private server directory: %v", err)
	}
	if err := h.c.StartDaemon(h.env(), "private/serve.log", opencodeBin, "serve", "--port", "0"); err != nil {
		h.t.Fatalf("starting a private opencode server: %v", err)
	}
	driver.WaitFor(h.t, 60*time.Second, "the private opencode server's URL and password", func() (bool, error) {
		data, err := os.ReadFile(h.c.HostPath("private/serve.log"))
		if err != nil {
			return false, nil
		}
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if rest, ok := strings.CutPrefix(line, "server listening on "); ok {
				url = rest
			}
			if rest, ok := strings.CutPrefix(line, "server password "); ok {
				password = rest
			}
		}
		return url != "" && password != "", nil
	})
	return url, password
}

// startBrokerWithRelays writes the account home's relay entries and starts the
// Broker, so a scenario pairs it through a relay.
func (h *opencodeHarness) startBrokerWithRelays(relaysYAML string) {
	h.t.Helper()
	peers := h.c.HostPath("home/.peers")
	if err := os.MkdirAll(peers, 0o700); err != nil {
		h.t.Fatalf("creating the account peers directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(peers, "relays.yaml"), []byte(relaysYAML), 0o600); err != nil {
		h.t.Fatalf("writing the account relays.yaml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(peers, "config.yaml"), nil, 0o600); err != nil {
		h.t.Fatalf("writing the account config.yaml: %v", err)
	}
	h.startBroker()
}

// redirectServiceRecord makes the MCP server read the service record through
// the state-mcp link. The link starts at the service's own state directory, and
// a scenario retargets it to present another record without touching the
// service's.
func (h *opencodeHarness) redirectServiceRecord() {
	h.t.Helper()
	if err := os.Symlink("state", h.c.HostPath("state-mcp")); err != nil {
		h.t.Fatalf("creating the service-record link: %v", err)
	}
	h.opts.mcpEnv = map[string]string{"XDG_STATE_HOME": h.c.Path("state-mcp")}
	h.writeConfig()
}

// retargetServiceRecord points the service-record link at target, a path
// relative to the mounted root.
func (h *opencodeHarness) retargetServiceRecord(target string) {
	h.t.Helper()
	link := h.c.HostPath("state-mcp")
	if err := os.Remove(link); err != nil {
		h.t.Fatalf("removing the service-record link: %v", err)
	}
	if err := os.Symlink(target, link); err != nil {
		h.t.Fatalf("retargeting the service-record link to %s: %v", target, err)
	}
}

// writeServiceRecord writes a service record at <dir>/opencode/service.json.
func (h *opencodeHarness) writeServiceRecord(dir, url, password string, pid int) {
	h.t.Helper()
	path := h.c.HostPath(filepath.Join(dir, "opencode"))
	if err := os.MkdirAll(path, 0o755); err != nil {
		h.t.Fatalf("creating %s: %v", dir, err)
	}
	body := fmt.Sprintf(`{"url":%s,"password":%s,"pid":%d}`, strconv.Quote(url), strconv.Quote(password), pid)
	if err := os.WriteFile(filepath.Join(path, "service.json"), []byte(body), 0o644); err != nil {
		h.t.Fatalf("writing the service record in %s: %v", dir, err)
	}
}

// setSendTimeLimit writes the account's Broker configuration with a send time
// limit, before the Broker starts.
func (h *opencodeHarness) setSendTimeLimit(limit time.Duration) {
	h.t.Helper()
	dir := h.c.HostPath("home/.peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		h.t.Fatalf("creating the account peers directory: %v", err)
	}
	body := "send:\n  request_timeout: " + limit.String() + "\n"
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(body), 0o600); err != nil {
		h.t.Fatalf("writing the Broker configuration: %v", err)
	}
}

// serviceSyntheticStatus posts one synthetic request to the service and returns
// the response status. A 200 adds the message to the session, so a caller uses
// it only where a refusal is expected.
func (h *opencodeHarness) serviceSyntheticStatus(t *testing.T, url, password, sessionID string) int {
	t.Helper()
	id := "msg_probe_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	body := fmt.Sprintf(`{"id":%s,"text":"status probe","description":"status probe","delivery":"steer","resume":true}`, strconv.Quote(id))
	out, err := h.c.Exec(nil, "curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "10",
		"-u", "opencode:"+password, "-X", "POST", "-H", "Content-Type: application/json",
		"-d", body, strings.TrimRight(url, "/")+"/api/session/"+sessionID+"/synthetic")
	if err != nil {
		t.Fatalf("POST a synthetic request to %s: %v\n%s", url, err, out)
	}
	status, err := strconv.Atoi(strings.TrimSpace(out))
	if err != nil {
		t.Fatalf("the synthetic request to %s answered %q, not a status code: %v", url, out, err)
	}
	return status
}

// createServiceSession creates a session on the service and returns its id.
func (h *opencodeHarness) createServiceSession(t *testing.T, url, password string) string {
	t.Helper()
	out, err := h.c.Exec(nil, "curl", "-sS", "--max-time", "10", "-u", "opencode:"+password,
		"-X", "POST", "-H", "Content-Type: application/json", "-d", "{}", strings.TrimRight(url, "/")+"/api/session")
	if err != nil {
		t.Fatalf("creating a session on the service: %v\n%s", err, out)
	}
	var answer struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(out), &answer); err != nil || answer.Data.ID == "" {
		t.Fatalf("the session answer %.300q did not name an id: %v", out, err)
	}
	return answer.Data.ID
}

// deleteServiceSession deletes a session on the service.
func (h *opencodeHarness) deleteServiceSession(t *testing.T, url, password, sessionID string) {
	t.Helper()
	out, err := h.c.Exec(nil, "curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "10",
		"-u", "opencode:"+password, "-X", "DELETE", strings.TrimRight(url, "/")+"/api/session/"+sessionID)
	if err != nil {
		t.Fatalf("deleting session %s: %v\n%s", sessionID, err, out)
	}
	switch strings.TrimSpace(out) {
	case "200", "204":
	default:
		t.Fatalf("deleting session %s answered %q, want 200 or 204", sessionID, out)
	}
}

// startIsolatedServer starts `opencode serve` with its own data, state and
// cache directories, so it knows none of the background service's sessions.
func (h *opencodeHarness) startIsolatedServer(t *testing.T, name string) (url, password string) {
	t.Helper()
	for _, dir := range []string{"data", "state", "cache"} {
		if err := os.MkdirAll(h.c.HostPath(name+"/"+dir), 0o755); err != nil {
			t.Fatalf("creating %s/%s: %v", name, dir, err)
		}
	}
	env := h.env(
		"XDG_DATA_HOME="+h.c.Path(name+"/data"),
		"XDG_STATE_HOME="+h.c.Path(name+"/state"),
		"XDG_CACHE_HOME="+h.c.Path(name+"/cache"),
	)
	if err := h.c.StartDaemon(env, name+"/serve.log", opencodeBin, "serve", "--port", "0"); err != nil {
		t.Fatalf("starting the isolated opencode service: %v", err)
	}
	driver.WaitFor(t, 60*time.Second, "the isolated opencode service's URL and password", func() (bool, error) {
		data, err := os.ReadFile(h.c.HostPath(name + "/serve.log"))
		if err != nil {
			return false, nil
		}
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if rest, ok := strings.CutPrefix(line, "server listening on "); ok {
				url = rest
			}
			if rest, ok := strings.CutPrefix(line, "server password "); ok {
				password = rest
			}
		}
		return url != "" && password != "", nil
	})
	return url, password
}

// tcpAttemptFails returns the container's count of failed TCP connection
// attempts.
func (h *opencodeHarness) tcpAttemptFails(t *testing.T) int {
	t.Helper()
	out, err := h.c.Exec(nil, "cat", "/proc/net/snmp")
	if err != nil {
		t.Fatalf("reading /proc/net/snmp: %v\n%s", err, out)
	}
	lines := strings.Split(out, "\n")
	for i := 0; i+1 < len(lines); i++ {
		if !strings.HasPrefix(lines[i], "Tcp:") || !strings.Contains(lines[i], "AttemptFails") {
			continue
		}
		fields := strings.Fields(lines[i+1])
		if len(fields) < 8 {
			break
		}
		n, err := strconv.Atoi(fields[7])
		if err != nil {
			t.Fatalf("AttemptFails %q is not a number: %v", fields[7], err)
		}
		return n
	}
	t.Fatalf("no Tcp AttemptFails line in /proc/net/snmp:\n%s", out)
	return 0
}

// buildRefusalProxy builds the refusal proxy into the scenario.
func (h *opencodeHarness) buildRefusalProxy() {
	h.t.Helper()
	driver.BuildProgram(h.t, "./test/realagent/opencodeproxy", h.c.HostPath("bin/opencodeproxy"))
}

// startRefusalProxy starts the refusal proxy in the container and returns its
// loopback port.
func (h *opencodeHarness) startRefusalProxy(t *testing.T, name string, args ...string) int {
	t.Helper()
	dir := "proxy-" + name
	if err := os.MkdirAll(h.c.HostPath(dir), 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	full := append([]string{"-listen", "127.0.0.1:0", "-port-file", h.c.Path(dir + "/port")}, args...)
	if err := h.c.StartDaemon(nil, dir+"/stdout.log", h.c.Path("bin/opencodeproxy"), full...); err != nil {
		t.Fatalf("starting the %s proxy: %v", name, err)
	}
	portFile := h.c.HostPath(dir + "/port")
	deadline := time.Now().Add(30 * time.Second)
	for {
		if data, err := os.ReadFile(portFile); err == nil {
			if port, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
				return port
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the %s proxy wrote no port within 30s; log:\n%s", name, readScenarioFile(t, h.c.HostPath(dir+"/stdout.log")))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// stubCarries reports whether any logged chat request carries text.
func (h *opencodeHarness) stubCarries(text string) bool {
	h.t.Helper()
	for _, body := range h.chatRequests() {
		if requestContains(body, text) {
			return true
		}
	}
	return false
}

// readScenarioFile reads a file in the scenario and fails the test when it
// cannot.
func readScenarioFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}

// readJSONLines reads a JSON-lines log, skipping a last line without its
// newline because it is a write in progress.
func readJSONLines(t *testing.T, path string) []map[string]any {
	t.Helper()
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatalf("opening %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	var out []map[string]any
	reader := bufio.NewReader(f)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				t.Fatalf("reading %s: %v", path, err)
			}
			return out
		}
		if line = strings.TrimSpace(line); line != "" {
			var entry map[string]any
			if jsonErr := json.Unmarshal([]byte(line), &entry); jsonErr != nil {
				t.Fatalf("log line in %s is not JSON: %v\n%s", path, jsonErr, line)
			}
			out = append(out, entry)
		}
	}
}
