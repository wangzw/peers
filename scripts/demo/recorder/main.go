package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// The demo's fixed addresses and the tmux server every container uses.
const tmuxServer = "demo"

// The durations of the prototype's first scenes, from the storyboard.
// They are read from the storyboard; these are the markers the choreography
// waits on.
const (
	claudeStartMS  = 7500
	pairingStartMS = 10200
	scene2EndMS    = 19000
)

// Frame is one capture of the two terminals. TimeMS is measured from the
// start of the recording.
type Frame struct {
	TimeMS int64  `json:"t_ms"`
	Left   string `json:"left"`
	Right  string `json:"right"`
	Badge  bool   `json:"badge"`
}

// Narration is one spoken line and when it starts.
type Narration struct {
	StartMS int64  `json:"start_ms"`
	Text    string `json:"text"`
}

// Timeline is what the recorder hands the renderer.
type Timeline struct {
	Lang      string      `json:"lang"`
	LastScene int         `json:"last_scene"`
	Frames    []Frame     `json:"frames"`
	Narration []Narration `json:"narration"`
}

// runner holds what a recording run creates.
type runner struct {
	repo            string
	storyboardPath  string
	composePath     string
	hostContext     string
	rendererContext string
	runRoot         string
	lang            string
	lastScene       int
	keep            bool
	logger          *log.Logger
	storyboard      *Storyboard
	runDir          string
	project         string
	hostImage       string
	hostImageID     string
	builtHostImage  bool
	rendererImageID string
	builtRenderer   bool
	containers      map[string]string
	networkID       string
}

func main() {
	repo := flag.String("repo", ".", "repository root")
	storyboardPath := flag.String("storyboard", "", "storyboard file (default <repo>/scripts/demo/storyboard.yaml)")
	composePath := flag.String("compose", "", "compose file (default <repo>/scripts/demo/compose.yaml)")
	hostContext := flag.String("host-context", "", "host image build context (default <repo>/scripts/demo)")
	rendererContext := flag.String("renderer-context", "", "renderer image build context (default <repo>/scripts/demo/renderer)")
	runRoot := flag.String("out", "", "directory to put the run under (default the system temporary directory)")
	lang := flag.String("lang", "en", "narration and overlay language")
	lastScene := flag.Int("last-scene", 2, "last storyboard scene to record")
	keep := flag.Bool("keep", false, "keep the containers and images after a successful run")
	flag.Parse()

	r := &runner{
		repo:            *repo,
		storyboardPath:  *storyboardPath,
		composePath:     *composePath,
		hostContext:     *hostContext,
		rendererContext: *rendererContext,
		runRoot:         *runRoot,
		lang:            *lang,
		lastScene:       *lastScene,
		keep:            *keep,
		logger:          log.New(os.Stderr, "demo: ", log.LstdFlags),
		containers:      make(map[string]string),
	}
	if err := r.defaults(); err != nil {
		r.logger.Fatal(err)
	}
	if err := r.run(); err != nil {
		r.logger.Fatal(err)
	}
}

// defaults fills the paths that are relative to the repository.
func (r *runner) defaults() error {
	abs, err := filepath.Abs(r.repo)
	if err != nil {
		return err
	}
	r.repo = abs
	if r.storyboardPath == "" {
		r.storyboardPath = filepath.Join(abs, "scripts", "demo", "storyboard.yaml")
	}
	if r.composePath == "" {
		r.composePath = filepath.Join(abs, "scripts", "demo", "compose.yaml")
	}
	if r.hostContext == "" {
		r.hostContext = filepath.Join(abs, "scripts", "demo")
	}
	if r.rendererContext == "" {
		r.rendererContext = filepath.Join(abs, "scripts", "demo", "renderer")
	}
	if r.lang != "en" && r.lang != "zh" {
		return fmt.Errorf("unknown language %q", r.lang)
	}
	if r.lastScene > 2 {
		return fmt.Errorf("this build records scenes 0 to 2 only; scene %d needs its stub script", r.lastScene)
	}
	return nil
}

// run records and renders one demo, removing what it created unless keep is
// set.
func (r *runner) run() error {
	storyboard, err := LoadStoryboard(r.storyboardPath)
	if err != nil {
		return err
	}
	r.storyboard = storyboard

	runDir, err := os.MkdirTemp(r.runRoot, "peers-demo-")
	if err != nil {
		return err
	}
	r.runDir = runDir
	r.logger.Printf("run directory %s", runDir)

	var recordingErr error
	defer func() {
		if !r.keep || recordingErr != nil {
			r.cleanup()
		}
	}()

	if err := r.prepare(); err != nil {
		recordingErr = err
		return err
	}
	if err := r.start(); err != nil {
		recordingErr = err
		return err
	}
	frames, err := r.record()
	if err != nil {
		recordingErr = err
		return err
	}
	if err := r.writeTimeline(frames); err != nil {
		recordingErr = err
		return err
	}
	if err := r.render(); err != nil {
		recordingErr = err
		return err
	}
	r.logger.Printf("prototype: %s", filepath.Join(r.runDir, "out"))
	return nil
}

// prepare writes each host's runtime directory and builds the binaries and the
// host image.
func (r *runner) prepare() error {
	for _, name := range []string{"left", "right"} {
		host := r.storyboard.Hosts[name]
		base := filepath.Join(r.runDir, host.Hostname)
		for _, dir := range []string{"bin", "demo", "stub", "tmux", ".claude", ".peers"} {
			if err := os.MkdirAll(filepath.Join(base, dir), 0o755); err != nil {
				return err
			}
		}
		if err := os.Chmod(filepath.Join(base, ".peers"), 0o700); err != nil {
			return err
		}
		if err := r.writeHostConfig(base, host); err != nil {
			return err
		}
		if err := writeControl(filepath.Join(base, "stub", "control.json"), nil, "", nil, 0); err != nil {
			return err
		}
	}
	if err := r.buildBinaries(); err != nil {
		return err
	}
	tag, id, built, err := r.buildImage(
		"peers-demo-host",
		filepath.Join(r.hostContext, "Dockerfile"),
		r.hostContext,
		[]string{"entrypoint.sh", "orders.py", "checkout.py", filepath.Join("orders", "config.yaml")},
		map[string]string{"DEMO_CONFIG_MTIME": configMTime()},
	)
	if err != nil {
		return err
	}
	r.hostImage, r.hostImageID, r.builtHostImage = tag, id, built
	r.logger.Printf("host image %s (%s)", tag, short(id))
	return nil
}

// writeHostConfig writes the Claude Code configuration of one host: onboarding
// done, the workspace trusted, and the peers MCP server in user scope.
func (r *runner) writeHostConfig(base string, host Host) error {
	config := map[string]any{
		"hasCompletedOnboarding":               true,
		"hasResetAutoModeOptInForDefaultOffer": true,
		"hasSeenAutoDefaultNotice":             true,
		"hasSeenAutoDefaultNudge":              true,
		"projects": map[string]any{
			"/home/user/demo": map[string]any{
				"allowedTools":           []any{},
				"mcpContextUris":         []any{},
				"mcpServers":             map[string]any{},
				"enabledMcpjsonServers":  []any{},
				"disabledMcpjsonServers": []any{},
				"hasTrustDialogAccepted": true,
			},
		},
		"mcpServers": map[string]any{
			"peer": map[string]any{
				"type":    "stdio",
				"command": "/home/user/bin/peers",
				"args":    []any{"mcp", "--agent-type", "claude-code"},
				"env":     map[string]any{},
			},
		},
	}
	if err := writeJSON(filepath.Join(base, ".claude", ".claude.json"), config); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(base, ".claude", "settings.json"), map[string]any{
		"theme": "dark",
		"permissions": map[string]any{
			"defaultMode": "manual",
		},
	}); err != nil {
		return err
	}
	broker := []byte(fmt.Sprintf("broker:\n  alias: %s\nupdate:\n  check: false\n", host.Hostname))
	if err := os.WriteFile(filepath.Join(base, ".peers", "config.yaml"), broker, 0o600); err != nil {
		return err
	}
	return nil
}

// buildBinaries cross-builds the peers binary and the stub model for each host.
func (r *runner) buildBinaries() error {
	for _, name := range []string{"left", "right"} {
		bin := filepath.Join(r.runDir, r.storyboard.Hosts[name].Hostname, "bin")
		peers := filepath.Join(bin, "peers")
		if err := r.goBuild("./cmd/peers", peers); err != nil {
			return err
		}
		stub := filepath.Join(bin, "stubmodel")
		if err := r.goBuild("./test/realagent/stubmodel", stub); err != nil {
			return err
		}
		for _, program := range []string{"peers-broker", "peers-relay"} {
			if err := os.Symlink("peers", filepath.Join(bin, program)); err != nil && !errors.Is(err, os.ErrExist) {
				return err
			}
		}
	}
	return nil
}

func (r *runner) goBuild(pkg, out string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-o", out, pkg)
	cmd.Dir = r.repo
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+runtime.GOARCH)
	if data, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("building %s: %w\n%s", pkg, err, strings.TrimSpace(string(data)))
	}
	return nil
}

// start brings the compose project up and starts one interactive shell per
// host.
func (r *runner) start() error {
	r.project = fmt.Sprintf("peers-demo-%d", os.Getpid())
	if out, err := r.compose(context.Background(), "up", "-d", "--quiet-pull"); err != nil {
		return fmt.Errorf("compose up: %w\n%s", err, out)
	}
	for _, name := range []string{"left", "right"} {
		host := r.storyboard.Hosts[name]
		out, err := r.compose(context.Background(), "ps", "-q", host.Hostname)
		if err != nil {
			return fmt.Errorf("compose ps %s: %w\n%s", host.Hostname, err, out)
		}
		id := strings.TrimSpace(out)
		if id == "" {
			return fmt.Errorf("no container for %s", host.Hostname)
		}
		r.containers[name] = id
		ipOut, err := r.dockerOutput(context.Background(),
			"inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", id)
		if err != nil {
			return fmt.Errorf("reading the address of %s: %w\n%s", host.Hostname, err, ipOut)
		}
		host.IP = strings.TrimSpace(ipOut)
		r.storyboard.Hosts[name] = host
		r.logger.Printf("%s container %s at %s", host.Hostname, short(id), host.IP)
	}
	if out, err := r.dockerOutput(context.Background(), "network", "ls",
		"--filter", "label=com.docker.compose.project="+r.project,
		"--filter", "label=com.docker.compose.network=demo",
		"--format", "{{.ID}}"); err == nil {
		r.networkID = strings.TrimSpace(out)
	}
	if r.networkID != "" {
		r.logger.Printf("network %s", short(r.networkID))
	}

	for _, name := range []string{"left", "right"} {
		host := r.storyboard.Hosts[name]
		base := filepath.Join(r.runDir, host.Hostname)
		portFile := filepath.Join(base, "stub", "port")
		if err := waitFor(context.Background(), 60*time.Second, "the stub model's port", func() (bool, error) {
			_, err := os.Stat(portFile)
			return err == nil, nil
		}); err != nil {
			return err
		}
		if err := r.waitBroker(name); err != nil {
			return err
		}
		port, err := os.ReadFile(portFile)
		if err != nil {
			return err
		}
		env := []string{
			"HOME=/home/user",
			"CLAUDE_CONFIG_DIR=/home/user/.claude",
			"TERM=xterm-256color",
			"LANG=C.UTF-8",
			"PATH=/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin",
			"ANTHROPIC_BASE_URL=http://127.0.0.1:" + strings.TrimSpace(string(port)),
			"ANTHROPIC_AUTH_TOKEN=stub-placeholder-token",
			"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
			"DISABLE_AUTOUPDATER=1",
			"DISABLE_UPDATES=1",
			"ENABLE_TOOL_SEARCH=false",
		}
		args := []string{"new-session", "-d", "-s", host.Session, "-x", "100", "-y", "32",
			"-c", "/home/user/demo", "env"}
		args = append(args, env...)
		args = append(args, "bash", "--norc", "--noprofile", "-i")
		if out, err := r.tmux(name, args...); err != nil {
			return fmt.Errorf("starting %s shell: %w\n%s", host.Hostname, err, out)
		}
		if out, err := r.tmux(name, "set-option", "-g", "focus-events", "on"); err != nil {
			return fmt.Errorf("setting focus-events in %s: %w\n%s", host.Hostname, err, out)
		}
		prompt := fmt.Sprintf("export PS1='user@%s:~/demo$ '; clear", host.Hostname)
		if out, err := r.tmux(name, "send-keys", "-t", host.Session, "-l", prompt); err != nil {
			return fmt.Errorf("setting the prompt of %s: %w\n%s", host.Hostname, err, out)
		}
		if out, err := r.tmux(name, "send-keys", "-t", host.Session, "Enter"); err != nil {
			return fmt.Errorf("pressing Enter in %s: %w\n%s", host.Hostname, err, out)
		}
	}
	// Let the cleared prompts settle before the recording starts.
	time.Sleep(500 * time.Millisecond)
	return nil
}

func (r *runner) waitBroker(name string) error {
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	return waitFor(context.Background(), 60*time.Second, "the Broker's local socket", func() (bool, error) {
		_, err := r.dockerExec(name, "test", "-S", socket)
		return err == nil, nil
	})
}

// record captures the terminal portion of the recording while driving the
// scenes.
func (r *runner) record() ([]Frame, error) {
	start := time.Now()
	end := time.Duration(r.storyboard.DurationMS(r.lastScene)) * time.Millisecond
	scene1 := time.Duration(sceneStartMS(r.storyboard, 1)) * time.Millisecond
	var waiting atomic.Bool
	actionErr := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), end+45*time.Second)
	defer cancel()
	go func() { actionErr <- r.drive(ctx, start, &waiting) }()

	frames := make([]Frame, 0, 200)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return frames, fmt.Errorf("the recording did not reach its end: %w", ctx.Err())
		case <-ticker.C:
			tms := time.Since(start).Milliseconds()
			if tms >= scene1.Milliseconds() && tms <= end.Milliseconds() {
				left, err := r.capture("left")
				if err != nil {
					return frames, err
				}
				right, err := r.capture("right")
				if err != nil {
					return frames, err
				}
				frames = append(frames, Frame{TimeMS: tms, Left: left, Right: right, Badge: waiting.Load()})
			}
			if tms > end.Milliseconds() {
				select {
				case err := <-actionErr:
					return frames, err
				case <-ctx.Done():
					return frames, fmt.Errorf("the scene actions did not finish: %w", ctx.Err())
				}
			}
		}
	}
}

// drive types the scene's inputs at their storyboard times and waits for the
// screens the scene expects.
func (r *runner) drive(ctx context.Context, start time.Time, waiting *atomic.Bool) error {
	scene1 := r.storyboard.Scene(1)
	leftInput := scene1.Inputs[0].Text
	rightInput := scene1.Inputs[1].Text
	if err := sleepUntil(ctx, start.Add(claudeStartMS*time.Millisecond)); err != nil {
		return err
	}
	waiting.Store(true)
	if err := r.typeLine("left", leftInput); err != nil {
		return err
	}
	if err := r.typeLine("right", rightInput); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "left", "manual mode on", 90*time.Second); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "right", "manual mode on", 90*time.Second); err != nil {
		return err
	}
	waiting.Store(false)

	if err := sleepUntil(ctx, start.Add(pairingStartMS*time.Millisecond)); err != nil {
		return err
	}
	if err := r.writeSceneControl("left", 2); err != nil {
		return err
	}
	waiting.Store(true)
	if err := r.typeLine("left", r.storyboard.Scene(2).Inputs[0].Text); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "left", "Do you want to proceed?", 60*time.Second); err != nil {
		return err
	}
	waiting.Store(false)
	// Let the prompt stay on screen long enough to read before approving it.
	time.Sleep(500 * time.Millisecond)
	if err := r.sendKey("left", "Enter"); err != nil {
		return err
	}
	waiting.Store(true)
	if err := r.waitScreen(ctx, "left", "I created a one-time pairing key", 60*time.Second); err != nil {
		return err
	}
	waiting.Store(false)
	return sleepUntil(ctx, start.Add(scene2EndMS*time.Millisecond))
}

// writeSceneControl writes one scene's replies into a host's stub control
// file. The file is replaced in one rename, because the stub re-reads it while
// requests are in flight.
func (r *runner) writeSceneControl(name string, sceneID int) error {
	scene := r.storyboard.Scene(sceneID)
	var rule *Reply
	var after *Reply
	for i := range scene.Replies {
		reply := &scene.Replies[i]
		if reply.Host != name {
			continue
		}
		if reply.When != "" && rule == nil {
			rule = reply
		}
		if reply.AfterToolText != "" && after == nil {
			after = reply
		}
	}
	path := filepath.Join(r.runDir, r.storyboard.Hosts[name].Hostname, "stub", "control.json")
	hold := 0
	if rule != nil {
		hold = rule.HoldMS
	} else if after != nil {
		hold = after.HoldMS
	}
	return writeControl(path, rule, replyAfterText(after), replyAfterValues(after), hold)
}

func replyAfterText(reply *Reply) string {
	if reply == nil {
		return ""
	}
	return reply.AfterToolText
}

func replyAfterValues(reply *Reply) map[string]string {
	if reply == nil {
		return nil
	}
	return reply.AfterToolValues
}

// capture returns a session's visible screen with its escape sequences.
func (r *runner) capture(name string) (string, error) {
	host := r.storyboard.Hosts[name]
	return r.tmux(name, "capture-pane", "-p", "-e", "-t", host.Session)
}

// screenContains reports whether a session's plain screen contains want.
func (r *runner) screenContains(name, want string) (bool, error) {
	host := r.storyboard.Hosts[name]
	out, err := r.tmux(name, "capture-pane", "-p", "-t", host.Session)
	if err != nil {
		return false, err
	}
	return strings.Contains(out, want), nil
}

func (r *runner) waitScreen(ctx context.Context, name, want string, timeout time.Duration) error {
	return waitFor(ctx, timeout, "the screen of "+name+" to show "+strconv.Quote(want), func() (bool, error) {
		return r.screenContains(name, want)
	})
}

func (r *runner) typeLine(name, text string) error {
	host := r.storyboard.Hosts[name]
	if out, err := r.tmux(name, "send-keys", "-t", host.Session, "-l", text); err != nil {
		return fmt.Errorf("typing into %s: %w\n%s", name, err, out)
	}
	time.Sleep(300 * time.Millisecond)
	return r.sendKey(name, "Enter")
}

func (r *runner) sendKey(name, key string) error {
	host := r.storyboard.Hosts[name]
	if out, err := r.tmux(name, "send-keys", "-t", host.Session, key); err != nil {
		return fmt.Errorf("sending %s to %s: %w\n%s", key, name, err, out)
	}
	return nil
}

// writeTimeline writes the storyboard, the capture timeline and the narration.
func (r *runner) writeTimeline(frames []Frame) error {
	storyboardJSON, err := json.Marshal(r.storyboard)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(r.runDir, "storyboard.json"), storyboardJSON, 0o644); err != nil {
		return err
	}
	narration := make([]Narration, 0, 8)
	start := int64(0)
	for _, scene := range r.storyboard.Scenes {
		if scene.ID > r.lastScene {
			break
		}
		text := scene.Narration[r.lang]
		if text == "" {
			text = strings.Join(scene.Caption[r.lang], " ")
		}
		if text != "" {
			narration = append(narration, Narration{StartMS: start + 300, Text: text})
		}
		start += int64(scene.DurationMS)
	}
	timeline := Timeline{Lang: r.lang, LastScene: r.lastScene, Frames: frames, Narration: narration}
	data, err := json.Marshal(timeline)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.runDir, "timeline.json"), data, 0o644)
}

// render builds the renderer image and runs it over the run directory.
func (r *runner) render() error {
	tag, id, built, err := r.buildImage(
		"peers-demo-renderer",
		filepath.Join(r.rendererContext, "Dockerfile"),
		r.rendererContext,
		[]string{"render.py"},
		nil,
	)
	if err != nil {
		return err
	}
	r.rendererImageID, r.builtRenderer = id, built
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	args := []string{
		"run", "--rm",
		"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"-e", "HOME=/work",
		"-e", "XDG_CONFIG_HOME=/work/.config",
		"-v", r.runDir + ":/work",
		tag,
		"--workdir", "/work",
		"--lang", r.lang,
		"--out", "/work/out",
	}
	cmd := exec.CommandContext(ctx, "docker", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("rendering: %w\n%s", err, strings.TrimSpace(string(out)))
	}
	r.logger.Printf("%s", strings.TrimSpace(string(out)))
	return nil
}

// buildImage builds a tagged image and reports its id and whether this run
// built it. The tag names the content, so a changed file rebuilds it.
func (r *runner) buildImage(name, dockerfile, contextDir string, sources []string, buildArgs map[string]string) (tag, id string, built bool, err error) {
	files := append([]string{dockerfile}, sourcePaths(contextDir, sources)...)
	hash := sha256.New()
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return "", "", false, err
		}
		_, _ = hash.Write(data)
	}
	tag = fmt.Sprintf("%s:%s", name, hex.EncodeToString(hash.Sum(nil))[:12])
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	if out, err := r.dockerOutput(ctx, "image", "inspect", tag, "--format", "{{.Id}}"); err == nil {
		return tag, strings.TrimSpace(out), false, nil
	}
	args := []string{"build", "-t", tag, "-f", dockerfile}
	for key, value := range buildArgs {
		args = append(args, "--build-arg", key+"="+value)
	}
	args = append(args, contextDir)
	cmd := exec.CommandContext(ctx, "docker", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", "", false, fmt.Errorf("building %s: %w\n%s", tag, err, strings.TrimSpace(string(out)))
	}
	idOut, err := r.dockerOutput(context.Background(), "image", "inspect", tag, "--format", "{{.Id}}")
	if err != nil {
		return "", "", false, err
	}
	return tag, strings.TrimSpace(idOut), true, nil
}

func (r *runner) compose(ctx context.Context, args ...string) (string, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
	}
	full := append([]string{"compose", "-p", r.project, "-f", r.composePath}, args...)
	cmd := exec.CommandContext(ctx, "docker", full...)
	cmd.Env = append(os.Environ(),
		"DEMO_IMAGE="+r.hostImage,
		"DEMO_UID="+strconv.Itoa(os.Getuid()),
		"DEMO_GID="+strconv.Itoa(os.Getgid()),
		"DEMO_RUN_DIR="+r.runDir,
	)
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (r *runner) tmux(name string, args ...string) (string, error) {
	full := append([]string{"exec", "-e", "TMUX_TMPDIR=/home/user/tmux", r.containers[name], "tmux", "-L", tmuxServer}, args...)
	return r.dockerOutput(context.Background(), full...)
}

func (r *runner) dockerExec(name string, args ...string) (string, error) {
	full := append([]string{"exec", r.containers[name]}, args...)
	return r.dockerOutput(context.Background(), full...)
}

func (r *runner) dockerOutput(ctx context.Context, args ...string) (string, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
	}
	cmd := exec.CommandContext(ctx, "docker", args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// sourcePaths resolves a build context's source files.
func sourcePaths(contextDir string, sources []string) []string {
	out := make([]string, 0, len(sources))
	for _, source := range sources {
		out = append(out, filepath.Join(contextDir, source))
	}
	return out
}

// cleanup removes the compose project, the network and the images this run
// built.
func (r *runner) cleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if r.project != "" {
		if out, err := r.compose(ctx, "down", "--remove-orphans"); err != nil {
			r.logger.Printf("compose down: %v\n%s", err, out)
		}
	}
	if r.builtHostImage && r.hostImageID != "" {
		if out, err := r.dockerOutput(ctx, "image", "rm", "-f", r.hostImageID); err != nil {
			r.logger.Printf("removing the host image: %v\n%s", err, out)
		} else {
			r.logger.Printf("removed host image %s", short(r.hostImageID))
		}
	}
	if r.builtRenderer && r.rendererImageID != "" {
		if out, err := r.dockerOutput(ctx, "image", "rm", "-f", r.rendererImageID); err != nil {
			r.logger.Printf("removing the renderer image: %v\n%s", err, out)
		} else {
			r.logger.Printf("removed renderer image %s", short(r.rendererImageID))
		}
	}
}

// writeControl writes the stub's control file atomically. A nil rule answers
// with the stub's defaults.
func writeControl(path string, rule *Reply, afterText string, afterValues map[string]string, holdMS int) error {
	control := map[string]any{
		"default_text":      "STUB-REPLY-OK",
		"after_tool_text":   "STUB-REPLY-AFTER-TOOL",
		"after_tool_values": afterValues,
		"hold_ms":           holdMS,
		"rules":             []any{},
	}
	if afterText != "" {
		control["after_tool_text"] = afterText
	}
	if rule != nil {
		entry := map[string]any{"when": rule.When}
		if rule.Tool != nil {
			entry["tool"] = map[string]any{
				"match_name": rule.Tool.MatchName,
				"arguments":  rule.Tool.Arguments,
			}
		}
		control["rules"] = []any{entry}
	}
	data, err := json.MarshalIndent(control, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// waitFor polls cond until it succeeds or the timeout passes.
func waitFor(ctx context.Context, timeout time.Duration, what string, cond func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		ok, err := cond()
		if ok {
			return nil
		}
		lastErr = err
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s waiting for %s (last error: %v)", timeout, what, lastErr)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func sleepUntil(ctx context.Context, when time.Time) error {
	delay := time.Until(when)
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// sceneStartMS returns the start offset of one storyboard scene.
func sceneStartMS(storyboard *Storyboard, id int) int {
	start := 0
	for _, scene := range storyboard.Scenes {
		if scene.ID == id {
			return start
		}
		start += scene.DurationMS
	}
	return start
}

// configMTime is the moment the storyboard calls 02:25 today.
func configMTime() string {
	return time.Now().UTC().Format("2006-01-02") + " 02:25:00"
}

func short(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
