package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// The demo's fixed tmux server, and the terminal size of each pane. The left
// pane is 75 columns and the right pane 74: the 2026-11-22 recording drew the
// right pane one column narrower, so its body wraps a word earlier and its
// header rule and message band stop at the same place. Both panes are 38 rows.
const (
	tmuxServer = "demo"
	leftCols   = 75
	rightCols  = 74
	ROWS       = 38
)

// paneCols returns the column count of one host's terminal.
func paneCols(name string) int {
	if name == "right" {
		return rightCols
	}
	return leftCols
}

// Frame is one capture of the two terminals. TimeMS is measured from the start
// of the recording, which is the start of scene 1.
type Frame struct {
	TimeMS             int64  `json:"t_ms"`
	Left               string `json:"left"`
	Right              string `json:"right"`
	LeftCursorX        int    `json:"left_cursor_x"`
	LeftCursorY        int    `json:"left_cursor_y"`
	RightCursorX       int    `json:"right_cursor_x"`
	RightCursorY       int    `json:"right_cursor_y"`
	LeftCursorVisible  bool   `json:"left_cursor_visible"`
	RightCursorVisible bool   `json:"right_cursor_visible"`
	Working            bool   `json:"working"`
}

// SceneSpan places one storyboard scene in the recording's real time. The
// renderer compresses the stretches a session spends working to fit the
// scene's storyboard length.
type SceneSpan struct {
	ID      int   `json:"id"`
	StartMS int64 `json:"start_ms"`
	EndMS   int64 `json:"end_ms"`
}

// Timeline is what the recorder hands the renderer.
type Timeline struct {
	Lang      string      `json:"lang"`
	LastScene int         `json:"last_scene"`
	Scenes    []SceneSpan `json:"scenes"`
	Frames    []Frame     `json:"frames"`
}

// runner holds what a recording run creates.
type runner struct {
	repo            string
	storyboardPath  string
	composePath     string
	hostContext     string
	rendererContext string
	runRoot         string
	outDir          string
	narrationDir    string
	langs           []string
	lastScene       int
	keep            bool
	logger          *log.Logger
	ctx             context.Context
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
	values          map[string]string
	scenes          []SceneSpan
	recordStart     time.Time
	// forceWorking marks frames working while the recorder is waiting out a
	// stretch the screen does not show as busy, such as Claude Code's first
	// launch, which the recording fast-forwards like a wait.
	forceWorking atomic.Bool
}

func main() {
	repo := flag.String("repo", ".", "repository root")
	storyboardPath := flag.String("storyboard", "", "storyboard file (default <repo>/scripts/demo/storyboard.yaml)")
	composePath := flag.String("compose", "", "compose file (default <repo>/scripts/demo/compose.yaml)")
	hostContext := flag.String("host-context", "", "host image build context (default <repo>/scripts/demo)")
	rendererContext := flag.String("renderer-context", "", "renderer image build context (default <repo>/scripts/demo/renderer)")
	runRoot := flag.String("run-root", "", "directory to put the run under (default the system temporary directory)")
	outDir := flag.String("out", "", "directory to write the demo files to (default <repo>/.tmp/demo)")
	narrationDir := flag.String("narration", "", "directory with the narration WAVs (default <repo>/scripts/demo/narration)")
	langs := flag.String("langs", "en,zh", "comma-separated narration and overlay languages")
	lastScene := flag.Int("last-scene", 7, "last storyboard scene to record")
	keep := flag.Bool("keep", false, "keep the containers, images and run directory after a successful run")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	r := &runner{
		repo:            *repo,
		storyboardPath:  *storyboardPath,
		composePath:     *composePath,
		hostContext:     *hostContext,
		rendererContext: *rendererContext,
		runRoot:         *runRoot,
		outDir:          *outDir,
		narrationDir:    *narrationDir,
		langs:           splitLangs(*langs),
		lastScene:       *lastScene,
		keep:            *keep,
		logger:          log.New(os.Stderr, "demo: ", log.LstdFlags),
		ctx:             ctx,
		containers:      make(map[string]string),
		values:          make(map[string]string),
	}
	if err := r.defaults(); err != nil {
		r.logger.Printf("error: %v", err)
		os.Exit(1)
	}
	if err := r.run(); err != nil {
		r.logger.Printf("error: %v", err)
		os.Exit(1)
	}
}

// splitLangs reads the language list.
func splitLangs(value string) []string {
	var out []string
	for _, lang := range strings.Split(value, ",") {
		lang = strings.TrimSpace(lang)
		if lang != "" {
			out = append(out, lang)
		}
	}
	return out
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
	if r.outDir == "" {
		r.outDir = filepath.Join(abs, ".tmp", "demo")
	}
	if r.narrationDir == "" {
		r.narrationDir = filepath.Join(abs, "scripts", "demo", "narration")
	} else if r.narrationDir, err = filepath.Abs(r.narrationDir); err != nil {
		return err
	}
	if len(r.langs) == 0 {
		return fmt.Errorf("no language named")
	}
	for _, lang := range r.langs {
		if lang != "en" && lang != "zh" {
			return fmt.Errorf("unknown language %q", lang)
		}
	}
	if r.lastScene < 0 || r.lastScene > 7 {
		return fmt.Errorf("last scene %d is not 0 to 7", r.lastScene)
	}
	return nil
}

// run records and renders one demo, removing what it created unless keep is
// set.
func (r *runner) run() (err error) {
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

	defer func() {
		if !r.keep || err != nil {
			r.cleanup()
		}
	}()

	if err := r.prepare(); err != nil {
		return err
	}
	if err := r.start(); err != nil {
		return err
	}
	// The isolation check runs before the capture starts, in a temporary
	// session that is then exited and cleared, so none of it can reach the film.
	if err := r.preflightIsolation(); err != nil {
		return err
	}
	frames, err := r.record()
	if err != nil {
		return err
	}
	if err := r.writeTimeline(frames); err != nil {
		return err
	}
	if err := r.writeManifest(frames); err != nil {
		return err
	}
	if err := r.render(); err != nil {
		return err
	}
	if err := r.copyOutputs(); err != nil {
		return err
	}
	for _, lang := range r.langs {
		r.logger.Printf("wrote %s", filepath.Join(r.outDir, "demo-"+lang+".gif"))
		r.logger.Printf("wrote %s", filepath.Join(r.outDir, "demo-"+lang+".mp4"))
		r.logger.Printf("wrote %s", filepath.Join(r.outDir, "demo-poster-"+lang+".jpg"))
	}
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
	// The scene 4 reply's log times are not known until the turn starts, so
	// they are blank here and filled by the rewrite at the scene's start; a
	// blank keeps the stub's control validation happy until then.
	return r.writeHostControls(map[string]string{
		"changed": "", "latest": "", "window": "",
	})
}

// writeHostConfig writes the Claude Code configuration of one host: onboarding
// done, the workspace trusted, the peer MCP server in user scope, and the tools
// whose prompts the recording does not show allowed. create_pairing_key stays
// out, so scene 2 shows its permission prompt as the original did.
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
	allowed := []any{
		"Bash", "Read", "LS", "Glob", "Grep",
		"mcp__peer__send_message", "mcp__peer__list_agents", "mcp__peer__connect_broker",
		"mcp__peer__get_config", "mcp__peer__list_brokers", "mcp__peer__list_topics",
		"mcp__peer__join_topic", "mcp__peer__leave_topic", "mcp__peer__set_config",
		"mcp__peer__disconnect_broker", "mcp__peer__set_broker_online",
	}
	if err := writeJSON(filepath.Join(base, ".claude", "settings.json"), map[string]any{
		"theme": "dark",
		"permissions": map[string]any{
			"defaultMode": "manual",
			"allow":       allowed,
		},
	}); err != nil {
		return err
	}
	// The two agents start without any topic: auto_join is off and no topic is
	// declared. Scene 4 joins both to checkout-503, and the shared topic is
	// what makes them visible to each other from then on.
	project := []byte("auto_join: false\n")
	return os.WriteFile(filepath.Join(base, "demo", ".peers.yaml"), project, 0o644)
}

// writeBrokerConfig writes one host's Broker configuration once compose has
// assigned its address. The network is internal, so the Broker cannot derive
// an address from a route; it is told the assigned one before it starts.
func (r *runner) writeBrokerConfig(base string, host Host) error {
	broker := []byte(fmt.Sprintf(
		"broker:\n  alias: %s\n  advertise: %s:17443\nupdate:\n  check: false\n",
		host.Hostname, host.IP,
	))
	return os.WriteFile(filepath.Join(base, ".peers", "config.yaml"), broker, 0o600)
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
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Minute)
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
	if out, err := r.compose(r.ctx, "up", "-d", "--quiet-pull"); err != nil {
		return fmt.Errorf("compose up: %w\n%s", err, out)
	}
	for _, name := range []string{"left", "right"} {
		host := r.storyboard.Hosts[name]
		out, err := r.compose(r.ctx, "ps", "-q", host.Hostname)
		if err != nil {
			return fmt.Errorf("compose ps %s: %w\n%s", host.Hostname, err, out)
		}
		id := strings.TrimSpace(out)
		if id == "" {
			return fmt.Errorf("no container for %s", host.Hostname)
		}
		r.containers[name] = id
		ipOut, err := r.dockerOutput(r.ctx,
			"inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", id)
		if err != nil {
			return fmt.Errorf("reading the address of %s: %w\n%s", host.Hostname, err, ipOut)
		}
		host.IP = strings.TrimSpace(ipOut)
		if host.IP == "" {
			return fmt.Errorf("compose assigned no address to %s", host.Hostname)
		}
		r.storyboard.Hosts[name] = host
		base := filepath.Join(r.runDir, host.Hostname)
		if err := r.writeBrokerConfig(base, host); err != nil {
			return err
		}
		r.logger.Printf("%s container %s at %s", host.Hostname, short(id), host.IP)
	}
	if out, err := r.dockerOutput(r.ctx, "network", "ls",
		"--filter", "label=com.docker.compose.project="+r.project,
		"--filter", "label=com.docker.compose.network=demo",
		"--format", "{{.ID}}"); err == nil {
		r.networkID = strings.TrimSpace(out)
	}
	if r.networkID != "" {
		r.logger.Printf("network %s", short(r.networkID))
	}
	// The entrypoint waits for this file, so each Broker reads the address this
	// run was assigned rather than a fixed one.
	for _, name := range []string{"left", "right"} {
		host := r.storyboard.Hosts[name]
		if err := os.WriteFile(filepath.Join(r.runDir, host.Hostname, ".start"), nil, 0o644); err != nil {
			return err
		}
	}

	for _, name := range []string{"left", "right"} {
		host := r.storyboard.Hosts[name]
		base := filepath.Join(r.runDir, host.Hostname)
		portFile := filepath.Join(base, "stub", "port")
		if err := waitFor(r.ctx, 60*time.Second, "the stub model's port", func() (bool, error) {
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
			"COLORTERM=truecolor",
			"LANG=C.UTF-8",
			"PATH=/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin",
			"ANTHROPIC_BASE_URL=http://127.0.0.1:" + strings.TrimSpace(string(port)),
			"ANTHROPIC_AUTH_TOKEN=stub-placeholder-token",
			"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
			"DISABLE_AUTOUPDATER=1",
			"DISABLE_UPDATES=1",
			"ENABLE_TOOL_SEARCH=false",
		}
		args := []string{"new-session", "-d", "-s", host.Session, "-x", strconv.Itoa(paneCols(name)), "-y", strconv.Itoa(ROWS),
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
	return waitFor(r.ctx, 60*time.Second, "the Broker's local socket", func() (bool, error) {
		_, err := r.dockerExec(name, "test", "-S", socket)
		return err == nil, nil
	})
}

// captureResult is one pane's screen and cursor.
type captureResult struct {
	ansi        string
	cx          int
	cy          int
	cursorShown bool
	err         error
}

// frameBuffer keeps the frames captured so far, so the driver can measure how
// long a scene spent with a session working.
type frameBuffer struct {
	mu     sync.Mutex
	frames []Frame
}

func (b *frameBuffer) add(frame Frame) {
	b.mu.Lock()
	b.frames = append(b.frames, frame)
	b.mu.Unlock()
}

// workingBetween returns the time in [from, to] covered by frames that were
// captured while a session was working. A frame covers the time until the next
// frame, so the last interval of a scene counts too.
func (b *frameBuffer) workingBetween(start, from, to time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	fromMS := from.Sub(start).Milliseconds()
	toMS := to.Sub(start).Milliseconds()
	var total time.Duration
	for i, frame := range b.frames {
		if !frame.Working {
			continue
		}
		begin := frame.TimeMS
		end := toMS
		if i+1 < len(b.frames) {
			end = b.frames[i+1].TimeMS
		}
		if begin < fromMS {
			begin = fromMS
		}
		if end > toMS {
			end = toMS
		}
		if end > begin {
			total += time.Duration(end-begin) * time.Millisecond
		}
	}
	return total
}

// record captures both terminals at 10 fps while driving the scenes. The
// recording starts with scene 1: the title and outro cards are drawn from the
// storyboard and need no capture.
func (r *runner) record() ([]Frame, error) {
	start := time.Now()
	r.recordStart = start
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Minute)
	defer cancel()

	buf := &frameBuffer{frames: make([]Frame, 0, 1200)}
	done := make(chan struct{})
	captureErr := make(chan error, 1)
	stopped := make(chan struct{})

	go func() {
		defer close(stopped)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				left, right := r.captureBoth()
				if left.err != nil || right.err != nil {
					if left.err == nil {
						left.err = right.err
					}
					select {
					case captureErr <- left.err:
					default:
					}
					return
				}
				buf.add(Frame{
					TimeMS: time.Since(start).Milliseconds(),
					Left:   left.ansi, Right: right.ansi,
					LeftCursorX: left.cx, LeftCursorY: left.cy,
					RightCursorX: right.cx, RightCursorY: right.cy,
					LeftCursorVisible:  left.cursorShown,
					RightCursorVisible: right.cursorShown,
					Working:            r.forceWorking.Load() || screenWorking(left.ansi) || screenWorking(right.ansi),
				})
			}
		}
	}()

	driveErr := r.drive(ctx, start, buf)
	close(done)
	<-stopped
	if driveErr != nil {
		return buf.frames, driveErr
	}
	select {
	case err := <-captureErr:
		return buf.frames, err
	default:
		return buf.frames, nil
	}
}

// captureBoth reads the two panes at once, so a frame takes one pane's docker
// exec rather than both in sequence.
func (r *runner) captureBoth() (captureResult, captureResult) {
	left := make(chan captureResult, 1)
	right := make(chan captureResult, 1)
	go func() { left <- r.capture("left") }()
	go func() { right <- r.capture("right") }()
	return <-left, <-right
}

// screenWorking reports whether a pane's footer says a turn is in progress.
func screenWorking(ansi string) bool {
	return strings.Contains(stripANSI(ansi), "esc to interrupt")
}

// drive runs the scenes in order, waiting for the screens each one expects.
// It marks each scene's real span and pads a scene only as far as needed for
// the renderer to compress its working stretches to the storyboard length.
func (r *runner) drive(ctx context.Context, start time.Time, buf *frameBuffer) error {
	if r.lastScene < 1 {
		return nil
	}

	scene1 := time.Now()
	// The recording opens on the two bare shells for about half a second, then
	// types Bob's command and, a moment later, Alice's.
	if err := sleepCtx(ctx, 450*time.Millisecond); err != nil {
		return err
	}
	inputs := make(map[string]string, len(r.storyboard.Scene(1).Inputs))
	for _, input := range r.storyboard.Scene(1).Inputs {
		inputs[input.Host] = input.Text
	}
	// The recording fast-forwards Claude Code's first launch, so mark the
	// launch working until both sessions reach their prompt. That compresses it
	// and draws the badge, and the fill then leaves both panes idle before
	// scene 2.
	r.forceWorking.Store(true)
	if err := r.sendText("right", inputs["right"]); err != nil {
		return err
	}
	if err := sleepCtx(ctx, 400*time.Millisecond); err != nil {
		return err
	}
	if err := r.sendKey("right", "Enter"); err != nil {
		return err
	}
	if err := sleepCtx(ctx, 50*time.Millisecond); err != nil {
		return err
	}
	if err := r.sendText("left", inputs["left"]); err != nil {
		return err
	}
	if err := sleepCtx(ctx, 400*time.Millisecond); err != nil {
		return err
	}
	if err := r.sendKey("left", "Enter"); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "left", "manual mode on", 90*time.Second); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "right", "manual mode on", 90*time.Second); err != nil {
		return err
	}
	r.forceWorking.Store(false)
	if err := r.finishScene(ctx, start, buf, 1, scene1); err != nil {
		return err
	}
	if r.lastScene < 2 {
		return nil
	}

	scene2 := time.Now()
	if err := r.typeLine("left", r.storyboard.Scene(2).Inputs[0].Text); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "left", "Do you want to proceed?", 60*time.Second); err != nil {
		return err
	}
	// Let the prompt stay on screen long enough to see in the film before
	// approving it; the scene's minimum speed is 1.5x.
	if err := sleepCtx(ctx, 1000*time.Millisecond); err != nil {
		return err
	}
	if err := r.sendKey("left", "Enter"); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "left", "I created a one-time pairing key", 60*time.Second); err != nil {
		return err
	}
	if err := r.capturePairingValues(); err != nil {
		return err
	}
	changed, err := r.configChanged()
	if err != nil {
		return err
	}
	r.values["changed"] = changed
	// The connect_broker call carries this run's address and key.
	if err := r.writeHostControls(map[string]string{
		"changed": changed, "latest": "", "window": "",
	}); err != nil {
		return err
	}
	if err := r.finishScene(ctx, start, buf, 2, scene2); err != nil {
		return err
	}
	if r.lastScene < 3 {
		return nil
	}
	// Scene 2's prompt is the one the demo shows; the later turns' prompts are
	// approved as they appear, as the recording's fast-forward hid them.
	go r.autoApprove(ctx)

	scene3 := time.Now()
	if err := r.typeLine("right", r.fill(r.storyboard.Scene(3).Inputs[0].Text)); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "right", "The pairing key works only once", 60*time.Second); err != nil {
		return err
	}
	if err := r.finishScene(ctx, start, buf, 3, scene3); err != nil {
		return err
	}
	if r.lastScene < 4 {
		return nil
	}

	// Scene 4 joins both agents to the same topic. The off-camera check before
	// scene 2 already proved that neither could see the other before a shared
	// topic, so this scene only shows the joins.
	scene4 := time.Now()
	topicInputs := make(map[string]string, len(r.storyboard.Scene(4).Inputs))
	for _, input := range r.storyboard.Scene(4).Inputs {
		topicInputs[input.Host] = input.Text
	}
	if err := r.typeLine("left", topicInputs["left"]); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "left", "Joined the topic checkout-503.", 60*time.Second); err != nil {
		return err
	}
	if err := r.typeLine("right", topicInputs["right"]); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "right", "Joined the topic checkout-503.", 60*time.Second); err != nil {
		return err
	}
	if err := r.finishScene(ctx, start, buf, 4, scene4); err != nil {
		return err
	}
	if r.lastScene < 5 {
		return nil
	}

	scene5 := time.Now()
	extra, err := r.checkoutTimes()
	if err != nil {
		return err
	}
	if err := r.writeHostControls(extra); err != nil {
		return err
	}
	if err := r.typeLine("left", r.storyboard.Scene(5).Inputs[0].Text); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "left", "I'll pass Bob's answer on when it arrives.", 120*time.Second); err != nil {
		return err
	}
	// Scene 5 ends when Bob's message reaches Alice. Her reply and Bob's final
	// reply both start after the boundary, so they play under scene 6's caption.
	// The pause keeps the arriving preview on screen long enough to see; Alice's
	// scene 6 reply holds longer than it, so no word of her reply lands here.
	if err := r.waitScreen(ctx, "left", "Hi Alice, Bob on api-server", 120*time.Second); err != nil {
		return err
	}
	if err := sleepCtx(ctx, 1500*time.Millisecond); err != nil {
		return err
	}
	if err := r.finishScene(ctx, start, buf, 5, scene5); err != nil {
		return err
	}
	if r.lastScene < 6 {
		return nil
	}

	// Scene 6 shows both replies: Bob's final answer arrives first, and Alice's
	// streams over the four seconds the storyboard gives it.
	scene6 := time.Now()
	if err := r.waitScreen(ctx, "right", "Decision for you:", 120*time.Second); err != nil {
		return err
	}
	if err := r.waitScreen(ctx, "left", "Since the config changed at", 120*time.Second); err != nil {
		return err
	}
	return r.finishScene(ctx, start, buf, 6, scene6)
}

// finishScene records a scene's real span. A compressed scene is held until the
// renderer can fill the scene's storyboard length at the shared minimum speed
// without a frozen tail; a realtime scene is held until its length is reached;
// a content scene ends where its content does and lets the renderer hold the
// last frame for whatever length is left. A still-working session keeps counting
// as working as it runs.
func (r *runner) finishScene(ctx context.Context, start time.Time, buf *frameBuffer, id int, sceneStart time.Time) error {
	scene := r.storyboard.Scene(id)
	// One recorded span serves every language. Pad it to the shortest language's
	// length, so that language plays its working stretches at the minimum speed;
	// a longer language holds the last frame for the difference, within the
	// scene's allowed tail.
	durationMS := 0
	for i, lang := range r.langs {
		d := scene.DurationFor(lang)
		if i == 0 || d < durationMS {
			durationMS = d
		}
	}
	duration := time.Duration(durationMS) * time.Millisecond
	compress := scene.Pacing == "" || scene.Pacing == "compress"
	minSpeed := r.storyboard.Canvas.MinSpeed
	for scene.Pacing != "content" {
		now := time.Now()
		elapsed := now.Sub(sceneStart)
		if compress {
			working := buf.workingBetween(start, sceneStart, now)
			active := elapsed - working
			if active+time.Duration(float64(working)/minSpeed) >= duration {
				break
			}
		} else if elapsed >= duration {
			break
		}
		if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
			return err
		}
	}
	elapsed := time.Since(sceneStart)
	working := buf.workingBetween(start, sceneStart, time.Now())
	r.scenes = append(r.scenes, SceneSpan{
		ID:      id,
		StartMS: sceneStart.Sub(start).Milliseconds(),
		EndMS:   time.Since(start).Milliseconds(),
	})
	r.logger.Printf("scene %d: %dms real, %dms working (min speed %.2f)", id, elapsed.Milliseconds(), working.Milliseconds(), minSpeed)
	return nil
}

// autoApprove approves a tool permission prompt that appears after scene 2, so
// an allow rule the Claude Code version ignores cannot stall the recording.
func (r *runner) autoApprove(ctx context.Context) {
	ticker := time.NewTicker(800 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, name := range []string{"left", "right"} {
				if ok, err := r.screenContains(name, "Do you want to proceed?"); err == nil && ok {
					_ = r.sendKey(name, "Enter")
				}
			}
		}
	}
}

// capturePairingValues reads the pairing key and the Broker's address from the
// newest tool result in web-server's request log, so scene 3 types the values
// this run generated.
func (r *runner) capturePairingValues() error {
	path := filepath.Join(r.runDir, r.storyboard.Hosts["left"].Hostname, "stub", "requests.jsonl")
	keyPattern := regexp.MustCompile(`"key":"([0-9A-Z]{4}(?:-[0-9A-Z]{4}){3})"`)
	addressPattern := regexp.MustCompile(`"shown_addresses":\["([^"]+)"`)
	deadline := time.Now().Add(30 * time.Second)
	for {
		data, err := os.ReadFile(path)
		if err == nil {
			// The tool result's JSON is a string inside the logged request, so
			// its quotes are escaped there; read it unescaped.
			text := strings.ReplaceAll(string(data), `\"`, `"`)
			keys := keyPattern.FindAllStringSubmatch(text, -1)
			addresses := addressPattern.FindAllStringSubmatch(text, -1)
			if len(keys) > 0 && len(addresses) > 0 {
				r.values["key"] = keys[len(keys)-1][1]
				r.values["address"] = addresses[len(addresses)-1][1]
				if open := strings.Index(r.values["address"], "("); open >= 0 {
					if close := strings.Index(r.values["address"][open:], ")"); close > 0 {
						r.values["hostport"] = r.values["address"][open+1 : open+close]
					}
				}
				r.logger.Printf("pairing key %s at %s", r.values["key"], r.values["address"])
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the pairing key did not appear in %s", path)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// checkoutTimes reads the checkout log's newest entry, which the reply quotes,
// and the minute window ending there.
func (r *runner) checkoutTimes() (map[string]string, error) {
	out, err := r.dockerExec("left", "cat", "/var/log/checkout/checkout.log")
	if err != nil {
		return nil, fmt.Errorf("reading the checkout log: %w\n%s", err, out)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	last := strings.TrimSpace(lines[len(lines)-1])
	if last == "" {
		return nil, fmt.Errorf("the checkout log is empty")
	}
	fields := strings.Fields(last)
	if len(fields) == 0 {
		return nil, fmt.Errorf("the checkout log's last line is %q", last)
	}
	stamp, err := time.Parse(time.RFC3339Nano, fields[0])
	if err != nil {
		return nil, fmt.Errorf("parsing the checkout log's timestamp %q: %w", fields[0], err)
	}
	windowStart := stamp.Add(-time.Minute)
	extra := map[string]string{
		"changed": r.values["changed"],
		"latest":  stamp.Format("15:04:05"),
		"window":  windowStart.Format("15:04") + "–" + stamp.Format("15:04"),
	}
	r.logger.Printf("checkout log newest %sZ, window %sZ", extra["latest"], extra["window"])
	return extra, nil
}

// configChanged reads the orders config's modification time from the host, so
// the replies quote the file the recording actually shows.
func (r *runner) configChanged() (string, error) {
	out, err := r.dockerExec("right", "date", "-r", "/etc/orders/config.yaml", "+%H:%M")
	if err != nil {
		return "", fmt.Errorf("reading the orders config's modification time: %w\n%s", err, out)
	}
	changed := strings.TrimSpace(out)
	if changed == "" {
		return "", fmt.Errorf("the orders config has no modification time")
	}
	r.logger.Printf("orders config modified at %s", changed)
	return changed, nil
}

// writeHostControls composes each host's whole control file from the
// storyboard, so every turn of the demo has its rule from the start.
func (r *runner) writeHostControls(extra map[string]string) error {
	values := make(map[string]string, len(r.values)+len(extra))
	for name, value := range r.values {
		values[name] = value
	}
	for name, value := range extra {
		values[name] = value
	}
	for _, name := range []string{"left", "right"} {
		path := filepath.Join(r.runDir, r.storyboard.Hosts[name].Hostname, "stub", "control.json")
		control, err := r.hostControl(name, values)
		if err != nil {
			return err
		}
		if err := writeControlData(path, control); err != nil {
			return err
		}
	}
	return nil
}

func (r *runner) hostControl(name string, extra map[string]string) (map[string]any, error) {
	rules := make([]any, 0, 4)
	for _, scene := range r.storyboard.Scenes {
		for _, reply := range scene.Replies {
			if reply.Host != name {
				continue
			}
			rule := map[string]any{}
			if reply.When != "" {
				rule["when"] = reply.When
			}
			if reply.HoldMS > 0 {
				rule["hold_ms"] = reply.HoldMS
			}
			if reply.AfterToolHoldMS > 0 {
				rule["after_tool_hold_ms"] = reply.AfterToolHoldMS
			}
			if reply.Tool != nil {
				tool := map[string]any{"match_name": reply.Tool.MatchName}
				if len(reply.Tool.Arguments) > 0 {
					tool["arguments"] = substituteArgs(reply.Tool.Arguments, extra)
				}
				rule["tool"] = tool
			}
			if len(reply.Sequence) > 0 {
				steps := make([]any, 0, len(reply.Sequence))
				for _, step := range reply.Sequence {
					entry := map[string]any{"match_name": step.MatchName}
					if len(step.Arguments) > 0 {
						entry["arguments"] = substituteArgs(step.Arguments, extra)
					}
					if step.Text != "" {
						entry["text"] = step.Text
					}
					if step.HoldMS > 0 {
						entry["hold_ms"] = step.HoldMS
					}
					steps = append(steps, entry)
				}
				rule["sequence"] = steps
			}
			if reply.Text != "" {
				rule["text"] = substitute(reply.Text, extra)
				if len(reply.Values) > 0 {
					rule["values"] = reply.Values
				}
				if reply.StreamMS > 0 {
					rule["stream_ms"] = reply.StreamMS
				}
			}
			if reply.AfterToolText != "" {
				rule["after_tool_text"] = substitute(reply.AfterToolText, extra)
				if len(reply.AfterToolValues) > 0 {
					rule["after_tool_values"] = reply.AfterToolValues
				}
			}
			if len(rule) > 1 {
				rules = append(rules, rule)
			}
		}
	}
	if check := r.storyboard.Isolation; check != nil && check.Host == name {
		rules = append(rules, map[string]any{
			"when":            check.Prompt,
			"tool":            map[string]any{"match_name": "list_agents", "arguments": map[string]any{}},
			"after_tool_text": check.Done,
		})
	}
	return map[string]any{
		"default_text":      "STUB-REPLY-OK",
		"after_tool_text":   "STUB-REPLY-AFTER-TOOL",
		"after_tool_values": map[string]string{},
		"hold_ms":           0,
		"rules":             rules,
	}, nil
}

// substitute fills the recorder's own placeholders, leaving the stub's for the
// stub.
func substitute(text string, values map[string]string) string {
	for name, value := range values {
		text = strings.ReplaceAll(text, "{{"+name+"}}", value)
	}
	return text
}

// substituteArgs fills the recorder's placeholders in a tool call's string
// arguments, leaving the stub's placeholders alone.
func substituteArgs(args map[string]any, values map[string]string) map[string]any {
	out := make(map[string]any, len(args))
	for name, value := range args {
		if text, ok := value.(string); ok {
			out[name] = substitute(text, values)
			continue
		}
		out[name] = value
	}
	return out
}

// fill fills an input's placeholders with the values a previous scene captured.
func (r *runner) fill(text string) string {
	return substitute(text, r.values)
}

// capture returns a session's visible screen with its escape sequences, its
// cursor position and whether the application left the cursor visible. The -N
// flag keeps the background of trailing spaces, which is what makes a user
// message's highlight span the pane.
func (r *runner) capture(name string) captureResult {
	host := r.storyboard.Hosts[name]
	script := fmt.Sprintf(
		"tmux -L %s capture-pane -p -e -N -t %s; printf '\\036'; tmux -L %s display-message -p -t %s '#{cursor_x} #{cursor_y} #{cursor_flag}'",
		tmuxServer, host.Session, tmuxServer, host.Session,
	)
	out, err := r.dockerOutput(r.ctx, "exec", "-e", "TMUX_TMPDIR=/home/user/tmux",
		r.containers[name], "sh", "-c", script)
	result := captureResult{err: err}
	if err != nil {
		return result
	}
	parts := strings.SplitN(out, "\x1e", 2)
	result.ansi = parts[0]
	if len(parts) == 2 {
		fields := strings.Fields(parts[1])
		if len(fields) >= 2 {
			result.cx, _ = strconv.Atoi(fields[0])
			result.cy, _ = strconv.Atoi(fields[1])
		}
		if len(fields) >= 3 {
			result.cursorShown = fields[2] == "1"
		}
	}
	return result
}

// plainScreen returns a session's screen without escape sequences.
func (r *runner) plainScreen(name string) (string, error) {
	host := r.storyboard.Hosts[name]
	return r.tmux(name, "capture-pane", "-p", "-t", host.Session)
}

// screenContains reports whether a session's plain screen contains want.
func (r *runner) screenContains(name, want string) (bool, error) {
	out, err := r.plainScreen(name)
	if err != nil {
		return false, err
	}
	return strings.Contains(out, want), nil
}

func (r *runner) waitScreen(ctx context.Context, name, want string, timeout time.Duration) error {
	err := waitFor(ctx, timeout, "the screen of "+name+" to show "+strconv.Quote(want), func() (bool, error) {
		return r.screenContains(name, want)
	})
	if err != nil {
		host := r.storyboard.Hosts[name]
		if screen, screenErr := r.tmux(name, "capture-pane", "-p", "-t", host.Session); screenErr == nil {
			return fmt.Errorf("%w; last screen:\n%s", err, screen)
		}
		return err
	}
	return nil
}

func (r *runner) typeLine(name, text string) error {
	if err := r.sendText(name, text); err != nil {
		return err
	}
	// A submitted prompt is idle time, so this pause shows the typed text for
	// about as long as it appears in the film.
	time.Sleep(600 * time.Millisecond)
	return r.sendKey(name, "Enter")
}

// sendText types text into a session without pressing Enter.
func (r *runner) sendText(name, text string) error {
	host := r.storyboard.Hosts[name]
	if out, err := r.tmux(name, "send-keys", "-t", host.Session, "-l", text); err != nil {
		return fmt.Errorf("typing into %s: %w\n%s", name, err, out)
	}
	return nil
}

// preflightIsolation runs the storyboard's isolation turn before the capture
// starts, in a temporary Claude Code session. The session is exited and the
// shell cleared afterwards, so nothing of the check can reach the film.
func (r *runner) preflightIsolation() error {
	check := r.storyboard.Isolation
	if check == nil {
		return nil
	}
	host := r.storyboard.Hosts[check.Host]
	prompt := "user@" + host.Hostname + ":~/demo$"
	if err := r.typeLine(check.Host, "claude -n isolation-check"); err != nil {
		return err
	}
	if err := r.waitScreen(r.ctx, check.Host, "manual mode on", 90*time.Second); err != nil {
		return err
	}
	if err := r.typeLine(check.Host, check.Prompt); err != nil {
		return err
	}
	if err := r.waitScreen(r.ctx, check.Host, check.Done, 60*time.Second); err != nil {
		return err
	}
	if err := r.verifyTopicIsolation(check); err != nil {
		return err
	}
	if err := r.typeLine(check.Host, "/exit"); err != nil {
		return err
	}
	if err := r.waitScreen(r.ctx, check.Host, prompt, 60*time.Second); err != nil {
		return err
	}
	if err := r.typeLine(check.Host, "clear"); err != nil {
		return err
	}
	return waitFor(r.ctx, 30*time.Second, "the cleared shell", func() (bool, error) {
		screen, err := r.plainScreen(check.Host)
		if err != nil {
			return false, err
		}
		return strings.Contains(screen, prompt) && !strings.Contains(screen, check.Done), nil
	})
}

// verifyTopicIsolation reads the off-camera list_agents result from the stub log
// and fails when it has no agents key or already names the other agent, which
// would mean the two shared a topic before the join scene.
func (r *runner) verifyTopicIsolation(check *IsolationCheck) error {
	path := filepath.Join(r.runDir, r.storyboard.Hosts[check.Host].Hostname, "stub", "requests.jsonl")
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	agents, err := isolationAgents(data)
	if err != nil {
		return err
	}
	for _, address := range agents {
		if strings.Contains(address, check.Forbid) {
			return fmt.Errorf("before the join, the %s list_agents result already listed %s", check.Host, address)
		}
	}
	r.logger.Printf("topic isolation: %d agent(s) visible before the join", len(agents))
	return nil
}

func (r *runner) sendKey(name, key string) error {
	host := r.storyboard.Hosts[name]
	if out, err := r.tmux(name, "send-keys", "-t", host.Session, key); err != nil {
		return fmt.Errorf("sending %s to %s: %w\n%s", key, name, err, out)
	}
	return nil
}

// writeTimeline writes the storyboard and the capture timeline.
func (r *runner) writeTimeline(frames []Frame) error {
	storyboardJSON, err := json.Marshal(r.storyboard)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(r.runDir, "storyboard.json"), storyboardJSON, 0o644); err != nil {
		return err
	}
	timeline := Timeline{Lang: strings.Join(r.langs, ","), LastScene: r.lastScene, Scenes: r.scenes, Frames: frames}
	data, err := json.Marshal(timeline)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.runDir, "timeline.json"), data, 0o644)
}

// manifest records the scene-end screens so two runs can be compared after the
// values a run generates are normalised away.
type manifest struct {
	DurationMS int             `json:"duration_ms"`
	Scenes     []manifestScene `json:"scenes"`
}

type manifestScene struct {
	ID    int    `json:"id"`
	EndMS int    `json:"end_ms"`
	Left  string `json:"left"`
	Right string `json:"right"`
}

var ansiPattern = regexp.MustCompile("\x1b\\[[0-9;?]*[ -/]*[@-~]|\x1b[@-_]|\x1b\\([A-Za-z0-9]")

func stripANSI(text string) string {
	return ansiPattern.ReplaceAllString(text, "")
}

// writeManifest writes the scene-end screens to the output directory.
func (r *runner) writeManifest(frames []Frame) error {
	if err := os.MkdirAll(r.outDir, 0o755); err != nil {
		return err
	}
	m := manifest{DurationMS: r.storyboard.DurationMS(r.lastScene)}
	for _, span := range r.scenes {
		scene := r.storyboard.Scene(span.ID)
		if scene == nil || scene.Kind != "terminals" || scene.ID > r.lastScene {
			continue
		}
		// The span is recorded in real time, so the last settled screen is
		// taken from the span rather than from the scene's output length.
		chosen := -1
		for i, frame := range frames {
			if frame.TimeMS <= span.EndMS-500 {
				chosen = i
			} else {
				break
			}
		}
		entry := manifestScene{ID: scene.ID, EndMS: int(span.EndMS)}
		if chosen >= 0 {
			entry.Left = stripANSI(frames[chosen].Left)
			entry.Right = stripANSI(frames[chosen].Right)
		}
		m.Scenes = append(m.Scenes, entry)
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.outDir, "manifest.json"), append(data, '\n'), 0o644)
}

// render builds the renderer image and runs it over the run directory.
func (r *runner) render() error {
	info, err := os.Stat(r.narrationDir)
	if err != nil {
		return fmt.Errorf("reading the narration directory: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("the narration path %s is not a directory", r.narrationDir)
	}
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
	ctx, cancel := context.WithTimeout(r.ctx, 60*time.Minute)
	defer cancel()
	args := []string{
		"run", "--rm", "--network", "none",
		"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"-e", "HOME=/work",
		"-e", "XDG_CONFIG_HOME=/work/.config",
		"-v", r.runDir + ":/work",
		"-v", r.narrationDir + ":/narration:ro",
		tag,
		"--workdir", "/work",
		"--narration", "/narration",
		"--langs", strings.Join(r.langs, ","),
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

// copyOutputs moves the rendered files from the run directory to the output
// directory.
func (r *runner) copyOutputs() error {
	if err := os.MkdirAll(r.outDir, 0o755); err != nil {
		return err
	}
	src := filepath.Join(r.runDir, "out")
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		from := filepath.Join(src, entry.Name())
		to := filepath.Join(r.outDir, entry.Name())
		if err := copyFile(from, to); err != nil {
			return err
		}
	}
	return nil
}

func copyFile(from, to string) error {
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.Create(to)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// buildImage builds a tagged image and reports its id and whether this run
// built it. The tag names the content, including the build arguments, so a
// changed file or argument rebuilds it.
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
	keys := make([]string, 0, len(buildArgs))
	for key := range buildArgs {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		_, _ = hash.Write([]byte(key))
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write([]byte(buildArgs[key]))
		_, _ = hash.Write([]byte{0})
	}
	tag = fmt.Sprintf("%s:%s", name, hex.EncodeToString(hash.Sum(nil))[:12])
	ctx, cancel := context.WithTimeout(r.ctx, 30*time.Minute)
	defer cancel()
	if out, err := r.dockerOutput(ctx, "image", "inspect", tag, "--format", "{{.Id}}"); err == nil {
		return tag, strings.TrimSpace(out), false, nil
	}
	args := []string{"build", "-t", tag, "-f", dockerfile}
	for _, key := range keys {
		args = append(args, "--build-arg", key+"="+buildArgs[key])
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
	return r.dockerOutput(r.ctx, full...)
}

func (r *runner) dockerExec(name string, args ...string) (string, error) {
	full := append([]string{"exec", r.containers[name]}, args...)
	return r.dockerOutput(r.ctx, full...)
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

// cleanup removes the compose project, the images this run built and the run
// directory.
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
	if !r.keep && r.runDir != "" {
		if err := os.RemoveAll(r.runDir); err != nil {
			r.logger.Printf("removing the run directory: %v", err)
		}
	}
}

// writeControlData writes a control file atomically. The stub re-reads it while
// requests are in flight.
func writeControlData(path string, control map[string]any) error {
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
	return writeControlData(path, control)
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

// sleepCtx waits for d or until the context ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// configAge is how long before the recording the orders config was last
// changed, the interval the original recording's reply quoted.
func configAge() time.Duration {
	return time.Hour + 43*time.Minute
}

// configMTime is the build argument that stamps the orders config, computed at
// the run so the file's timestamp moves with the recording's clock. The
// containers run on UTC, and the logs are written in UTC, so the stamp is UTC
// too and the replies compare like times.
func configMTime() string {
	return time.Now().UTC().Add(-configAge()).Format("2006-01-02 15:04:05")
}

func short(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
