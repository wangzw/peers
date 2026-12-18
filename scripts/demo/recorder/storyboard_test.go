package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// loadStoryboard loads the committed storyboard the recorder reads.
func loadStoryboard(t *testing.T) *Storyboard {
	t.Helper()
	storyboard, err := LoadStoryboard(filepath.Join("..", "storyboard.yaml"))
	if err != nil {
		t.Fatalf("LoadStoryboard: %v", err)
	}
	return storyboard
}

// TestStoryboardScenes checks that the storyboard carries the eight scenes of
// the recording in order, with both languages of every overlay text.
func TestStoryboardScenes(t *testing.T) {
	storyboard := loadStoryboard(t)
	if len(storyboard.Scenes) != 8 {
		t.Fatalf("scenes = %d, want 8", len(storyboard.Scenes))
	}
	for i, scene := range storyboard.Scenes {
		if scene.ID != i {
			t.Fatalf("scene %d has id %d, want %d", i, scene.ID, i)
		}
		for _, lang := range []string{"en", "zh"} {
			switch scene.Kind {
			case "title":
				if len(scene.Title[lang]) == 0 || len(scene.Subtitle[lang]) == 0 {
					t.Fatalf("scene %d has no %s title or subtitle", scene.ID, lang)
				}
			case "terminals":
				if len(scene.Caption[lang].Screens) == 0 {
					t.Fatalf("scene %d has no %s caption", scene.ID, lang)
				}
			}
		}
	}
}

// TestTerminalCaptionMatchesNarration checks that each terminal scene's caption
// reads its narration verbatim and is drawn at the standard size: the screens'
// lines joined for the language (a space between English words, nothing in
// Chinese) equal the narration byte for byte, and each screen is at most two
// lines. A caption longer than that is split into timed screens instead of
// shrinking, so the order of the screens is part of what this checks: swapping
// two screens or changing one line changes the joined text.
func TestTerminalCaptionMatchesNarration(t *testing.T) {
	storyboard := loadStoryboard(t)
	separators := map[string]string{"en": " ", "zh": ""}
	checked := map[int]bool{}
	for _, scene := range storyboard.Scenes {
		if scene.Kind != "terminals" || scene.ID < 1 || scene.ID > 6 {
			continue
		}
		checked[scene.ID] = true
		for _, lang := range []string{"en", "zh"} {
			caption, ok := scene.Caption[lang]
			if !ok || len(caption.Screens) == 0 {
				t.Errorf("scene %d has no %s caption", scene.ID, lang)
				continue
			}
			narration, ok := scene.Narration[lang]
			if !ok || narration == "" {
				t.Errorf("scene %d has no %s narration", scene.ID, lang)
				continue
			}
			var lines []string
			for _, screen := range caption.Screens {
				if len(screen.Lines) > 2 {
					t.Errorf("scene %d %s screen at %dms has %d lines, want at most two at the standard 28 px",
						scene.ID, lang, screen.AtMS, len(screen.Lines))
				}
				lines = append(lines, screen.Lines...)
			}
			if joined := strings.Join(lines, separators[lang]); joined != narration {
				t.Errorf("scene %d %s caption = %q, narration = %q", scene.ID, lang, joined, narration)
			}
		}
	}
	for id := 1; id <= 6; id++ {
		if !checked[id] {
			t.Fatalf("scene %d is not a terminal scene, want scenes 1 to 6 checked", id)
		}
	}
	// Scene 6's English caption is the one split into two screens; the second
	// appears at the measured onset of "He sends the evidence back.", 6420 ms
	// after the narration begins (and so 6420 ms into the scene). Chinese fits
	// one screen. A swap or a changed screen would fail the join above.
	en := storyboard.Scene(6).Caption["en"]
	if len(en.Screens) != 2 {
		t.Fatalf("scene 6 EN caption has %d screens, want 2", len(en.Screens))
	}
	if got, want := en.Screens[1].AtMS, 6420; got != want {
		t.Fatalf("scene 6 EN second screen starts at %dms, want %dms", got, want)
	}
	if zh := storyboard.Scene(6).Caption["zh"]; len(zh.Screens) != 1 {
		t.Fatalf("scene 6 ZH caption has %d screens, want one that fits two lines", len(zh.Screens))
	}
}

// TestStoryboardWording checks the overlay texts the current positioning
// changed. Captions are not checked here: a terminal scene's caption reads its
// narration verbatim, which TestTerminalCaptionMatchesNarration checks.
func TestStoryboardWording(t *testing.T) {
	storyboard := loadStoryboard(t)
	title := strings.Join(storyboard.Scene(0).Title["en"], " ")
	if !strings.Contains(title, "Claude Code, Codex and opencode sessions on different machines") ||
		!strings.Contains(title, "talk to each other") {
		t.Fatalf("title = %q, want the current positioning", title)
	}
	subtitle := strings.Join(storyboard.Scene(0).Subtitle["en"], " ")
	if !strings.Contains(subtitle, "pair their two machines") {
		t.Fatalf("subtitle = %q, want machines", subtitle)
	}
	if got := storyboard.Status.Left["pair"]; !strings.Contains(got, "pair two machines") {
		t.Fatalf("status pair = %q", got)
	}
	if got := storyboard.Status.Left["debug"]; !strings.Contains(got, "debug across machines") {
		t.Fatalf("status debug = %q", got)
	}
	if !strings.Contains(storyboard.Status.Right, "each pane is a separate machine") {
		t.Fatalf("status right = %q", storyboard.Status.Right)
	}
	zhTitle := strings.Join(storyboard.Scene(0).Title["zh"], "")
	if !strings.Contains(zhTitle, "让不同机器上的") {
		t.Fatalf("zh title = %q", zhTitle)
	}
}

// recorderPlaceholders are the placeholders the recorder fills before it writes
// a control file, so the stub never sees them.
var recorderPlaceholders = map[string]bool{"latest": true, "window": true, "changed": true}

// TestStoryboardReplyValues checks that every placeholder the stub must fill has
// a pattern, so writeControl cannot hand the stub an unfillable script.
func TestStoryboardReplyValues(t *testing.T) {
	storyboard := loadStoryboard(t)
	for _, scene := range storyboard.Scenes {
		for _, reply := range scene.Replies {
			for _, text := range []struct {
				body   string
				values map[string]string
			}{
				{reply.Text, reply.Values},
				{reply.AfterToolText, reply.AfterToolValues},
			} {
				for _, name := range placeholderNames(text.body) {
					if recorderPlaceholders[name] {
						continue
					}
					if _, ok := text.values[name]; !ok {
						t.Fatalf("scene %d reply on %s uses %q without a pattern", scene.ID, reply.Host, name)
					}
				}
			}
		}
	}
}

// TestStoryboardDuration checks the recording's length against the storyboard:
// scene 0 and the scenes whose natural-rate narration runs longer than the
// original cut grew to fit it, the topic scene is new content, and the total
// follows the scene list.
func TestStoryboardDuration(t *testing.T) {
	storyboard := loadStoryboard(t)
	if got, want := storyboard.Scene(0).DurationMS, 9448; got != want {
		t.Fatalf("scene 0 lasts %dms, want %dms", got, want)
	}
	if got, want := storyboard.DurationMS(2), 20060; got != want {
		t.Fatalf("scenes 0-2 last %dms, want %dms", got, want)
	}
	if got, want := storyboard.DurationMS(7), 60865; got != want {
		t.Fatalf("all scenes last %dms, want %dms", got, want)
	}
	// Each language ends 1.5 s after the later of the last step and its own
	// narration, so the two lengths differ.
	if got, want := storyboard.Scene(0).DurationFor("en"), 8926; got != want {
		t.Fatalf("scene 0 EN lasts %dms, want %dms", got, want)
	}
	if got, want := storyboard.Scene(0).DurationFor("zh"), 9448; got != want {
		t.Fatalf("scene 0 ZH lasts %dms, want %dms", got, want)
	}
	if got, want := storyboard.Scene(6).DurationFor("en"), 12959; got != want {
		t.Fatalf("scene 6 EN lasts %dms, want %dms", got, want)
	}
	if got, want := storyboard.Scene(6).DurationFor("zh"), 12045; got != want {
		t.Fatalf("scene 6 ZH lasts %dms, want %dms", got, want)
	}
}

// TestCanvasMinSpeed checks the one compression threshold the recorder and the
// renderer share.
func TestCanvasMinSpeed(t *testing.T) {
	storyboard := loadStoryboard(t)
	if got, want := storyboard.Canvas.MinSpeed, 1.5; got != want {
		t.Fatalf("canvas.min_speed = %v, want %v", got, want)
	}
	broken := *storyboard
	broken.Canvas.MinSpeed = 1.2
	if err := broken.Validate(); err == nil {
		t.Fatal("Validate accepted a min_speed below 1.5")
	}
}

// TestCanvasGIFSlowdown checks the factor that makes every GIF frame show
// longer than in the video, that an omitted factor defaults to 1.5, and that a
// non-positive factor is rejected.
func TestCanvasGIFSlowdown(t *testing.T) {
	storyboard := loadStoryboard(t)
	if got, want := storyboard.Canvas.GIFSlowdown, 1.5; got != want {
		t.Fatalf("canvas.gif_slowdown = %v, want %v", got, want)
	}
	broken := *storyboard
	broken.Canvas.GIFSlowdown = 0
	if err := broken.Validate(); err == nil {
		t.Fatal("Validate accepted a gif_slowdown of 0")
	}

	// Without the key the storyboard gets the default, so a storyboard written
	// before the GIF slowed down still renders at the same 1.5x.
	data, err := os.ReadFile(filepath.Join("..", "storyboard.yaml"))
	if err != nil {
		t.Fatalf("reading the storyboard: %v", err)
	}
	stripped := strings.Replace(string(data), "\n  gif_slowdown: 1.5\n", "\n", 1)
	if stripped == string(data) {
		t.Fatal("the storyboard has no gif_slowdown line to remove")
	}
	path := filepath.Join(t.TempDir(), "storyboard.yaml")
	if err := os.WriteFile(path, []byte(stripped), 0o644); err != nil {
		t.Fatalf("writing the storyboard without gif_slowdown: %v", err)
	}
	defaulted, err := LoadStoryboard(path)
	if err != nil {
		t.Fatalf("LoadStoryboard without gif_slowdown: %v", err)
	}
	if got, want := defaulted.Canvas.GIFSlowdown, defaultGIFSlowdown; got != want {
		t.Fatalf("canvas.gif_slowdown = %v without the key, want the default %v", got, want)
	}
}

// TestHostControlComposesRuns checks that a host's control file carries each
// turn's rule with the run's own values filled in, and leaves only the stub's
// placeholders for the stub.
func TestHostControlComposesRuns(t *testing.T) {
	storyboard := loadStoryboard(t)
	r := &runner{
		storyboard: storyboard,
		values:     map[string]string{"key": "ABCD-EFGH-IJKL-MNOP", "address": "web-server(172.19.0.3:17443)"},
	}
	control, err := r.hostControl("left", map[string]string{
		"changed": "02:25", "latest": "04:08:19", "window": "04:07–04:08",
	})
	if err != nil {
		t.Fatalf("hostControl: %v", err)
	}
	data, err := json.Marshal(control)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	text := string(data)
	for _, want := range []string{
		"Create a pairing key.",
		"Checkout calls to api-server are failing",
		"Hi Alice, Bob on api-server",
		"04:08:19Z",
		"04:07–04:08Z",
		"bob@api-server",
		storyboard.Isolation.Prompt,
		storyboard.Isolation.Done,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("left control does not contain %q:\n%s", want, text)
		}
	}
	for _, name := range []string{"latest", "window", "changed"} {
		if strings.Contains(text, "{{"+name+"}}") {
			t.Fatalf("left control still carries the recorder placeholder %q", name)
		}
	}
	right, err := r.hostControl("right", map[string]string{
		"changed": "02:25", "latest": "04:08:19", "window": "04:07–04:08",
		"key": "ABCD-EFGH-IJKL-MNOP", "address": "web-server(172.19.0.3:17443)",
	})
	if err != nil {
		t.Fatalf("hostControl(right): %v", err)
	}
	rightData, err := json.Marshal(right)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(rightData), `"address":"web-server(172.19.0.3:17443)"`) ||
		!strings.Contains(string(rightData), `"key":"ABCD-EFGH-IJKL-MNOP"`) {
		t.Fatalf("right control does not carry the connect_broker arguments:\n%s", rightData)
	}
}

// TestBobInvestigationTools checks that Bob's turn runs the recording's three
// shell commands, one directory listing and one file read, in the recording's
// order, with the recording's commands verbatim. Every step carries a visibility
// hold, so no call flashes by between two captures; the holds are not turn
// times.
func TestBobInvestigationTools(t *testing.T) {
	storyboard := loadStoryboard(t)
	var rule *Reply
	for i := range storyboard.Scene(5).Replies {
		if storyboard.Scene(5).Replies[i].Host == "right" {
			rule = &storyboard.Scene(5).Replies[i]
		}
	}
	if rule == nil {
		t.Fatal("scene 5 has no reply on the right host")
	}
	// The recording's own commands, copied from its frames at 35.8, 36.6, 37.6
	// and 38.8 seconds.
	const (
		survey = "hostname; ls /home/user/demo; ls /var/log 2>/dev/null; (systemctl list-units --type=service --state=running 2>/dev/null | head -40); ps aux --sort=-%cpu | head -25"
		logs   = `ls -la /var/log/orders /var/log/checkout /opt/demo; for f in /var/log/orders/* /var/log/checkout/*; do echo "== $f"; tail -60 "$f"; done`
		config = "ls -la /etc/orders; cat /etc/orders/config.yaml"
	)
	counts := map[string]int{}
	var commands []string
	readIndex, configIndex := -1, -1
	for i, step := range rule.Sequence {
		counts[step.MatchName]++
		if step.HoldMS < 1000 {
			t.Fatalf("Bob's step %d holds %dms, want at least 1000ms for visibility", i, step.HoldMS)
		}
		if command, ok := step.Arguments["command"].(string); ok {
			commands = append(commands, command)
			if strings.Contains(command, "/etc/orders/config.yaml") {
				configIndex = i
			}
		}
		if step.MatchName == "Read" {
			readIndex = i
			if path, _ := step.Arguments["file_path"].(string); path != "/opt/demo/orders.py" {
				t.Fatalf("Bob reads %q, want /opt/demo/orders.py", path)
			}
		}
	}
	if counts["Bash"] != 3 || counts["Read"] != 1 || counts["send_message"] != 1 {
		t.Fatalf("Bob's calls = %v, want 3 Bash, 1 Read and 1 send_message", counts)
	}
	if len(commands) != 3 || commands[0] != survey || commands[1] != logs || commands[2] != config {
		t.Fatalf("Bob's commands = %q, want the recording's survey, log and config", commands)
	}
	// The recording reads orders.py before it shows the config.
	if readIndex < 0 || configIndex < 0 || readIndex > configIndex {
		t.Fatalf("Bob's Read is at %d and config at %d, want the read before the config", readIndex, configIndex)
	}
	if rule.AfterToolHoldMS < 1000 {
		t.Fatalf("Bob's final hold lasts %dms, want at least 1000ms for visibility", rule.AfterToolHoldMS)
	}
	if strings.Contains(rule.AfterToolText, "(max_connections=2)") {
		t.Fatalf("Bob's evidence quotes the parenthetical the recording does not show")
	}
}

// TestScenePacingAndStreaming checks the scenes whose pacing and reply timing
// differ from the default: scene 5 ends at its content, scene 6 plays at 1x with
// no badge, and Alice's scene 6 reply starts after scene 5's boundary and
// streams over four seconds.
func TestScenePacingAndStreaming(t *testing.T) {
	storyboard := loadStoryboard(t)
	if got := storyboard.Scene(5).Pacing; got != "content" {
		t.Fatalf("scene 5 pacing = %q, want content", got)
	}
	if got := storyboard.Scene(6).Pacing; got != "realtime" {
		t.Fatalf("scene 6 pacing = %q, want realtime", got)
	}
	var alice *Reply
	for i := range storyboard.Scene(6).Replies {
		if storyboard.Scene(6).Replies[i].Host == "left" {
			alice = &storyboard.Scene(6).Replies[i]
		}
	}
	if alice == nil || alice.StreamMS != 4000 || alice.HoldMS <= 1500 {
		t.Fatalf("Alice's scene 6 reply = %+v, want stream_ms 4000 and a hold past scene 5's closing pause", alice)
	}
	if scene := storyboard.Scene(1); scene.Pacing != "" {
		t.Fatalf("scene 1 pacing = %q, want the compressed default", scene.Pacing)
	}
}

// TestTopicScene checks the added scene that joins both agents to the same
// topic: both inputs, both join calls, the status bar staying on the pairing
// step until the scene ends, and no visible list_agents call (the isolation
// check runs off camera).
func TestTopicScene(t *testing.T) {
	storyboard := loadStoryboard(t)
	scene := storyboard.Scene(4)
	if scene == nil || scene.StatusLeft != "pair" {
		t.Fatalf("scene 4 = %+v, want the topic join on the pairing status", scene)
	}
	if len(scene.Inputs) != 2 {
		t.Fatalf("scene 4 has %d inputs, want both agents'", len(scene.Inputs))
	}
	// The English topic caption is two lines on one screen, so it keeps the
	// standard caption size instead of shrinking to fit one line.
	en := scene.Caption["en"]
	if len(en.Screens) != 1 || len(en.Screens[0].Lines) != 2 {
		t.Fatalf("scene 4 EN caption = %+v, want two lines on one screen", en)
	}
	for _, input := range scene.Inputs {
		if input.Text != "join the topic checkout-503" {
			t.Fatalf("scene 4 input on %s = %q", input.Host, input.Text)
		}
	}
	joined := map[string]bool{}
	for _, reply := range scene.Replies {
		for _, step := range reply.Sequence {
			if step.MatchName != "join_topic" {
				t.Fatalf("scene 4 %s shows a visible %q call, want only the join", reply.Host, step.MatchName)
			}
			if name, _ := step.Arguments["name"].(string); name != "checkout-503" {
				t.Fatalf("scene 4 %s join_topic name = %q", reply.Host, name)
			}
			joined[reply.Host] = true
		}
		if !strings.Contains(reply.AfterToolText, "checkout-503") {
			t.Fatalf("scene 4 %s reply does not name the topic: %q", reply.Host, reply.AfterToolText)
		}
	}
	if !joined["left"] || !joined["right"] {
		t.Fatalf("scene 4 joins = %v, want both hosts", joined)
	}
	if check := storyboard.Isolation; check == nil || check.Host != "left" ||
		check.Prompt == "" || check.Done == "" || check.Forbid == "" {
		t.Fatalf("storyboard isolation check = %+v, want an off-camera check on Alice", storyboard.Isolation)
	}
}

// TestStatusChanges checks the one scene whose status bar changes partway
// through, and that a change naming an unknown status is rejected.
func TestStatusChanges(t *testing.T) {
	storyboard := loadStoryboard(t)
	changes := storyboard.Scene(1).StatusChanges
	if len(changes) != 2 || changes[0].AtMS != 0 || changes[0].Left != "intro" ||
		changes[1].AtMS != 467 || changes[1].Left != "pair" {
		t.Fatalf("scene 1 status changes = %+v, want the bare label then pair", changes)
	}
	if got := storyboard.Scene(3).StatusChanges; len(got) != 0 {
		t.Fatalf("scene 3 status changes = %+v, want none: the topic scene stays on 1/2", got)
	}
	if storyboard.Scene(4).StatusLeft != "pair" || storyboard.Scene(5).StatusLeft != "debug" {
		t.Fatalf("status steps = scene 4 %q, scene 5 %q; want pair then debug",
			storyboard.Scene(4).StatusLeft, storyboard.Scene(5).StatusLeft)
	}
	broken := *storyboard
	broken.Scenes = append([]Scene(nil), storyboard.Scenes...)
	broken.Scenes[1].StatusChanges = []StatusChange{{AtMS: 0, Left: "missing"}}
	if err := broken.Validate(); err == nil {
		t.Fatal("Validate accepted a status change naming an unknown status")
	}
}

// TestAliceTailDescription checks that Alice's tail call carries the recording's
// description verbatim.
func TestAliceTailDescription(t *testing.T) {
	storyboard := loadStoryboard(t)
	var tail map[string]any
	for _, reply := range storyboard.Scene(5).Replies {
		if reply.Host != "left" || len(reply.Sequence) == 0 {
			continue
		}
		tail = reply.Sequence[0].Arguments
	}
	if tail == nil {
		t.Fatal("scene 5 has no Alice sequence")
	}
	if command, _ := tail["command"].(string); !strings.Contains(command, "tail -n 100 /var/log/checkout/checkout.log") {
		t.Fatalf("Alice's tail command = %q", tail["command"])
	}
	if description, _ := tail["description"].(string); description != "Show recent checkout log entries" {
		t.Fatalf("Alice's tail description = %q, want the recording's", tail["description"])
	}
}

// TestIsolationAgents checks the off-camera isolation read: the newest
// list_agents result yields its addresses, and a result without an agents key
// fails instead of passing as an empty list.
func TestIsolationAgents(t *testing.T) {
	log := []byte(`{"body":"{\"agents\":[{\"address\":\"bob@api-server\"}],\"self_address\":\"alice@web-server\"}"}` + "\n" +
		`{"body":"{\"agents\":[],\"self_address\":\"alice@web-server\"}"}` + "\n")
	agents, err := isolationAgents(log)
	if err != nil {
		t.Fatalf("isolationAgents: %v", err)
	}
	if len(agents) != 0 {
		t.Fatalf("agents = %v, want the newest empty list", agents)
	}
	if _, err := isolationAgents([]byte(`{"body":"{\"self_address\":\"alice@web-server\"}"}`)); err == nil {
		t.Fatal("isolationAgents accepted a result without an agents key")
	}
	agents, err = isolationAgents([]byte(`{"body":"{\"agents\":[{\"address\":\"bob@api-server\"}],\"self_address\":\"alice@web-server\"}"}`))
	if err != nil {
		t.Fatalf("isolationAgents: %v", err)
	}
	if len(agents) != 1 || agents[0] != "bob@api-server" {
		t.Fatalf("agents = %v, want bob@api-server", agents)
	}
}

// placeholderNames returns the {{name}} placeholders in text, in order.
func placeholderNames(text string) []string {
	var names []string
	for {
		start := strings.Index(text, "{{")
		if start < 0 {
			return names
		}
		end := strings.Index(text[start:], "}}")
		if end < 0 {
			return names
		}
		names = append(names, text[start+2:start+end])
		text = text[start+end+2:]
	}
}
