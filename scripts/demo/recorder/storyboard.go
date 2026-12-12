// Package main records the demo from the storyboard and renders it with the
// tools of the renderer image.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// defaultGIFSlowdown is the GIF's display-time factor when the storyboard does
// not name one: every frame shows 1.5 times as long as in the video.
const defaultGIFSlowdown = 1.5

// Storyboard is the demo's script: every scene's overlay text in both
// languages, the inputs typed into the two sessions and the replies the stub
// model replays.
type Storyboard struct {
	Version   int               `yaml:"version" json:"version"`
	Canvas    Canvas            `yaml:"canvas" json:"canvas"`
	Hosts     map[string]Host   `yaml:"hosts" json:"hosts"`
	Status    Status            `yaml:"status" json:"status"`
	Badge     map[string]string `yaml:"badge" json:"badge"`
	Scenes    []Scene           `yaml:"scenes" json:"scenes"`
	Isolation *IsolationCheck   `yaml:"isolation" json:"isolation,omitempty"`
}

// IsolationCheck is the turn the recorder runs off camera to prove that the two
// agents cannot see each other before they join a shared topic. The recorder
// types Prompt into Host, waits for Done, then reads the turn's list_agents
// result and fails when that document has no agents list or names an address
// containing Forbid.
type IsolationCheck struct {
	Host   string `yaml:"host" json:"host"`
	Prompt string `yaml:"prompt" json:"prompt"`
	Done   string `yaml:"done" json:"done"`
	Forbid string `yaml:"forbid" json:"forbid"`
}

// Canvas is the picture's size and frame rates.
type Canvas struct {
	Width     int `yaml:"width" json:"width"`
	Height    int `yaml:"height" json:"height"`
	GIFWidth  int `yaml:"gif_width" json:"gif_width"`
	GIFHeight int `yaml:"gif_height" json:"gif_height"`
	FPS       int `yaml:"fps" json:"fps"`
	MP4FPS    int `yaml:"mp4_fps" json:"mp4_fps"`
	// MinSpeed is the shared compression threshold: the recorder pads a scene
	// until the renderer plays its working stretches at least this fast, and the
	// renderer never plays one slower. The fast-forward badge marks a working
	// stretch only when it is actually played at this speed or faster, so one
	// constant decides what "fast-forward" means on both sides.
	MinSpeed float64 `yaml:"min_speed" json:"min_speed"`
	// GIFSlowdown multiplies every GIF frame's display time relative to the
	// video, so the GIF reads slower than the MP4 without changing its content.
	// A storyboard that omits it gets the default of 1.5.
	GIFSlowdown float64 `yaml:"gif_slowdown" json:"gif_slowdown"`
}

// Host is one of the two demo machines.
type Host struct {
	Hostname string `yaml:"hostname" json:"hostname"`
	IP       string `yaml:"ip" json:"ip"`
	Agent    string `yaml:"agent" json:"agent"`
	Session  string `yaml:"session" json:"session"`
}

// Status is the bottom bar. It is not translated.
type Status struct {
	Left  map[string]string `yaml:"left" json:"left"`
	Right string            `yaml:"right" json:"right"`
}

// Lines is an overlay text that may be written as one string or as a list of
// lines.
type Lines []string

// UnmarshalYAML accepts a string or a sequence of strings.
func (l *Lines) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.ScalarNode {
		*l = Lines{value.Value}
		return nil
	}
	var list []string
	if err := value.Decode(&list); err != nil {
		return err
	}
	*l = list
	return nil
}

// MarshalJSON writes the lines as a list, which the renderer expects.
func (l Lines) MarshalJSON() ([]byte, error) {
	return json.Marshal([]string(l))
}

// Caption is a scene's caption in one language: the screens it shows in order.
// A screen is drawn at the standard size in at most two lines, so a caption
// that does not fit two lines at that size is split into screens at sentence
// boundaries instead of shrinking.
type Caption struct {
	Screens []CaptionScreen `yaml:"screens" json:"screens"`
}

// CaptionScreen is one screen of a caption and the time from the scene's start
// at which it appears. The scene's narration begins at that start, so AtMS is
// also the screen's time within the narration.
type CaptionScreen struct {
	AtMS  int   `yaml:"at_ms" json:"at_ms"`
	Lines Lines `yaml:"lines" json:"lines"`
}

// UnmarshalYAML accepts one screen written as a string or a list of lines, and
// several screens written as a list of {at_ms, lines} mappings.
func (c *Caption) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		*c = Caption{Screens: []CaptionScreen{{Lines: Lines{value.Value}}}}
		return nil
	case yaml.SequenceNode:
		if len(value.Content) > 0 && value.Content[0].Kind == yaml.MappingNode {
			var screens []CaptionScreen
			if err := value.Decode(&screens); err != nil {
				return err
			}
			*c = Caption{Screens: screens}
			return nil
		}
		var lines Lines
		if err := value.Decode(&lines); err != nil {
			return err
		}
		*c = Caption{Screens: []CaptionScreen{{Lines: lines}}}
		return nil
	}
	return fmt.Errorf("a caption is a string, a list of lines or a list of timed screens")
}

// Scene is one segment of the recording.
type Scene struct {
	ID         int    `yaml:"id" json:"id"`
	Kind       string `yaml:"kind" json:"kind"`
	DurationMS int    `yaml:"duration_ms" json:"duration_ms"`
	// DurationByLang overrides DurationMS for a language. Each language's scene
	// ends about 1.5 s after the later of the scene's last step and that
	// language's narration; DurationMS is the longest of them, which the recorder
	// uses when it pads the recorded span.
	DurationByLang map[string]int `yaml:"duration_by_lang" json:"duration_by_lang,omitempty"`
	// Pacing is how the recorder and the renderer time a terminal scene:
	// "compress" (the default) ends at its content and pads only as far as the
	// renderer needs to fill the scene's length at the shared minimum speed;
	// "content" ends at its content and lets the renderer hold the last frame for
	// whatever length is left; "realtime" plays the recorded span at 1x and draws
	// no fast-forward badge.
	Pacing     string             `yaml:"pacing" json:"pacing,omitempty"`
	Title      map[string]Lines   `yaml:"title" json:"title,omitempty"`
	Subtitle   map[string]Lines   `yaml:"subtitle" json:"subtitle,omitempty"`
	Caption    map[string]Caption `yaml:"caption" json:"caption,omitempty"`
	Narration  map[string]string  `yaml:"narration" json:"narration,omitempty"`
	StatusLeft string             `yaml:"status_left" json:"status_left,omitempty"`
	// StatusChanges replace the status bar's left text partway through a scene.
	// The last change at or before the frame's time wins; without one the scene
	// shows its StatusLeft.
	StatusChanges []StatusChange `yaml:"status_changes" json:"status_changes,omitempty"`
	Inputs        []Input        `yaml:"inputs" json:"inputs,omitempty"`
	Replies       []Reply        `yaml:"replies" json:"replies,omitempty"`
	Text          []string       `yaml:"text" json:"text,omitempty"`
}

// StatusChange is one change of the status bar's left text within a scene.
type StatusChange struct {
	AtMS int    `yaml:"at_ms" json:"at_ms"`
	Left string `yaml:"left" json:"left"`
}

// Input is one prompt typed into a session.
type Input struct {
	Host string `yaml:"host" json:"host"`
	Text string `yaml:"text" json:"text"`
}

// Reply is one rule of a host's control file: what the stub model answers to a
// user message and the tool calls it scripts for that turn.
type Reply struct {
	Host     string            `yaml:"host" json:"host"`
	When     string            `yaml:"when" json:"when,omitempty"`
	Tool     *Tool             `yaml:"tool" json:"tool,omitempty"`
	Sequence []Step            `yaml:"sequence" json:"sequence,omitempty"`
	Text     string            `yaml:"text" json:"text,omitempty"`
	Values   map[string]string `yaml:"values" json:"values,omitempty"`
	HoldMS   int               `yaml:"hold_ms" json:"hold_ms,omitempty"`
	// StreamMS streams a text answer over this many milliseconds instead of
	// emitting it at once.
	StreamMS        int               `yaml:"stream_ms" json:"stream_ms,omitempty"`
	AfterToolText   string            `yaml:"after_tool_text" json:"after_tool_text,omitempty"`
	AfterToolValues map[string]string `yaml:"after_tool_values" json:"after_tool_values,omitempty"`
	AfterToolHoldMS int               `yaml:"after_tool_hold_ms" json:"after_tool_hold_ms,omitempty"`
}

// Tool scripts a tool call to a tool the request offers.
type Tool struct {
	MatchName string         `yaml:"match_name" json:"match_name"`
	Arguments map[string]any `yaml:"arguments" json:"arguments,omitempty"`
}

// Step is one tool call of a reply's sequence. Text, when set, is shown before
// the call in the same assistant message. HoldMS delays this step's answer.
type Step struct {
	MatchName string         `yaml:"match_name" json:"match_name"`
	Arguments map[string]any `yaml:"arguments" json:"arguments,omitempty"`
	Text      string         `yaml:"text" json:"text,omitempty"`
	HoldMS    int            `yaml:"hold_ms" json:"hold_ms,omitempty"`
}

// LoadStoryboard reads and validates a storyboard file.
func LoadStoryboard(path string) (*Storyboard, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s Storyboard
	if err := yaml.Unmarshal(data, &s); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	// An omitted gif_slowdown is the default; a negative one still fails
	// validation below.
	if s.Canvas.GIFSlowdown == 0 {
		s.Canvas.GIFSlowdown = defaultGIFSlowdown
	}
	if err := s.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &s, nil
}

// Validate checks the parts the recorder and the renderer rely on.
func (s *Storyboard) Validate() error {
	if s.Version != 1 {
		return fmt.Errorf("unsupported version %d", s.Version)
	}
	if s.Canvas.Width <= 0 || s.Canvas.Height <= 0 || s.Canvas.FPS <= 0 || s.Canvas.MP4FPS <= 0 {
		return fmt.Errorf("canvas is incomplete")
	}
	if s.Canvas.MinSpeed < 1.5 {
		return fmt.Errorf("canvas.min_speed is %v, want at least 1.5", s.Canvas.MinSpeed)
	}
	if s.Canvas.GIFSlowdown <= 0 {
		return fmt.Errorf("canvas.gif_slowdown is %v, want a positive display-time factor", s.Canvas.GIFSlowdown)
	}
	for _, name := range []string{"left", "right"} {
		host, ok := s.Hosts[name]
		if !ok || host.Hostname == "" || host.Agent == "" || host.Session == "" {
			return fmt.Errorf("hosts.%s is incomplete", name)
		}
	}
	if s.Status.Left["pair"] == "" || s.Status.Left["debug"] == "" || s.Status.Right == "" {
		return fmt.Errorf("status is incomplete")
	}
	for _, lang := range []string{"en", "zh"} {
		if s.Badge[lang] == "" {
			return fmt.Errorf("badge.%s is empty", lang)
		}
	}
	if len(s.Scenes) == 0 {
		return fmt.Errorf("no scenes")
	}
	seen := make(map[int]bool, len(s.Scenes))
	for i := range s.Scenes {
		scene := &s.Scenes[i]
		if seen[scene.ID] {
			return fmt.Errorf("scene id %d appears twice", scene.ID)
		}
		seen[scene.ID] = true
		if scene.DurationMS <= 0 {
			return fmt.Errorf("scene %d has no duration", scene.ID)
		}
		for lang, duration := range scene.DurationByLang {
			if lang != "en" && lang != "zh" {
				return fmt.Errorf("scene %d has a duration for unknown language %q", scene.ID, lang)
			}
			if duration <= 0 {
				return fmt.Errorf("scene %d has no %s duration", scene.ID, lang)
			}
		}
		switch scene.Pacing {
		case "", "compress", "content", "realtime":
		default:
			return fmt.Errorf("scene %d has unknown pacing %q", scene.ID, scene.Pacing)
		}
		switch scene.Kind {
		case "title":
			for _, lang := range []string{"en", "zh"} {
				if len(scene.Title[lang]) == 0 || len(scene.Subtitle[lang]) == 0 {
					return fmt.Errorf("scene %d has no %s title or subtitle", scene.ID, lang)
				}
			}
		case "terminals":
			for _, lang := range []string{"en", "zh"} {
				caption, ok := scene.Caption[lang]
				if !ok || len(caption.Screens) == 0 {
					return fmt.Errorf("scene %d has no %s caption", scene.ID, lang)
				}
				last := -1
				for i, screen := range caption.Screens {
					if len(screen.Lines) == 0 {
						return fmt.Errorf("scene %d has an empty %s caption screen", scene.ID, lang)
					}
					if len(screen.Lines) > 2 {
						return fmt.Errorf("scene %d %s caption screen at %dms has %d lines, want at most two at the standard size",
							scene.ID, lang, screen.AtMS, len(screen.Lines))
					}
					if i == 0 && screen.AtMS != 0 {
						return fmt.Errorf("scene %d starts its %s caption at %dms, want 0", scene.ID, lang, screen.AtMS)
					}
					if screen.AtMS < 0 || screen.AtMS <= last {
						return fmt.Errorf("scene %d has %s caption screens out of order at %dms", scene.ID, lang, screen.AtMS)
					}
					if screen.AtMS >= scene.DurationFor(lang) {
						return fmt.Errorf("scene %d shows its %s caption screen at %dms, past its end %dms",
							scene.ID, lang, screen.AtMS, scene.DurationFor(lang))
					}
					last = screen.AtMS
				}
			}
			if s.Status.Left[scene.StatusLeft] == "" {
				return fmt.Errorf("scene %d names unknown status %q", scene.ID, scene.StatusLeft)
			}
			last := -1
			for _, change := range scene.StatusChanges {
				if change.AtMS < 0 {
					return fmt.Errorf("scene %d has a status change at negative time %d", scene.ID, change.AtMS)
				}
				if change.AtMS >= scene.DurationMS {
					return fmt.Errorf("scene %d has a status change at %dms, past its end %dms", scene.ID, change.AtMS, scene.DurationMS)
				}
				if change.AtMS < last {
					return fmt.Errorf("scene %d has status changes out of order", scene.ID)
				}
				last = change.AtMS
				if s.Status.Left[change.Left] == "" {
					return fmt.Errorf("scene %d names unknown status %q in a change", scene.ID, change.Left)
				}
			}
			for _, input := range scene.Inputs {
				if input.Host != "left" && input.Host != "right" {
					return fmt.Errorf("scene %d input has unknown host %q", scene.ID, input.Host)
				}
			}
			for _, reply := range scene.Replies {
				if reply.Host != "left" && reply.Host != "right" {
					return fmt.Errorf("scene %d reply has unknown host %q", scene.ID, reply.Host)
				}
				answers := 0
				if reply.Tool != nil {
					answers++
				}
				if len(reply.Sequence) > 0 {
					answers++
				}
				if reply.Text != "" {
					answers++
				}
				if answers > 1 {
					return fmt.Errorf("scene %d reply on %s sets more than one of tool, sequence and text", scene.ID, reply.Host)
				}
				if reply.Tool != nil && reply.Tool.MatchName == "" {
					return fmt.Errorf("scene %d reply has a tool with no match_name", scene.ID)
				}
				for _, step := range reply.Sequence {
					if step.MatchName == "" {
						return fmt.Errorf("scene %d reply has a sequence step with no match_name", scene.ID)
					}
				}
			}
		case "outro":
			if len(scene.Text) == 0 {
				return fmt.Errorf("scene %d has no text", scene.ID)
			}
		default:
			return fmt.Errorf("scene %d has unknown kind %q", scene.ID, scene.Kind)
		}
	}
	if check := s.Isolation; check != nil {
		if check.Host != "left" && check.Host != "right" {
			return fmt.Errorf("isolation host is %q, want left or right", check.Host)
		}
		if check.Prompt == "" || check.Done == "" || check.Forbid == "" {
			return fmt.Errorf("isolation check needs a prompt, a done text and a forbidden name")
		}
	}
	return nil
}

// DurationMS is the length of the scenes up to lastScene.
func (s *Storyboard) DurationMS(lastScene int) int {
	total := 0
	for _, scene := range s.Scenes {
		if scene.ID <= lastScene {
			total += scene.DurationMS
		}
	}
	return total
}

// Scene returns the scene with the given id.
func (s *Storyboard) Scene(id int) *Scene {
	for i := range s.Scenes {
		if s.Scenes[i].ID == id {
			return &s.Scenes[i]
		}
	}
	return nil
}

// DurationFor returns the scene's length in the given language.
func (s *Scene) DurationFor(lang string) int {
	if duration, ok := s.DurationByLang[lang]; ok && duration > 0 {
		return duration
	}
	return s.DurationMS
}

// isolationAgents reads the newest list_agents result from the stub model's
// request log and returns the addresses it lists. A result without an agents
// key is an error, so a truncated or renamed result cannot pass as an empty
// list.
func isolationAgents(data []byte) ([]string, error) {
	// The tool result is a JSON string inside the logged request, so its quotes
	// are escaped there; read it unescaped.
	text := strings.ReplaceAll(string(data), `\"`, `"`)
	idx := strings.LastIndex(text, `"self_address"`)
	if idx < 0 {
		return nil, fmt.Errorf("no list_agents result appeared")
	}
	// Find the object that contains self_address: scan back to the nearest
	// opening brace that no closing brace before it matches. A plain
	// LastIndex("{") would pick the last object in the agents array instead.
	depth, start := 0, -1
	for i := idx - 1; i >= 0; i-- {
		switch text[i] {
		case '}':
			depth++
		case '{':
			if depth == 0 {
				start = i
			} else {
				depth--
			}
		}
		if start >= 0 {
			break
		}
	}
	if start < 0 {
		return nil, fmt.Errorf("the list_agents result has no enclosing object")
	}
	depth, end := 0, -1
	for i := start; i < len(text) && end < 0; i++ {
		switch text[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				end = i
			}
		}
	}
	if end < 0 {
		return nil, fmt.Errorf("the list_agents result is not complete JSON")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(text[start:end+1]), &fields); err != nil {
		return nil, fmt.Errorf("parsing the list_agents result: %w", err)
	}
	raw, ok := fields["agents"]
	if !ok {
		return nil, fmt.Errorf("the list_agents result has no agents key")
	}
	var entries []struct {
		Address string `json:"address"`
	}
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("parsing the list_agents agents list: %w", err)
	}
	addresses := make([]string, 0, len(entries))
	for _, entry := range entries {
		addresses = append(addresses, entry.Address)
	}
	return addresses, nil
}
