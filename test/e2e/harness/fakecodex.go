package harness

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// FakeCodex is the fake codex program built for one test, staged on a directory
// as an executable named codex, together with the files it reads and writes.
type FakeCodex struct {
	// Dir holds an executable named codex and is prepended to PATH.
	Dir string
	// Binary is the built fake program.
	Binary string
	// LogPath receives one JSON line per invocation.
	LogPath string
	// ScriptPath holds the scripted outcomes for queue.
	ScriptPath string
	// StateDir holds the queue counter and the mcp registration file.
	StateDir string
}

// StartFakeCodex builds the fake codex program and stages it as codex in dir.
// Env returns the environment a Codex MCP session needs to reach it.
func StartFakeCodex(tb testing.TB, dir string) *FakeCodex {
	tb.Helper()
	binary := BuildPackage(tb, "./test/e2e/fakecodex", runtime.GOOS, runtime.GOARCH)
	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		tb.Fatalf("harness: creating the fake codex state directory: %v", err)
	}
	codex := filepath.Join(dir, "codex")
	if err := os.Symlink(binary, codex); err != nil {
		tb.Fatalf("harness: staging the fake codex program: %v", err)
	}
	return &FakeCodex{
		Dir:        dir,
		Binary:     binary,
		LogPath:    filepath.Join(dir, "codex.log"),
		ScriptPath: filepath.Join(dir, "codex-script.json"),
		StateDir:   stateDir,
	}
}

// Env returns the MCP server environment that puts the fake codex on PATH and
// names its log, script and state files. It is meant for node.CodexSpec.Env.
func (f *FakeCodex) Env() map[string]string {
	return map[string]string{
		"PATH":                    f.Dir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"PEERS_FAKE_CODEX_LOG":    f.LogPath,
		"PEERS_FAKE_CODEX_SCRIPT": f.ScriptPath,
		"PEERS_FAKE_CODEX_STATE":  f.StateDir,
	}
}

// CodexOutcome is one scripted result for a queue invocation.
type CodexOutcome struct {
	Exit    int    `json:"exit"`
	Stdout  string `json:"stdout"`
	Stderr  string `json:"stderr"`
	DelayMS int    `json:"delay_ms"`
}

// WriteScript installs the outcomes the fake replays for queue invocations, in
// order.
func (f *FakeCodex) WriteScript(tb testing.TB, outcomes ...CodexOutcome) {
	tb.Helper()
	data, err := json.Marshal(struct {
		Queue []CodexOutcome `json:"queue"`
	}{Queue: outcomes})
	if err != nil {
		tb.Fatalf("harness: encoding the fake codex script: %v", err)
	}
	if err := os.WriteFile(f.ScriptPath, data, 0o644); err != nil {
		tb.Fatalf("harness: writing the fake codex script: %v", err)
	}
}

// CodexInvocation is one recorded call of the fake codex program.
type CodexInvocation struct {
	Argv      []string `json:"argv"`
	CodexHome string   `json:"codex_home"`
	Workdir   string   `json:"workdir"`
}

// Subcommand returns the fake's first argument, for example queue, or "" when
// the log recorded none.
func (inv CodexInvocation) Subcommand() string {
	if len(inv.Argv) < 2 {
		return ""
	}
	return inv.Argv[1]
}

// ArgValue returns the argument that follows flag on the recorded command line.
func (inv CodexInvocation) ArgValue(flag string) (string, bool) {
	for i := 0; i+1 < len(inv.Argv); i++ {
		if inv.Argv[i] == flag {
			return inv.Argv[i+1], true
		}
	}
	return "", false
}

// Invocations reads the log and returns every recorded call, in order.
func (f *FakeCodex) Invocations(tb testing.TB) []CodexInvocation {
	tb.Helper()
	data, err := os.ReadFile(f.LogPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		tb.Fatalf("harness: reading the fake codex log: %v", err)
	}
	var out []CodexInvocation
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var inv CodexInvocation
		if err := json.Unmarshal([]byte(line), &inv); err != nil {
			tb.Fatalf("harness: decoding a fake codex log line %q: %v", line, err)
		}
		out = append(out, inv)
	}
	return out
}

// QueueInvocations returns the recorded queue calls, in order.
func (f *FakeCodex) QueueInvocations(tb testing.TB) []CodexInvocation {
	tb.Helper()
	var out []CodexInvocation
	for _, inv := range f.Invocations(tb) {
		if inv.Subcommand() == "queue" {
			out = append(out, inv)
		}
	}
	return out
}
