// Command fakecodex stands in for Codex CLI's executable in the end-to-end
// tests. It records every invocation and, for `queue`, replays a scripted
// outcome so a test can drive acceptance, a missing thread, an uncertain
// failure and a delivery that runs past its time limit without Codex installed.
// The install and uninstall tests do not use it: they exercise `codex mcp
// get|add|remove` against a shell fake in the test image, so this program
// implements no `mcp` subcommand.
//
// Environment:
//
//	PEERS_FAKE_CODEX_LOG     file that receives one JSON line per invocation
//	PEERS_FAKE_CODEX_SCRIPT  JSON file holding the outcomes for `queue`
//	PEERS_FAKE_CODEX_STATE   directory holding the queue counter
//
// The log line is {"argv": [...], "codex_home": "...", "workdir": "..."}. The
// script is {"queue": [{"exit": 0, "stdout": "...", "stderr": "...",
// "delay_ms": 0}, ...]}; each `queue` invocation consumes the next entry, and an
// invocation past the last entry exits 0 with no output.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func main() {
	argv := os.Args
	logInvocation(argv)

	if len(argv) < 2 {
		fmt.Fprintln(os.Stderr, "fakecodex: no subcommand")
		os.Exit(2)
	}
	switch argv[1] {
	case "queue":
		runQueue(argv[2:])
	default:
		fmt.Fprintf(os.Stderr, "fakecodex: unknown subcommand %q\n", argv[1])
		os.Exit(2)
	}
}

// invocation is one recorded call.
type invocation struct {
	Argv      []string `json:"argv"`
	CodexHome string   `json:"codex_home"`
	Workdir   string   `json:"workdir"`
}

// logInvocation appends one JSON line describing the call to the log file, when
// a log file is configured.
func logInvocation(argv []string) {
	path := os.Getenv("PEERS_FAKE_CODEX_LOG")
	if path == "" {
		return
	}
	workdir, _ := os.Getwd()
	line, err := json.Marshal(invocation{
		Argv:      argv,
		CodexHome: os.Getenv("CODEX_HOME"),
		Workdir:   workdir,
	})
	if err != nil {
		return
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer func() { _ = file.Close() }()
	_, _ = file.Write(append(line, '\n'))
}

// outcome is one scripted result for `queue`.
type outcome struct {
	Exit    int    `json:"exit"`
	Stdout  string `json:"stdout"`
	Stderr  string `json:"stderr"`
	DelayMS int    `json:"delay_ms"`
}

// codexScript is the script file's shape.
type codexScript struct {
	Queue []outcome `json:"queue"`
}

// runQueue replays the next scripted outcome for a `queue` invocation.
func runQueue(args []string) {
	out := nextOutcome()
	if out.DelayMS > 0 {
		time.Sleep(time.Duration(out.DelayMS) * time.Millisecond)
	}
	if out.Stdout != "" {
		_, _ = fmt.Fprint(os.Stdout, out.Stdout)
	}
	if out.Stderr != "" {
		_, _ = fmt.Fprint(os.Stderr, out.Stderr)
	}
	os.Exit(out.Exit)
}

// nextOutcome returns the scripted outcome for this invocation, advancing a
// counter shared across invocations when a state directory is configured. Past
// the last entry the last outcome repeats, because a Broker retries a delivery
// that was not accepted and the same failure must answer every attempt.
func nextOutcome() outcome {
	scriptPath := os.Getenv("PEERS_FAKE_CODEX_SCRIPT")
	if scriptPath == "" {
		return outcome{}
	}
	data, err := os.ReadFile(scriptPath)
	if err != nil {
		return outcome{}
	}
	var script codexScript
	if err := json.Unmarshal(data, &script); err != nil {
		return outcome{}
	}
	if len(script.Queue) == 0 {
		return outcome{}
	}
	index := nextIndex()
	if index < 0 {
		return outcome{}
	}
	if index >= len(script.Queue) {
		index = len(script.Queue) - 1
	}
	return script.Queue[index]
}

// nextIndex returns this invocation's place in the queue script, taken under an
// exclusive lock on a counter file so concurrent invocations each consume one
// entry. Without a state directory the first entry is used every time.
func nextIndex() int {
	stateDir := os.Getenv("PEERS_FAKE_CODEX_STATE")
	if stateDir == "" {
		return 0
	}
	path := filepath.Join(stateDir, "queue.index")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return 0
	}
	defer func() { _ = file.Close() }()
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
		return 0
	}
	defer func() { _ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN) }()
	data, _ := os.ReadFile(path)
	index := 0
	if len(data) > 0 {
		_, _ = fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &index)
	}
	_ = file.Truncate(0)
	_, _ = file.Seek(0, 0)
	_, _ = fmt.Fprintf(file, "%d", index+1)
	_ = file.Sync()
	return index
}
