// Command fakecodex stands in for Codex CLI's executable in the end-to-end
// tests. It records every invocation and, for `queue`, replays a scripted
// outcome so a test can drive acceptance, a missing thread, an uncertain
// failure and a delivery that runs past its time limit without Codex installed.
//
// Environment:
//
//	PEERS_FAKE_CODEX_LOG     file that receives one JSON line per invocation
//	PEERS_FAKE_CODEX_SCRIPT  JSON file holding the outcomes for `queue`
//	PEERS_FAKE_CODEX_STATE   directory holding the queue counter and the
//	                         `mcp get|add|remove` registration file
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
	case "mcp":
		runMCP(argv[2:])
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

// registration is the fake's record of one `mcp add` registration.
type registration struct {
	Name    string   `json:"name"`
	Command []string `json:"command"`
}

// runMCP implements the parts of `codex mcp` the install and uninstall tests
// use: get, add and remove, persisted in one JSON file under the state
// directory.
func runMCP(args []string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "fakecodex: mcp needs a subcommand")
		os.Exit(2)
	}
	stateDir := os.Getenv("PEERS_FAKE_CODEX_STATE")
	if stateDir == "" {
		fmt.Fprintln(os.Stderr, "fakecodex: PEERS_FAKE_CODEX_STATE is not set")
		os.Exit(2)
	}
	registrations, err := loadRegistrations(stateDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fakecodex: reading registrations: %v\n", err)
		os.Exit(1)
	}
	switch args[0] {
	case "get":
		runMCPGet(registrations, args[1:])
	case "add":
		runMCPAdd(stateDir, registrations, args[1:])
	case "remove":
		runMCPRemove(stateDir, registrations, args[1:])
	default:
		fmt.Fprintf(os.Stderr, "fakecodex: unknown mcp subcommand %q\n", args[0])
		os.Exit(2)
	}
}

func runMCPGet(registrations map[string][]string, args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "fakecodex: mcp get needs a name")
		os.Exit(2)
	}
	name := args[0]
	asJSON := false
	for _, arg := range args[1:] {
		if arg == "--json" {
			asJSON = true
		}
	}
	command, ok := registrations[name]
	if !ok {
		fmt.Fprintf(os.Stderr, "fakecodex: no MCP server named %q\n", name)
		os.Exit(1)
	}
	if asJSON {
		data, _ := json.Marshal(registration{Name: name, Command: command})
		_, _ = fmt.Fprintln(os.Stdout, string(data))
		return
	}
	_, _ = fmt.Fprintf(os.Stdout, "%s: %s\n", name, strings.Join(command, " "))
}

func runMCPAdd(stateDir string, registrations map[string][]string, args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "fakecodex: mcp add needs a name")
		os.Exit(2)
	}
	name := args[0]
	command := args[1:]
	if len(command) > 0 && command[0] == "--" {
		command = command[1:]
	}
	registrations[name] = command
	if err := saveRegistrations(stateDir, registrations); err != nil {
		fmt.Fprintf(os.Stderr, "fakecodex: writing registrations: %v\n", err)
		os.Exit(1)
	}
}

func runMCPRemove(stateDir string, registrations map[string][]string, args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "fakecodex: mcp remove needs a name")
		os.Exit(2)
	}
	delete(registrations, args[0])
	if err := saveRegistrations(stateDir, registrations); err != nil {
		fmt.Fprintf(os.Stderr, "fakecodex: writing registrations: %v\n", err)
		os.Exit(1)
	}
}

func registrationsPath(stateDir string) string {
	return filepath.Join(stateDir, "registrations.json")
}

func loadRegistrations(stateDir string) (map[string][]string, error) {
	data, err := os.ReadFile(registrationsPath(stateDir))
	if os.IsNotExist(err) {
		return map[string][]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	var stored []registration
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, err
	}
	out := make(map[string][]string, len(stored))
	for _, reg := range stored {
		out[reg.Name] = reg.Command
	}
	return out, nil
}

func saveRegistrations(stateDir string, registrations map[string][]string) error {
	stored := make([]registration, 0, len(registrations))
	for name, command := range registrations {
		stored = append(stored, registration{Name: name, Command: command})
	}
	data, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	return os.WriteFile(registrationsPath(stateDir), data, 0o644)
}
