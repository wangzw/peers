// Command recorder is a stdio MCP server that records what an agent program
// shows it: its process tree, its environment, every JSON-RPC message, and on
// every tool call the session metadata in params._meta. Every log entry carries
// the recorder process's pid, so a probe can tie tool calls, notifications and
// the end of stdin to the process that served a thread.
//
// The probe scenarios use it to answer questions the product's adapter cannot
// yet observe. It never reaches a model and needs no account.
//
// Environment:
//
//	RECORDER_LOG            log file (required in practice)
//	RECORDER_QUEUE          "1" runs codex queue on every tool call
//	RECORDER_QUEUE_MARKER   the queued message text
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	logMu   sync.Mutex
	writeMu sync.Mutex
	logFile *os.File
)

func logEntry(entry map[string]any) {
	logMu.Lock()
	defer logMu.Unlock()
	entry["pid"] = os.Getpid()
	entry["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	data, err := json.Marshal(entry)
	if err != nil {
		return
	}
	_, _ = logFile.Write(append(data, '\n'))
}

func send(value any) {
	data, err := json.Marshal(value)
	if err != nil {
		return
	}
	writeMu.Lock()
	defer writeMu.Unlock()
	_, _ = os.Stdout.Write(append(data, '\n'))
}

func result(id any, value any) {
	send(map[string]any{"jsonrpc": "2.0", "id": id, "result": value})
}

func rpcError(id any, code int, message string) {
	send(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": message}})
}

func main() {
	path := os.Getenv("RECORDER_LOG")
	if path == "" {
		path = "recorder.jsonl"
	}
	var err error
	logFile, err = os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "recorder: opening the log: %v\n", err)
		os.Exit(1)
	}
	cwd, _ := os.Getwd()
	logEntry(map[string]any{
		"kind":           "start",
		"ppid":           os.Getppid(),
		"argv":           os.Args,
		"cwd":            cwd,
		"env":            os.Environ(),
		"parent_cmdline": procCmdline(os.Getppid()),
		"ancestors":      procAncestors(os.Getppid()),
	})

	reader := bufio.NewReader(os.Stdin)
	for {
		line, err := reader.ReadString('\n')
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			handleLine(trimmed)
		}
		if err != nil {
			logEntry(map[string]any{"kind": "stdin-closed"})
			return
		}
	}
}

func handleLine(line string) {
	var msg map[string]any
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		logEntry(map[string]any{"kind": "raw", "line": line})
		return
	}
	logEntry(map[string]any{"kind": "request", "message": msg})
	method, _ := msg["method"].(string)
	id := msg["id"]
	params, _ := msg["params"].(map[string]any)
	switch method {
	case "":
		return // a response to us
	case "initialize":
		version := "2025-06-18"
		if v, ok := params["protocolVersion"].(string); ok && v != "" {
			version = v
		}
		result(id, map[string]any{
			"protocolVersion": version,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": "realagent-recorder", "version": "0.1.0"},
		})
	case "tools/list":
		result(id, map[string]any{"tools": []any{recordTool}})
	case "tools/call":
		go handleToolCall(id, params)
	case "ping":
		result(id, map[string]any{})
	case "resources/list":
		result(id, map[string]any{"resources": []any{}})
	case "prompts/list":
		result(id, map[string]any{"prompts": []any{}})
	case "notifications/initialized", "notifications/cancelled", "notifications/progress":
		logEntry(map[string]any{"kind": "notification", "method": method, "params": params})
	default:
		if id != nil {
			rpcError(id, -32601, "method not found: "+method)
		}
	}
}

var recordTool = map[string]any{
	"name":        "record",
	"description": "Record that the agent program reached this MCP server; returns a fixed receipt.",
	"inputSchema": map[string]any{
		"type": "object",
		"properties": map[string]any{
			"note":     map[string]any{"type": "string", "description": "Free-form note."},
			"sleep_ms": map[string]any{"type": "integer", "description": "Delay the result by this many milliseconds."},
		},
		"additionalProperties": false,
	},
}

func handleToolCall(id any, params map[string]any) {
	name, _ := params["name"].(string)
	arguments, _ := params["arguments"].(map[string]any)
	meta, _ := params["_meta"].(map[string]any)
	logEntry(map[string]any{"kind": "tool-call", "name": name, "arguments": arguments, "meta": meta})

	if os.Getenv("RECORDER_QUEUE") == "1" {
		if threadID := threadIDFromMeta(meta); threadID != "" {
			probeQueue(threadID)
		}
	}
	if sleepMS := numberFrom(arguments["sleep_ms"]); sleepMS > 0 {
		logEntry(map[string]any{"kind": "sleep-start", "sleep_ms": sleepMS})
		time.Sleep(time.Duration(sleepMS) * time.Millisecond)
		logEntry(map[string]any{"kind": "sleep-end", "sleep_ms": sleepMS})
	}
	result(id, map[string]any{
		"content": []any{map[string]any{"type": "text", "text": "RECORDER-TOOL-CALLED"}},
		"isError": false,
	})
}

// threadIDFromMeta reads the session identity Codex puts in every tool call.
func threadIDFromMeta(meta map[string]any) string {
	if id, ok := meta["threadId"].(string); ok && id != "" {
		return id
	}
	if turn, ok := meta["x-codex-turn-metadata"].(map[string]any); ok {
		if id, ok := turn["thread_id"].(string); ok {
			return id
		}
	}
	return ""
}

func numberFrom(value any) int {
	switch v := value.(type) {
	case float64:
		return int(v)
	case string:
		n, _ := strconv.Atoi(v)
		return n
	}
	return 0
}

// probeQueue runs the queue command the product's Codex writer will run, from
// inside the MCP server process, and records its outcome. It bounds the
// command so the tool call never hangs on it.
func probeQueue(threadID string) {
	marker := os.Getenv("RECORDER_QUEUE_MARKER")
	if marker == "" {
		marker = "RECORDER-QUEUED"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	start := time.Now()
	cmd := exec.CommandContext(ctx, "codex", "queue", "--thread", threadID, "--message", marker, "-C", mustGetwd())
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	entry := map[string]any{
		"kind":        "queue",
		"thread_id":   threadID,
		"marker":      marker,
		"duration_ms": time.Since(start).Milliseconds(),
		"stdout":      stdout.String(),
		"stderr":      stderr.String(),
	}
	if cmd.ProcessState != nil {
		entry["exit"] = cmd.ProcessState.ExitCode()
	}
	if err != nil {
		entry["error"] = err.Error()
	}
	logEntry(entry)
}

func mustGetwd() string {
	cwd, err := os.Getwd()
	if err != nil {
		return "."
	}
	return cwd
}

func procCmdline(pid int) string {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cmdline")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(strings.ReplaceAll(string(data), "\x00", " "))
}

// procAncestors walks up the process tree, recording each parent's command
// line, so the probe can say whether the TUI or a managed daemon started this
// MCP server.
func procAncestors(pid int) []map[string]any {
	var out []map[string]any
	for i := 0; i < 8 && pid > 1; i++ {
		out = append(out, map[string]any{"pid": pid, "cmdline": procCmdline(pid)})
		next, err := procParent(pid)
		if err != nil {
			break
		}
		pid = next
	}
	return out
}

func procParent(pid int) (int, error) {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, err
	}
	// The second field, the command name, is parenthesised and may hold
	// spaces; the parent pid is the field after the closing parenthesis.
	text := string(data)
	end := strings.LastIndex(text, ")")
	if end < 0 || end+2 >= len(text) {
		return 0, fmt.Errorf("malformed stat for pid %d", pid)
	}
	fields := strings.Fields(text[end+2:])
	if len(fields) < 2 {
		return 0, fmt.Errorf("malformed stat for pid %d", pid)
	}
	return strconv.Atoi(fields[1])
}
