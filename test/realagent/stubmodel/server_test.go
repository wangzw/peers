package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testStub struct {
	url     string
	logPath string
	control string
}

func startStub(t *testing.T, control string) *testStub {
	t.Helper()
	dir := t.TempDir()
	controlPath := filepath.Join(dir, "control.json")
	if control != "" {
		if err := os.WriteFile(controlPath, []byte(control), 0o644); err != nil {
			t.Fatalf("writing the control file: %v", err)
		}
	}
	logPath := filepath.Join(dir, "requests.jsonl")
	server, err := NewServer(controlPath, logPath)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(server)
	t.Cleanup(func() {
		ts.Close()
		if err := server.Close(); err != nil {
			t.Errorf("closing the request log: %v", err)
		}
	})
	return &testStub{url: ts.URL, logPath: logPath, control: controlPath}
}

func (s *testStub) post(t *testing.T, path string, body map[string]any) (int, string) {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encoding the request: %v", err)
	}
	resp, err := http.Post(s.url+path, "application/json", bytes.NewReader(data))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading the response: %v", err)
	}
	return resp.StatusCode, string(out)
}

func responsesBody(userText string, tools []any) map[string]any {
	return map[string]any{
		"model":  "stub-model",
		"stream": true,
		"input": []any{map[string]any{
			"type": "message", "role": "user",
			"content": []any{map[string]any{"type": "input_text", "text": userText}},
		}},
		"tools": tools,
	}
}

func readLogLines(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the request log: %v", err)
	}
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		out = append(out, entry)
	}
	return out
}

func TestScriptedToolCallStreams(t *testing.T) {
	stub := startStub(t, `{"rules": [{"when": "CALL_RECORD", "tool": {
		"match_name": "record", "arguments": {"note": "x"}, "call_id": "call_9"}}]}`)
	status, body := stub.post(t, "/v1/responses", responsesBody("please CALL_RECORD", namespacedTools("recorder", "record")))
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, body)
	}
	if !strings.Contains(body, `"type":"function_call"`) {
		t.Fatalf("response has no function call:\n%s", body)
	}
	if !strings.Contains(body, `"name":"record"`) || !strings.Contains(body, `"namespace":"recorder"`) {
		t.Fatalf("response names the wrong tool:\n%s", body)
	}
	if !strings.Contains(body, `"call_id":"call_9"`) {
		t.Fatalf("response has the wrong call id:\n%s", body)
	}
	if !strings.Contains(body, `"arguments":"{\"note\": \"x\"}"`) {
		t.Fatalf("response has the wrong arguments:\n%s", body)
	}
	if !strings.Contains(body, "response.completed") {
		t.Fatalf("stream did not complete:\n%s", body)
	}
}

func TestTextReplyStreams(t *testing.T) {
	stub := startStub(t, "")
	status, body := stub.post(t, "/v1/responses", responsesBody("hello", nil))
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, body)
	}
	if !strings.Contains(body, DefaultText) {
		t.Fatalf("response does not carry the default text:\n%s", body)
	}
}

func TestHeldResponseIsReleasedAfterItsDelay(t *testing.T) {
	stub := startStub(t, `{"hold_ms": 300}`)
	start := time.Now()
	status, body := stub.post(t, "/v1/responses", responsesBody("hold this", nil))
	elapsed := time.Since(start)
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, body)
	}
	if elapsed < 280*time.Millisecond {
		t.Fatalf("response returned after %s, before the 300 ms hold", elapsed)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("response returned after %s, far past the 300 ms hold", elapsed)
	}
}

func TestOneLogLinePerRequest(t *testing.T) {
	stub := startStub(t, "")
	stub.post(t, "/v1/responses", responsesBody("first", nil))
	stub.post(t, "/v1/responses", responsesBody("second", nil))
	lines := readLogLines(t, stub.logPath)
	var requests []map[string]any
	for _, entry := range lines {
		if entry["kind"] == "request" {
			requests = append(requests, entry)
		}
	}
	if len(requests) != 2 {
		t.Fatalf("request lines = %d, want 2", len(requests))
	}
	for i, entry := range requests {
		body, ok := entry["body"].(map[string]any)
		if !ok {
			t.Fatalf("request line %d has no body: %+v", i, entry)
		}
		if _, ok := body["input"]; !ok {
			t.Fatalf("request line %d body has no input: %+v", i, body)
		}
		if entry["ts"] == "" {
			t.Fatalf("request line %d has no timestamp", i)
		}
	}
}

func TestChatCompletionsToolCall(t *testing.T) {
	stub := startStub(t, `{"rules": [{"when": "CALL_RECORD", "tool": {"match_name": "record", "arguments": {}}}]}`)
	body := map[string]any{
		"model":  "stub-model",
		"stream": true,
		"messages": []any{
			map[string]any{"role": "user", "content": "please CALL_RECORD"},
		},
		"tools": []any{map[string]any{"type": "function", "function": map[string]any{"name": "record"}}},
	}
	status, out := stub.post(t, "/v1/chat/completions", body)
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	if !strings.Contains(out, `"name":"record"`) || !strings.Contains(out, `"finish_reason":"tool_calls"`) {
		t.Fatalf("chat stream has no tool call:\n%s", out)
	}
}

// TestChatCompletionsExecScript checks that the chat-completions route answers
// an exec rule with opencode's Code Mode tool carrying the program (I22), so the
// route and the script entry are both exercised.
func TestChatCompletionsExecScript(t *testing.T) {
	program := "return await tools.peer.get_config({})"
	stub := startStub(t, `{"rules": [{"when": "CALL_PEER", "exec": "`+program+`"}]}`)
	body := map[string]any{
		"model":    "stub-model",
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": "please CALL_PEER now"}},
		"tools":    []any{map[string]any{"type": "function", "function": map[string]any{"name": codeModeTool}}},
	}
	status, out := stub.post(t, "/v1/chat/completions", body)
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	if !strings.Contains(out, `"name":"`+codeModeTool+`"`) || !strings.Contains(out, `"finish_reason":"tool_calls"`) {
		t.Fatalf("chat stream has no execute tool call:\n%s", out)
	}
	if !strings.Contains(out, `\"code\":\"`+program+`\"`) {
		t.Fatalf("chat stream does not carry the program:\n%s", out)
	}
	counts := countKinds(t, stub.logPath, "request")
	if counts["request"] != 1 {
		t.Fatalf("request lines = %d, want one", counts["request"])
	}
}

func TestControlErrorIsLoggedAndAnswers500(t *testing.T) {
	stub := startStub(t, "")
	if err := os.WriteFile(stub.control, []byte("{"), 0o644); err != nil {
		t.Fatalf("writing the control file: %v", err)
	}
	status, _ := stub.post(t, "/v1/responses", responsesBody("hello", nil))
	if status != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500 for a malformed control file", status)
	}
	lines := readLogLines(t, stub.logPath)
	found := false
	for _, entry := range lines {
		if entry["kind"] == "control-error" {
			found = true
		}
	}
	if !found {
		t.Fatalf("no control-error line in %v", lines)
	}
}

// countKinds returns how many log lines carry each of the given kinds.
func countKinds(t *testing.T, path string, kinds ...string) map[string]int {
	t.Helper()
	want := map[string]bool{}
	for _, kind := range kinds {
		want[kind] = true
	}
	counts := map[string]int{}
	for _, entry := range readLogLines(t, path) {
		if kind, _ := entry["kind"].(string); want[kind] {
			counts[kind]++
		}
	}
	return counts
}

func TestInvalidJSONBodyLogsOneRequestErrorLine(t *testing.T) {
	stub := startStub(t, "")
	resp, err := http.Post(stub.url+"/v1/responses", "application/json", strings.NewReader("{"))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 for a body that is not JSON", resp.StatusCode)
	}
	counts := countKinds(t, stub.logPath, "request", "request-error")
	if counts["request"] != 0 || counts["request-error"] != 1 {
		t.Fatalf("log has %d request and %d request-error lines, want 0 and 1 (I12: one line per request)",
			counts["request"], counts["request-error"])
	}
}

func TestNonStreamingResponsesAndChat(t *testing.T) {
	stub := startStub(t, "")
	responses := responsesBody("plain", nil)
	responses["stream"] = false
	status, body := stub.post(t, "/v1/responses", responses)
	if status != http.StatusOK {
		t.Fatalf("responses status = %d, body = %s", status, body)
	}
	if !strings.Contains(body, `"object":"response"`) || !strings.Contains(body, `"status":"completed"`) {
		t.Fatalf("non-streaming responses body is not one JSON response:\n%s", body)
	}
	if !strings.Contains(body, DefaultText) {
		t.Fatalf("non-streaming responses body lost the answer:\n%s", body)
	}
	if strings.Contains(body, "data:") {
		t.Fatalf("non-streaming responses body is an event stream:\n%s", body)
	}

	chat := map[string]any{
		"model":    "stub-model",
		"stream":   false,
		"messages": []any{map[string]any{"role": "user", "content": "plain"}},
	}
	status, body = stub.post(t, "/v1/chat/completions", chat)
	if status != http.StatusOK {
		t.Fatalf("chat status = %d, body = %s", status, body)
	}
	if !strings.Contains(body, `"object":"chat.completion"`) || !strings.Contains(body, `"content":"`+DefaultText+`"`) {
		t.Fatalf("non-streaming chat body is wrong:\n%s", body)
	}
	if strings.Contains(body, "data:") {
		t.Fatalf("non-streaming chat body is an event stream:\n%s", body)
	}
}

func TestModelsEndpoint(t *testing.T) {
	stub := startStub(t, "")
	resp, err := http.Get(stub.url + "/v1/models")
	if err != nil {
		t.Fatalf("GET /v1/models: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading the models response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, out)
	}
	if !strings.Contains(string(out), `"object":"list"`) || !strings.Contains(string(out), `"id":"stub-model"`) {
		t.Fatalf("models response = %s", out)
	}
}

func TestControlShutdown(t *testing.T) {
	dir := t.TempDir()
	server, err := NewServer(filepath.Join(dir, "control.json"), filepath.Join(dir, "requests.jsonl"))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	stopped := make(chan struct{}, 1)
	// Set the hook before the HTTP server starts, so no handler goroutine
	// reads the field after it is written.
	server.stop = func() { stopped <- struct{}{} }
	ts := httptest.NewServer(server)
	t.Cleanup(func() {
		ts.Close()
		if err := server.Close(); err != nil {
			t.Errorf("closing the request log: %v", err)
		}
	})
	resp, err := http.Post(ts.URL+"/__control", "application/json", strings.NewReader(`{"shutdown":true}`))
	if err != nil {
		t.Fatalf("POST /__control: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(out), `"shutdown":true`) {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, out)
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("the stub did not act on the shutdown request")
	}
}

func TestRequestBodyBytesLogged(t *testing.T) {
	stub := startStub(t, "")
	body := responsesBody("count my bytes", nil)
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encoding the request: %v", err)
	}
	if status, out := stub.post(t, "/v1/responses", body); status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	got := -1
	for _, entry := range readLogLines(t, stub.logPath) {
		if entry["kind"] == "request" {
			value, _ := entry["body_bytes"].(float64)
			got = int(value)
		}
	}
	if got != len(data) {
		t.Fatalf("body_bytes = %d, want %d", got, len(data))
	}
}

func TestDefaultListenIsLoopback(t *testing.T) {
	listener, err := net.Listen("tcp", defaultListen)
	if err != nil {
		t.Fatalf("listening on the default %s: %v", defaultListen, err)
	}
	defer func() { _ = listener.Close() }()
	addr, ok := listener.Addr().(*net.TCPAddr)
	if !ok || !addr.IP.IsLoopback() {
		t.Fatalf("the default listen address %s bound %v, not loopback", defaultListen, listener.Addr())
	}
}
