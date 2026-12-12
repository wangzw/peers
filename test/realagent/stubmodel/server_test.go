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

// anthropicMessagesBody builds an Anthropic Messages API request whose user
// message carries one text block.
func anthropicMessagesBody(userText string, tools []any, stream bool) map[string]any {
	return map[string]any{
		"model":      "claude-stub",
		"max_tokens": 1024,
		"stream":     stream,
		"messages": []any{map[string]any{
			"role":    "user",
			"content": []any{map[string]any{"type": "text", "text": userText}},
		}},
		"tools": tools,
	}
}

// anthropicTools offers a tool in the Anthropic shape, whose name sits on the
// tool object itself.
func anthropicTools(names ...string) []any {
	out := make([]any, 0, len(names))
	for _, name := range names {
		out = append(out, map[string]any{
			"name": name, "description": "imported test tool",
			"input_schema": map[string]any{"type": "object"},
		})
	}
	return out
}

// postMessages posts to the Anthropic route with the headers a client sends
// (anthropic-version and anthropic-beta, which the stub ignores) and returns
// the status, content type and body.
func (s *testStub) postMessages(t *testing.T, path string, body map[string]any) (status int, contentType, out string) {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encoding the request: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, s.url+path, bytes.NewReader(data))
	if err != nil {
		t.Fatalf("building the request: %v", err)
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("anthropic-version", "2023-06-01")
	req.Header.Set("anthropic-beta", "prompt-caching-2024-07-31")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading the response: %v", err)
	}
	return resp.StatusCode, resp.Header.Get("content-type"), string(raw)
}

// sseEvent is one parsed server-sent event.
type sseEvent struct {
	Event string
	Data  map[string]any
}

// parseSSE parses the stub's "event: X\ndata: {...}\n\n" stream.
func parseSSE(t *testing.T, body string) []sseEvent {
	t.Helper()
	var events []sseEvent
	for _, block := range strings.Split(body, "\n\n") {
		block = strings.TrimSpace(block)
		if block == "" {
			continue
		}
		var ev sseEvent
		for _, line := range strings.Split(block, "\n") {
			switch {
			case strings.HasPrefix(line, "event: "):
				ev.Event = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev.Data); err != nil {
					t.Fatalf("event %q data is not JSON: %v", ev.Event, err)
				}
			}
		}
		events = append(events, ev)
	}
	return events
}

func eventNames(events []sseEvent) []string {
	names := make([]string, len(events))
	for i, ev := range events {
		names[i] = ev.Event
	}
	return names
}

// obj reads a JSON object from a decoded value.
func obj(t *testing.T, v any, what string) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s = %#v, want an object", what, v)
	}
	return m
}

// assertStreamShape checks what an Anthropic client relies on in every event:
// data.type names the event, and every content_block_* event carries index 0.
func assertStreamShape(t *testing.T, events []sseEvent) {
	t.Helper()
	for _, ev := range events {
		if ev.Data["type"] != ev.Event {
			t.Fatalf("event %q has data.type = %v, want the event name", ev.Event, ev.Data["type"])
		}
		if strings.HasPrefix(ev.Event, "content_block_") && ev.Data["index"] != float64(0) {
			t.Fatalf("event %q index = %v, want 0", ev.Event, ev.Data["index"])
		}
	}
}

// assertMessageStart checks the message object a client reads from
// message_start.
func assertMessageStart(t *testing.T, ev sseEvent) {
	t.Helper()
	if ev.Event != "message_start" {
		t.Fatalf("first event = %q, want message_start", ev.Event)
	}
	message := obj(t, ev.Data["message"], "message_start message")
	if id, _ := message["id"].(string); id == "" {
		t.Fatalf("message_start id = %v, want a non-empty id", message["id"])
	}
	if message["type"] != "message" || message["role"] != "assistant" {
		t.Fatalf("message_start message = %+v", message)
	}
	content, ok := message["content"].([]any)
	if !ok || len(content) != 0 {
		t.Fatalf("message_start content = %#v, want an empty array, not null", message["content"])
	}
	if stop, present := message["stop_reason"]; !present || stop != nil {
		t.Fatalf("message_start stop_reason = %#v, want null", stop)
	}
	if _, ok := message["usage"].(map[string]any); !ok {
		t.Fatalf("message_start usage = %#v, want an object", message["usage"])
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

// TestRequestLogCoversEveryRequest checks that the request log records an
// answered model request with its query, an answered /v1/models probe, an
// unserved path inside and outside /v1 with its query, and a non-JSON body as a
// request-error line, and that the harness endpoints stay out of the log.
func TestRequestLogCoversEveryRequest(t *testing.T) {
	stub := startStub(t, "")

	if status, _, out := stub.postMessages(t, "/v1/messages?beta=true", anthropicMessagesBody("logged", nil, false)); status != http.StatusOK {
		t.Fatalf("POST /v1/messages?beta=true: status = %d, body = %s", status, out)
	}
	resp, err := http.Get(stub.url + "/v1/models")
	if err != nil {
		t.Fatalf("GET /v1/models: %v", err)
	}
	_ = resp.Body.Close()
	if status, _, out := stub.postMessages(t, "/v1/messages/count_tokens?x=1", anthropicMessagesBody("count", nil, false)); status != http.StatusNotFound {
		t.Fatalf("POST /v1/messages/count_tokens: status = %d, body = %s, want 404", status, out)
	}
	resp, err = http.Get(stub.url + "/api/x?y=1")
	if err != nil {
		t.Fatalf("GET /api/x: %v", err)
	}
	_ = resp.Body.Close()
	rawReq, err := http.NewRequest(http.MethodPost, stub.url+"/v1/messages?bad=1", strings.NewReader("not json"))
	if err != nil {
		t.Fatalf("building the non-JSON request: %v", err)
	}
	resp, err = http.DefaultClient.Do(rawReq)
	if err != nil {
		t.Fatalf("POST /v1/messages?bad=1: %v", err)
	}
	_ = resp.Body.Close()
	resp, err = http.Post(stub.url+"/api/x?z=1", "application/json", strings.NewReader("not json"))
	if err != nil {
		t.Fatalf("POST /api/x?z=1: %v", err)
	}
	_ = resp.Body.Close()
	// The harness's own endpoints are excluded by README.
	resp, err = http.Get(stub.url + "/__health")
	if err != nil {
		t.Fatalf("GET /__health: %v", err)
	}
	_ = resp.Body.Close()
	resp, err = http.Post(stub.url+"/__control", "application/json", strings.NewReader(`{"shutdown":false}`))
	if err != nil {
		t.Fatalf("POST /__control: %v", err)
	}
	_ = resp.Body.Close()

	lines := readLogLines(t, stub.logPath)
	want := []struct {
		kind, method, path, query string
		status                    float64
		body                      bool
	}{
		{kind: "request", method: http.MethodPost, path: "/v1/messages", query: "beta=true", status: http.StatusOK, body: true},
		{kind: "request", method: http.MethodGet, path: "/v1/models", status: http.StatusOK},
		{kind: "request", method: http.MethodPost, path: "/v1/messages/count_tokens", query: "x=1", status: http.StatusNotFound, body: true},
		{kind: "request", method: http.MethodGet, path: "/api/x", query: "y=1", status: http.StatusNotFound},
		{kind: "request-error", method: http.MethodPost, path: "/api/x", query: "z=1", status: http.StatusNotFound},
		{kind: "request-error", method: http.MethodPost, path: "/v1/messages", query: "bad=1", status: http.StatusBadRequest},
	}
	for _, w := range want {
		var matches []map[string]any
		for _, entry := range lines {
			query, _ := entry["query"].(string)
			if entry["kind"] == w.kind && entry["method"] == w.method && entry["path"] == w.path && query == w.query {
				matches = append(matches, entry)
			}
		}
		if len(matches) != 1 {
			t.Fatalf("%s %s %s?%s: %d log lines, want exactly one; log:\n%s", w.kind, w.method, w.path, w.query, len(matches), logText(lines))
		}
		if got := matches[0]["status"]; got != w.status {
			t.Fatalf("%s %s?%s status = %v, want %v", w.kind, w.path, w.query, got, w.status)
		}
		if w.body {
			if _, ok := matches[0]["body"].(map[string]any); !ok {
				t.Fatalf("%s %s?%s carries no JSON body: %v", w.kind, w.path, w.query, matches[0])
			}
		}
	}
	for _, entry := range lines {
		if entry["path"] == "/__health" || entry["path"] == "/__control" {
			t.Fatalf("the harness endpoint %v is in the request log", entry["path"])
		}
	}
	requests := 0
	for _, entry := range lines {
		if entry["kind"] == "request" || entry["kind"] == "request-error" {
			requests++
		}
	}
	if requests != len(want) {
		t.Fatalf("request lines = %d, want %d (one per request); log:\n%s", requests, len(want), logText(lines))
	}
}

// TestControlErrorLogsAnsweredStatus checks that a request answered 500 because
// the control file is malformed logs status 500, the status actually answered,
// beside its control-error line.
func TestControlErrorLogsAnsweredStatus(t *testing.T) {
	stub := startStub(t, "{not json")
	status, _, out := stub.postMessages(t, "/v1/messages?ctl=1", anthropicMessagesBody("x", nil, false))
	if status != http.StatusInternalServerError {
		t.Fatalf("status = %d, body = %s, want 500", status, out)
	}
	var requests, controlErrors int
	for _, entry := range readLogLines(t, stub.logPath) {
		switch {
		case entry["kind"] == "request" && entry["path"] == "/v1/messages" && entry["query"] == "ctl=1":
			requests++
			if entry["status"] != float64(http.StatusInternalServerError) {
				t.Fatalf("the request line status = %v, want 500", entry["status"])
			}
		case entry["kind"] == "control-error":
			controlErrors++
		}
	}
	if requests != 1 || controlErrors != 1 {
		t.Fatalf("request lines = %d and control-error lines = %d, want one of each", requests, controlErrors)
	}
}

// logText renders a request log for a failure message.
func logText(lines []map[string]any) string {
	var b strings.Builder
	for _, entry := range lines {
		data, _ := json.Marshal(entry)
		b.Write(data)
		b.WriteByte('\n')
	}
	return b.String()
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

// responsesBodyWithToolResult builds a Responses API request whose newest user
// text is userText and whose earlier tool result carries result.
func responsesBodyWithToolResult(result, userText string) map[string]any {
	return map[string]any{
		"model":  "stub-model",
		"stream": true,
		"input": []any{
			map[string]any{"type": "message", "role": "user", "content": []any{
				map[string]any{"type": "input_text", "text": "call the tool"},
			}},
			map[string]any{"type": "function_call_output", "call_id": "call_1", "output": result},
			map[string]any{"type": "message", "role": "user", "content": []any{
				map[string]any{"type": "input_text", "text": userText},
			}},
		},
	}
}

// anthropicMessagesBodyWithToolResult builds an Anthropic Messages API request
// whose newest user text is userText and whose earlier tool result carries
// result.
func anthropicMessagesBodyWithToolResult(result, userText string) map[string]any {
	return map[string]any{
		"model":      "claude-stub",
		"max_tokens": 1024,
		"stream":     true,
		"messages": []any{
			map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "call the tool"}}},
			map[string]any{"role": "assistant", "content": []any{map[string]any{
				"type": "tool_use", "id": "toolu_1", "name": "record", "input": map[string]any{},
			}}},
			map[string]any{"role": "user", "content": []any{map[string]any{
				"type": "tool_result", "tool_use_id": "toolu_1", "content": result,
			}}},
			map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": userText}}},
		},
	}
}

// TestSubstitutesValueAnswersBothShapes checks that a rule fills its
// placeholder from the newest tool result on the Responses and the Anthropic
// Messages routes.
func TestSubstitutesValueAnswersBothShapes(t *testing.T) {
	stub := startStub(t, `{"rules": [{"when": "SAY_KEY", "text": "The pairing key is {{key}}.",
		"values": {"key": "pairing key: ([A-Za-z0-9-]+)"}}]}`)
	status, body := stub.post(t, "/v1/responses", responsesBodyWithToolResult("pairing key: 4F2A-9C1B", "now SAY_KEY"))
	if status != http.StatusOK {
		t.Fatalf("responses status = %d, body = %s", status, body)
	}
	if !strings.Contains(body, "The pairing key is 4F2A-9C1B.") {
		t.Fatalf("responses body does not carry the substituted value:\n%s", body)
	}

	status, _, body = stub.postMessages(t, "/v1/messages",
		anthropicMessagesBodyWithToolResult("pairing key: 4F2A-9C1B", "now SAY_KEY"))
	if status != http.StatusOK {
		t.Fatalf("messages status = %d, body = %s", status, body)
	}
	if !strings.Contains(body, "The pairing key is 4F2A-9C1B.") {
		t.Fatalf("messages body does not carry the substituted value:\n%s", body)
	}
}

// TestMissingValueAnswersErrorStatus checks that a placeholder whose pattern
// does not match is answered with an error status and logged, on both routes.
func TestMissingValueAnswersErrorStatus(t *testing.T) {
	stub := startStub(t, `{"rules": [{"when": "SAY_KEY", "text": "The pairing key is {{key}}.",
		"values": {"key": "pairing key: ([A-Za-z0-9-]+)"}}]}`)
	status, body := stub.post(t, "/v1/responses", responsesBodyWithToolResult("no key here", "now SAY_KEY"))
	if status != http.StatusInternalServerError {
		t.Fatalf("responses status = %d, body = %s, want 500 for a missing value", status, body)
	}
	status, _, body = stub.postMessages(t, "/v1/messages",
		anthropicMessagesBodyWithToolResult("no key here", "now SAY_KEY"))
	if status != http.StatusInternalServerError {
		t.Fatalf("messages status = %d, body = %s, want 500 for a missing value", status, body)
	}

	found := false
	for _, entry := range readLogLines(t, stub.logPath) {
		if entry["kind"] != "reply-error" {
			continue
		}
		detail, _ := entry["detail"].(string)
		if strings.Contains(detail, "key") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no reply-error line naming the placeholder in the request log")
	}
}

// TestMessagesTextStreams checks the Anthropic event order and content for a
// streamed text answer, and that the request reaches the request log.
func TestMessagesTextStreams(t *testing.T) {
	stub := startStub(t, "")
	status, contentType, out := stub.postMessages(t, "/v1/messages?beta=true", anthropicMessagesBody("hello", nil, true))
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	if !strings.HasPrefix(contentType, "text/event-stream") {
		t.Fatalf("content-type = %q, want text/event-stream", contentType)
	}
	events := parseSSE(t, out)
	want := []string{"message_start", "content_block_start", "content_block_delta", "content_block_stop", "message_delta", "message_stop"}
	if len(events) != len(want) {
		t.Fatalf("events = %v, want %v", eventNames(events), want)
	}
	for i, name := range want {
		if events[i].Event != name {
			t.Fatalf("event %d = %q, want %q (order %v)", i, events[i].Event, name, eventNames(events))
		}
	}
	assertStreamShape(t, events)
	assertMessageStart(t, events[0])
	usage := obj(t, events[4].Data["usage"], "message_delta usage")
	if want := float64(estimateTokens(DefaultText)); usage["output_tokens"] != want {
		t.Fatalf("message_delta usage.output_tokens = %v, want %v", usage["output_tokens"], want)
	}
	start := obj(t, events[1].Data["content_block"], "content block")
	if start["type"] != "text" {
		t.Fatalf("content block = %+v, want a text block", start)
	}
	delta := obj(t, events[2].Data["delta"], "delta")
	if delta["type"] != "text_delta" || delta["text"] != DefaultText {
		t.Fatalf("delta = %+v, want the default text", delta)
	}
	mdelta := obj(t, events[4].Data["delta"], "message delta")
	if mdelta["stop_reason"] != "end_turn" {
		t.Fatalf("stop_reason = %v, want end_turn", mdelta["stop_reason"])
	}
	found := false
	for _, entry := range readLogLines(t, stub.logPath) {
		if entry["kind"] == "request" && entry["path"] == "/v1/messages" {
			found = true
		}
	}
	if !found {
		t.Fatalf("the /v1/messages request was not logged")
	}
}

// TestMessagesToolUseStreams checks that a streamed tool use concatenates its
// input_json_delta chunks into the rule's arguments and ends with stop_reason
// tool_use.
func TestMessagesToolUseStreams(t *testing.T) {
	stub := startStub(t, `{"rules": [{"when": "CALL_RECORD", "tool": {
		"match_name": "record", "arguments": {"note": "x"}}}]}`)
	status, contentType, out := stub.postMessages(t, "/v1/messages",
		anthropicMessagesBody("please CALL_RECORD", anthropicTools("record"), true))
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	if !strings.HasPrefix(contentType, "text/event-stream") {
		t.Fatalf("content-type = %q, want text/event-stream", contentType)
	}
	events := parseSSE(t, out)
	if len(events) < 6 {
		t.Fatalf("events = %v, too short for a tool use", eventNames(events))
	}
	if events[1].Event != "content_block_start" {
		t.Fatalf("events start %v", eventNames(events))
	}
	assertStreamShape(t, events)
	assertMessageStart(t, events[0])
	start := obj(t, events[1].Data["content_block"], "content block")
	if start["type"] != "tool_use" || start["name"] != "record" {
		t.Fatalf("content block = %+v, want a tool_use named record", start)
	}
	firstID, _ := start["id"].(string)
	if firstID == "" {
		t.Fatalf("the tool use has no id: %+v", start)
	}
	var partial strings.Builder
	deltas := 0
	for _, ev := range events[2 : len(events)-3] {
		if ev.Event != "content_block_delta" {
			t.Fatalf("event %q in a tool use's deltas, want content_block_delta", ev.Event)
		}
		delta := obj(t, ev.Data["delta"], "delta")
		if delta["type"] != "input_json_delta" {
			t.Fatalf("delta = %+v, want input_json_delta", delta)
		}
		chunk, _ := delta["partial_json"].(string)
		partial.WriteString(chunk)
		deltas++
	}
	if deltas < 2 {
		t.Fatalf("deltas = %d, want the input split across several", deltas)
	}
	var input map[string]any
	if err := json.Unmarshal([]byte(partial.String()), &input); err != nil {
		t.Fatalf("concatenated partial_json %q does not parse: %v", partial.String(), err)
	}
	if input["note"] != "x" {
		t.Fatalf("input = %+v, want the rule's input", input)
	}
	if got := events[len(events)-3].Event; got != "content_block_stop" {
		t.Fatalf("event before the stop reason = %q, want content_block_stop", got)
	}
	mdelta := obj(t, events[len(events)-2].Data["delta"], "message delta")
	if mdelta["stop_reason"] != "tool_use" {
		t.Fatalf("stop_reason = %v, want tool_use", mdelta["stop_reason"])
	}
	usage := obj(t, events[len(events)-2].Data["usage"], "message_delta usage")
	if want := float64(estimateTokens(`{"note": "x"}`)); usage["output_tokens"] != want {
		t.Fatalf("message_delta usage.output_tokens = %v, want %v", usage["output_tokens"], want)
	}
	if got := events[len(events)-1].Event; got != "message_stop" {
		t.Fatalf("last event = %q, want message_stop", got)
	}

	// A second tool use gets a different id.
	_, _, out2 := stub.postMessages(t, "/v1/messages",
		anthropicMessagesBody("please CALL_RECORD", anthropicTools("record"), true))
	start2 := obj(t, parseSSE(t, out2)[1].Data["content_block"], "second content block")
	secondID, _ := start2["id"].(string)
	if secondID == "" {
		t.Fatalf("the second tool use has no id: %+v", start2)
	}
	if secondID == firstID {
		t.Fatalf("two tool uses share the id %q, want different ids", firstID)
	}
}

// TestMessagesToolUseSplitsOnRuneBoundary checks that a streamed tool use whose
// arguments are split between chunks keeps a multibyte character intact, so the
// concatenated partial_json equals the rule's arguments byte for byte.
func TestMessagesToolUseSplitsOnRuneBoundary(t *testing.T) {
	const arguments = `{"m":"你好"}`
	stub := startStub(t, `{"rules": [{"when": "CALL_RECORD", "tool": {
		"match_name": "record", "arguments": {"m":"你好"}}}]}`)
	_, _, out := stub.postMessages(t, "/v1/messages",
		anthropicMessagesBody("please CALL_RECORD", anthropicTools("record"), true))
	var partial strings.Builder
	for _, ev := range parseSSE(t, out) {
		if ev.Event != "content_block_delta" {
			continue
		}
		delta := obj(t, ev.Data["delta"], "delta")
		chunk, _ := delta["partial_json"].(string)
		partial.WriteString(chunk)
	}
	if partial.String() != arguments {
		t.Fatalf("concatenated partial_json = %q, want %q", partial.String(), arguments)
	}
	var input map[string]string
	if err := json.Unmarshal([]byte(partial.String()), &input); err != nil {
		t.Fatalf("concatenated partial_json does not parse: %v", err)
	}
	if input["m"] != "你好" {
		t.Fatalf("input m = %q, want 你好", input["m"])
	}
}

// TestMessagesNonStreaming checks the plain JSON message the stub returns when
// the request does not ask for streaming.
func TestMessagesNonStreaming(t *testing.T) {
	stub := startStub(t, "")
	status, contentType, out := stub.postMessages(t, "/v1/messages", anthropicMessagesBody("plain", nil, false))
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	if !strings.HasPrefix(contentType, "application/json") {
		t.Fatalf("content-type = %q, want application/json", contentType)
	}
	if strings.Contains(out, "event:") {
		t.Fatalf("non-streaming body is an event stream:\n%s", out)
	}
	var msg map[string]any
	if err := json.Unmarshal([]byte(out), &msg); err != nil {
		t.Fatalf("decoding the message: %v", err)
	}
	if msg["type"] != "message" || msg["role"] != "assistant" || msg["model"] != "claude-stub" {
		t.Fatalf("message = %+v", msg)
	}
	if msg["stop_reason"] != "end_turn" {
		t.Fatalf("stop_reason = %v, want end_turn", msg["stop_reason"])
	}
	content, ok := msg["content"].([]any)
	if !ok || len(content) != 1 {
		t.Fatalf("content = %#v, want one block", msg["content"])
	}
	block := obj(t, content[0], "content block")
	if block["type"] != "text" || block["text"] != DefaultText {
		t.Fatalf("content block = %+v, want the default text", block)
	}
}

// TestMessagesNonStreamingToolUse checks that a non-streaming tool use carries
// the tool's parsed input as an object.
func TestMessagesNonStreamingToolUse(t *testing.T) {
	stub := startStub(t, `{"rules": [{"when": "CALL_RECORD", "tool": {
		"match_name": "record", "arguments": {"note": "x"}}}]}`)
	status, _, out := stub.postMessages(t, "/v1/messages",
		anthropicMessagesBody("please CALL_RECORD", anthropicTools("record"), false))
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	var msg map[string]any
	if err := json.Unmarshal([]byte(out), &msg); err != nil {
		t.Fatalf("decoding the message: %v", err)
	}
	if msg["stop_reason"] != "tool_use" {
		t.Fatalf("stop_reason = %v, want tool_use", msg["stop_reason"])
	}
	content, ok := msg["content"].([]any)
	if !ok || len(content) != 1 {
		t.Fatalf("content = %#v, want one block", msg["content"])
	}
	block := obj(t, content[0], "content block")
	if block["type"] != "tool_use" || block["name"] != "record" {
		t.Fatalf("content block = %+v, want a tool_use named record", block)
	}
	if id, _ := block["id"].(string); id == "" {
		t.Fatalf("the tool use has no id: %+v", block)
	}
	input := obj(t, block["input"], "tool input")
	if input["note"] != "x" {
		t.Fatalf("input = %+v, want the rule's input", input)
	}
}

// TestMessagesCountTokensNotFound checks that the token count endpoint is left
// to answer 404, so the client estimates.
func TestMessagesCountTokensNotFound(t *testing.T) {
	stub := startStub(t, "")
	status, _, out := stub.postMessages(t, "/v1/messages/count_tokens", anthropicMessagesBody("count", nil, false))
	if status != http.StatusNotFound {
		t.Fatalf("status = %d, body = %s, want 404", status, out)
	}
}

// TestMessagesSequenceStepStreamsTextAndTool checks that a sequence step with
// text emits a text block and a tool_use block in the same assistant message,
// which is how a turn explains itself before calling the other agent.
func TestMessagesSequenceStepStreamsTextAndTool(t *testing.T) {
	stub := startStub(t, `{"rules": [{"when": "ASK", "sequence": [
		{"match_name": "record", "arguments": {"x": 1}, "text": "before the call"},
		{"match_name": "record", "arguments": {"x": 2}}
	], "after_tool_text": "done"}]}`)
	status, _, out := stub.postMessages(t, "/v1/messages",
		anthropicMessagesBody("please ASK", anthropicTools("record"), true))
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	seenText, seenTool := false, false
	for _, ev := range parseSSE(t, out) {
		switch ev.Event {
		case "content_block_start":
			block, _ := ev.Data["content_block"].(map[string]any)
			if block["type"] == "tool_use" && block["name"] == "record" {
				seenTool = true
			}
		case "content_block_delta":
			delta, _ := ev.Data["delta"].(map[string]any)
			if delta["type"] == "text_delta" && delta["text"] == "before the call" {
				seenText = true
			}
		}
	}
	if !seenText || !seenTool {
		t.Fatalf("stream carried text=%t tool=%t, want both in one assistant message", seenText, seenTool)
	}
}

// TestMessagesTextStreamsInChunksOverTime checks that a rule with stream_ms
// sends its text as several text_delta events spread over the given time, so a
// recording shows the reply being written rather than appearing at once.
func TestMessagesTextStreamsInChunksOverTime(t *testing.T) {
	const answer = "Bob found the cause: the orders service is rejecting requests because of a bad setting."
	stub := startStub(t, `{"rules": [{"when": "STREAM", "text": "`+answer+`", "stream_ms": 500}]}`)
	start := time.Now()
	status, _, out := stub.postMessages(t, "/v1/messages", anthropicMessagesBody("please STREAM", nil, true))
	elapsed := time.Since(start)
	if status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", status, out)
	}
	var text strings.Builder
	chunks := 0
	for _, ev := range parseSSE(t, out) {
		if ev.Event != "content_block_delta" {
			continue
		}
		delta := obj(t, ev.Data["delta"], "delta")
		if delta["type"] != "text_delta" {
			continue
		}
		chunk, _ := delta["text"].(string)
		text.WriteString(chunk)
		chunks++
	}
	if text.String() != answer {
		t.Fatalf("streamed text = %q, want %q", text.String(), answer)
	}
	if chunks < 2 {
		t.Fatalf("chunks = %d, want the text split across several deltas", chunks)
	}
	if elapsed < 450*time.Millisecond {
		t.Fatalf("stream finished after %s, before the 500 ms it should take", elapsed)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("stream finished after %s, far past the 500 ms it should take", elapsed)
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
