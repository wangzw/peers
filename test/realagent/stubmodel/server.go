package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Server is the stub's HTTP handler. It logs every model request as one JSON
// line and answers from the control file, which it re-reads per request so a
// test can hold a running turn or change the script.
type Server struct {
	controlPath string
	logPath     string

	// stop ends the process when a client asks for shutdown. Tests replace it
	// so they can observe the request without exiting the test process.
	stop func()

	mu      sync.Mutex
	logFile *os.File

	// seq numbers response ids, so two tool uses never share an id.
	seq atomic.Uint64
}

// nextID returns a unique id with the given prefix.
func (s *Server) nextID(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, s.seq.Add(1))
}

// NewServer opens the request log for appending.
func NewServer(controlPath, logPath string) (*Server, error) {
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("opening request log: %w", err)
	}
	return &Server{
		controlPath: controlPath,
		logPath:     logPath,
		logFile:     f,
		stop:        func() { os.Exit(0) },
	}, nil
}

// Close closes the request log.
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logFile.Close()
}

// logLine is one line of the request log (I12).
type logLine struct {
	Time      string          `json:"ts"`
	Kind      string          `json:"kind"`
	Method    string          `json:"method,omitempty"`
	Path      string          `json:"path,omitempty"`
	Query     string          `json:"query,omitempty"`
	Status    int             `json:"status,omitempty"`
	Address   string          `json:"address,omitempty"`
	Port      int             `json:"port,omitempty"`
	BodyBytes int             `json:"body_bytes,omitempty"`
	Body      json.RawMessage `json:"body,omitempty"`
	Detail    string          `json:"detail,omitempty"`
}

// Log writes one line to the request log.
func (s *Server) Log(entry logLine) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.Time = time.Now().UTC().Format(time.RFC3339Nano)
	data, err := json.Marshal(entry)
	if err != nil {
		log.Printf("stubmodel: encoding a log line: %v", err)
		return
	}
	if _, err := s.logFile.Write(append(data, '\n')); err != nil {
		log.Printf("stubmodel: writing the request log: %v", err)
	}
}

// ServeHTTP routes the model's endpoints. It logs every incoming request
// except the harness's own /__health and /__control traffic, so a scenario's
// log shows every path the client tried, answered or not.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v1/models":
		s.Log(logLine{Kind: "request", Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Status: http.StatusOK})
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"stub-model","object":"model","created":0,"owned_by":"stub"}]}`)
		return
	case r.Method == http.MethodGet && r.URL.Path == "/__health":
		// The harness's own readiness probe; README excludes it from the log.
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
		return
	case r.Method == http.MethodPost && r.URL.Path == "/__control":
		// The harness's own control endpoint; README excludes it from the log.
		var body struct {
			Shutdown bool `json:"shutdown"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, fmt.Sprintf(`{"ok":true,"shutdown":%t}`, body.Shutdown))
		if body.Shutdown {
			go func() {
				time.Sleep(50 * time.Millisecond)
				s.stop()
			}()
		}
		return
	case r.Method == http.MethodPost && (r.URL.Path == "/v1/responses" || r.URL.Path == "/v1/chat/completions" || r.URL.Path == "/v1/messages"):
		s.handleModel(w, r)
		return
	}
	s.logUnhandled(r)
	http.NotFound(w, r)
}

// logUnhandled records a request the stub does not serve, such as a token count
// or a path outside /v1, so a scenario's request log shows every path the
// client tried. It reads the body before the 404 answer consumes it; a body
// that is not JSON is logged as request-error, as on an answered model path.
func (s *Server) logUnhandled(r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		raw = nil
	}
	entry := logLine{
		Kind: "request", Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery,
		Status: http.StatusNotFound, BodyBytes: len(raw),
	}
	if len(raw) > 0 {
		if json.Valid(raw) {
			entry.Body = raw
		} else {
			entry.Kind = "request-error"
			var probe any
			err := json.Unmarshal(raw, &probe)
			entry.Detail = err.Error()
		}
	}
	s.Log(entry)
}

func (s *Server) handleModel(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		s.Log(logLine{
			Kind: "request-error", Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery,
			Status: http.StatusBadRequest, BodyBytes: len(raw), Detail: "reading the request body: " + err.Error(),
		})
		http.Error(w, "reading the request body", http.StatusBadRequest)
		return
	}
	var req Request
	if err := json.Unmarshal(raw, &req); err != nil {
		// A body that is not JSON still logs exactly one line (I12).
		s.Log(logLine{
			Kind: "request-error", Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery,
			Status: http.StatusBadRequest, BodyBytes: len(raw), Detail: err.Error(),
		})
		http.Error(w, "parsing the request body", http.StatusBadRequest)
		return
	}
	// Load the control first, so the logged status is the one answered: a
	// malformed control file answers 500.
	control, controlErr := LoadControl(s.controlPath)
	status := http.StatusOK
	if controlErr != nil {
		status = http.StatusInternalServerError
	}
	s.Log(logLine{Kind: "request", Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Status: status, BodyBytes: len(raw), Body: raw})
	if controlErr != nil {
		s.Log(logLine{Kind: "control-error", Detail: controlErr.Error()})
		http.Error(w, "reading the control file", http.StatusInternalServerError)
		return
	}
	decision := control.Decide(&req)
	if decision.Err != nil {
		s.Log(logLine{Kind: "reply-error", Detail: decision.Err.Error()})
		http.Error(w, "answering the request: "+decision.Err.Error(), http.StatusInternalServerError)
		return
	}
	if decision.HoldMS > 0 {
		select {
		case <-time.After(time.Duration(decision.HoldMS) * time.Millisecond):
		case <-r.Context().Done():
			return
		}
	}
	switch r.URL.Path {
	case "/v1/responses":
		s.answerResponses(w, &req, decision)
	case "/v1/messages":
		s.answerMessages(w, r.Context(), &req, decision)
	default:
		s.answerChat(w, &req, decision)
	}
}

// estimateTokens approximates a model's token count for text, so a streamed
// reply reports a usage close to what a real provider would. Four characters
// per token is the usual English approximation.
func estimateTokens(text string) int {
	if text == "" {
		return 0
	}
	return (len(text) + 3) / 4
}

// outputTokens estimates the tokens a decision emits, text and arguments
// together.
func outputTokens(d Decision) int {
	total := estimateTokens(d.Text) + estimateTokens(d.Arguments)
	if total == 0 {
		total = 1
	}
	return total
}

// textChunks splits text into chunks that together cover streamMS at one chunk
// per 200 ms, each chunk cut on a rune boundary so a multibyte character is
// never split. At least two chunks, so a short reply still arrives in pieces.
func textChunks(text string, streamMS int) []string {
	runes := []rune(text)
	if len(runes) == 0 {
		return nil
	}
	count := streamMS / 200
	if count < 2 {
		count = 2
	}
	if count > len(runes) {
		count = len(runes)
	}
	chunks := make([]string, 0, count)
	for i := 0; i < count; i++ {
		start := len(runes) * i / count
		end := len(runes) * (i + 1) / count
		chunks = append(chunks, string(runes[start:end]))
	}
	return chunks
}

// answerMessages answers the Anthropic Messages API, which Claude Code speaks.
// It streams the Anthropic event sequence when the request asks for streaming
// and otherwise returns the same message as one JSON object. A decision may
// carry text and a tool call together, which is how a sequence step shows an
// intermediate sentence before its call.
func (s *Server) answerMessages(w http.ResponseWriter, ctx context.Context, req *Request, d Decision) {
	stream := req.Stream != nil && *req.Stream
	model := req.Model
	if model == "" {
		model = "stub-model"
	}
	id := s.nextID("msg_stub")
	stopReason := "end_turn"
	toolID := ""
	if d.Tool {
		stopReason = "tool_use"
		toolID = s.nextID("toolu_stub")
	}
	if !stream {
		w.Header().Set("content-type", "application/json")
		var content []any
		if d.Text != "" || !d.Tool {
			content = append(content, map[string]any{"type": "text", "text": d.Text})
		}
		if d.Tool {
			content = append(content, map[string]any{
				"type": "tool_use", "id": toolID, "name": d.Name,
				"input": json.RawMessage(d.Arguments),
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": id, "type": "message", "role": "assistant", "model": model,
			"content": content, "stop_reason": stopReason, "stop_sequence": nil,
			"usage": map[string]int{"input_tokens": 1, "output_tokens": outputTokens(d)},
		})
		return
	}
	w.Header().Set("content-type", "text/event-stream")
	w.Header().Set("cache-control", "no-cache")
	w.Header().Set("connection", "keep-alive")
	flusher, _ := w.(http.Flusher)
	emit := func(event string, payload map[string]any) {
		payload["type"] = event
		data, _ := json.Marshal(payload)
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data)
		if flusher != nil {
			flusher.Flush()
		}
	}
	emit("message_start", map[string]any{"message": map[string]any{
		"id": id, "type": "message", "role": "assistant", "model": model,
		"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
		"usage": map[string]int{"input_tokens": 1, "output_tokens": 0},
	}})
	index := 0
	if d.Text != "" || !d.Tool {
		emit("content_block_start", map[string]any{"index": index, "content_block": map[string]any{
			"type": "text", "text": "",
		}})
		if d.StreamMS > 0 && d.Text != "" {
			// Spread the text over StreamMS, as a real model's tokens arrive
			// gradually, so a recording shows the reply being written.
			chunks := textChunks(d.Text, d.StreamMS)
			var delay time.Duration
			if len(chunks) > 1 {
				delay = time.Duration(d.StreamMS) * time.Millisecond / time.Duration(len(chunks)-1)
			}
			for i, chunk := range chunks {
				emit("content_block_delta", map[string]any{"index": index, "delta": map[string]any{
					"type": "text_delta", "text": chunk,
				}})
				if i < len(chunks)-1 {
					select {
					case <-time.After(delay):
					case <-ctx.Done():
						return
					}
				}
			}
		} else {
			emit("content_block_delta", map[string]any{"index": index, "delta": map[string]any{
				"type": "text_delta", "text": d.Text,
			}})
		}
		emit("content_block_stop", map[string]any{"index": index})
		index++
	}
	if d.Tool {
		emit("content_block_start", map[string]any{"index": index, "content_block": map[string]any{
			"type": "tool_use", "id": toolID, "name": d.Name, "input": map[string]any{},
		}})
		// Send the input in two chunks, as a real provider streams it, so a
		// client must concatenate the partial_json values to get the object.
		// Split on a rune boundary, or a multibyte character would be broken
		// and json.Marshal would replace its bytes with U+FFFD.
		mid := len(d.Arguments) / 2
		for mid < len(d.Arguments) && !utf8.RuneStart(d.Arguments[mid]) {
			mid++
		}
		for _, chunk := range []string{d.Arguments[:mid], d.Arguments[mid:]} {
			if chunk == "" {
				continue
			}
			emit("content_block_delta", map[string]any{"index": index, "delta": map[string]any{
				"type": "input_json_delta", "partial_json": chunk,
			}})
		}
		emit("content_block_stop", map[string]any{"index": index})
	}
	emit("message_delta", map[string]any{
		"delta": map[string]any{"stop_reason": stopReason, "stop_sequence": nil},
		"usage": map[string]int{"output_tokens": outputTokens(d)},
	})
	emit("message_stop", map[string]any{})
}

func (s *Server) answerResponses(w http.ResponseWriter, req *Request, d Decision) {
	stream := req.Stream == nil || *req.Stream
	model := req.Model
	if model == "" {
		model = "stub-model"
	}
	id := fmt.Sprintf("resp_stub_%d", time.Now().UnixNano())
	itemID := "msg_stub_1"
	callID := d.CallID
	if !d.Tool {
		callID = ""
	}
	outputItem := func(done bool) map[string]any {
		if d.Tool {
			item := map[string]any{
				"type":      "function_call",
				"id":        "fc_stub_1",
				"call_id":   callID,
				"name":      d.Name,
				"arguments": d.Arguments,
			}
			if d.Namespace != "" {
				item["namespace"] = d.Namespace
			}
			if done {
				item["status"] = "completed"
			} else {
				item["status"] = "in_progress"
				item["arguments"] = ""
			}
			return item
		}
		item := map[string]any{
			"type":    "message",
			"id":      itemID,
			"role":    "assistant",
			"status":  "in_progress",
			"content": []any{},
		}
		if done {
			item["status"] = "completed"
			item["content"] = []any{map[string]any{"type": "output_text", "text": d.Text, "annotations": []any{}}}
		}
		return item
	}
	if !stream {
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":         id,
			"object":     "response",
			"created_at": time.Now().Unix(),
			"status":     "completed",
			"model":      model,
			"output":     []any{outputItem(true)},
			"usage":      map[string]int{"input_tokens": 1, "output_tokens": outputTokens(d), "total_tokens": 1 + outputTokens(d)},
		})
		return
	}
	w.Header().Set("content-type", "text/event-stream")
	w.Header().Set("cache-control", "no-cache")
	w.Header().Set("connection", "keep-alive")
	flusher, _ := w.(http.Flusher)
	emit := func(event string, payload map[string]any) {
		payload["type"] = event
		data, _ := json.Marshal(payload)
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data)
		if flusher != nil {
			flusher.Flush()
		}
	}
	emit("response.created", map[string]any{"response": map[string]any{
		"id": id, "object": "response", "created_at": time.Now().Unix(),
		"status": "in_progress", "model": model, "output": []any{},
	}})
	emit("response.output_item.added", map[string]any{"output_index": 0, "item": outputItem(false)})
	if d.Tool {
		emit("response.function_call_arguments.delta", map[string]any{
			"item_id": "fc_stub_1", "output_index": 0, "delta": d.Arguments,
		})
	} else {
		emit("response.output_text.delta", map[string]any{
			"item_id": itemID, "output_index": 0, "content_index": 0, "delta": d.Text,
		})
	}
	emit("response.output_item.done", map[string]any{"output_index": 0, "item": outputItem(true)})
	emit("response.completed", map[string]any{"response": map[string]any{
		"id": id, "object": "response", "created_at": time.Now().Unix(),
		"status": "completed", "model": model, "output": []any{},
		"usage": map[string]int{"input_tokens": 1, "output_tokens": outputTokens(d), "total_tokens": 1 + outputTokens(d)},
	}})
}

func (s *Server) answerChat(w http.ResponseWriter, req *Request, d Decision) {
	stream := req.Stream != nil && *req.Stream
	model := req.Model
	if model == "" {
		model = "stub-model"
	}
	id := fmt.Sprintf("chatcmpl-stub-%d", time.Now().UnixNano())
	created := time.Now().Unix()
	message := map[string]any{"role": "assistant"}
	finish := "stop"
	if d.Tool {
		message["content"] = nil
		message["tool_calls"] = []any{map[string]any{
			"id": d.CallID, "type": "function",
			"function": map[string]any{"name": d.Name, "arguments": d.Arguments},
		}}
		finish = "tool_calls"
	} else {
		message["content"] = d.Text
	}
	if !stream {
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": id, "object": "chat.completion", "created": created, "model": model,
			"choices": []any{map[string]any{"index": 0, "message": message, "finish_reason": finish}},
			"usage":   map[string]int{"prompt_tokens": 1, "completion_tokens": outputTokens(d), "total_tokens": 1 + outputTokens(d)},
		})
		return
	}
	w.Header().Set("content-type", "text/event-stream")
	w.Header().Set("cache-control", "no-cache")
	w.Header().Set("connection", "keep-alive")
	flusher, _ := w.(http.Flusher)
	chunk := func(delta map[string]any, reason string) {
		data, _ := json.Marshal(map[string]any{
			"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": reason}},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
		if flusher != nil {
			flusher.Flush()
		}
	}
	chunk(map[string]any{"role": "assistant", "content": ""}, "")
	if d.Tool {
		chunk(map[string]any{"tool_calls": []any{map[string]any{
			"index": 0, "id": d.CallID, "type": "function",
			"function": map[string]any{"name": d.Name, "arguments": d.Arguments},
		}}}, "")
	} else {
		chunk(map[string]any{"content": d.Text}, "")
	}
	chunk(map[string]any{}, finish)
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}
