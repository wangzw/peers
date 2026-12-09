package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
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

// ServeHTTP routes the model's endpoints.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v1/models":
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"stub-model","object":"model","created":0,"owned_by":"stub"}]}`)
		return
	case r.Method == http.MethodGet && r.URL.Path == "/__health":
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
		return
	case r.Method == http.MethodPost && r.URL.Path == "/__control":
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
	case r.Method == http.MethodPost && (r.URL.Path == "/v1/responses" || r.URL.Path == "/v1/chat/completions"):
		s.handleModel(w, r)
		return
	}
	http.NotFound(w, r)
}

func (s *Server) handleModel(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "reading the request body", http.StatusBadRequest)
		return
	}
	var req Request
	if err := json.Unmarshal(raw, &req); err != nil {
		// A body that is not JSON still logs exactly one line (I12).
		s.Log(logLine{Kind: "request-error", Method: r.Method, Path: r.URL.Path, BodyBytes: len(raw), Detail: err.Error()})
		http.Error(w, "parsing the request body", http.StatusBadRequest)
		return
	}
	s.Log(logLine{Kind: "request", Method: r.Method, Path: r.URL.Path, BodyBytes: len(raw), Body: raw})
	control, err := LoadControl(s.controlPath)
	if err != nil {
		s.Log(logLine{Kind: "control-error", Detail: err.Error()})
		http.Error(w, "reading the control file", http.StatusInternalServerError)
		return
	}
	decision := control.Decide(&req)
	if decision.HoldMS > 0 {
		select {
		case <-time.After(time.Duration(decision.HoldMS) * time.Millisecond):
		case <-r.Context().Done():
			return
		}
	}
	if r.URL.Path == "/v1/responses" {
		s.answerResponses(w, &req, decision)
		return
	}
	s.answerChat(w, &req, decision)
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
			"usage":      map[string]int{"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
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
		"usage": map[string]int{"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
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
			"usage":   map[string]int{"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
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
