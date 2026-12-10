//go:build e2e

// Command fakeopencode stands in for opencode's background service in the
// end-to-end tests. Invoked as opencode, it also answers --version and keeps
// the account's global configuration file for `mcp add` and `mcp list`.
//
// `fakeopencode serve -- <command...>` writes the account's service record
// ($XDG_STATE_HOME/opencode/service.json, mode 600, a loopback URL, its own pid
// and a random password), starts the command as its child with standard input
// and output passed through, and serves the routes the adapter uses:
// POST /api/session/{id}/synthetic and GET /api/session/{id}, both with Basic
// authentication as user "opencode". On SIGTERM or SIGINT, and when its own
// standard input ends, it closes the child's input so the child exits, then
// exits with the child's code.
//
// The environment sets the fixtures:
//
//	PEERS_FAKE_OPENCODE_LOG      append one JSON line per request (method, path,
//	                             url, user, body) to this file, and one line with
//	                             event "added" per item the service adds
//	                             (event, session, id)
//	PEERS_FAKE_OPENCODE_SESSIONS a JSON array of {"id": "...", "parentID": "..."}
//	                             objects; a session listed without parentID is a
//	                             main session, one with parentID a subagent
//	PEERS_FAKE_OPENCODE_SCRIPT   a JSON object {"pid": N, "answers": [...]}
//	                             whose pid, when set, is written to the record
//	                             instead of this process's, and whose answers
//	                             apply to the requests in the order they arrive
//	                             for each request method, one entry per request;
//	                             a request after the last matching entry gets the
//	                             default answer
//
// One answer entry is {"method": "...", "status": N, "body": "...", "delay_ms":
// N, "close_after_add": true, "pid": N}. An empty method means POST, the
// synthetic route; GET applies to GET /api/session/{id}. A nonzero status is
// answered instead of the route's own answer, body replaces the answer body,
// delay_ms waits before answering, close_after_add adds the message and then
// closes the connection without answering, and a nonzero pid rewrites the
// record's pid.
package main

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	basicUser        = "opencode"
	logEnv           = "PEERS_FAKE_OPENCODE_LOG"
	sessionsEnv      = "PEERS_FAKE_OPENCODE_SESSIONS"
	scriptEnv        = "PEERS_FAKE_OPENCODE_SCRIPT"
	recordMaxBody    = 32 << 20
	syntheticPathPre = "/api/session/"
	syntheticPathSuf = "/synthetic"
)

type answer struct {
	// Method is the request method the answer applies to; empty means POST, the
	// synthetic route. GET applies to GET /api/session/{id}.
	Method        string `json:"method,omitempty"`
	Status        int    `json:"status,omitempty"`
	Body          string `json:"body,omitempty"`
	DelayMS       int64  `json:"delay_ms,omitempty"`
	CloseAfterAdd bool   `json:"close_after_add,omitempty"`
	PID           int    `json:"pid,omitempty"`
}

// matches reports whether the answer applies to a request with method. An
// answer that names no method applies to the synthetic POST alone.
func (a answer) matches(method string) bool {
	if a.Method == "" {
		return method == http.MethodPost
	}
	return a.Method == method
}

type script struct {
	PID     int      `json:"pid,omitempty"`
	Answers []answer `json:"answers,omitempty"`
}

type sessionRecord struct {
	ID       string `json:"id"`
	ParentID string `json:"parentID,omitempty"`
}

type item struct {
	ID        string `json:"id"`
	SessionID string `json:"sessionID"`
	Text      string `json:"text"`
}

func main() {
	if len(os.Args) < 2 || os.Args[1] != "serve" {
		os.Exit(runOpencode(os.Args[1:]))
	}
	if len(os.Args) < 4 || os.Args[2] != "--" {
		fmt.Fprintln(os.Stderr, "usage: fakeopencode serve -- <command...>")
		os.Exit(2)
	}
	code, err := serve(os.Args[3:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeopencode:", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// serve runs the fake service around the child command and returns the child's
// exit code.
func serve(command []string) (int, error) {
	stateDir := os.Getenv("XDG_STATE_HOME")
	if stateDir == "" {
		return 0, errors.New("XDG_STATE_HOME is unset")
	}
	recordPath := filepath.Join(stateDir, "opencode", "service.json")
	if err := os.MkdirAll(filepath.Dir(recordPath), 0o700); err != nil {
		return 0, fmt.Errorf("creating the state directory: %w", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("listening: %w", err)
	}
	defer func() { _ = listener.Close() }()

	sessions, err := loadSessions()
	if err != nil {
		return 0, err
	}
	sc, err := loadScript()
	if err != nil {
		return 0, err
	}
	password, err := randomHex(16)
	if err != nil {
		return 0, err
	}
	f := &fake{
		recordPath: recordPath,
		scriptPath: os.Getenv(scriptEnv),
		url:        "http://" + listener.Addr().String(),
		password:   password,
		sessions:   sessions,
		items:      make(map[string]map[string]item),
		owner:      make(map[string]string),
		script:     sc,
	}
	recordPID := os.Getpid()
	if sc.PID != 0 {
		recordPID = sc.PID
	}
	if err := f.writeRecord(recordPID); err != nil {
		return 0, err
	}
	defer func() { _ = os.Remove(recordPath) }()

	if path := os.Getenv(logEnv); path != "" {
		logFile, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return 0, fmt.Errorf("opening the request log: %w", err)
		}
		defer func() { _ = logFile.Close() }()
		f.log = logFile
	}

	httpServer := &http.Server{Handler: f}
	go func() { _ = httpServer.Serve(listener) }()
	defer func() { _ = httpServer.Close() }()

	childIn, childInWriter, err := os.Pipe()
	if err != nil {
		return 0, fmt.Errorf("creating the child's input pipe: %w", err)
	}
	cmd := exec.Command(command[0], command[1:]...)
	cmd.Stdin = childIn
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = os.Environ()
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("starting the child: %w", err)
	}
	_ = childIn.Close()

	// Standard input passes through; when the harness closes it, the child sees
	// the end of its input and exits.
	go func() {
		_, _ = io.Copy(childInWriter, os.Stdin)
		_ = childInWriter.Close()
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		_ = childInWriter.Close()
		_ = httpServer.Close()
	}()

	waitErr := cmd.Wait()
	_ = childInWriter.Close()
	_ = httpServer.Close()
	f.removeRecord()
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		return exitErr.ExitCode(), nil
	}
	if waitErr != nil {
		return 0, waitErr
	}
	return 0, nil
}

func randomHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func loadSessions() (map[string]string, error) {
	sessions := make(map[string]string)
	path := os.Getenv(sessionsEnv)
	if path == "" {
		return sessions, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading the sessions file: %w", err)
	}
	var records []sessionRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, fmt.Errorf("parsing the sessions file: %w", err)
	}
	for _, record := range records {
		if record.ID == "" {
			return nil, errors.New("the sessions file names a session without an id")
		}
		sessions[record.ID] = record.ParentID
	}
	return sessions, nil
}

func loadScript() (script, error) {
	path := os.Getenv(scriptEnv)
	if path == "" {
		return script{}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return script{}, fmt.Errorf("reading the answer script: %w", err)
	}
	var sc script
	if err := json.Unmarshal(data, &sc); err != nil {
		return script{}, fmt.Errorf("parsing the answer script: %w", err)
	}
	return sc, nil
}

type fake struct {
	recordPath string
	scriptPath string
	url        string
	password   string

	mu       sync.Mutex
	sessions map[string]string // session id -> parent id ("" for a main session)
	items    map[string]map[string]item
	owner    map[string]string // message id -> session id
	consumed []bool            // per answer, whether a request of its method took it

	script script
	log    *os.File
	logMu  sync.Mutex
}

func (f *fake) writeRecord(pid int) error {
	record := map[string]any{
		"id":       "fakeopencode",
		"version":  "2.5.0",
		"url":      f.url,
		"pid":      pid,
		"password": f.password,
	}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return os.WriteFile(f.recordPath, data, 0o600)
}

func (f *fake) removeRecord() { _ = os.Remove(f.recordPath) }

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, recordMaxBody))
	user, _, _ := r.BasicAuth()
	f.logRequest(r, user, string(body))
	if !f.authorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{
			"_tag": "UnauthorizedError", "message": "Unauthorized",
		})
		return
	}
	switch {
	case r.Method == http.MethodPost && isSyntheticPath(r.URL.Path):
		f.synthetic(w, r, body)
	case r.Method == http.MethodGet && isSessionPath(r.URL.Path):
		f.session(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (f *fake) authorized(r *http.Request) bool {
	user, password, ok := r.BasicAuth()
	if !ok || user != basicUser {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(password), []byte(f.password)) == 1
}

func isSyntheticPath(path string) bool {
	return strings.HasPrefix(path, syntheticPathPre) && strings.HasSuffix(path, syntheticPathSuf) &&
		sessionIDFromPath(path) != ""
}

func isSessionPath(path string) bool {
	return strings.HasPrefix(path, syntheticPathPre) && !strings.HasSuffix(path, syntheticPathSuf) &&
		sessionIDFromPath(path) != ""
}

// sessionIDFromPath returns the session id of /api/session/{id} and
// /api/session/{id}/synthetic, or "" for any other path.
func sessionIDFromPath(path string) string {
	if !strings.HasPrefix(path, syntheticPathPre) {
		return ""
	}
	rest := strings.TrimPrefix(path, syntheticPathPre)
	rest = strings.TrimSuffix(rest, syntheticPathSuf)
	if rest == "" || strings.Contains(rest, "/") {
		return ""
	}
	return rest
}

func (f *fake) logRequest(r *http.Request, user, body string) {
	f.appendLog(map[string]string{
		"method": r.Method,
		"path":   r.URL.Path,
		"url":    "http://" + r.Host + r.URL.RequestURI(),
		"user":   user,
		"body":   body,
	})
}

// logAdded records one item the service added, so a test can assert that a
// message handed more than once was added once.
func (f *fake) logAdded(session string, added item) {
	f.appendLog(map[string]string{
		"event":   "added",
		"session": session,
		"id":      added.ID,
	})
}

func (f *fake) appendLog(fields map[string]string) {
	if f.log == nil {
		return
	}
	line, err := json.Marshal(fields)
	if err != nil {
		return
	}
	f.logMu.Lock()
	_, _ = f.log.Write(append(line, '\n'))
	f.logMu.Unlock()
}

type syntheticRequest struct {
	ID       string  `json:"id"`
	Text     *string `json:"text"`
	Delivery string  `json:"delivery"`
}

func (f *fake) synthetic(w http.ResponseWriter, r *http.Request, body []byte) {
	session := sessionIDFromPath(r.URL.Path)
	var req syntheticRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeInvalidRequest(w, "Expected a valid JSON body", "Payload")
		return
	}
	if !strings.HasPrefix(req.ID, "msg_") {
		writeInvalidRequest(w, `Expected a string starting with "msg_" at ["id"]`, "Payload")
		return
	}
	if req.Text == nil {
		writeInvalidRequest(w, `Missing key at ["text"]`, "Payload")
		return
	}
	if req.Delivery != "" && req.Delivery != "steer" && req.Delivery != "queue" {
		writeInvalidRequest(w, `Expected Session.Inbox.Delivery at ["delivery"]`, "Payload")
		return
	}

	f.mu.Lock()
	_, known := f.sessions[session]
	answer, hasAnswer := f.nextAnswerLocked(http.MethodPost)
	f.mu.Unlock()

	if !known {
		writeJSON(w, http.StatusNotFound, map[string]any{
			"_tag": "SessionNotFoundError", "sessionID": session,
			"message": "Session not found: " + session,
		})
		return
	}
	if hasAnswer {
		if answer.PID != 0 {
			if err := f.writeRecord(answer.PID); err != nil {
				writeInvalidRequest(w, err.Error(), "Payload")
				return
			}
		}
		if answer.Status != 0 {
			delay(answer.DelayMS)
			writeRaw(w, answer.Status, answer.Body)
			return
		}
	}

	f.mu.Lock()
	if owner, ok := f.owner[req.ID]; ok && owner != session {
		f.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{
			"_tag": "MessageIDConflictError", "id": req.ID, "sessionID": session,
		})
		return
	}
	if existing, ok := f.items[session][req.ID]; ok {
		f.mu.Unlock()
		delay(answer.DelayMS)
		writeItem(w, session, existing)
		return
	}
	if f.items[session] == nil {
		f.items[session] = make(map[string]item)
	}
	added := item{ID: req.ID, SessionID: session, Text: *req.Text}
	f.items[session][req.ID] = added
	f.owner[req.ID] = session
	f.mu.Unlock()
	f.logAdded(session, added)

	if hasAnswer && answer.CloseAfterAdd {
		closeWithoutAnswer(w)
		return
	}
	delay(answer.DelayMS)
	writeItem(w, session, added)
}

// nextAnswerLocked returns the script's next answer for a request with method:
// the first unconsumed answer that names no method (POST) or that method. A
// test writes or replaces the script while the service runs, so it is read
// again for each request, and replacing it resets which answers are consumed; a
// script that cannot be read leaves the previous answers in place. The caller
// holds f.mu.
func (f *fake) nextAnswerLocked(method string) (answer, bool) {
	if f.scriptPath != "" {
		if sc, err := loadScript(); err == nil {
			if !slices.Equal(sc.Answers, f.script.Answers) {
				f.script = sc
				f.consumed = nil
			} else {
				f.script.PID = sc.PID
			}
		}
	}
	if len(f.consumed) != len(f.script.Answers) {
		f.consumed = make([]bool, len(f.script.Answers))
	}
	for i, a := range f.script.Answers {
		if f.consumed[i] || !a.matches(method) {
			continue
		}
		f.consumed[i] = true
		return a, true
	}
	return answer{}, false
}

func (f *fake) session(w http.ResponseWriter, r *http.Request) {
	session := sessionIDFromPath(r.URL.Path)
	f.mu.Lock()
	parent, ok := f.sessions[session]
	answer, hasAnswer := f.nextAnswerLocked(http.MethodGet)
	f.mu.Unlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{
			"_tag": "SessionNotFoundError", "sessionID": session,
			"message": "Session not found: " + session,
		})
		return
	}
	if hasAnswer {
		if answer.PID != 0 {
			if err := f.writeRecord(answer.PID); err != nil {
				writeInvalidRequest(w, err.Error(), "Payload")
				return
			}
		}
		if answer.Status != 0 {
			delay(answer.DelayMS)
			writeRaw(w, answer.Status, answer.Body)
			return
		}
	}
	delay(answer.DelayMS)
	data := map[string]any{"id": session}
	if parent != "" {
		data["parentID"] = parent
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": data})
}

func writeItem(w http.ResponseWriter, session string, added item) {
	writeJSON(w, http.StatusOK, map[string]any{
		"data": map[string]any{
			"id":        added.ID,
			"sessionID": session,
			"type":      "synthetic",
			"payload":   map[string]any{"text": added.Text},
			"delivery":  "steer",
		},
	})
}

func writeInvalidRequest(w http.ResponseWriter, message, kind string) {
	writeJSON(w, http.StatusBadRequest, map[string]any{
		"_tag": "InvalidRequestError", "message": message, "kind": kind,
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeRaw(w, status, string(data))
}

func writeRaw(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// closeWithoutAnswer ends the connection after the message was added, without
// an HTTP answer, as a service that dropped the reply does.
func closeWithoutAnswer(w http.ResponseWriter) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		return
	}
	conn, _, err := hijacker.Hijack()
	if err != nil {
		return
	}
	_ = conn.Close()
}

func delay(ms int64) {
	if ms > 0 {
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}
