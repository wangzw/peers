package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	ccsock "github.com/PeterSR/claude-code-socket-transport"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/internal/inbox"
)

const (
	inboxstubSocketEnv    = "CLAUDE_CODE_MESSAGING_SOCKET"
	inboxstubConfigDirEnv = "CLAUDE_CONFIG_DIR"
	inboxstubTokenEnv     = "CLAUDE_CODE_MESSAGING_TOKEN"

	inboxstubLookupInterval = 200 * time.Millisecond
	inboxstubWatchRetry     = time.Second
)

func init() {
	register("inboxstub", cmdInboxstub)
	register("inboxstub call", cmdInboxstubCall)
}

// inboxstubLog appends one JSON object per line without buffering, so a reader
// of the file sees every event as it happens; the mutex keeps lines from
// different goroutines whole.
type inboxstubLog struct {
	mu sync.Mutex
	f  *os.File
	t0 time.Time
}

func openInboxstubLog(path string) (*inboxstubLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	return &inboxstubLog{f: f, t0: time.Now()}, nil
}

func (l *inboxstubLog) emit(event string, fields map[string]any) error {
	return l.emitAt(event, time.Since(l.t0).Nanoseconds(), fields)
}

func (l *inboxstubLog) emitAt(event string, mono int64, fields map[string]any) error {
	line := make(map[string]any, len(fields)+4)
	for key, value := range fields {
		line[key] = value
	}
	line["event"] = event
	line["pid"] = os.Getpid()
	line["t"] = time.Now().UTC().Format(time.RFC3339Nano)
	line["t_mono_ns"] = mono

	data, err := json.Marshal(line)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	l.mu.Lock()
	defer l.mu.Unlock()
	_, err = l.f.Write(data)
	return err
}

type inboxstub struct {
	log        *inboxstubLog
	socketPath string
	configDir  string
	token      string
}

func cmdInboxstub(args []string) error {
	fs := flag.NewFlagSet("inboxstub", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	logPath := fs.String("log", "", "path to the JSON-lines event log")
	ctlPath := fs.String("ctl", "", "path to the control socket")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *logPath == "" {
		return errors.New("inboxstub requires --log")
	}
	if *ctlPath == "" {
		return errors.New("inboxstub requires --ctl")
	}
	return serveInboxstub(*logPath, *ctlPath)
}

// serveInboxstub runs the stand-in until it is killed. It never returns on a
// signal or on the end of standard input, so the log records everything that
// arrives in the order it arrives.
func serveInboxstub(logPath, ctlPath string) error {
	log, err := openInboxstubLog(logPath)
	if err != nil {
		return err
	}
	defer func() { _ = log.f.Close() }()

	stub := &inboxstub{
		log:        log,
		socketPath: os.Getenv(inboxstubSocketEnv),
		configDir:  os.Getenv(inboxstubConfigDirEnv),
		token:      os.Getenv(inboxstubTokenEnv),
	}

	// Install the handlers before announcing the start, so a probe that
	// signals as soon as the start line appears does not hit the default
	// action.
	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigCh)

	if err := log.emitAt("start", 0, map[string]any{
		"ppid":                     os.Getppid(),
		"messaging_socket_present": stub.socketPath != "",
		"messaging_socket":         stub.socketPath,
		"config_dir_present":       stub.configDir != "",
		"config_dir":               stub.configDir,
		"token_present":            stub.token != "",
	}); err != nil {
		return err
	}

	go func() {
		for sig := range sigCh {
			_ = log.emit("signal", map[string]any{"sig": signalName(sig)})
		}
	}()

	if err := stub.bindControl(ctlPath); err != nil {
		return err
	}
	// bindControl's net.Listen has returned, so the control socket is now
	// listening and may accept a connection. The test half waits for this event,
	// not the socket file, because bind creates the file shortly before listen
	// starts accepting, and a dial in that gap is refused.
	if err := log.emit("ctl_listen", map[string]any{"ctl": ctlPath}); err != nil {
		return err
	}
	go stub.watchRecord()

	server := mcp.NewServer(&mcp.Implementation{Name: "inboxstub", Version: "0"}, nil)
	mcp.AddTool[any, any](
		server,
		&mcp.Tool{Name: "ping", Description: "Reply with pong."},
		func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
			_ = log.emit("tool_call", map[string]any{"tool": "ping"})
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "pong"}},
			}, nil, nil
		},
	)

	// Run returns when stdin closes or the transport fails; the stub stays
	// alive afterwards to see what the session sends next.
	_ = server.Run(context.Background(), &mcp.StdioTransport{})
	_ = log.emit("stdin_eof", nil)

	select {}
}

func (s *inboxstub) bindControl(ctlPath string) error {
	if err := os.Remove(ctlPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("removing the stale control socket: %w", err)
	}
	listener, err := net.Listen("unix", ctlPath)
	if err != nil {
		return fmt.Errorf("listening on the control socket: %w", err)
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go s.handleControl(conn)
		}
	}()
	return nil
}

type inboxstubRequest struct {
	Op       string `json:"op"`
	Auth     string `json:"auth"`
	FromName string `json:"from_name"`
	Body     string `json:"body"`
	Path     string `json:"path"`
}

func (s *inboxstub) handleControl(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(controlReadTimeout))

	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil && len(line) == 0 {
		return
	}
	_ = conn.SetReadDeadline(time.Time{})

	var req inboxstubRequest
	if err := json.Unmarshal(line, &req); err != nil {
		s.writeControl(conn, map[string]any{"ok": false, "error": "bad request: " + err.Error()})
		return
	}
	s.writeControl(conn, s.handleRequest(req))
}

func (s *inboxstub) writeControl(conn net.Conn, resp map[string]any) {
	data, err := json.Marshal(resp)
	if err != nil {
		return
	}
	_ = conn.SetWriteDeadline(time.Now().Add(inboxReadTimeout))
	_, _ = conn.Write(append(data, '\n'))
}

func (s *inboxstub) handleRequest(req inboxstubRequest) map[string]any {
	switch req.Op {
	case "env":
		return map[string]any{
			"ok":                       true,
			"pid":                      os.Getpid(),
			"ppid":                     os.Getppid(),
			"messaging_socket_present": s.socketPath != "",
			"messaging_socket":         s.socketPath,
			"config_dir_present":       s.configDir != "",
			"config_dir":               s.configDir,
			"token_present":            s.token != "",
		}
	case "write":
		return s.writeFrame(req)
	case "export-token":
		return s.exportToken(req.Path)
	default:
		return map[string]any{"ok": false, "error": "unknown op " + req.Op}
	}
}

func (s *inboxstub) writeFrame(req inboxstubRequest) map[string]any {
	started := time.Now()
	resp := map[string]any{
		"ok":         false,
		"msg_id":     "",
		"error":      "",
		"elapsed_ms": int64(0),
	}
	fail := func(result string) map[string]any {
		elapsed := time.Since(started)
		resp["error"] = result
		resp["elapsed_ms"] = elapsed.Milliseconds()
		s.logWrite(req, "", result, elapsed)
		return resp
	}

	if req.Auth != "none" && req.Auth != "token" {
		return fail("unknown auth " + req.Auth)
	}
	if req.Auth == "token" && s.token == "" {
		return fail("no child token")
	}

	msgID, err := newFrameUUID()
	if err != nil {
		return fail(err.Error())
	}

	client := &ccsock.Client{Timeout: frameWriteTimeout}
	if req.Auth == "none" {
		client.NoAuth = true
	} else {
		client.Token = s.token
	}
	_, err = client.SendToSocket(context.Background(), s.socketPath, ccsock.Message{
		Text:     req.Body,
		Priority: ccsock.PriorityNext,
		FromName: req.FromName,
		MsgID:    msgID,
	})

	elapsed := time.Since(started)
	result := "ok"
	resp["msg_id"] = msgID
	resp["elapsed_ms"] = elapsed.Milliseconds()
	if err != nil {
		result = err.Error()
		resp["error"] = result
	} else {
		resp["ok"] = true
	}
	s.logWrite(req, msgID, result, elapsed)
	return resp
}

func (s *inboxstub) logWrite(req inboxstubRequest, msgID, result string, elapsed time.Duration) {
	_ = s.log.emit("write", map[string]any{
		"auth":       req.Auth,
		"from_name":  req.FromName,
		"body":       req.Body,
		"msg_id":     msgID,
		"result":     result,
		"elapsed_ms": elapsed.Milliseconds(),
	})
}

func (s *inboxstub) exportToken(path string) map[string]any {
	if s.token == "" {
		return map[string]any{"ok": false, "error": "no child token"}
	}
	if path == "" {
		return map[string]any{"ok": false, "error": "export-token requires a path"}
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return map[string]any{"ok": false, "error": err.Error()}
	}
	if _, err := f.WriteString(s.token); err != nil {
		_ = f.Close()
		return map[string]any{"ok": false, "error": err.Error()}
	}
	if err := f.Close(); err != nil {
		return map[string]any{"ok": false, "error": err.Error()}
	}
	return map[string]any{"ok": true}
}

// A full event channel blocks the watcher until the record loop drains it;
// dropping the event instead would lose a record change.
func (s *inboxstub) watchRecord() {
	events := make(chan int, 64)
	go s.runWatcher(events)

	var (
		found bool
		cur   inbox.Session
		last  string
	)
	poll := time.NewTicker(inboxstubLookupInterval)
	defer poll.Stop()

	for {
		select {
		case <-poll.C:
			if found {
				continue
			}
			if rec, ok := s.lookup(); ok {
				found, cur, last = true, rec, inboxstubRecordKey(rec)
				s.logRecord(rec)
			}
		case pid := <-events:
			if !found {
				if rec, ok := s.lookup(); ok {
					found, cur, last = true, rec, inboxstubRecordKey(rec)
					s.logRecord(rec)
				}
				continue
			}
			if pid != 0 && pid != cur.PID {
				continue
			}
			next, err := inbox.Reread(cur)
			switch {
			case err == nil:
				cur = next
				if key := inboxstubRecordKey(next); key != last {
					last = key
					s.logRecord(next)
				}
			case errors.Is(err, inbox.ErrPartial):
				// A half-written record keeps the previous values until the
				// next event.
			case errors.Is(err, inbox.ErrNoRecord):
				_ = s.log.emit("record_gone", map[string]any{"record_pid": cur.PID})
				found, cur, last = false, inbox.Session{}, ""
			default:
				_ = s.log.emit("watch_error", map[string]any{"error": err.Error()})
			}
		}
	}
}

func (s *inboxstub) runWatcher(events chan<- int) {
	for {
		_, err := inbox.Watch(s.configDir, func(pid int) { events <- pid })
		if err == nil {
			return
		}
		_ = s.log.emit("watch_error", map[string]any{"error": err.Error()})
		time.Sleep(inboxstubWatchRetry)
	}
}

func (s *inboxstub) lookup() (inbox.Session, bool) {
	rec, err := inbox.Lookup(s.configDir, s.socketPath)
	if err != nil {
		return inbox.Session{}, false
	}
	return rec, true
}

func (s *inboxstub) logRecord(rec inbox.Session) {
	_ = s.log.emit("record", map[string]any{
		"record_pid":  rec.PID,
		"name":        rec.Name,
		"status":      rec.Status,
		"socket_path": rec.SocketPath,
	})
}

func inboxstubRecordKey(rec inbox.Session) string {
	return fmt.Sprintf("%q\x00%q\x00%q", rec.Name, rec.Status, rec.SocketPath)
}

func cmdInboxstubCall(args []string) error {
	return runInboxstubCall(args, os.Stdout)
}

// runInboxstubCall sends one request line and prints the one response line; a
// response without "ok": true becomes an error so the exit status is 1.
func runInboxstubCall(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("inboxstub call", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	ctl := fs.String("ctl", "", "control socket path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *ctl == "" {
		return errors.New("inboxstub call needs --ctl")
	}
	if fs.NArg() != 1 {
		return errors.New("usage: rsprobe inboxstub call --ctl CTL '<request JSON>'")
	}
	raw := fs.Arg(0)
	if !json.Valid([]byte(raw)) {
		return fmt.Errorf("request is not valid JSON: %s", raw)
	}

	conn, err := net.DialTimeout("unix", *ctl, controlDialTimeout)
	if err != nil {
		return fmt.Errorf("control at %s: %v", *ctl, err)
	}
	defer func() { _ = conn.Close() }()

	_ = conn.SetWriteDeadline(time.Now().Add(controlReadTimeout))
	if _, err := conn.Write(append([]byte(raw), '\n')); err != nil {
		return fmt.Errorf("sending to %s: %v", *ctl, err)
	}
	_ = conn.SetWriteDeadline(time.Time{})
	_ = conn.SetReadDeadline(time.Now().Add(controlReadTimeout))

	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil && len(line) == 0 {
		return fmt.Errorf("reading the answer from %s: %v", *ctl, err)
	}
	if _, err := stdout.Write(line); err != nil {
		return err
	}

	var resp struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(line, &resp); err != nil {
		return fmt.Errorf("decoding the answer from %s: %v", *ctl, err)
	}
	if !resp.OK {
		return errors.New("request failed")
	}
	return nil
}
