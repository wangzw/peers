package mcpserver

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

// codexMaxMessageBytes is Linux's MAX_ARG_STRLEN at 4 KiB pages less the
// terminating byte: the longest message envelope that fits one argument of
// `codex queue`. Only the fallback route is bounded by it.
const codexMaxMessageBytes = 131_071

// codexWaitDelay bounds how long Wait waits for the output pipes once the
// process has exited or been killed, so a descendant that left the process
// group holding stdout cannot hang the delivery.
const codexWaitDelay = time.Second

// codexStableIDPrefix begins the stable identifier string of a Codex agent.
// The thread id follows it.
const codexStableIDPrefix = "codex:"

// codexSocketPath is the daemon's control socket relative to a Codex home.
var codexSocketPath = filepath.Join("app-server-control", "app-server-control.sock")

// runFunc runs one child process and reports its exit status. err is non-nil
// when the process did not start or was killed at the deadline, and exit is
// meaningful only when err is nil.
type runFunc func(ctx context.Context, path string, args, env []string, dir string) (exit int, stdout, stderr []byte, err error)

// codexWarnings holds the warnings one MCP server process has already logged.
type codexWarnings struct {
	fallback sync.Once
}

// codexProcessWarnings is the state every writer of one MCP server process
// shares, so an unusable control socket is reported once per process.
var codexProcessWarnings codexWarnings

// codexQueueWriter delivers a message into one Codex thread. It tries the
// daemon's control socket first and falls back to `codex queue`.
type codexQueueWriter struct {
	threadID  string
	workDir   string
	codexHome string
	log       *slog.Logger
	run       runFunc
	lookPath  func(string) (string, error)
	// afterInitialize, when set, runs once the initialize handshake succeeds
	// and before the queue request is written.
	afterInitialize func()
	warnings        *codexWarnings
	sem             chan struct{}
}

// newCodexQueueWriter builds the writer for one registered Codex identity. A
// nil warnings shares the process's state, so an unusable control socket is
// reported once per MCP server process.
func newCodexQueueWriter(env typeEnv, id identity, log *slog.Logger, warnings *codexWarnings) *codexQueueWriter {
	if log == nil {
		log = slog.Default()
	}
	if warnings == nil {
		warnings = &codexProcessWarnings
	}
	return &codexQueueWriter{
		threadID:  strings.TrimPrefix(id.stableID, codexStableIDPrefix),
		workDir:   env.workDir,
		codexHome: env.getenv("CODEX_HOME"),
		log:       log,
		run:       runCodexCommand,
		lookPath:  exec.LookPath,
		warnings:  warnings,
		sem:       make(chan struct{}, 1),
	}
}

// Write answers one delivery; it satisfies deliveryWriter.
func (w *codexQueueWriter) Write(ctx context.Context, d adapter.Delivery) adapter.Outcome {
	if ctx.Err() != nil {
		return adapter.NotAccepted
	}
	if !envelope.SignatureIntact(d.Sender) {
		w.log.Error("a delivery signature would be altered by the receiver", "delivery_id", d.ID, "message_id", d.MessageID)
		return adapter.NotAccepted
	}
	text := envelope.Wrap(d.Sender, d.Text)

	// Deliveries run one at a time in the order they arrived, so messages reach
	// the thread's queue in that order. A channel send queues waiters in arrival
	// order.
	select {
	case w.sem <- struct{}{}:
		defer func() { <-w.sem }()
	case <-ctx.Done():
		return adapter.NotAccepted
	}

	switch attempt := w.deliverViaSocket(ctx, d.MessageID, text); attempt.outcome {
	case codexSocketQueued:
		if attempt.itemID != "" {
			w.log.Debug("the Codex daemon queued the message", "delivery_id", d.ID, "item_id", attempt.itemID)
		}
		return adapter.Accepted
	case codexSocketNoThread:
		return adapter.NotAccepted
	case codexSocketRejected:
		w.log.Warn("the Codex control socket rejected the request", "delivery_id", d.ID, "code", attempt.code)
		return adapter.NotAccepted
	case codexSocketExpired:
		return adapter.NotAccepted
	case codexSocketUncertain:
		w.log.Warn("the Codex control socket delivery is uncertain; the message may already have been delivered", "delivery_id", d.ID)
		return adapter.Uncertain
	default:
		if ctx.Err() != nil {
			return codexExpiredFallbackOutcome(attempt.sent)
		}
		w.warnFallback(attempt.reason)
		return w.deliverViaQueue(ctx, d, text, attempt.sent)
	}
}

// codexExpiredFallbackOutcome is what a delivery reports when its time limit
// has passed before the queue fallback could start: a sent request may already
// be queued, and an unsent one was never delivered.
func codexExpiredFallbackOutcome(sent bool) adapter.Outcome {
	if sent {
		return adapter.Uncertain
	}
	return adapter.NotAccepted
}

// codexSocketOutcome is what a control-socket attempt settled.
type codexSocketOutcome int

const (
	// codexSocketQueued means the daemon queued the message.
	codexSocketQueued codexSocketOutcome = iota
	// codexSocketNoThread means the home holds no thread of that id.
	codexSocketNoThread
	// codexSocketUnsupported means the request was refused as unsupported and
	// the queue route may be tried.
	codexSocketUnsupported
	// codexSocketUncertain means the request was sent and its result is unknown.
	codexSocketUncertain
	// codexSocketRejected means an error reply other than a missing thread or
	// the two fallback codes answered a request that was already written.
	codexSocketRejected
	// codexSocketExpired means the delivery's time limit passed before the
	// request was written.
	codexSocketExpired
)

// Fixed warning reasons. The daemon's own message is never a reason: it may
// quote the message text.
const (
	codexReasonNoHome     = "no Codex home"
	codexReasonSocket     = "control socket unavailable"
	codexReasonInitialize = "initialize failed"
	codexReasonCapability = "thread/queue/add refused: -32600"
	codexReasonMethod     = "thread/queue/add refused: -32601"
	codexReasonReply      = "control socket reply"
)

// codexSocketAttempt is what one control-socket attempt settled, and whether
// the thread/queue/add request was sent before it settled.
type codexSocketAttempt struct {
	outcome codexSocketOutcome
	reason  string
	code    int
	itemID  string
	sent    bool
}

func (w *codexQueueWriter) warnFallback(reason string) {
	w.warnings.fallback.Do(func() {
		w.log.Warn("falling back to the codex queue command; the app-server control socket could not take the request", "reason", reason)
	})
}

// controlSocketPath returns the daemon's control socket for this writer's Codex
// home, or "" when no home can be determined.
func (w *codexQueueWriter) controlSocketPath() string {
	home := w.codexHome
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		home = filepath.Join(userHome, ".codex")
	}
	path := filepath.Join(home, codexSocketPath)
	// The daemon publishes the socket as a symbolic link to a short path under
	// the system temporary directory. Resolve it first, so a long CODEX_HOME
	// still names a path within the Unix socket limit. An absent socket keeps
	// its literal path, and dialling it fails into the queue fallback.
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	return path
}

// deliverViaSocket queues the message with the daemon's thread/queue/add
// request. It falls back to the queue route when the socket is absent or the
// upgrade or initialize fails. The request is sent only after initialize
// succeeds, so nothing has reached the daemon when the fallback starts.
func (w *codexQueueWriter) deliverViaSocket(ctx context.Context, msgID, text string) codexSocketAttempt {
	path := w.controlSocketPath()
	if path == "" {
		return codexSocketAttempt{outcome: codexSocketUnsupported, reason: codexReasonNoHome}
	}
	ws, err := dialCodexControl(ctx, path)
	if err != nil {
		return codexSocketAttempt{outcome: codexSocketUnsupported, reason: codexReasonSocket}
	}
	defer func() { _ = ws.Close() }()

	if err := ws.writeJSON(codexInitializeRequest()); err != nil {
		return codexSocketAttempt{outcome: codexSocketUnsupported, reason: codexReasonInitialize}
	}
	if !ws.readInitializeReply() {
		return codexSocketAttempt{outcome: codexSocketUnsupported, reason: codexReasonInitialize}
	}
	if err := ws.writeJSON(map[string]string{"method": "initialized"}); err != nil {
		return codexSocketAttempt{outcome: codexSocketUnsupported, reason: codexReasonInitialize}
	}
	if w.afterInitialize != nil {
		w.afterInitialize()
	}
	if ctx.Err() != nil {
		return codexSocketAttempt{outcome: codexSocketExpired}
	}
	if err := ws.writeJSON(codexQueueAddRequest(w.threadID, msgID, text)); err != nil {
		return codexSocketAttempt{outcome: codexSocketUncertain, reason: codexReasonReply, sent: true}
	}
	return ws.readQueueAddReply()
}

func codexInitializeRequest() map[string]any {
	return map[string]any{
		"id":     "initialize",
		"method": "initialize",
		"params": map[string]any{
			"clientInfo": map[string]any{"name": "peers", "title": nil, "version": "0.175.0"},
			"capabilities": map[string]any{
				"requiredHumanApproval":     true,
				"experimentalApi":           true,
				"requestAttestation":        false,
				"optOutNotificationMethods": nil,
			},
		},
	}
}

func codexQueueAddRequest(threadID, msgID, text string) map[string]any {
	return map[string]any{
		"id":     1,
		"method": "thread/queue/add",
		"params": map[string]any{
			"threadId":                   threadID,
			"input":                      []map[string]any{{"type": "text", "text": text, "text_elements": []any{}}},
			"clientUserMessageId":        msgID,
			"responsesapiClientMetadata": nil,
		},
	}
}

// readInitializeReply waits for the initialize reply. It reports false when the
// read fails, a frame is not JSON, or the reply is an error; the queue request
// has not been sent yet, so the queue route may still deliver.
func (c *wsConn) readInitializeReply() bool {
	for {
		payload, err := c.readText()
		if err != nil {
			return false
		}
		var msg rpcReply
		if err := json.Unmarshal(payload, &msg); err != nil {
			return false
		}
		if len(msg.ID) == 0 {
			continue
		}
		var id string
		if err := json.Unmarshal(msg.ID, &id); err != nil || id != "initialize" {
			continue
		}
		return msg.Error == nil
	}
}

// readQueueAddReply waits for the thread/queue/add reply. Every failure after
// the request was sent leaves its result unknown, so none of them falls back.
func (c *wsConn) readQueueAddReply() codexSocketAttempt {
	for {
		payload, err := c.readText()
		if err != nil {
			return codexSocketAttempt{outcome: codexSocketUncertain, reason: codexReasonReply, sent: true}
		}
		var msg rpcReply
		if err := json.Unmarshal(payload, &msg); err != nil {
			return codexSocketAttempt{outcome: codexSocketUncertain, reason: codexReasonReply, sent: true}
		}
		if len(msg.ID) == 0 {
			continue
		}
		var idNum int
		if err := json.Unmarshal(msg.ID, &idNum); err != nil || idNum != 1 {
			continue
		}
		return classifyQueueAddReply(msg)
	}
}

// classifyQueueAddReply maps one thread/queue/add reply onto an attempt. Only a
// -32601 or -32600 error may fall back; the missing-thread error is not
// accepted, and every other error reply after the request was sent is not
// accepted either. The daemon's message is read to detect a missing thread,
// never kept for a log.
func classifyQueueAddReply(msg rpcReply) codexSocketAttempt {
	if msg.Error != nil {
		switch {
		case isMissingThread(msg.Error.Message):
			return codexSocketAttempt{outcome: codexSocketNoThread, sent: true}
		case msg.Error.Code == -32601:
			return codexSocketAttempt{outcome: codexSocketUnsupported, reason: codexReasonMethod, sent: true}
		case msg.Error.Code == -32600:
			return codexSocketAttempt{outcome: codexSocketUnsupported, reason: codexReasonCapability, sent: true}
		default:
			return codexSocketAttempt{outcome: codexSocketRejected, code: msg.Error.Code, sent: true}
		}
	}
	var result struct {
		QueuedSubmission json.RawMessage `json:"queuedSubmission"`
	}
	if len(msg.Result) > 0 {
		_ = json.Unmarshal(msg.Result, &result)
	}
	if len(result.QueuedSubmission) > 0 && string(result.QueuedSubmission) != "null" {
		var submission struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(result.QueuedSubmission, &submission)
		return codexSocketAttempt{outcome: codexSocketQueued, itemID: submission.ID, sent: true}
	}
	return codexSocketAttempt{outcome: codexSocketUncertain, reason: codexReasonReply, sent: true}
}

// isMissingThread reports whether a Codex error names a thread the Codex home
// does not hold.
func isMissingThread(text string) bool {
	return strings.Contains(text, "no rollout found for thread id")
}

// deliverViaQueue falls back to the codex command. sent reports whether the
// control-socket request had already been written, so a time limit that has
// passed by the time the fallback starts leaves a sent request UNCERTAIN and an
// unsent one NOT_ACCEPTED.
func (w *codexQueueWriter) deliverViaQueue(ctx context.Context, d adapter.Delivery, text string, sent bool) adapter.Outcome {
	if ctx.Err() != nil {
		return codexExpiredFallbackOutcome(sent)
	}
	if len(text) > codexMaxMessageBytes {
		w.log.Error("codex_message_too_long", "delivery_id", d.ID, "size", len(text), "limit", codexMaxMessageBytes)
		return adapter.NotAccepted
	}
	path, err := w.lookPath("codex")
	if err != nil {
		w.log.Debug("the codex command is not on PATH", "delivery_id", d.ID)
		return adapter.NotAccepted
	}
	args := []string{"queue", "--thread", w.threadID, "--message", text}
	if w.workDir != "" {
		args = append(args, "-C", w.workDir)
	}
	exit, stdout, stderr, err := w.run(ctx, path, args, codexEnv(w.codexHome), w.workDir)
	switch {
	case err != nil:
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return adapter.Uncertain
		}
		w.log.Debug("cannot start the codex command", "delivery_id", d.ID, "error", err)
		return adapter.NotAccepted
	case exit == 0:
		w.log.Debug("codex queued the message", "delivery_id", d.ID, "stdout", lastLine(stdout))
		return adapter.Accepted
	case bytes.Contains(stderr, []byte("no rollout found for thread id")):
		return adapter.NotAccepted
	default:
		w.log.Warn("codex queue failed", "delivery_id", d.ID, "exit", exit, "stderr", lastLine(stderr))
		return adapter.Uncertain
	}
}

// codexEnv is the MCP process's environment with CODEX_HOME set from the value
// captured at start, or absent when that value is empty.
func codexEnv(home string) []string {
	env := os.Environ()
	kept := env[:0]
	for _, entry := range env {
		if strings.HasPrefix(entry, "CODEX_HOME=") {
			continue
		}
		kept = append(kept, entry)
	}
	if home != "" {
		kept = append(kept, "CODEX_HOME="+home)
	}
	return kept
}

// lastLine returns the last non-empty line of b, for a log record.
func lastLine(b []byte) string {
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if trimmed := strings.TrimSpace(lines[i]); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// runCodexCommand runs codex in its own process group so the deadline can end
// the npm wrapper together with the native binary it starts.
func runCodexCommand(ctx context.Context, path string, args, env []string, dir string) (int, []byte, []byte, error) {
	cmd := exec.Command(path, args...)
	cmd.Env = env
	cmd.Dir = dir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = codexWaitDelay
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return 0, nil, nil, err
	}
	pgid := cmd.Process.Pid
	done := make(chan struct{}, 1)
	go func() {
		_ = cmd.Wait()
		done <- struct{}{}
	}()
	// Wait returns at most after the copy goroutines have ended, ErrWaitDelay
	// included, so the buffers are stable once it does.
	finish := func() (int, []byte, []byte, error) {
		return cmd.ProcessState.ExitCode(), stdout.Bytes(), stderr.Bytes(), nil
	}
	select {
	case <-done:
		return finish()
	case <-ctx.Done():
		select {
		case <-done:
			// The process exited before the deadline, so its own exit status
			// decides the outcome and nothing more is signalled.
			return finish()
		default:
		}
		//procsig:allow signal the codex queue process group at its deadline
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		<-done
		// The delivery reports the deadline; the killed process's output is
		// discarded.
		return 0, nil, nil, ctx.Err()
	}
}

// rpcReply is one JSON-RPC message from the daemon. ID, Result and Error are
// empty on a notification.
type rpcReply struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *codexRPCError  `json:"error"`
}

type codexRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// wsConn is a WebSocket client connection over an already dialed socket. It
// sends masked text frames and reads text and binary frames.
type wsConn struct {
	conn net.Conn
	br   *bufio.Reader
	stop func() bool
}

const (
	wsFinalBit = 0x80
	wsOpText   = 0x1
	wsOpBinary = 0x2
	wsOpClose  = 0x8
	wsOpPing   = 0x9
	wsOpPong   = 0xa
	wsMaxFrame = 16 << 20
	wsGUID     = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
)

// dialCodexControl opens the daemon's control socket and performs the
// WebSocket upgrade. ctx bounds the dial, the handshake and every later
// operation.
func dialCodexControl(ctx context.Context, path string) (*wsConn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })

	br := bufio.NewReader(conn)
	if err := websocketHandshake(conn, br); err != nil {
		stop()
		_ = conn.Close()
		return nil, err
	}
	return &wsConn{conn: conn, br: br, stop: stop}, nil
}

func (c *wsConn) Close() error {
	if c.stop != nil {
		c.stop()
	}
	return c.conn.Close()
}

// websocketHandshake writes the upgrade request and checks the 101 answer.
func websocketHandshake(conn net.Conn, br *bufio.Reader) error {
	keyBytes := make([]byte, 16)
	if _, err := rand.Read(keyBytes); err != nil {
		return err
	}
	key := base64.StdEncoding.EncodeToString(keyBytes)
	request := "GET /rpc HTTP/1.1\r\n" +
		"Host: localhost\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: websocket\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n\r\n"
	if _, err := io.WriteString(conn, request); err != nil {
		return err
	}
	status, headers, err := readResponseHead(br)
	if err != nil {
		return err
	}
	if status != 101 {
		return fmt.Errorf("upgrade answered %d", status)
	}
	want := websocketAccept(key)
	if got := headers["sec-websocket-accept"]; got != "" && got != want {
		return errors.New("upgrade answered a different Sec-WebSocket-Accept")
	}
	return nil
}

func websocketAccept(key string) string {
	sum := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// readResponseHead reads a status line and headers up to the empty line.
func readResponseHead(br *bufio.Reader) (int, map[string]string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return 0, nil, err
	}
	fields := strings.Fields(strings.TrimRight(line, "\r\n"))
	if len(fields) < 2 || !strings.HasPrefix(fields[0], "HTTP/") {
		return 0, nil, errors.New("malformed HTTP status line")
	}
	var status int
	if _, err := fmt.Sscanf(fields[1], "%d", &status); err != nil {
		return 0, nil, errors.New("malformed HTTP status code")
	}
	headers := make(map[string]string)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return 0, nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			return status, headers, nil
		}
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		headers[strings.ToLower(strings.TrimSpace(name))] = strings.TrimSpace(value)
	}
}

func (c *wsConn) writeJSON(v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.writeFrame(wsOpText, payload)
}

// writeFrame writes one masked frame; a client must mask every frame.
func (c *wsConn) writeFrame(op byte, payload []byte) error {
	frame := make([]byte, 0, len(payload)+14)
	frame = append(frame, wsFinalBit|op)
	switch n := len(payload); {
	case n <= 125:
		frame = append(frame, 0x80|byte(n))
	case n <= 0xffff:
		frame = append(frame, 0x80|126, byte(n>>8), byte(n))
	default:
		frame = append(frame, 0x80|127)
		frame = binary.BigEndian.AppendUint64(frame, uint64(n))
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	frame = append(frame, mask[:]...)
	start := len(frame)
	frame = append(frame, payload...)
	for i := range payload {
		frame[start+i] ^= mask[i%4]
	}
	_, err := c.conn.Write(frame)
	return err
}

// readText reads frames until one carries text or binary data, answering pings
// and ending on a close frame.
func (c *wsConn) readText() ([]byte, error) {
	for {
		op, payload, err := c.readFrame()
		if err != nil {
			return nil, err
		}
		switch op {
		case wsOpText, wsOpBinary:
			return payload, nil
		case wsOpPing:
			if err := c.writeFrame(wsOpPong, payload); err != nil {
				return nil, err
			}
		case wsOpClose:
			return nil, io.EOF
		case wsOpPong:
		default:
			return nil, fmt.Errorf("unexpected WebSocket opcode %#x", op)
		}
	}
}

func (c *wsConn) readFrame() (byte, []byte, error) {
	var head [2]byte
	if _, err := io.ReadFull(c.br, head[:]); err != nil {
		return 0, nil, err
	}
	if head[0]&wsFinalBit == 0 {
		return 0, nil, errors.New("fragmented WebSocket message")
	}
	op := head[0] & 0x0f
	masked := head[1]&0x80 != 0
	length := uint64(head[1] & 0x7f)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	if length > wsMaxFrame {
		return 0, nil, fmt.Errorf("WebSocket frame of %d bytes", length)
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(c.br, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return op, payload, nil
}
