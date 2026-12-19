package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/testkit/fakesession"
)

// mcpHandshakeBound is the upper bound for starting an MCP server process and
// completing the MCP handshake; it matches the 30-second startup allowance
// Claude Code gives a server.
const mcpHandshakeBound = 30 * time.Second

// opencodeSessionMetaKey is the _meta member an opencode tool call carries; it
// repeats the product's constant, which the harness may not import.
const opencodeSessionMetaKey = "ai.opencode/sessionID"

const (
	mcpInterruptWait = 100 * time.Millisecond
	mcpTerminateWait = 400 * time.Millisecond
	mcpKillWait      = 10 * time.Second
	// mcpStackWait is the shortest wait for the dump after SIGQUIT. A server
	// started with GOTRACEBACK=crash relays the signal to every thread, and the
	// runtime gives the relay up after 10s, so the bound must exceed that before
	// the dump is declared missing.
	mcpStackWait = 15 * time.Second
	// mcpStackMaxWait caps a wait extended to the caller's deadline, so a
	// session that never writes a dump cannot hold a test for its whole window.
	mcpStackMaxWait = 60 * time.Second
	// mcpStackPollInterval is how often the dump wait reads the server's log.
	mcpStackPollInterval = 100 * time.Millisecond
	// mcpStackQuietReads is how many reads of unchanged content count as the
	// dump having stopped, so a slow host's pauses between writes do not cut it
	// short.
	mcpStackQuietReads = 3
	// mcpStackDumpMarker starts every goroutine dump the runtime writes on
	// SIGQUIT.
	mcpStackDumpMarker = "SIGQUIT: quit"
)

// MCPCommand names the MCP server program and its arguments. It is normally
// the peers binary with the "mcp" argument and the agent type.
type MCPCommand struct {
	// Path is the program to run.
	Path string
	// Args are its arguments.
	Args []string
}

// OpencodeSpec turns a session into an opencode one: its MCP server process
// runs under fakeopencode serve, and every tool call names one of the session
// ids in _meta.
type OpencodeSpec struct {
	// SessionIDs are the opencode session ids the session works as. The first
	// is the default for a call that names none.
	SessionIDs []string `json:"session_ids,omitempty"`
	// Parents maps a session id of SessionIDs to the parent id the fake
	// background service reports for it; an id absent from the map is a main
	// session. When it is non-empty, the node writes the fake's sessions file
	// from SessionIDs and Parents before starting the process, so every id in a
	// parent chain, root included, must be in SessionIDs. Nil leaves the file
	// the test wrote alone.
	Parents map[string]string `json:"parents,omitempty"`
}

// writeOpencodeSessions writes the fake service's sessions file from spec's
// opencode session ids and their parents.
func writeOpencodeSessions(spec SessionSpec) error {
	path := spec.Env["PEERS_FAKE_OPENCODE_SESSIONS"]
	if path == "" {
		return fmt.Errorf("node: session %q declares opencode parents but names no sessions file", spec.Name)
	}
	type record struct {
		ID       string `json:"id"`
		ParentID string `json:"parentID,omitempty"`
	}
	records := make([]record, 0, len(spec.Opencode.SessionIDs))
	for _, id := range spec.Opencode.SessionIDs {
		records = append(records, record{ID: id, ParentID: spec.Opencode.Parents[id]})
	}
	data, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("node: encoding the opencode sessions file: %w", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return fmt.Errorf("node: writing the opencode sessions file %s: %w", path, err)
	}
	return nil
}

// SessionSpec describes one simulated Claude Code session: a fakesession
// record and socket plus, when StartMCP is set, a real MCP server process.
// With Opencode set it is an opencode session instead.
type SessionSpec struct {
	// Name and Status are written to the session record.
	Name, Status string

	// ConfigDir is the Claude configuration directory. Empty means
	// $HOME/.claude.
	ConfigDir string

	// ExportConfigDir exports CLAUDE_CONFIG_DIR to the MCP server process.
	ExportConfigDir bool

	// Workdir is the working directory of the MCP server process. Empty means
	// $HOME.
	Workdir string

	// Path overrides the peers binary that runs the MCP server; empty uses the
	// node's binary.
	Path string

	// Mode selects how the fake handles accepted connections.
	Mode fakesession.Mode

	// BusyDelay delays reading each accepted connection, simulating a busy
	// session; zero reads immediately.
	BusyDelay time.Duration

	// NoBind writes only the registry record and binds no socket.
	NoBind bool

	// PID is the session process ID written to the record; zero lets the fake
	// choose one unique within the test process.
	PID int

	// SessionID is the record's sessionId; empty lets the fake derive one from
	// the process ID.
	SessionID string

	// StartedAt is the record's startedAt; zero lets the fake choose a distinct
	// time for each fake, unless NoStartedAt is set.
	StartedAt time.Time

	// NoStartedAt writes the record without startedAt, which gives a plain
	// agent.
	NoStartedAt bool

	// JobID is the record's jobId, empty when the session is not a background
	// session.
	JobID string

	// SocketPath is the inbox socket path; empty means a generated one.
	SocketPath string

	// NoSocketEnv suppresses CLAUDE_CODE_MESSAGING_SOCKET in the MCP server
	// process environment.
	NoSocketEnv bool

	// Env adds environment variables to the MCP server process, on top of the
	// session's BaseEnv.
	Env map[string]string

	// ExtraMCPArgs follow the mcp subcommand's own arguments on the MCP server
	// command line, for example []string{"--embedded-broker", "--relay",
	// "r1=relay1:443"}; nil adds none.
	ExtraMCPArgs []string

	// StartMCP starts the MCP server process together with the simulated
	// session.
	StartMCP bool

	// Codex marks the session as a simulated Codex CLI session: the MCP driver
	// puts Codex.ThreadID into each tools/call's _meta, and Codex.Env adds to the
	// MCP server process's environment. Nil is a Claude Code session.
	Codex *CodexSpec

	// Opencode, when set, makes this an opencode session: the MCP server
	// process runs under fakeopencode serve, which is its parent and owns the
	// service record, and each tool call carries its session id in _meta.
	Opencode *OpencodeSpec
}

// TranscriptAppend is the argument of the append_transcript and
// append_continued_in simulated-session operations.
type TranscriptAppend struct {
	// Project is the directory name under <config dir>/projects.
	Project string `json:"project"`
	// SessionID is the transcript's session id, its file name without ".jsonl".
	SessionID string `json:"session_id"`
	// Data is appended by append_transcript.
	Data string `json:"data,omitempty"`
	// ContinuedInSessionID names the earlier session by append_continued_in.
	ContinuedInSessionID string `json:"continued_in_session_id,omitempty"`
	// ModTimeMS is the transcript's modification time in Unix milliseconds.
	ModTimeMS int64 `json:"mod_time_ms"`
}

// CodexSpec configures a simulated Codex CLI session. The harness sets Env to
// put the fake codex program on PATH and to name its log, script and state
// files; ThreadID is the thread id the driver puts into every tools/call.
type CodexSpec struct {
	// ThreadID is put into _meta.threadId of each tool call.
	ThreadID string
	// Env adds environment variables to the MCP server process, on top of the
	// session's Env.
	Env map[string]string
}

// ToolInfo describes one tool as tools/list reports it.
type ToolInfo struct {
	// Name is the tool name.
	Name string `json:"name"`
	// Description is the description tools/list returned.
	Description string `json:"description"`
	// Annotations is the annotations block tools/list returned, or nil when the
	// server sent none. A nil block carries no hints, so ReadOnly reports false.
	Annotations *ToolAnnotations `json:"annotations,omitempty"`
	// Parameters lists the input schema's property names, sorted. It is empty
	// when the schema declares none.
	Parameters []string `json:"parameters,omitempty"`
	// Required lists the input schema's required property names, sorted.
	Required []string `json:"required,omitempty"`
}

// ToolAnnotations carries the tool annotations this harness reads; the product
// sets only readOnlyHint.
type ToolAnnotations struct {
	// ReadOnlyHint reports whether the tool is annotated read-only.
	ReadOnlyHint bool `json:"readOnlyHint"`
}

// ReadOnly reports whether the tool is annotated read-only. A tool without an
// annotations block is not read-only.
func (t ToolInfo) ReadOnly() bool {
	return t.Annotations != nil && t.Annotations.ReadOnlyHint
}

// ToolResult is the outcome of one MCP tool call. A tool that reports an error
// inside its result sets IsError but still returns a nil error; err is reserved
// for protocol and transport failures.
type ToolResult struct {
	// IsError reports whether the tool call returned an error result.
	IsError bool
	// Text is every text content block joined with "\n".
	Text string
	// Structured is the JSON encoding of StructuredContent, or nil when the
	// result has none.
	Structured json.RawMessage
	// Elapsed is how long the call took.
	Elapsed time.Duration
}

// Session is one simulated Claude Code session.
type Session struct {
	tb        testing.TB
	env       BaseEnv
	mcp       MCPCommand
	spec      SessionSpec
	fake      *fakesession.Fake
	configDir string
	workdir   string

	mu       sync.Mutex
	proc     *MCPProc
	extras   []*MCPProc
	mcpCount int
	ended    bool
}

// StartSession creates the simulated session and, when spec.StartMCP is set,
// starts an MCP server process and completes the MCP handshake. The MCP
// process sees only env plus the variables named by spec, never the
// environment of the test process.
func StartSession(ctx context.Context, tb testing.TB, env BaseEnv, mcpCommand MCPCommand, spec SessionSpec) (*Session, error) {
	tb.Helper()

	configDir := spec.ConfigDir
	if configDir == "" {
		configDir = filepath.Join(env.Home, ".claude")
	}
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return nil, fmt.Errorf("node: creating config dir %s: %w", configDir, err)
	}
	workdir := spec.Workdir
	if workdir == "" {
		workdir = env.Home
	}

	fake := fakesession.New(tb, fakesession.Options{
		ConfigDir:   configDir,
		Name:        spec.Name,
		Status:      spec.Status,
		PID:         spec.PID,
		SessionID:   spec.SessionID,
		StartedAt:   spec.StartedAt,
		NoStartedAt: spec.NoStartedAt,
		JobID:       spec.JobID,
		Mode:        spec.Mode,
		BusyDelay:   spec.BusyDelay,
		NoBind:      spec.NoBind,
		SocketPath:  spec.SocketPath,
	})

	s := &Session{
		tb:        tb,
		env:       env,
		mcp:       mcpCommand,
		spec:      spec,
		fake:      fake,
		configDir: configDir,
		workdir:   workdir,
	}
	tb.Cleanup(func() { _ = s.End() })

	if spec.Opencode != nil && len(spec.Opencode.Parents) > 0 {
		if err := writeOpencodeSessions(spec); err != nil {
			fake.RemoveRecord()
			fake.Close()
			return nil, err
		}
	}

	if spec.StartMCP {
		proc, err := s.startMCP(ctx)
		if err != nil {
			fake.RemoveRecord()
			fake.Close()
			return nil, err
		}
		s.proc = proc
	}
	return s, nil
}

// Fake returns the simulated session.
func (s *Session) Fake() *fakesession.Fake { return s.fake }

// MCPArgs returns the arguments the session starts the MCP server with,
// including those assigned by the harness from the release under test and the
// session's ExtraMCPArgs after them.
func (s *Session) MCPArgs() []string {
	args := make([]string, 0, len(s.mcp.Args)+len(s.spec.ExtraMCPArgs))
	args = append(args, s.mcp.Args...)
	args = append(args, s.spec.ExtraMCPArgs...)
	return args
}

// MCPPID returns the process ID of the current MCP server process, or 0 when
// there is none.
func (s *Session) MCPPID() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.proc == nil {
		return 0
	}
	return s.proc.pid
}

// Tools lists the tools exposed by the current MCP server process, with the
// annotations tools/list returned for each.
func (s *Session) Tools(ctx context.Context) ([]ToolInfo, error) {
	proc, err := s.currentProc()
	if err != nil {
		return nil, err
	}
	result, err := proc.client.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		return nil, fmt.Errorf("node: listing tools: %w", err)
	}
	tools := make([]ToolInfo, 0, len(result.Tools))
	for _, tool := range result.Tools {
		info := ToolInfo{Name: tool.Name, Description: tool.Description}
		if tool.Annotations != nil {
			info.Annotations = &ToolAnnotations{ReadOnlyHint: tool.Annotations.ReadOnlyHint}
		}
		info.Parameters, info.Required = toolInputNames(tool.InputSchema)
		tools = append(tools, info)
	}
	return tools, nil
}

// toolInputNames returns the property names and the required names of one
// tool's input schema, sorted. A schema of another shape yields no names.
func toolInputNames(schema any) (parameters, required []string) {
	object, ok := schema.(map[string]any)
	if !ok {
		return nil, nil
	}
	if properties, ok := object["properties"].(map[string]any); ok {
		for name := range properties {
			parameters = append(parameters, name)
		}
	}
	if items, ok := object["required"].([]any); ok {
		for _, item := range items {
			if name, ok := item.(string); ok {
				required = append(required, name)
			}
		}
	}
	sort.Strings(parameters)
	sort.Strings(required)
	return parameters, required
}

// Instructions returns the instructions the server declared in its initialize
// result, or the empty string when it declared none.
func (s *Session) Instructions() (string, error) {
	proc, err := s.currentProc()
	if err != nil {
		return "", err
	}
	if result := proc.client.InitializeResult(); result != nil {
		return result.Instructions, nil
	}
	return "", nil
}

// Call invokes a tool on the current MCP server process, under the session's
// first opencode session id when it is an opencode session.
func (s *Session) Call(ctx context.Context, tool string, args map[string]any) (ToolResult, error) {
	if s.spec.Opencode != nil && len(s.spec.Opencode.SessionIDs) > 0 {
		return s.CallAs(ctx, s.spec.Opencode.SessionIDs[0], tool, args)
	}
	return s.CallAs(ctx, "", tool, args)
}

// CallAs invokes a tool on the current MCP server process under one opencode
// session id. An empty id sends no session member.
func (s *Session) CallAs(ctx context.Context, sessionID, tool string, args map[string]any) (ToolResult, error) {
	proc, err := s.currentProc()
	if err != nil {
		return ToolResult{}, err
	}
	var meta map[string]any
	if sessionID != "" {
		meta = map[string]any{opencodeSessionMetaKey: sessionID}
	}
	return proc.CallMeta(ctx, tool, args, meta)
}

// StopMCP sends sig to the current MCP server process, escalating to SIGTERM
// and then SIGKILL when the process does not exit in time, and closes the
// client session. The exit code is -1 when the process was terminated by a
// signal.
func (s *Session) StopMCP(sig syscall.Signal) (int, error) {
	s.mu.Lock()
	proc := s.proc
	s.proc = nil
	s.mu.Unlock()
	if proc == nil {
		return 0, fmt.Errorf("node: session %q has no MCP server process", s.spec.Name)
	}
	return proc.Stop(sig)
}

// RestartMCP starts a new MCP server process with the same environment and
// working directory after the previous one was stopped.
func (s *Session) RestartMCP(ctx context.Context) error {
	s.mu.Lock()
	ended := s.ended
	running := s.proc != nil
	s.mu.Unlock()
	if ended {
		return fmt.Errorf("node: session %q has ended", s.spec.Name)
	}
	if running {
		return fmt.Errorf("node: session %q already has an MCP server process", s.spec.Name)
	}

	proc, err := s.startMCP(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.proc = proc
	s.mu.Unlock()
	return nil
}

// StartExtraMCP starts another MCP server process for the session while the
// current one keeps running. The extra process is what a subagent definition
// that declares its own MCP server produces.
func (s *Session) StartExtraMCP(ctx context.Context) (*MCPProc, error) {
	s.mu.Lock()
	ended := s.ended
	s.mu.Unlock()
	if ended {
		return nil, fmt.Errorf("node: session %q has ended", s.spec.Name)
	}
	proc, err := s.startMCP(ctx)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.extras = append(s.extras, proc)
	s.mu.Unlock()
	return proc, nil
}

// End ends the session: every MCP server process is stopped with SIGINT and
// the same escalation as StopMCP, then the session record is removed and the
// inbox socket closed. It is idempotent.
func (s *Session) End() error {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return nil
	}
	s.ended = true
	proc := s.proc
	extras := s.extras
	s.proc = nil
	s.extras = nil
	s.mu.Unlock()

	var firstErr error
	for _, extra := range extras {
		if _, err := extra.Stop(syscall.SIGINT); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if proc != nil {
		if _, err := proc.Stop(syscall.SIGINT); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	s.fake.RemoveRecord()
	s.fake.Close()
	return firstErr
}

// MCPLogTail returns the last lines the current MCP server process wrote to
// standard error. The second value is false exactly when the session has no MCP
// server process, for example after StopMCP, even though its log file stays on
// disk. When an extra process runs, the main process's log is the one reported.
func (s *Session) MCPLogTail(lines int) (string, bool) {
	s.mu.Lock()
	proc := s.proc
	s.mu.Unlock()
	if proc == nil {
		return "", false
	}
	return proc.logTail(lines), true
}

// MCPStack sends SIGQUIT to the current MCP server process and returns what it
// wrote to standard error, including the goroutine dump the runtime writes on
// SIGQUIT. SIGQUIT makes a Go program write every goroutine's stack and exit,
// so this is evidence collection for a failing or stalled run only. A session
// with no process, or one whose process already exited, returns a note instead
// of a dump, because there is no stack left to collect.
func (s *Session) MCPStack() string { return s.MCPStackUntil(time.Time{}) }

// MCPStackUntil is MCPStack with the dump wait extended to deadline, so a dump a
// slow host writes after the base wait is still collected within a test's
// window.
func (s *Session) MCPStackUntil(deadline time.Time) string {
	s.mu.Lock()
	proc := s.proc
	s.mu.Unlock()
	if proc == nil {
		return fmt.Sprintf("session %q has no MCP server process; no stack was collected", s.spec.Name)
	}
	return proc.StackUntil(deadline)
}

func (s *Session) currentProc() (*MCPProc, error) {
	s.mu.Lock()
	proc := s.proc
	s.mu.Unlock()
	if proc == nil {
		return nil, fmt.Errorf("node: session %q has no MCP server process", s.spec.Name)
	}
	return proc, nil
}

func (s *Session) startMCP(ctx context.Context) (*MCPProc, error) {
	s.mu.Lock()
	s.mcpCount++
	n := s.mcpCount
	s.mu.Unlock()

	logPath := filepath.Join(s.env.Home, fmt.Sprintf("mcp-%d-%d.log", s.fake.PID(), n))
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("node: opening MCP log %s: %w", logPath, err)
	}

	more := make(map[string]string, len(s.spec.Env)+2)
	if !s.spec.NoSocketEnv {
		more["CLAUDE_CODE_MESSAGING_SOCKET"] = s.fake.SocketPath()
	}
	if s.spec.ExportConfigDir {
		more["CLAUDE_CONFIG_DIR"] = s.configDir
	}
	for name, value := range s.spec.Env {
		more[name] = value
	}
	if s.spec.Codex != nil {
		for name, value := range s.spec.Codex.Env {
			more[name] = value
		}
	}

	path, args := s.mcp.Path, s.MCPArgs()
	if s.spec.Opencode != nil {
		// The MCP server runs under the fake background service from PATH, which
		// is its parent and owns the service record and passes the transport
		// through.
		args = append([]string{"serve", "--", path}, args...)
		path = "fakeopencode"
	}
	cmd := exec.Command(path, args...)
	cmd.Dir = s.workdir
	processEnv, perr := s.env.ProcessEnv(more)
	if perr != nil {
		return nil, perr
	}
	cmd.Env = processEnv
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{}
	setDeathSignal(cmd.SysProcAttr)

	// The process transport is used rather than mcp.CommandTransport because
	// this side has to call Wait itself to observe the 100 ms and 400 ms
	// escalation steps; CommandTransport would call Wait from its Close
	// concurrently with that watch, which the race detector rejects.
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("node: creating MCP stdout pipe: %w", err)
	}
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("node: creating MCP stdin pipe: %w", err)
	}
	stdin := &writeRecorder{w: stdinPipe}
	// A server started with GOTRACEBACK=crash aborts on SIGQUIT; zeroing only
	// the child's core size limit keeps that abort from writing a core file.
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("node: starting MCP server %s: %w", s.mcp.Path, err)
	}
	if err := restrictCoreDumps(cmd.Process.Pid); err != nil {
		s.tb.Logf("node: session %q: lowering the core size limit of MCP server process %d: %v", s.spec.Name, cmd.Process.Pid, err)
	}

	client := mcp.NewClient(&mcp.Implementation{Name: "e2e-node", Version: "0"}, nil)
	handshakeCtx, cancel := context.WithTimeout(ctx, mcpHandshakeBound)
	defer cancel()
	clientSession, err := client.Connect(handshakeCtx, &mcp.IOTransport{Reader: stdout, Writer: stdin}, nil)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = logFile.Close()
		return nil, fmt.Errorf("node: connecting to MCP server %s: %w", s.mcp.Path, err)
	}
	proc := newMCPProc(cmd, clientSession, logFile)
	proc.stdin = stdin
	if s.spec.Codex != nil {
		proc.meta = mcp.Meta{"threadId": s.spec.Codex.ThreadID}
	}
	return proc, nil
}

// MCPProc is one running MCP server process.
type MCPProc struct {
	cmd    *exec.Cmd
	client *mcp.ClientSession
	log    *os.File
	// stdin counts the writes handed to the MCP server's standard input, so a
	// call that reaches its deadline can report whether its request was written.
	stdin *writeRecorder
	pid   int
	// meta is attached to every tools/call this process makes; nil sends none.
	meta mcp.Meta

	done    chan struct{}
	waitErr error

	closeOnce sync.Once
	closeErr  error
}

// newMCPProc starts waiting for the process so Stop can observe its exit. The
// command was started by startMCP; this is the only caller of its Wait.
func newMCPProc(cmd *exec.Cmd, client *mcp.ClientSession, logFile *os.File) *MCPProc {
	p := &MCPProc{
		cmd:    cmd,
		client: client,
		log:    logFile,
		pid:    cmd.Process.Pid,
		done:   make(chan struct{}),
	}
	go func() {
		p.waitErr = cmd.Wait()
		close(p.done)
	}()
	return p
}

// Call invokes a tool on this MCP server process.
func (p *MCPProc) Call(ctx context.Context, tool string, args map[string]any) (ToolResult, error) {
	return p.CallMeta(ctx, tool, args, nil)
}

// CallMeta invokes a tool on this MCP server process, carrying meta as the
// request's _meta when it is not nil.
func (p *MCPProc) CallMeta(ctx context.Context, tool string, args map[string]any, meta map[string]any) (ToolResult, error) {
	if p.client == nil {
		return ToolResult{}, errors.New("node: MCP server process is not running")
	}
	start := time.Now()
	params := &mcp.CallToolParams{Name: tool, Arguments: args}
	if meta != nil {
		params.Meta = mcp.Meta(meta)
	} else if p.meta != nil {
		params.Meta = p.meta
	}
	var wroteBefore int64
	if p.stdin != nil {
		wroteBefore = p.stdin.count()
	}
	result, err := p.client.CallTool(ctx, params)
	elapsed := time.Since(start)
	if err != nil {
		return ToolResult{Elapsed: elapsed}, p.callError(tool, wroteBefore, err)
	}

	out := ToolResult{IsError: result.IsError, Elapsed: elapsed}
	var texts []string
	for _, content := range result.Content {
		if text, ok := content.(*mcp.TextContent); ok {
			texts = append(texts, text.Text)
		}
	}
	out.Text = strings.Join(texts, "\n")
	if result.StructuredContent != nil {
		data, err := json.Marshal(result.StructuredContent)
		if err != nil {
			return out, fmt.Errorf("node: encoding structured content of %q: %w", tool, err)
		}
		out.Structured = data
	}
	return out, nil
}

// callError names the MCP stage a failed call reached. When the call reached its
// own deadline, whether any bytes went to the server's standard input since the
// call started tells a request that never left the client from one the server
// received but did not answer.
func (p *MCPProc) callError(tool string, wroteBefore int64, err error) error {
	if p.stdin != nil && errors.Is(err, context.DeadlineExceeded) {
		if p.stdin.count() == wroteBefore {
			return fmt.Errorf("node: calling tool %q: %w (the request did not reach the MCP server's standard input before the deadline)", tool, err)
		}
		return fmt.Errorf("node: calling tool %q: %w (the request reached the MCP server's standard input and no answer arrived before the deadline)", tool, err)
	}
	return fmt.Errorf("node: calling tool %q: %w", tool, err)
}

// writeRecorder counts the writes handed to the MCP server's standard input. The
// count is incremented only after a write returns, so a call that reaches its
// deadline inside a blocked write reports its request as not written.
type writeRecorder struct {
	w      io.WriteCloser
	mu     sync.Mutex
	writes int64
}

func (r *writeRecorder) Write(p []byte) (int, error) {
	n, err := r.w.Write(p)
	if n > 0 {
		r.mu.Lock()
		r.writes++
		r.mu.Unlock()
	}
	return n, err
}

func (r *writeRecorder) Close() error { return r.w.Close() }

func (r *writeRecorder) count() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.writes
}

// Stop sends sig to the process, escalates to SIGTERM after mcpInterruptWait
// and then to SIGKILL after another mcpTerminateWait, closes the client session
// and returns the process exit code, or -1 when a signal terminated it. When
// the process has still not exited within mcpKillWait it returns -1 and an
// error.
func (p *MCPProc) Stop(sig syscall.Signal) (int, error) {
	if p.cmd.Process != nil {
		_ = p.cmd.Process.Signal(sig)
	}
	if !p.exited(mcpInterruptWait) {
		if p.cmd.Process != nil {
			_ = p.cmd.Process.Signal(syscall.SIGTERM)
		}
		if !p.exited(mcpTerminateWait) {
			if p.cmd.Process != nil {
				_ = p.cmd.Process.Kill()
			}
		}
	}
	if !p.exited(mcpKillWait) {
		return -1, fmt.Errorf("node: MCP server process %d did not exit", p.pid)
	}
	_ = p.closeClient()
	return p.exitCode(), nil
}

// logTail returns the last lines the process wrote to standard error, read
// through a separate descriptor because the child still has the file open.
func (p *MCPProc) logTail(lines int) string {
	if p.log == nil || lines <= 0 {
		return ""
	}
	data, err := os.ReadFile(p.log.Name())
	if err != nil {
		return ""
	}
	return tailLines(string(data), lines)
}

// Stack sends SIGQUIT through procsig and returns the standard error the
// process wrote before exiting, including its goroutine dump.
func (p *MCPProc) Stack() string { return p.StackUntil(time.Time{}) }

// StackUntil is Stack with the dump wait extended to a caller's deadline, so a
// dump a slow host writes after the base wait is still collected within a
// test's window.
//
// It checks the wait channel first and sends nothing once the process has been
// waited for; the check and the send are not atomic, so a process reaped
// between them could in principle have its pid reused, a window this diagnostic
// narrows but does not close. It reports why no dump was collected when the
// process had exited on its own, the signal could not be delivered, or no dump
// reached the log within the wait.
//
// A slow host can write the dump after the process exits and after the base
// wait, so the log is read until it holds a complete dump or the wait ends; the
// process's exit does not end the wait.
func (p *MCPProc) StackUntil(deadline time.Time) string {
	select {
	case <-p.done:
		return fmt.Sprintf("MCP server process %d had already exited; no stack was collected", p.pid)
	default:
	}
	if err := procsig.SendSignal(p.pid, syscall.SIGQUIT); err != nil {
		return fmt.Sprintf("sending SIGQUIT to MCP server process %d: %v", p.pid, err)
	}
	if p.log == nil {
		if !p.exited(mcpStackWait) {
			return fmt.Sprintf("MCP server process %d did not exit within %s of SIGQUIT; no stack was collected", p.pid, mcpStackWait)
		}
		return fmt.Sprintf("MCP server process %d has no standard error log; no stack was collected", p.pid)
	}
	wait := p.stackWait(deadline)
	data, err := p.waitDump(wait)
	if !bytes.Contains(data, []byte(mcpStackDumpMarker)) {
		if err != nil {
			return fmt.Sprintf("reading the MCP server log %s: %v", p.log.Name(), err)
		}
		return fmt.Sprintf("MCP server process %d wrote no stack within %s of SIGQUIT; no stack was collected", p.pid, wait)
	}
	return string(data)
}

// stackWait returns how long the log is read for a dump: the base wait, extended
// to a later deadline by one poll interval less, so the wait ends inside the
// caller's deadline, and capped at mcpStackMaxWait.
func (p *MCPProc) stackWait(deadline time.Time) time.Duration {
	wait := mcpStackWait
	if !deadline.IsZero() {
		if remaining := time.Until(deadline) - mcpStackPollInterval; remaining > wait {
			wait = remaining
		}
	}
	if wait > mcpStackMaxWait {
		wait = mcpStackMaxWait
	}
	return wait
}

// waitDump reads the log until it holds a dump whose content has stopped
// changing, and returns the last content and read error either way. Reading the
// log rather than the process's exit catches a dump written after the exit and
// a dump still in flight when the base wait ends.
func (p *MCPProc) waitDump(wait time.Duration) ([]byte, error) {
	end := time.Now().Add(wait)
	var last []byte
	var lastErr error
	quiet := 0
	for {
		data, err := os.ReadFile(p.log.Name())
		if err != nil {
			data = last
			lastErr = err
		} else {
			lastErr = nil
		}
		if bytes.Equal(data, last) {
			quiet++
		} else {
			quiet = 0
		}
		if quiet >= mcpStackQuietReads && bytes.Contains(data, []byte(mcpStackDumpMarker)) {
			return data, lastErr
		}
		last = data
		if !time.Now().Before(end) {
			return data, lastErr
		}
		time.Sleep(mcpStackPollInterval)
	}
}

func tailLines(text string, n int) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

func (p *MCPProc) exited(bound time.Duration) bool {
	select {
	case <-p.done:
		return true
	case <-time.After(bound):
		return false
	}
}

func (p *MCPProc) exitCode() int {
	<-p.done
	var exitErr *exec.ExitError
	switch {
	case p.waitErr == nil:
		return 0
	case errors.As(p.waitErr, &exitErr):
		return exitErr.ExitCode()
	default:
		return -1
	}
}

func (p *MCPProc) closeClient() error {
	p.closeOnce.Do(func() {
		if p.client != nil {
			p.closeErr = p.client.Close()
		}
		if p.log != nil {
			_ = p.log.Close()
		}
	})
	return p.closeErr
}
