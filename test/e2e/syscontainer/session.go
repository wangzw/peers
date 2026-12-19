//go:build e2e

package syscontainer

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/test/e2e/harness"
)

const mcpHandshakeBound = 30 * time.Second

const toolCallBound = 15 * time.Second

// Session is one simulated session running as an account: a fake registry
// record and, when it starts an MCP server, that server's client.
type Session struct {
	// Fake is the simulated session record and inbox socket.
	Fake *fakesession.Fake
	// Account is the account the MCP server runs as.
	Account string
	// MCP is the connected MCP client session.
	MCP *mcp.ClientSession
	// meta is attached to every tools/call this session makes; nil sends none.
	meta map[string]any

	tb  testing.TB
	uid uint32
	gid uint32
}

// sessionConfig collects the options of NewSession.
type sessionConfig struct {
	env              []string
	socket           string
	withoutConfigDir bool
	mcpCommand       string
	mcpArgs          []string
	workdir          string
	meta             map[string]any
	pid              int
	sessionID        string
	startedAt        time.Time
	noStartedAt      bool
	jobID            string
}

// SessionOption changes how NewSession builds the session.
type SessionOption func(*sessionConfig)

// WithMCPServer starts the MCP server with command and args instead of the
// image's peers binary running "mcp --agent-type claude-code". It lets a test
// start the exact command line an MCP server registration reports.
func WithMCPServer(command string, args ...string) SessionOption {
	return func(c *sessionConfig) {
		c.mcpCommand = command
		c.mcpArgs = append([]string(nil), args...)
	}
}

// WithoutConfigDir leaves CLAUDE_CONFIG_DIR unset, so the MCP server resolves
// the default $HOME/.claude directory, where NewSession placed the record.
func WithoutConfigDir() SessionOption {
	return func(c *sessionConfig) {
		c.withoutConfigDir = true
	}
}

// WithEnv adds environment entries ("NAME=value") to the MCP server process.
func WithEnv(kv ...string) SessionOption {
	return func(c *sessionConfig) {
		c.env = append(c.env, kv...)
	}
}

// WithSocket makes the session record name an inbox socket the test binds
// itself. The fake does not bind it.
func WithSocket(path string) SessionOption {
	return func(c *sessionConfig) {
		c.socket = path
	}
}

// WithPID sets the session process ID written to the record.
func WithPID(pid int) SessionOption {
	return func(c *sessionConfig) {
		c.pid = pid
	}
}

// WithSessionID sets the record's sessionId.
func WithSessionID(id string) SessionOption {
	return func(c *sessionConfig) {
		c.sessionID = id
	}
}

// WithStartedAt sets the record's startedAt.
func WithStartedAt(t time.Time) SessionOption {
	return func(c *sessionConfig) {
		c.startedAt = t
	}
}

// WithoutStartedAt writes the record without startedAt, which gives a plain
// agent.
func WithoutStartedAt() SessionOption {
	return func(c *sessionConfig) {
		c.noStartedAt = true
	}
}

// WithJobID sets the record's jobId, marking a background session.
func WithJobID(id string) SessionOption {
	return func(c *sessionConfig) {
		c.jobID = id
	}
}

// applyWorkdir sets a command's working directory when workdir is not empty.
func applyWorkdir(cmd *exec.Cmd, workdir string) {
	if workdir != "" {
		cmd.Dir = workdir
	}
}

// callToolParams builds one tools/call's parameters, carrying meta when the
// agent type names its session in _meta.
func callToolParams(meta map[string]any, tool string, args map[string]any) *mcp.CallToolParams {
	return &mcp.CallToolParams{Name: tool, Arguments: args, Meta: mcp.Meta(meta)}
}

// WithWorkdir runs the MCP server in dir, which decides the agent name an
// agent type derives from its working directory.
func WithWorkdir(dir string) SessionOption {
	return func(c *sessionConfig) {
		c.workdir = dir
	}
}

// WithMeta attaches meta to every tools/call the session makes, as a Codex
// session's driver puts its thread id into _meta.
func WithMeta(meta map[string]any) SessionOption {
	return func(c *sessionConfig) {
		c.meta = meta
	}
}

// NewSession creates a fake session for account under /home/<account>/.claude,
// makes the account own the configuration directory, registry record and
// socket, then connects an MCP client over the standard streams of "peers mcp
// --agent-type claude-code"
// running as that account.
func NewSession(t *testing.T, account, name string, opts ...SessionOption) *Session {
	t.Helper()
	if !InContainer() {
		t.Fatalf("syscontainer: NewSession runs inside the container")
	}

	var cfg sessionConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	u, uid, gid := accountIDs(t, account)
	configDir := filepath.Join(u.HomeDir, ".claude")
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		t.Fatalf("syscontainer: creating %s: %v", configDir, err)
	}
	sessionsDir := filepath.Join(configDir, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o700); err != nil {
		t.Fatalf("syscontainer: creating %s: %v", sessionsDir, err)
	}

	socket := cfg.socket
	if socket == "" {
		socket = fmt.Sprintf("/tmp/ap-%s-%s.sock", account, name)
	}

	fake := fakesession.New(t, fakesession.Options{
		ConfigDir:   configDir,
		Name:        name,
		PID:         cfg.pid,
		SessionID:   cfg.sessionID,
		StartedAt:   cfg.startedAt,
		NoStartedAt: cfg.noStartedAt,
		JobID:       cfg.jobID,
		SocketPath:  socket,
		NoBind:      cfg.socket != "",
	})

	for _, path := range []string{configDir, sessionsDir, fake.RecordPath()} {
		if err := os.Chown(path, int(uid), int(gid)); err != nil {
			t.Fatalf("syscontainer: chown %s: %v", path, err)
		}
	}
	if cfg.socket == "" {
		if err := os.Chown(fake.SocketPath(), int(uid), int(gid)); err != nil {
			t.Fatalf("syscontainer: chown %s: %v", fake.SocketPath(), err)
		}
	}

	env := []string{
		"CLAUDE_CODE_MESSAGING_SOCKET=" + socket,
	}
	if !cfg.withoutConfigDir {
		env = append(env, "CLAUDE_CONFIG_DIR="+configDir)
	}
	env = append(env, cfg.env...)
	command, args := peersBinary, []string{"mcp", "--agent-type", "claude-code"}
	if cfg.mcpCommand != "" {
		command, args = cfg.mcpCommand, cfg.mcpArgs
	}
	cmd := Command(account, env, command, args...)
	applyWorkdir(cmd, cfg.workdir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	client := mcp.NewClient(&mcp.Implementation{Name: "e2e-syscontainer", Version: "0"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), mcpHandshakeBound)
	defer cancel()
	mcpSession, err := client.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatalf("syscontainer: connecting to the MCP server as %s: %v\n%s",
			account, err, strings.TrimSpace(stderr.String()))
	}

	session := &Session{Fake: fake, Account: account, MCP: mcpSession, meta: cfg.meta, tb: t, uid: uid, gid: gid}
	t.Cleanup(func() {
		if err := mcpSession.Close(); err != nil && t.Failed() {
			t.Logf("syscontainer: closing the MCP server as %s: %v", account, err)
		}
		if t.Failed() && stderr.Len() > 0 {
			t.Logf("syscontainer: MCP server stderr as %s:\n%s", account, strings.TrimSpace(stderr.String()))
		}
	})
	return session
}

// AppendTranscript appends data to the session's transcript under
// <config dir>/projects/<project>/<sessionID>.jsonl and gives the account the
// projects directory, the project's directory and the transcript, because the
// test writes them as root and the MCP server reads them as the account.
func (s *Session) AppendTranscript(project, sessionID string, data []byte, modTime time.Time) {
	s.tb.Helper()
	s.Fake.AppendTranscript(project, sessionID, data, modTime)
	s.ownTranscript(project, sessionID)
}

// AppendContinuedIn appends a continued-in line moving sessionID to
// continuedInSessionID to the transcript of project and gives the account the
// directories and the transcript.
func (s *Session) AppendContinuedIn(project, sessionID, continuedInSessionID string, modTime time.Time) {
	s.tb.Helper()
	s.Fake.AppendContinuedIn(project, sessionID, continuedInSessionID, modTime)
	s.ownTranscript(project, sessionID)
}

// ownTranscript gives the account the transcript's directories and file.
func (s *Session) ownTranscript(project, sessionID string) {
	s.tb.Helper()
	projects := filepath.Join(s.Fake.ConfigDir(), "projects")
	for _, path := range []string{
		projects,
		filepath.Join(projects, project),
		filepath.Join(projects, project, sessionID+".jsonl"),
	} {
		if err := os.Chown(path, int(s.uid), int(s.gid)); err != nil {
			s.tb.Fatalf("syscontainer: chown %s: %v", path, err)
		}
	}
}

// Call invokes a tool. isError reports the result's IsError flag; the returned
// text joins every text content with a newline. A protocol failure fails the
// test.
func (s *Session) Call(t *testing.T, tool string, args map[string]any) (text string, isError bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), toolCallBound)
	defer cancel()
	result, err := s.MCP.CallTool(ctx, callToolParams(s.meta, tool, args))
	if err != nil {
		t.Fatalf("syscontainer: calling %s as %s: %v", tool, s.Account, err)
	}
	return toolResultText(result)
}

// PollCall invokes a tool from inside a wait, bounded by
// harness.ToolPollBound(tool) and run in full even when the wait has little time
// left; a deadline that has passed makes no call, and a failure is returned and
// logged so the wait can poll again. A call that reaches its poll bound carries
// the stall marker, and the result has the same shape as Call's.
func (s *Session) PollCall(t *testing.T, deadline time.Time, tool string, args map[string]any) (text string, isError bool, err error) {
	t.Helper()
	return pollCallWithin(s.Account, tool, deadline, harness.ToolPollBound(tool), func(ctx context.Context) (*mcp.CallToolResult, error) {
		return s.MCP.CallTool(ctx, callToolParams(s.meta, tool, args))
	}, t.Logf)
}
