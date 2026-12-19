package mcpserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

type runHandle struct {
	cs     *mcp.ClientSession
	done   chan struct{}
	cancel context.CancelFunc

	mu  sync.Mutex
	err error

	stopOnce sync.Once
}

func startRunClient(t *testing.T, opts Options) *runHandle {
	t.Helper()
	clientTransport, serverTransport := mcp.NewInMemoryTransports()
	opts.Transport = serverTransport

	ctx, cancel := context.WithCancel(context.Background())
	h := &runHandle{done: make(chan struct{}), cancel: cancel}
	go func() {
		err := Run(ctx, opts)
		h.mu.Lock()
		h.err = err
		h.mu.Unlock()
		close(h.done)
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1"}, nil)
	connectCtx, connectCancel := context.WithTimeout(context.Background(), eventTimeout)
	defer connectCancel()
	cs, err := client.Connect(connectCtx, clientTransport, nil)
	if err != nil {
		cancel()
		t.Fatalf("connecting the MCP client: %v", err)
	}
	h.cs = cs
	t.Cleanup(func() { h.stop(t) })
	return h
}

func (h *runHandle) stop(t *testing.T) {
	t.Helper()
	h.stopOnce.Do(func() {
		_ = h.cs.Close()
		h.cancel()
		select {
		case <-h.done:
		case <-time.After(eventTimeout):
			t.Error("Run did not return after the MCP client closed")
		}
	})
}

func (h *runHandle) wait(t *testing.T, d time.Duration) error {
	t.Helper()
	select {
	case <-h.done:
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.err
	case <-time.After(d):
		t.Fatalf("Run did not return within %v", d)
		return nil
	}
}

func (h *runHandle) finished() bool {
	select {
	case <-h.done:
		return true
	default:
		return false
	}
}

func (h *runHandle) errValue() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.err
}

func runTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// runSession starts a fake Claude Code session and returns the environment that
// points the MCP server at its record and inbox socket.
func runSession(t *testing.T, name, status string) (*fakesession.Fake, map[string]string) {
	t.Helper()
	f := fakesession.New(t, fakesession.Options{Name: name, Status: status})
	return f, map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
}

// runPlainSession starts a fake Claude Code session whose record carries no
// startedAt, so the adapter registers a plain agent.
func runPlainSession(t *testing.T, name, status string) (*fakesession.Fake, map[string]string) {
	t.Helper()
	f := fakesession.New(t, fakesession.Options{Name: name, Status: status, NoStartedAt: true})
	return f, map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
}

func runTestOptions(t *testing.T, env map[string]string) Options {
	t.Helper()
	dir := t.TempDir()
	return Options{
		Logger:         runTestLogger(),
		emptyAgentType: true,
		getenv:         func(name string) string { return env[name] },
		getwd:          func() (string, error) { return dir, nil },
		target:         &localclient.Target{Path: socktest.Path(t, "user.sock"), Kind: localclient.KindUser},
		defaultTopics: func(context.Context, string) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Settled: true}
		},
		topicWait: func(ctx context.Context, _ time.Duration) error { return nil },
	}
}

// writeProjectFile writes a .peers.yaml in dir for a test whose run reads the
// default topics through adapter.DefaultTopics.
func writeProjectFile(t *testing.T, dir, content string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create %s: %v", dir, err)
	}
	path := filepath.Join(dir, ".peers.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func runNextAgent(t *testing.T, srv *peerstest.Server) *peerstest.AgentConn {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		conn, err := srv.NextAgent(ctx)
		cancel()
		if err == nil {
			return conn
		}
		if time.Now().After(deadline) {
			t.Fatalf("no RegisterAgent stream arrived: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func runWaitJoinTopic(t *testing.T, srv *peerstest.Server, name string) *localpb.JoinTopicRequest {
	t.Helper()
	return runWaitJoinTopicAfter(t, srv, name, 0)
}

func runWaitJoinTopicAfter(t *testing.T, srv *peerstest.Server, name string, skip int) *localpb.JoinTopicRequest {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		reqs := topicsJoinRequests(srv)
		for _, req := range reqs[min(skip, len(reqs)):] {
			if req.GetName() == name {
				return req
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no JoinTopic for %q arrived after %d earlier ones", name, skip)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func runJoinTopicNames(srv *peerstest.Server, skip int) []string {
	reqs := topicsJoinRequests(srv)
	if skip > len(reqs) {
		skip = len(reqs)
	}
	var out []string
	for _, req := range reqs[skip:] {
		out = append(out, req.GetName())
	}
	return out
}

func runWaitRegistered(t *testing.T, cs *mcp.ClientSession) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if res := callTool(t, cs, "list_agents", nil); !res.IsError {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("list_agents never succeeded after registration")
}

// TestRunHandshakeWithoutBroker checks that the MCP handshake completes and
// every tool is declared with no Broker.
func TestRunHandshakeWithoutBroker(t *testing.T) {
	opts := runTestOptions(t, nil)
	opts.target = &localclient.Target{Path: socktest.Path(t, "missing.sock"), Kind: localclient.KindUser}

	clientTransport, serverTransport := mcp.NewInMemoryTransports()
	opts.Transport = serverTransport
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, opts) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			_ = err
		case <-time.After(eventTimeout):
			t.Error("Run did not return at cleanup")
		}
	})

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1"}, nil)
	connectCtx, connectCancel := context.WithTimeout(context.Background(), eventTimeout)
	defer connectCancel()
	cs, err := client.Connect(connectCtx, clientTransport, nil)
	if err != nil {
		t.Fatalf("MCP handshake did not complete within %s: %v", eventTimeout, err)
	}
	t.Cleanup(func() { _ = cs.Close() })

	if got := len(listTools(t, cs)); got != 17 {
		t.Fatalf("ListTools returned %d tools, want 17", got)
	}
}

// rawRPCClient writes newline-delimited JSON-RPC over a net.Conn, so a test can
// send the requests an agent program sends before the MCP client library takes
// over the connection.
type rawRPCClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func newRawRPCClient(conn net.Conn) *rawRPCClient {
	return &rawRPCClient{conn: conn, r: bufio.NewReader(conn), w: bufio.NewWriter(conn)}
}

func (c *rawRPCClient) write(t *testing.T, msg map[string]any) {
	t.Helper()
	b, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal %v: %v", msg, err)
	}
	if _, err := c.w.Write(append(b, '\n')); err != nil {
		t.Fatalf("write request: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush request: %v", err)
	}
}

func (c *rawRPCClient) request(t *testing.T, id int, method string, params any) {
	t.Helper()
	msg := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		msg["params"] = params
	}
	c.write(t, msg)
}

func (c *rawRPCClient) notify(t *testing.T, method string, params any) {
	t.Helper()
	msg := map[string]any{"jsonrpc": "2.0", "method": method}
	if params != nil {
		msg["params"] = params
	}
	c.write(t, msg)
}

// reply reads messages until one carries id, so a notification the server sends
// unsolicited does not prevent matching the reply.
func (c *rawRPCClient) reply(t *testing.T, id int) map[string]any {
	t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			t.Fatalf("read reply for id %d: %v", id, err)
		}
		var msg map[string]any
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			t.Fatalf("decode reply %q: %v", strings.TrimSpace(line), err)
		}
		if got, ok := msg["id"].(float64); ok && int(got) == id {
			return msg
		}
	}
}

// TestRunServerDiscoverBeforeInitialize checks that Codex's first request, a
// server/discover sent before initialize, gets an error reply and the session
// continues through initialize and a tool call, rather than closing or going
// silent on the unknown method.
func TestRunServerDiscoverBeforeInitialize(t *testing.T) {
	opts := runTestOptions(t, nil)
	opts.target = &localclient.Target{Path: socktest.Path(t, "missing.sock"), Kind: localclient.KindUser}

	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
	})
	opts.Transport = &mcp.IOTransport{Reader: serverConn, Writer: serverConn}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, opts) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			_ = err
		case <-time.After(eventTimeout):
			t.Error("Run did not return after cancel")
		}
	})

	client := newRawRPCClient(clientConn)

	client.request(t, 1, "server/discover", map[string]any{
		"_meta": map[string]any{"protocolVersion": "2026-07-28"},
	})
	if discover := client.reply(t, 1); discover["error"] == nil {
		t.Fatalf("server/discover reply = %v, want a JSON-RPC error", discover)
	}

	client.request(t, 2, "initialize", map[string]any{
		"protocolVersion": "2025-06-18",
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "codex-mcp-client", "version": "0.175.0"},
	})
	if initReply := client.reply(t, 2); initReply["error"] != nil {
		t.Fatalf("initialize failed after server/discover: %v", initReply["error"])
	} else if initReply["result"] == nil {
		t.Fatalf("initialize reply = %v, want a result", initReply)
	}

	client.notify(t, "notifications/initialized", nil)
	client.request(t, 3, "tools/call", map[string]any{
		"name":      "list_brokers",
		"arguments": map[string]any{},
	})
	if call := client.reply(t, 3); call["error"] != nil {
		t.Fatalf("tools/call failed after server/discover: %v", call["error"])
	} else if call["result"] == nil {
		t.Fatalf("tools/call reply = %v, want a result", call)
	}
}

func runWaitUnavailableError(t *testing.T, cs *mcp.ClientSession) *mcp.CallToolResult {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		res := callTool(t, cs, "list_agents", nil)
		if res.IsError && !strings.Contains(textContent(t, res), textStarting) {
			return res
		}
		if time.Now().After(deadline) {
			t.Fatalf("list_agents kept reporting that the Broker is still being set up: %s", textContent(t, res))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestRunToolErrorsWhenBrokerIsUnavailable checks the no-Broker tool error and
// that the adapter recovers when a Broker appears.
func TestRunToolErrorsWhenBrokerIsUnavailable(t *testing.T) {
	sock := peerstest.SocketPath(t)
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	h := startRunClient(t, opts)

	res := runWaitUnavailableError(t, h.cs)
	if !res.IsError {
		t.Fatal("list_agents succeeded without a Broker")
	}
	text := textContent(t, res)
	if !strings.HasPrefix(text, "list_agents failed:") {
		t.Errorf("list_agents error = %q, want a \"list_agents failed:\" prefix", text)
	}
	if !strings.Contains(text, "no Broker is available for this account") {
		t.Errorf("list_agents error = %q, want the no-Broker text", text)
	}

	res = callTool(t, h.cs, "send_message", map[string]any{"to": "a@b", "message": "hi"})
	if !res.IsError {
		t.Fatal("send_message succeeded without a Broker")
	}
	if text := textContent(t, res); !strings.HasPrefix(text, "Not sent:") {
		t.Errorf("send_message error = %q, want a \"Not sent:\" prefix", text)
	}

	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
	})
	conn := runNextAgent(t, srv)
	first := conn.First.GetRegistration()
	if first.GetName() != "api-worker" {
		t.Errorf("registration name = %q, want api-worker", first.GetName())
	}
	if err := conn.Complete("agent-1", "me@b", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	res = callTool(t, h.cs, "list_agents", nil)
	if res.IsError {
		t.Fatalf("list_agents failed after the Broker came up: %s", textContent(t, res))
	}
	if h.finished() {
		t.Fatalf("Run returned while the Broker was unavailable: %v", h.errValue())
	}
}

// TestRunNeverSendChecksThePersistenceDirectory checks that Options.NeverSend
// reaches the transfer engine: a file under it is refused while the Broker's
// own files.never_send is empty.
func TestRunNeverSendChecksThePersistenceDirectory(t *testing.T) {
	sock := peerstest.SocketPath(t)
	policy := peerstest.DefaultFilePolicy()
	policy.NeverSend = nil
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
		GetFilePolicy:   peerstest.FilePolicyAnswer(policy),
		ReportFileEvent: peerstest.FileEventAnswer(),
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})

	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	dir := t.TempDir()
	opts.NeverSend = []string{dir}
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	path := filepath.Join(dir, "secret.txt")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("writing the file: %v", err)
	}
	res := callTool(t, h.cs, "send_file", map[string]any{"to": "bob@hostB", "path": path})
	if !res.IsError {
		t.Fatal("send_file succeeded for a file under NeverSend")
	}
	text := textContent(t, res)
	if !strings.Contains(text, "is under the never-send entry") {
		t.Errorf("send_file error = %q, want the never-send text", text)
	}
	if !strings.Contains(text, dir) {
		t.Errorf("send_file error = %q, want it to name %q", text, dir)
	}
}

// TestRunShowsReceiverNoticeOnceInAToolResult drives a writer's receiver notice
// through the registration's writer and the server's middleware: the remedy is
// appended once to the registration's next tool result, and a registration
// opened after the one that raised it carries no notice.
func TestRunShowsReceiverNoticeOnceInAToolResult(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "notice-agent@hostA"}, nil
		},
	})
	opts := runTestOptions(t, nil)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.updateStatus = func(context.Context) (updateStatus, error) { return updateStatus{}, nil }
	sources := make(chan *manualIdentitySource, 1)
	writers := make(chan *noticeTestWriter, 4)
	spec := noticeTestSpec(sources, writers)
	opts.spec = &spec
	h := startRunClient(t, opts)
	source := <-sources
	source.found(identity{name: "notice-agent", stableID: "test:notice"})

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "notice-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	const remedy = "the remedy: run opencode service restart"
	writer := <-writers
	writer.write = func(context.Context, peers.Message) peers.Outcome {
		if writer.set != nil {
			writer.set(remedy)
		}
		return peers.Accepted
	}
	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId: 1, MessageId: "11111111-1111-4111-8111-111111111111",
		Sender: "bob@hostB", Text: "hi", TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	<-writer.wrote

	res := callTool(t, h.cs, "list_agents", nil)
	if got := countText(contentTexts(res), remedy); got != 1 {
		t.Fatalf("the first result carries the remedy %d times, want once: %q", got, contentTexts(res))
	}
	res = callTool(t, h.cs, "list_agents", nil)
	if got := countText(contentTexts(res), remedy); got != 0 {
		t.Fatalf("a later result repeats the remedy: %q", contentTexts(res))
	}

	// A second delivery raises the notice again and leaves it pending, so the
	// closing registration has one to clear.
	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId: 2, MessageId: "22222222-2222-4222-8222-222222222222",
		Sender: "bob@hostB", Text: "second", TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver the second message: %v", err)
	}
	<-writer.wrote

	// The registration that raised the notice closes; the next one starts
	// without it, and no result of the new one may carry it.
	source.unusable(PhaseNameUnusable, "test")
	waitConnDone(t, conn, "the notice registration")
	source.found(identity{name: "notice-agent", stableID: "test:notice"})
	conn2 := runNextAgent(t, srv)
	if err := conn2.Complete("agent-1", "notice-agent@hostA", false); err != nil {
		t.Fatalf("Complete after reopening: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for {
		res = callTool(t, h.cs, "list_agents", nil)
		if got := countText(contentTexts(res), remedy); got != 0 {
			t.Fatalf("the closed registration's notice reached the next registration: %q", contentTexts(res))
		}
		if !res.IsError {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("list_agents never succeeded after reopening: %s", textContent(t, res))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// noticePerCallSpec returns the spec of an agent type outside the table that
// registers on the first tool call with an identity from the call's meta, one
// registration per identity. Every writer it builds goes to writers.
func noticePerCallSpec(writers chan<- *noticeTestWriter) agentTypeSpec {
	return agentTypeSpec{
		name:         "notice-per-call-test",
		timing:       registerOnFirstToolCall,
		sessionScope: sessionPerIdentity,
		instructions: func(bool) string { return "notice test instructions" },
		identityFromCall: func(meta map[string]any, _ typeEnv) (identity, bool) {
			v, _ := meta[testSessionMetaKey].(string)
			if v == "" {
				return identity{}, false
			}
			return identity{name: "notice-agent", stableID: "test:" + v}, true
		},
		newWriter: func(typeEnv, identity, *slog.Logger) deliveryWriter {
			writer := &noticeTestWriter{}
			writers <- writer
			return writer
		},
		noCallIdentityText: "test sent no session id with this tool call",
	}
}

// openNoticeSession makes one list_agents call for the given test session and
// completes the registration the call opens, so the call returns.
func openNoticeSession(t *testing.T, cs *mcp.ClientSession, srv *peerstest.Server, session string) *mcp.CallToolResult {
	t.Helper()
	done := make(chan callResult, 1)
	go callInBackground(cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: session}, done)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-"+session, "notice-agent@hostA", false); err != nil {
		t.Fatalf("Complete %s: %v", session, err)
	}
	r := <-done
	if r.err != nil {
		t.Fatalf("list_agents for %s: %v", session, r.err)
	}
	return r.res
}

// TestRunKeepsReceiverNoticePerRegistration drives two call-registered
// sessions through one MCP server process: a notice raised on the first
// registration is shown once in that registration's results, never in another
// session's result, and a call that carried no identity shows no notice unless
// exactly one registration exists for it to stand for.
func TestRunKeepsReceiverNoticePerRegistration(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "notice-agent@hostA"}, nil
		},
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return &localpb.GetConfigResponse{}, nil
		},
	})
	opts := runTestOptions(t, nil)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.updateStatus = func(context.Context) (updateStatus, error) { return updateStatus{}, nil }
	writers := make(chan *noticeTestWriter, 4)
	spec := noticePerCallSpec(writers)
	opts.spec = &spec
	h := startRunClient(t, opts)

	const remedy = "the remedy: run opencode service restart"

	// A call without an identity and without a registration shows no notice and
	// succeeds through the on-demand connection.
	res := callTool(t, h.cs, "get_config", nil)
	if res.IsError {
		t.Fatalf("get_config without an identity failed: %s", textContent(t, res))
	}
	if got := countText(contentTexts(res), remedy); got != 0 {
		t.Fatalf("a call before any registration carries the notice %d times: %q", got, contentTexts(res))
	}

	// The first session registers on its first call; its result carries no notice
	// because no delivery has been refused yet.
	resA := openNoticeSession(t, h.cs, srv, "a")
	if got := countText(contentTexts(resA), remedy); got != 0 {
		t.Fatalf("the first session's first result carries the notice: %q", contentTexts(resA))
	}
	writerA := <-writers

	// With exactly one registration, a call without an identity stands for it and
	// shows its notice once, which consumes the notice.
	writerA.set(remedy)
	res = callTool(t, h.cs, "get_config", nil)
	if res.IsError {
		t.Fatalf("get_config with one registration failed: %s", textContent(t, res))
	}
	if got := countText(contentTexts(res), remedy); got != 1 {
		t.Fatalf("the identity-less call for the only registration shows the notice %d times, want once: %q", got, contentTexts(res))
	}

	// Raise the notice again, then let a second session register. Its own result
	// must not carry the first session's notice.
	writerA.set(remedy)
	resB := openNoticeSession(t, h.cs, srv, "b")
	if got := countText(contentTexts(resB), remedy); got != 0 {
		t.Fatalf("the second session's result carries the first session's notice: %q", contentTexts(resB))
	}
	<-writers

	// With two registrations a call without an identity stands for neither, so it
	// shows no notice and still succeeds.
	res = callTool(t, h.cs, "get_config", nil)
	if res.IsError {
		t.Fatalf("get_config with two registrations failed: %s", textContent(t, res))
	}
	if got := countText(contentTexts(res), remedy); got != 0 {
		t.Fatalf("a call without an identity claimed a registration's notice: %q", contentTexts(res))
	}

	// The first session's next result carries its notice exactly once, and a
	// later result repeats nothing.
	resA = callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "a"})
	if got := countText(contentTexts(resA), remedy); got != 1 {
		t.Fatalf("the first session's next result carries the notice %d times, want once: %q", got, contentTexts(resA))
	}
	resA = callToolWithMeta(t, h.cs, "list_agents", nil, mcp.Meta{testSessionMetaKey: "a"})
	if got := countText(contentTexts(resA), remedy); got != 0 {
		t.Fatalf("the first session's later result repeats the notice: %q", contentTexts(resA))
	}
}

// TestRunJoinsDefaultTopicFromProjectConfig checks that the project
// configuration's topic is joined non-publicly at registration.
func TestRunJoinsDefaultTopicFromProjectConfig(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	_, env := runPlainSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil

	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
	})
	startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	req := runWaitJoinTopic(t, srv, "team")
	if req.GetAgentId() != "agent-1" {
		t.Errorf("JoinTopic agent_id = %q, want agent-1", req.GetAgentId())
	}
	if req.GetIsPublic() {
		t.Error("the default topic was joined as public")
	}
}

// TestRunNamelessLeaveUsesTheTopicsJoinedAtRegistration checks that a nameless
// leave uses the topics joined at registration after the project configuration
// changed.
func TestRunNamelessLeaveUsesTheTopicsJoinedAtRegistration(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	_, env := runPlainSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil

	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{JoinedTopics: []string{"team"}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitJoinTopic(t, srv, "team")
	runWaitRegistered(t, h.cs)

	writeProjectFile(t, dir, "topics: [other]\n")
	res := callTool(t, h.cs, "leave_topic", nil)
	if res.IsError {
		t.Fatalf("leave_topic without a name failed: %s", textContent(t, res))
	}

	var left []string
	for _, call := range srv.Calls() {
		if call.Method == "LeaveTopic" {
			left = append(left, call.Request.(*localpb.LeaveTopicRequest).GetName())
		}
	}
	if len(left) != 1 || left[0] != "team" {
		t.Fatalf("nameless leave_topic left %v, want [team]", left)
	}
}

// TestRunDoesNotJoinWhenAutoJoinIsOff checks that auto_join off joins no default
// topic even across a Broker restart.
func TestRunDoesNotJoinWhenAutoJoinIsOff(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	_, env := runPlainSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	// The first completion consults the default topics before deciding whether
	// to join them; waiting for that call tells the test the completion has been
	// processed, so stopping the Broker next cannot leave it for the restarted
	// registration to treat as the first completion.
	firstLookup := make(chan struct{}, 1)
	opts.defaultTopics = func(ctx context.Context, dir string) adapter.DefaultTopicsResult {
		res := adapter.DefaultTopics(ctx, dir, nil)
		select {
		case firstLookup <- struct{}{}:
		default:
		}
		return res
	}

	handlers := peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	res := callTool(t, h.cs, "join_topic", map[string]any{"name": "marker"})
	if res.IsError {
		t.Fatalf("join_topic marker failed: %s", textContent(t, res))
	}
	runWaitJoinTopic(t, srv, "marker")
	select {
	case <-firstLookup:
	case <-time.After(eventTimeout):
		t.Fatal("the first registration completion never consulted the default topics")
	}

	srv.Stop()
	srv = peerstest.Start(t, sock, handlers)
	conn2 := runNextAgent(t, srv)
	if err := conn2.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete after restart: %v", err)
	}
	runWaitJoinTopic(t, srv, "marker")
	for _, name := range runJoinTopicNames(srv, 0) {
		if name == "team" {
			t.Fatal("the default topic was joined even though auto_join was off")
		}
	}
}

// TestRunRestoresTopicsAfterBrokerRestart checks that topics joined before a
// Broker restart are restored with their public declaration and description.
func TestRunRestoresTopicsAfterBrokerRestart(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	_, env := runPlainSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil

	handlers := peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitJoinTopic(t, srv, "team")

	res := callTool(t, h.cs, "join_topic", map[string]any{
		"name": "x", "public": true, "description": "d",
	})
	if res.IsError {
		t.Fatalf("join_topic x failed: %s", textContent(t, res))
	}

	srv.Stop()
	srv = peerstest.Start(t, sock, handlers)

	conn2 := runNextAgent(t, srv)
	if err := conn2.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete after restart: %v", err)
	}
	runWaitJoinTopic(t, srv, "team")
	req := runWaitJoinTopic(t, srv, "x")
	if !req.GetIsPublic() || req.GetDescription() != "d" {
		t.Errorf("restored x = {%q public=%v}, want public with description d", req.GetDescription(), req.GetIsPublic())
	}
}

// TestRunForgetsManualTopicsAcrossProcesses checks that a new process restores
// only the default topic and not one joined by hand.
func TestRunForgetsManualTopicsAcrossProcesses(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	_, env := runPlainSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil

	handlers := peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)

	first := startRunClient(t, opts)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitJoinTopic(t, srv, "team")
	res := callTool(t, first.cs, "join_topic", map[string]any{"name": "x"})
	if res.IsError {
		t.Fatalf("join_topic x failed: %s", textContent(t, res))
	}
	runWaitJoinTopic(t, srv, "x")

	first.cancel()
	if err := first.wait(t, eventTimeout); err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	second := startRunClient(t, opts)
	conn2 := runNextAgent(t, srv)
	skip := len(topicsJoinRequests(srv))
	if err := conn2.Complete("agent-2", "me2@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	restored := runWaitJoinTopicAfter(t, srv, "team", skip)
	if got := restored.GetAgentId(); got != "agent-2" {
		t.Fatalf("the restored team join was sent for %q, want agent-2", got)
	}

	res2 := callTool(t, second.cs, "join_topic", map[string]any{"name": "marker"})
	if res2.IsError {
		t.Fatalf("join_topic marker failed: %s", textContent(t, res2))
	}
	runWaitJoinTopic(t, srv, "marker")

	srv.Stop()
	srv = peerstest.Start(t, sock, handlers)
	conn3 := runNextAgent(t, srv)
	if err := conn3.Complete("agent-2", "me2@b", true); err != nil {
		t.Fatalf("Complete after restart: %v", err)
	}
	runWaitJoinTopic(t, srv, "marker")
	for _, name := range runJoinTopicNames(srv, 0) {
		if name == "x" {
			t.Fatalf("the second process restored the manually joined topic x")
		}
	}
}

// TestRunJoinsDefaultTopicFromProjectConfigSessionBound checks that a
// session-bound agent's first registration carries the working directory's
// default topics in its session report and sends no JoinTopic of its own.
func TestRunJoinsDefaultTopicFromProjectConfigSessionBound(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	f, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil

	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
	})
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	report := registrationOf(conn.First).GetSession()
	checkSessionReport(t, report, f, defaultSessionID(f), "")
	if got := report.GetDefaultTopics(); len(got) != 1 || got[0] != "team" {
		t.Fatalf("default topics = %v, want [team]", got)
	}
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)
	time.Sleep(100 * time.Millisecond)
	if names := runJoinTopicNames(srv, 0); len(names) != 0 {
		t.Fatalf("a session-bound agent sent JoinTopic for %v, want none", names)
	}
}

// TestRunNamelessLeaveUsesTheTopicsJoinedAtRegistrationSessionBound checks
// that a session-bound agent's nameless leave_topic leaves the default topic
// the fake Broker reports as joined.
func TestRunNamelessLeaveUsesTheTopicsJoinedAtRegistrationSessionBound(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	f, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil

	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{JoinedTopics: []string{"team"}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)
	if err := conn.SendSessionValue(sessionValueMsg(defaultSessionID(f), "api-worker", sessionTopicMsg("team", false, ""))); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	res := callTool(t, h.cs, "leave_topic", nil)
	if res.IsError {
		t.Fatalf("leave_topic without a name failed: %s", textContent(t, res))
	}
	req := waitLeaveTopicNamed(t, srv, "team")
	if req.GetAgentId() != "agent-1" {
		t.Errorf("LeaveTopic agent_id = %q, want agent-1", req.GetAgentId())
	}
	if names := runJoinTopicNames(srv, 0); len(names) != 0 {
		t.Fatalf("a session-bound agent sent JoinTopic for %v, want none", names)
	}
}

// TestRunDoesNotJoinWhenAutoJoinIsOffSessionBound checks that a session-bound
// agent reports the default topics whatever the completion's auto_join says,
// and none when the project file turns automatic joining off.
func TestRunDoesNotJoinWhenAutoJoinIsOffSessionBound(t *testing.T) {
	t.Run("broker auto_join off", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [team]\n")

		f, env := runSession(t, "API Worker", "idle")
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		opts.getwd = func() (string, error) { return dir, nil }
		opts.defaultTopics = nil
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		report := registrationOf(conn.First).GetSession()
		checkSessionReport(t, report, f, defaultSessionID(f), "")
		if got := report.GetDefaultTopics(); len(got) != 1 || got[0] != "team" {
			t.Fatalf("default topics = %v, want [team] whatever auto_join the completion carries", got)
		}
		if err := conn.Complete("agent-1", "me@b", false); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)
		time.Sleep(100 * time.Millisecond)
		if names := runJoinTopicNames(srv, 0); len(names) != 0 {
			t.Fatalf("a session-bound agent sent JoinTopic for %v, want none", names)
		}
	})

	t.Run("project auto_join off", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [team]\nauto_join: false\n")

		f, env := runSession(t, "API Worker", "idle")
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		opts.getwd = func() (string, error) { return dir, nil }
		opts.defaultTopics = nil
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		report := registrationOf(conn.First).GetSession()
		checkSessionReport(t, report, f, defaultSessionID(f), "")
		if got := report.GetDefaultTopics(); len(got) != 0 {
			t.Fatalf("default topics = %v, want none with auto_join off in the project file", got)
		}
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)
		time.Sleep(100 * time.Millisecond)
		if names := runJoinTopicNames(srv, 0); len(names) != 0 {
			t.Fatalf("a session-bound agent sent JoinTopic for %v, want none", names)
		}
	})
}

// TestRunRestoresTopicsAfterBrokerRestartSessionBound checks that after the
// fake Broker restarts, the session-bound agent's first Registration carries
// the last session value the fake sent as its memory.
func TestRunRestoresTopicsAfterBrokerRestartSessionBound(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	f, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil
	handlers := peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	sessionID := defaultSessionID(f)
	if report := registrationOf(conn.First).GetSession(); report.GetMemory() != nil {
		t.Fatalf("first registration memory = %v, want none", report.GetMemory())
	}
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	value := sessionValueMsg(sessionID, "api-worker",
		sessionTopicMsg("team", false, ""),
		sessionTopicMsg("x", true, "d"),
	)
	sendSessionValueAndWait(t, conn, f, sessionID, value)

	srv.Stop()
	srv = peerstest.Start(t, sock, handlers)
	conn2 := runNextAgent(t, srv)
	report := registrationOf(conn2.First).GetSession()
	checkSessionReport(t, report, f, sessionID, "")
	memory := report.GetMemory()
	if memory == nil {
		t.Fatal("first registration after the restart carries no memory")
	}
	if got := memory.GetSessionId(); got != sessionID {
		t.Errorf("memory session id = %q, want %q", got, sessionID)
	}
	if len(memory.GetTopics()) != 2 {
		t.Fatalf("memory topics = %v, want team and x", memory.GetTopics())
	}
	checkSessionTopic(t, memory.GetTopics()[0], "team", false, "")
	checkSessionTopic(t, memory.GetTopics()[1], "x", true, "d")

	if err := conn2.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete after restart: %v", err)
	}
	runWaitRegistered(t, h.cs)
	time.Sleep(100 * time.Millisecond)
	if names := runJoinTopicNames(srv, 0); len(names) != 0 {
		t.Fatalf("a session-bound agent sent JoinTopic for %v, want none", names)
	}
}

// TestRunForgetsManualTopicsAcrossProcessesSessionBound checks that a second
// MCP server process of the same session reports the same process and session
// id with no memory and sends no JoinTopic of its own.
func TestRunForgetsManualTopicsAcrossProcessesSessionBound(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")

	f, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil
	handlers := peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	first := startRunClient(t, opts)
	conn := runNextAgent(t, srv)
	sessionID := defaultSessionID(f)
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, first.cs)
	time.Sleep(100 * time.Millisecond)
	if names := runJoinTopicNames(srv, 0); len(names) != 0 {
		t.Fatalf("the first process sent JoinTopic for %v, want none", names)
	}
	res := callTool(t, first.cs, "join_topic", map[string]any{"name": "x"})
	if res.IsError {
		t.Fatalf("join_topic x failed: %s", textContent(t, res))
	}
	runWaitJoinTopic(t, srv, "x")

	first.cancel()
	if err := first.wait(t, eventTimeout); err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}

	second := startRunClient(t, opts)
	conn2 := runNextAgent(t, srv)
	report := registrationOf(conn2.First).GetSession()
	checkSessionReport(t, report, f, sessionID, "")
	if report.GetMemory() != nil {
		t.Fatalf("the second process's first Registration carries memory %v, want none", report.GetMemory())
	}
	skip := len(topicsJoinRequests(srv))
	if err := conn2.Complete("agent-2", "me2@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, second.cs)
	time.Sleep(100 * time.Millisecond)
	if names := joinNamesAfter(srv, skip); len(names) != 0 {
		t.Fatalf("the second process sent JoinTopic for %v, want none", names)
	}
}

// TestRunPeriodicScanReportsLostChanges checks that a periodic scan reports a
// changed name, status and session id when the registry watch events are lost,
// for a session-bound agent, and only the name and status reports for a plain
// agent whose record gained a start time and a session id.
func TestRunPeriodicScanReportsLostChanges(t *testing.T) {
	dropEvents := func(string, func(int)) (func(), error) { return func() {}, nil }

	t.Run("session-bound", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f, env := runSession(t, "API Worker", "idle")
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		opts.sessionWatch = sessionWatchOptions{
			retryInterval: 10 * time.Millisecond,
			install:       dropEvents,
			scanInterval:  20 * time.Millisecond,
		}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		sessionID := defaultSessionID(f)
		if err := conn.CompleteWithScanInterval("agent-1", "me@b", true, 15*time.Millisecond); err != nil {
			t.Fatalf("CompleteWithScanInterval: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.Rename("renamed")
		f.SetStatus("busy")
		f.SetSessionID(sessionID + "-next")

		var gotName, gotStatus, gotSession int
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for gotName == 0 || gotStatus == 0 || gotSession == 0 {
			up, err := conn.Recv(ctx)
			if err != nil {
				t.Fatalf("waiting for scan reports (name %d, status %d, session %d): %v", gotName, gotStatus, gotSession, err)
			}
			switch {
			case up.GetNameReport() != nil:
				gotName++
				if got := up.GetNameReport().GetName(); got != "renamed" {
					t.Errorf("name report = %q, want renamed", got)
				}
			case up.GetStatusReport() != nil:
				gotStatus++
				if got := up.GetStatusReport().GetStatus(); got != localpb.AgentStatus_AGENT_STATUS_BUSY {
					t.Errorf("status report = %v, want busy", got)
				}
			case up.GetSessionReport() != nil:
				gotSession++
				report := up.GetSessionReport()
				if got := report.GetSessionId(); got != sessionID+"-next" {
					t.Errorf("session report session id = %q, want %q", got, sessionID+"-next")
				}
				if got, want := report.GetPid(), uint32(f.PID()); got != want {
					t.Errorf("session report pid = %d, want %d", got, want)
				}
			default:
				t.Fatalf("unexpected frame after a scan: %v", up)
			}
		}
		waitNoAgentFrame(t, conn, 80*time.Millisecond)
	})

	t.Run("plain gains a start time", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f, env := runPlainSession(t, "API Worker", "idle")
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		opts.sessionWatch = sessionWatchOptions{
			retryInterval: 10 * time.Millisecond,
			install:       dropEvents,
			scanInterval:  20 * time.Millisecond,
		}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if !f.StartedAt().IsZero() {
			t.Fatalf("the plain session's record has a start time %v", f.StartedAt())
		}
		if err := conn.CompleteWithScanInterval("agent-1", "me@b", true, 15*time.Millisecond); err != nil {
			t.Fatalf("CompleteWithScanInterval: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.SetStartedAt(time.UnixMilli(1766200009000))
		f.Rename("renamed-plain")
		f.SetStatus("busy")
		f.SetSessionID("session-plain-next")

		var gotName, gotStatus int
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for gotName == 0 || gotStatus == 0 {
			up, err := conn.Recv(ctx)
			if err != nil {
				t.Fatalf("waiting for plain scan reports (name %d, status %d): %v", gotName, gotStatus, err)
			}
			switch {
			case up.GetNameReport() != nil:
				gotName++
				if got := up.GetNameReport().GetName(); got != "renamed-plain" {
					t.Errorf("name report = %q, want renamed-plain", got)
				}
			case up.GetStatusReport() != nil:
				gotStatus++
				if got := up.GetStatusReport().GetStatus(); got != localpb.AgentStatus_AGENT_STATUS_BUSY {
					t.Errorf("status report = %v, want busy", got)
				}
			default:
				t.Fatalf("a plain agent sent a frame other than name and status reports: %v", up)
			}
		}
		waitNoAgentFrame(t, conn, 80*time.Millisecond)
	})
}

// TestRunScanIntervalDefaultsTo30Seconds checks that a completion without a
// scan interval, or with one that is not positive, resets the periodic scan to
// 30 seconds after a completion that carried 5 seconds.
func TestRunScanIntervalDefaultsTo30Seconds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		complete func(*peerstest.AgentConn) error
	}{
		{
			name: "absent",
			complete: func(conn *peerstest.AgentConn) error {
				return conn.Complete("agent-1", "me@b", true)
			},
		},
		{
			name: "not positive",
			complete: func(conn *peerstest.AgentConn) error {
				return conn.CompleteWithScanInterval("agent-1", "me@b", true, -2*time.Second)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			_, env := runPlainSession(t, "API Worker", "idle")
			opts := runTestOptions(t, env)
			opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
			ticker := newFakeScanTicker()
			opts.sessionWatch = sessionWatchOptions{
				retryInterval: 10 * time.Millisecond,
				install:       func(string, func(int)) (func(), error) { return func() {}, nil },
				scanInterval:  7 * time.Second,
				newTicker:     func(time.Duration) scanTicker { return ticker },
			}
			srv := peerstest.Start(t, sock, peerstest.Handlers{
				ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
					return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
				},
			})
			h := startRunClient(t, opts)
			conn := runNextAgent(t, srv)
			if err := conn.CompleteWithScanInterval("agent-1", "me@b", true, 5*time.Second); err != nil {
				t.Fatalf("CompleteWithScanInterval: %v", err)
			}
			runWaitRegistered(t, h.cs)
			waitTickerResets(t, ticker, 1)
			if got := ticker.resetsCopy()[0]; got != 5*time.Second {
				t.Fatalf("first reset = %v, want 5s", got)
			}
			if err := tc.complete(conn); err != nil {
				t.Fatalf("second completion: %v", err)
			}
			waitTickerResets(t, ticker, 2)
			if got := ticker.resetsCopy()[1]; got != 30*time.Second {
				t.Fatalf("reset after a completion without a positive interval = %v, want 30s", got)
			}
		})
	}
}

// TestRunDefaultTopicsRetriedAtNextSessionCall checks that an unsettled
// default-topic result leaves the session report without default topics and is
// asked again at the next call of the SDK's Session callback.
func TestRunDefaultTopicsRetriedAtNextSessionCall(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	f, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	var calls atomic.Int32
	opts.defaultTopics = func(context.Context, string) adapter.DefaultTopicsResult {
		if calls.Add(1) == 1 {
			return adapter.DefaultTopicsResult{Settled: false}
		}
		return adapter.DefaultTopicsResult{Topics: []string{"later"}, Settled: true}
	}
	handlers := peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	report := registrationOf(conn.First).GetSession()
	checkSessionReport(t, report, f, defaultSessionID(f), "")
	if got := report.GetDefaultTopics(); len(got) != 0 {
		t.Fatalf("first registration default topics = %v, want none while the answer is unsettled", got)
	}
	if err := conn.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	srv.Stop()
	srv = peerstest.Start(t, sock, handlers)
	conn2 := runNextAgent(t, srv)
	report2 := registrationOf(conn2.First).GetSession()
	checkSessionReport(t, report2, f, defaultSessionID(f), "")
	if got := report2.GetDefaultTopics(); len(got) != 1 || got[0] != "later" {
		t.Fatalf("second registration default topics = %v, want [later]", got)
	}
	if got := calls.Load(); got != 2 {
		t.Errorf("default-topic lookups = %d, want 2", got)
	}
	if err := conn2.Complete("agent-1", "me@b", true); err != nil {
		t.Fatalf("Complete after restart: %v", err)
	}
	runWaitRegistered(t, h.cs)
	if names := runJoinTopicNames(srv, 0); len(names) != 0 {
		t.Fatalf("a session-bound agent sent JoinTopic for %v, want none", names)
	}
}

func waitNoAgentFrame(t *testing.T, conn *peerstest.AgentConn, d time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	for {
		up, err := conn.Recv(ctx)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return
			}
			t.Fatalf("waiting for no further frame: %v", err)
		}
		t.Fatalf("unexpected frame: %v", up)
	}
}

func waitTickerResets(t *testing.T, ticker *fakeScanTicker, n int) []time.Duration {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		if resets := ticker.resetsCopy(); len(resets) >= n {
			return resets
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %d ticker resets, want %d", len(ticker.resetsCopy()), n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitLeaveTopicNamed(t *testing.T, srv *peerstest.Server, name string) *localpb.LeaveTopicRequest {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		for _, call := range srv.Calls() {
			if call.Method != "LeaveTopic" {
				continue
			}
			req := call.Request.(*localpb.LeaveTopicRequest)
			if req.GetName() == name {
				return req
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no LeaveTopic for %q arrived", name)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestRunCancelClosesRegisterStream checks that cancelling ctx closes the
// registration stream before Run returns.
func TestRunCancelClosesRegisterStream(t *testing.T) {
	sock := peerstest.SocketPath(t)
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	h.cancel()
	if err := h.wait(t, eventTimeout); err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	select {
	case <-conn.Done():
	case <-time.After(eventTimeout):
		t.Fatalf("the RegisterAgent stream was still open after Run returned (%s)", eventTimeout)
	}
}

// TestRunInstallsNoSignalHandler checks that Run installs no signal handler,
// leaving that to cmd.
func TestRunInstallsNoSignalHandler(t *testing.T) {
	sock := socktest.Path(t, "missing.sock")
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	startRunClient(t, opts)

	if signal.Ignored(syscall.SIGTERM) {
		t.Error("SIGTERM is ignored while Run serves; cmd owns the signal handling")
	}

	fset := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("globbing the package sources: %v", err)
	}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok || ident.Name != "signal" {
				return true
			}
			if sel.Sel.Name == "Notify" || sel.Sel.Name == "NotifyContext" {
				t.Errorf("%s calls signal.%s; signal handling belongs to cmd", name, sel.Sel.Name)
			}
			return true
		})
	}
}

// TestRunSendsInjectedProtocolVersion checks that the injected local protocol
// version reaches Hello and a mismatch is reported.
func TestRunSendsInjectedProtocolVersion(t *testing.T) {
	sock := peerstest.SocketPath(t)
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.LocalProtocolVersion = 7

	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 1}, nil
		},
	})
	h := startRunClient(t, opts)

	deadline := time.Now().Add(eventTimeout)
	var text string
	for time.Now().Before(deadline) {
		res := callTool(t, h.cs, "list_agents", nil)
		text = textContent(t, res)
		if strings.Contains(text, "(code: version_mismatch)") {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !strings.Contains(text, "this MCP server speaks version 7") {
		t.Fatalf("list_agents error = %q, want both protocol versions", text)
	}
	if !strings.Contains(text, "(code: version_mismatch)") {
		t.Fatalf("list_agents error = %q, want code version_mismatch", text)
	}

	var hello *localpb.HelloRequest
	for _, call := range srv.Calls() {
		if call.Method == "Hello" {
			hello = call.Request.(*localpb.HelloRequest)
		}
	}
	if hello == nil {
		t.Fatal("the Broker never received Hello")
	}
	if hello.GetProtocolVersion() != 7 {
		t.Fatalf("Hello protocol_version = %d, want 7", hello.GetProtocolVersion())
	}
}

// TestRunReportsNoBroker checks that the no-Broker tool error lists the startup
// methods and the process keeps running.
func TestRunReportsNoBroker(t *testing.T) {
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	h := startRunClient(t, opts)

	deadline := time.Now().Add(eventTimeout)
	var text string
	for time.Now().Before(deadline) {
		res := callTool(t, h.cs, "list_agents", nil)
		text = textContent(t, res)
		if strings.Contains(text, "no Broker is available") {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	for _, want := range []string{"no Broker is available", "ask the administrator", "peers-broker install", "peers-broker run", "code 6", "(code: internal)"} {
		if !strings.Contains(text, want) {
			t.Fatalf("list_agents error = %q, want it to contain %q", text, want)
		}
	}
	if h.finished() {
		t.Fatalf("Run returned after reporting no Broker: %v", h.errValue())
	}
}

// embeddedDialerTo returns an EmbeddedDial backed by the fake Local service at
// path.
func embeddedDialerTo(path string) func(context.Context) (net.Conn, error) {
	return func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", path)
	}
}

// runWaitToolError calls tool until its error text contains want.
func runWaitToolError(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any, want string) *mcp.CallToolResult {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		res := callTool(t, cs, tool, args)
		if res.IsError && strings.Contains(textContent(t, res), want) {
			return res
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never reported %q: %s", tool, want, textContent(t, res))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestRunEmbeddedHandshakeWhileTheDialerBlocks checks that the MCP handshake and
// tools/list complete while the embedded Broker is still starting, and that a
// tool call then reports the still-starting text.
func TestRunEmbeddedHandshakeWhileTheDialerBlocks(t *testing.T) {
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	release := make(chan struct{})
	opts.EmbeddedDial = func(ctx context.Context) (net.Conn, error) {
		select {
		case <-release:
			return nil, errors.New("released")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	h := startRunClient(t, opts)

	if got := len(listTools(t, h.cs)); got != 17 {
		t.Fatalf("ListTools returned %d tools, want 17", got)
	}

	res := callTool(t, h.cs, "get_config", map[string]any{})
	if !res.IsError {
		t.Fatal("get_config succeeded while the embedded Broker was still starting")
	}
	text := textContent(t, res)
	for _, want := range []string{"get_config failed:", "the embedded Broker is still starting; retry shortly", "(code: internal)"} {
		if !strings.Contains(text, want) {
			t.Fatalf("get_config error = %q, want it to contain %q", text, want)
		}
	}
	close(release)
}

// TestRunEmbeddedStartupFailure checks that a failed embedded startup reaches
// both a tool that needs the agent identity and one that does not, that no
// registration completes, and that the runtime keeps retrying the same failure.
func TestRunEmbeddedStartupFailure(t *testing.T) {
	const cause = "the persistence directory is in use"
	const want = "the embedded Broker did not start: " + cause

	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	var dials atomic.Int32
	opts.EmbeddedDial = func(context.Context) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New(cause)
	}
	h := startRunClient(t, opts)

	res := runWaitToolError(t, h.cs, "list_agents", nil, want)
	if !strings.Contains(textContent(t, res), "(code: internal)") {
		t.Fatalf("list_agents error = %q, want code internal", textContent(t, res))
	}
	res = callTool(t, h.cs, "get_config", map[string]any{})
	if !res.IsError || !strings.Contains(textContent(t, res), want) || !strings.Contains(textContent(t, res), "(code: internal)") {
		t.Fatalf("get_config error = %q, want %q with code internal", textContent(t, res), want)
	}

	before := dials.Load()
	deadline := time.Now().Add(eventTimeout)
	for dials.Load() <= before {
		if time.Now().After(deadline) {
			t.Fatal("the adapter runtime stopped retrying the embedded connection")
		}
		time.Sleep(2 * time.Millisecond)
	}
	res = runWaitToolError(t, h.cs, "list_agents", nil, want)
	if !strings.Contains(textContent(t, res), "(code: internal)") {
		t.Fatalf("list_agents retry error = %q, want the same failure", textContent(t, res))
	}
	if h.finished() {
		t.Fatalf("Run returned after the embedded startup failed: %v", h.errValue())
	}
}

// TestRunEmbeddedReachesTheFakeBroker checks that a dialer that reaches a fake
// Broker registers the session and serves tools without any selection.
func TestRunEmbeddedReachesTheFakeBroker(t *testing.T) {
	path := peerstest.SocketPath(t)
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = nil
	opts.EmbeddedDial = embeddedDialerTo(path)

	srv := peerstest.Start(t, path, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
		ListBrokers: peerstest.ListBrokersAnswer(),
	})
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)
	if res := callTool(t, h.cs, "list_brokers", nil); res.IsError {
		t.Fatalf("list_brokers failed on the embedded Broker: %s", textContent(t, res))
	}
	if res := callTool(t, h.cs, "list_agents", nil); res.IsError {
		t.Fatalf("list_agents failed on the embedded Broker: %s", textContent(t, res))
	}
}

// TestRunEmbeddedUpdateHintNamesNoSudo checks that the update hint on an
// embedded target names peers update without sudo.
func TestRunEmbeddedUpdateHintNamesNoSudo(t *testing.T) {
	path := peerstest.SocketPath(t)
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.Version = "0.1.0"
	opts.target = nil
	opts.EmbeddedDial = embeddedDialerTo(path)

	srv := peerstest.Start(t, path, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
		UpdateStatus: func(context.Context, *localpb.UpdateStatusRequest) (*localpb.UpdateStatusResponse, error) {
			return &localpb.UpdateStatusResponse{CurrentVersion: "0.1.0", AvailableVersion: "0.1.1"}, nil
		},
	})
	h := startRunClient(t, opts)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "me@b", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	// The hint is appended to the first tool call that follows its query, error
	// result included, so look for it in every call until it appears.
	deadline := time.Now().Add(eventTimeout)
	for {
		res := callTool(t, h.cs, "list_agents", nil)
		for _, text := range contentTexts(res) {
			if strings.Contains(text, "peers 0.1.1 is available") {
				if strings.Contains(text, "sudo") {
					t.Fatalf("update hint = %q, want no sudo on an embedded Broker", text)
				}
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no update hint reached a tool result")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestRunEmbeddedInstructionsAndRelaySentence checks that Run wires EmbeddedDial
// into the session's usage instructions and the pairing-key refusal.
func TestRunEmbeddedInstructionsAndRelaySentence(t *testing.T) {
	const description = "this embedded Broker holds no relay registration, so the other Broker cannot reach it"
	refuse := func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
		return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			Message: description,
		})
	}

	t.Run("embedded", func(t *testing.T) {
		path := peerstest.SocketPath(t)
		_, env := runSession(t, "API Worker", "idle")
		opts := runTestOptions(t, env)
		opts.target = nil
		opts.EmbeddedDial = embeddedDialerTo(path)
		peerstest.Start(t, path, peerstest.Handlers{CreatePairingKey: refuse})
		h := startRunClient(t, opts)

		if got := h.cs.InitializeResult().Instructions; got != instructionsFor(claudeCodeSpec, true) {
			t.Fatalf("Instructions = %q, want the embedded instructions", got)
		}
		text := textContent(t, callTool(t, h.cs, "create_pairing_key", map[string]any{}))
		if want := textPairingNotListen + " " + textPairingRelayEmbedded; !strings.HasSuffix(text, want) {
			t.Fatalf("create_pairing_key error = %q, want it to end with %q", text, want)
		}
		if strings.Contains(text, "..") {
			t.Fatalf("create_pairing_key error = %q, must not contain a doubled period", text)
		}
	})

	t.Run("not embedded", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		_, env := runSession(t, "API Worker", "idle")
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		peerstest.Start(t, sock, peerstest.Handlers{CreatePairingKey: refuse})
		h := startRunClient(t, opts)

		if got := h.cs.InitializeResult().Instructions; got != instructions {
			t.Fatalf("Instructions = %q, want the base instructions", got)
		}
		text := textContent(t, callTool(t, h.cs, "create_pairing_key", map[string]any{}))
		if strings.Contains(text, textPairingRelayEmbedded) {
			t.Fatalf("create_pairing_key error = %q, want no --relay sentence", text)
		}
	})
}

// TestRunRejectsUnknownAgentType checks that Run returns an error for an
// --agent-type value without a spec, before the MCP handshake.
func TestRunRejectsUnknownAgentType(t *testing.T) {
	err := Run(context.Background(), Options{AgentType: "gemini"})
	if err == nil {
		t.Fatal("Run accepted an unknown agent type")
	}
	if !strings.Contains(err.Error(), "gemini") {
		t.Fatalf("error = %q, want it to name the value", err)
	}
}

// TestRunRejectsEmptyAgentType checks that Run rejects the zero Options, so a
// caller cannot get claude-code by leaving the agent type empty.
func TestRunRejectsEmptyAgentType(t *testing.T) {
	err := Run(context.Background(), Options{})
	if err == nil {
		t.Fatal("Run accepted an empty agent type")
	}
	if !strings.Contains(err.Error(), "agent type") {
		t.Fatalf("error = %q, want it to name the agent type", err)
	}
}

// TestEnvOnceReturnsFirstValue checks that envOnce reads each name once and
// keeps the first value after the underlying reader changes.
func TestEnvOnceReturnsFirstValue(t *testing.T) {
	value := "first"
	getenv := envOnce(func(string) string { return value })
	if got := getenv("PEERS_TEST_KEY"); got != "first" {
		t.Fatalf("first read = %q, want first", got)
	}
	value = "second"
	if got := getenv("PEERS_TEST_KEY"); got != "first" {
		t.Fatalf("second read = %q, want the first value", got)
	}
	if got := getenv("PEERS_TEST_OTHER"); got != "second" {
		t.Fatalf("new key = %q, want the current value", got)
	}
}
