package harness

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/node"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// testWaitBound is the fallback bound for one control-protocol call the
// harness makes to a test process; a test may lower it before starting a
// session.
var testWaitBound = EventTimeout

// sessionStartBound bounds starting a session: launching the MCP server
// process and completing the initialize handshake. The 30 seconds is the
// startup allowance for Claude Code, the same bound node.StartSession applies
// to the handshake, not the short bound of a test wait.
const sessionStartBound = 30 * time.Second

// oracleBound bounds each OracleClient call made outside a consistency window;
// the local socket answers at once, so it only decides how long a call that
// never answers takes to fail.
const oracleBound = EventTimeout

// sessionCallBound bounds one MCP tool call; it is larger than the default
// send request_timeout of 20 seconds so a send that is waiting for its own
// deadline still returns its error result.
const sessionCallBound = 60 * time.Second

// These mirror unexported product handler bounds in internal/mcpserver;
// TestMirroredProductTimersMatch fails when a mirror drifts from the product.
const (
	handlerRPCTimeoutMirror       = 10 * time.Second
	sendMessageRPCTimeoutMirror   = 30 * time.Second
	connectBrokerRPCTimeoutMirror = 50 * time.Second
	topicRPCTimeoutMirror         = 10 * time.Second
	updateHintTimeoutMirror       = 3 * time.Second
	fileTransferRPCTimeoutMirror  = 30 * time.Second
	listTransfersRPCTimeoutMirror = 10 * time.Second
)

// pollBoundMargin covers one MCP round trip and the PollInterval (50ms), so a
// call that answers close to its handler bound is not cut off by scheduling
// noise.
const pollBoundMargin = time.Second

// These bound one MCP tool call made from inside a test wait: the tool's
// handler bound plus the update hint that runs inside the same tools/call, plus
// one margin. A call that reaches its own poll bound is a stall and fails the
// window.
const (
	// HandlerRPCPollBound bounds one call of a tool whose handler makes one
	// Broker RPC bounded at handlerRPCTimeout.
	HandlerRPCPollBound = handlerRPCTimeoutMirror + updateHintTimeoutMirror + pollBoundMargin
	// ListAgentsPollBound bounds one list_agents call, whose handler makes one
	// Broker RPC bounded at handlerRPCTimeout.
	ListAgentsPollBound = handlerRPCTimeoutMirror + updateHintTimeoutMirror + pollBoundMargin
	// SendMessagePollBound bounds one send_message call.
	SendMessagePollBound = sendMessageRPCTimeoutMirror + updateHintTimeoutMirror + pollBoundMargin
	// ConnectBrokerPollBound bounds one connect_broker call.
	ConnectBrokerPollBound = connectBrokerRPCTimeoutMirror + updateHintTimeoutMirror + pollBoundMargin
	// TopicCallPollBound bounds one topic tool call: the handler may spend
	// topicRPCTimeout before the update hint runs.
	TopicCallPollBound = topicRPCTimeoutMirror + updateHintTimeoutMirror + pollBoundMargin
)

// ListAgentsRPCTimeout is the handler bound of one list_agents Broker RPC. A
// stalled list_agents call ends here, so a test that measures the stall can
// assert the call ran at least this long.
const ListAgentsRPCTimeout = handlerRPCTimeoutMirror

// ToolCallPollBound is the fallback for a call that no product handler bounds;
// ToolPollBound never returns it for a known tool. It is short because the
// local socket answers from memory, so a call that needs longer is not
// answering.
const ToolCallPollBound = 7 * time.Second

// ToolPollBound returns the single-call bound for one MCP tool made from inside
// a test wait. A name that is not a known tool returns ToolCallPollBound.
func ToolPollBound(tool string) time.Duration {
	switch tool {
	case "list_agents":
		return ListAgentsPollBound
	case "send_message":
		return SendMessagePollBound
	case "connect_broker":
		return ConnectBrokerPollBound
	case "list_topics", "join_topic", "leave_topic":
		return TopicCallPollBound
	case "get_config", "set_config", "set_broker_online", "list_brokers", "disconnect_broker", "create_pairing_key":
		return HandlerRPCPollBound
	case "send_file", "accept_file", "decline_file", "cancel_transfer":
		return fileTransferRPCTimeoutMirror + updateHintTimeoutMirror + pollBoundMargin
	case "list_transfers":
		return listTransfersRPCTimeoutMirror + updateHintTimeoutMirror + pollBoundMargin
	}
	return ToolCallPollBound
}

// ToolWaitBound returns the shortest total bound a wait that polls tool should
// use: two poll bounds, so one stalled call leaves a second poll to observe the
// state the first could not. A shorter wait still makes the call at its full
// poll bound, so a stalled call can outlast the wait by up to one poll bound.
func ToolWaitBound(tool string) time.Duration {
	return 2 * ToolPollBound(tool)
}

// ToolCallWaitBound is ToolWaitBound for a call with no product handler bound.
const ToolCallWaitBound = 2 * ToolCallPollBound

// ListAgentsWaitBound is ToolWaitBound for list_agents.
const ListAgentsWaitBound = 2 * ListAgentsPollBound

// TopicCallWaitBound is ToolWaitBound for a wait that polls a topic tool.
const TopicCallWaitBound = 2 * TopicCallPollBound

// LocalOptions configures a node that runs its processes directly on the
// machine running the tests.
type LocalOptions struct {
	// Name names the node in logs and artifact file names.
	Name string

	// Binary runs instead of the working tree's binary, for a node on a
	// release. Empty builds the working tree.
	Binary string

	// Release names the peers release Binary runs, which selects the session
	// arguments that release knows. Empty takes the release recorded for a
	// Binary built by ReleaseBinary, and otherwise means the working tree.
	// A Release with an empty Binary runs nothing from a release; it only
	// selects the session arguments.
	Release string
}

// SessionSpec describes one simulated Claude Code session. It is the node
// library's specification, exposed under the harness name so the container
// backend accepts the same type.
type SessionSpec = node.SessionSpec

// OpencodeSpec describes how a session works as an opencode session.
type OpencodeSpec = node.OpencodeSpec

// BaseEnv is the complete environment of every child process a node starts.
type BaseEnv = node.BaseEnv

// BrokerSpec configures the Broker started by Node.StartBroker.
type BrokerSpec struct {
	// Path overrides the peers binary the Broker runs; empty uses the node's
	// binary. It lets one node start another build on its own data directory.
	Path string

	// Args follow the run words on the command line, for example
	// []string{"--listen", "127.0.0.1:41234"}; nil starts it without arguments.
	Args []string

	// Release names the peers release Path runs, which selects the run words a
	// release before the program names takes. Empty means the working tree.
	Release string

	// ConfigYAML replaces the account's configuration file before the Broker
	// starts when it is non-empty. An empty value leaves the file alone.
	ConfigYAML string

	// RelaysYAML replaces the account's relays.yaml before the Broker starts
	// when it is non-empty. An empty value leaves the file alone.
	RelaysYAML string

	// Env adds to or overrides the node's base environment, for example
	// {"PEERS_TEST_CLOCK_FILE": path}. A value of "" removes the key.
	Env map[string]string

	// Bound bounds the readiness wait. Zero means 13s, the ten-second readiness
	// allowance plus three seconds.
	Bound time.Duration
}

// BrokerStart is the node library's start result: fields Running, PID,
// ExitCode and StderrLast.
type BrokerStart = node.StartResult

// ExecResult is the outcome of Node.Exec.
type ExecResult struct {
	// ExitCode is the command's exit status.
	ExitCode int
	// Stdout and Stderr are the command's output.
	Stdout, Stderr string
}

// ProgramSpec describes one long-lived program started by Node.StartProgram.
type ProgramSpec struct {
	// Path is the program to run.
	Path string
	// Args are its arguments.
	Args []string
	// Env adds to or overrides the node's base environment.
	Env map[string]string
	// Workdir is the working directory; empty uses the node account's home.
	Workdir string
}

// OracleClient reads Broker state over the local socket, without an Agent
// identity. Product errors (a gRPC status carrying an ErrorDetail) are
// returned in the second value; infrastructure errors fail the test.
type OracleClient struct {
	oracle *node.Oracle
	// remote carries the five RPCs to a node agent when the Broker runs in a
	// container; oracle is nil then.
	remote oracleRemote
}

// Hello calls Local.Hello on the Broker.
func (o *OracleClient) Hello(t testing.TB) *localpb.HelloResponse {
	t.Helper()
	if o.remote != nil {
		return o.remote.hello(t)
	}
	ctx, cancel := context.WithTimeout(context.Background(), oracleBound)
	defer cancel()
	resp, err := o.oracle.Hello(ctx)
	if err != nil {
		t.Fatalf("harness: calling Local.Hello: %v", err)
		return nil
	}
	return resp
}

// ListBrokers returns the Brokers known to this Broker.
func (o *OracleClient) ListBrokers(t testing.TB) (*localpb.ListBrokersResponse, *localpb.ErrorDetail) {
	t.Helper()
	if o.remote != nil {
		return o.remote.listBrokers(t)
	}
	ctx, cancel := context.WithTimeout(context.Background(), oracleBound)
	defer cancel()
	resp, err := o.oracle.ListBrokers(ctx)
	if detail := node.ErrorDetailOf(err); detail != nil {
		return nil, detail
	}
	if err != nil {
		t.Fatalf("harness: calling Local.ListBrokers: %v", err)
		return nil, nil
	}
	return resp, nil
}

// ListTopics returns the topics of the agent named by agentID and the public
// topics it has not joined. It reads the local interface directly, so only the
// local backend supports it; a container node cannot carry the agent id
// through its control request.
func (o *OracleClient) ListTopics(t testing.TB, agentID string) (*localpb.ListTopicsResponse, *localpb.ErrorDetail) {
	t.Helper()
	if o.remote != nil {
		t.Fatalf("harness: ListTopics is not available through a container node")
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), oracleBound)
	defer cancel()
	resp, err := o.oracle.ListTopics(ctx, agentID)
	if detail := node.ErrorDetailOf(err); detail != nil {
		return nil, detail
	}
	if err != nil {
		t.Fatalf("harness: calling Local.ListTopics: %v", err)
		return nil, nil
	}
	return resp, nil
}

// ListBrokersWithin is ListBrokers for a consistency window. callBound bounds
// one call; zero means oracleBound. A call that reaches its bound returns a
// stall-marked error, which ends the window; a transport error is returned as
// err so the window can retry it as an inconclusive sample. Every call runs its
// bound in full and is not shortened when the window has less time left.
func (o *OracleClient) ListBrokersWithin(t testing.TB, deadline time.Time, callBound time.Duration) (*localpb.ListBrokersResponse, *localpb.ErrorDetail, error) {
	t.Helper()
	if o.remote != nil {
		resp, detail := o.remote.listBrokers(t)
		return resp, detail, nil
	}
	if !time.Now().Before(deadline) {
		return nil, nil, fmt.Errorf("harness: Local.ListBrokers: no time left in the wait")
	}
	if callBound <= 0 {
		callBound = oracleBound
	}
	ctx, cancel := context.WithTimeout(context.Background(), callBound)
	defer cancel()
	resp, err := o.oracle.ListBrokers(ctx)
	if err != nil {
		if isCallTimeout(err) {
			return nil, nil, StallError(callBound, err)
		}
		return nil, nil, err
	}
	return resp, nil, nil
}

// Status returns the Broker's status.
func (o *OracleClient) Status(t testing.TB) (*localpb.StatusResponse, *localpb.ErrorDetail) {
	t.Helper()
	if o.remote != nil {
		return o.remote.status(t)
	}
	ctx, cancel := context.WithTimeout(context.Background(), oracleBound)
	defer cancel()
	resp, err := o.oracle.Status(ctx)
	if detail := node.ErrorDetailOf(err); detail != nil {
		return nil, detail
	}
	if err != nil {
		t.Fatalf("harness: calling Local.Status: %v", err)
		return nil, nil
	}
	return resp, nil
}

// StatusRaw is Status but returns a transport error or a product error's text
// instead of failing the test.
func (o *OracleClient) StatusRaw(t testing.TB) (*localpb.StatusResponse, error) {
	t.Helper()
	if o.remote != nil {
		return o.remote.statusRaw(t)
	}
	ctx, cancel := context.WithTimeout(context.Background(), oracleBound)
	defer cancel()
	resp, err := o.oracle.Status(ctx)
	if detail := node.ErrorDetailOf(err); detail != nil {
		return nil, errors.New(detail.GetMessage())
	}
	return resp, err
}

// EventuallyStatus polls Status until want accepts an answer or bound elapses,
// retrying an error as a state, and returns the accepted answer. A bound shorter
// than ToolCallWaitBound is raised to it. want reports success and a state for
// the failure message.
func (o *OracleClient) EventuallyStatus(t testing.TB, bound time.Duration, what string, want func(*localpb.StatusResponse) (bool, string)) *localpb.StatusResponse {
	t.Helper()
	bound = effectiveWaitBound(bound)
	var got *localpb.StatusResponse
	Eventually(t, bound, what, func() (bool, string) {
		resp, err := o.StatusRaw(t)
		if err != nil {
			return false, err.Error()
		}
		got = resp
		return want(resp)
	})
	return got
}

// GetConfig returns the configuration entry for key, or every entry when key
// is empty.
func (o *OracleClient) GetConfig(t testing.TB, key string) (*localpb.GetConfigResponse, *localpb.ErrorDetail) {
	t.Helper()
	if o.remote != nil {
		return o.remote.getConfig(t, key)
	}
	ctx, cancel := context.WithTimeout(context.Background(), oracleBound)
	defer cancel()
	resp, err := o.oracle.GetConfig(ctx, key)
	if detail := node.ErrorDetailOf(err); detail != nil {
		return nil, detail
	}
	if err != nil {
		t.Fatalf("harness: calling Local.GetConfig: %v", err)
		return nil, nil
	}
	return resp, nil
}

// GetConfigRaw is GetConfig but returns a transport error instead of failing
// the test; a caller uses it to observe a Broker that is down and then wait for
// the same client to reconnect.
func (o *OracleClient) GetConfigRaw(key string) (*localpb.GetConfigResponse, error) {
	if o.remote != nil {
		// No raw variant crosses the node agent.
		return nil, fmt.Errorf("GetConfigRaw is not available for a container node")
	}
	ctx, cancel := context.WithTimeout(context.Background(), oracleBound)
	defer cancel()
	return o.oracle.GetConfig(ctx, key)
}

// Audit reads the audit stream to its end and returns the events in the order
// the Broker sent them. A zero since does not set AuditRequest.since; a zero
// limit does not bound the answer.
func (o *OracleClient) Audit(t testing.TB, since time.Time, limit uint32) ([]*localpb.AuditEvent, *localpb.ErrorDetail) {
	t.Helper()
	if o.remote != nil {
		return o.remote.audit(t, since, limit)
	}
	ctx, cancel := context.WithTimeout(context.Background(), oracleBound)
	defer cancel()
	req := &localpb.AuditRequest{Limit: limit}
	if !since.IsZero() {
		req.Since = timestamppb.New(since)
	}
	events, err := o.oracle.Audit(ctx, req)
	if detail := node.ErrorDetailOf(err); detail != nil {
		return nil, detail
	}
	if err != nil {
		t.Fatalf("harness: calling Local.Audit: %v", err)
		return nil, nil
	}
	return events, nil
}

func (o *OracleClient) close() {
	if o.remote != nil {
		o.remote.close()
		return
	}
	if o.oracle != nil {
		_ = o.oracle.Close()
	}
}

type backend interface {
	startBroker(t testing.TB, spec BrokerSpec) BrokerStart
	stopBroker(t testing.TB, sig syscall.Signal) int
	releaseBroker(t testing.TB)
	brokerPID(t testing.TB) int
	brokerLog(t testing.TB) []byte
	startSession(t testing.TB, spec SessionSpec) *Session
	tryStartSession(spec SessionSpec) (*Session, error)
	startChat(t testing.TB, spec ChatSpec) *Chat
	startProgram(t testing.TB, spec ProgramSpec) *Chat
	startTestAdapter(t testing.TB) *TestAdapter
	exec(t testing.TB, argv []string, env map[string]string) ExecResult
	execProgram(t testing.TB, argv []string, program string, env map[string]string) ExecResult
	execWithin(t testing.TB, argv []string, env map[string]string, timeout time.Duration) ExecResult
	binaryPath() string
	terminalRun(t testing.TB, spec TerminalRunSpec) TerminalRunResult
	oracle() *OracleClient
	freeAddr(t testing.TB) string
	accountHome() string
	writeConfig(t testing.TB, yaml string)
	readConfig(t testing.TB) []byte
	writeRelays(t testing.TB, yaml string)
	readRelays(t testing.TB) []byte
	readFile(t testing.TB, path string) []byte
	writeFile(t testing.TB, path string, data []byte, mode uint32)
	workspace(t testing.TB, kind, origin, projectYAML string) string
}

// binaryPath returns override when set, otherwise the node's binary.
func binaryPath(nodeBinary, override string) string {
	if override != "" {
		return override
	}
	return nodeBinary
}

// binaryPath returns the path of the peers binary on the node.
func (n *Node) binaryPath() string { return n.impl.binaryPath() }

// Node is one host in a scenario. Every method reports infrastructure errors
// with t.Fatalf.
type Node struct {
	impl backend
}

// StartBroker starts a Broker on the node and waits until it is ready.
func (n *Node) StartBroker(t testing.TB, spec BrokerSpec) BrokerStart {
	t.Helper()
	return n.impl.startBroker(t, spec)
}

// StopBroker sends sig to the current Broker, waits for it to exit and returns
// its exit code.
func (n *Node) StopBroker(t testing.TB, sig syscall.Signal) int {
	t.Helper()
	return n.impl.stopBroker(t, sig)
}

// ReleaseBroker stops the Broker the node started when one still runs and waits
// until the account lock is free.
func (n *Node) ReleaseBroker(t testing.TB) {
	t.Helper()
	n.impl.releaseBroker(t)
}

// BrokerPID returns the process id of the running Broker.
func (n *Node) BrokerPID(t testing.TB) int {
	t.Helper()
	return n.impl.brokerPID(t)
}

// BrokerLog returns the log of the most recently started Broker.
func (n *Node) BrokerLog(t testing.TB) []byte {
	t.Helper()
	return n.impl.brokerLog(t)
}

// StartSession starts one simulated Claude Code session on the node.
func (n *Node) StartSession(t testing.TB, spec SessionSpec) *Session {
	t.Helper()
	return n.impl.startSession(t, spec)
}

// StartProgram starts a long-lived program on a host-local node and returns the
// line-driven handle StartChat provides. A container node does not support it.
// The process is ended at test cleanup when the test does not wait for it.
func (n *Node) StartProgram(t testing.TB, spec ProgramSpec) *Chat {
	t.Helper()
	c := n.impl.startProgram(t, spec)
	t.Cleanup(c.cleanup)
	return c
}

// TryStartSession starts one simulated Claude Code session and returns the
// error instead of failing the test. Use it from another goroutine and report
// the error on the test goroutine.
func (n *Node) TryStartSession(spec SessionSpec) (*Session, error) {
	return n.impl.tryStartSession(spec)
}

// StartTestAdapter starts a test adapter aimed at the node's Broker socket;
// the test's cleanup stops it.
func (n *Node) StartTestAdapter(t testing.TB) *TestAdapter {
	t.Helper()
	return n.impl.startTestAdapter(t)
}

// Exec runs argv once as the node's account and returns its output and exit
// code.
func (n *Node) Exec(t testing.TB, argv []string, env map[string]string) ExecResult {
	t.Helper()
	return n.impl.exec(t, argv, env)
}

// ExecProgram is Exec with the command's argv[0] replaced by program, so the
// binary at argv[0] runs under a program name.
func (n *Node) ExecProgram(t testing.TB, argv []string, program string, env map[string]string) ExecResult {
	t.Helper()
	return n.impl.execProgram(t, argv, program, env)
}

// ExecTimeout is Exec with an upper bound on the command. A command that does
// not finish fails the test instead of hanging it.
func (n *Node) ExecTimeout(t testing.TB, argv []string, env map[string]string, timeout time.Duration) ExecResult {
	t.Helper()
	return n.impl.execWithin(t, argv, env, timeout)
}

// TerminalRunSpec describes one peers command run on a pseudo-terminal.
type TerminalRunSpec struct {
	// Args follow the peers binary on the command line.
	Args []string
	// Prompt, when non-empty, is waited for in standard error before Lines.
	Prompt string
	// Lines are written to the terminal's input before the input is closed.
	Lines []string
	// Workdir is the working directory; empty uses the account home.
	Workdir string
	// Env adds to or overrides the node's base environment.
	Env map[string]string
	// Timeout bounds the run; zero uses EventTimeout.
	Timeout time.Duration
}

// TerminalRunResult is the terminal's output and the command's exit code.
type TerminalRunResult struct {
	// ExitCode is the command's exit code; -1 when a signal ended it.
	ExitCode int
	// Output is every line the terminal showed.
	Output string
	// Stderr is the command's standard error, separate from the terminal.
	Stderr string
}

// TerminalRun runs one peers command on a pseudo-terminal as the node's
// account, writes spec.Lines to its input, closes the input, and waits for it
// to exit.
func (n *Node) TerminalRun(t testing.TB, spec TerminalRunSpec) TerminalRunResult {
	t.Helper()
	return n.impl.terminalRun(t, spec)
}

// Oracle returns a client for the local socket of the node's Broker.
func (n *Node) Oracle() *OracleClient {
	return n.impl.oracle()
}

// FreeAddr reserves an unused loopback address and returns it as
// 127.0.0.1:<port>.
func (n *Node) FreeAddr(t testing.TB) string {
	t.Helper()
	return n.impl.freeAddr(t)
}

// AccountHome returns the node account's home directory.
func (n *Node) AccountHome() string {
	return n.impl.accountHome()
}

// WriteConfig replaces the account's configuration file with yaml.
func (n *Node) WriteConfig(t testing.TB, yaml string) {
	t.Helper()
	n.impl.writeConfig(t, yaml)
}

// ReadConfig returns the raw bytes of the account's configuration file, or nil
// when the file does not exist.
func (n *Node) ReadConfig(t testing.TB) []byte {
	t.Helper()
	return n.impl.readConfig(t)
}

// WriteRelays replaces the account's relays.yaml with yaml.
func (n *Node) WriteRelays(t testing.TB, yaml string) {
	t.Helper()
	n.impl.writeRelays(t, yaml)
}

// ReadRelays returns the raw bytes of the account's relays.yaml, or nil when
// the file does not exist.
func (n *Node) ReadRelays(t testing.TB) []byte {
	t.Helper()
	return n.impl.readRelays(t)
}

// ReadFile returns the contents of path as the node's account reads it.
func (n *Node) ReadFile(t testing.TB, path string) []byte {
	t.Helper()
	return n.impl.readFile(t, path)
}

// WriteFile writes data at path as the node's account with mode.
func (n *Node) WriteFile(t testing.TB, path string, data []byte, mode uint32) {
	t.Helper()
	n.impl.writeFile(t, path, data, mode)
}

// Workspace creates a workspace on the node and returns its path. kind is
// "plain", "git" or "project"; origin is the git remote that git and project
// workspaces use; projectYAML is the project configuration file content a
// project workspace writes.
func (n *Node) Workspace(t testing.TB, kind, origin, projectYAML string) string {
	t.Helper()
	return n.impl.workspace(t, kind, origin, projectYAML)
}

// callErrWithin is the single place that names the session and the tool in a
// failed call, so a reported error carries that prefix once. armStall arms the
// stall watchdog, which only a call whose stall already fails the test sets.
// dumpDeadline bounds the watchdog's diagnostic dump, so it can wait as long as
// the sample window allows; a zero deadline uses the backend's own bound.
type sessionBackend interface {
	callErrWithin(bound time.Duration, dumpDeadline time.Time, opencodeSession, tool string, args map[string]any, armStall bool) (Result, error)
	mcpLogTail(lines int) (string, bool)
	mcpStack(t testing.TB) string
	logBrokerStack(t testing.TB) string
	tools(t testing.TB) []node.ToolInfo
	stopMCP(t testing.TB, sig syscall.Signal) int
	restartMCP(t testing.TB)
	startExtraMCP(t testing.TB)
	inboxConnections(t testing.TB) int
	fake() FakeSession
	takeFakeErrors(t testing.TB) []error
	end() error
}

// Session is one simulated Claude Code session.
type Session struct {
	name string
	impl sessionBackend

	mu    sync.Mutex
	ended bool

	// pollLogOnce makes the first failed poll call of this session also log the
	// MCP server's standard error; later failures add only their own line.
	pollLogOnce sync.Once
}

// Call invokes a tool on the session's current MCP server process. A transport
// or protocol failure fails the test with the backend's error, after logging
// the MCP server's standard error tail and both diagnostic stacks.
func (s *Session) Call(t testing.TB, tool string, args map[string]any) Result {
	t.Helper()
	result, err := s.impl.callErrWithin(sessionCallBound, time.Time{}, "", tool, args, true)
	if err != nil {
		s.logMCPTailOnce(t)
		s.LogStacks(t)
		t.Fatalf("%v", err)
		return Result{}
	}
	return result
}

// CallAs invokes a tool under one opencode session id, for a session whose MCP
// server process serves several. An empty id sends no session member.
func (s *Session) CallAs(t testing.TB, opencodeSession, tool string, args map[string]any) Result {
	t.Helper()
	result, err := s.impl.callErrWithin(sessionCallBound, time.Time{}, opencodeSession, tool, args, true)
	if err != nil {
		s.logMCPTailOnce(t)
		s.LogStacks(t)
		t.Fatalf("%v", err)
		return Result{}
	}
	return result
}

// CallErr invokes a tool and returns a transport or protocol error instead of
// failing the test. A tool that reports an error inside its result still
// returns a nil error, as Call does. Use it from another goroutine.
func (s *Session) CallErr(tool string, args map[string]any) (Result, error) {
	return s.impl.callErrWithin(sessionCallBound, time.Time{}, "", tool, args, false)
}

// CallErrWithin is CallErr bounded by bound instead of sessionCallBound. A
// bound of zero or less means no bound beyond the call's own. A call made from
// inside a wait uses PollCall instead, which marks a call that reaches its bound
// as a stall.
func (s *Session) CallErrWithin(bound time.Duration, tool string, args map[string]any) (Result, error) {
	return s.impl.callErrWithin(bound, time.Time{}, "", tool, args, false)
}

// PollCall invokes a tool from inside a wait, bounded by the tool's own
// ToolPollBound; a call that reaches that bound is marked as a stall. deadline
// is the wait's deadline: once it has passed, no call is made and the error
// says "no time left in the wait"; otherwise the call runs its own bound in
// full, never shortened by the time the wait has left. A transport or protocol
// failure is returned as an error instead of failing the test, so the wait can
// poll again. Every failure is logged with the session, the tool and how long
// the call took, and the first failure of the session also logs the MCP
// server's standard error tail.
func (s *Session) PollCall(t testing.TB, deadline time.Time, tool string, args map[string]any) (Result, error) {
	t.Helper()
	return s.PollCallWithin(t, deadline, ToolPollBound(tool), tool, args)
}

// PollCallWithin is PollCall with a bound chosen by the caller instead of
// ToolPollBound. Every call runs its bound in full, so the window overruns by
// at most one poll bound when a call stalls; a timed-out call is always marked
// as a stall.
func (s *Session) PollCallWithin(t testing.TB, deadline time.Time, pollBound time.Duration, tool string, args map[string]any) (Result, error) {
	t.Helper()
	if !time.Now().Before(deadline) {
		return Result{}, fmt.Errorf("harness: session %s: calling %s: no time left in the wait", s.name, tool)
	}
	start := time.Now()
	result, err := s.impl.callErrWithin(pollBound, deadline, "", tool, args, inStallWatchSample(t))
	if err == nil {
		return result, nil
	}
	t.Logf("harness: session %s: %s failed after %s: %v", s.name, tool, time.Since(start), err)
	s.logMCPTailOnce(t)
	if pollBound > 0 && isCallTimeout(err) {
		return result, StallError(pollBound, err)
	}
	return result, err
}

// IsCallTimeout reports whether err is a call that ran out of time rather than
// one that failed for another reason. It is the exported form of isCallTimeout,
// for a test package that makes its own poll-bounded call.
func IsCallTimeout(err error) bool { return isCallTimeout(err) }

// isCallTimeout reports whether err is a call that ran out of time rather than
// one that failed for another reason. A context deadline surfaces either
// directly or through a gRPC status, and some transports render only the text.
func isCallTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if status.Code(err) == codes.DeadlineExceeded {
		return true
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "deadline exceeded") || strings.Contains(text, "i/o timeout")
}

func (s *Session) logMCPTailOnce(t testing.TB) {
	t.Helper()
	s.pollLogOnce.Do(func() {
		tail, ok := s.impl.mcpLogTail(20)
		switch {
		case !ok:
			t.Logf("harness: session %s: no MCP server log is available", s.name)
		case tail == "":
			t.Logf("harness: session %s: the MCP server log is empty", s.name)
		default:
			t.Logf("harness: session %s: MCP server log tail:\n%s", s.name, tail)
		}
	})
}

// LogStacks logs the session's diagnostic stacks: the MCP server's goroutine
// dump and then the node's Broker dump. It sends SIGQUIT through the backend's
// process handles, which makes a Go program write every goroutine's stack and
// exit, so this is evidence collection for a failing or stalled run only. The
// MCP server is dumped first, before the Broker's exit can unblock the call
// under investigation.
//
// The dump is taken after the failed call or stalled sample returned. By then
// the call's context may have expired and the MCP SDK may have sent its
// cancellation, so a goroutine that observes the call context may already have
// returned when SIGQUIT arrives; the dump still catches a blocking section that
// takes no context. The Broker stack is taken after the MCP server exits, so a
// Broker goroutine that observes the connection's context may likewise have
// returned.
//
// Each backend reports why a stack could not be collected. The Broker handle
// refuses a process it has already waited for, while the MCP server's check and
// send are not atomic (see node.MCPProc.Stack). It returns where the stacks
// were logged.
func (s *Session) LogStacks(t testing.TB) string {
	t.Helper()
	mcpStack := s.impl.mcpStack(t)
	t.Logf("harness: session %s: MCP server stack after SIGQUIT:\n%s", s.name, quitDumpAll([]byte(mcpStack)))
	brokerStack := s.impl.logBrokerStack(t)
	t.Logf("harness: session %s: Broker stack after SIGQUIT:\n%s", s.name, brokerStack)
	return fmt.Sprintf("the MCP server and Broker stacks of session %s, logged above", s.name)
}

// Tools lists the tools of the session's current MCP server process, with the
// annotations tools/list returned for each.
func (s *Session) Tools(t testing.TB) []node.ToolInfo {
	t.Helper()
	return s.impl.tools(t)
}

// Instructions returns the instructions the session's MCP server declared in
// its initialize result. It fails the test for a session in a container, whose
// control protocol does not carry them.
func (s *Session) Instructions(t testing.TB) string {
	t.Helper()
	provider, ok := s.impl.(interface{ instructions(t testing.TB) string })
	if !ok {
		t.Fatalf("harness: session %s: reading the initialize instructions is not supported for a session in a container", s.name)
		return ""
	}
	return provider.instructions(t)
}

// StopMCP sends sig to the current MCP server process, escalates to SIGTERM
// and SIGKILL, and returns the process exit code.
func (s *Session) StopMCP(t testing.TB, sig syscall.Signal) int {
	t.Helper()
	return s.impl.stopMCP(t, sig)
}

// RestartMCP starts a new MCP server process after the previous one stopped.
func (s *Session) RestartMCP(t testing.TB) {
	t.Helper()
	s.impl.restartMCP(t)
}

// StartExtraMCP starts another MCP server process while the current one keeps
// running.
func (s *Session) StartExtraMCP(t testing.TB) {
	t.Helper()
	s.impl.startExtraMCP(t)
}

// InboxConnections counts the connections writing to the session's inbox
// socket.
func (s *Session) InboxConnections(t testing.TB) int {
	t.Helper()
	return s.impl.inboxConnections(t)
}

// Fake returns the simulated session: the real fakesession.Fake on a local
// node, a control-protocol proxy on a container node.
func (s *Session) Fake() FakeSession {
	return s.impl.fake()
}

// TakeFakeErrors returns the background failures the simulated session
// recorded since the previous call and forgets them. A failure here means the
// fake's accept loop or connection handling broke, which the test must not
// pass over, so the caller reports what it gets.
func (s *Session) TakeFakeErrors(t testing.TB) []error {
	t.Helper()
	return s.impl.takeFakeErrors(t)
}

// WaitFrame waits up to bound for the next frame delivered to the session's
// inbox and fails the test when none arrives.
func (s *Session) WaitFrame(t testing.TB, bound time.Duration) fakesession.Frame {
	t.Helper()
	frame, ok := s.Fake().WaitFrame(bound)
	if !ok {
		t.Fatalf("harness: session %s: no inbox frame within %s", s.name, bound)
	}
	return frame
}

// End ends the session: the MCP server process receives SIGINT with the same
// signal escalation as StopMCP, then the record is removed and the inbox
// socket closed. It is idempotent.
func (s *Session) End(t testing.TB) {
	t.Helper()
	if err := s.endIfNotEnded(); err != nil {
		t.Fatalf("harness: session %s: ending: %v", s.name, err)
	}
}

func (s *Session) endIfNotEnded() error {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return nil
	}
	s.ended = true
	s.mu.Unlock()
	return s.impl.end()
}
