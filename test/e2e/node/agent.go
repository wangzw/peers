package node

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const (
	agentCallTimeout = 30 * time.Second
	// relayProbeAgentMargin keeps the agent's own context alive past the probe
	// timeout it carries, so the probe's result answers the request.
	relayProbeAgentMargin = 5 * time.Second
	agentRPCBound         = 10 * time.Second
	// A frame wait is for an event the test cannot force, so it falls back to
	// the package event timeout.
	agentFrameBound      = eventTimeout
	agentExecBound       = 30 * time.Second
	agentBrokerStopBound = 2 * time.Second
	// A dial timeout is the probe's own verdict, so a probe of a blackhole
	// passes its own timeout.
	agentDialBound     = 3 * time.Second
	agentConnAliveRead = 200 * time.Millisecond
)

// AgentSessionSpec describes a session to start through the node agent. It is
// the operational form of a control-protocol session request.
type AgentSessionSpec struct {
	// Name is the session name written to the record.
	Name string
	// Status is the session status written to the record; empty models a
	// session that has not reported one.
	Status string
	// ConfigDir is the Claude configuration directory; empty means
	// $HOME/.claude.
	ConfigDir string
	// ExportConfigDir exports CLAUDE_CONFIG_DIR to the MCP server process.
	ExportConfigDir bool
	// Workdir is the working directory of the MCP server process; empty means
	// $HOME.
	Workdir string
	// Path overrides the peers binary that runs the MCP server; empty uses the
	// node's binary.
	Path string
	// Mode selects how the fake handles accepted connections.
	Mode string
	// BusyDelay delays reading each accepted connection, simulating a busy
	// session; zero reads immediately.
	BusyDelay time.Duration
	// NoBind writes only the session record and binds no socket.
	NoBind bool
	// PID is the session process ID written to the record; zero lets the fake
	// choose one.
	PID int
	// SessionID is the record's sessionId; empty lets the fake derive one.
	SessionID string
	// StartedAt is the record's startedAt; zero lets the fake choose one.
	StartedAt time.Time
	// NoStartedAt writes the record without startedAt, which gives a plain agent.
	NoStartedAt bool
	// JobID is the record's jobId.
	JobID string
	// SocketPath is the inbox socket path; empty means a generated one.
	SocketPath string
	// NoSocketEnv suppresses CLAUDE_CODE_MESSAGING_SOCKET in the MCP server
	// environment.
	NoSocketEnv bool
	// Env adds variables to the MCP server environment, on top of the BaseEnv.
	Env map[string]string
	// ExtraMCPArgs follow the mcp subcommand's own arguments on the MCP server
	// command line.
	ExtraMCPArgs []string
	// StartMCP starts a real MCP server process with the session.
	StartMCP bool
	// Opencode, when set, makes this an opencode session.
	Opencode *OpencodeSpec
}

// AgentSessionInfo is what the node agent reports after starting a session.
type AgentSessionInfo struct {
	// ID is the agent's identifier for the session.
	ID string
	// SocketPath is the inbox socket path.
	SocketPath string
	// ConfigDir is the Claude configuration directory.
	ConfigDir string
	// RecordPath is the registry record path.
	RecordPath string
	// FakePID is the simulated session's process ID.
	FakePID int
	// MCPPID is the MCP server process ID, or 0 when none runs.
	MCPPID int
}

// AgentCallResult is one tool call as reported by the node agent.
type AgentCallResult struct {
	// IsError reports whether the tool returned an error result.
	IsError bool
	// Text is every text content block joined with "\n".
	Text string
	// Structured is the JSON encoding of the structured content, or nil.
	Structured []byte
	// Elapsed is how long the call took.
	Elapsed time.Duration
}

// AgentFrame is one frame recorded by a simulated session. The fields mirror
// fakesession.Frame so the host-side proxy can reconstruct it.
type AgentFrame struct {
	// Raw is the frame as received.
	Raw string
	// Auth reports whether the frame carried an auth line.
	Auth bool
	// AuthRaw is the auth line as received.
	AuthRaw string
	// MsgID is the message identifier the frame carries.
	MsgID string
	// Type is the frame type.
	Type string
	// FromName is the sender's name.
	FromName string
	// From is the sender's address.
	From string
	// SessionID is the sender's session identifier.
	SessionID string
	// Priority is the message priority.
	Priority string
	// Content is the message content.
	Content string
	// Fields is the parsed frame fields.
	Fields map[string]any
}

// AgentFrames is the answer of a frame wait.
type AgentFrames struct {
	// Frames are the frames recorded so far.
	Frames []AgentFrame
	// OK reports whether the requested frame had arrived.
	OK bool
}

// AgentMCPResult reports the outcome of an MCP server process operation.
type AgentMCPResult struct {
	// ExitCode is the exit code of a stopped process, or 0 otherwise.
	ExitCode int
	// PID is the process ID involved in the operation.
	PID int
}

// AgentBrokerSpec describes a Broker process to start through the node agent.
type AgentBrokerSpec struct {
	// Path overrides the peers binary; empty uses the node's binary.
	Path string
	// Args follow the run words on the command line.
	Args []string
	// ConfigYAML, when not empty, replaces the account Broker configuration.
	ConfigYAML string
	// Env adds variables to the Broker environment, on top of the BaseEnv.
	Env map[string]string
	// Bound is how long to wait for the Broker to become ready; 0 uses
	// defaultBrokerBound.
	Bound time.Duration
}

// AgentFaultyRelaySpec describes a faulty relay to start through the node
// agent.
type AgentFaultyRelaySpec struct {
	// Listen is the TCP address the faulty relay accepts connections on.
	Listen string
	// CertPEM and KeyPEM are the certificate the faulty relay presents; empty
	// serves plain HTTP/1.1.
	CertPEM, KeyPEM []byte
	// Address is the canonical address the relay states; empty uses the bound
	// listen address.
	Address string
}

// AgentFaultyRelayControl is one control applied to the running faulty relay.
type AgentFaultyRelayControl struct {
	// Op names the control.
	Op string
	// DialID and TargetID are the ids of a join_to rule; DialID is also the
	// value state_values states in place of the dial id.
	DialID, TargetID string
	// Offset is the tamper offset.
	Offset int64
	// Endpoint names the endpoint a refuse or redirect rule applies to.
	Endpoint string
	// Refusal is the refusal a refuse rule answers with.
	Refusal FaultyRefusal
	// Location is the redirect target.
	Location string
	// Endpoints are the data-plane endpoints later answers state.
	Endpoints []FaultyEndpoint
	// Values are the values state_values states.
	Values FaultyValues
	// On turns fresh_dialer_tags, close_at_accept, answer_dials or
	// hold_registrations on or off.
	On bool
	// ID names the registration supersede, registered and close_relayed act on.
	ID string
	// APIKey and Code name the key invalidate_key invalidates and the code it
	// answers with.
	APIKey string
	Code   relayproto.Code
	// CloseCode is the close code close_relayed closes with.
	CloseCode relayproto.CloseCode
}

// AgentFaultyRelayControlResult reports a control's answer.
type AgentFaultyRelayControlResult struct {
	// OK is the answer of supersede, registered and invalidate_key.
	OK bool
	// Count is the number of connections close_relayed closed.
	Count int
}

// AgentLocalRequest is one call of the local interface probe.
type AgentLocalRequest struct {
	// RPC is the local interface method: hello, list_brokers, status,
	// get_config or audit.
	RPC string
	// Key is the configuration key for get_config.
	Key string
	// Since is the RFC 3339 lower bound for audit.
	Since string
	// Limit is the maximum number of audit events.
	Limit uint32
}

// AgentLocalResult carries a local interface answer in protojson.
type AgentLocalResult struct {
	// Response is the protojson answer.
	Response []byte
	// ErrorDetail is the protojson ErrorDetail of a product error.
	ErrorDetail []byte
	// Events is one protojson object per audit event.
	Events [][]byte
}

// AgentWorkspace describes a workspace to create.
type AgentWorkspace struct {
	// Kind is git, project or plain.
	Kind string
	// Origin is the git remote. The git kind always initialises a repository and
	// adds origin only when it is not empty; the project kind initialises one
	// only when origin is not empty; the plain kind ignores it.
	Origin string
	// ProjectYAML is written as .peers.yaml for the project kind.
	ProjectYAML string
}

// AgentExecResult is the outcome of one one-off command.
type AgentExecResult struct {
	// ExitCode is the process exit code.
	ExitCode int
	// Stdout is the captured standard output.
	Stdout string
	// Stderr is the captured standard error.
	Stderr string
}

type agentSession struct {
	session *Session

	mu     sync.Mutex
	extras []*MCPProc
}

// Agent runs the node library as a resident process. Every operation runs in
// Guard, so a Fatalf from fakesession or from the agent itself becomes an
// ordinary error for the requester instead of ending the process.
type Agent struct {
	tb      *TB
	env     BaseEnv
	binary  string
	logDir  string
	release string

	mu                    sync.Mutex
	brokerSock            string
	sessions              map[string]*agentSession
	sessionSeq            int
	broker                *BrokerProc
	brokerLog             string
	brokerLogs            []string
	brokerSeq             int
	relayStarting         bool
	relayProc             *BrokerProc
	relayProcLog          string
	relayProcLogs         []string
	relayProcSeq          int
	closed                bool
	ports                 map[string]net.Listener
	portSeq               int
	conns                 map[string]net.Conn
	connSeq               int
	testAdapters          *TestAdapters
	flood                 *floodRun
	relay                 *Relay
	recorder              *CertRecorder
	faultyRelay           *FaultyRelay
	faultySeq             int
	dialProxy             *DialProxy
	forwards              map[string]*Forwarder
	gateways              map[string]*Gateway
	connectProxies        map[string]*ConnectProxy
	relayDialer           *relayDialer
	relayClientIdentities map[string]*relayClientIdentity
	relayClientLegs       map[string]*relayClientLeg
	relayClientLegSeq     int
	shutdown              chan struct{}
	shutdownOne           sync.Once
	closeOne              sync.Once
	closeErr              error
}

// NewAgent returns a node agent that starts sessions and Brokers from binary,
// writes their logs under logDir, and reaches the Broker on the local socket
// implied by env.
func NewAgent(tb *TB, env BaseEnv, binary, logDir string) *Agent {
	uid := strconv.Itoa(os.Geteuid())
	socket := filepath.Join("/tmp", "peers-"+uid, "broker.sock")
	if root := env.Extra["PEERS_TEST_RUNTIME_ROOT"]; root != "" {
		socket = filepath.Join(root, uid, "broker.sock")
	}
	return &Agent{
		tb:                    tb,
		env:                   env,
		binary:                binary,
		logDir:                logDir,
		brokerSock:            socket,
		sessions:              make(map[string]*agentSession),
		ports:                 make(map[string]net.Listener),
		conns:                 make(map[string]net.Conn),
		forwards:              make(map[string]*Forwarder),
		gateways:              make(map[string]*Gateway),
		connectProxies:        make(map[string]*ConnectProxy),
		testAdapters:          NewTestAdapters(TestAdapterSpec{BrokerSocket: socket}, nil),
		relayClientIdentities: make(map[string]*relayClientIdentity),
		relayClientLegs:       make(map[string]*relayClientLeg),
		shutdown:              make(chan struct{}),
	}
}

// SetRelease names the peers release binary runs, so a session on a release
// before the mcp --agent-type flag starts the subcommand without it. An empty
// release means the working tree.
func (a *Agent) SetRelease(release string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.release = release
}

// mcpArgs returns the arguments that start the mcp subcommand on this agent's
// release.
func (a *Agent) mcpArgs(agentType string) []string {
	a.mu.Lock()
	release := a.release
	a.mu.Unlock()
	return MCPArgsFor(release, agentType)
}

// Done is closed when Shutdown is called.
func (a *Agent) Done() <-chan struct{} { return a.shutdown }

// TestAdapters returns the test adapters this agent runs; by default they
// register with the Broker on the agent's socket.
func (a *Agent) TestAdapters() *TestAdapters { return a.testAdapters }

// Shutdown asks the process that owns the agent to stop. It is idempotent.
func (a *Agent) Shutdown() {
	a.shutdownOne.Do(func() { close(a.shutdown) })
}

// Close ends every session, stops the Broker, closes the relay, the
// certificate recorder, the forwarders, the held ports and the open probe
// connections, and releases the temporary directories. It is idempotent.
func (a *Agent) Close() error {
	a.closeOne.Do(func() {
		a.mu.Lock()
		a.closed = true
		sessions := make([]*agentSession, 0, len(a.sessions))
		for _, s := range a.sessions {
			sessions = append(sessions, s)
		}
		a.sessions = nil
		broker := a.broker
		a.broker = nil
		relayProc := a.relayProc
		a.relayProc = nil
		relay := a.relay
		a.relay = nil
		recorder := a.recorder
		a.recorder = nil
		faulty := a.faultyRelay
		a.faultyRelay = nil
		dialProxy := a.dialProxy
		a.dialProxy = nil
		forwards := a.forwards
		a.forwards = nil
		gateways := a.gateways
		a.gateways = nil
		connectProxies := a.connectProxies
		a.connectProxies = nil
		relayDialer := a.relayDialer
		a.relayDialer = nil
		relayClientLegs := a.relayClientLegs
		a.relayClientLegs = nil
		flood := a.flood
		a.flood = nil
		ports := a.ports
		a.ports = nil
		conns := a.conns
		a.conns = nil
		a.mu.Unlock()

		for _, s := range sessions {
			if err := s.session.End(); err != nil && a.closeErr == nil {
				a.closeErr = err
			}
		}
		a.testAdapters.Close()
		if broker != nil {
			_ = broker.Signal(syscall.SIGTERM)
			if _, err := broker.Wait(agentBrokerStopBound); err != nil {
				_ = broker.Signal(syscall.SIGKILL)
				_, _ = broker.Wait(agentBrokerStopBound)
			}
		}
		if relayProc != nil {
			_ = relayProc.Signal(syscall.SIGTERM)
			if _, err := relayProc.Wait(agentBrokerStopBound); err != nil {
				_ = relayProc.Signal(syscall.SIGKILL)
				_, _ = relayProc.Wait(agentBrokerStopBound)
			}
		}
		if relay != nil {
			_ = relay.Close()
		}
		if recorder != nil {
			_ = recorder.Close()
		}
		if faulty != nil {
			_ = faulty.Close()
		}
		if dialProxy != nil {
			_ = dialProxy.Close()
		}
		for _, forward := range forwards {
			_ = forward.Close()
		}
		for _, gateway := range gateways {
			_ = gateway.Close()
		}
		for _, proxy := range connectProxies {
			_ = proxy.Close()
		}
		if relayDialer != nil {
			relayDialer.Close()
		}
		for _, leg := range relayClientLegs {
			leg.finish()
		}
		if flood != nil {
			flood.stop()
		}
		for _, listener := range ports {
			_ = listener.Close()
		}
		for _, conn := range conns {
			_ = conn.Close()
		}
		a.tb.Close()
	})
	return a.closeErr
}

// StartSession starts one simulated session.
func (a *Agent) StartSession(spec AgentSessionSpec) (AgentSessionInfo, error) {
	var info AgentSessionInfo
	err := Guard(func() { info = a.startSession(spec) })
	if err != nil {
		return AgentSessionInfo{}, err
	}
	return info, nil
}

func (a *Agent) startSession(spec AgentSessionSpec) AgentSessionInfo {
	mode, err := ParseMode(spec.Mode)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	agentType := "claude-code"
	if spec.Opencode != nil {
		agentType = "opencode"
	}
	args := a.mcpArgs(agentType)
	binary := a.binary
	if spec.Path != "" {
		// The override runs the working tree's binary, which accepts --agent-type.
		binary = spec.Path
		args = MCPArgsFor("", agentType)
	}
	session, err := StartSession(context.Background(), a.tb, a.env, MCPCommand{Path: binary, Args: args}, SessionSpec{
		Name:            spec.Name,
		Status:          spec.Status,
		ConfigDir:       spec.ConfigDir,
		ExportConfigDir: spec.ExportConfigDir,
		Workdir:         spec.Workdir,
		Mode:            mode,
		BusyDelay:       spec.BusyDelay,
		NoBind:          spec.NoBind,
		PID:             spec.PID,
		SessionID:       spec.SessionID,
		StartedAt:       spec.StartedAt,
		NoStartedAt:     spec.NoStartedAt,
		JobID:           spec.JobID,
		SocketPath:      spec.SocketPath,
		NoSocketEnv:     spec.NoSocketEnv,
		Env:             spec.Env,
		ExtraMCPArgs:    spec.ExtraMCPArgs,
		StartMCP:        spec.StartMCP,
		Opencode:        spec.Opencode,
	})
	if err != nil {
		a.tb.Fatalf("%v", err)
	}

	a.mu.Lock()
	a.sessionSeq++
	id := "s" + strconv.Itoa(a.sessionSeq)
	a.sessions[id] = &agentSession{session: session}
	a.mu.Unlock()

	fake := session.Fake()
	return AgentSessionInfo{
		ID:         id,
		SocketPath: fake.SocketPath(),
		ConfigDir:  fake.ConfigDir(),
		RecordPath: fake.RecordPath(),
		FakePID:    fake.PID(),
		MCPPID:     session.MCPPID(),
	}
}

// Call invokes a tool on a session's main MCP server process, or on one of the
// extra processes when extra is greater than zero. opencodeSession names the
// opencode session id a main-process call carries; empty takes the session's
// default.
func (a *Agent) Call(sessionID, tool string, args map[string]any, timeout time.Duration, extra int, opencodeSession string) (AgentCallResult, error) {
	var result AgentCallResult
	err := Guard(func() { result = a.call(sessionID, tool, args, timeout, extra, opencodeSession) })
	if err != nil {
		return AgentCallResult{}, err
	}
	return result, nil
}

func (a *Agent) call(sessionID, tool string, args map[string]any, timeout time.Duration, extra int, opencodeSession string) AgentCallResult {
	s := a.session(sessionID)
	if timeout <= 0 {
		timeout = agentCallTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var (
		result ToolResult
		err    error
	)
	if extra == 0 {
		if opencodeSession == "" {
			result, err = s.session.Call(ctx, tool, args)
		} else {
			result, err = s.session.CallAs(ctx, opencodeSession, tool, args)
		}
	} else {
		proc := s.extra(extra)
		result, err = proc.Call(ctx, tool, args)
	}
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	return AgentCallResult{
		IsError:    result.IsError,
		Text:       result.Text,
		Structured: result.Structured,
		Elapsed:    result.Elapsed,
	}
}

// Tools lists the tools of a session's main MCP server process, with their
// annotations.
func (a *Agent) Tools(sessionID string) ([]ToolInfo, error) {
	var tools []ToolInfo
	err := Guard(func() { tools = a.tools(sessionID) })
	if err != nil {
		return nil, err
	}
	return tools, nil
}

func (a *Agent) tools(sessionID string) []ToolInfo {
	s := a.session(sessionID)
	ctx, cancel := context.WithTimeout(context.Background(), agentCallTimeout)
	defer cancel()
	tools, err := s.session.Tools(ctx)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	return tools
}

// Frames returns the frames a session recorded. When waitN is zero it returns
// at once; otherwise it waits up to timeout for the waitN-th frame.
func (a *Agent) Frames(sessionID string, waitN int, timeout time.Duration) (AgentFrames, error) {
	var result AgentFrames
	err := Guard(func() { result = a.frames(sessionID, waitN, timeout) })
	if err != nil {
		return AgentFrames{}, err
	}
	return result, nil
}

func (a *Agent) frames(sessionID string, waitN int, timeout time.Duration) AgentFrames {
	s := a.session(sessionID)
	ok := true
	if waitN > 0 {
		if timeout <= 0 {
			timeout = agentFrameBound
		}
		_, ok = s.session.Fake().WaitFrameN(waitN, timeout)
	}
	recorded := s.session.Fake().Frames()
	frames := make([]AgentFrame, 0, len(recorded))
	for _, frame := range recorded {
		frames = append(frames, AgentFrame{
			Raw:       string(frame.Raw),
			Auth:      frame.Auth,
			AuthRaw:   string(frame.AuthRaw),
			MsgID:     frame.MsgID,
			Type:      frame.Type,
			FromName:  frame.FromName,
			From:      frame.From,
			SessionID: frame.SessionID,
			Priority:  frame.Priority,
			Content:   frame.Content,
			Fields:    frame.Fields,
		})
	}
	return AgentFrames{Frames: frames, OK: ok}
}

// Fake applies one operation to a session's simulated session.
func (a *Agent) Fake(sessionID, op string, arg any) error {
	return Guard(func() { a.fake(sessionID, op, arg) })
}

func (a *Agent) fake(sessionID, op string, arg any) {
	fake := a.session(sessionID).session.Fake()
	switch op {
	case "rename":
		fake.Rename(stringArg(arg))
	case "set_status":
		fake.SetStatus(stringArg(arg))
	case "set_busy":
		fake.SetBusy(boolArg(arg))
	case "set_session_id":
		fake.SetSessionID(stringArg(arg))
	case "set_job_id":
		fake.SetJobID(stringArg(arg))
	case "append_transcript":
		ta := transcriptAppendArg(arg)
		fake.AppendTranscript(ta.Project, ta.SessionID, []byte(ta.Data), time.UnixMilli(ta.ModTimeMS))
	case "append_continued_in":
		ta := transcriptAppendArg(arg)
		fake.AppendContinuedIn(ta.Project, ta.SessionID, ta.ContinuedInSessionID, time.UnixMilli(ta.ModTimeMS))
	case "remove_record":
		fake.RemoveRecord()
	case "restore_record":
		fake.RestoreRecord()
	case "remove_socket":
		fake.RemoveSocket()
	case "set_mode":
		mode, err := ParseMode(stringArg(arg))
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		fake.SetMode(mode)
	case "set_busy_delay":
		fake.SetBusyDelay(time.Duration(intArg(arg)) * time.Millisecond)
	case "release":
		fake.Release()
	case "inject_background_error":
		fake.InjectBackgroundError(errors.New(stringArg(arg)))
	default:
		a.tb.Fatalf("node: unsupported session operation %q", op)
	}
}

// SessionErrors returns the background failures a session's simulated session
// recorded since the previous call, in the order they were recorded.
func (a *Agent) SessionErrors(sessionID string) ([]string, error) {
	var errs []string
	err := Guard(func() {
		for _, err := range a.session(sessionID).session.Fake().TakeErrors() {
			errs = append(errs, err.Error())
		}
	})
	if err != nil {
		return nil, err
	}
	return errs, nil
}

// MCP applies one operation to the MCP server processes of a session.
func (a *Agent) MCP(sessionID, op string, sig syscall.Signal) (AgentMCPResult, error) {
	var result AgentMCPResult
	err := Guard(func() { result = a.mcp(sessionID, op, sig) })
	if err != nil {
		return AgentMCPResult{}, err
	}
	return result, nil
}

func (a *Agent) mcp(sessionID, op string, sig syscall.Signal) AgentMCPResult {
	s := a.session(sessionID)
	switch op {
	case "stop":
		pid := s.session.MCPPID()
		code, err := s.session.StopMCP(sig)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		return AgentMCPResult{ExitCode: code, PID: pid}
	case "restart":
		ctx, cancel := context.WithTimeout(context.Background(), agentCallTimeout)
		defer cancel()
		if err := s.session.RestartMCP(ctx); err != nil {
			a.tb.Fatalf("%v", err)
		}
		return AgentMCPResult{PID: s.session.MCPPID()}
	case "extra":
		ctx, cancel := context.WithTimeout(context.Background(), agentCallTimeout)
		defer cancel()
		proc, err := s.session.StartExtraMCP(ctx)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		s.mu.Lock()
		s.extras = append(s.extras, proc)
		s.mu.Unlock()
		return AgentMCPResult{PID: proc.pid}
	case "stop_extra":
		s.mu.Lock()
		if len(s.extras) == 0 {
			s.mu.Unlock()
			a.tb.Fatalf("node: session %q has no extra MCP server process", sessionID)
		}
		proc := s.extras[len(s.extras)-1]
		s.extras = s.extras[:len(s.extras)-1]
		s.mu.Unlock()
		code, err := proc.Stop(sig)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		return AgentMCPResult{ExitCode: code, PID: proc.pid}
	default:
		a.tb.Fatalf("node: unknown MCP operation %q", op)
	}
	return AgentMCPResult{}
}

// MCPStack sends SIGQUIT to a session's current MCP server process and returns
// what it wrote to standard error, including its goroutine dump. A session that
// does not exist, and a process that already exited, get a note instead of an
// empty result.
func (a *Agent) MCPStack(sessionID string) ([]byte, error) {
	var data []byte
	err := Guard(func() {
		a.mu.Lock()
		s, ok := a.sessions[sessionID]
		a.mu.Unlock()
		if !ok {
			data = []byte(fmt.Sprintf("node: unknown session %q; no MCP server stack was collected", sessionID))
			return
		}
		data = []byte(s.session.MCPStack())
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

// EndSession ends a session and forgets it.
func (a *Agent) EndSession(sessionID string) error {
	return Guard(func() {
		s := a.session(sessionID)
		if err := s.session.End(); err != nil {
			a.tb.Fatalf("%v", err)
		}
		a.mu.Lock()
		delete(a.sessions, sessionID)
		a.mu.Unlock()
	})
}

// WaitNoConnections waits until a session's simulated session tracks no inbox
// connection, up to timeout, waking when the fake accepts or drops one.
func (a *Agent) WaitNoConnections(sessionID string, timeout time.Duration) (bool, error) {
	var ok bool
	err := Guard(func() {
		ok = a.session(sessionID).session.Fake().WaitNoConnections(timeout)
	})
	if err != nil {
		return false, err
	}
	return ok, nil
}

// InboxConnections reports how many peers are connected to a session's inbox
// socket.
func (a *Agent) InboxConnections(sessionID string) (int, error) {
	var n int
	err := Guard(func() {
		s := a.session(sessionID)
		count, err := s.session.InboxConnections()
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		n = count
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// StartBroker starts a Broker process and waits for it to become ready or to
// exit.
func (a *Agent) StartBroker(spec AgentBrokerSpec) (StartResult, error) {
	var result StartResult
	err := Guard(func() { result = a.startBroker(spec) })
	if err != nil {
		return StartResult{}, err
	}
	return result, nil
}

func (a *Agent) startBroker(spec AgentBrokerSpec) StartResult {
	if spec.ConfigYAML != "" {
		a.writeAccountConfig(spec.ConfigYAML)
	}

	a.mu.Lock()
	a.brokerSeq++
	n := a.brokerSeq
	a.mu.Unlock()
	logPath := filepath.Join(a.logDir, fmt.Sprintf("broker-%d.log", n))

	binary := a.binary
	release := a.release
	if spec.Path != "" {
		// An overridden binary is a build of the working tree, so its run words
		// follow the working tree rather than the node's release.
		binary = spec.Path
		release = ""
	}
	brokerEnv, perr := a.env.ProcessEnv(spec.Env)
	if perr != nil {
		a.tb.Fatalf("node: %v", perr)
	}
	proc, result, err := StartBroker(context.Background(), BrokerSpec{
		Path:    binary,
		Args:    spec.Args,
		Release: release,
		Env:     brokerEnv,
		LogPath: logPath,
		Socket:  a.brokerSock,
	}, spec.Bound)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}

	a.mu.Lock()
	a.broker = proc
	a.brokerLog = logPath
	a.brokerLogs = append(a.brokerLogs, logPath)
	a.mu.Unlock()
	return result
}

// SignalBroker sends sig to the current Broker through its process handle, which
// holds its lifecycle lock across the reaped check and the send, so a Broker
// already waited for is never signalled through a reused pid. The agent runs in
// the same container as the Broker; a test process on the host cannot signal a
// pid outside its own pid namespace.
func (a *Agent) SignalBroker(sig syscall.Signal) error {
	return Guard(func() {
		a.mu.Lock()
		broker := a.broker
		a.mu.Unlock()
		if broker == nil {
			a.tb.Fatalf("node: no Broker has been started")
		}
		if err := broker.SendSignal(sig); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// WaitBroker waits up to bound for the current Broker to exit and returns its
// exit code.
func (a *Agent) WaitBroker(bound time.Duration) (int, error) {
	var code int
	err := Guard(func() {
		a.mu.Lock()
		broker := a.broker
		a.mu.Unlock()
		if broker == nil {
			a.tb.Fatalf("node: no Broker has been started")
		}
		exitCode, err := broker.Wait(bound)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		code = exitCode
	})
	if err != nil {
		return 0, err
	}
	return code, nil
}

// SettleBroker stops the Broker this node started when its process still runs,
// waits for it to exit, and waits until the account lock is free. It returns an
// error when the Broker does not exit or the lock stays held within bound.
func (a *Agent) SettleBroker(bound time.Duration) error {
	if bound <= 0 {
		bound = agentBrokerStopBound
	}
	return Guard(func() {
		a.mu.Lock()
		broker := a.broker
		a.mu.Unlock()
		if broker != nil {
			if err := broker.SendSignal(syscall.SIGTERM); err != nil && !errors.Is(err, ErrBrokerReaped) {
				a.tb.Fatalf("%v", err)
			}
			if _, err := broker.Wait(bound); err != nil {
				a.tb.Fatalf("%v", err)
			}
		}
		paths := []string{filepath.Join(filepath.Dir(a.brokerSock), "broker.lock")}
		deadline := time.Now().Add(bound)
		for {
			free, detail := AccountLockFree(paths)
			if free {
				return
			}
			if !time.Now().Before(deadline) {
				a.tb.Fatalf("node: the account lock %s is still held after %s", detail, bound)
			}
			time.Sleep(50 * time.Millisecond)
		}
	})
}

// AccountLockFree reports whether no process holds the account lock at any of
// paths. When one is held, detail names its path.
func AccountLockFree(paths []string) (free bool, detail string) {
	for _, path := range paths {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, fmt.Sprintf("could not open %s: %v", path, err)
		}
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err != nil {
			_ = f.Close()
			if errors.Is(err, unix.EWOULDBLOCK) {
				return false, path
			}
			return false, fmt.Sprintf("could not probe %s: %v", path, err)
		}
		_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
		_ = f.Close()
	}
	return true, ""
}

// BrokerLog returns the current Broker log, or every Broker log when all is
// set.
func (a *Agent) BrokerLog(all bool) ([]byte, error) {
	var data []byte
	err := Guard(func() { data = a.brokerLogData(all) })
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (a *Agent) brokerLogData(all bool) []byte {
	a.mu.Lock()
	paths := append([]string(nil), a.brokerLogs...)
	current := a.brokerLog
	a.mu.Unlock()
	if !all {
		paths = nil
		if current != "" {
			paths = []string{current}
		}
	}
	var out []byte
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			a.tb.Fatalf("node: reading Broker log %s: %v", path, err)
		}
		out = append(out, data...)
	}
	return out
}

// Local calls one RPC of the local interface and returns its protojson answer.
func (a *Agent) Local(req AgentLocalRequest) (AgentLocalResult, error) {
	var result AgentLocalResult
	err := Guard(func() { result = a.local(req) })
	if err != nil {
		return AgentLocalResult{}, err
	}
	return result, nil
}

func (a *Agent) local(req AgentLocalRequest) AgentLocalResult {
	oracle, err := DialOracle(a.brokerSock)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	defer func() { _ = oracle.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), agentRPCBound)
	defer cancel()

	result := AgentLocalResult{}
	switch req.RPC {
	case "hello":
		response, err := oracle.Hello(ctx)
		a.encodeAnswer(&result, response, err)
	case "list_brokers":
		response, err := oracle.ListBrokers(ctx)
		a.encodeAnswer(&result, response, err)
	case "status":
		response, err := oracle.Status(ctx)
		a.encodeAnswer(&result, response, err)
	case "get_config":
		response, err := oracle.GetConfig(ctx, req.Key)
		a.encodeAnswer(&result, response, err)
	case "audit":
		auditReq := &localpb.AuditRequest{Limit: req.Limit}
		if req.Since != "" {
			since, err := time.Parse(time.RFC3339, req.Since)
			if err != nil {
				a.tb.Fatalf("node: parsing audit since %q: %v", req.Since, err)
			}
			auditReq.Since = timestamppb.New(since)
		}
		events, err := oracle.Audit(ctx, auditReq)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		result.Events = make([][]byte, 0, len(events))
		for _, event := range events {
			data, err := protojson.Marshal(event)
			if err != nil {
				a.tb.Fatalf("node: encoding audit event: %v", err)
			}
			result.Events = append(result.Events, data)
		}
	default:
		a.tb.Fatalf("node: unknown local RPC %q", req.RPC)
	}
	return result
}

func (a *Agent) encodeAnswer(result *AgentLocalResult, message proto.Message, err error) {
	if err != nil {
		detail := ErrorDetailOf(err)
		if detail == nil {
			a.tb.Fatalf("%v", err)
		}
		data, encodeErr := protojson.Marshal(detail)
		if encodeErr != nil {
			a.tb.Fatalf("node: encoding error detail: %v", encodeErr)
		}
		result.ErrorDetail = data
		return
	}
	data, encodeErr := protojson.Marshal(message)
	if encodeErr != nil {
		a.tb.Fatalf("node: encoding local response: %v", encodeErr)
	}
	result.Response = data
}

// Procs lists this account's processes of the requested kind: broker, mcp or
// all.
func (a *Agent) Procs(kind string) ([]Proc, error) {
	var procs []Proc
	err := Guard(func() { procs = a.procs(kind) })
	if err != nil {
		return nil, err
	}
	return procs, nil
}

func (a *Agent) procs(kind string) []Proc {
	if kind != "broker" && kind != "mcp" && kind != "all" {
		a.tb.Fatalf("node: unknown process kind %q", kind)
	}
	uid := os.Geteuid()
	procs, err := ListProcs(func(proc Proc) bool {
		if proc.UID != uid {
			return false
		}
		switch kind {
		case "broker":
			return hasBrokerRun(proc.Args)
		case "mcp":
			return hasSubcommand(proc.Args, "mcp")
		default:
			return true
		}
	})
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	return procs
}

func hasSubcommand(args []string, subcommand string) bool {
	return len(args) >= 2 && args[1] == subcommand
}

// hasBrokerRun reports whether args is a Broker process started through the
// peers-broker program name. It does not recognise a Broker of a release before
// 0.11, which runs the old `peers service run`; a caller that inspects such a
// release matches its words itself.
func hasBrokerRun(args []string) bool {
	return len(args) >= 2 && filepath.Base(args[0]) == progname.Broker && args[1] == "run"
}

// Workspace creates a workspace of the requested kind under a temporary
// directory and returns its absolute path.
func (a *Agent) Workspace(req AgentWorkspace) (string, error) {
	var path string
	err := Guard(func() { path = a.workspace(req) })
	if err != nil {
		return "", err
	}
	return path, nil
}

func (a *Agent) workspace(req AgentWorkspace) string {
	dir := a.tb.TempDir()
	env := a.env.Build(map[string]string{"GIT_CONFIG_NOSYSTEM": "1"})

	var (
		path string
		err  error
	)
	switch req.Kind {
	case "git":
		path, err = GitWorkspace(dir, req.Origin, env)
	case "project":
		path, err = ProjectWorkspace(dir, req.ProjectYAML, req.Origin, env)
	case "plain":
		path, err = PlainWorkspace(dir)
	default:
		a.tb.Fatalf("node: unknown workspace kind %q", req.Kind)
	}
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	return path
}

// ReadFile returns the contents of path. A missing file is reported as
// missing rather than as an error.
func (a *Agent) ReadFile(path string) ([]byte, bool, error) {
	var (
		data    []byte
		missing bool
	)
	err := Guard(func() { data, missing = a.readFile(path) })
	if err != nil {
		return nil, false, err
	}
	return data, missing, nil
}

func (a *Agent) readFile(path string) ([]byte, bool) {
	a.checkPath(path)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, true
	}
	if err != nil {
		a.tb.Fatalf("node: reading %s: %v", path, err)
	}
	return data, false
}

// WriteFile writes data to path, creating its parent directories first and
// replacing the file atomically.
func (a *Agent) WriteFile(path string, data []byte, mode os.FileMode) error {
	return Guard(func() { a.writeFile(path, data, mode) })
}

func (a *Agent) writeFile(path string, data []byte, mode os.FileMode) {
	a.checkPath(path)
	if mode == 0 {
		mode = 0o600
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		a.tb.Fatalf("node: creating directory %s: %v", dir, err)
	}
	temp, err := os.CreateTemp(dir, ".ap-write-*")
	if err != nil {
		a.tb.Fatalf("node: creating temporary file in %s: %v", dir, err)
	}
	tempPath := temp.Name()
	cleanup := func() { _ = os.Remove(tempPath) }
	if err := temp.Chmod(mode); err != nil {
		_ = temp.Close()
		cleanup()
		a.tb.Fatalf("node: setting mode of %s: %v", tempPath, err)
	}
	if _, err := temp.Write(data); err != nil {
		_ = temp.Close()
		cleanup()
		a.tb.Fatalf("node: writing %s: %v", tempPath, err)
	}
	if err := temp.Close(); err != nil {
		cleanup()
		a.tb.Fatalf("node: closing %s: %v", tempPath, err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		cleanup()
		a.tb.Fatalf("node: renaming %s to %s: %v", tempPath, path, err)
	}
}

// ListFiles lists the names in a directory.
func (a *Agent) ListFiles(path string) ([]string, error) {
	var names []string
	err := Guard(func() { names = a.listFiles(path) })
	if err != nil {
		return nil, err
	}
	return names, nil
}

func (a *Agent) listFiles(path string) []string {
	a.checkPath(path)
	entries, err := os.ReadDir(path)
	if err != nil {
		a.tb.Fatalf("node: listing %s: %v", path, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names
}

func (a *Agent) checkPath(path string) {
	abs, err := filepath.Abs(path)
	if err != nil {
		a.tb.Fatalf("node: resolving %s: %v", path, err)
	}
	for _, root := range a.pathRoots() {
		if pathWithin(abs, root) {
			return
		}
	}
	a.tb.Fatalf("node: path %s is outside the account home, /tmp and /ctl", path)
}

func (a *Agent) pathRoots() []string {
	// /ctl is the control directory mounted into a container node; the trust
	// directory sits at /ctl/trust so its files land in the run's control
	// directory.
	roots := []string{"/tmp", "/ctl"}
	if a.env.Home != "" {
		roots = append(roots, a.env.Home)
	}
	if home := a.env.Extra["PEERS_TEST_HOME"]; home != "" {
		roots = append(roots, home)
	}
	abs := make([]string, 0, len(roots))
	for _, root := range roots {
		if resolved, err := filepath.Abs(root); err == nil {
			abs = append(abs, resolved)
		}
	}
	return abs
}

func pathWithin(path, root string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// HoldPort listens on addr and returns an identifier and the bound address.
func (a *Agent) HoldPort(addr string) (string, string, error) {
	var (
		id    string
		bound string
	)
	err := Guard(func() { id, bound = a.holdPort(addr) })
	if err != nil {
		return "", "", err
	}
	return id, bound, nil
}

func (a *Agent) holdPort(addr string) (string, string) {
	listener, err := HoldPort(addr)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	a.mu.Lock()
	a.portSeq++
	id := "p" + strconv.Itoa(a.portSeq)
	a.ports[id] = listener
	a.mu.Unlock()
	return id, listener.Addr().String()
}

// ReleasePort closes a held port.
func (a *Agent) ReleasePort(id string) error {
	return Guard(func() {
		a.mu.Lock()
		listener, ok := a.ports[id]
		delete(a.ports, id)
		a.mu.Unlock()
		if !ok {
			a.tb.Fatalf("node: unknown port id %q", id)
		}
		if err := listener.Close(); err != nil {
			a.tb.Fatalf("node: releasing port %s: %v", id, err)
		}
	})
}

// ProbeTCP reports whether a TCP connection to addr succeeds within timeout.
func (a *Agent) ProbeTCP(addr string, timeout time.Duration) bool {
	if timeout <= 0 {
		timeout = agentDialBound
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, err := a.dial(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// dial is the agent's one dial path: through the node's dial proxy when its
// environment names one, and directly otherwise. It never falls back to a direct
// dial when the proxy does not answer.
func (a *Agent) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if socket := a.env.Extra[DialProxyEnv]; socket != "" {
		return dialThroughProxy(ctx, socket, network, addr)
	}
	return directDial(ctx, network, addr)
}

// OpenConn opens a TCP connection to addr and returns its identifier.
func (a *Agent) OpenConn(addr string, timeout time.Duration) (string, error) {
	var id string
	err := Guard(func() { id = a.openConn(addr, timeout) })
	if err != nil {
		return "", err
	}
	return id, nil
}

func (a *Agent) openConn(addr string, timeout time.Duration) string {
	if timeout <= 0 {
		timeout = agentDialBound
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, err := a.dial(ctx, "tcp", addr)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	a.mu.Lock()
	a.connSeq++
	id := "c" + strconv.Itoa(a.connSeq)
	a.conns[id] = conn
	a.mu.Unlock()
	return id
}

// ConnAlive reports whether an open probe connection still carries data.
func (a *Agent) ConnAlive(id string) (bool, error) {
	var alive bool
	err := Guard(func() { alive = a.connAlive(id) })
	if err != nil {
		return false, err
	}
	return alive, nil
}

// ConnClosed reports whether an open probe connection has been closed by its
// peer, without writing to it: a read that reaches end of file or fails means
// the peer closed it, while a read that times out means it is still open.
func (a *Agent) ConnClosed(id string) (bool, error) {
	var closed bool
	err := Guard(func() { closed = a.connClosed(id) })
	if err != nil {
		return false, err
	}
	return closed, nil
}

func (a *Agent) connClosed(id string) bool {
	a.mu.Lock()
	conn, ok := a.conns[id]
	a.mu.Unlock()
	if !ok {
		a.tb.Fatalf("node: unknown connection id %q", id)
	}
	if err := conn.SetReadDeadline(time.Now().Add(agentConnAliveRead)); err != nil {
		return true
	}
	buffer := make([]byte, 1)
	if _, err := conn.Read(buffer); err != nil {
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return false
		}
		return true
	}
	return false
}

func (a *Agent) connAlive(id string) bool {
	a.mu.Lock()
	conn, ok := a.conns[id]
	a.mu.Unlock()
	if !ok {
		a.tb.Fatalf("node: unknown connection id %q", id)
	}
	if _, err := conn.Write([]byte{0}); err != nil {
		return false
	}
	if err := conn.SetReadDeadline(time.Now().Add(agentConnAliveRead)); err != nil {
		return false
	}
	buffer := make([]byte, 1)
	if _, err := conn.Read(buffer); err != nil {
		return false
	}
	return true
}

// WriteConn writes data on a connection OpenConn opened.
func (a *Agent) WriteConn(id string, data []byte) error {
	return Guard(func() { a.writeConn(id, data) })
}

func (a *Agent) writeConn(id string, data []byte) {
	a.mu.Lock()
	conn, ok := a.conns[id]
	a.mu.Unlock()
	if !ok {
		a.tb.Fatalf("node: unknown connection id %q", id)
	}
	// A peer that never reads must not hold the probe until the test timeout.
	if err := conn.SetWriteDeadline(time.Now().Add(agentDialBound)); err != nil {
		a.tb.Fatalf("%v", err)
	}
	defer func() { _ = conn.SetWriteDeadline(time.Time{}) }()
	if _, err := conn.Write(data); err != nil {
		a.tb.Fatalf("%v", err)
	}
}

// ProbeHello asks a Broker what it does with an unpaired client and returns
// the reject reason.
func (a *Agent) ProbeHello(addr string, timeout time.Duration) (string, error) {
	var reason string
	err := Guard(func() { reason = a.probeHello(addr, timeout) })
	if err != nil {
		return "", err
	}
	return reason, nil
}

func (a *Agent) probeHello(addr string, timeout time.Duration) string {
	if timeout <= 0 {
		timeout = agentDialBound
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	reason, err := probeHello(ctx, addr, a.dial)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	return reason.String()
}

// ProbeRelay probes a relay from this node and reports what it answered.
func (a *Agent) ProbeRelay(spec RelayProbeSpec) (RelayProbeResult, error) {
	var result RelayProbeResult
	err := Guard(func() { result = a.probeRelay(spec) })
	if err != nil {
		return RelayProbeResult{}, err
	}
	return result, nil
}

func (a *Agent) probeRelay(spec RelayProbeSpec) RelayProbeResult {
	// A probe timeout the agent's own bound would cut short is rejected rather
	// than truncated into a misleading timeout answer.
	if spec.Timeout > agentCallTimeout {
		a.tb.Fatalf("node: relay probe timeout %s exceeds the agent's %s bound", spec.Timeout, agentCallTimeout)
	}
	ctx, cancel := context.WithTimeout(context.Background(), agentCallTimeout+relayProbeAgentMargin)
	defer cancel()
	result, err := probeRelay(ctx, spec, a.trustDir(), a.dial)
	if err != nil {
		a.tb.Fatalf("%v", err)
	}
	return result
}

// trustDir returns the SSL_CERT_DIR the agent gives its child processes, or the
// empty string when their environment carries none.
func (a *Agent) trustDir() string {
	for _, entry := range a.env.Build(nil) {
		if dir, ok := strings.CutPrefix(entry, "SSL_CERT_DIR="); ok {
			return dir
		}
	}
	return ""
}

// agentTrustDir is the directory EnsureTrustDir prepares. A test redirects it
// so it does not need the control directory mount.
var agentTrustDir = TrustDir

// EnsureTrustDir creates node.TrustDir with mode 0755 and refuses a directory
// it may not use: it must be a real directory owned by the agent's uid that
// group and others cannot write. The directory is shared by every process the
// node starts, and WriteFile would otherwise create it 0700; MkdirAll would
// accept a directory this account did not create on an earlier run.
func (a *Agent) EnsureTrustDir() error {
	return Guard(func() { a.ensureTrustDir() })
}

func (a *Agent) ensureTrustDir() {
	dir := agentTrustDir
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		a.tb.Fatalf("node: creating the trust directory %s: %v", dir, err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		a.tb.Fatalf("node: inspecting the trust directory %s: %v", dir, err)
	}
	if problem := trustDirProblem(info, os.Geteuid()); problem != "" {
		a.tb.Fatalf("node: the trust directory %s %s", dir, problem)
	}
	if perm := info.Mode().Perm(); perm != 0o755 {
		if err := os.Chmod(dir, 0o755); err != nil {
			a.tb.Fatalf("node: setting the trust directory %s to mode 0755: %v", dir, err)
		}
	}
}

// trustDirProblem reports why info does not describe a trust directory usable
// by uid, or the empty string when it does.
func trustDirProblem(info os.FileInfo, uid int) string {
	switch {
	case info.Mode()&os.ModeSymlink != 0:
		return "is a symlink"
	case !info.IsDir():
		return "is not a directory"
	}
	if st, ok := info.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != uid {
		return fmt.Sprintf("is not owned by uid %d", uid)
	}
	if perm := info.Mode().Perm(); perm&0o022 != 0 {
		return fmt.Sprintf("has mode %04o, which lets group or others write it", perm)
	}
	return ""
}

// StartRelay starts the man-in-the-middle relay.
func (a *Agent) StartRelay(listen, upstream string) error {
	return Guard(func() {
		a.mu.Lock()
		existing := a.relay
		a.mu.Unlock()
		if existing != nil {
			a.tb.Fatalf("node: a relay is already running")
		}
		relay, err := StartRelay(listen, upstream)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		a.mu.Lock()
		a.relay = relay
		a.mu.Unlock()
	})
}

// RelayStats reports the stream and frame counts of the relay.
func (a *Agent) RelayStats() (streams, framesUp, framesDown int, err error) {
	err = Guard(func() {
		a.mu.Lock()
		relay := a.relay
		a.mu.Unlock()
		if relay == nil {
			a.tb.Fatalf("node: no relay has been started")
		}
		streams, framesUp, framesDown = relay.Stats()
	})
	return streams, framesUp, framesDown, err
}

// StartCertRecorder starts the certificate recorder.
func (a *Agent) StartCertRecorder(listen string) error {
	return Guard(func() {
		a.mu.Lock()
		existing := a.recorder
		a.mu.Unlock()
		if existing != nil {
			a.tb.Fatalf("node: a certificate recorder is already running")
		}
		recorder, err := StartCertRecorder(listen)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		a.mu.Lock()
		a.recorder = recorder
		a.mu.Unlock()
	})
}

// CertRecorderStats reports the counters and fingerprint of the certificate
// recorder.
func (a *Agent) CertRecorderStats() (CertRecorderStats, error) {
	var stats CertRecorderStats
	err := Guard(func() {
		a.mu.Lock()
		recorder := a.recorder
		a.mu.Unlock()
		if recorder == nil {
			a.tb.Fatalf("node: no certificate recorder has been started")
		}
		stats = recorder.Stats()
	})
	return stats, err
}

// StartFaultyRelay starts the faulty relay and returns its listen address.
func (a *Agent) StartFaultyRelay(spec AgentFaultyRelaySpec) (string, error) {
	var addr string
	err := Guard(func() {
		var cert tls.Certificate
		if len(spec.CertPEM) > 0 || len(spec.KeyPEM) > 0 {
			var err error
			cert, err = tls.X509KeyPair(spec.CertPEM, spec.KeyPEM)
			if err != nil {
				a.tb.Fatalf("node: parsing the faulty relay certificate: %v", err)
			}
		}

		a.mu.Lock()
		defer a.mu.Unlock()
		if a.faultyRelay != nil {
			a.tb.Fatalf("node: a faulty relay is already running")
		}
		a.faultySeq++
		logPath := filepath.Join(a.logDir, fmt.Sprintf("faultyrelay-%d.log", a.faultySeq))
		relay, err := StartFaultyRelay(FaultyRelaySpec{Listen: spec.Listen, Cert: cert, Address: spec.Address, LogPath: logPath})
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		a.faultyRelay = relay
		addr = relay.Addr()
	})
	if err != nil {
		return "", err
	}
	return addr, nil
}

// FaultyRelayControl applies one control to the running faulty relay.
func (a *Agent) FaultyRelayControl(req AgentFaultyRelayControl) (AgentFaultyRelayControlResult, error) {
	var result AgentFaultyRelayControlResult
	err := Guard(func() {
		a.mu.Lock()
		relay := a.faultyRelay
		a.mu.Unlock()
		if relay == nil {
			a.tb.Fatalf("node: no faulty relay has been started")
		}
		ok, count, err := applyFaultyRelayControl(relay, req)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		result.OK, result.Count = ok, count
	})
	if err != nil {
		return AgentFaultyRelayControlResult{}, err
	}
	return result, nil
}

// applyFaultyRelayControl applies one control to relay.
func applyFaultyRelayControl(relay *FaultyRelay, req AgentFaultyRelayControl) (bool, int, error) {
	switch req.Op {
	case "join_to":
		relay.JoinTo(req.DialID, req.TargetID)
	case "tamper":
		relay.Tamper(req.Offset)
	case "refuse":
		return false, 0, relay.Refuse(req.Endpoint, req.Refusal)
	case "redirect":
		return false, 0, relay.Redirect(req.Endpoint, req.Location)
	case "endpoints":
		relay.Endpoints(req.Endpoints)
	case "state_values":
		relay.StateValues(req.Values)
	case "fresh_dialer_tags":
		relay.FreshDialerTags(req.On)
	case "close_at_accept":
		relay.CloseAtAccept(req.On)
	case "answer_dials":
		relay.AnswerDials(req.On)
	case "hold_registrations":
		relay.HoldRegistrations(req.On)
	case "supersede":
		return relay.Supersede(req.ID), 0, nil
	case "registered":
		return relay.Registered(req.ID), 0, nil
	case "invalidate_key":
		return relay.InvalidateKey(req.APIKey, req.Code), 0, nil
	case "close_relayed":
		return false, relay.CloseRelayed(req.ID, req.CloseCode), nil
	default:
		return false, 0, fmt.Errorf("node: faulty relay: unknown control %q", req.Op)
	}
	return false, 0, nil
}

// FaultyRelayLegs lists the connections the running faulty relay accepted.
func (a *Agent) FaultyRelayLegs() ([]FaultyRelayLeg, error) {
	var legs []FaultyRelayLeg
	err := Guard(func() {
		a.mu.Lock()
		relay := a.faultyRelay
		a.mu.Unlock()
		if relay == nil {
			a.tb.Fatalf("node: no faulty relay has been started")
		}
		legs = relay.Legs()
	})
	if err != nil {
		return nil, err
	}
	return legs, nil
}

// StopFaultyRelay stops the faulty relay. It is a no-op when none runs.
func (a *Agent) StopFaultyRelay() error {
	return Guard(func() {
		a.mu.Lock()
		relay := a.faultyRelay
		a.faultyRelay = nil
		a.mu.Unlock()
		if relay == nil {
			return
		}
		if err := relay.Close(); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// SetDialProxy installs the dial proxy the agent's dial routes act on. The
// agent holds at most one: an earlier proxy is closed before the new one is
// installed, and Close closes the installed proxy.
func (a *Agent) SetDialProxy(p *DialProxy) {
	a.mu.Lock()
	old := a.dialProxy
	a.dialProxy = p
	a.mu.Unlock()
	if old != nil && old != p {
		_ = old.Close()
	}
}

// dialProxyOrFatal returns the installed dial proxy; when none is set it fails
// through tb, so Guard turns the call into an error naming the missing proxy.
func (a *Agent) dialProxyOrFatal() *DialProxy {
	a.mu.Lock()
	p := a.dialProxy
	a.mu.Unlock()
	if p == nil {
		a.tb.Fatalf("node: no dial proxy has been set")
	}
	return p
}

// AddDialRule adds a rule to the dial proxy and returns its id. A rule that
// cannot take effect is an error.
func (a *Agent) AddDialRule(rule DialRule) (string, error) {
	var id string
	err := Guard(func() {
		if err := validDialRule(rule); err != nil {
			a.tb.Fatalf("%v", err)
		}
		id = a.dialProxyOrFatal().AddRule(rule)
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// RemoveDialRule removes a rule from the dial proxy.
func (a *Agent) RemoveDialRule(id string) error {
	return Guard(func() { a.dialProxyOrFatal().RemoveRule(id) })
}

// SetDialHosts replaces the dial proxy's name table.
func (a *Agent) SetDialHosts(hosts map[string]string) error {
	return Guard(func() { a.dialProxyOrFatal().SetHosts(hosts) })
}

// DialConns lists the dial proxy's attempts and connections.
func (a *Agent) DialConns(target string, includeClosed, includeAgent bool) ([]DialConn, error) {
	var conns []DialConn
	err := Guard(func() { conns = a.dialProxyOrFatal().Conns(target, includeClosed, includeAgent) })
	if err != nil {
		return nil, err
	}
	return conns, nil
}

// ResetDialConns resets the selected open connections and reports how many.
func (a *Agent) ResetDialConns(match ConnMatch) (int, error) {
	var count int
	err := Guard(func() { count = a.dialProxyOrFatal().Reset(match) })
	if err != nil {
		return 0, err
	}
	return count, nil
}

// StallDialConns stalls the selected open connections and returns an id.
func (a *Agent) StallDialConns(match ConnMatch) (string, error) {
	var id string
	err := Guard(func() {
		p := a.dialProxyOrFatal()
		var err error
		id, err = p.Stall(match)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// UnstallDialConns releases a stall.
func (a *Agent) UnstallDialConns(id string) error {
	return Guard(func() { a.dialProxyOrFatal().Unstall(id) })
}

// RecordDialConns records connections to target dialed after the call.
func (a *Agent) RecordDialConns(target string, limit int) error {
	return Guard(func() { a.dialProxyOrFatal().Record(target, limit) })
}

// ScanDialConn scans a recorded connection for needles. An unknown or
// unrecorded connection is an error.
func (a *Agent) ScanDialConn(id string, needles [][]byte) ([]bool, error) {
	var found []bool
	err := Guard(func() {
		found = a.dialProxyOrFatal().Scan(id, needles)
		if found == nil {
			a.tb.Fatalf("node: dial proxy: no recorded connection %q", id)
		}
	})
	if err != nil {
		return nil, err
	}
	return found, nil
}

// DialConnTLSRecords parses a recorded direction of a connection as TLS.
func (a *Agent) DialConnTLSRecords(id, direction string) ([]TLSRecord, error) {
	records, _, err := a.DialConnTLSRecordsWithBytes(id, direction)
	return records, err
}

// DialConnTLSRecordsWithBytes is DialConnTLSRecords that also reports the
// recorded byte count of that direction at the same moment.
func (a *Agent) DialConnTLSRecordsWithBytes(id, direction string) ([]TLSRecord, int64, error) {
	var records []TLSRecord
	var recorded int64
	err := Guard(func() {
		p := a.dialProxyOrFatal()
		var err error
		records, recorded, err = p.TLSRecordsWithBytes(id, direction)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
	if err != nil {
		return nil, 0, err
	}
	return records, recorded, nil
}

// StartForward starts a forwarder under id and returns its listen address.
// Starting an id already in use fails.
func (a *Agent) StartForward(id string, spec ForwardSpec) (string, error) {
	var addr string
	err := Guard(func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.closed {
			a.tb.Fatalf("node: the agent is closed")
		}
		if id == "" {
			a.tb.Fatalf("node: forwarder id is empty")
		}
		if a.forwards == nil {
			a.forwards = make(map[string]*Forwarder)
		}
		if _, ok := a.forwards[id]; ok {
			a.tb.Fatalf("node: forwarder %q is already running", id)
		}
		forward, err := StartForwarder(spec)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		a.forwards[id] = forward
		addr = forward.Addr()
	})
	if err != nil {
		return "", err
	}
	return addr, nil
}

// ForwardConns lists the connections of the forwarder named id.
func (a *Agent) ForwardConns(id string) ([]ForwardConn, error) {
	var conns []ForwardConn
	err := Guard(func() {
		forward := a.forward(id)
		conns = forward.Conns()
	})
	if err != nil {
		return nil, err
	}
	return conns, nil
}

// ResetForwardConns resets the connections of the forwarder named id whose
// directions have not both ended and returns how many it reset.
func (a *Agent) ResetForwardConns(id string) (int, error) {
	var count int
	err := Guard(func() {
		forward := a.forward(id)
		count = forward.ResetConns()
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

// StopForward stops the forwarder named id. Naming an unknown id fails.
func (a *Agent) StopForward(id string) error {
	return Guard(func() {
		a.mu.Lock()
		forward, ok := a.forwards[id]
		if ok {
			delete(a.forwards, id)
		}
		a.mu.Unlock()
		if !ok {
			a.tb.Fatalf("node: no forwarder %q", id)
		}
		if err := forward.Close(); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// forward returns the running forwarder named id, failing when none runs.
func (a *Agent) forward(id string) *Forwarder {
	a.mu.Lock()
	defer a.mu.Unlock()
	forward := a.forwards[id]
	if forward == nil {
		a.tb.Fatalf("node: no forwarder %q", id)
	}
	return forward
}

// StartGateway starts a test gateway under id and returns its listen address.
// Starting an id already in use fails.
func (a *Agent) StartGateway(id string, cfg GatewayConfig) (string, error) {
	var addr string
	err := Guard(func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.closed {
			a.tb.Fatalf("node: the agent is closed")
		}
		if id == "" {
			a.tb.Fatalf("node: gateway id is empty")
		}
		if a.gateways == nil {
			a.gateways = make(map[string]*Gateway)
		}
		if _, ok := a.gateways[id]; ok {
			a.tb.Fatalf("node: gateway %q is already running", id)
		}
		gateway, err := StartGateway(cfg)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		a.gateways[id] = gateway
		addr = gateway.Addr()
	})
	if err != nil {
		return "", err
	}
	return addr, nil
}

// gateway returns the running gateway named id, failing when none runs.
func (a *Agent) gateway(id string) *Gateway {
	a.mu.Lock()
	defer a.mu.Unlock()
	gateway := a.gateways[id]
	if gateway == nil {
		a.tb.Fatalf("node: no gateway %q", id)
	}
	return gateway
}

// StopGateway stops the test gateway named id. Naming an unknown id fails.
func (a *Agent) StopGateway(id string) error {
	return Guard(func() {
		a.mu.Lock()
		gateway, ok := a.gateways[id]
		if ok {
			delete(a.gateways, id)
		}
		a.mu.Unlock()
		if !ok {
			a.tb.Fatalf("node: no gateway %q", id)
		}
		if err := gateway.Close(); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// GatewayRequests returns the request lines the test gateway named id read.
func (a *Agent) GatewayRequests(id string) ([]string, error) {
	var lines []string
	err := Guard(func() { lines = a.gateway(id).RequestLines() })
	if err != nil {
		return nil, err
	}
	return lines, nil
}

// GatewayRequestUpstreams returns the requests the test gateway named id
// forwarded, each with the client it arrived from and the local address of the
// upstream connection that carried it.
func (a *Agent) GatewayRequestUpstreams(id string) ([]GatewayRequestUpstream, error) {
	var pairs []GatewayRequestUpstream
	err := Guard(func() { pairs = a.gateway(id).RequestUpstreams() })
	if err != nil {
		return nil, err
	}
	if pairs == nil {
		pairs = []GatewayRequestUpstream{}
	}
	return pairs, nil
}

// GatewayUpstream returns the bytes the test gateway named id exchanged with
// its upstream, whether the recording dropped bytes at its limit, and, for each
// needle, whether the recording holds it; webSockets also decodes the payload
// of every WebSocket frame before searching.
func (a *Agent) GatewayUpstream(id string, needles []string, webSockets bool) (int64, bool, []bool, error) {
	var total int64
	var truncated bool
	var found []bool
	err := Guard(func() {
		gw := a.gateway(id)
		total = gw.UpstreamBytes()
		truncated = gw.UpstreamTruncated()
		bs := make([][]byte, len(needles))
		for i, n := range needles {
			bs[i] = []byte(n)
		}
		if webSockets {
			found = gw.ScanUpstreamWebSocket(bs)
			return
		}
		found = gw.ScanUpstream(bs)
	})
	if err != nil {
		return 0, false, nil, err
	}
	return total, truncated, found, nil
}

// GatewayLog returns the test gateway named id's access log.
func (a *Agent) GatewayLog(id string) ([]byte, error) {
	var log []byte
	err := Guard(func() { log = a.gateway(id).Log() })
	if err != nil {
		return nil, err
	}
	return log, nil
}

// GatewayBuffer switches stream buffering on the test gateway named id.
func (a *Agent) GatewayBuffer(id string, on bool) error {
	return Guard(func() { a.gateway(id).BufferStreams(on) })
}

// GatewayCut switches the idle cut on the test gateway named id.
func (a *Agent) GatewayCut(id string, idle time.Duration) error {
	return Guard(func() { a.gateway(id).CutStreamsAfter(idle) })
}

// GatewayStall stalls the connections of the test gateway named id that match
// and returns the stall's id.
func (a *Agent) GatewayStall(id string, match GatewayMatch) (string, error) {
	var stall string
	err := Guard(func() {
		var err error
		stall, err = a.gateway(id).Stall(match)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
	if err != nil {
		return "", err
	}
	return stall, nil
}

// GatewayUnstall releases a stall of the test gateway named id.
func (a *Agent) GatewayUnstall(id, stall string) error {
	return Guard(func() { a.gateway(id).Unstall(stall) })
}

// GatewayDrop installs a rule on the test gateway named id that drops requests
// matching dropMethod and dropPath until a request matching untilMethod and
// untilPath is recorded.
func (a *Agent) GatewayDrop(id, dropMethod, dropPath, untilMethod, untilPath string) error {
	return Guard(func() { a.gateway(id).DropUntil(dropMethod, dropPath, untilMethod, untilPath) })
}

// GatewayClearDrop removes the drop rule of the test gateway named id.
func (a *Agent) GatewayClearDrop(id string) error {
	return Guard(func() { a.gateway(id).ClearDrop() })
}

// GatewayForge switches the forged forwarding header on the test gateway named
// id.
func (a *Agent) GatewayForge(id, value string) error {
	return Guard(func() { a.gateway(id).ForgeHeader(value) })
}

// GatewayStrip switches forwarding-header stripping on the test gateway named
// id.
func (a *Agent) GatewayStrip(id string, on bool) error {
	return Guard(func() { a.gateway(id).StripHeader(on) })
}

// GatewayDelayUpgrade switches the upgrade-answer delay on the test gateway
// named id.
func (a *Agent) GatewayDelayUpgrade(id string, delay time.Duration) error {
	return Guard(func() { a.gateway(id).DelayUpgrade(delay) })
}

// GatewayPool switches the upstream pool of the test gateway named id. A
// negative size is answered as an error.
func (a *Agent) GatewayPool(id string, size int) error {
	return Guard(func() {
		if size < 0 {
			a.tb.Fatalf("node: gateway: negative upstream pool size")
		}
		a.gateway(id).PoolUpstream(size)
	})
}

// StartConnectProxy starts a user-space HTTP CONNECT proxy under id and returns
// its listen address. Starting an id already in use fails.
func (a *Agent) StartConnectProxy(id string, cfg ConnectProxyConfig) (string, error) {
	var addr string
	err := Guard(func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.closed {
			a.tb.Fatalf("node: the agent is closed")
		}
		if id == "" {
			a.tb.Fatalf("node: connect proxy id is empty")
		}
		if a.connectProxies == nil {
			a.connectProxies = make(map[string]*ConnectProxy)
		}
		if _, ok := a.connectProxies[id]; ok {
			a.tb.Fatalf("node: connect proxy %q is already running", id)
		}
		proxy, err := StartConnectProxy(cfg)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		a.connectProxies[id] = proxy
		addr = proxy.Addr()
	})
	if err != nil {
		return "", err
	}
	return addr, nil
}

// connectProxy returns the running connect proxy named id, failing when none
// runs.
func (a *Agent) connectProxy(id string) *ConnectProxy {
	a.mu.Lock()
	defer a.mu.Unlock()
	proxy := a.connectProxies[id]
	if proxy == nil {
		a.tb.Fatalf("node: no connect proxy %q", id)
	}
	return proxy
}

// StopConnectProxy stops the connect proxy named id. Naming an unknown id fails.
func (a *Agent) StopConnectProxy(id string) error {
	return Guard(func() {
		a.mu.Lock()
		proxy, ok := a.connectProxies[id]
		if ok {
			delete(a.connectProxies, id)
		}
		a.mu.Unlock()
		if !ok {
			a.tb.Fatalf("node: no connect proxy %q", id)
		}
		if err := proxy.Close(); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// ConnectProxyConnects returns the CONNECT records the connect proxy named id
// received.
func (a *Agent) ConnectProxyConnects(id string) ([]ConnectRecord, error) {
	var records []ConnectRecord
	err := Guard(func() { records = a.connectProxy(id).Connects() })
	if err != nil {
		return nil, err
	}
	if records == nil {
		records = []ConnectRecord{}
	}
	return records, nil
}

// Exec runs a one-off command as the node account.
func (a *Agent) Exec(argv []string, env map[string]string, timeout time.Duration) (AgentExecResult, error) {
	return a.execWithProgram(argv, "", env, timeout)
}

// ExecProgram is Exec with the command's argv[0] replaced by program, so the
// binary at argv[0] runs under a program name.
func (a *Agent) ExecProgram(argv []string, program string, env map[string]string, timeout time.Duration) (AgentExecResult, error) {
	return a.execWithProgram(argv, program, env, timeout)
}

func (a *Agent) execWithProgram(argv []string, program string, env map[string]string, timeout time.Duration) (AgentExecResult, error) {
	var result AgentExecResult
	err := Guard(func() { result = a.exec(argv, program, env, timeout) })
	if err != nil {
		return AgentExecResult{}, err
	}
	return result, nil
}

func (a *Agent) exec(argv []string, program string, env map[string]string, timeout time.Duration) AgentExecResult {
	if len(argv) == 0 {
		a.tb.Fatalf("node: exec needs a command")
	}
	if timeout <= 0 {
		timeout = agentExecBound
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var cmd *exec.Cmd
	if program != "" {
		cmd = progname.Command(ctx, argv[0], program, argv[1:]...)
	} else {
		cmd = exec.CommandContext(ctx, argv[0], argv[1:]...)
	}
	cmd.Dir = a.env.Home
	processEnv, perr := a.env.ProcessEnv(env)
	if perr != nil {
		a.tb.Fatalf("node: %v", perr)
	}
	cmd.Env = processEnv
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	result := AgentExecResult{}
	err := cmd.Run()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		result.ExitCode = 0
	case errors.As(err, &exitErr):
		result.ExitCode = exitErr.ExitCode()
	case ctx.Err() != nil:
		a.tb.Fatalf("node: %s did not finish within %s", argv[0], timeout)
	default:
		a.tb.Fatalf("node: running %s: %v", argv[0], err)
	}
	result.Stdout = stdout.String()
	result.Stderr = stderr.String()
	return result
}

func (a *Agent) session(id string) *agentSession {
	a.mu.Lock()
	s, ok := a.sessions[id]
	a.mu.Unlock()
	if !ok {
		a.tb.Fatalf("node: unknown session %q", id)
	}
	return s
}

func (s *agentSession) extra(n int) *MCPProc {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n < 1 || n > len(s.extras) {
		panic(FatalError{Msg: fmt.Sprintf("node: no extra MCP server process %d", n)})
	}
	return s.extras[n-1]
}

func (a *Agent) accountHome() string {
	if home := a.env.Extra["PEERS_TEST_HOME"]; home != "" {
		return home
	}
	return a.env.Home
}

func (a *Agent) writeAccountConfig(yaml string) {
	dir := filepath.Join(a.accountHome(), ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		a.tb.Fatalf("node: creating account directory %s: %v", dir, err)
	}
	path := filepath.Join(dir, "config.yaml")
	temp, err := os.CreateTemp(dir, ".config-*")
	if err != nil {
		a.tb.Fatalf("node: creating temporary configuration: %v", err)
	}
	tempPath := temp.Name()
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		_ = os.Remove(tempPath)
		a.tb.Fatalf("node: setting configuration mode: %v", err)
	}
	if _, err := temp.WriteString(yaml); err != nil {
		_ = temp.Close()
		_ = os.Remove(tempPath)
		a.tb.Fatalf("node: writing configuration: %v", err)
	}
	if err := temp.Close(); err != nil {
		_ = os.Remove(tempPath)
		a.tb.Fatalf("node: closing configuration: %v", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		_ = os.Remove(tempPath)
		a.tb.Fatalf("node: replacing configuration %s: %v", path, err)
	}
}

// ParseMode turns a control-protocol mode name into a fakesession mode.
func ParseMode(name string) (fakesession.Mode, error) {
	switch name {
	case "", "close-after-read":
		return fakesession.CloseAfterRead, nil
	case "hold-open":
		return fakesession.HoldOpen, nil
	case "close-immediately":
		return fakesession.CloseImmediately, nil
	default:
		return fakesession.CloseAfterRead, fmt.Errorf("node: unknown session mode %q", name)
	}
}

func transcriptAppendArg(arg any) TranscriptAppend {
	data, err := json.Marshal(arg)
	if err != nil {
		panic(FatalError{Msg: fmt.Sprintf("node: encoding transcript append argument: %v", err)})
	}
	var out TranscriptAppend
	if err := json.Unmarshal(data, &out); err != nil {
		panic(FatalError{Msg: fmt.Sprintf("node: decoding transcript append argument: %v", err)})
	}
	return out
}

func stringArg(arg any) string {
	value, ok := arg.(string)
	if !ok {
		panic(FatalError{Msg: fmt.Sprintf("node: expected a string argument, got %T", arg)})
	}
	return value
}

func boolArg(arg any) bool {
	value, ok := arg.(bool)
	if !ok {
		panic(FatalError{Msg: fmt.Sprintf("node: expected a bool argument, got %T", arg)})
	}
	return value
}

func intArg(arg any) int {
	switch value := arg.(type) {
	case float64:
		return int(value)
	case int:
		return value
	default:
		panic(FatalError{Msg: fmt.Sprintf("node: expected a number argument, got %T", arg)})
	}
}
