// Package ctl is the control protocol the host tests use to drive a resident
// node agent inside a container. It is plain HTTP/1.1 over a Unix socket, with
// one POST endpoint per operation and JSON requests and answers.
package ctl

import (
	"encoding/json"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/node"
)

// Envelope is the answer of every control request. A product failure, such as
// a tool error or a Broker that did not start, is part of Result; Error is
// reserved for a request the agent could not carry out.
type Envelope struct {
	// OK reports whether the agent carried out the request.
	OK bool `json:"ok"`
	// Result holds the endpoint's answer, encoded as JSON.
	Result json.RawMessage `json:"result,omitempty"`
	// Error is the message of a request the agent could not carry out.
	Error string `json:"error,omitempty"`
}

// SessionStartRequest starts one simulated session.
type SessionStartRequest struct {
	// Name is the session name written to the record.
	Name string `json:"name,omitempty"`
	// Status is the initial session status; empty leaves it unreported.
	Status string `json:"status,omitempty"`
	// ConfigDir is the Claude configuration directory; empty means $HOME/.claude.
	ConfigDir string `json:"config_dir,omitempty"`
	// ExportConfigDir exports CLAUDE_CONFIG_DIR to the MCP server process.
	ExportConfigDir bool `json:"export_config_dir,omitempty"`
	// Workdir is the MCP server process's working directory; empty means $HOME.
	Workdir string `json:"workdir,omitempty"`
	// Path overrides the peers binary that runs the MCP server; empty uses the
	// node's binary.
	Path string `json:"path,omitempty"`
	// Mode selects how accepted inbox connections are handled.
	Mode string `json:"mode,omitempty"`
	// BusyDelayMS delays reading each accepted connection by that many milliseconds.
	BusyDelayMS int64 `json:"busy_delay_ms,omitempty"`
	// NoBind writes only the registry record and binds no inbox socket.
	NoBind bool `json:"no_bind,omitempty"`
	// PID is the session process ID written to the record; zero lets the fake
	// choose one.
	PID int `json:"pid,omitempty"`
	// SessionID is the record's sessionId.
	SessionID string `json:"session_id,omitempty"`
	// StartedAt is the record's startedAt in Unix milliseconds; 0 leaves it to
	// the fake unless NoStartedAt is set.
	StartedAt int64 `json:"started_at,omitempty"`
	// NoStartedAt writes the record without startedAt, which gives a plain agent.
	NoStartedAt bool `json:"no_started_at,omitempty"`
	// JobID is the record's jobId.
	JobID string `json:"job_id,omitempty"`
	// SocketPath overrides the inbox socket path.
	SocketPath string `json:"socket_path,omitempty"`
	// NoSocketEnv suppresses CLAUDE_CODE_MESSAGING_SOCKET in the MCP environment.
	NoSocketEnv bool `json:"no_socket_env,omitempty"`
	// Env adds environment variables to the MCP server process.
	Env map[string]string `json:"env,omitempty"`
	// ExtraMCPArgs follow the mcp subcommand's own arguments.
	ExtraMCPArgs []string `json:"extra_mcp_args,omitempty"`
	// StartMCP starts an MCP server process with the session.
	StartMCP bool `json:"start_mcp,omitempty"`
	// Opencode, when set, makes the session an opencode one.
	Opencode *node.OpencodeSpec `json:"opencode,omitempty"`
}

// SessionInfo describes a started session.
type SessionInfo struct {
	// ID is the session identifier.
	ID string `json:"id"`
	// SocketPath is the inbox socket path.
	SocketPath string `json:"socket_path"`
	// ConfigDir is the Claude configuration directory in use.
	ConfigDir string `json:"config_dir"`
	// RecordPath is the path of the session registry record.
	RecordPath string `json:"record_path"`
	// FakePID is the pid of the simulated session.
	FakePID int `json:"fake_pid"`
	// MCPPID is the pid of the session's MCP server process; zero when none started.
	MCPPID int `json:"mcp_pid"`
}

// SessionIDRequest names a session.
type SessionIDRequest struct {
	// ID is the session identifier.
	ID string `json:"id"`
}

// SessionCallRequest invokes a tool on a session's MCP server process.
type SessionCallRequest struct {
	// ID is the session identifier.
	ID string `json:"id"`
	// Tool is the tool name to call.
	Tool string `json:"tool"`
	// Args holds the tool arguments.
	Args map[string]any `json:"args,omitempty"`
	// TimeoutMS bounds the tool call; zero uses the agent's default.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
	// Extra selects an additional MCP server process; zero is the session's main one.
	Extra int `json:"extra,omitempty"`
	// OpencodeSession names the opencode session id the call carries; empty
	// takes the session's default.
	OpencodeSession string `json:"opencode_session,omitempty"`
}

// SessionCallResult is one tool call.
type SessionCallResult struct {
	// IsError reports whether the tool returned an error result.
	IsError bool `json:"is_error"`
	// Text is the tool result text.
	Text string `json:"text"`
	// Structured is the structured tool result, when the tool returned one.
	Structured json.RawMessage `json:"structured,omitempty"`
	// ElapsedMS is the tool call's elapsed time in milliseconds.
	ElapsedMS int64 `json:"elapsed_ms"`
}

// SessionToolsResult lists the tools of a session's MCP server process, with
// the annotations tools/list returned for each.
type SessionToolsResult struct {
	// Tools is the tool listing.
	Tools []node.ToolInfo `json:"tools"`
}

// SessionFramesRequest asks for the frames a session recorded. A zero WaitN
// returns at once; otherwise the request waits for the WaitN-th frame.
type SessionFramesRequest struct {
	// ID is the session identifier.
	ID string `json:"id"`
	// WaitN is the frame count to wait for; zero returns at once.
	WaitN int `json:"wait_n,omitempty"`
	// TimeoutMS bounds the wait; zero uses the agent's default.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// SessionFrame is one frame recorded by a simulated session.
type SessionFrame struct {
	// Raw is the frame line without its trailing newline.
	Raw string `json:"raw,omitempty"`
	// Auth reports whether an authentication line preceded the frame.
	Auth bool `json:"auth,omitempty"`
	// AuthRaw is the authentication line without its trailing newline.
	AuthRaw string `json:"auth_raw,omitempty"`
	// MsgID is the frame's msg_id.
	MsgID string `json:"msg_id,omitempty"`
	// Type is the frame's type.
	Type string `json:"type,omitempty"`
	// FromName is the sender name decoded from the attribution envelope.
	FromName string `json:"from_name,omitempty"`
	// From is the frame's top-level from field.
	From string `json:"from,omitempty"`
	// SessionID is the frame's session_id field.
	SessionID string `json:"session_id,omitempty"`
	// Priority is the frame's priority field.
	Priority string `json:"priority,omitempty"`
	// Content is message.content verbatim, including any attribution envelope.
	Content string `json:"content,omitempty"`
	// Fields is the whole decoded frame; it is non-nil for every recorded frame.
	Fields map[string]any `json:"fields,omitempty"`
}

// SessionFramesResult is the answer of a frame wait.
type SessionFramesResult struct {
	// Frames are the recorded frames.
	Frames []SessionFrame `json:"frames"`
	// OK reports whether the requested frame had arrived.
	OK bool `json:"ok"`
}

// SessionFakeRequest applies one operation to a simulated session.
type SessionFakeRequest struct {
	// ID is the session identifier.
	ID string `json:"id"`
	// Op is the operation name.
	Op string `json:"op"`
	// Arg is the operation's argument.
	Arg any `json:"arg,omitempty"`
}

// SessionErrorsResult carries the background failures a simulated session
// recorded since the previous request.
type SessionErrorsResult struct {
	// Errors holds the recorded failure messages.
	Errors []string `json:"errors"`
}

// SessionMCPRequest applies one operation to a session's MCP server
// processes.
type SessionMCPRequest struct {
	// ID is the session identifier.
	ID string `json:"id"`
	// Op is the operation name, such as "stop" or "restart".
	Op string `json:"op"`
	// Signal is the signal name for a stop; empty means SIGINT.
	Signal string `json:"signal,omitempty"`
}

// SessionMCPResult reports the exit code and PID of an MCP server process
// operation.
type SessionMCPResult struct {
	// ExitCode is the stopped process's exit code for stop and stop_extra, and 0 for the other operations.
	ExitCode int `json:"exit_code"`
	// PID is the process's pid.
	PID int `json:"pid"`
}

// SessionMCPStackResult carries what a session's MCP server process wrote to
// standard error after SIGQUIT, including its goroutine dump. encoding/json
// carries the bytes base64 encoded.
type SessionMCPStackResult struct {
	// Data is the standard error content, or a note explaining why no dump was collected.
	Data []byte `json:"data"`
}

// InboxConnectionsResult reports the number of connected inbox peers.
type InboxConnectionsResult struct {
	// N is the number of connected peers.
	N int `json:"n"`
}

// SessionWaitNoConnectionsRequest waits until a simulated session tracks no
// inbox connection. It serves the end-to-end test harness only; no product
// code sends or answers it.
type SessionWaitNoConnectionsRequest struct {
	// ID is the session identifier.
	ID string `json:"id"`
	// TimeoutMS bounds the wait; zero checks once and does not wait.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// SessionWaitNoConnectionsResult reports whether the wait found no
// connections before its timeout.
type SessionWaitNoConnectionsResult struct {
	// OK reports whether no connection was tracked.
	OK bool `json:"ok"`
}

// BrokerStartRequest starts a Broker process.
type BrokerStartRequest struct {
	// Path overrides the peers binary; empty uses the node's binary.
	Path string `json:"path,omitempty"`
	// Args follow the run words on the command line.
	Args []string `json:"args,omitempty"`
	// ConfigYAML is the Broker configuration written before start.
	ConfigYAML string `json:"config_yaml,omitempty"`
	// Env adds environment variables to the Broker process.
	Env map[string]string `json:"env,omitempty"`
	// BoundMS bounds the wait for the Broker to become ready; zero uses the default wait bound of 13 seconds.
	BoundMS int64 `json:"bound_ms,omitempty"`
}

// BrokerStartResult reports how a Broker start ended.
type BrokerStartResult struct {
	// Running reports whether the Broker answered on its local socket before the bound expired.
	Running bool `json:"running"`
	// PID is the Broker's pid when it is running.
	PID int `json:"pid,omitempty"`
	// ExitCode is the Broker's exit code when it exited.
	ExitCode int `json:"exit_code,omitempty"`
	// StderrLast is the last line of the log that starts with the Broker failure prefix, without it; empty when the log has none.
	StderrLast string `json:"stderr_last,omitempty"`
}

// BrokerSignalRequest sends a signal to the current Broker.
type BrokerSignalRequest struct {
	// Signal is the signal name or number.
	Signal string `json:"signal"`
}

// BrokerWaitRequest waits for the current Broker to exit.
type BrokerWaitRequest struct {
	// BoundMS bounds the wait for the exit.
	BoundMS int64 `json:"bound_ms,omitempty"`
}

// BrokerSettleRequest stops the current Broker when it still runs and waits
// until the account lock is free.
type BrokerSettleRequest struct {
	// BoundMS bounds the wait for the Broker to exit and then for the lock to be
	// free; zero uses the agent's default.
	BoundMS int64 `json:"bound_ms,omitempty"`
}

// BrokerWaitResult reports the Broker exit code.
type BrokerWaitResult struct {
	// ExitCode is the Broker's exit code.
	ExitCode int `json:"exit_code"`
}

// BrokerLogRequest asks for the current Broker log, or every log so far.
type BrokerLogRequest struct {
	// All asks for every log rather than only the current one.
	All bool `json:"all,omitempty"`
}

// BrokerLogResult carries the log bytes, base64 encoded by encoding/json.
type BrokerLogResult struct {
	// Data holds the log bytes.
	Data []byte `json:"data"`
}

// LocalRequest calls one RPC of the local interface. Key is used by
// get_config, Since and Limit by audit.
type LocalRequest struct {
	// RPC is the local interface RPC: hello, list_brokers, status, get_config or audit.
	RPC string `json:"rpc"`
	// Key is the get_config key.
	Key string `json:"key,omitempty"`
	// Since is the RFC 3339 lower bound for audit; empty sets no lower bound.
	Since string `json:"since,omitempty"`
	// Limit caps the audit events returned; zero means no limit.
	Limit uint32 `json:"limit,omitempty"`
}

// LocalResult carries a protojson response, a protojson ErrorDetail, or the
// audit events in order.
type LocalResult struct {
	// Response is the protojson RPC response.
	Response json.RawMessage `json:"response,omitempty"`
	// ErrorDetail is the protojson error detail when the RPC failed.
	ErrorDetail json.RawMessage `json:"error_detail,omitempty"`
	// Events holds one protojson object per audit event.
	Events []json.RawMessage `json:"events,omitempty"`
}

// ProcsRequest selects the processes to list.
type ProcsRequest struct {
	// Kind selects "broker", "mcp" or "all".
	Kind string `json:"kind"`
}

// ProcInfo is one process as the agent sees it.
type ProcInfo struct {
	// PID is the process id.
	PID int `json:"pid"`
	// PPID is the parent process id.
	PPID int `json:"ppid"`
	// SID is the session id.
	SID int `json:"sid"`
	// UID is the owner's user id.
	UID int `json:"uid"`
	// Args are the process arguments.
	Args []string `json:"args,omitempty"`
	// Env holds the process environment.
	Env map[string]string `json:"env,omitempty"`
}

// WorkspaceRequest creates a workspace.
type WorkspaceRequest struct {
	// Kind selects "git", "project" or "plain".
	Kind string `json:"kind"`
	// Origin is the git origin URL.
	Origin string `json:"origin,omitempty"`
	// ProjectYAML is the project configuration written into the workspace.
	ProjectYAML string `json:"project_yaml,omitempty"`
}

// WorkspaceResult carries the workspace path.
type WorkspaceResult struct {
	// Path is the created workspace's path.
	Path string `json:"path"`
}

// FileReadRequest reads a file.
type FileReadRequest struct {
	// Path is the file to read, confined to the account home and /tmp.
	Path string `json:"path"`
}

// FileReadResult carries the file bytes. A missing file has a null Data and
// Missing set.
type FileReadResult struct {
	// Data holds the file bytes.
	Data []byte `json:"data"`
	// Missing reports that the file does not exist.
	Missing bool `json:"missing,omitempty"`
}

// FileWriteRequest writes a file.
type FileWriteRequest struct {
	// Path is the file to write, confined to the account home and /tmp.
	Path string `json:"path"`
	// Data holds the file bytes.
	Data []byte `json:"data"`
	// Mode is the file mode; zero uses 0600.
	Mode uint32 `json:"mode,omitempty"`
}

// FileListRequest lists a directory.
type FileListRequest struct {
	// Path is the directory to list, confined to the account home and /tmp.
	Path string `json:"path"`
}

// FileListResult carries the directory entry names.
type FileListResult struct {
	// Names are the directory entry names.
	Names []string `json:"names"`
}

// PortHoldRequest holds a TCP port.
type PortHoldRequest struct {
	// Addr is the address to hold, in host:port form.
	Addr string `json:"addr"`
}

// PortHoldResult names the held port and the address it is bound to.
type PortHoldResult struct {
	// ID names the held port.
	ID string `json:"id"`
	// Addr is the address it is bound to.
	Addr string `json:"addr"`
}

// PortReleaseRequest releases a held port.
type PortReleaseRequest struct {
	// ID names the held port.
	ID string `json:"id"`
}

// ProbeTCPRequest asks whether a TCP address is reachable.
type ProbeTCPRequest struct {
	// Addr is the address to probe, in host:port form.
	Addr string `json:"addr"`
	// TimeoutMS bounds the probe; zero uses the agent's default.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// ProbeTCPResult reports reachability.
type ProbeTCPResult struct {
	// OK reports whether the dial succeeded.
	OK bool `json:"ok"`
}

// ConnOpenRequest opens a TCP connection and keeps it.
type ConnOpenRequest struct {
	// Addr is the address to dial, in host:port form.
	Addr string `json:"addr"`
}

// ConnOpenResult names the open connection.
type ConnOpenResult struct {
	// ID names the open connection.
	ID string `json:"id"`
}

// ConnAliveRequest checks an open connection.
type ConnAliveRequest struct {
	// ID names the open connection.
	ID string `json:"id"`
}

// ConnAliveResult reports whether the connection still carries data.
type ConnAliveResult struct {
	// Alive reports whether a read still succeeded.
	Alive bool `json:"alive"`
}

// ConnClosedResult reports whether the connection's peer closed it.
type ConnClosedResult struct {
	// Closed reports whether a read reached end of file or failed.
	Closed bool `json:"closed"`
}

// ConnWriteRequest writes bytes on a connection ConnOpen opened.
type ConnWriteRequest struct {
	// ID names the open connection.
	ID string `json:"id"`
	// Data holds the bytes to write.
	Data []byte `json:"data"`
}

// ConnWriteResult is empty.
type ConnWriteResult struct{}

// FloodStartRequest starts a flood of bare TCP connections from a node. Each
// of Sources distinct loopback source addresses holds PerSource connections.
type FloodStartRequest struct {
	// Addr is the listener in host:port form.
	Addr string `json:"addr"`
	// Sources is the number of distinct loopback source addresses, from 1 to 200, starting at 127.0.0.2.
	Sources int `json:"sources"`
	// PerSource is the number of connections each source holds at once, from 1 to 1024.
	PerSource int `json:"per_source"`
}

// FloodStatsResult reports one reading of a running flood.
type FloodStatsResult struct {
	// Dialed is the number of completed dials.
	Dialed int64 `json:"dialed"`
	// Open is the number of connections still held open.
	Open int64 `json:"open"`
	// MaxOpen is the largest number held open at once.
	MaxOpen int64 `json:"max_open"`
	// Closed is the number of connections the listener closed, not counting those the flood closed itself when it stopped.
	Closed int64 `json:"closed"`
}

// ProbeHelloRequest sends a Hello to a Broker without a pairing key.
type ProbeHelloRequest struct {
	// Addr is the Broker's link address.
	Addr string `json:"addr"`
	// TimeoutMS bounds the probe; zero uses the agent's default.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// ProbeHelloResult carries the reject reason name.
type ProbeHelloResult struct {
	// Reason is the reject reason name.
	Reason string `json:"reason"`
}

// RelayStartRequest starts the man-in-the-middle relay.
type RelayStartRequest struct {
	// Listen is the relay's listen address.
	Listen string `json:"listen"`
	// Upstream is the address the relay forwards to.
	Upstream string `json:"upstream"`
}

// RelayStatsResult reports what the relay forwarded.
type RelayStatsResult struct {
	// Streams is the number of streams served.
	Streams int `json:"streams"`
	// FramesUp is the number of frames forwarded upstream.
	FramesUp int `json:"frames_up"`
	// FramesDown is the number of frames forwarded downstream.
	FramesDown int `json:"frames_down"`
}

// CertRecorderStartRequest starts the certificate recorder.
type CertRecorderStartRequest struct {
	// Listen is the recorder's listen address.
	Listen string `json:"listen"`
}

// CertRecorderStatsResult reports what the certificate recorder has seen.
type CertRecorderStatsResult struct {
	// Handshakes is the number of TLS handshakes begun.
	Handshakes int `json:"handshakes"`
	// ClientCertificates is the number of handshakes in which the client
	// presented at least one certificate.
	ClientCertificates int `json:"client_certificates"`
	// BytesAfterHandshake is the number of bytes read after a completed
	// handshake.
	BytesAfterHandshake int64 `json:"bytes_after_handshake"`
	// Fingerprint is the recorder's own certificate fingerprint.
	Fingerprint string `json:"fingerprint"`
}

// RelayProcStartRequest starts the product relay process.
type RelayProcStartRequest struct {
	// Args follow the run words on the command line.
	Args []string `json:"args,omitempty"`
	// Env adds environment variables to the relay process.
	Env map[string]string `json:"env,omitempty"`
	// StatusFile is the status record whose pid proves the relay is ready.
	StatusFile string `json:"status_file"`
	// BoundMS bounds the wait for readiness; zero uses 20 seconds.
	BoundMS int64 `json:"bound_ms,omitempty"`
}

// RelayProcStartResult reports how a relay start ended.
type RelayProcStartResult struct {
	// Running reports whether the relay wrote a status record naming its own pid.
	Running bool `json:"running"`
	// PID is the relay's pid.
	PID int `json:"pid,omitempty"`
	// ExitCode is the relay's exit code when it exited before becoming ready.
	ExitCode int `json:"exit_code,omitempty"`
	// StderrLast is the last relay failure line from its log, without the prefix.
	StderrLast string `json:"stderr_last,omitempty"`
}

// RelayProcSignalRequest sends a signal to the current relay process.
type RelayProcSignalRequest struct {
	// Signal is the signal name or number.
	Signal string `json:"signal"`
}

// RelayProcWaitRequest waits for the current relay process to exit.
type RelayProcWaitRequest struct {
	// BoundMS bounds the wait; zero uses 20 seconds.
	BoundMS int64 `json:"bound_ms,omitempty"`
}

// RelayProcWaitResult reports the relay exit code.
type RelayProcWaitResult struct {
	// ExitCode is the relay's exit code.
	ExitCode int `json:"exit_code"`
}

// RelayProcLogRequest asks for the current relay log, or every log so far.
type RelayProcLogRequest struct {
	// All asks for every log rather than only the current one.
	All bool `json:"all,omitempty"`
}

// RelayProcLogResult carries the log bytes, base64 encoded by encoding/json.
type RelayProcLogResult struct {
	// Data holds the log bytes.
	Data []byte `json:"data"`
}

// RelayProbeRequest probes a relay from a node.
type RelayProbeRequest struct {
	// Addr is the relay's host:port.
	Addr string `json:"addr"`
	// ServerName is the name verified in the relay's certificate; empty uses the host of Addr.
	ServerName string `json:"server_name,omitempty"`
	// RootCAsPEM holds the roots the chain is verified against; empty uses the node's system bundle and trust directory.
	RootCAsPEM []byte `json:"root_cas_pem,omitempty"`
	// TrustSelfSigned also accepts a leaf that is self-issued and names the
	// server name or the host of Addr.
	TrustSelfSigned bool `json:"trust_self_signed,omitempty"`
	// NoALPN offers no ALPN protocol.
	NoALPN bool `json:"no_alpn,omitempty"`
	// ALPN lists the protocols the probe offers, in preference order; empty
	// offers http/1.1. NoALPN overrides it.
	ALPN []string `json:"alpn,omitempty"`
	// APIKey authenticates the request the probe sends; empty sends GET
	// /v2/info, a key with no DialID sends GET /v2/me.
	APIKey string `json:"api_key,omitempty"`
	// DialID names the rendezvous id of the dial the probe sends when both
	// APIKey and DialID are set.
	DialID string `json:"dial_id,omitempty"`
	// TimeoutMS bounds the probe; zero uses the agent's default.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// RelayProbeResult reports what a relay probe observed.
type RelayProbeResult struct {
	// HandshakeErr is the dial, TLS or verification failure; empty when the
	// handshake completed and the relay was verified.
	HandshakeErr string `json:"handshake_err,omitempty"`
	// ALPN is the negotiated ALPN protocol.
	ALPN string `json:"alpn,omitempty"`
	// LeafSelfSigned reports whether the leaf is self-issued and carries a
	// valid signature by its own key.
	LeafSelfSigned bool `json:"leaf_self_signed,omitempty"`
	// LeafNotAfter is the end of the leaf's validity period.
	LeafNotAfter time.Time `json:"leaf_not_after,omitempty"`
	// LeafSHA256 is the hex SHA-256 of the leaf's DER encoding.
	LeafSHA256 string `json:"leaf_sha256,omitempty"`
	// LeafHosts are the names the leaf carries.
	LeafHosts []string `json:"leaf_hosts,omitempty"`
	// Answer is "ok" for a 2xx answer, the error code of an error answer,
	// "closed", "timeout", or "bad answer" for one that does not decode.
	Answer string `json:"answer,omitempty"`
	// Status is the HTTP status of the answer; zero when there was none.
	Status int `json:"status,omitempty"`
	// RetryAfterMS is the error answer's retry_after_ms.
	RetryAfterMS int64 `json:"retry_after_ms,omitempty"`
	// Versions is the versions GET /v2/info returned.
	Versions []int `json:"versions,omitempty"`
	// User, KeyID and Address are what GET /v2/me returned.
	User    string `json:"user,omitempty"`
	KeyID   string `json:"key_id,omitempty"`
	Address string `json:"address,omitempty"`
	// Limits are the relay user's limits GET /v2/me returned.
	Limits relayproto.MeLimits `json:"limits,omitempty"`
}

// FaultyRelayStartRequest starts the faulty relay on a node.
type FaultyRelayStartRequest struct {
	// Listen is the TCP address the faulty relay accepts connections on.
	Listen string `json:"listen"`
	// CertPEM and KeyPEM are the certificate the faulty relay presents; empty
	// serves plain HTTP/1.1.
	CertPEM []byte `json:"cert_pem"`
	KeyPEM  []byte `json:"key_pem"`
	// Address is the canonical address the relay states; empty uses the bound
	// listen address.
	Address string `json:"address,omitempty"`
}

// FaultyRelayStartResult reports the faulty relay's listen address.
type FaultyRelayStartResult struct {
	// Addr is the address the faulty relay listens on.
	Addr string `json:"addr"`
}

// FaultyRelayControlRequest applies one control to the faulty relay.
type FaultyRelayControlRequest struct {
	// Op names the control: join_to, tamper, refuse, redirect, endpoints,
	// state_values, fresh_dialer_tags, close_at_accept, answer_dials,
	// hold_registrations, supersede, registered, invalidate_key or
	// close_relayed.
	Op string `json:"op"`
	// DialID and TargetID are the ids of a join_to rule; DialID is also the
	// value state_values states in place of the dial id.
	DialID   string `json:"dial_id,omitempty"`
	TargetID string `json:"target_id,omitempty"`
	// Offset is the tamper offset; a negative value turns tampering off.
	Offset int64 `json:"offset,omitempty"`
	// Endpoint names the endpoint a refuse or redirect rule applies to.
	Endpoint string `json:"endpoint,omitempty"`
	// Code is the error code of a refuse rule or the code invalidate_key
	// answers with; Limit, Cause, Detail, CanonicalAddress, RetryAfterMS,
	// Supported and Status are the rest of the refusal a refuse rule answers
	// with, and Status zero takes the status of Code.
	Code             string `json:"code,omitempty"`
	Limit            string `json:"limit,omitempty"`
	Cause            string `json:"cause,omitempty"`
	Detail           string `json:"detail,omitempty"`
	CanonicalAddress string `json:"canonical_address,omitempty"`
	RetryAfterMS     int64  `json:"retry_after_ms,omitempty"`
	Supported        []int  `json:"supported,omitempty"`
	Status           int    `json:"status,omitempty"`
	// Location is the redirect target; empty removes the rule.
	Location string `json:"location,omitempty"`
	// Endpoints are the data-plane endpoints later answers state; nil restores
	// the default.
	Endpoints []FaultyEndpoint `json:"endpoints,omitempty"`
	// User and Address are the values state_values states in place of the
	// relay's own.
	User    string `json:"user,omitempty"`
	Address string `json:"address,omitempty"`
	// On turns fresh_dialer_tags, close_at_accept, answer_dials or
	// hold_registrations on or off.
	On bool `json:"on,omitempty"`
	// ID names the registration supersede, registered and close_relayed act on.
	ID string `json:"id,omitempty"`
	// APIKey names the key invalidate_key invalidates.
	APIKey string `json:"api_key,omitempty"`
	// CloseCode is the close code close_relayed closes with.
	CloseCode uint16 `json:"close_code,omitempty"`
}

// FaultyEndpoint is one data-plane endpoint a dial answer, accept answer or
// dial event states.
type FaultyEndpoint struct {
	// Protocol is the endpoint's protocol name.
	Protocol string `json:"protocol"`
	// URL is the endpoint's URL.
	URL string `json:"url"`
}

// FaultyRelayControlResult reports the answer of a control.
type FaultyRelayControlResult struct {
	// OK is the answer of supersede, registered and invalidate_key.
	OK bool `json:"ok"`
	// Count is the number of connections close_relayed closed.
	Count int `json:"count,omitempty"`
}

// FaultyRelayLeg is one request or data connection the faulty relay handled.
type FaultyRelayLeg struct {
	// At is the request's arrival time.
	At time.Time `json:"at"`
	// Remote is the TCP peer.
	Remote string `json:"remote"`
	// Kind is the endpoint name, or none for a connection that sent no complete
	// request.
	Kind string `json:"kind"`
	// APIKey is the bearer key presented; empty for connect.
	APIKey string `json:"api_key,omitempty"`
	// RendezvousID is the id a registration or dial named.
	RendezvousID string `json:"rendezvous_id,omitempty"`
	// DeclineReason is the reason a target's decline stated.
	DeclineReason string `json:"decline_reason,omitempty"`
	// Answer is the status and code, closed, or closed at accept.
	Answer string `json:"answer,omitempty"`
}

// FaultyRelayLegsResult lists the connections the faulty relay accepted.
type FaultyRelayLegsResult struct {
	// Legs are the accepted connections in arrival order.
	Legs []FaultyRelayLeg `json:"legs"`
}

// DialProxyAddRuleRequest adds a dial proxy rule.
type DialProxyAddRuleRequest struct {
	// Targets name requested host:port pairs, host names or IP addresses.
	Targets []string `json:"targets"`
	// Action is "refuse", "hold" or "reset_on_data".
	Action string `json:"action"`
	// Purpose, when non-empty, limits the rule to connections dialed with
	// exactly that purpose.
	Purpose string `json:"purpose,omitempty"`
}

// DialProxyAddRuleResult reports the new rule's id.
type DialProxyAddRuleResult struct {
	// ID names the rule to remove.
	ID string `json:"id"`
}

// DialProxyRemoveRuleRequest removes a dial proxy rule.
type DialProxyRemoveRuleRequest struct {
	// ID is the rule to remove.
	ID string `json:"id"`
}

// DialProxyRemoveRuleResult is empty.
type DialProxyRemoveRuleResult struct{}

// DialProxySetHostsRequest replaces the dial proxy's name table.
type DialProxySetHostsRequest struct {
	// Hosts maps a name to an address.
	Hosts map[string]string `json:"hosts"`
}

// DialProxySetHostsResult is empty.
type DialProxySetHostsResult struct{}

// DialProxyMatch selects dial proxy connections; an empty field matches all.
type DialProxyMatch struct {
	ID     string `json:"id,omitempty"`
	Local  string `json:"local,omitempty"`
	Remote string `json:"remote,omitempty"`
	Target string `json:"target,omitempty"`
	// Purpose, when non-empty, limits the match to connections dialed with that
	// purpose; empty matches connections with and without one.
	Purpose string `json:"purpose,omitempty"`
}

// DialProxyConn is one dial proxy attempt or connection.
type DialProxyConn struct {
	// ID names the attempt.
	ID string `json:"id"`
	// Network is tcp, tcp4 or tcp6.
	Network string `json:"network"`
	// Target is the requested host:port.
	Target string `json:"target"`
	// Local and Remote are the upstream addresses once connected.
	Local  string `json:"local,omitempty"`
	Remote string `json:"remote,omitempty"`
	// Outcome, State and CloseBy carry the dial proxy's value sets.
	Outcome string `json:"outcome,omitempty"`
	State   string `json:"state"`
	CloseBy string `json:"close_by,omitempty"`
	// Origin is "product" or "agent"; PID is the dialing process.
	Origin string `json:"origin"`
	PID    int    `json:"pid,omitempty"`
	// Purpose is the purpose the dial carried, or "" when it carried none.
	Purpose string `json:"purpose,omitempty"`
	// At, ConnectedAt and ClosedAt are the attempt's times.
	At          time.Time `json:"at"`
	ConnectedAt time.Time `json:"connected_at"`
	ClosedAt    time.Time `json:"closed_at"`
	// BytesUp, BytesDown and BytesHeld are the byte counts.
	BytesUp   int64 `json:"bytes_up"`
	BytesDown int64 `json:"bytes_down"`
	BytesHeld int64 `json:"bytes_held"`
}

// DialProxyConnsRequest lists the dial proxy's connections.
type DialProxyConnsRequest struct {
	// Target filters by host:port, IP:port, IP or host; empty matches all.
	Target string `json:"target,omitempty"`
	// IncludeClosed includes connections that have closed.
	IncludeClosed bool `json:"include_closed,omitempty"`
	// IncludeAgent includes dials made through the agent's own Dial.
	IncludeAgent bool `json:"include_agent,omitempty"`
}

// DialProxyConnsResult lists the dial proxy's connections.
type DialProxyConnsResult struct {
	// Conns are the attempts in arrival order.
	Conns []DialProxyConn `json:"conns"`
}

// DialProxyResetRequest resets the selected connections.
type DialProxyResetRequest struct {
	// Match selects the connections.
	Match DialProxyMatch `json:"match"`
}

// DialProxyResetResult reports how many connections were reset.
type DialProxyResetResult struct {
	// Count is the number reset.
	Count int `json:"count"`
}

// DialProxyStallRequest stalls the selected connections.
type DialProxyStallRequest struct {
	// Match selects the connections.
	Match DialProxyMatch `json:"match"`
}

// DialProxyStallResult reports the stall's id.
type DialProxyStallResult struct {
	// ID names the stall to release.
	ID string `json:"id"`
}

// DialProxyUnstallRequest releases a stall.
type DialProxyUnstallRequest struct {
	// ID is the stall to release.
	ID string `json:"id"`
}

// DialProxyUnstallResult is empty.
type DialProxyUnstallResult struct{}

// DialProxyRecordRequest records connections to a target dialed after it.
type DialProxyRecordRequest struct {
	// Target records connections to it; empty records all.
	Target string `json:"target,omitempty"`
	// Limit is the bytes recorded per direction; 0 records 4 MiB.
	Limit int `json:"limit"`
}

// DialProxyRecordResult is empty.
type DialProxyRecordResult struct{}

// DialProxyScanRequest scans a recorded connection for needles.
type DialProxyScanRequest struct {
	// ID is the connection to scan.
	ID string `json:"id"`
	// Needles are the byte strings to look for.
	Needles [][]byte `json:"needles"`
}

// DialProxyScanResult reports for each needle whether it was found.
type DialProxyScanResult struct {
	// Found has one entry per needle.
	Found []bool `json:"found"`
}

// DialProxyTLSRecordsRequest parses a recorded direction as TLS records.
type DialProxyTLSRecordsRequest struct {
	// ID is the connection to parse.
	ID string `json:"id"`
	// Direction is "up" or "down".
	Direction string `json:"direction"`
}

// DialProxyTLSRecord is one parsed TLS record.
type DialProxyTLSRecord struct {
	// Type is the record content type.
	Type uint8 `json:"type"`
	// Version is the record layer version.
	Version uint16 `json:"version"`
	// Length is the declared body length.
	Length int `json:"length"`
}

// DialProxyTLSRecordsResult lists the parsed TLS records.
type DialProxyTLSRecordsResult struct {
	// Records are the records in order.
	Records []DialProxyTLSRecord `json:"records"`
	// Bytes is the number of recorded bytes in the direction at the moment the
	// records were parsed, so a caller can tell a complete recording from one
	// whose last record is still being written.
	Bytes int64 `json:"bytes"`
}

// ForwardStartRequest starts a forwarder on a node under an id.
type ForwardStartRequest struct {
	// ID names the forwarder on this node; starting an id already in use fails.
	ID string `json:"id"`
	// Listen is the TCP address the forwarder accepts connections on; port 0
	// picks one.
	Listen string `json:"listen"`
	// Upstream is the TCP address each accepted connection is dialed to.
	Upstream string `json:"upstream"`
}

// ForwardStartResult reports the forwarder's listen address.
type ForwardStartResult struct {
	// Addr is the address the forwarder listens on.
	Addr string `json:"addr"`
}

// ForwardStopRequest stops a forwarder by id.
type ForwardStopRequest struct {
	// ID names the forwarder to stop.
	ID string `json:"id"`
}

// ForwardConnsRequest lists the connections of a forwarder by id.
type ForwardConnsRequest struct {
	// ID names the forwarder.
	ID string `json:"id"`
}

// ForwardConn is one connection a forwarder accepted.
type ForwardConn struct {
	// Remote is the downstream peer's address.
	Remote string `json:"remote"`
	// UpstreamLocal is the local address of the connection dialed to the
	// upstream, which is the address the upstream end sees as its peer.
	UpstreamLocal string `json:"upstream_local"`
	// Accepted is the TCP accept time.
	Accepted time.Time `json:"accepted"`
	// Up is the bytes copied from the downstream to the upstream.
	Up int64 `json:"up"`
	// Down is the bytes copied from the upstream to the downstream.
	Down int64 `json:"down"`
	// Open is true while the upstream is being dialed and, once connected,
	// until either direction ends. It is false after a failed dial.
	Open bool `json:"open"`
}

// ForwardConnsResult lists a forwarder's connections in accept order.
type ForwardConnsResult struct {
	// Conns are the accepted connections in accept order.
	Conns []ForwardConn `json:"conns"`
}

// ForwardResetRequest resets a forwarder's connections whose directions have
// not both ended by id.
type ForwardResetRequest struct {
	// ID names the forwarder.
	ID string `json:"id"`
}

// ForwardResetResult reports how many connections were reset.
type ForwardResetResult struct {
	// Count is the number of connections that were reset.
	Count int `json:"count"`
}

// RelayDialerStartRequest starts the test relay dialer on a node.
type RelayDialerStartRequest struct {
	// Relay is the relay's host:port.
	Relay string `json:"relay"`
	// Name is the configuration entry name; empty uses "dialer".
	Name string `json:"name,omitempty"`
	// APIKey is the relay user's key.
	APIKey string `json:"api_key,omitempty"`
	// ID is the rendezvous id to dial.
	ID string `json:"id"`
	// Mode is "hold" or "hello".
	Mode string `json:"mode"`
	// Hold is how many connections hold mode keeps at once.
	Hold int `json:"hold,omitempty"`
	// NoRedial stops a hold loop after its connection closes.
	NoRedial bool `json:"no_redial,omitempty"`
	// StaggerMS delays each hold loop's first dial by its index times this value.
	StaggerMS int64 `json:"stagger_ms,omitempty"`
	// TimeoutMS bounds one hello-mode run; zero uses 20 seconds.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
	// KeyPEM, when set with CertPEM, gives the identity the dialer presents
	// instead of a fresh one.
	KeyPEM []byte `json:"key_pem,omitempty"`
	// CertPEM, when set with KeyPEM, is the TLS certificate the dialer presents.
	CertPEM []byte `json:"cert_pem,omitempty"`
	// Purpose is the dial's declared connection type: link or file.
	Purpose string `json:"purpose,omitempty"`
	// FirstFrame is the first link frame hello mode sends: hello or data_open.
	FirstFrame string `json:"first_frame,omitempty"`
	// OfferID is the offer id a data_open first frame carries.
	OfferID string `json:"offer_id,omitempty"`
}

// RelayDialerConn is one connection a hold-mode dialer opened and how it ended.
type RelayDialerConn struct {
	// ID names the connection within the dialer.
	ID string `json:"id"`
	// OpenedAt is when the relay joined the dial.
	OpenedAt time.Time `json:"opened_at"`
	// ClosedAt is when the connection ended; zero while it is open.
	ClosedAt time.Time `json:"closed_at,omitempty"`
	// CloseReason is the error that ended the connection.
	CloseReason string `json:"close_reason,omitempty"`
}

// RelayDialerStatusResult reports what the test relay dialer holds.
type RelayDialerStatusResult struct {
	// Open is the number of connections hold mode holds.
	Open int `json:"open"`
	// Reject is the Reject reason name hello mode received.
	Reject string `json:"reject,omitempty"`
	// Fingerprint is the certificate fingerprint hello mode presented.
	Fingerprint string `json:"fingerprint,omitempty"`
	// Done reports that hello mode finished.
	Done bool `json:"done,omitempty"`
	// Error is the failure hello mode ended with, if any.
	Error string `json:"error,omitempty"`
	// Conns are the connections hold mode opened, in open order; the oldest
	// closed records beyond a fixed limit are dropped and every open one is kept.
	Conns []RelayDialerConn `json:"conns,omitempty"`
}

// RelayClientIdentityRequest creates or returns a named Ed25519 identity.
type RelayClientIdentityRequest struct {
	// Name names the identity.
	Name string `json:"name"`
}

// RelayClientIdentityResult reports the identity's fingerprint.
type RelayClientIdentityResult struct {
	// Fingerprint is the SHA-256 of the identity's SubjectPublicKeyInfo, in
	// lowercase hexadecimal.
	Fingerprint string `json:"fingerprint"`
}

// RelayClientRequest describes the one HTTP request a leg of kind "request"
// sends.
type RelayClientRequest struct {
	// Method is the request method.
	Method string `json:"method,omitempty"`
	// Path is the request target.
	Path string `json:"path,omitempty"`
	// Header carries the request headers.
	Header map[string]string `json:"header,omitempty"`
	// Body is the request body, base64 encoded by encoding/json.
	Body []byte `json:"body,omitempty"`
	// Raw, when set, is written as is instead of a request.
	Raw []byte `json:"raw,omitempty"`
	// KeepOpen keeps the connection open after the answer instead of closing
	// it.
	KeepOpen bool `json:"keep_open,omitempty"`
}

// RelayClientOpenRequest opens one leg from the node to a relay.
type RelayClientOpenRequest struct {
	// Identity names the identity a Register uses.
	Identity string `json:"identity,omitempty"`
	// Addr is the relay's host:port.
	Addr string `json:"addr"`
	// Kind is "register", "dial", "accept", "decline", "connect", "nonce",
	// "replay", "request" or "none".
	Kind string `json:"kind"`
	// APIKey is the relay API key presented by the leg's requests; empty
	// presents none.
	APIKey string `json:"api_key,omitempty"`
	// ALPN lists the protocols the leg offers in TLS; empty offers http/1.1.
	ALPN []string `json:"alpn,omitempty"`
	// ClaimedID is the rendezvous id a Register claims instead of the derived
	// one.
	ClaimedID string `json:"claimed_id,omitempty"`
	// DialID is the rendezvous id a Dial names.
	DialID string `json:"dial_id,omitempty"`
	// Purpose is the connection type a Dial declares; empty declares "link".
	Purpose string `json:"purpose,omitempty"`
	// NoPurpose leaves purpose out of a Dial's request.
	NoPurpose bool `json:"no_purpose,omitempty"`
	// AcceptID is the dial id an Accept or Decline answers.
	AcceptID string `json:"accept_id,omitempty"`
	// DeclineReason is the reason a Decline states; empty states busy.
	DeclineReason string `json:"decline_reason,omitempty"`
	// NoData stops a Dial after its token answer without opening the data
	// connection.
	NoData bool `json:"no_data,omitempty"`
	// PublicKey is the public key a Register presents instead of the
	// identity's, raw bytes.
	PublicKey []byte `json:"public_key,omitempty"`
	// Nonce is the nonce a Register presents instead of one it obtains,
	// base64url.
	Nonce string `json:"nonce,omitempty"`
	// RecordRegistration asks a Register to record the registration request
	// it sends.
	RecordRegistration bool `json:"record_registration,omitempty"`
	// Replay is a registration request body a Replay leg posts as given.
	Replay []byte `json:"replay,omitempty"`
	// EndpointURL is the data-plane endpoint a Connect leg opens.
	EndpointURL string `json:"endpoint_url,omitempty"`
	// Token is the relay token a Connect leg presents.
	Token string `json:"token,omitempty"`
	// AutoAccept answers every dial event on a registration leg with an accept
	// leg.
	AutoAccept bool `json:"auto_accept,omitempty"`
	// KeepaliveMS sends a keepalive every that many milliseconds while
	// registered.
	KeepaliveMS int64 `json:"keepalive_ms,omitempty"`
	// BoundMS bounds the whole open; zero uses 15 seconds.
	BoundMS int64 `json:"bound_ms,omitempty"`
	// Request is the request a leg of kind "request" sends.
	Request *RelayClientRequest `json:"request,omitempty"`
}

// RelayClientAnswer is the first protocol answer read on a leg.
type RelayClientAnswer struct {
	// Kind is "registered", "joined", "dialed", "answered", "refused",
	// "closed" or "none".
	Kind string `json:"kind"`
	// Reason is the error code of a "refused" answer.
	Reason string `json:"reason,omitempty"`
	// RetryAfterMS is the refusal's retry_after_ms.
	RetryAfterMS int64 `json:"retry_after_ms,omitempty"`
	// At is when the answer arrived.
	At time.Time `json:"at"`
	// Status is the HTTP status of the answer read.
	Status int `json:"status,omitempty"`
	// Close reports whether the answer states that the connection closes
	// after it.
	Close bool `json:"close,omitempty"`
	// Limit, Cause, CanonicalAddress and Detail are the refusal's fields.
	Limit            string `json:"limit,omitempty"`
	Cause            string `json:"cause,omitempty"`
	CanonicalAddress string `json:"canonical_address,omitempty"`
	Detail           string `json:"detail,omitempty"`
	// Supported is the refusal's supported protocol versions.
	Supported []int `json:"supported,omitempty"`
	// Header and Body are the answer's headers and body.
	Header map[string][]string `json:"header,omitempty"`
	Body   []byte              `json:"body,omitempty"`
	// Token is the relay token a Dial or Accept answer granted.
	Token string `json:"token,omitempty"`
	// Endpoints are the data-plane endpoints a Dial or Accept answer offered.
	Endpoints []relayproto.Endpoint `json:"endpoints,omitempty"`
	// DialID is the dial id a Dial answer stated.
	DialID string `json:"dial_id,omitempty"`
	// Nonce is the nonce a Nonce leg obtained.
	Nonce string `json:"nonce,omitempty"`
}

// RelayClientOpenResult reports one opened leg.
type RelayClientOpenResult struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// Answer is the first protocol answer.
	Answer RelayClientAnswer `json:"answer"`
}

// RelayClientEventsRequest names a leg.
type RelayClientEventsRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
}

// RelayClientEvent is one event a registered leg received after the first
// answer.
type RelayClientEvent struct {
	// Kind is the event name: "heartbeat", "dial", "dial_cancelled",
	// "dial_refused", "superseded", "key_invalid" or "closing".
	Kind string `json:"kind"`
	// At is when the event arrived.
	At time.Time `json:"at"`
	// DialID and DialerTag are the ids a "dial" carries.
	DialID    string `json:"dial_id,omitempty"`
	DialerTag string `json:"dialer_tag,omitempty"`
	// Purpose is the connection type a "dial" declares.
	Purpose string `json:"purpose,omitempty"`
	// Code is the code a "key_invalid" carries.
	Code string `json:"code,omitempty"`
	// Reason is the reason a "dial_cancelled" or "closing" carries.
	Reason string `json:"reason,omitempty"`
	// Limit is the limit a "dial_refused" carries.
	Limit string `json:"limit,omitempty"`
	// AcceptLeg is the leg opened to answer a "dial" under AutoAccept; empty
	// when the answer failed.
	AcceptLeg string `json:"accept_leg,omitempty"`
	// AcceptAt is when that accept leg joined.
	AcceptAt time.Time `json:"accept_at,omitempty"`
	// AcceptErr is why no accept leg was opened or joined.
	AcceptErr string `json:"accept_err,omitempty"`
}

// RelayClientEventsResult reports a leg's events and its closure.
type RelayClientEventsResult struct {
	// Events are the messages received after the first answer.
	Events []RelayClientEvent `json:"events"`
	// Closed reports whether the leg has closed.
	Closed bool `json:"closed"`
	// ClosedAt is when the leg closed.
	ClosedAt time.Time `json:"closed_at,omitempty"`
	// CloseCode and CloseReason are the close a data connection received.
	CloseCode   uint16 `json:"close_code,omitempty"`
	CloseReason string `json:"close_reason,omitempty"`
}

// RelayClientPumpRequest writes bytes on a joined leg for a duration.
type RelayClientPumpRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// DurationMS is how long to write at full speed; zero or less stays
	// silent.
	DurationMS int64 `json:"duration_ms,omitempty"`
}

// RelayClientStatsRequest names a leg.
type RelayClientStatsRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
}

// RelayClientStatsResult reports the bytes a leg wrote and read.
type RelayClientStatsResult struct {
	// BytesWritten is the number of bytes written.
	BytesWritten int64 `json:"bytes_written"`
	// BytesRead is the number of bytes read.
	BytesRead int64 `json:"bytes_read"`
	// FirstWrite and LastWrite bound the writes.
	FirstWrite time.Time `json:"first_write,omitempty"`
	LastWrite  time.Time `json:"last_write,omitempty"`
	// FirstRead and LastRead bound the reads.
	FirstRead time.Time `json:"first_read,omitempty"`
	LastRead  time.Time `json:"last_read,omitempty"`
	// Keepalives is the number of keepalives the relay answered.
	Keepalives int `json:"keepalives"`
	// LastKeepaliveStatus is the status of the latest keepalive answer; zero
	// while none was answered.
	LastKeepaliveStatus int `json:"last_keepalive_status,omitempty"`
}

// RelayClientCloseRequest closes a leg.
type RelayClientCloseRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
}

// RelayClientKeepaliveRequest starts, changes or stops a leg's keepalives.
type RelayClientKeepaliveRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// IntervalMS is the keepalive interval; zero or less stops the keepalives.
	IntervalMS int64 `json:"interval_ms,omitempty"`
}

// RelayClientSecretsRequest names a leg.
type RelayClientSecretsRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
}

// RelayClientSecretsResult reports every relay token and nonce a leg received.
type RelayClientSecretsResult struct {
	// Tokens are the relay tokens, in the order they were granted.
	Tokens []string `json:"tokens,omitempty"`
	// Nonces are the nonces, in the order they were obtained.
	Nonces []string `json:"nonces,omitempty"`
}

// RelayClientRegistrationRequest names a registering leg.
type RelayClientRegistrationRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
}

// RelayClientRegistrationResult holds the registration request body a leg
// recorded.
type RelayClientRegistrationResult struct {
	// Data is the recorded request body.
	Data []byte `json:"data,omitempty"`
}

// RelayClientWriteRequest sends one binary message on a joined leg.
type RelayClientWriteRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// Payload is the message payload; empty sends an empty message.
	Payload []byte `json:"payload,omitempty"`
}

// RelayClientSendRequest transfers a set number of bytes on a joined leg.
type RelayClientSendRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// Total is the number of bytes to transfer.
	Total int64 `json:"total"`
	// FrameSize is the payload size of each message; zero uses 32 KiB.
	FrameSize int `json:"frame_size,omitempty"`
}

// RelayClientSendResult reports what a send wrote.
type RelayClientSendResult struct {
	// Written is the number of bytes written.
	Written int64 `json:"written"`
}

// RelayClientFloodRequest sends messages as fast as the leg allows for a
// duration.
type RelayClientFloodRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// PayloadSize is the payload size of each message.
	PayloadSize int `json:"payload_size"`
	// DurationMS is how long to write.
	DurationMS int64 `json:"duration_ms,omitempty"`
}

// RelayClientPingRequest sends Pings on a joined leg.
type RelayClientPingRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// IntervalMS spaces the Pings.
	IntervalMS int64 `json:"interval_ms,omitempty"`
	// Count is the number of Pings to send.
	Count int `json:"count"`
}

// RelayClientPongsRequest names a joined leg.
type RelayClientPongsRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
}

// RelayClientPongsResult reports how many Pongs a leg received.
type RelayClientPongsResult struct {
	// Count is the number of Pongs.
	Count int `json:"count"`
}

// RelayClientFragmentRequest sends one message in fragments on a joined leg.
type RelayClientFragmentRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// Parts are the fragments' payloads, in order.
	Parts [][]byte `json:"parts"`
}

// RelayClientFragmentsEndlessRequest sends empty continuation frames for a
// duration.
type RelayClientFragmentsEndlessRequest struct {
	// Leg is the leg identifier.
	Leg string `json:"leg"`
	// DurationMS is how long to write.
	DurationMS int64 `json:"duration_ms,omitempty"`
}

// ExecRequest runs a one-off command as the node account.
type ExecRequest struct {
	// Argv is the command and its arguments.
	Argv []string `json:"argv"`
	// Program, when set, is the command's argv[0], so the binary at Argv[0]
	// runs under a program name; empty keeps Argv[0].
	Program string `json:"program,omitempty"`
	// Env adds environment variables to the command.
	Env map[string]string `json:"env,omitempty"`
	// TimeoutMS bounds the command; zero uses the agent's default.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// ExecResult is the outcome of a one-off command.
type ExecResult struct {
	// ExitCode is the command's exit code.
	ExitCode int `json:"exit_code"`
	// Stdout is the command's standard output.
	Stdout string `json:"stdout"`
	// Stderr is the command's standard error.
	Stderr string `json:"stderr"`
}

// ChatStartRequest starts one peers chat process.
type ChatStartRequest struct {
	// Args follow "peers chat" on the command line.
	Args []string `json:"args,omitempty"`
	// Workdir is the working directory; empty uses the account home.
	Workdir string `json:"workdir,omitempty"`
	// Terminal puts standard input and output on a pseudo-terminal.
	Terminal bool `json:"terminal,omitempty"`
	// Env adds to or overrides the agent's environment.
	Env map[string]string `json:"env,omitempty"`
}

// ProgramStartRequest starts one arbitrary program in a container node.
type ProgramStartRequest struct {
	// Path is the program to run.
	Path string `json:"path"`
	// Args are the program's arguments.
	Args []string `json:"args,omitempty"`
	// Workdir is the working directory; empty uses the account home.
	Workdir string `json:"workdir,omitempty"`
	// Env adds to or overrides the agent's environment.
	Env map[string]string `json:"env,omitempty"`
}

// ChatStartResult names a started chat process.
type ChatStartResult struct {
	// ID is the identifier later chat requests name.
	ID string `json:"id"`
	// PID is the process identifier.
	PID int `json:"pid"`
}

// ChatWriteRequest writes one line to a chat process's standard input.
type ChatWriteRequest struct {
	// ID names the chat process.
	ID string `json:"id"`
	// Line is the line without its terminating newline.
	Line string `json:"line"`
}

// ChatIDRequest names a chat process.
type ChatIDRequest struct {
	// ID names the chat process.
	ID string `json:"id"`
}

// ChatLinesResult carries every standard-output line a chat process has
// written so far.
type ChatLinesResult struct {
	// Lines are the lines in the order the process wrote them.
	Lines []string `json:"lines"`
}

// ChatSignalRequest sends a signal to a chat process.
type ChatSignalRequest struct {
	// ID names the chat process.
	ID string `json:"id"`
	// Signal is the signal name or number.
	Signal string `json:"signal"`
}

// TerminalRunRequest runs one peers command on a pseudo-terminal.
type TerminalRunRequest struct {
	// Args follow the peers binary on the command line.
	Args []string `json:"args"`
	// Prompt, when non-empty, is waited for in standard error before Lines.
	Prompt string `json:"prompt,omitempty"`
	// Lines are written to the terminal's input before it is closed.
	Lines []string `json:"lines,omitempty"`
	// Workdir is the working directory; empty uses the account home.
	Workdir string `json:"workdir,omitempty"`
	// Env adds to or overrides the agent's environment.
	Env map[string]string `json:"env,omitempty"`
	// TimeoutMS bounds the run; zero uses the agent's default.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// TerminalRunResult reports the terminal's output and the command's exit code.
type TerminalRunResult struct {
	// ExitCode is the command's exit code; -1 when a signal ended it.
	ExitCode int `json:"exit_code"`
	// Output is every line the terminal showed.
	Output string `json:"output"`
	// Stderr is the command's standard error, separate from the terminal.
	Stderr string `json:"stderr"`
}

// ChatWaitRequest waits for a chat process to exit.
type ChatWaitRequest struct {
	// ID names the chat process.
	ID string `json:"id"`
	// BoundMS bounds the wait; zero uses the agent's default.
	BoundMS int64 `json:"bound_ms,omitempty"`
}

// ChatWaitResult reports how a chat process exited.
type ChatWaitResult struct {
	// ExitCode is the process's exit status; -1 when a signal ended it.
	ExitCode int `json:"exit_code"`
	// Stderr is the process's standard error.
	Stderr string `json:"stderr"`
}

// GatewayStartRequest starts a test gateway on a node under an id.
type GatewayStartRequest struct {
	// ID names the gateway on this node; starting an id already in use fails.
	ID string `json:"id"`
	// Listen is the TLS address the gateway accepts clients on; port 0 picks one.
	Listen string `json:"listen"`
	// Upstream is the plain HTTP upstream's host:port.
	Upstream string `json:"upstream"`
	// CertPEM and KeyPEM are the leaf the gateway presents.
	CertPEM []byte `json:"cert_pem"`
	KeyPEM  []byte `json:"key_pem"`
	// Header is the forwarding header's name; empty means X-Forwarded-For.
	Header string `json:"header,omitempty"`
	// RecordLimit bounds the recorded upstream prefix in bytes; zero uses the
	// gateway's default.
	RecordLimit int `json:"record_limit,omitempty"`
}

// GatewayUpstreamRequest asks a test gateway to scan what it wrote to its
// upstream for markers.
type GatewayUpstreamRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// Needles are the markers to look for.
	Needles []string `json:"needles"`
	// WebSockets also decodes the payload of every WebSocket frame before
	// searching.
	WebSockets bool `json:"web_sockets,omitempty"`
}

// GatewayUpstreamResult is the bytes a test gateway exchanged with its upstream
// connections and, for each needle, whether the recorded prefix holds it.
type GatewayUpstreamResult struct {
	// Bytes is the total the gateway read from and wrote to its upstream
	// connections, in both directions.
	Bytes int64 `json:"bytes"`
	// Truncated reports whether the recorded prefix dropped bytes because it
	// reached the recording limit, so a scan may miss a marker.
	Truncated bool `json:"truncated,omitempty"`
	// Found reports, in request order, whether each needle was recorded.
	Found []bool `json:"found"`
}

// GatewayStartResult reports the gateway's listen address.
type GatewayStartResult struct {
	// Addr is the address the gateway listens on.
	Addr string `json:"addr"`
}

// GatewayIDRequest names a gateway.
type GatewayIDRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
}

// GatewayRequestsResult lists the request lines the gateway read.
type GatewayRequestsResult struct {
	// Lines are the request lines in arrival order.
	Lines []string `json:"lines"`
}

// GatewayRequestUpstream is one request a test gateway forwarded: its request
// line, the client connection it arrived on, and the local address of the
// upstream connection that carried it.
type GatewayRequestUpstream struct {
	Line     string `json:"line"`
	Client   string `json:"client"`
	Upstream string `json:"upstream"`
}

// GatewayRequestUpstreamsResult lists the requests a test gateway forwarded
// with the upstream connection that carried each, in forwarding order.
type GatewayRequestUpstreamsResult struct {
	// Requests are the forwarded requests in forwarding order.
	Requests []GatewayRequestUpstream `json:"requests"`
}

// GatewayLogResult is a test gateway's access log.
type GatewayLogResult struct {
	// Log is the access log, one line per connection, request and answer.
	Log []byte `json:"log"`
}

// GatewayBufferRequest switches stream buffering.
type GatewayBufferRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// On turns buffering on or off.
	On bool `json:"on"`
}

// GatewayCutRequest switches the idle cut on streamed responses and upgrades.
type GatewayCutRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// IdleMS is the idle time in milliseconds; zero turns the cut off.
	IdleMS int64 `json:"idle_ms"`
}

// GatewayMatch selects a gateway's open connections; an empty field matches
// anything.
type GatewayMatch struct {
	// Path matches the request path by prefix.
	Path string `json:"path,omitempty"`
	// Remote equals the client's address as the gateway sees it.
	Remote string `json:"remote,omitempty"`
}

// GatewayStallRequest stalls the selected connections of a gateway.
type GatewayStallRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// Match selects the connections.
	Match GatewayMatch `json:"match"`
}

// GatewayStallResult reports the stall's id.
type GatewayStallResult struct {
	// Stall names the stall to release.
	Stall string `json:"stall"`
}

// GatewayUnstallRequest releases a stall of a gateway.
type GatewayUnstallRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// Stall is the stall to release.
	Stall string `json:"stall"`
}

// GatewayDropRequest installs a rule that drops matching requests until a
// request of another class is recorded.
type GatewayDropRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// DropMethod and DropPath name the requests to drop; the method and path
	// must match exactly.
	DropMethod string `json:"drop_method"`
	DropPath   string `json:"drop_path"`
	// UntilMethod and UntilPath name the request that ends the drop; the method
	// and path must match exactly.
	UntilMethod string `json:"until_method"`
	UntilPath   string `json:"until_path"`
}

// GatewayForgeRequest sets the forged forwarding header.
type GatewayForgeRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// Value is the header value; empty turns forging off.
	Value string `json:"value"`
}

// GatewayStripRequest switches forwarding-header stripping.
type GatewayStripRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// On turns stripping on or off.
	On bool `json:"on"`
}

// GatewayDelayUpgradeRequest switches the upgrade-answer delay.
type GatewayDelayUpgradeRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// DelayMS is the delay in milliseconds; zero turns it off.
	DelayMS int64 `json:"delay_ms"`
}

// GatewayPoolRequest switches the upstream pool.
type GatewayPoolRequest struct {
	// ID names the gateway.
	ID string `json:"id"`
	// Size is the pool size; zero turns the pool off.
	Size int `json:"size"`
}

// ConnectProxyStartRequest starts a user-space HTTP CONNECT proxy on a node
// under an id.
type ConnectProxyStartRequest struct {
	// ID names the proxy on this node; starting an id already in use fails.
	ID string `json:"id"`
	// Listen is the TCP address the proxy accepts clients on; port 0 picks one.
	Listen string `json:"listen"`
	// RequireAuth is the user:password the proxy requires; empty requires none.
	RequireAuth string `json:"require_auth,omitempty"`
	// Status answers every CONNECT with this code instead of tunneling; 0
	// tunnels.
	Status int `json:"status,omitempty"`
	// Redirect maps a CONNECT target host:port to another upstream host:port.
	Redirect map[string]string `json:"redirect,omitempty"`
}

// ConnectProxyStartResult reports the proxy's listen address.
type ConnectProxyStartResult struct {
	// Addr is the address the proxy listens on.
	Addr string `json:"addr"`
}

// ConnectProxyIDRequest names a connect proxy.
type ConnectProxyIDRequest struct {
	// ID names the proxy.
	ID string `json:"id"`
}

// ConnectProxyConnect is one CONNECT a connect proxy received. It never carries
// a credential's value.
type ConnectProxyConnect struct {
	// Target is the host:port the client asked to reach.
	Target string `json:"target"`
	// Status is the code the proxy answered; 200 for a tunnel.
	Status int `json:"status"`
	// HasCredentials reports whether the request carried a Proxy-Authorization
	// header.
	HasCredentials bool `json:"has_credentials"`
}

// ConnectProxyConnectsResult lists the CONNECT records of a connect proxy.
type ConnectProxyConnectsResult struct {
	// Connects are the records in arrival order.
	Connects []ConnectProxyConnect `json:"connects"`
}
