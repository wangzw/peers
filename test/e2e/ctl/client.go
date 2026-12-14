package ctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
	"time"
)

const (
	defaultTimeout   = 30 * time.Second
	callTimeoutSlack = 5 * time.Second
	maxAnswerBody    = 64 << 20

	// defaultRelayBound mirrors the node agent's readiness bound when a relay
	// start or wait names none.
	defaultRelayBound = 20 * time.Second
	// relayProcAnswerSlack keeps a relay start or wait request alive past its
	// bound plus the agent's wait for a killed relay to exit, so the agent's
	// answer reaches the caller instead of the request being cancelled.
	relayProcAnswerSlack = 10 * time.Second
)

// Client drives a node agent over its control socket. A request whose context
// has no deadline uses defaultTimeout, 30 seconds, and an answer is read up to
// maxAnswerBody, 64 MiB.
type Client struct {
	http      *http.Client
	transport *http.Transport
}

// Dial returns a client for the control socket at socket. The connection is
// made lazily on the first request.
func Dial(socket string) *Client {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			dialer := net.Dialer{}
			return dialer.DialContext(ctx, "unix", socket)
		},
		MaxIdleConns:    4,
		IdleConnTimeout: 30 * time.Second,
	}
	return &Client{
		http:      &http.Client{Transport: transport},
		transport: transport,
	}
}

// Close releases idle connections.
func (c *Client) Close() {
	c.transport.CloseIdleConnections()
}

// StartSession starts one simulated session.
func (c *Client) StartSession(ctx context.Context, req SessionStartRequest) (SessionInfo, error) {
	var out SessionInfo
	err := c.do(ctx, "/v1/session/start", req, &out)
	return out, err
}

// Call invokes a tool on a session's MCP server process. The request timeout
// gets callTimeoutSlack beyond the tool call's own timeout.
func (c *Client) Call(ctx context.Context, req SessionCallRequest) (SessionCallResult, error) {
	if req.TimeoutMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond+callTimeoutSlack)
		defer cancel()
	}
	var out SessionCallResult
	err := c.do(ctx, "/v1/session/call", req, &out)
	return out, err
}

// Tools lists the tools of a session's MCP server process.
func (c *Client) Tools(ctx context.Context, req SessionIDRequest) (SessionToolsResult, error) {
	var out SessionToolsResult
	err := c.do(ctx, "/v1/session/tools", req, &out)
	return out, err
}

// Frames returns the frames a session recorded.
func (c *Client) Frames(ctx context.Context, req SessionFramesRequest) (SessionFramesResult, error) {
	var out SessionFramesResult
	err := c.do(ctx, "/v1/session/frames", req, &out)
	return out, err
}

// Fake applies one operation to a simulated session.
func (c *Client) Fake(ctx context.Context, req SessionFakeRequest) error {
	return c.do(ctx, "/v1/session/fake", req, nil)
}

// Errors returns the background failures a session's simulated session
// recorded since the previous call.
func (c *Client) Errors(ctx context.Context, req SessionIDRequest) (SessionErrorsResult, error) {
	var out SessionErrorsResult
	err := c.do(ctx, "/v1/session/errors", req, &out)
	return out, err
}

// MCP applies one operation to a session's MCP server processes.
func (c *Client) MCP(ctx context.Context, req SessionMCPRequest) (SessionMCPResult, error) {
	var out SessionMCPResult
	err := c.do(ctx, "/v1/session/mcp", req, &out)
	return out, err
}

// MCPStack returns what a session's MCP server process wrote to standard error
// after SIGQUIT, including its goroutine dump.
func (c *Client) MCPStack(ctx context.Context, req SessionIDRequest) (SessionMCPStackResult, error) {
	var out SessionMCPStackResult
	err := c.do(ctx, "/v1/session/mcp_stack", req, &out)
	return out, err
}

// End ends a session.
func (c *Client) End(ctx context.Context, req SessionIDRequest) error {
	return c.do(ctx, "/v1/session/end", req, nil)
}

// WaitNoConnections waits until a simulated session tracks no inbox
// connection, for at most the request's timeout. The endpoint serves the
// end-to-end test harness only.
func (c *Client) WaitNoConnections(ctx context.Context, req SessionWaitNoConnectionsRequest) (SessionWaitNoConnectionsResult, error) {
	var out SessionWaitNoConnectionsResult
	err := c.do(ctx, "/v1/session/wait_no_conns", req, &out)
	return out, err
}

// InboxConnections counts the peers connected to a session's inbox socket.
func (c *Client) InboxConnections(ctx context.Context, req SessionIDRequest) (InboxConnectionsResult, error) {
	var out InboxConnectionsResult
	err := c.do(ctx, "/v1/session/inbox_conns", req, &out)
	return out, err
}

// StartBroker starts a Broker process.
func (c *Client) StartBroker(ctx context.Context, req BrokerStartRequest) (BrokerStartResult, error) {
	var out BrokerStartResult
	err := c.do(ctx, "/v1/broker/start", req, &out)
	return out, err
}

// SignalBroker sends a signal to the current Broker.
func (c *Client) SignalBroker(ctx context.Context, req BrokerSignalRequest) error {
	return c.do(ctx, "/v1/broker/signal", req, nil)
}

// WaitBroker waits for the current Broker to exit.
func (c *Client) WaitBroker(ctx context.Context, req BrokerWaitRequest) (BrokerWaitResult, error) {
	var out BrokerWaitResult
	err := c.do(ctx, "/v1/broker/wait", req, &out)
	return out, err
}

// SettleBroker stops the current Broker when it still runs and waits until the
// account lock is free.
func (c *Client) SettleBroker(ctx context.Context, req BrokerSettleRequest) error {
	return c.do(ctx, "/v1/broker/settle", req, nil)
}

// BrokerLog returns the current Broker log, or every log so far.
func (c *Client) BrokerLog(ctx context.Context, req BrokerLogRequest) (BrokerLogResult, error) {
	var out BrokerLogResult
	err := c.do(ctx, "/v1/broker/log", req, &out)
	return out, err
}

// Local calls one RPC of the local interface.
func (c *Client) Local(ctx context.Context, req LocalRequest) (LocalResult, error) {
	var out LocalResult
	err := c.do(ctx, "/v1/local", req, &out)
	return out, err
}

// Procs lists this account's processes.
func (c *Client) Procs(ctx context.Context, req ProcsRequest) ([]ProcInfo, error) {
	var out []ProcInfo
	err := c.do(ctx, "/v1/procs", req, &out)
	return out, err
}

// Workspace creates a workspace.
func (c *Client) Workspace(ctx context.Context, req WorkspaceRequest) (WorkspaceResult, error) {
	var out WorkspaceResult
	err := c.do(ctx, "/v1/workspace", req, &out)
	return out, err
}

// ReadFile reads a file.
func (c *Client) ReadFile(ctx context.Context, req FileReadRequest) (FileReadResult, error) {
	var out FileReadResult
	err := c.do(ctx, "/v1/file/read", req, &out)
	return out, err
}

// WriteFile writes a file.
func (c *Client) WriteFile(ctx context.Context, req FileWriteRequest) error {
	return c.do(ctx, "/v1/file/write", req, nil)
}

// EnsureTrustDir asks the node agent to create and validate the trust
// directory its child processes read.
func (c *Client) EnsureTrustDir(ctx context.Context) error {
	return c.do(ctx, "/v1/trustdir/ensure", struct{}{}, nil)
}

// ListFiles lists a directory.
func (c *Client) ListFiles(ctx context.Context, req FileListRequest) (FileListResult, error) {
	var out FileListResult
	err := c.do(ctx, "/v1/file/list", req, &out)
	return out, err
}

// HoldPort holds a TCP port.
func (c *Client) HoldPort(ctx context.Context, req PortHoldRequest) (PortHoldResult, error) {
	var out PortHoldResult
	err := c.do(ctx, "/v1/port/hold", req, &out)
	return out, err
}

// ReleasePort releases a held port.
func (c *Client) ReleasePort(ctx context.Context, req PortReleaseRequest) error {
	return c.do(ctx, "/v1/port/release", req, nil)
}

// ProbeTCP reports whether a TCP address is reachable.
func (c *Client) ProbeTCP(ctx context.Context, req ProbeTCPRequest) (ProbeTCPResult, error) {
	var out ProbeTCPResult
	err := c.do(ctx, "/v1/probe/tcp", req, &out)
	return out, err
}

// OpenConn opens a TCP connection and keeps it.
func (c *Client) OpenConn(ctx context.Context, req ConnOpenRequest) (ConnOpenResult, error) {
	var out ConnOpenResult
	err := c.do(ctx, "/v1/probe/conn_open", req, &out)
	return out, err
}

// ConnAlive checks an open connection.
func (c *Client) ConnAlive(ctx context.Context, req ConnAliveRequest) (ConnAliveResult, error) {
	var out ConnAliveResult
	err := c.do(ctx, "/v1/probe/conn_alive", req, &out)
	return out, err
}

// ConnClosed checks whether an open connection's peer closed it.
func (c *Client) ConnClosed(ctx context.Context, req ConnAliveRequest) (ConnClosedResult, error) {
	var out ConnClosedResult
	err := c.do(ctx, "/v1/probe/conn_closed", req, &out)
	return out, err
}

// WriteConn writes bytes on a connection OpenConn opened.
func (c *Client) WriteConn(ctx context.Context, req ConnWriteRequest) (ConnWriteResult, error) {
	var out ConnWriteResult
	err := c.do(ctx, "/v1/probe/conn_write", req, &out)
	return out, err
}

// FloodStart starts a flood of bare TCP connections from the node.
func (c *Client) FloodStart(ctx context.Context, req FloodStartRequest) error {
	return c.do(ctx, "/v1/flood/start", req, nil)
}

// FloodStats reports the counters of the running flood.
func (c *Client) FloodStats(ctx context.Context, req struct{}) (FloodStatsResult, error) {
	var out FloodStatsResult
	err := c.do(ctx, "/v1/flood/stats", req, &out)
	return out, err
}

// FloodStop stops the running flood.
func (c *Client) FloodStop(ctx context.Context, req struct{}) error {
	return c.do(ctx, "/v1/flood/stop", req, nil)
}

// ProbeHello sends a Hello to a Broker without a pairing key.
func (c *Client) ProbeHello(ctx context.Context, req ProbeHelloRequest) (ProbeHelloResult, error) {
	var out ProbeHelloResult
	err := c.do(ctx, "/v1/probe/hello", req, &out)
	return out, err
}

// RelayStart starts the man-in-the-middle relay.
func (c *Client) RelayStart(ctx context.Context, req RelayStartRequest) error {
	return c.do(ctx, "/v1/relay/start", req, nil)
}

// RelayStats reports what the relay forwarded.
func (c *Client) RelayStats(ctx context.Context) (RelayStatsResult, error) {
	var out RelayStatsResult
	err := c.do(ctx, "/v1/relay/stats", struct{}{}, &out)
	return out, err
}

// CertRecorderStart starts the certificate recorder.
func (c *Client) CertRecorderStart(ctx context.Context, req CertRecorderStartRequest) error {
	return c.do(ctx, "/v1/certrecorder/start", req, nil)
}

// CertRecorderStats reports what the certificate recorder has seen.
func (c *Client) CertRecorderStats(ctx context.Context) (CertRecorderStatsResult, error) {
	var out CertRecorderStatsResult
	err := c.do(ctx, "/v1/certrecorder/stats", struct{}{}, &out)
	return out, err
}

// StartRelayProc starts the product relay process. The request outlives the
// bound it carries, so a bound above the client's default timeout is not
// truncated.
func (c *Client) StartRelayProc(ctx context.Context, req RelayProcStartRequest) (RelayProcStartResult, error) {
	var out RelayProcStartResult
	ctx, cancel := relayProcContext(ctx, req.BoundMS)
	defer cancel()
	err := c.do(ctx, "/v1/relayproc/start", req, &out)
	return out, err
}

// SignalRelayProc sends a signal to the current relay process.
func (c *Client) SignalRelayProc(ctx context.Context, req RelayProcSignalRequest) error {
	return c.do(ctx, "/v1/relayproc/signal", req, nil)
}

// WaitRelayProc waits for the current relay process to exit. The request
// outlives the bound it carries, like StartRelayProc.
func (c *Client) WaitRelayProc(ctx context.Context, req RelayProcWaitRequest) (RelayProcWaitResult, error) {
	var out RelayProcWaitResult
	ctx, cancel := relayProcContext(ctx, req.BoundMS)
	defer cancel()
	err := c.do(ctx, "/v1/relayproc/wait", req, &out)
	return out, err
}

// RelayProcLog returns the current relay log, or every log so far.
func (c *Client) RelayProcLog(ctx context.Context, req RelayProcLogRequest) (RelayProcLogResult, error) {
	var out RelayProcLogResult
	err := c.do(ctx, "/v1/relayproc/log", req, &out)
	return out, err
}

// ProbeRelay probes a relay from a node.
func (c *Client) ProbeRelay(ctx context.Context, req RelayProbeRequest) (RelayProbeResult, error) {
	var out RelayProbeResult
	err := c.do(ctx, "/v1/probe/relay", req, &out)
	return out, err
}

// StartFaultyRelay starts the faulty relay and returns its listen address.
func (c *Client) StartFaultyRelay(ctx context.Context, req FaultyRelayStartRequest) (FaultyRelayStartResult, error) {
	var out FaultyRelayStartResult
	err := c.do(ctx, "/v1/faultyrelay/start", req, &out)
	return out, err
}

// FaultyRelayControl applies one control to the faulty relay.
func (c *Client) FaultyRelayControl(ctx context.Context, req FaultyRelayControlRequest) (FaultyRelayControlResult, error) {
	var out FaultyRelayControlResult
	err := c.do(ctx, "/v1/faultyrelay/control", req, &out)
	return out, err
}

// FaultyRelayLegs lists the connections the faulty relay accepted.
func (c *Client) FaultyRelayLegs(ctx context.Context) (FaultyRelayLegsResult, error) {
	var out FaultyRelayLegsResult
	err := c.do(ctx, "/v1/faultyrelay/legs", struct{}{}, &out)
	return out, err
}

// StopFaultyRelay stops the faulty relay.
func (c *Client) StopFaultyRelay(ctx context.Context) error {
	return c.do(ctx, "/v1/faultyrelay/stop", struct{}{}, nil)
}

// DialProxyAddRule adds a dial proxy rule and returns its id.
func (c *Client) DialProxyAddRule(ctx context.Context, req DialProxyAddRuleRequest) (DialProxyAddRuleResult, error) {
	var out DialProxyAddRuleResult
	err := c.do(ctx, "/v1/dialproxy/rule/add", req, &out)
	return out, err
}

// DialProxyRemoveRule removes a dial proxy rule.
func (c *Client) DialProxyRemoveRule(ctx context.Context, req DialProxyRemoveRuleRequest) (DialProxyRemoveRuleResult, error) {
	var out DialProxyRemoveRuleResult
	err := c.do(ctx, "/v1/dialproxy/rule/remove", req, &out)
	return out, err
}

// DialProxySetHosts replaces the dial proxy's name table.
func (c *Client) DialProxySetHosts(ctx context.Context, req DialProxySetHostsRequest) (DialProxySetHostsResult, error) {
	var out DialProxySetHostsResult
	err := c.do(ctx, "/v1/dialproxy/hosts", req, &out)
	return out, err
}

// DialProxyConns lists the dial proxy's connections.
func (c *Client) DialProxyConns(ctx context.Context, req DialProxyConnsRequest) (DialProxyConnsResult, error) {
	var out DialProxyConnsResult
	err := c.do(ctx, "/v1/dialproxy/conns", req, &out)
	return out, err
}

// DialProxyReset resets the selected connections.
func (c *Client) DialProxyReset(ctx context.Context, req DialProxyResetRequest) (DialProxyResetResult, error) {
	var out DialProxyResetResult
	err := c.do(ctx, "/v1/dialproxy/reset", req, &out)
	return out, err
}

// DialProxyStall stalls the selected connections.
func (c *Client) DialProxyStall(ctx context.Context, req DialProxyStallRequest) (DialProxyStallResult, error) {
	var out DialProxyStallResult
	err := c.do(ctx, "/v1/dialproxy/stall", req, &out)
	return out, err
}

// DialProxyUnstall releases a stall.
func (c *Client) DialProxyUnstall(ctx context.Context, req DialProxyUnstallRequest) (DialProxyUnstallResult, error) {
	var out DialProxyUnstallResult
	err := c.do(ctx, "/v1/dialproxy/unstall", req, &out)
	return out, err
}

// DialProxyRecord records connections to a target dialed after it.
func (c *Client) DialProxyRecord(ctx context.Context, req DialProxyRecordRequest) (DialProxyRecordResult, error) {
	var out DialProxyRecordResult
	err := c.do(ctx, "/v1/dialproxy/record", req, &out)
	return out, err
}

// DialProxyScan scans a recorded connection for needles.
func (c *Client) DialProxyScan(ctx context.Context, req DialProxyScanRequest) (DialProxyScanResult, error) {
	var out DialProxyScanResult
	err := c.do(ctx, "/v1/dialproxy/scan", req, &out)
	return out, err
}

// DialProxyTLSRecords parses a recorded direction of a connection as TLS.
func (c *Client) DialProxyTLSRecords(ctx context.Context, req DialProxyTLSRecordsRequest) (DialProxyTLSRecordsResult, error) {
	var out DialProxyTLSRecordsResult
	err := c.do(ctx, "/v1/dialproxy/tls", req, &out)
	return out, err
}

// ForwardStart starts a forwarder under an id and returns its listen address.
func (c *Client) ForwardStart(ctx context.Context, req ForwardStartRequest) (ForwardStartResult, error) {
	var out ForwardStartResult
	err := c.do(ctx, "/v1/forward/start", req, &out)
	return out, err
}

// ForwardStop stops a forwarder by id.
func (c *Client) ForwardStop(ctx context.Context, req ForwardStopRequest) error {
	return c.do(ctx, "/v1/forward/stop", req, nil)
}

// ForwardConns lists a forwarder's connections in accept order.
func (c *Client) ForwardConns(ctx context.Context, req ForwardConnsRequest) (ForwardConnsResult, error) {
	var out ForwardConnsResult
	err := c.do(ctx, "/v1/forward/conns", req, &out)
	return out, err
}

// ForwardReset resets a forwarder's connections whose directions have not both
// ended and reports how many.
func (c *Client) ForwardReset(ctx context.Context, req ForwardResetRequest) (ForwardResetResult, error) {
	var out ForwardResetResult
	err := c.do(ctx, "/v1/forward/reset", req, &out)
	return out, err
}

// StartRelayDialer starts the test relay dialer on the node.
func (c *Client) StartRelayDialer(ctx context.Context, req RelayDialerStartRequest) error {
	return c.do(ctx, "/v1/relaydialer/start", req, nil)
}

// RelayDialerStatus reports the test relay dialer's counters and result.
func (c *Client) RelayDialerStatus(ctx context.Context, req struct{}) (RelayDialerStatusResult, error) {
	var out RelayDialerStatusResult
	err := c.do(ctx, "/v1/relaydialer/status", req, &out)
	return out, err
}

// StopRelayDialer stops the test relay dialer.
func (c *Client) StopRelayDialer(ctx context.Context, req struct{}) error {
	return c.do(ctx, "/v1/relaydialer/stop", req, nil)
}

// TerminalRun runs one peers command on a pseudo-terminal on the node.
func (c *Client) TerminalRun(ctx context.Context, req TerminalRunRequest) (TerminalRunResult, error) {
	var out TerminalRunResult
	err := c.do(ctx, "/v1/terminal/run", req, &out)
	return out, err
}

// RelayClientIdentity creates or returns a named identity on the node.
func (c *Client) RelayClientIdentity(ctx context.Context, req RelayClientIdentityRequest) (RelayClientIdentityResult, error) {
	var out RelayClientIdentityResult
	err := c.do(ctx, "/v1/relayclient/identity", req, &out)
	return out, err
}

// RelayClientOpen opens one leg to a relay. The request timeout gets
// callTimeoutSlack beyond the open's own bound.
func (c *Client) RelayClientOpen(ctx context.Context, req RelayClientOpenRequest) (RelayClientOpenResult, error) {
	if req.BoundMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.BoundMS)*time.Millisecond+callTimeoutSlack)
		defer cancel()
	}
	var out RelayClientOpenResult
	err := c.do(ctx, "/v1/relayclient/open", req, &out)
	return out, err
}

// RelayClientEvents returns the events a leg received and whether it closed.
func (c *Client) RelayClientEvents(ctx context.Context, req RelayClientEventsRequest) (RelayClientEventsResult, error) {
	var out RelayClientEventsResult
	err := c.do(ctx, "/v1/relayclient/events", req, &out)
	return out, err
}

// RelayClientPump writes bytes on a joined leg for the request's duration. The
// request timeout gets callTimeoutSlack beyond that duration.
func (c *Client) RelayClientPump(ctx context.Context, req RelayClientPumpRequest) error {
	if req.DurationMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.DurationMS)*time.Millisecond+callTimeoutSlack)
		defer cancel()
	}
	return c.do(ctx, "/v1/relayclient/pump", req, nil)
}

// RelayClientStats reports the bytes a leg wrote and read.
func (c *Client) RelayClientStats(ctx context.Context, req RelayClientStatsRequest) (RelayClientStatsResult, error) {
	var out RelayClientStatsResult
	err := c.do(ctx, "/v1/relayclient/stats", req, &out)
	return out, err
}

// RelayClientClose closes a leg.
func (c *Client) RelayClientClose(ctx context.Context, req RelayClientCloseRequest) error {
	return c.do(ctx, "/v1/relayclient/close", req, nil)
}

// RelayClientSetKeepalive starts, changes or stops a leg's keepalives.
func (c *Client) RelayClientSetKeepalive(ctx context.Context, req RelayClientKeepaliveRequest) error {
	return c.do(ctx, "/v1/relayclient/keepalive", req, nil)
}

// RelayClientSecrets reports the relay tokens and nonces a leg received.
func (c *Client) RelayClientSecrets(ctx context.Context, req RelayClientSecretsRequest) (RelayClientSecretsResult, error) {
	var out RelayClientSecretsResult
	err := c.do(ctx, "/v1/relayclient/secrets", req, &out)
	return out, err
}

// RelayClientRegistration returns the registration request body a leg
// recorded.
func (c *Client) RelayClientRegistration(ctx context.Context, req RelayClientRegistrationRequest) (RelayClientRegistrationResult, error) {
	var out RelayClientRegistrationResult
	err := c.do(ctx, "/v1/relayclient/registration", req, &out)
	return out, err
}

// RelayClientWrite sends one binary message on a joined leg.
func (c *Client) RelayClientWrite(ctx context.Context, req RelayClientWriteRequest) error {
	return c.do(ctx, "/v1/relayclient/write", req, nil)
}

// RelayClientSend transfers a set number of bytes on a joined leg in one
// request, bounded by the client's default timeout. A transfer too large for
// that bound is sent in several calls, each with its own total.
func (c *Client) RelayClientSend(ctx context.Context, req RelayClientSendRequest) (RelayClientSendResult, error) {
	var out RelayClientSendResult
	err := c.do(ctx, "/v1/relayclient/send", req, &out)
	return out, err
}

// RelayClientFlood writes messages on a joined leg for the request's duration;
// the request timeout gets callTimeoutSlack beyond that duration.
func (c *Client) RelayClientFlood(ctx context.Context, req RelayClientFloodRequest) error {
	if req.DurationMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.DurationMS)*time.Millisecond+callTimeoutSlack)
		defer cancel()
	}
	return c.do(ctx, "/v1/relayclient/flood", req, nil)
}

// RelayClientPing sends Pings on a joined leg.
func (c *Client) RelayClientPing(ctx context.Context, req RelayClientPingRequest) error {
	return c.do(ctx, "/v1/relayclient/ping", req, nil)
}

// RelayClientPongs reports how many Pongs a leg received.
func (c *Client) RelayClientPongs(ctx context.Context, req RelayClientPongsRequest) (RelayClientPongsResult, error) {
	var out RelayClientPongsResult
	err := c.do(ctx, "/v1/relayclient/pongs", req, &out)
	return out, err
}

// RelayClientFragment sends one message in fragments on a joined leg.
func (c *Client) RelayClientFragment(ctx context.Context, req RelayClientFragmentRequest) error {
	return c.do(ctx, "/v1/relayclient/fragment", req, nil)
}

// RelayClientFragmentsEndless sends empty continuation frames on a joined leg
// for the request's duration; the request timeout gets callTimeoutSlack beyond
// that duration.
func (c *Client) RelayClientFragmentsEndless(ctx context.Context, req RelayClientFragmentsEndlessRequest) error {
	if req.DurationMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.DurationMS)*time.Millisecond+callTimeoutSlack)
		defer cancel()
	}
	return c.do(ctx, "/v1/relayclient/fragments_endless", req, nil)
}

// Exec runs a one-off command as the node account. The request timeout gets
// callTimeoutSlack beyond the command's own bound.
func (c *Client) Exec(ctx context.Context, req ExecRequest) (ExecResult, error) {
	if req.TimeoutMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond+callTimeoutSlack)
		defer cancel()
	}
	var out ExecResult
	err := c.do(ctx, "/v1/exec", req, &out)
	return out, err
}

// StartChat starts a peers chat process.
func (c *Client) StartChat(ctx context.Context, req ChatStartRequest) (ChatStartResult, error) {
	var out ChatStartResult
	err := c.do(ctx, "/v1/chat/start", req, &out)
	return out, err
}

// StartProgram starts a program in a container node. Its standard input and
// output are driven through the Chat methods.
func (c *Client) StartProgram(ctx context.Context, req ProgramStartRequest) (ChatStartResult, error) {
	var out ChatStartResult
	err := c.do(ctx, "/v1/program/start", req, &out)
	return out, err
}

// ChatWriteLine writes one line to a chat process's standard input.
func (c *Client) ChatWriteLine(ctx context.Context, req ChatWriteRequest) error {
	return c.do(ctx, "/v1/chat/write", req, nil)
}

// ChatLines returns every standard-output line a chat process has written.
func (c *Client) ChatLines(ctx context.Context, req ChatIDRequest) (ChatLinesResult, error) {
	var out ChatLinesResult
	err := c.do(ctx, "/v1/chat/lines", req, &out)
	return out, err
}

// ChatCloseInput closes a chat process's standard input.
func (c *Client) ChatCloseInput(ctx context.Context, req ChatIDRequest) error {
	return c.do(ctx, "/v1/chat/close_input", req, nil)
}

// ChatSignal sends a signal to a chat process.
func (c *Client) ChatSignal(ctx context.Context, req ChatSignalRequest) error {
	return c.do(ctx, "/v1/chat/signal", req, nil)
}

// ChatWait waits for a chat process to exit.
func (c *Client) ChatWait(ctx context.Context, req ChatWaitRequest) (ChatWaitResult, error) {
	var out ChatWaitResult
	err := c.do(ctx, "/v1/chat/wait", req, &out)
	return out, err
}

// GatewayStart starts a test gateway under an id and returns its listen
// address.
func (c *Client) GatewayStart(ctx context.Context, req GatewayStartRequest) (GatewayStartResult, error) {
	var out GatewayStartResult
	err := c.do(ctx, "/v1/gateway/start", req, &out)
	return out, err
}

// GatewayStop stops a test gateway by id.
func (c *Client) GatewayStop(ctx context.Context, req GatewayIDRequest) error {
	return c.do(ctx, "/v1/gateway/stop", req, nil)
}

// GatewayRequests lists the request lines a test gateway read.
func (c *Client) GatewayRequests(ctx context.Context, req GatewayIDRequest) (GatewayRequestsResult, error) {
	var out GatewayRequestsResult
	err := c.do(ctx, "/v1/gateway/requests", req, &out)
	return out, err
}

// GatewayRequestUpstreams lists the requests a test gateway forwarded with the
// upstream connection that carried each.
func (c *Client) GatewayRequestUpstreams(ctx context.Context, req GatewayIDRequest) (GatewayRequestUpstreamsResult, error) {
	var out GatewayRequestUpstreamsResult
	err := c.do(ctx, "/v1/gateway/request-upstreams", req, &out)
	return out, err
}

// GatewayUpstream scans the bytes a test gateway exchanged with its upstream
// for markers.
func (c *Client) GatewayUpstream(ctx context.Context, req GatewayUpstreamRequest) (GatewayUpstreamResult, error) {
	var out GatewayUpstreamResult
	err := c.do(ctx, "/v1/gateway/upstream", req, &out)
	return out, err
}

// GatewayLog returns a test gateway's access log.
func (c *Client) GatewayLog(ctx context.Context, req GatewayIDRequest) (GatewayLogResult, error) {
	var out GatewayLogResult
	err := c.do(ctx, "/v1/gateway/log", req, &out)
	return out, err
}

// GatewayBuffer switches stream buffering on a test gateway.
func (c *Client) GatewayBuffer(ctx context.Context, req GatewayBufferRequest) error {
	return c.do(ctx, "/v1/gateway/buffer", req, nil)
}

// GatewayCut switches the idle cut on a test gateway.
func (c *Client) GatewayCut(ctx context.Context, req GatewayCutRequest) error {
	return c.do(ctx, "/v1/gateway/cut", req, nil)
}

// GatewayStall stalls the selected connections of a test gateway.
func (c *Client) GatewayStall(ctx context.Context, req GatewayStallRequest) (GatewayStallResult, error) {
	var out GatewayStallResult
	err := c.do(ctx, "/v1/gateway/stall", req, &out)
	return out, err
}

// GatewayUnstall releases a stall of a test gateway.
func (c *Client) GatewayUnstall(ctx context.Context, req GatewayUnstallRequest) error {
	return c.do(ctx, "/v1/gateway/unstall", req, nil)
}

// GatewayDrop installs a rule that drops matching requests until a request of
// another class is recorded.
func (c *Client) GatewayDrop(ctx context.Context, req GatewayDropRequest) error {
	return c.do(ctx, "/v1/gateway/drop", req, nil)
}

// GatewayClearDrop removes a test gateway's drop rule.
func (c *Client) GatewayClearDrop(ctx context.Context, req GatewayIDRequest) error {
	return c.do(ctx, "/v1/gateway/clear_drop", req, nil)
}

// GatewayForge sets the forged forwarding header on a test gateway.
func (c *Client) GatewayForge(ctx context.Context, req GatewayForgeRequest) error {
	return c.do(ctx, "/v1/gateway/forge", req, nil)
}

// GatewayStrip switches forwarding-header stripping on a test gateway.
func (c *Client) GatewayStrip(ctx context.Context, req GatewayStripRequest) error {
	return c.do(ctx, "/v1/gateway/strip", req, nil)
}

// GatewayDelayUpgrade switches the upgrade-answer delay on a test gateway.
func (c *Client) GatewayDelayUpgrade(ctx context.Context, req GatewayDelayUpgradeRequest) error {
	return c.do(ctx, "/v1/gateway/delay_upgrade", req, nil)
}

// GatewayPool switches the upstream pool of a test gateway.
func (c *Client) GatewayPool(ctx context.Context, req GatewayPoolRequest) error {
	return c.do(ctx, "/v1/gateway/pool", req, nil)
}

// ConnectProxyStart starts a user-space HTTP CONNECT proxy under an id and
// returns its listen address.
func (c *Client) ConnectProxyStart(ctx context.Context, req ConnectProxyStartRequest) (ConnectProxyStartResult, error) {
	var out ConnectProxyStartResult
	err := c.do(ctx, "/v1/connectproxy/start", req, &out)
	return out, err
}

// ConnectProxyStop stops a connect proxy by id.
func (c *Client) ConnectProxyStop(ctx context.Context, req ConnectProxyIDRequest) error {
	return c.do(ctx, "/v1/connectproxy/stop", req, nil)
}

// ConnectProxyConnects lists the CONNECT records a connect proxy received.
func (c *Client) ConnectProxyConnects(ctx context.Context, req ConnectProxyIDRequest) (ConnectProxyConnectsResult, error) {
	var out ConnectProxyConnectsResult
	err := c.do(ctx, "/v1/connectproxy/connects", req, &out)
	return out, err
}

// Shutdown asks the node agent to stop.
func (c *Client) Shutdown(ctx context.Context) error {
	return c.do(ctx, "/v1/shutdown", struct{}{}, nil)
}

// stageTrace records how far one control request got, so a request that reaches
// its deadline reports whether the client had connected, written the request, or
// was waiting for the answer. Each flag is set from the transport's own
// goroutine, so they are atomic.
type stageTrace struct {
	connected  atomic.Bool
	wrote      atomic.Bool
	firstBytes atomic.Bool
}

func (t *stageTrace) clientTrace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GotConn:              func(httptrace.GotConnInfo) { t.connected.Store(true) },
		WroteRequest:         func(info httptrace.WroteRequestInfo) { t.wrote.Store(info.Err == nil) },
		GotFirstResponseByte: func() { t.firstBytes.Store(true) },
	}
}

// stage names where the client was when the request failed to answer in time.
func (t *stageTrace) stage() string {
	switch {
	case !t.connected.Load():
		return "the control client had not connected to the node's control socket"
	case !t.wrote.Load():
		return "the control client had connected but not written the request"
	case !t.firstBytes.Load():
		return "the control client had written the request and received no answer"
	default:
		return "the control client had written the request and had begun reading the answer"
	}
}

// relayProcContext bounds a relay start or wait request by its own bound plus
// the agent's kill wait and a margin. A zero bound uses the agent's default.
func relayProcContext(ctx context.Context, boundMS int64) (context.Context, context.CancelFunc) {
	bound := time.Duration(boundMS) * time.Millisecond
	if bound <= 0 {
		bound = defaultRelayBound
	}
	return context.WithTimeout(ctx, bound+relayProcAnswerSlack)
}

func (c *Client) do(ctx context.Context, path string, req, out any) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
		defer cancel()
	}

	var body []byte
	if req != nil {
		data, err := json.Marshal(req)
		if err != nil {
			return fmt.Errorf("ctl: encoding request to %s: %w", path, err)
		}
		body = data
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://ctl"+path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("ctl: building request to %s: %w", path, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	var trace stageTrace
	httpReq = httpReq.WithContext(httptrace.WithClientTrace(httpReq.Context(), trace.clientTrace()))

	resp, err := c.http.Do(httpReq)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("ctl: request to %s: %w (%s)", path, err, trace.stage())
		}
		return fmt.Errorf("ctl: request to %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBody))
	if err != nil {
		return fmt.Errorf("ctl: reading answer from %s: %w", path, err)
	}
	var envelope Envelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return fmt.Errorf("ctl: decoding answer from %s: %w", path, err)
	}
	if !envelope.OK {
		if envelope.Error == "" {
			return fmt.Errorf("ctl: %s failed", path)
		}
		return errors.New(envelope.Error)
	}
	if out != nil && len(envelope.Result) > 0 {
		if err := json.Unmarshal(envelope.Result, out); err != nil {
			return fmt.Errorf("ctl: decoding result from %s: %w", path, err)
		}
	}
	return nil
}
