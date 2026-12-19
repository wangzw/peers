package ctl

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/node"
)

// maxRequestBody caps one control request body at 32 MiB; a larger body is
// truncated before decoding.
const maxRequestBody = 32 << 20

type handler struct {
	agent   *node.Agent
	adapter http.Handler
}

// NewHandler returns the control protocol handler for a node agent.
func NewHandler(a *node.Agent) http.Handler {
	return &handler{agent: a, adapter: NewAdapterHandler(a.TestAdapters())}
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/v1/adapter/") {
		h.adapter.ServeHTTP(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "ctl: only POST is allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBody))
	if err != nil {
		writeEnvelope(w, Envelope{OK: false, Error: fmt.Sprintf("ctl: reading request: %v", err)})
		return
	}

	result, err := h.handle(r.URL.Path, body)
	if err != nil {
		writeEnvelope(w, Envelope{OK: false, Error: err.Error()})
		return
	}
	data, err := json.Marshal(result)
	if err != nil {
		writeEnvelope(w, Envelope{OK: false, Error: fmt.Sprintf("ctl: encoding answer: %v", err)})
		return
	}
	writeEnvelope(w, Envelope{OK: true, Result: data})
}

func (h *handler) handle(path string, body []byte) (any, error) {
	switch path {
	case "/v1/session/start":
		req, err := decode[SessionStartRequest](body)
		if err != nil {
			return nil, err
		}
		info, err := h.agent.StartSession(node.AgentSessionSpec{
			Name:            req.Name,
			Status:          req.Status,
			ConfigDir:       req.ConfigDir,
			ExportConfigDir: req.ExportConfigDir,
			Workdir:         req.Workdir,
			Path:            req.Path,
			Mode:            req.Mode,
			BusyDelay:       time.Duration(req.BusyDelayMS) * time.Millisecond,
			NoBind:          req.NoBind,
			PID:             req.PID,
			SessionID:       req.SessionID,
			StartedAt:       startedAtTime(req.StartedAt),
			NoStartedAt:     req.NoStartedAt,
			JobID:           req.JobID,
			SocketPath:      req.SocketPath,
			NoSocketEnv:     req.NoSocketEnv,
			Env:             req.Env,
			ExtraMCPArgs:    req.ExtraMCPArgs,
			StartMCP:        req.StartMCP,
			Opencode:        req.Opencode,
		})
		if err != nil {
			return nil, err
		}
		return sessionInfo(info), nil

	case "/v1/session/call":
		req, err := decode[SessionCallRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.Call(req.ID, req.Tool, req.Args, time.Duration(req.TimeoutMS)*time.Millisecond, req.Extra, req.OpencodeSession)
		if err != nil {
			return nil, err
		}
		return sessionCallResult(result), nil

	case "/v1/session/tools":
		req, err := decode[SessionIDRequest](body)
		if err != nil {
			return nil, err
		}
		tools, err := h.agent.Tools(req.ID)
		if err != nil {
			return nil, err
		}
		return SessionToolsResult{Tools: tools}, nil

	case "/v1/session/frames":
		req, err := decode[SessionFramesRequest](body)
		if err != nil {
			return nil, err
		}
		frames, err := h.agent.Frames(req.ID, req.WaitN, time.Duration(req.TimeoutMS)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return sessionFramesResult(frames), nil

	case "/v1/session/fake":
		req, err := decode[SessionFakeRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.Fake(req.ID, req.Op, req.Arg); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/session/errors":
		req, err := decode[SessionIDRequest](body)
		if err != nil {
			return nil, err
		}
		errs, err := h.agent.SessionErrors(req.ID)
		if err != nil {
			return nil, err
		}
		if errs == nil {
			errs = []string{}
		}
		return SessionErrorsResult{Errors: errs}, nil

	case "/v1/session/mcp":
		req, err := decode[SessionMCPRequest](body)
		if err != nil {
			return nil, err
		}
		signal, err := parseSignal(req.Signal)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.MCP(req.ID, req.Op, signal)
		if err != nil {
			return nil, err
		}
		return SessionMCPResult{ExitCode: result.ExitCode, PID: result.PID}, nil

	case "/v1/session/mcp_stack":
		req, err := decode[SessionIDRequest](body)
		if err != nil {
			return nil, err
		}
		data, err := h.agent.MCPStack(req.ID)
		if err != nil {
			return nil, err
		}
		return SessionMCPStackResult{Data: data}, nil

	case "/v1/session/end":
		req, err := decode[SessionIDRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.EndSession(req.ID); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	// The wait_no_conns endpoint serves the end-to-end test harness only.
	case "/v1/session/wait_no_conns":
		req, err := decode[SessionWaitNoConnectionsRequest](body)
		if err != nil {
			return nil, err
		}
		ok, err := h.agent.WaitNoConnections(req.ID, time.Duration(req.TimeoutMS)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return SessionWaitNoConnectionsResult{OK: ok}, nil

	case "/v1/session/inbox_conns":
		req, err := decode[SessionIDRequest](body)
		if err != nil {
			return nil, err
		}
		n, err := h.agent.InboxConnections(req.ID)
		if err != nil {
			return nil, err
		}
		return InboxConnectionsResult{N: n}, nil

	case "/v1/broker/start":
		req, err := decode[BrokerStartRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.StartBroker(node.AgentBrokerSpec{
			Path:       req.Path,
			Args:       req.Args,
			ConfigYAML: req.ConfigYAML,
			Env:        req.Env,
			Bound:      time.Duration(req.BoundMS) * time.Millisecond,
		})
		if err != nil {
			return nil, err
		}
		return BrokerStartResult{
			Running:    result.Running,
			PID:        result.PID,
			ExitCode:   result.ExitCode,
			StderrLast: result.StderrLast,
		}, nil

	case "/v1/broker/signal":
		req, err := decode[BrokerSignalRequest](body)
		if err != nil {
			return nil, err
		}
		signal, err := parseSignal(req.Signal)
		if err != nil {
			return nil, err
		}
		if err := h.agent.SignalBroker(signal); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/broker/wait":
		req, err := decode[BrokerWaitRequest](body)
		if err != nil {
			return nil, err
		}
		code, err := h.agent.WaitBroker(time.Duration(req.BoundMS) * time.Millisecond)
		if err != nil {
			return nil, err
		}
		return BrokerWaitResult{ExitCode: code}, nil

	case "/v1/broker/settle":
		req, err := decode[BrokerSettleRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.SettleBroker(time.Duration(req.BoundMS) * time.Millisecond); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/broker/log":
		req, err := decode[BrokerLogRequest](body)
		if err != nil {
			return nil, err
		}
		data, err := h.agent.BrokerLog(req.All)
		if err != nil {
			return nil, err
		}
		return BrokerLogResult{Data: data}, nil

	case "/v1/local":
		req, err := decode[LocalRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.Local(node.AgentLocalRequest{
			RPC:   req.RPC,
			Key:   req.Key,
			Since: req.Since,
			Limit: req.Limit,
		})
		if err != nil {
			return nil, err
		}
		return localResult(result), nil

	case "/v1/procs":
		req, err := decode[ProcsRequest](body)
		if err != nil {
			return nil, err
		}
		procs, err := h.agent.Procs(req.Kind)
		if err != nil {
			return nil, err
		}
		out := make([]ProcInfo, 0, len(procs))
		for _, proc := range procs {
			out = append(out, ProcInfo{PID: proc.PID, PPID: proc.PPID, SID: proc.SID, UID: proc.UID, Args: proc.Args, Env: proc.Env})
		}
		return out, nil

	case "/v1/workspace":
		req, err := decode[WorkspaceRequest](body)
		if err != nil {
			return nil, err
		}
		path, err := h.agent.Workspace(node.AgentWorkspace{Kind: req.Kind, Origin: req.Origin, ProjectYAML: req.ProjectYAML})
		if err != nil {
			return nil, err
		}
		return WorkspaceResult{Path: path}, nil

	case "/v1/file/read":
		req, err := decode[FileReadRequest](body)
		if err != nil {
			return nil, err
		}
		data, missing, err := h.agent.ReadFile(req.Path)
		if err != nil {
			return nil, err
		}
		return FileReadResult{Data: data, Missing: missing}, nil

	case "/v1/file/write":
		req, err := decode[FileWriteRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.WriteFile(req.Path, req.Data, os.FileMode(req.Mode)); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/trustdir/ensure":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		if err := h.agent.EnsureTrustDir(); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/file/list":
		req, err := decode[FileListRequest](body)
		if err != nil {
			return nil, err
		}
		names, err := h.agent.ListFiles(req.Path)
		if err != nil {
			return nil, err
		}
		return FileListResult{Names: names}, nil

	case "/v1/port/hold":
		req, err := decode[PortHoldRequest](body)
		if err != nil {
			return nil, err
		}
		id, addr, err := h.agent.HoldPort(req.Addr)
		if err != nil {
			return nil, err
		}
		return PortHoldResult{ID: id, Addr: addr}, nil

	case "/v1/port/release":
		req, err := decode[PortReleaseRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.ReleasePort(req.ID); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/probe/tcp":
		req, err := decode[ProbeTCPRequest](body)
		if err != nil {
			return nil, err
		}
		return ProbeTCPResult{OK: h.agent.ProbeTCP(req.Addr, time.Duration(req.TimeoutMS)*time.Millisecond)}, nil

	case "/v1/probe/conn_open":
		req, err := decode[ConnOpenRequest](body)
		if err != nil {
			return nil, err
		}
		id, err := h.agent.OpenConn(req.Addr, 0)
		if err != nil {
			return nil, err
		}
		return ConnOpenResult{ID: id}, nil

	case "/v1/probe/conn_alive":
		req, err := decode[ConnAliveRequest](body)
		if err != nil {
			return nil, err
		}
		alive, err := h.agent.ConnAlive(req.ID)
		if err != nil {
			return nil, err
		}
		return ConnAliveResult{Alive: alive}, nil

	case "/v1/probe/conn_closed":
		req, err := decode[ConnAliveRequest](body)
		if err != nil {
			return nil, err
		}
		closed, err := h.agent.ConnClosed(req.ID)
		if err != nil {
			return nil, err
		}
		return ConnClosedResult{Closed: closed}, nil

	case "/v1/probe/conn_write":
		req, err := decode[ConnWriteRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.WriteConn(req.ID, req.Data); err != nil {
			return nil, err
		}
		return ConnWriteResult{}, nil

	case "/v1/flood/start":
		req, err := decode[FloodStartRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.FloodStart(node.FloodSpec{
			Addr:      req.Addr,
			Sources:   req.Sources,
			PerSource: req.PerSource,
		}); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/flood/stats":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		stats, err := h.agent.FloodStats()
		if err != nil {
			return nil, err
		}
		return FloodStatsResult{
			Dialed:  stats.Dialed,
			Open:    stats.Open,
			MaxOpen: stats.MaxOpen,
			Closed:  stats.Closed,
		}, nil

	case "/v1/flood/stop":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		if err := h.agent.FloodStop(); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/probe/hello":
		req, err := decode[ProbeHelloRequest](body)
		if err != nil {
			return nil, err
		}
		reason, err := h.agent.ProbeHello(req.Addr, time.Duration(req.TimeoutMS)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return ProbeHelloResult{Reason: reason}, nil

	case "/v1/relay/start":
		req, err := decode[RelayStartRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.StartRelay(req.Listen, req.Upstream); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relay/stats":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		streams, up, down, err := h.agent.RelayStats()
		if err != nil {
			return nil, err
		}
		return RelayStatsResult{Streams: streams, FramesUp: up, FramesDown: down}, nil

	case "/v1/certrecorder/start":
		req, err := decode[CertRecorderStartRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.StartCertRecorder(req.Listen); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/certrecorder/stats":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		stats, err := h.agent.CertRecorderStats()
		if err != nil {
			return nil, err
		}
		return CertRecorderStatsResult{
			Handshakes:          stats.Handshakes,
			ClientCertificates:  stats.ClientCertificates,
			BytesAfterHandshake: stats.BytesAfterHandshake,
			Fingerprint:         stats.Fingerprint,
		}, nil
	case "/v1/relayproc/start":
		req, err := decode[RelayProcStartRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.StartRelayProc(node.AgentRelayProcSpec{
			Args:       req.Args,
			Env:        req.Env,
			StatusFile: req.StatusFile,
			Bound:      time.Duration(req.BoundMS) * time.Millisecond,
		})
		if err != nil {
			return nil, err
		}
		return RelayProcStartResult{
			Running:    result.Running,
			PID:        result.PID,
			ExitCode:   result.ExitCode,
			StderrLast: result.StderrLast,
		}, nil

	case "/v1/relayproc/signal":
		req, err := decode[RelayProcSignalRequest](body)
		if err != nil {
			return nil, err
		}
		signal, err := parseSignal(req.Signal)
		if err != nil {
			return nil, err
		}
		if err := h.agent.SignalRelayProc(signal); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayproc/wait":
		req, err := decode[RelayProcWaitRequest](body)
		if err != nil {
			return nil, err
		}
		code, err := h.agent.WaitRelayProc(time.Duration(req.BoundMS) * time.Millisecond)
		if err != nil {
			return nil, err
		}
		return RelayProcWaitResult{ExitCode: code}, nil

	case "/v1/relayproc/log":
		req, err := decode[RelayProcLogRequest](body)
		if err != nil {
			return nil, err
		}
		data, err := h.agent.RelayProcLog(req.All)
		if err != nil {
			return nil, err
		}
		return RelayProcLogResult{Data: data}, nil

	case "/v1/probe/relay":
		req, err := decode[RelayProbeRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.ProbeRelay(node.RelayProbeSpec{
			Addr:            req.Addr,
			ServerName:      req.ServerName,
			RootCAsPEM:      req.RootCAsPEM,
			TrustSelfSigned: req.TrustSelfSigned,
			NoALPN:          req.NoALPN,
			ALPN:            req.ALPN,
			APIKey:          req.APIKey,
			DialID:          req.DialID,
			Timeout:         time.Duration(req.TimeoutMS) * time.Millisecond,
		})
		if err != nil {
			return nil, err
		}
		return RelayProbeResult{
			HandshakeErr:   result.HandshakeErr,
			ALPN:           result.ALPN,
			LeafSelfSigned: result.LeafSelfSigned,
			LeafNotAfter:   result.LeafNotAfter,
			LeafSHA256:     result.LeafSHA256,
			LeafHosts:      result.LeafHosts,
			Answer:         result.Answer,
			Status:         result.Status,
			RetryAfterMS:   result.RetryAfter.Milliseconds(),
			Versions:       result.Versions,
			User:           result.User,
			KeyID:          result.KeyID,
			Address:        result.Address,
			Limits:         result.Limits,
		}, nil

	case "/v1/faultyrelay/start":
		req, err := decode[FaultyRelayStartRequest](body)
		if err != nil {
			return nil, err
		}
		addr, err := h.agent.StartFaultyRelay(node.AgentFaultyRelaySpec{
			Listen:  req.Listen,
			CertPEM: req.CertPEM,
			KeyPEM:  req.KeyPEM,
			Address: req.Address,
		})
		if err != nil {
			return nil, err
		}
		return FaultyRelayStartResult{Addr: addr}, nil

	case "/v1/faultyrelay/control":
		req, err := decode[FaultyRelayControlRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.FaultyRelayControl(node.AgentFaultyRelayControl{
			Op:       req.Op,
			DialID:   req.DialID,
			TargetID: req.TargetID,
			Offset:   req.Offset,
			Endpoint: req.Endpoint,
			Refusal: node.FaultyRefusal{
				Code:             req.Code,
				Limit:            req.Limit,
				Cause:            req.Cause,
				Detail:           req.Detail,
				CanonicalAddress: req.CanonicalAddress,
				RetryAfter:       time.Duration(req.RetryAfterMS) * time.Millisecond,
				Supported:        req.Supported,
				Status:           req.Status,
			},
			Location:  req.Location,
			Endpoints: faultyRelayEndpoints(req.Endpoints),
			Values:    node.FaultyValues{User: req.User, Address: req.Address, DialID: req.DialID},
			On:        req.On,
			ID:        req.ID,
			APIKey:    req.APIKey,
			Code:      relayproto.Code(req.Code),
			CloseCode: relayproto.CloseCode(req.CloseCode),
		})
		if err != nil {
			return nil, err
		}
		return FaultyRelayControlResult{OK: result.OK, Count: result.Count}, nil

	case "/v1/faultyrelay/legs":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		legs, err := h.agent.FaultyRelayLegs()
		if err != nil {
			return nil, err
		}
		return faultyRelayLegsResult(legs), nil

	case "/v1/faultyrelay/stop":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		if err := h.agent.StopFaultyRelay(); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/dialproxy/rule/add":
		req, err := decode[DialProxyAddRuleRequest](body)
		if err != nil {
			return nil, err
		}
		id, err := h.agent.AddDialRule(node.DialRule{Targets: req.Targets, Action: req.Action, Purpose: req.Purpose})
		if err != nil {
			return nil, err
		}
		return DialProxyAddRuleResult{ID: id}, nil

	case "/v1/dialproxy/rule/remove":
		req, err := decode[DialProxyRemoveRuleRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RemoveDialRule(req.ID); err != nil {
			return nil, err
		}
		return DialProxyRemoveRuleResult{}, nil

	case "/v1/dialproxy/hosts":
		req, err := decode[DialProxySetHostsRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.SetDialHosts(req.Hosts); err != nil {
			return nil, err
		}
		return DialProxySetHostsResult{}, nil

	case "/v1/dialproxy/conns":
		req, err := decode[DialProxyConnsRequest](body)
		if err != nil {
			return nil, err
		}
		conns, err := h.agent.DialConns(req.Target, req.IncludeClosed, req.IncludeAgent)
		if err != nil {
			return nil, err
		}
		return dialProxyConnsResult(conns), nil

	case "/v1/dialproxy/reset":
		req, err := decode[DialProxyResetRequest](body)
		if err != nil {
			return nil, err
		}
		count, err := h.agent.ResetDialConns(dialProxyMatch(req.Match))
		if err != nil {
			return nil, err
		}
		return DialProxyResetResult{Count: count}, nil

	case "/v1/dialproxy/stall":
		req, err := decode[DialProxyStallRequest](body)
		if err != nil {
			return nil, err
		}
		id, err := h.agent.StallDialConns(dialProxyMatch(req.Match))
		if err != nil {
			return nil, err
		}
		return DialProxyStallResult{ID: id}, nil

	case "/v1/dialproxy/unstall":
		req, err := decode[DialProxyUnstallRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.UnstallDialConns(req.ID); err != nil {
			return nil, err
		}
		return DialProxyUnstallResult{}, nil

	case "/v1/dialproxy/record":
		req, err := decode[DialProxyRecordRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RecordDialConns(req.Target, req.Limit); err != nil {
			return nil, err
		}
		return DialProxyRecordResult{}, nil

	case "/v1/dialproxy/scan":
		req, err := decode[DialProxyScanRequest](body)
		if err != nil {
			return nil, err
		}
		found, err := h.agent.ScanDialConn(req.ID, req.Needles)
		if err != nil {
			return nil, err
		}
		return DialProxyScanResult{Found: found}, nil

	case "/v1/dialproxy/tls":
		req, err := decode[DialProxyTLSRecordsRequest](body)
		if err != nil {
			return nil, err
		}
		records, recorded, err := h.agent.DialConnTLSRecordsWithBytes(req.ID, req.Direction)
		if err != nil {
			return nil, err
		}
		return dialProxyTLSRecordsResult(records, recorded), nil
	case "/v1/forward/start":
		req, err := decode[ForwardStartRequest](body)
		if err != nil {
			return nil, err
		}
		addr, err := h.agent.StartForward(req.ID, node.ForwardSpec{
			Listen:   req.Listen,
			Upstream: req.Upstream,
		})
		if err != nil {
			return nil, err
		}
		return ForwardStartResult{Addr: addr}, nil

	case "/v1/forward/stop":
		req, err := decode[ForwardStopRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.StopForward(req.ID); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/forward/conns":
		req, err := decode[ForwardConnsRequest](body)
		if err != nil {
			return nil, err
		}
		conns, err := h.agent.ForwardConns(req.ID)
		if err != nil {
			return nil, err
		}
		return forwardConnsResult(conns), nil

	case "/v1/forward/reset":
		req, err := decode[ForwardResetRequest](body)
		if err != nil {
			return nil, err
		}
		count, err := h.agent.ResetForwardConns(req.ID)
		if err != nil {
			return nil, err
		}
		return ForwardResetResult{Count: count}, nil

	case "/v1/relaydialer/start":
		req, err := decode[RelayDialerStartRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.StartRelayDialer(node.RelayDialerSpec{
			Relay:      req.Relay,
			Name:       req.Name,
			APIKey:     req.APIKey,
			ID:         req.ID,
			Mode:       req.Mode,
			Hold:       req.Hold,
			Timeout:    time.Duration(req.TimeoutMS) * time.Millisecond,
			NoRedial:   req.NoRedial,
			Stagger:    time.Duration(req.StaggerMS) * time.Millisecond,
			KeyPEM:     req.KeyPEM,
			CertPEM:    req.CertPEM,
			Purpose:    req.Purpose,
			FirstFrame: req.FirstFrame,
			OfferID:    req.OfferID,
		}); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relaydialer/status":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		status, err := h.agent.RelayDialerStatus()
		if err != nil {
			return nil, err
		}
		conns := make([]RelayDialerConn, 0, len(status.Conns))
		for _, conn := range status.Conns {
			conns = append(conns, RelayDialerConn{ID: conn.ID, OpenedAt: conn.OpenedAt, ClosedAt: conn.ClosedAt, CloseReason: conn.CloseReason})
		}
		return RelayDialerStatusResult{
			Open:        status.Open,
			Reject:      status.Reject,
			Fingerprint: status.Fingerprint,
			Done:        status.Done,
			Error:       status.Error,
			Conns:       conns,
		}, nil

	case "/v1/relaydialer/stop":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		if err := h.agent.StopRelayDialer(); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayclient/identity":
		req, err := decode[RelayClientIdentityRequest](body)
		if err != nil {
			return nil, err
		}
		fingerprint, err := h.agent.RelayClientIdentity(req.Name)
		if err != nil {
			return nil, err
		}
		return RelayClientIdentityResult{Fingerprint: fingerprint}, nil

	case "/v1/relayclient/open":
		req, err := decode[RelayClientOpenRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.RelayClientOpen(node.RelayClientOpenSpec{
			Identity:           req.Identity,
			Addr:               req.Addr,
			Kind:               req.Kind,
			APIKey:             req.APIKey,
			ALPN:               req.ALPN,
			ClaimedID:          req.ClaimedID,
			DialID:             req.DialID,
			Purpose:            req.Purpose,
			NoPurpose:          req.NoPurpose,
			AcceptID:           req.AcceptID,
			DeclineReason:      req.DeclineReason,
			NoData:             req.NoData,
			PublicKey:          req.PublicKey,
			Nonce:              req.Nonce,
			RecordRegistration: req.RecordRegistration,
			Replay:             req.Replay,
			EndpointURL:        req.EndpointURL,
			Token:              req.Token,
			AutoAccept:         req.AutoAccept,
			Keepalive:          time.Duration(req.KeepaliveMS) * time.Millisecond,
			Bound:              time.Duration(req.BoundMS) * time.Millisecond,
			Request:            relayClientRequest(req.Request),
		})
		if err != nil {
			return nil, err
		}
		return relayClientOpenResult(result), nil

	case "/v1/relayclient/events":
		req, err := decode[RelayClientEventsRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.RelayClientEvents(req.Leg)
		if err != nil {
			return nil, err
		}
		return relayClientEventsResult(result), nil

	case "/v1/relayclient/pump":
		req, err := decode[RelayClientPumpRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RelayClientPump(req.Leg, time.Duration(req.DurationMS)*time.Millisecond); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayclient/stats":
		req, err := decode[RelayClientStatsRequest](body)
		if err != nil {
			return nil, err
		}
		stats, err := h.agent.RelayClientStats(req.Leg)
		if err != nil {
			return nil, err
		}
		return relayClientStatsResult(stats), nil

	case "/v1/relayclient/close":
		req, err := decode[RelayClientCloseRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RelayClientClose(req.Leg); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayclient/keepalive":
		req, err := decode[RelayClientKeepaliveRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RelayClientSetKeepalive(req.Leg, time.Duration(req.IntervalMS)*time.Millisecond); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayclient/secrets":
		req, err := decode[RelayClientSecretsRequest](body)
		if err != nil {
			return nil, err
		}
		secrets, err := h.agent.RelayClientSecrets(req.Leg)
		if err != nil {
			return nil, err
		}
		return RelayClientSecretsResult{Tokens: secrets.Tokens, Nonces: secrets.Nonces}, nil

	case "/v1/relayclient/registration":
		req, err := decode[RelayClientRegistrationRequest](body)
		if err != nil {
			return nil, err
		}
		data, err := h.agent.RelayClientRegistration(req.Leg)
		if err != nil {
			return nil, err
		}
		return RelayClientRegistrationResult{Data: data}, nil

	case "/v1/relayclient/write":
		req, err := decode[RelayClientWriteRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RelayClientWrite(req.Leg, req.Payload); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayclient/send":
		req, err := decode[RelayClientSendRequest](body)
		if err != nil {
			return nil, err
		}
		written, err := h.agent.RelayClientSend(req.Leg, req.Total, req.FrameSize)
		if err != nil {
			return nil, err
		}
		return RelayClientSendResult{Written: written}, nil

	case "/v1/relayclient/flood":
		req, err := decode[RelayClientFloodRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RelayClientFlood(req.Leg, req.PayloadSize, time.Duration(req.DurationMS)*time.Millisecond); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayclient/ping":
		req, err := decode[RelayClientPingRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RelayClientPing(req.Leg, time.Duration(req.IntervalMS)*time.Millisecond, req.Count); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayclient/pongs":
		req, err := decode[RelayClientPongsRequest](body)
		if err != nil {
			return nil, err
		}
		count, err := h.agent.RelayClientPongs(req.Leg)
		if err != nil {
			return nil, err
		}
		return RelayClientPongsResult{Count: count}, nil

	case "/v1/relayclient/fragment":
		req, err := decode[RelayClientFragmentRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RelayClientFragment(req.Leg, req.Parts); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/relayclient/fragments_endless":
		req, err := decode[RelayClientFragmentsEndlessRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.RelayClientFragmentsEndless(req.Leg, time.Duration(req.DurationMS)*time.Millisecond); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/exec":
		req, err := decode[ExecRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.ExecProgram(req.Argv, req.Program, req.Env, time.Duration(req.TimeoutMS)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return ExecResult{ExitCode: result.ExitCode, Stdout: result.Stdout, Stderr: result.Stderr}, nil

	case "/v1/chat/start":
		req, err := decode[ChatStartRequest](body)
		if err != nil {
			return nil, err
		}
		info, err := h.agent.StartChat(node.AgentChatSpec{
			Args:     req.Args,
			Workdir:  req.Workdir,
			Terminal: req.Terminal,
			Env:      req.Env,
		})
		if err != nil {
			return nil, err
		}
		return ChatStartResult{ID: info.ID, PID: info.PID}, nil

	case "/v1/program/start":
		req, err := decode[ProgramStartRequest](body)
		if err != nil {
			return nil, err
		}
		if req.Path == "" {
			return nil, fmt.Errorf("program start: path is required")
		}
		info, err := h.agent.StartProgram(node.AgentProgramSpec{
			Path:    req.Path,
			Args:    req.Args,
			Workdir: req.Workdir,
			Env:     req.Env,
		})
		if err != nil {
			return nil, err
		}
		return ChatStartResult{ID: info.ID, PID: info.PID}, nil

	case "/v1/chat/write":
		req, err := decode[ChatWriteRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.ChatWriteLine(req.ID, req.Line); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/chat/lines":
		req, err := decode[ChatIDRequest](body)
		if err != nil {
			return nil, err
		}
		lines, err := h.agent.ChatLines(req.ID)
		if err != nil {
			return nil, err
		}
		if lines == nil {
			lines = []string{}
		}
		return ChatLinesResult{Lines: lines}, nil

	case "/v1/chat/close_input":
		req, err := decode[ChatIDRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.ChatCloseInput(req.ID); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/chat/signal":
		req, err := decode[ChatSignalRequest](body)
		if err != nil {
			return nil, err
		}
		signal, err := parseSignal(req.Signal)
		if err != nil {
			return nil, err
		}
		if err := h.agent.ChatSignal(req.ID, signal); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/chat/wait":
		req, err := decode[ChatWaitRequest](body)
		if err != nil {
			return nil, err
		}
		exitCode, stderr, err := h.agent.ChatWait(req.ID, time.Duration(req.BoundMS)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return ChatWaitResult{ExitCode: exitCode, Stderr: stderr}, nil

	case "/v1/terminal/run":
		req, err := decode[TerminalRunRequest](body)
		if err != nil {
			return nil, err
		}
		result, err := h.agent.RunTerminal(node.AgentTerminalSpec{
			Args:    req.Args,
			Prompt:  req.Prompt,
			Lines:   req.Lines,
			Workdir: req.Workdir,
			Env:     req.Env,
			Timeout: time.Duration(req.TimeoutMS) * time.Millisecond,
		})
		if err != nil {
			return nil, err
		}
		return TerminalRunResult{ExitCode: result.ExitCode, Output: result.Output, Stderr: result.Stderr}, nil

	case "/v1/gateway/start":
		req, err := decode[GatewayStartRequest](body)
		if err != nil {
			return nil, err
		}
		addr, err := h.agent.StartGateway(req.ID, node.GatewayConfig{
			Listen:      req.Listen,
			Upstream:    req.Upstream,
			CertPEM:     req.CertPEM,
			KeyPEM:      req.KeyPEM,
			Header:      req.Header,
			RecordLimit: req.RecordLimit,
		})
		if err != nil {
			return nil, err
		}
		return GatewayStartResult{Addr: addr}, nil

	case "/v1/gateway/stop":
		req, err := decode[GatewayIDRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.StopGateway(req.ID); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/requests":
		req, err := decode[GatewayIDRequest](body)
		if err != nil {
			return nil, err
		}
		lines, err := h.agent.GatewayRequests(req.ID)
		if err != nil {
			return nil, err
		}
		if lines == nil {
			lines = []string{}
		}
		return GatewayRequestsResult{Lines: lines}, nil

	case "/v1/gateway/request-upstreams":
		req, err := decode[GatewayIDRequest](body)
		if err != nil {
			return nil, err
		}
		pairs, err := h.agent.GatewayRequestUpstreams(req.ID)
		if err != nil {
			return nil, err
		}
		requests := make([]GatewayRequestUpstream, 0, len(pairs))
		for _, pair := range pairs {
			requests = append(requests, GatewayRequestUpstream{Line: pair.Line, Client: pair.Client, Upstream: pair.Upstream})
		}
		return GatewayRequestUpstreamsResult{Requests: requests}, nil

	case "/v1/gateway/upstream":
		req, err := decode[GatewayUpstreamRequest](body)
		if err != nil {
			return nil, err
		}
		total, truncated, found, err := h.agent.GatewayUpstream(req.ID, req.Needles, req.WebSockets)
		if err != nil {
			return nil, err
		}
		if found == nil {
			found = []bool{}
		}
		return GatewayUpstreamResult{Bytes: total, Truncated: truncated, Found: found}, nil

	case "/v1/gateway/log":
		req, err := decode[GatewayIDRequest](body)
		if err != nil {
			return nil, err
		}
		log, err := h.agent.GatewayLog(req.ID)
		if err != nil {
			return nil, err
		}
		if log == nil {
			log = []byte{}
		}
		return GatewayLogResult{Log: log}, nil

	case "/v1/gateway/buffer":
		req, err := decode[GatewayBufferRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayBuffer(req.ID, req.On); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/cut":
		req, err := decode[GatewayCutRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayCut(req.ID, time.Duration(req.IdleMS)*time.Millisecond); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/stall":
		req, err := decode[GatewayStallRequest](body)
		if err != nil {
			return nil, err
		}
		stall, err := h.agent.GatewayStall(req.ID, node.GatewayMatch{Path: req.Match.Path, Remote: req.Match.Remote})
		if err != nil {
			return nil, err
		}
		return GatewayStallResult{Stall: stall}, nil

	case "/v1/gateway/unstall":
		req, err := decode[GatewayUnstallRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayUnstall(req.ID, req.Stall); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/drop":
		req, err := decode[GatewayDropRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayDrop(req.ID, req.DropMethod, req.DropPath, req.UntilMethod, req.UntilPath); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/clear_drop":
		req, err := decode[GatewayIDRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayClearDrop(req.ID); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/forge":
		req, err := decode[GatewayForgeRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayForge(req.ID, req.Value); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/strip":
		req, err := decode[GatewayStripRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayStrip(req.ID, req.On); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/delay_upgrade":
		req, err := decode[GatewayDelayUpgradeRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayDelayUpgrade(req.ID, time.Duration(req.DelayMS)*time.Millisecond); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/gateway/pool":
		req, err := decode[GatewayPoolRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.GatewayPool(req.ID, req.Size); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/connectproxy/start":
		req, err := decode[ConnectProxyStartRequest](body)
		if err != nil {
			return nil, err
		}
		addr, err := h.agent.StartConnectProxy(req.ID, node.ConnectProxyConfig{
			Listen:      req.Listen,
			RequireAuth: req.RequireAuth,
			Status:      req.Status,
			Redirect:    req.Redirect,
		})
		if err != nil {
			return nil, err
		}
		return ConnectProxyStartResult{Addr: addr}, nil

	case "/v1/connectproxy/stop":
		req, err := decode[ConnectProxyIDRequest](body)
		if err != nil {
			return nil, err
		}
		if err := h.agent.StopConnectProxy(req.ID); err != nil {
			return nil, err
		}
		return struct{}{}, nil

	case "/v1/connectproxy/connects":
		req, err := decode[ConnectProxyIDRequest](body)
		if err != nil {
			return nil, err
		}
		records, err := h.agent.ConnectProxyConnects(req.ID)
		if err != nil {
			return nil, err
		}
		connects := make([]ConnectProxyConnect, 0, len(records))
		for _, record := range records {
			connects = append(connects, ConnectProxyConnect{Target: record.Target, Status: record.Status, HasCredentials: record.HasCredentials})
		}
		return ConnectProxyConnectsResult{Connects: connects}, nil

	case "/v1/shutdown":
		if _, err := decode[struct{}](body); err != nil {
			return nil, err
		}
		h.agent.Shutdown()
		return struct{}{}, nil

	default:
		return nil, fmt.Errorf("ctl: unknown endpoint %q", path)
	}
}

// startedAtTime converts a request's started_at Unix milliseconds to the time
// the node agent's fake options take; 0 means none was given.
func startedAtTime(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// decode unmarshals a request body into T; an empty body is a zero request.
func decode[T any](body []byte) (T, error) {
	var req T
	if len(body) == 0 {
		return req, nil
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return req, fmt.Errorf("ctl: invalid request: %w", err)
	}
	return req, nil
}

func writeEnvelope(w http.ResponseWriter, envelope Envelope) {
	w.Header().Set("Content-Type", "application/json")
	data, err := json.Marshal(envelope)
	if err != nil {
		http.Error(w, "ctl: encoding envelope", http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(data)
}

func parseSignal(name string) (syscall.Signal, error) {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "", "SIGINT", "INT":
		return syscall.SIGINT, nil
	case "SIGTERM", "TERM":
		return syscall.SIGTERM, nil
	case "SIGKILL", "KILL":
		return syscall.SIGKILL, nil
	case "SIGHUP", "HUP":
		return syscall.SIGHUP, nil
	case "SIGUSR1", "USR1":
		return syscall.SIGUSR1, nil
	case "SIGUSR2", "USR2":
		return syscall.SIGUSR2, nil
	}
	if number, err := strconv.Atoi(strings.TrimSpace(name)); err == nil && number > 0 {
		return syscall.Signal(number), nil
	}
	return 0, fmt.Errorf("ctl: unknown signal %q", name)
}

func sessionInfo(info node.AgentSessionInfo) SessionInfo {
	return SessionInfo{
		ID:         info.ID,
		SocketPath: info.SocketPath,
		ConfigDir:  info.ConfigDir,
		RecordPath: info.RecordPath,
		FakePID:    info.FakePID,
		MCPPID:     info.MCPPID,
	}
}

func sessionCallResult(result node.AgentCallResult) SessionCallResult {
	out := SessionCallResult{
		IsError:   result.IsError,
		Text:      result.Text,
		ElapsedMS: result.Elapsed.Milliseconds(),
	}
	if result.Structured != nil {
		out.Structured = json.RawMessage(result.Structured)
	}
	return out
}

func sessionFramesResult(result node.AgentFrames) SessionFramesResult {
	frames := make([]SessionFrame, 0, len(result.Frames))
	for _, frame := range result.Frames {
		frames = append(frames, SessionFrame{
			Raw:       frame.Raw,
			Auth:      frame.Auth,
			AuthRaw:   frame.AuthRaw,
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
	return SessionFramesResult{Frames: frames, OK: result.OK}
}

func localResult(result node.AgentLocalResult) LocalResult {
	out := LocalResult{}
	if result.Response != nil {
		out.Response = json.RawMessage(result.Response)
	}
	if result.ErrorDetail != nil {
		out.ErrorDetail = json.RawMessage(result.ErrorDetail)
	}
	if result.Events != nil {
		out.Events = make([]json.RawMessage, 0, len(result.Events))
		for _, event := range result.Events {
			out.Events = append(out.Events, json.RawMessage(event))
		}
	}
	return out
}

func relayClientOpenResult(result node.RelayClientOpenResult) RelayClientOpenResult {
	return RelayClientOpenResult{
		Leg: result.Leg,
		Answer: RelayClientAnswer{
			Kind:             result.Answer.Kind,
			Reason:           result.Answer.Reason,
			RetryAfterMS:     result.Answer.RetryAfter.Milliseconds(),
			At:               result.Answer.At,
			Status:           result.Answer.Status,
			Close:            result.Answer.Close,
			Limit:            result.Answer.Limit,
			Cause:            result.Answer.Cause,
			CanonicalAddress: result.Answer.CanonicalAddress,
			Detail:           result.Answer.Detail,
			Supported:        result.Answer.Supported,
			Header:           result.Answer.Header,
			Body:             result.Answer.Body,
			Token:            result.Answer.Token,
			Endpoints:        result.Answer.Endpoints,
			DialID:           result.Answer.DialID,
			Nonce:            result.Answer.Nonce,
		},
	}
}

func relayClientEventsResult(result node.RelayClientEventsResult) RelayClientEventsResult {
	events := make([]RelayClientEvent, 0, len(result.Events))
	for _, event := range result.Events {
		events = append(events, RelayClientEvent{
			Kind:      event.Kind,
			At:        event.At,
			DialID:    event.DialID,
			DialerTag: event.DialerTag,
			Purpose:   event.Purpose,
			Code:      event.Code,
			Reason:    event.Reason,
			Limit:     event.Limit,
			AcceptLeg: event.AcceptLeg,
			AcceptAt:  event.AcceptAt,
			AcceptErr: event.AcceptErr,
		})
	}
	return RelayClientEventsResult{
		Events:      events,
		Closed:      result.Closed,
		ClosedAt:    result.ClosedAt,
		CloseCode:   result.CloseCode,
		CloseReason: result.CloseReason,
	}
}

func relayClientStatsResult(stats node.RelayClientStats) RelayClientStatsResult {
	return RelayClientStatsResult{
		BytesWritten:        stats.BytesWritten,
		BytesRead:           stats.BytesRead,
		FirstWrite:          stats.FirstWrite,
		LastWrite:           stats.LastWrite,
		FirstRead:           stats.FirstRead,
		LastRead:            stats.LastRead,
		Keepalives:          stats.Keepalives,
		LastKeepaliveStatus: stats.LastKeepaliveStatus,
	}
}

func dialProxyMatch(match DialProxyMatch) node.ConnMatch {
	return node.ConnMatch{ID: match.ID, Local: match.Local, Remote: match.Remote, Target: match.Target, Purpose: match.Purpose}
}

func dialProxyConnsResult(conns []node.DialConn) DialProxyConnsResult {
	out := make([]DialProxyConn, 0, len(conns))
	for _, conn := range conns {
		out = append(out, DialProxyConn{
			ID:          conn.ID,
			Network:     conn.Network,
			Target:      conn.Target,
			Local:       conn.Local,
			Remote:      conn.Remote,
			Outcome:     conn.Outcome,
			State:       conn.State,
			CloseBy:     conn.CloseBy,
			Origin:      conn.Origin,
			PID:         conn.PID,
			Purpose:     conn.Purpose,
			At:          conn.At,
			ConnectedAt: conn.ConnectedAt,
			ClosedAt:    conn.ClosedAt,
			BytesUp:     conn.BytesUp,
			BytesDown:   conn.BytesDown,
			BytesHeld:   conn.BytesHeld,
		})
	}
	return DialProxyConnsResult{Conns: out}
}

func dialProxyTLSRecordsResult(records []node.TLSRecord, recorded int64) DialProxyTLSRecordsResult {
	out := make([]DialProxyTLSRecord, 0, len(records))
	for _, record := range records {
		out = append(out, DialProxyTLSRecord{Type: record.Type, Version: record.Version, Length: record.Length})
	}
	return DialProxyTLSRecordsResult{Records: out, Bytes: recorded}
}

// relayClientRequest maps a request leg's request to its node type, keeping nil
// nil so an absent request stays absent.
func relayClientRequest(request *RelayClientRequest) *node.RelayClientRequest {
	if request == nil {
		return nil
	}
	return &node.RelayClientRequest{
		Method:   request.Method,
		Path:     request.Path,
		Header:   request.Header,
		Body:     request.Body,
		Raw:      request.Raw,
		KeepOpen: request.KeepOpen,
	}
}

// faultyRelayEndpoints maps the endpoints a control states to their node type,
// keeping nil nil so the relay's default is restored.
func faultyRelayEndpoints(endpoints []FaultyEndpoint) []node.FaultyEndpoint {
	if endpoints == nil {
		return nil
	}
	out := make([]node.FaultyEndpoint, 0, len(endpoints))
	for _, endpoint := range endpoints {
		out = append(out, node.FaultyEndpoint{Protocol: endpoint.Protocol, URL: endpoint.URL})
	}
	return out
}

func faultyRelayLegsResult(legs []node.FaultyRelayLeg) FaultyRelayLegsResult {
	out := make([]FaultyRelayLeg, 0, len(legs))
	for _, leg := range legs {
		out = append(out, FaultyRelayLeg{
			At:            leg.At,
			Remote:        leg.Remote,
			Kind:          leg.Kind,
			APIKey:        leg.APIKey,
			RendezvousID:  leg.RendezvousID,
			DeclineReason: leg.DeclineReason,
			Answer:        leg.Answer,
		})
	}
	return FaultyRelayLegsResult{Legs: out}
}

func forwardConnsResult(conns []node.ForwardConn) ForwardConnsResult {
	out := make([]ForwardConn, 0, len(conns))
	for _, conn := range conns {
		out = append(out, ForwardConn{
			Remote:        conn.Remote,
			UpstreamLocal: conn.UpstreamLocal,
			Accepted:      conn.Accepted,
			Up:            conn.Up,
			Down:          conn.Down,
			Open:          conn.Open,
		})
	}
	return ForwardConnsResult{Conns: out}
}
