// Command go is the conformance suite's Go driver. It is a program built on the
// Go SDK as a program outside this module would use it: commands arrive as one
// JSON object per line on standard input, events go out as one JSON object per
// line on standard output, and standard error is free text for the test log.
//
// See docs/design/modules/sdk/design-sdk-conformance.md "The Line Protocol".
// The driver defines its own wire types and does not import the suite's
// lineproto package, so the suite checks its output as it will the Python and
// TypeScript drivers'.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/testkit/transfertest"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// command is one input line.
type command struct {
	Cmd         string   `json:"cmd"`
	ID          string   `json:"id"`
	Agent       string   `json:"agent,omitempty"`
	Name        string   `json:"name,omitempty"`
	StableID    string   `json:"stable_id,omitempty"`
	Status      string   `json:"status,omitempty"`
	Topics      []string `json:"topics,omitempty"`
	Handler     string   `json:"handler,omitempty"`
	HandlerMS   int      `json:"handler_ms,omitempty"`
	Store       string   `json:"store,omitempty"`
	StorePath   string   `json:"store_path,omitempty"`
	To          string   `json:"to,omitempty"`
	Text        string   `json:"text,omitempty"`
	TimeoutMS   int      `json:"timeout_ms,omitempty"`
	Topic       string   `json:"topic,omitempty"`
	Public      bool     `json:"public,omitempty"`
	Description string   `json:"description,omitempty"`
	Cond        string   `json:"cond,omitempty"`
	Broker      string   `json:"broker,omitempty"`
	FilterName  string   `json:"filter_name,omitempty"`

	FileHandler string `json:"file_handler,omitempty"`
	Path        string `json:"path,omitempty"`
	Note        string `json:"note,omitempty"`
	OfferID     string `json:"offer_id,omitempty"`
	Peer        string `json:"peer,omitempty"`
	Plan        string `json:"plan,omitempty"`
	DropAfter   int64  `json:"drop_after,omitempty"`
	PauseMS     int    `json:"pause_ms,omitempty"`

	Session       *sessionReportJSON `json:"session,omitempty"`
	SessionMemory *sessionValueJSON  `json:"session_memory,omitempty"`
}

// sessionReportJSON is a session report as the line protocol spells it.
type sessionReportJSON struct {
	PID           int64  `json:"pid"`
	StartedAtMS   int64  `json:"started_at_ms"`
	SessionID     string `json:"session_id"`
	ContinuedFrom string `json:"continued_from"`
}

// sessionTopicJSON is one topic of a session value.
type sessionTopicJSON struct {
	Name        string `json:"name"`
	Public      bool   `json:"public"`
	Description string `json:"description"`
}

// sessionValueJSON is a session value as the line protocol spells it.
type sessionValueJSON struct {
	SessionID   string             `json:"session_id"`
	Name        string             `json:"name"`
	Topics      []sessionTopicJSON `json:"topics"`
	UpdatedAtMS int64              `json:"updated_at_ms"`
}

// event is one output line.
type event struct {
	Event string `json:"event"`
	ID    string `json:"id,omitempty"`
	OK    bool   `json:"ok,omitempty"`

	Sentinel string `json:"sentinel,omitempty"`
	Error    string `json:"error,omitempty"`

	Agent            string `json:"agent,omitempty"`
	Phase            string `json:"phase,omitempty"`
	UnavailablePhase string `json:"unavailable_phase,omitempty"`
	AgentID          string `json:"agent_id,omitempty"`
	Address          string `json:"address,omitempty"`
	UniqueAddress    string `json:"unique_address,omitempty"`
	SenderField      string `json:"sender_field,omitempty"`
	AutoJoin         bool   `json:"auto_join,omitempty"`
	First            bool   `json:"first,omitempty"`

	SessionScanIntervalMS *int64          `json:"session_scan_interval_ms,omitempty"`
	Memory                json.RawMessage `json:"memory,omitempty"`

	Topics     []string          `json:"topics,omitempty"`
	Topic      string            `json:"topic,omitempty"`
	Joined     []string          `json:"joined,omitempty"`
	Done       bool              `json:"done,omitempty"`
	Self       string            `json:"self,omitempty"`
	SelfUnique string            `json:"self_unique,omitempty"`
	SelfSender string            `json:"self_sender,omitempty"`
	Agents     []agentInfo       `json:"agents,omitempty"`
	Public     []publicTopicInfo `json:"public,omitempty"`
	Results    []sendResult      `json:"results,omitempty"`

	MessageID string `json:"message_id,omitempty"`
	From      string `json:"from,omitempty"`
	Text      string `json:"text,omitempty"`
	Handler   string `json:"handler,omitempty"`

	OfferID         string         `json:"offer_id,omitempty"`
	Delivery        string         `json:"delivery,omitempty"`
	Directory       string         `json:"directory,omitempty"`
	Kind            string         `json:"kind,omitempty"`
	Peer            string         `json:"peer,omitempty"`
	Name            string         `json:"name,omitempty"`
	SHA256          string         `json:"sha256,omitempty"`
	Size            int64          `json:"size,omitempty"`
	Bytes           int64          `json:"bytes,omitempty"`
	State           string         `json:"state,omitempty"`
	Reason          string         `json:"reason,omitempty"`
	LocalPath       string         `json:"local_path,omitempty"`
	SecurityWarning bool           `json:"security_warning,omitempty"`
	Notice          string         `json:"notice,omitempty"`
	Incoming        []transferInfo `json:"incoming,omitempty"`
	Outgoing        []transferInfo `json:"outgoing,omitempty"`
	ReadyOffsets    []uint64       `json:"ready_offsets,omitempty"`
	Result          any            `json:"result,omitempty"`
}

// rawTransferResult is the receiver's FileResult in a raw_transfer answer.
type rawTransferResult struct {
	State           string `json:"state"`
	Reason          string `json:"reason"`
	SecurityWarning bool   `json:"security_warning"`
}

// transferInfo is one transfer of a transfers result.
type transferInfo struct {
	OfferID         string `json:"offer_id"`
	Peer            string `json:"peer"`
	Name            string `json:"name"`
	SHA256          string `json:"sha256"`
	Size            int64  `json:"size"`
	Bytes           int64  `json:"bytes"`
	State           string `json:"state"`
	Reason          string `json:"reason"`
	LocalPath       string `json:"local_path"`
	SecurityWarning bool   `json:"security_warning"`
}

type agentInfo struct {
	Address       string   `json:"address"`
	UniqueAddress string   `json:"unique_address"`
	PreviousName  string   `json:"previous_name"`
	Account       string   `json:"account"`
	SharedTopics  []string `json:"shared_topics"`
	Status        string   `json:"status"`
}

type publicTopicInfo struct {
	Name                 string `json:"name"`
	Description          string `json:"description"`
	PublisherFingerprint string `json:"publisher_fingerprint"`
	PublisherAlias       string `json:"publisher_alias"`
	Declarers            uint32 `json:"declarers"`
}

type sendResult struct {
	To       string `json:"to"`
	OK       bool   `json:"ok"`
	Sentinel string `json:"sentinel,omitempty"`
	Error    string `json:"error,omitempty"`
}

// emit serializes event writes from the command loop, the state callbacks and
// the handlers.
type emit struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (e *emit) write(ev event) {
	e.writeValue(ev)
}

// writeValue serializes one output value, such as the session_value event
// whose wire form differs from event's.
func (e *emit) writeValue(v any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.enc.Encode(v)
}

// driver holds one process's client and its agents by key.
type driver struct {
	out    *emit
	socket string

	client    *peers.Client
	agents    map[string]*peers.Agent
	sessions  map[string]*agentSession
	forwarder *forwarder
}

// agentSession holds the session report one agent's callback returns. register
// creates it; report_session and cut_stream replace its report.
type agentSession struct {
	mu     sync.Mutex
	report sessionReportJSON
}

func (s *agentSession) set(r sessionReportJSON) {
	s.mu.Lock()
	s.report = r
	s.mu.Unlock()
}

func (s *agentSession) current() peers.SessionReport {
	s.mu.Lock()
	r := s.report
	s.mu.Unlock()
	return reportFromJSON(r)
}

func reportFromJSON(r sessionReportJSON) peers.SessionReport {
	return peers.SessionReport{
		PID:           int(r.PID),
		StartedAt:     time.UnixMilli(r.StartedAtMS),
		SessionID:     r.SessionID,
		ContinuedFrom: r.ContinuedFrom,
	}
}

func sessionValueFromJSON(v sessionValueJSON) peers.SessionValue {
	topics := make([]peers.Topic, 0, len(v.Topics))
	for _, t := range v.Topics {
		topics = append(topics, peers.Topic{Name: t.Name, Public: t.Public, Description: t.Description})
	}
	return peers.SessionValue{
		SessionID: v.SessionID,
		Name:      v.Name,
		Topics:    topics,
		UpdatedAt: time.UnixMilli(v.UpdatedAtMS),
	}
}

func sessionTopicsJSON(topics []peers.Topic) []sessionTopicJSON {
	out := make([]sessionTopicJSON, 0, len(topics))
	for _, t := range topics {
		out = append(out, sessionTopicJSON{Name: t.Name, Public: t.Public, Description: t.Description})
	}
	return out
}

// sessionUpdatedAtMS renders the value's update time in milliseconds, and 0
// for the zero time as the SDK's wire conversion does.
func sessionUpdatedAtMS(v peers.SessionValue) int64 {
	if v.UpdatedAt.IsZero() {
		return 0
	}
	return v.UpdatedAt.UnixMilli()
}

func sessionValueToJSON(v peers.SessionValue) sessionValueJSON {
	return sessionValueJSON{
		SessionID:   v.SessionID,
		Name:        v.Name,
		Topics:      sessionTopicsJSON(v.Topics),
		UpdatedAtMS: sessionUpdatedAtMS(v),
	}
}

// sessionValueEvent is the session_value event. It has its own wire type so
// every member is written, including a false public flag and an empty
// description.
type sessionValueEvent struct {
	Event       string             `json:"event"`
	Agent       string             `json:"agent"`
	SessionID   string             `json:"session_id"`
	Name        string             `json:"name"`
	Topics      []sessionTopicJSON `json:"topics"`
	UpdatedAtMS int64              `json:"updated_at_ms"`
}

func int64Pointer(v int64) *int64 { return &v }

func main() {
	out := &emit{enc: json.NewEncoder(os.Stdout)}
	out.enc.SetEscapeHTML(false)
	socket := flag.String("socket", "", "the Broker socket to use instead of selecting one")
	forward := flag.String("forward", "", "listen on $TMPDIR/fwd.sock and forward to this Broker socket")
	flag.Parse()

	if *socket != "" && *forward != "" {
		out.write(event{Event: "fatal", Error: "give --socket or --forward, not both"})
		os.Exit(2)
	}
	d := &driver{out: out, agents: map[string]*peers.Agent{}, sessions: map[string]*agentSession{}}
	if *forward != "" {
		path := filepath.Join(os.TempDir(), "fwd.sock")
		if len(path) > maxForwardSocketPath {
			out.write(event{Event: "fatal", Error: fmt.Sprintf("the forward socket path %q is %d bytes, over the %d-byte limit", path, len(path), maxForwardSocketPath)})
			os.Exit(2)
		}
		f, err := startForwarder(*forward, path)
		if err != nil {
			out.write(event{Event: "fatal", Error: fmt.Sprintf("listening on %q: %v", path, err)})
			os.Exit(2)
		}
		d.forwarder = f
		d.socket = path
	} else {
		d.socket = *socket
	}
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for scanner.Scan() {
		if !d.handle(scanner.Bytes()) {
			break
		}
	}
	if err := scanner.Err(); err != nil {
		out.write(event{Event: "fatal", Error: "reading a command: " + err.Error()})
		d.shutdown()
		os.Exit(2)
	}
	d.shutdown()
}

// handle runs one command line and reports whether the driver keeps running.
func (d *driver) handle(line []byte) bool {
	var cmd command
	if err := json.Unmarshal(line, &cmd); err != nil {
		d.out.write(event{Event: "fatal", Error: "decoding a command: " + err.Error()})
		d.shutdown()
		os.Exit(2)
	}

	switch cmd.Cmd {
	case "register":
		d.register(cmd)
	case "wait_registered":
		d.waitRegistered(cmd)
	case "state":
		d.state(cmd)
	case "send":
		d.send(cmd)
	case "send_topic":
		d.sendTopic(cmd)
	case "join":
		d.join(cmd)
	case "join_if":
		d.joinIf(cmd)
	case "leave":
		d.leave(cmd)
	case "leave_joined":
		d.leaveJoined(cmd)
	case "list_agents":
		d.listAgents(cmd)
	case "list_topics":
		d.listTopics(cmd)
	case "set_status":
		d.withAgent(cmd, func(a *peers.Agent) error { return a.SetStatus(statusFromName(cmd.Status)) })
	case "rename":
		d.withAgent(cmd, func(a *peers.Agent) error { return a.Rename(cmd.Name) })
	case "report_session":
		d.reportSession(cmd)
	case "session_memory":
		d.sessionMemory(cmd)
	case "cut_stream":
		d.cutStream(cmd)
	case "close":
		d.withAgent(cmd, func(a *peers.Agent) error { a.Close(); return nil })
	case "client_close":
		if d.client != nil {
			d.result(cmd, d.client.Close(), nil)
			return true
		}
		d.result(cmd, nil, nil)
	case "check_name":
		d.result(cmd, envelope.CheckName(cmd.Name), nil)
	case "send_file":
		d.sendFile(cmd)
	case "accept_file":
		d.acceptFile(cmd)
	case "decline_file":
		d.declineFile(cmd)
	case "cancel_transfer":
		d.cancelTransfer(cmd)
	case "transfers":
		d.transfers(cmd)
	case "raw_transfer":
		d.rawTransfer(cmd)
	case "exit":
		d.result(cmd, nil, nil)
		return false
	default:
		d.result(cmd, fmt.Errorf("unknown command %q", cmd.Cmd), nil)
	}
	return true
}

// agentKey returns the command's agent key, "a" when absent.
func agentKey(c command) string {
	if c.Agent == "" {
		return "a"
	}
	return c.Agent
}

// ensureClient returns the process's client, building it on first use.
func (d *driver) ensureClient() *peers.Client {
	if d.client != nil {
		return d.client
	}
	if d.socket != "" {
		d.client = peers.NewClient(peers.ClientOptions{Connector: localclient.NewConnectorWith(localclient.ConnectorOptions{
			Target: &localclient.Target{Path: d.socket, Kind: localclient.KindUser},
			Caller: "this program",
		})})
	} else {
		d.client = peers.NewClient(peers.ClientOptions{Program: "this program"})
	}
	return d.client
}

func (d *driver) shutdown() {
	if d.client != nil {
		_ = d.client.Close()
	}
	if d.forwarder != nil {
		d.forwarder.close()
	}
}

func (d *driver) register(cmd command) {
	key := agentKey(cmd)
	mode := cmd.Handler
	if mode == "" {
		mode = "accept"
	}
	var store peers.Store
	switch cmd.Store {
	case "":
	case "file":
		store = &fileStore{path: cmd.StorePath}
	case "failing":
		store = &failingStore{path: cmd.StorePath}
	case "load_failing":
		lf := &loadFailingStore{path: cmd.StorePath}
		if err := lf.start(); err != nil {
			d.result(cmd, err, nil)
			return
		}
		store = lf
	default:
		d.result(cmd, fmt.Errorf("unknown store %q", cmd.Store), nil)
		return
	}
	switch cmd.FileHandler {
	case "", "none", "record", "accept":
	default:
		d.result(cmd, fmt.Errorf("unknown file handler %q", cmd.FileHandler), nil)
		return
	}

	opts := peers.AgentOptions{
		Name:     cmd.Name,
		StableID: cmd.StableID,
		Status:   statusFromName(cmd.Status),
		Store:    store,
		OnState: func(s peers.State) {
			d.out.write(stateEvent(key, s))
		},
		OnRegistered: func(_ context.Context, _ *peers.Agent, first, autoJoin bool) {
			d.out.write(event{Event: "registered", Agent: key, First: first, AutoJoin: autoJoin})
		},
		OnMembership: func(topics []peers.Topic) {
			d.out.write(event{Event: "membership", Agent: key, Topics: topicNames(topics)})
		},
		OnDropped: func(topic string, err error) {
			sentinel, _ := sentinelOf(err)
			d.out.write(event{Event: "dropped", Agent: key, Topic: topic, Sentinel: sentinel, Error: errorText(err)})
		},
		OnSessionValue: func(v peers.SessionValue) {
			d.out.writeValue(sessionValueEvent{
				Event:       "session_value",
				Agent:       key,
				SessionID:   v.SessionID,
				Name:        v.Name,
				Topics:      sessionTopicsJSON(v.Topics),
				UpdatedAtMS: sessionUpdatedAtMS(v),
			})
		},
	}
	for _, name := range cmd.Topics {
		opts.Topics = append(opts.Topics, peers.Topic{Name: name})
	}
	var sess *agentSession
	if cmd.Session != nil {
		sess = &agentSession{report: *cmd.Session}
		opts.Session = func(context.Context) peers.SessionReport { return sess.current() }
	}
	if cmd.SessionMemory != nil {
		memory := sessionValueFromJSON(*cmd.SessionMemory)
		opts.SessionMemory = &memory
	}
	var handler peers.Handler
	var fh *fileHandler
	if cmd.FileHandler == "record" || cmd.FileHandler == "accept" {
		fh = &fileHandler{
			d:         d,
			key:       key,
			mode:      mode,
			handlerMS: cmd.HandlerMS,
			accept:    cmd.FileHandler == "accept",
			ready:     make(chan struct{}),
		}
		handler = fh
	} else {
		handler = peers.HandlerFunc(func(ctx context.Context, m peers.Message) peers.Outcome {
			return d.deliverMessage(ctx, key, mode, cmd.HandlerMS, m)
		})
	}

	inst, err := d.ensureClient().Register(opts, handler)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	if fh != nil {
		fh.agent = inst
		close(fh.ready)
	}
	if old := d.agents[key]; old != nil {
		old.Close()
	}
	d.agents[key] = inst
	if sess != nil {
		d.sessions[key] = sess
	} else {
		delete(d.sessions, key)
	}
	d.result(cmd, nil, nil)
}

// fileHandler is the program's Handler when its file_handler is record or
// accept: it treats messages as the mode says and writes a file event for
// every FileEvent. With accept, it starts AcceptFile for each offer as soon as
// the offer's event is reported.
type fileHandler struct {
	d         *driver
	key       string
	mode      string
	handlerMS int
	accept    bool
	ready     chan struct{}
	agent     *peers.Agent
}

func (h *fileHandler) Deliver(ctx context.Context, m peers.Message) peers.Outcome {
	return h.d.deliverMessage(ctx, h.key, h.mode, h.handlerMS, m)
}

func (h *fileHandler) HandleFile(_ context.Context, e peers.FileEvent) {
	t := e.Transfer
	h.d.out.write(event{
		Event:           "file",
		Agent:           h.key,
		Kind:            e.Kind.String(),
		OfferID:         t.OfferID,
		Peer:            t.Peer,
		Name:            t.Name,
		SHA256:          t.SHA256,
		Size:            t.Size,
		Bytes:           t.Bytes,
		State:           t.State.String(),
		Reason:          t.Reason,
		LocalPath:       t.LocalPath,
		SecurityWarning: t.SecurityWarning,
		Notice:          e.Notice,
	})
	if h.accept && e.Kind == peers.FileOffered {
		offerID := t.OfferID
		go func() {
			<-h.ready
			if _, err := h.agent.AcceptFile(context.Background(), offerID); err != nil {
				fmt.Fprintf(os.Stderr, "accepting offer %s: %v\n", offerID, err)
			}
		}()
	}
}

// deliverMessage answers one message delivery in the registered mode.
func (d *driver) deliverMessage(ctx context.Context, key, mode string, handlerMS int, m peers.Message) peers.Outcome {
	d.out.write(event{Event: "message", Agent: key, MessageID: m.ID, From: m.From, Text: m.Text, Handler: mode})
	switch mode {
	case "refuse":
		return peers.NotAccepted
	case "uncertain":
		return peers.Uncertain
	case "slow":
		time.Sleep(time.Duration(handlerMS) * time.Millisecond)
		return peers.Accepted
	case "late":
		<-ctx.Done()
		time.Sleep(time.Second)
		return peers.Accepted
	case "raise":
		panic("conformance: the raise handler panics")
	default:
		return peers.Accepted
	}
}

func (d *driver) waitRegistered(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	err := inst.WaitRegistered(ctx)
	d.result(cmd, err, nil)
}

func (d *driver) state(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	s := inst.State()
	d.result(cmd, nil, func(ev *event) {
		ev.Agent = agentKey(cmd)
		state := stateEvent(agentKey(cmd), s)
		ev.Phase = state.Phase
		ev.Sentinel = state.Sentinel
		ev.Error = state.Error
		ev.UnavailablePhase = state.UnavailablePhase
		ev.AgentID = state.AgentID
		ev.Address = state.Address
		ev.UniqueAddress = state.UniqueAddress
		ev.SenderField = state.SenderField
		ev.AutoJoin = state.AutoJoin
		ev.SessionScanIntervalMS = state.SessionScanIntervalMS
	})
}

func (d *driver) send(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	d.result(cmd, inst.Send(ctx, cmd.To, cmd.Text), nil)
}

func (d *driver) sendTopic(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	results, err := inst.SendTopic(ctx, cmd.Topic, cmd.Text)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	d.result(cmd, nil, func(ev *event) {
		ev.Results = []sendResult{}
		for _, r := range results {
			sentinel, _ := sentinelOf(r.Err)
			ev.Results = append(ev.Results, sendResult{To: r.To, OK: r.Err == nil, Sentinel: sentinel, Error: errorText(r.Err)})
		}
	})
}

func (d *driver) join(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	joined, err := inst.Join(ctx, topicOf(cmd))
	d.result(cmd, err, joinedFill(joined))
}

func (d *driver) joinIf(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	cond := func() bool { return cmd.Cond != "false" }
	joined, err := inst.JoinIf(context.Background(), topicOf(cmd), cond)
	d.result(cmd, err, func(ev *event) { ev.Done = joined })
}

func (d *driver) leave(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	joined, err := inst.Leave(ctx, cmd.Topic)
	d.result(cmd, err, joinedFill(joined))
}

func (d *driver) leaveJoined(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	joined, err := inst.LeaveJoined(ctx, cmd.Topics)
	d.result(cmd, err, joinedFill(joined))
}

func (d *driver) listAgents(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	list, err := inst.ListAgents(ctx, peers.AgentFilter{Topic: cmd.Topic, Broker: cmd.Broker, Name: cmd.FilterName})
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	d.result(cmd, nil, func(ev *event) {
		ev.Self = list.Self
		ev.SelfUnique = list.SelfUnique
		ev.SelfSender = list.SelfSender
		ev.Agents = []agentInfo{}
		for _, info := range list.Agents {
			ev.Agents = append(ev.Agents, agentInfo{
				Address:       info.Address,
				UniqueAddress: info.UniqueAddress,
				PreviousName:  info.PreviousName,
				Account:       info.Account,
				SharedTopics:  info.SharedTopics,
				Status:        statusName(info.Status),
			})
		}
	})
}

func (d *driver) listTopics(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	list, err := inst.ListTopics(ctx)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	d.result(cmd, nil, func(ev *event) {
		ev.Joined = list.Joined
		ev.Public = []publicTopicInfo{}
		for _, topic := range list.Public {
			ev.Public = append(ev.Public, publicTopicInfo{
				Name:                 topic.Name,
				Description:          topic.Description,
				PublisherFingerprint: topic.PublisherFingerprint,
				PublisherAlias:       topic.PublisherAlias,
				Declarers:            topic.Declarers,
			})
		}
	})
}

func (d *driver) sendFile(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	offer, err := inst.SendFile(ctx, cmd.To, cmd.Path, peers.FileOptions{Note: cmd.Note})
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	d.result(cmd, nil, func(ev *event) {
		ev.OfferID = offer.OfferID
		ev.Delivery = offer.Delivery
		ev.Size = offer.Size
		ev.State = offer.State.String()
	})
}

func (d *driver) acceptFile(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	dir, err := inst.AcceptFile(ctx, cmd.OfferID)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	d.result(cmd, nil, func(ev *event) { ev.Directory = dir })
}

func (d *driver) declineFile(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	d.result(cmd, inst.DeclineFile(ctx, cmd.OfferID, cmd.Note), nil)
}

func (d *driver) cancelTransfer(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	defer cancel()
	d.result(cmd, inst.CancelTransfer(ctx, cmd.OfferID), nil)
}

func (d *driver) transfers(cmd command) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	list := inst.Transfers()
	d.result(cmd, nil, func(ev *event) {
		ev.Incoming = transferInfos(list.Incoming)
		ev.Outgoing = transferInfos(list.Outgoing)
	})
}

func transferInfos(list []peers.Transfer) []transferInfo {
	out := make([]transferInfo, 0, len(list))
	for _, t := range list {
		out = append(out, transferInfo{
			OfferID:         t.OfferID,
			Peer:            t.Peer,
			Name:            t.Name,
			SHA256:          t.SHA256,
			Size:            t.Size,
			Bytes:           t.Bytes,
			State:           t.State.String(),
			Reason:          t.Reason,
			LocalPath:       t.LocalPath,
			SecurityWarning: t.SecurityWarning,
		})
	}
	return out
}

// withAgent runs one typed operation on the command's agent and answers it.
func (d *driver) withAgent(cmd command, f func(*peers.Agent) error) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	d.result(cmd, f(inst), nil)
}

func (d *driver) reportSession(cmd command) {
	key := agentKey(cmd)
	inst := d.agents[key]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", key), nil)
		return
	}
	var report peers.SessionReport
	if cmd.Session != nil {
		report = reportFromJSON(*cmd.Session)
	}
	err := inst.ReportSession(report)
	if err == nil && cmd.Session != nil {
		if sess := d.sessions[key]; sess != nil {
			sess.set(*cmd.Session)
		}
	}
	d.result(cmd, err, nil)
}

func (d *driver) sessionMemory(cmd command) {
	key := agentKey(cmd)
	inst := d.agents[key]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", key), nil)
		return
	}
	memory, ok := inst.SessionMemory()
	if !ok {
		d.result(cmd, nil, func(ev *event) { ev.Memory = json.RawMessage("null") })
		return
	}
	data, err := json.Marshal(sessionValueToJSON(memory))
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	d.result(cmd, nil, func(ev *event) { ev.Memory = data })
}

// cutStream replaces the agent's session report when one is given and closes
// every connection the forwarder joined.
func (d *driver) cutStream(cmd command) {
	if d.forwarder == nil {
		d.result(cmd, errors.New("cut_stream needs a driver started with --forward"), nil)
		return
	}
	key := agentKey(cmd)
	if d.agents[key] == nil {
		d.result(cmd, fmt.Errorf("no agent %q", key), nil)
		return
	}
	if cmd.Session != nil {
		if sess := d.sessions[key]; sess != nil {
			sess.set(*cmd.Session)
		}
	}
	d.forwarder.cut()
	d.result(cmd, nil, nil)
}

func topicOf(cmd command) peers.Topic {
	return peers.Topic{Name: cmd.Topic, Public: cmd.Public, Description: cmd.Description}
}

func joinedFill(joined []string) func(*event) {
	return func(ev *event) {
		if joined != nil {
			ev.Joined = joined
		}
	}
}

func (d *driver) result(cmd command, err error, fill func(*event)) {
	ev := event{Event: "result", ID: cmd.ID, OK: err == nil}
	if err != nil {
		ev.Sentinel, ev.UnavailablePhase = sentinelOf(err)
		ev.Error = errorText(err)
	}
	if fill != nil {
		fill(&ev)
	}
	d.out.write(ev)
}

func deadline(ms int) (context.Context, context.CancelFunc) {
	if ms <= 0 {
		return context.WithCancel(context.Background())
	}
	return context.WithTimeout(context.Background(), time.Duration(ms)*time.Millisecond)
}

func stateEvent(key string, s peers.State) event {
	sentinel, unavailable := sentinelOf(s.Err)
	return event{
		Event:                 "state",
		Agent:                 key,
		Phase:                 phaseName(s.Phase),
		Sentinel:              sentinel,
		Error:                 errorText(s.Err),
		UnavailablePhase:      unavailable,
		AgentID:               s.AgentID,
		Address:               s.Address,
		UniqueAddress:         s.UniqueAddress,
		SenderField:           s.SenderField,
		AutoJoin:              s.AutoJoin,
		SessionScanIntervalMS: int64Pointer(s.SessionScanInterval.Milliseconds()),
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// sentinelOf names the error the SDK returned and, for an unavailable Broker,
// the phase of its unavailability, as "The Line Protocol" defines them.
func sentinelOf(err error) (string, string) {
	if err == nil {
		return "", ""
	}
	var nameErr *envelope.NameError
	if errors.As(err, &nameErr) {
		return "invalid_name", ""
	}
	var sdkErr *peers.Error
	if errors.As(err, &sdkErr) {
		return sdkErr.Code.String(), ""
	}
	var unavailable *localclient.Unavailable
	if errors.As(err, &unavailable) {
		switch unavailable.Phase {
		case localclient.PhaseNoBroker:
			return "broker_unavailable", "no_broker"
		case localclient.PhaseUnavailable:
			return "broker_unavailable", "unavailable"
		case localclient.PhaseRejected:
			return "broker_unavailable", "rejected"
		case localclient.PhaseVersionMismatch:
			return "broker_unavailable", "version_mismatch"
		default:
			return "broker_unavailable", ""
		}
	}
	if errors.Is(err, peers.ErrDeliveryUnknown) {
		// The SDK's own delivery unknown is not an *Error; the Broker's answer
		// was named by its code above.
		return "", ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout", ""
	}
	return "", ""
}

func phaseName(p peers.Phase) string {
	switch p {
	case peers.Connecting:
		return "connecting"
	case peers.Waiting:
		return "waiting"
	case peers.Registered:
		return "registered"
	case peers.Refused:
		return "refused"
	case peers.Closed:
		return "closed"
	default:
		return ""
	}
}

func statusFromName(name string) peers.Status {
	switch name {
	case "unknown":
		return peers.StatusUnknown
	case "idle":
		return peers.StatusIdle
	case "busy":
		return peers.StatusBusy
	case "waiting":
		return peers.StatusWaiting
	case "shell":
		return peers.StatusShell
	default:
		return peers.StatusUnset
	}
}

func statusName(s peers.Status) string {
	switch s {
	case peers.StatusUnknown:
		return "unknown"
	case peers.StatusIdle:
		return "idle"
	case peers.StatusBusy:
		return "busy"
	case peers.StatusWaiting:
		return "waiting"
	case peers.StatusShell:
		return "shell"
	default:
		return "unset"
	}
}

func topicNames(topics []peers.Topic) []string {
	names := make([]string, len(topics))
	for i, t := range topics {
		names[i] = t.Name
	}
	return names
}

var rawPlans = map[string]bool{
	"honest":                true,
	"drop":                  true,
	"wrong_size":            true,
	"wrong_hash":            true,
	"excess":                true,
	"short_data":            true,
	"stall":                 true,
	"bad_tag":               true,
	"pause_before_end":      true,
	"bad_offset_and_length": true,
	"unparseable_body":      true,
}

// rawTransfer offers one file to peer as a raw sending side of its own agent
// and follows plan on the Transfer stream. It exercises the receiving SDK with
// records the SDK's own sender would not send.
func (d *driver) rawTransfer(cmd command) {
	if !rawPlans[cmd.Plan] {
		d.result(cmd, fmt.Errorf("raw_transfer: unknown plan %q", cmd.Plan), nil)
		return
	}
	if cmd.OfferID == "" {
		d.result(cmd, errors.New("raw_transfer: offer_id is required"), nil)
		return
	}
	if cmd.Path == "" {
		d.result(cmd, errors.New("raw_transfer: path is required"), nil)
		return
	}
	if cmd.Peer == "" {
		d.result(cmd, errors.New("raw_transfer: peer is required"), nil)
		return
	}
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	local := inst.Local()
	if local == nil {
		d.result(cmd, errors.New("raw_transfer: the agent is not registered"), nil)
		return
	}
	raw, err := loadRawFile(cmd.Path)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	if raw.delivery != "channel" {
		d.result(cmd, fmt.Errorf("raw_transfer: %s is %d bytes, an inline delivery; raw_transfer needs a file larger than 750000 bytes", raw.name, raw.size), nil)
		return
	}
	ctx, cancel := deadline(cmd.TimeoutMS)
	if cmd.TimeoutMS <= 0 {
		cancel()
		ctx, cancel = context.WithTimeout(context.Background(), 25*time.Second)
	}
	defer cancel()

	keys, err := transfertest.NewKeys()
	if err != nil {
		d.result(cmd, fmt.Errorf("raw_transfer: drawing a key pair: %w", err), nil)
		return
	}
	topics, err := inst.ListTopics(ctx)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	ra, err := startRawAgent(ctx, local, rawAgentName(cmd.OfferID), "raw-"+cmd.OfferID)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	defer ra.close()
	for _, topic := range topics.Joined {
		if _, err := local.JoinTopic(ctx, &localpb.JoinTopicRequest{AgentId: ra.id, Name: topic}); err != nil {
			d.result(cmd, fmt.Errorf("raw_transfer: joining topic %q: %w", topic, err), nil)
			return
		}
	}
	policy, err := local.GetFilePolicy(ctx, &localpb.FilePolicyRequest{AgentId: ra.id})
	if err != nil {
		d.result(cmd, fmt.Errorf("raw_transfer: getting the file policy: %w", err), nil)
		return
	}
	expiresMS := uint64(defaultOfferLifetime / time.Millisecond)
	if d := policy.GetOfferLifetime(); d != nil {
		if v := d.AsDuration(); v > 0 {
			expiresMS = uint64(v / time.Millisecond)
		}
	}
	messageID, err := randomRawUUID()
	if err != nil {
		d.result(cmd, fmt.Errorf("raw_transfer: drawing a message id: %w", err), nil)
		return
	}
	offer := &localpb.FileMessage{
		OfferId: cmd.OfferID,
		Kind: &localpb.FileMessage_Offer{Offer: &localpb.FileOffer{
			Path:        raw.path,
			RealPath:    raw.realPath,
			Name:        raw.name,
			PathType:    raw.pathType,
			Size:        raw.size,
			Sha256:      raw.sha256,
			Mode:        raw.mode,
			Owner:       &localpb.FileOwner{Uid: raw.uid, Name: raw.ownerName},
			Modified:    raw.modified,
			Delivery:    raw.delivery,
			Key:         keys.Public,
			ExpiresInMs: expiresMS,
			MediaType:   raw.mediaType,
		}},
	}
	if _, err := local.Send(ctx, &localpb.SendRequest{
		AgentId:   ra.id,
		ToAddress: cmd.Peer,
		File:      offer,
		MessageId: messageID,
	}); err != nil {
		d.result(cmd, fmt.Errorf("raw_transfer: sending the offer: %w", err), nil)
		return
	}
	var accept *localpb.FileAccept
	select {
	case accept = <-ra.accepts:
	case decline := <-ra.declines:
		d.result(cmd, fmt.Errorf("raw_transfer: the receiver declined with %q", decline.GetReason()), nil)
		return
	case <-ra.done:
		d.result(cmd, fmt.Errorf("raw_transfer: the raw agent's stream ended: %v", ra.getErr()), nil)
		return
	case <-ctx.Done():
		d.result(cmd, fmt.Errorf("raw_transfer: waiting for the accept: %w", ctx.Err()), nil)
		return
	}
	state := &rawPlanState{}
	bytesSent, err := runRawPlan(ctx, local, ra, cmd, raw.content, keys, accept, state)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	d.result(cmd, nil, func(ev *event) {
		ev.Bytes = bytesSent
		ev.ReadyOffsets = state.readyOffsets
		if state.result == nil {
			ev.Result = json.RawMessage("null")
			return
		}
		ev.Result = rawTransferResult{
			State:           state.result.GetOutcome(),
			Reason:          state.result.GetReason(),
			SecurityWarning: state.result.GetSecurityWarning(),
		}
	})
}

const defaultOfferLifetime = 30 * time.Minute

// rawFile holds the values raw_transfer offers for one file.
type rawFile struct {
	path, realPath, name, pathType, mediaType, modified, sha256, delivery string
	size                                                                  uint64
	mode, uid                                                             uint32
	ownerName                                                             string
	content                                                               []byte
}

func loadRawFile(path string) (*rawFile, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("raw_transfer: making %q absolute: %w", path, err)
	}
	linfo, err := os.Lstat(abs)
	if err != nil {
		return nil, fmt.Errorf("raw_transfer: %w", err)
	}
	pathType := "file"
	if linfo.Mode()&os.ModeSymlink != 0 {
		pathType = "symlink"
	}
	realPath := abs
	if pathType == "symlink" {
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			realPath = resolved
		}
	}
	f, err := os.Open(abs)
	if err != nil {
		return nil, fmt.Errorf("raw_transfer: %w", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("raw_transfer: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("raw_transfer: %q is not a regular file", path)
	}
	content, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("raw_transfer: reading %q: %w", path, err)
	}
	sum := sha256.Sum256(content)
	mode := uint32(info.Mode().Perm())
	if info.Mode()&os.ModeSetuid != 0 {
		mode |= 0o4000
	}
	if info.Mode()&os.ModeSetgid != 0 {
		mode |= 0o2000
	}
	if info.Mode()&os.ModeSticky != 0 {
		mode |= 0o1000
	}
	var uid uint32
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		uid = st.Uid
	}
	ownerName := ""
	if u, err := user.LookupId(strconv.FormatUint(uint64(uid), 10)); err == nil {
		ownerName = u.Username
		if len(ownerName) > 256 {
			ownerName = ""
		}
	}
	name := filepath.Base(abs)
	delivery := "channel"
	if len(content) <= 750_000 {
		delivery = "inline"
	}
	return &rawFile{
		path:      abs,
		realPath:  realPath,
		name:      name,
		pathType:  pathType,
		mediaType: guessMediaType(name),
		modified:  info.ModTime().UTC().Truncate(time.Second).Format(time.RFC3339),
		sha256:    hex.EncodeToString(sum[:]),
		delivery:  delivery,
		size:      uint64(len(content)),
		mode:      mode,
		uid:       uid,
		ownerName: ownerName,
		content:   content,
	}, nil
}

var mediaTypes = map[string]string{
	"avif": "image/avif",
	"css":  "text/css",
	"csv":  "text/csv",
	"gif":  "image/gif",
	"gz":   "application/gzip",
	"htm":  "text/html",
	"html": "text/html",
	"ico":  "image/vnd.microsoft.icon",
	"jpeg": "image/jpeg",
	"jpg":  "image/jpeg",
	"js":   "text/javascript",
	"mjs":  "text/javascript",
	"json": "application/json",
	"md":   "text/markdown",
	"mp3":  "audio/mpeg",
	"mp4":  "video/mp4",
	"ogg":  "audio/ogg",
	"pdf":  "application/pdf",
	"png":  "image/png",
	"svg":  "image/svg+xml",
	"tar":  "application/x-tar",
	"toml": "application/toml",
	"txt":  "text/plain",
	"wav":  "audio/wav",
	"webm": "video/webm",
	"webp": "image/webp",
	"xml":  "application/xml",
	"yaml": "application/yaml",
	"yml":  "application/yaml",
	"zip":  "application/zip",
}

func guessMediaType(name string) string {
	base := filepath.Base(name)
	dot := strings.LastIndexByte(base, '.')
	if dot <= 0 || dot == len(base)-1 {
		return "application/octet-stream"
	}
	ext := make([]byte, 0, len(base)-dot-1)
	for i := dot + 1; i < len(base); i++ {
		c := base[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		ext = append(ext, c)
	}
	if t, ok := mediaTypes[string(ext)]; ok {
		return t
	}
	return "application/octet-stream"
}

func rawAgentName(offerID string) string {
	var b strings.Builder
	for _, c := range strings.ToLower(offerID) {
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			b.WriteRune(c)
		}
	}
	name := "raw" + b.String()
	if name == "raw" {
		name = "rawagent"
	}
	if len(name) > 100 {
		name = name[:100]
	}
	return name
}

func randomRawUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// rawAgent is the registration stream raw_transfer opens on the SDK's local
// client, outside the SDK agent, to send its offer and read the deliveries.
type rawAgent struct {
	local  localpb.LocalClient
	stream localpb.Local_RegisterAgentClient
	cancel context.CancelFunc
	sendMu sync.Mutex
	id     string

	accepts  chan *localpb.FileAccept
	declines chan *localpb.FileDecline
	results  chan *localpb.FileResult
	done     chan struct{}

	mu  sync.Mutex
	err error
}

func startRawAgent(parent context.Context, local localpb.LocalClient, name, stableID string) (*rawAgent, error) {
	ctx, cancel := context.WithCancel(parent)
	stream, err := local.RegisterAgent(ctx)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("raw_transfer: opening the raw agent stream: %w", err)
	}
	if err := stream.Send(&localpb.AgentUp{Event: &localpb.AgentUp_Registration{Registration: &localpb.Registration{
		Name:     name,
		StableId: stableID,
	}}}); err != nil {
		cancel()
		return nil, fmt.Errorf("raw_transfer: registering the raw agent: %w", err)
	}
	a := &rawAgent{
		local:    local,
		stream:   stream,
		cancel:   cancel,
		accepts:  make(chan *localpb.FileAccept, 1),
		declines: make(chan *localpb.FileDecline, 1),
		results:  make(chan *localpb.FileResult, 1),
		done:     make(chan struct{}),
	}
	complete := make(chan *localpb.RegistrationComplete, 1)
	go a.read(complete)
	select {
	case c := <-complete:
		a.id = c.GetAgentId()
		return a, nil
	case <-a.done:
		return nil, fmt.Errorf("raw_transfer: registering the raw agent: %v", a.getErr())
	case <-ctx.Done():
		cancel()
		return nil, ctx.Err()
	}
}

func (a *rawAgent) read(complete chan<- *localpb.RegistrationComplete) {
	defer close(a.done)
	for {
		down, err := a.stream.Recv()
		if err != nil {
			a.mu.Lock()
			a.err = err
			a.mu.Unlock()
			return
		}
		switch ev := down.Event.(type) {
		case *localpb.AgentDown_RegistrationComplete:
			select {
			case complete <- ev.RegistrationComplete:
			default:
			}
		case *localpb.AgentDown_Delivery:
			d := ev.Delivery
			report := &localpb.AgentUp{Event: &localpb.AgentUp_DeliveryReport{DeliveryReport: &localpb.DeliveryReport{
				DeliveryId: d.GetDeliveryId(),
				Outcome:    localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED,
			}}}
			a.sendMu.Lock()
			_ = a.stream.Send(report)
			a.sendMu.Unlock()
			fm := d.GetFile()
			if fm == nil {
				continue
			}
			switch k := fm.GetKind().(type) {
			case *localpb.FileMessage_Accept:
				select {
				case a.accepts <- k.Accept:
				default:
				}
			case *localpb.FileMessage_Decline:
				select {
				case a.declines <- k.Decline:
				default:
				}
			case *localpb.FileMessage_Result:
				select {
				case a.results <- k.Result:
				default:
				}
			}
		}
	}
}

func (a *rawAgent) getErr() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.err
}

func (a *rawAgent) close() { a.cancel() }

// rawConn is one opened connection of a plan.
type rawConn struct {
	st      *transfertest.Stream
	session *transfertest.Session
	offset  uint64
	watch   *rawWatch
}

// rawWatch reads what the receiver sends on one connection, opening the bodies
// in counter order and recording the acknowledged offset, Done and any Abort.
type rawWatch struct {
	done chan struct{}
	mu   sync.Mutex

	acked       uint64
	doneSeen    bool
	abortReason string
	err         error
}

func startRawWatch(st *transfertest.Stream, session *transfertest.Session) *rawWatch {
	w := &rawWatch{done: make(chan struct{})}
	go func() {
		defer close(w.done)
		for {
			rawRecord, err := st.Recv()
			if err != nil {
				w.mu.Lock()
				w.err = err
				w.mu.Unlock()
				return
			}
			rec, err := transfertest.Decode(rawRecord)
			if err != nil {
				continue
			}
			if ab := rec.GetAbort(); ab != nil {
				w.mu.Lock()
				w.abortReason = ab.GetReason()
				w.mu.Unlock()
				continue
			}
			if rec.GetSealed() == nil {
				continue
			}
			body, err := session.Open(rawRecord)
			if err != nil {
				continue
			}
			switch {
			case body.GetAck() != nil:
				off := body.GetAck().GetOffset()
				w.mu.Lock()
				if off > w.acked {
					w.acked = off
				}
				w.mu.Unlock()
			case body.GetDone() != nil:
				w.mu.Lock()
				w.doneSeen = true
				w.mu.Unlock()
			case body.GetAbort() != nil:
				w.mu.Lock()
				w.abortReason = body.GetAbort().GetReason()
				w.mu.Unlock()
			}
		}
	}()
	return w
}

func (w *rawWatch) ackedOffset() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.acked
}

func waitRawAck(w *rawWatch, want uint64, ctx context.Context, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if w.ackedOffset() >= want {
			return nil
		}
		select {
		case <-w.done:
			if w.ackedOffset() >= want {
				return nil
			}
			return fmt.Errorf("the stream ended before the Ack at %d", want)
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return fmt.Errorf("no Ack at %d within %s", want, timeout)
		case <-ticker.C:
		}
	}
}

func openRawConn(ctx context.Context, local localpb.LocalClient, agentID, offerID, peer string, token, acceptKey []byte, keys transfertest.Keys) (*rawConn, error) {
	var st *transfertest.Stream
	var err error
	for {
		st, _, err = transfertest.Open(ctx, local, agentID, offerID, peer)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("raw_transfer: opening the Transfer stream: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("raw_transfer: opening the Transfer stream: %w", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
	startNonce := make([]byte, 16)
	if _, err := rand.Read(startNonce); err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("raw_transfer: drawing a Start nonce: %w", err)
	}
	if err := st.Send(transfertest.Start(offerID, token, startNonce)); err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("raw_transfer: sending Start: %w", err)
	}
	var ready *localpb.TransferReady
	for {
		rawRecord, err := st.Recv()
		if err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("raw_transfer: waiting for Ready: %w", err)
		}
		rec, err := transfertest.Decode(rawRecord)
		if err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("raw_transfer: decoding a record: %w", err)
		}
		if ab := rec.GetAbort(); ab != nil {
			_ = st.Close()
			return nil, fmt.Errorf("raw_transfer: the receiver ended the connection with %q", ab.GetReason())
		}
		if r := rec.GetReady(); r != nil {
			ready = r
			break
		}
	}
	if len(ready.GetNonce()) != 16 {
		_ = st.Close()
		return nil, errors.New("raw_transfer: the Ready nonce is not 16 bytes")
	}
	session, err := transfertest.NewSession(keys, acceptKey, offerID, startNonce, ready.GetNonce(), true)
	if err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("raw_transfer: deriving the connection's keys: %w", err)
	}
	resumeRecord, err := proto.Marshal(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: ready.GetResume()}})
	if err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("raw_transfer: wrapping the resume body: %w", err)
	}
	body, err := session.Open(resumeRecord)
	if err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("raw_transfer: opening the Ready resume: %w", err)
	}
	resume := body.GetResume()
	if resume == nil {
		_ = st.Close()
		return nil, errors.New("raw_transfer: the Ready carries no resume body")
	}
	return &rawConn{st: st, session: session, offset: resume.GetOffset(), watch: startRawWatch(st, session)}, nil
}

func writeRawData(st *transfertest.Stream, session *transfertest.Session, off uint64, data []byte) error {
	record, err := session.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: off, Data: data}}})
	if err != nil {
		return err
	}
	return st.Send(record)
}

func writeRawEnd(st *transfertest.Stream, session *transfertest.Session) error {
	record, err := session.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}})
	if err != nil {
		return err
	}
	return st.Send(record)
}

func waitRawResult(ctx context.Context, ra *rawAgent, timeout time.Duration) *localpb.FileResult {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ra.results:
		return res
	case <-ctx.Done():
		return nil
	case <-timer.C:
		return nil
	}
}

// rawPlanState collects what the raw_transfer answer reports besides bytes.
type rawPlanState struct {
	readyOffsets []uint64
	result       *localpb.FileResult
}

func runRawPlan(ctx context.Context, local localpb.LocalClient, ra *rawAgent, cmd command, content []byte, keys transfertest.Keys, accept *localpb.FileAccept, state *rawPlanState) (int64, error) {
	token := accept.GetToken()
	acceptKey := accept.GetKey()
	if len(token) != 32 || len(acceptKey) != 32 {
		return 0, errors.New("raw_transfer: the accept carries no 32-byte token and key")
	}
	size := uint64(len(content))
	open := func() (*rawConn, error) {
		conn, err := openRawConn(ctx, local, ra.id, cmd.OfferID, cmd.Peer, token, acceptKey, keys)
		if err != nil {
			return nil, err
		}
		state.readyOffsets = append(state.readyOffsets, conn.offset)
		return conn, nil
	}
	finish := func(c *rawConn) {
		state.result = waitRawResult(ctx, ra, 20*time.Second)
		_ = c.st.Close()
	}

	switch cmd.Plan {
	case "drop":
		if cmd.DropAfter < 0 {
			return 0, errors.New("raw_transfer: drop_after is negative")
		}
		first, err := open()
		if err != nil {
			return 0, err
		}
		dropAt := uint64(cmd.DropAfter)
		off := first.offset
		sent := uint64(0)
		for off < size && sent < dropAt {
			n := uint64(65536)
			if size-off < n {
				n = size - off
			}
			if err := writeRawData(first.st, first.session, off, content[off:off+n]); err != nil {
				_ = first.st.Close()
				return 0, fmt.Errorf("raw_transfer: sending data: %w", err)
			}
			off += n
			sent += n
		}
		if dropAt > 0 && dropAt%(4<<20) == 0 {
			if err := waitRawAck(first.watch, dropAt, ctx, 5*time.Second); err != nil {
				_ = first.st.Close()
				return 0, fmt.Errorf("raw_transfer: %w", err)
			}
		}
		_ = first.st.Close()
		second, err := open()
		if err != nil {
			return 0, err
		}
		off = second.offset
		if off > size {
			_ = second.st.Close()
			return 0, fmt.Errorf("raw_transfer: the receiver resumed at %d, past the size %d", off, size)
		}
		for off < size {
			n := uint64(65536)
			if size-off < n {
				n = size - off
			}
			if err := writeRawData(second.st, second.session, off, content[off:off+n]); err != nil {
				_ = second.st.Close()
				return 0, fmt.Errorf("raw_transfer: sending data: %w", err)
			}
			off += n
		}
		if err := writeRawEnd(second.st, second.session); err != nil {
			_ = second.st.Close()
			return 0, fmt.Errorf("raw_transfer: sending End: %w", err)
		}
		finish(second)
		return int64(size), nil

	case "stall":
		conn, err := open()
		if err != nil {
			return 0, err
		}
		state.result = waitRawResult(ctx, ra, 20*time.Second)
		_ = conn.st.Close()
		return 0, nil
	}

	conn, err := open()
	if err != nil {
		return 0, err
	}
	off := conn.offset
	if off > size {
		_ = conn.st.Close()
		return 0, fmt.Errorf("raw_transfer: the receiver resumed at %d, past the size %d", off, size)
	}
	fail := func(err error) (int64, error) {
		_ = conn.st.Close()
		return 0, err
	}

	switch cmd.Plan {
	case "honest":
		for off < size {
			n := uint64(65536)
			if size-off < n {
				n = size - off
			}
			if err := writeRawData(conn.st, conn.session, off, content[off:off+n]); err != nil {
				return fail(fmt.Errorf("raw_transfer: sending data: %w", err))
			}
			off += n
		}
		if err := writeRawEnd(conn.st, conn.session); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending End: %w", err))
		}
		finish(conn)
		return int64(size), nil

	case "pause_before_end":
		for off < size {
			n := uint64(65536)
			if size-off < n {
				n = size - off
			}
			if err := writeRawData(conn.st, conn.session, off, content[off:off+n]); err != nil {
				return fail(fmt.Errorf("raw_transfer: sending data: %w", err))
			}
			off += n
		}
		if cmd.PauseMS > 0 {
			select {
			case <-time.After(time.Duration(cmd.PauseMS) * time.Millisecond):
			case <-ctx.Done():
				return fail(ctx.Err())
			}
		}
		if err := writeRawEnd(conn.st, conn.session); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending End: %w", err))
		}
		finish(conn)
		return int64(size), nil

	case "wrong_size":
		if size-off > 65536 {
			if err := writeRawData(conn.st, conn.session, off, content[off:off+65536]); err != nil {
				return fail(fmt.Errorf("raw_transfer: sending data: %w", err))
			}
			off += 65536
		}
		if err := writeRawEnd(conn.st, conn.session); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending End: %w", err))
		}
		finish(conn)
		return int64(off), nil

	case "wrong_hash":
		for off < size {
			n := uint64(65536)
			if size-off < n {
				n = size - off
			}
			data := content[off : off+n]
			if off+n == size {
				changed := append([]byte(nil), data...)
				changed[len(changed)-1] ^= 0x01
				data = changed
			}
			if err := writeRawData(conn.st, conn.session, off, data); err != nil {
				return fail(fmt.Errorf("raw_transfer: sending data: %w", err))
			}
			off += n
		}
		if err := writeRawEnd(conn.st, conn.session); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending End: %w", err))
		}
		finish(conn)
		return int64(size), nil

	case "excess":
		for off+65536 <= size {
			if err := writeRawData(conn.st, conn.session, off, content[off:off+65536]); err != nil {
				return fail(fmt.Errorf("raw_transfer: sending data: %w", err))
			}
			off += 65536
		}
		block := make([]byte, 65536)
		if off < size {
			copy(block, content[off:size])
		}
		if err := writeRawData(conn.st, conn.session, off, block); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending excess data: %w", err))
		}
		off += 65536
		finish(conn)
		return int64(off), nil

	case "short_data":
		n := uint64(1024)
		if n >= size-off {
			if size-off <= 1 {
				return fail(errors.New("raw_transfer: the file is too short for short_data"))
			}
			n = size - off - 1
		}
		if err := writeRawData(conn.st, conn.session, off, content[off:off+n]); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending a short Data record: %w", err))
		}
		off += n
		finish(conn)
		return int64(off), nil

	case "bad_tag":
		n := uint64(65536)
		if size-off < n {
			n = size - off
		}
		record, err := conn.session.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: off, Data: content[off : off+n]}}})
		if err != nil {
			return fail(fmt.Errorf("raw_transfer: sealing data: %w", err))
		}
		record[len(record)-1] ^= 0x01
		if err := conn.st.Send(record); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending an altered tag: %w", err))
		}
		off += n
		finish(conn)
		return int64(off), nil

	case "bad_offset_and_length":
		// The offset is past the verified offset and the bytes are longer than
		// the record rules allow; the receiver checks the offset first.
		data := make([]byte, 65537)
		for i := range data {
			data[i] = byte(i % 251)
		}
		if err := writeRawData(conn.st, conn.session, off+1, data); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending the bad Data record: %w", err))
		}
		finish(conn)
		return int64(len(data)), nil

	case "unparseable_body":
		record, err := conn.session.SealPlaintext([]byte{0xff, 0xff, 0xff})
		if err != nil {
			return fail(fmt.Errorf("raw_transfer: sealing plaintext: %w", err))
		}
		if err := conn.st.Send(record); err != nil {
			return fail(fmt.Errorf("raw_transfer: sending the unparseable body: %w", err))
		}
		finish(conn)
		return 0, nil
	}
	_ = conn.st.Close()
	return 0, fmt.Errorf("raw_transfer: unknown plan %q", cmd.Plan)
}

// maxForwardSocketPath is the longest Unix socket path that binds on both
// supported platforms; it is peerstest.MaxSocketPath, which the driver does
// not import.
const maxForwardSocketPath = 103

// forwarder listens on a Unix socket and joins every accepted connection to a
// new connection to target. cut closes every joined connection, which the SDK
// sees as a lost Broker stream.
type forwarder struct {
	target string
	path   string
	ln     net.Listener

	mu     sync.Mutex
	gen    uint64
	nextID uint64
	closed bool
	conns  map[uint64]*forwardConn
}

type forwardConn struct {
	client   net.Conn
	upstream net.Conn
}

func startForwarder(target, path string) (*forwarder, error) {
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	f := &forwarder{target: target, path: path, ln: ln, conns: map[uint64]*forwardConn{}}
	go f.serve()
	return f, nil
}

func (f *forwarder) serve() {
	for {
		client, err := f.ln.Accept()
		if err != nil {
			f.mu.Lock()
			closed := f.closed
			f.mu.Unlock()
			if !closed {
				fmt.Fprintf(os.Stderr, "forwarding: accept: %v\n", err)
			}
			return
		}
		f.mu.Lock()
		gen := f.gen
		f.mu.Unlock()
		go f.join(client, gen)
	}
}

// join connects one accepted client to the target and copies both ways. A
// connection accepted before a cut is dropped instead of registered.
func (f *forwarder) join(client net.Conn, gen uint64) {
	upstream, err := net.Dial("unix", f.target)
	if err != nil {
		_ = client.Close()
		return
	}
	f.mu.Lock()
	if f.closed || f.gen != gen {
		f.mu.Unlock()
		_ = client.Close()
		_ = upstream.Close()
		return
	}
	f.nextID++
	id := f.nextID
	f.conns[id] = &forwardConn{client: client, upstream: upstream}
	f.mu.Unlock()

	done := make(chan struct{}, 2)
	copyDirection := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src)
		done <- struct{}{}
	}
	go copyDirection(upstream, client)
	go copyDirection(client, upstream)
	<-done

	f.mu.Lock()
	delete(f.conns, id)
	f.mu.Unlock()
	_ = client.Close()
	_ = upstream.Close()
}

// cut closes every connection joined so far; connections accepted from now on
// are kept.
func (f *forwarder) cut() {
	f.mu.Lock()
	f.gen++
	pairs := make([]*forwardConn, 0, len(f.conns))
	for id, c := range f.conns {
		pairs = append(pairs, c)
		delete(f.conns, id)
	}
	f.mu.Unlock()
	for _, c := range pairs {
		_ = c.client.Close()
		_ = c.upstream.Close()
	}
}

func (f *forwarder) close() {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	f.closed = true
	f.gen++
	pairs := make([]*forwardConn, 0, len(f.conns))
	for id, c := range f.conns {
		pairs = append(pairs, c)
		delete(f.conns, id)
	}
	f.mu.Unlock()
	_ = f.ln.Close()
	for _, c := range pairs {
		_ = c.client.Close()
		_ = c.upstream.Close()
	}
	_ = os.Remove(f.path)
}

// storeDocument is the file store's language-neutral JSON document.
type storeDocument struct {
	Topics     []storeTopic  `json:"topics"`
	Records    []storeRecord `json:"records"`
	TopicCalls *int64        `json:"topic_calls,omitempty"`
}

type storeTopic struct {
	Name        string `json:"name"`
	Public      bool   `json:"public"`
	Description string `json:"description"`
}

type storeRecord struct {
	Dir    string `json:"dir"`
	At     string `json:"at"`
	ID     string `json:"id"`
	Peer   string `json:"peer"`
	Text   string `json:"text"`
	Result string `json:"result"`
	Error  string `json:"error"`
}

// fileStore keeps one JSON document, rewritten whole after every call.
type fileStore struct {
	path string
	mu   sync.Mutex
}

func (s *fileStore) LoadTopics(context.Context) ([]peers.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return readStoreTopics(s.path)
}

func (s *fileStore) SaveTopics(_ context.Context, topics []peers.Topic) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	doc, err := readStore(s.path)
	if err != nil {
		return err
	}
	doc.Topics = make([]storeTopic, 0, len(topics))
	for _, t := range topics {
		doc.Topics = append(doc.Topics, storeTopic{Name: t.Name, Public: t.Public, Description: t.Description})
	}
	return writeStore(s.path, doc)
}

func (s *fileStore) AppendRecord(_ context.Context, r peers.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	doc, err := readStore(s.path)
	if err != nil {
		return err
	}
	doc.Records = append(doc.Records, storeRecordOf(r))
	return writeStore(s.path, doc)
}

func storeRecordOf(r peers.Record) storeRecord {
	dir := "incoming"
	if r.Dir == peers.Outgoing {
		dir = "outgoing"
	}
	return storeRecord{
		Dir:    dir,
		At:     r.At.UTC().Format(time.RFC3339Nano),
		ID:     r.ID,
		Peer:   r.Peer,
		Text:   r.Text,
		Result: r.Result,
		Error:  errorText(r.Err),
	}
}

// failingStore loads its topics from the file store's document and fails every
// other call.
type failingStore struct {
	path string
}

func (s *failingStore) LoadTopics(context.Context) ([]peers.Topic, error) {
	return readStoreTopics(s.path)
}

func (s *failingStore) SaveTopics(context.Context, []peers.Topic) error {
	return errors.New("conformance: the failing store refuses SaveTopics")
}

func (s *failingStore) AppendRecord(context.Context, peers.Record) error {
	return errors.New("conformance: the failing store refuses AppendRecord")
}

// loadFailingStore fails LoadTopics and SaveTopics, writes AppendRecord like
// the file store, and counts every LoadTopics and SaveTopics call in the
// document's topic_calls member.
type loadFailingStore struct {
	path  string
	mu    sync.Mutex
	calls int64
}

// start writes the document with topic_calls zero when the driver registers
// the agent.
func (s *loadFailingStore) start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	doc, err := readStore(s.path)
	if err != nil {
		return err
	}
	return s.writeLocked(doc)
}

func (s *loadFailingStore) LoadTopics(context.Context) ([]peers.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if err := s.touchLocked(); err != nil {
		return nil, err
	}
	return nil, errors.New("conformance: the load_failing store refuses LoadTopics")
}

func (s *loadFailingStore) SaveTopics(context.Context, []peers.Topic) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if err := s.touchLocked(); err != nil {
		return err
	}
	return errors.New("conformance: the load_failing store refuses SaveTopics")
}

func (s *loadFailingStore) AppendRecord(_ context.Context, r peers.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	doc, err := readStore(s.path)
	if err != nil {
		return err
	}
	doc.Records = append(doc.Records, storeRecordOf(r))
	return s.writeLocked(doc)
}

// touchLocked rewrites the document with the current call count.
func (s *loadFailingStore) touchLocked() error {
	doc, err := readStore(s.path)
	if err != nil {
		return err
	}
	return s.writeLocked(doc)
}

func (s *loadFailingStore) writeLocked(doc storeDocument) error {
	calls := s.calls
	doc.TopicCalls = &calls
	return writeStore(s.path, doc)
}

func readStore(path string) (storeDocument, error) {
	var doc storeDocument
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return doc, nil
	}
	if err != nil {
		return doc, err
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return doc, err
	}
	return doc, nil
}

func readStoreTopics(path string) ([]peers.Topic, error) {
	doc, err := readStore(path)
	if err != nil {
		return nil, err
	}
	topics := make([]peers.Topic, 0, len(doc.Topics))
	for _, t := range doc.Topics {
		topics = append(topics, peers.Topic{Name: t.Name, Public: t.Public, Description: t.Description})
	}
	return topics, nil
}

func writeStore(path string, doc storeDocument) error {
	data, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}
