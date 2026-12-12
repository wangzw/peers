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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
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
	AutoJoin         bool   `json:"auto_join,omitempty"`
	First            bool   `json:"first,omitempty"`

	Topics     []string          `json:"topics,omitempty"`
	Topic      string            `json:"topic,omitempty"`
	Joined     []string          `json:"joined,omitempty"`
	Done       bool              `json:"done,omitempty"`
	Self       string            `json:"self,omitempty"`
	SelfUnique string            `json:"self_unique,omitempty"`
	Agents     []agentInfo       `json:"agents,omitempty"`
	Public     []publicTopicInfo `json:"public,omitempty"`
	Results    []sendResult      `json:"results,omitempty"`

	MessageID string `json:"message_id,omitempty"`
	From      string `json:"from,omitempty"`
	Text      string `json:"text,omitempty"`
	Handler   string `json:"handler,omitempty"`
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
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.enc.Encode(ev)
}

// driver holds one process's client and its agents by key.
type driver struct {
	out    *emit
	socket string

	client *peers.Client
	agents map[string]*peers.Agent
}

func main() {
	out := &emit{enc: json.NewEncoder(os.Stdout)}
	out.enc.SetEscapeHTML(false)
	socket := flag.String("socket", "", "the Broker socket to use instead of selecting one")
	flag.Parse()

	d := &driver{out: out, socket: *socket, agents: map[string]*peers.Agent{}}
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
	default:
		d.result(cmd, fmt.Errorf("unknown store %q", cmd.Store), nil)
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
	}
	for _, name := range cmd.Topics {
		opts.Topics = append(opts.Topics, peers.Topic{Name: name})
	}
	handler := peers.HandlerFunc(func(ctx context.Context, m peers.Message) peers.Outcome {
		d.out.write(event{Event: "message", Agent: key, MessageID: m.ID, From: m.From, Text: m.Text, Handler: mode})
		switch mode {
		case "refuse":
			return peers.NotAccepted
		case "uncertain":
			return peers.Uncertain
		case "slow":
			time.Sleep(time.Duration(cmd.HandlerMS) * time.Millisecond)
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
	})

	inst, err := d.ensureClient().Register(opts, handler)
	if err != nil {
		d.result(cmd, err, nil)
		return
	}
	if old := d.agents[key]; old != nil {
		old.Close()
	}
	d.agents[key] = inst
	d.result(cmd, nil, nil)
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
		ev.AutoJoin = state.AutoJoin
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

// withAgent runs one typed operation on the command's agent and answers it.
func (d *driver) withAgent(cmd command, f func(*peers.Agent) error) {
	inst := d.agents[agentKey(cmd)]
	if inst == nil {
		d.result(cmd, fmt.Errorf("no agent %q", agentKey(cmd)), nil)
		return
	}
	d.result(cmd, f(inst), nil)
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
		Event:            "state",
		Agent:            key,
		Phase:            phaseName(s.Phase),
		Sentinel:         sentinel,
		Error:            errorText(s.Err),
		UnavailablePhase: unavailable,
		AgentID:          s.AgentID,
		Address:          s.Address,
		UniqueAddress:    s.UniqueAddress,
		AutoJoin:         s.AutoJoin,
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

// storeDocument is the file store's language-neutral JSON document.
type storeDocument struct {
	Topics  []storeTopic  `json:"topics"`
	Records []storeRecord `json:"records"`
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
	dir := "incoming"
	if r.Dir == peers.Outgoing {
		dir = "outgoing"
	}
	doc.Records = append(doc.Records, storeRecord{
		Dir:    dir,
		At:     r.At.UTC().Format(time.RFC3339Nano),
		ID:     r.ID,
		Peer:   r.Peer,
		Text:   r.Text,
		Result: r.Result,
		Error:  errorText(r.Err),
	})
	return writeStore(s.path, doc)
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
