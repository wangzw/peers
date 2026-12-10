//go:build e2e

// Command sdkagent is an end-to-end test agent built on the peers SDK. Commands
// arrive as one JSON object per line on standard input and events go out one
// JSON object per line on standard output, as fakepeer does.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/peers"
)

const (
	waitTimeout = 15 * time.Second
	sendTimeout = 40 * time.Second
)

// command is one input line.
type command struct {
	Cmd         string   `json:"cmd"`
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	StableID    string   `json:"stable_id"`
	Topics      []string `json:"topics"`
	Handler     string   `json:"handler"`
	Store       string   `json:"store"`
	To          string   `json:"to"`
	Text        string   `json:"text"`
	Topic       string   `json:"topic"`
	Public      bool     `json:"public"`
	Description string   `json:"description"`
	Status      string   `json:"status"`
	Broker      string   `json:"broker"`
	FilterName  string   `json:"filter_name"`
}

// event is one output line; every command's result has event "result".
type event struct {
	Event string `json:"event"`
	ID    string `json:"id,omitempty"`
	OK    bool   `json:"ok"`

	Sentinel string `json:"sentinel,omitempty"`
	Error    string `json:"error,omitempty"`

	Phase         string `json:"phase,omitempty"`
	Registered    bool   `json:"registered,omitempty"`
	AgentID       string `json:"agent_id,omitempty"`
	Address       string `json:"address,omitempty"`
	UniqueAddress string `json:"unique_address,omitempty"`
	AutoJoin      bool   `json:"auto_join,omitempty"`

	MessageID string `json:"message_id,omitempty"`
	From      string `json:"from,omitempty"`
	Text      string `json:"text,omitempty"`
	Mode      string `json:"mode,omitempty"`

	Topics     []string     `json:"topics,omitempty"`
	Joined     bool         `json:"joined,omitempty"`
	Self       string       `json:"self,omitempty"`
	SelfUnique string       `json:"self_unique,omitempty"`
	Agents     []agentInfo  `json:"agents,omitempty"`
	Public     []publicInfo `json:"public,omitempty"`
	Results    []sendResult `json:"results,omitempty"`
}

type agentInfo struct {
	Address       string   `json:"address"`
	UniqueAddress string   `json:"unique_address"`
	PreviousName  string   `json:"previous_name"`
	Account       string   `json:"account"`
	SharedTopics  []string `json:"shared_topics"`
	Status        string   `json:"status"`
}

type publicInfo struct {
	Name                 string `json:"name"`
	Description          string `json:"description"`
	PublisherFingerprint string `json:"publisher_fingerprint"`
	PublisherAlias       string `json:"publisher_alias"`
	Declarers            uint32 `json:"declarers"`
}

type sendResult struct {
	To       string `json:"to"`
	Sentinel string `json:"sentinel,omitempty"`
	Error    string `json:"error,omitempty"`
}

// out serializes event writes from the state goroutine, the handler and the
// command loop.
type out struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (o *out) emit(ev event) {
	o.mu.Lock()
	defer o.mu.Unlock()
	_ = o.enc.Encode(ev)
}

type agent struct {
	o      *out
	client *peers.Client
	inst   *peers.Agent
}

func main() {
	a := &agent{o: &out{enc: json.NewEncoder(os.Stdout)}}
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for scanner.Scan() {
		a.handle(scanner.Bytes())
	}
	if err := scanner.Err(); err != nil {
		a.o.emit(event{Event: "error", Error: err.Error()})
	}
	if a.inst != nil {
		a.inst.Close()
	}
	if a.client != nil {
		_ = a.client.Close()
	}
}

func (a *agent) handle(line []byte) {
	var cmd command
	if err := json.Unmarshal(line, &cmd); err != nil {
		a.o.emit(event{Event: "error", Error: "decode command: " + err.Error()})
		return
	}
	switch cmd.Cmd {
	case "register":
		a.register(cmd)
	case "wait_registered":
		a.waitRegistered(cmd)
	case "send":
		a.send(cmd)
	case "send_topic":
		a.sendTopic(cmd)
	case "join":
		a.join(cmd)
	case "join_if":
		a.joinIf(cmd)
	case "leave":
		a.leave(cmd)
	case "list_agents":
		a.listAgents(cmd)
	case "list_topics":
		a.listTopics(cmd)
	case "set_status":
		a.result(cmd, a.inst.SetStatus(statusFromName(cmd.Status)))
	case "rename":
		a.result(cmd, a.inst.Rename(cmd.Name))
	case "close":
		a.inst.Close()
		a.result(cmd, nil)
	default:
		a.o.emit(event{Event: "result", ID: cmd.ID, Error: "unknown command " + cmd.Cmd})
	}
}

func (a *agent) register(cmd command) {
	mode := cmd.Handler
	if mode == "" {
		mode = "accept"
	}
	var store peers.Store
	if cmd.Store != "" {
		store = &fileStore{path: cmd.Store}
	}
	opts := peers.AgentOptions{
		Name:     cmd.Name,
		StableID: cmd.StableID,
		Store:    store,
		OnState: func(s peers.State) {
			a.o.emit(event{
				Event:         "state",
				Phase:         phaseName(s.Phase),
				Registered:    s.Phase == peers.Registered,
				AgentID:       s.AgentID,
				Address:       s.Address,
				UniqueAddress: s.UniqueAddress,
				AutoJoin:      s.AutoJoin,
				Sentinel:      sentinelName(s.Err),
				Error:         errorText(s.Err),
			})
		},
	}
	for _, name := range cmd.Topics {
		opts.Topics = append(opts.Topics, peers.Topic{Name: name})
	}
	handler := peers.HandlerFunc(func(ctx context.Context, m peers.Message) peers.Outcome {
		switch mode {
		case "refuse":
			a.o.emit(event{Event: "message", MessageID: m.ID, From: m.From, Text: m.Text, Mode: "refused"})
			return peers.NotAccepted
		case "late":
			// Stay well past the time limit, so the SDK has reported the
			// delivery uncertain before this answer exists.
			<-ctx.Done()
			time.Sleep(time.Second)
			a.o.emit(event{Event: "message", MessageID: m.ID, From: m.From, Text: m.Text, Mode: "late"})
			return peers.Accepted
		default:
			a.o.emit(event{Event: "message", MessageID: m.ID, From: m.From, Text: m.Text, Mode: "accepted"})
			return peers.Accepted
		}
	})
	if a.client == nil {
		a.client = peers.NewClient(peers.ClientOptions{Program: "sdkagent"})
	}
	inst, err := a.client.Register(opts, handler)
	if err != nil {
		a.result(cmd, err)
		return
	}
	a.inst = inst
	a.o.emit(event{Event: "result", ID: cmd.ID, OK: true})
}

func (a *agent) waitRegistered(cmd command) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	s := a.inst.State()
	err := a.inst.WaitRegistered(ctx)
	a.o.emit(event{
		Event:         "result",
		ID:            cmd.ID,
		OK:            err == nil,
		Sentinel:      sentinelName(err),
		Error:         errorText(err),
		AgentID:       s.AgentID,
		Address:       s.Address,
		UniqueAddress: s.UniqueAddress,
	})
}

func (a *agent) send(cmd command) {
	ctx, cancel := context.WithTimeout(context.Background(), sendTimeout)
	defer cancel()
	a.result(cmd, a.inst.Send(ctx, cmd.To, cmd.Text))
}

func (a *agent) sendTopic(cmd command) {
	ctx, cancel := context.WithTimeout(context.Background(), sendTimeout)
	defer cancel()
	results, err := a.inst.SendTopic(ctx, cmd.Topic, cmd.Text)
	if err != nil {
		a.result(cmd, err)
		return
	}
	ev := event{Event: "result", ID: cmd.ID, OK: true, Results: []sendResult{}}
	for _, r := range results {
		ev.Results = append(ev.Results, sendResult{To: r.To, Sentinel: sentinelName(r.Err), Error: errorText(r.Err)})
	}
	a.o.emit(ev)
}

func (a *agent) join(cmd command) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	joined, err := a.inst.Join(ctx, peers.Topic{Name: cmd.Topic, Public: cmd.Public, Description: cmd.Description})
	a.topicsResult(cmd, joined, err)
}

func (a *agent) joinIf(cmd command) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	joined, err := a.inst.JoinIf(ctx, peers.Topic{Name: cmd.Topic, Public: cmd.Public, Description: cmd.Description}, func() bool { return true })
	a.o.emit(event{
		Event:    "result",
		ID:       cmd.ID,
		OK:       err == nil,
		Sentinel: sentinelName(err),
		Error:    errorText(err),
		Joined:   joined,
	})
}

func (a *agent) leave(cmd command) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	joined, err := a.inst.Leave(ctx, cmd.Topic)
	a.topicsResult(cmd, joined, err)
}

func (a *agent) topicsResult(cmd command, joined []string, err error) {
	ev := event{Event: "result", ID: cmd.ID, OK: err == nil, Sentinel: sentinelName(err), Error: errorText(err)}
	if err == nil {
		ev.Topics = joined
	}
	a.o.emit(ev)
}

func (a *agent) listAgents(cmd command) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	list, err := a.inst.ListAgents(ctx, peers.AgentFilter{Topic: cmd.Topic, Broker: cmd.Broker, Name: cmd.FilterName})
	ev := event{Event: "result", ID: cmd.ID, OK: err == nil, Sentinel: sentinelName(err), Error: errorText(err)}
	if err == nil {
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
	}
	a.o.emit(ev)
}

func (a *agent) listTopics(cmd command) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	list, err := a.inst.ListTopics(ctx)
	ev := event{Event: "result", ID: cmd.ID, OK: err == nil, Sentinel: sentinelName(err), Error: errorText(err)}
	if err == nil {
		ev.Topics = list.Joined
		ev.Public = []publicInfo{}
		for _, topic := range list.Public {
			ev.Public = append(ev.Public, publicInfo{
				Name:                 topic.Name,
				Description:          topic.Description,
				PublisherFingerprint: topic.PublisherFingerprint,
				PublisherAlias:       topic.PublisherAlias,
				Declarers:            topic.Declarers,
			})
		}
	}
	a.o.emit(ev)
}

func (a *agent) result(cmd command, err error) {
	a.o.emit(event{Event: "result", ID: cmd.ID, OK: err == nil, Sentinel: sentinelName(err), Error: errorText(err)})
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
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
		return fmt.Sprintf("unknown(%d)", int(p))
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

// sentinelName names the first sentinel err matches, for the test to compare.
func sentinelName(err error) string {
	if err == nil {
		return ""
	}
	for _, s := range []struct {
		name string
		err  error
	}{
		{"not_found", peers.ErrNotFound},
		{"ambiguous", peers.ErrAmbiguous},
		{"not_visible", peers.ErrNotVisible},
		{"peer_unreachable", peers.ErrPeerUnreachable},
		{"inbox_unwritable", peers.ErrInboxUnwritable},
		{"delivery_unknown", peers.ErrDeliveryUnknown},
		{"too_large", peers.ErrTooLarge},
		{"invalid_argument", peers.ErrInvalidArgument},
		{"not_registered", peers.ErrNotRegistered},
		{"version_mismatch", peers.ErrVersionMismatch},
		{"quota_exceeded", peers.ErrQuotaExceeded},
		{"broker_offline", peers.ErrBrokerOffline},
		{"broker_degraded", peers.ErrBrokerDegraded},
		{"relay_failed", peers.ErrRelayFailed},
		{"internal", peers.ErrInternal},
		{"pairing_rejected", peers.ErrPairingRejected},
		{"permission_denied", peers.ErrPermissionDenied},
	} {
		if errors.Is(err, s.err) {
			return s.name
		}
	}
	return ""
}

// fileStore is a small JSON-file Store the probe supplies itself.
type fileStore struct {
	path string
	mu   sync.Mutex
}

type storeDocument struct {
	Topics  []peers.Topic `json:"topics"`
	Records []recordDoc   `json:"records"`
}

type recordDoc struct {
	Dir    string `json:"dir"`
	At     string `json:"at"`
	ID     string `json:"id,omitempty"`
	Peer   string `json:"peer"`
	Text   string `json:"text"`
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

func (s *fileStore) LoadTopics(context.Context) ([]peers.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	doc, err := s.read()
	if err != nil {
		return nil, err
	}
	return doc.Topics, nil
}

func (s *fileStore) SaveTopics(_ context.Context, topics []peers.Topic) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	doc, err := s.read()
	if err != nil {
		return err
	}
	doc.Topics = topics
	return s.write(doc)
}

func (s *fileStore) AppendRecord(_ context.Context, r peers.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	doc, err := s.read()
	if err != nil {
		return err
	}
	dir := "incoming"
	if r.Dir == peers.Outgoing {
		dir = "outgoing"
	}
	doc.Records = append(doc.Records, recordDoc{
		Dir:    dir,
		At:     r.At.UTC().Format(time.RFC3339Nano),
		ID:     r.ID,
		Peer:   r.Peer,
		Text:   r.Text,
		Result: r.Result,
		Error:  errorText(r.Err),
	})
	return s.write(doc)
}

func (s *fileStore) read() (storeDocument, error) {
	var doc storeDocument
	data, err := os.ReadFile(s.path)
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

func (s *fileStore) write(doc storeDocument) error {
	data, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return os.WriteFile(s.path, data, 0o600)
}
