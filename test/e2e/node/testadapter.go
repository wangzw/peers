package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// callTimeout bounds one local-interface call the test adapter makes on a
// handle; without it a Broker that never answers would hang the caller.
const callTimeout = 5 * time.Second

// TestAdapterSpec names the Broker a test adapter registers with.
type TestAdapterSpec struct {
	// BrokerSocket is the Broker's local socket; empty selects the Broker by the
	// account with localclient.NewConnector.
	BrokerSocket string `json:"broker_socket,omitempty"`
	// System marks BrokerSocket as a system Broker's socket.
	System bool `json:"system,omitempty"`
}

// TestAdapters is the set of test adapters one process runs; each is one
// peers.Client. Every method is safe for concurrent use.
type TestAdapters struct {
	defaults TestAdapterSpec
	log      *slog.Logger

	mu       sync.Mutex
	closed   bool
	next     int
	adapters map[string]*TestAdapter
}

// NewTestAdapters returns an empty set whose adapters default to defaults. A
// nil log uses slog.Default().
func NewTestAdapters(defaults TestAdapterSpec, log *slog.Logger) *TestAdapters {
	if log == nil {
		log = slog.Default()
	}
	return &TestAdapters{defaults: defaults, log: log, adapters: make(map[string]*TestAdapter)}
}

// Start creates a test adapter and returns its ID. An empty BrokerSocket takes
// the set's default socket and kind. A stopped set returns an empty ID.
func (s *TestAdapters) Start(spec TestAdapterSpec) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ""
	}
	if spec.BrokerSocket == "" {
		spec.BrokerSocket = s.defaults.BrokerSocket
		spec.System = s.defaults.System
	}
	s.next++
	id := fmt.Sprintf("adapter-%d", s.next)
	s.adapters[id] = newTestAdapter(id, spec, s.log)
	return id
}

// Get returns the adapter with the given ID.
func (s *TestAdapters) Get(id string) (*TestAdapter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.adapters[id]
	if !ok {
		return nil, fmt.Errorf("unknown test adapter %q", id)
	}
	return a, nil
}

// Stop closes every handle of the adapter with the given ID. It is idempotent.
func (s *TestAdapters) Stop(id string) error {
	s.mu.Lock()
	a, ok := s.adapters[id]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("unknown test adapter %q", id)
	}
	a.stop()
	return nil
}

// Close stops every adapter. It is idempotent.
func (s *TestAdapters) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	adapters := make([]*TestAdapter, 0, len(s.adapters))
	for _, a := range s.adapters {
		adapters = append(adapters, a)
	}
	s.mu.Unlock()

	for _, a := range adapters {
		a.stop()
	}
}

// TestAdapter is one peers.Client that opens registration handles on
// request. Every method is safe for concurrent use.
type TestAdapter struct {
	id     string
	client *peers.Client
	conn   *localclient.Connector

	mu      sync.Mutex
	closed  bool
	next    int
	handles map[string]*testAdapterHandle
}

func newTestAdapter(id string, spec TestAdapterSpec, log *slog.Logger) *TestAdapter {
	var conn *localclient.Connector
	if spec.BrokerSocket != "" {
		kind := localclient.KindUser
		if spec.System {
			kind = localclient.KindSystem
		}
		conn = localclient.NewConnectorWith(localclient.ConnectorOptions{
			Target: &localclient.Target{Path: spec.BrokerSocket, Kind: kind},
		})
	} else {
		conn = localclient.NewConnector()
	}
	return &TestAdapter{
		id:      id,
		client:  peers.NewClient(peers.ClientOptions{Connector: conn, Logger: log}),
		conn:    conn,
		handles: make(map[string]*testAdapterHandle),
	}
}

func (a *TestAdapter) stop() {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	a.closed = true
	handles := make([]*testAdapterHandle, 0, len(a.handles))
	for _, h := range a.handles {
		handles = append(handles, h)
	}
	a.mu.Unlock()

	for _, h := range handles {
		h.close()
	}
}

// AdapterAgentSpec is one registration a test adapter opens.
type AdapterAgentSpec struct {
	// Name is the agent's name.
	Name string `json:"name"`
	// StableID is the stable identifier string the Broker derives the agent
	// identity from.
	StableID string `json:"stable_id"`
	// Status is "", "idle", "busy", "waiting", "shell" or "unspecified"; ""
	// states none.
	Status string `json:"status,omitempty"`
	// Mode is how the handle answers deliveries; the zero value accepts them.
	Mode DeliveryMode `json:"mode,omitempty"`
}

// DeliveryMode is how a handle answers each delivery it receives.
type DeliveryMode struct {
	// Outcome is "accepted" (also ""), "not_accepted" or "uncertain".
	Outcome string `json:"outcome,omitempty"`
	// DelayMS waits this long before answering.
	DelayMS int64 `json:"delay_ms,omitempty"`
	// Hold waits for Release or the delivery's time limit before answering.
	Hold bool `json:"hold,omitempty"`
}

// AdapterState is a handle's state as the runtime reported it.
type AdapterState struct {
	// Phase is "connecting", "waiting", "registered" or "refused".
	Phase string `json:"phase"`
	// AgentID and Address come from registration_complete and each agent_changed.
	AgentID string `json:"agent_id,omitempty"`
	Address string `json:"address,omitempty"`
	// AutoJoin is the Broker's automatic-join setting.
	AutoJoin bool `json:"auto_join,omitempty"`
	// RefusalCode and RefusalMessage are the Broker's refusal.
	RefusalCode    string `json:"refusal_code,omitempty"`
	RefusalMessage string `json:"refusal_message,omitempty"`
	// Unavailable is State.Unavailable.Error().
	Unavailable string `json:"unavailable,omitempty"`
	// ProblemReason is the NotRegisteredReason enum name; ProblemDetail is its
	// detail.
	ProblemReason string `json:"problem_reason,omitempty"`
	ProblemDetail string `json:"problem_detail,omitempty"`
	// Changes is the number of State calls received so far.
	Changes int `json:"changes"`
}

// AdapterStateMatch selects the states WaitState waits for; an empty field
// matches any value.
type AdapterStateMatch struct {
	Phase       string `json:"phase,omitempty"`
	RefusalCode string `json:"refusal_code,omitempty"`
}

// AdapterDelivery is one delivery a handle recorded.
type AdapterDelivery struct {
	ID        uint64 `json:"id"`
	MessageID string `json:"message_id"`
	Sender    string `json:"sender"`
	Text      string `json:"text"`
	// Outcome is "accepted", "not_accepted", "uncertain" or "time_limit"; empty
	// while unanswered.
	Outcome string `json:"outcome,omitempty"`
}

// AdapterDeliveries is a snapshot of a handle's deliveries.
type AdapterDeliveries struct {
	Deliveries []AdapterDelivery `json:"deliveries"`
	// OK reports whether the requested count was reached.
	OK bool `json:"ok"`
}

// AdapterCallResult is the outcome of one operation on a handle.
type AdapterCallResult struct {
	Topics []string `json:"topics,omitempty"`
	// Code is empty on success and otherwise the lower-case localpb.ErrorCode
	// name; Message is the Broker's message.
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// Open starts one registration handle and returns its ID without waiting for
// registration.
func (a *TestAdapter) Open(spec AdapterAgentSpec) (string, error) {
	status, err := parseAgentStatus(spec.Status)
	if err != nil {
		return "", err
	}
	if !validOutcome(spec.Mode.Outcome) {
		return "", fmt.Errorf("unknown delivery outcome %q", spec.Mode.Outcome)
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return "", fmt.Errorf("test adapter %s is stopped", a.id)
	}
	a.next++
	id := fmt.Sprintf("handle-%d", a.next)
	h := &testAdapterHandle{
		mode:    spec.Mode,
		notify:  make(chan struct{}),
		rawDone: make(chan struct{}),
	}
	a.mu.Unlock()

	// Set the registration before the handle enters the map: a concurrent stop
	// collects the handles under a.mu and closes them, and must never see one
	// whose registration is not set yet.
	reg, err := a.client.Register(peers.AgentOptions{
		Name:     spec.Name,
		StableID: spec.StableID,
		Status:   registrationStatusOf(status),
		OnState:  h.onState,
	}, h)
	if err != nil {
		// A statement Register refuses locally is sent on a raw RegisterAgent
		// stream, so the Broker's own refusal stays tested.
		var nameErr *envelope.NameError
		var pe *peers.Error
		if !errors.As(err, &nameErr) && (!errors.As(err, &pe) || pe.Code != peers.CodeInvalidArgument) {
			return "", err
		}
		h.startRaw(a.conn, spec, status)
	} else {
		h.reg = reg
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		h.close()
		return "", fmt.Errorf("test adapter %s is stopped", a.id)
	}
	a.handles[id] = h
	a.mu.Unlock()
	return id, nil
}

// State returns the handle's latest state.
func (a *TestAdapter) State(handle string) (AdapterState, error) {
	h, err := a.handle(handle)
	if err != nil {
		return AdapterState{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state, nil
}

// WaitState waits until the handle's latest state matches want and returns it
// with true, or returns the latest state with false at the timeout.
func (a *TestAdapter) WaitState(handle string, want AdapterStateMatch, timeout time.Duration) (AdapterState, bool, error) {
	h, err := a.handle(handle)
	if err != nil {
		return AdapterState{}, false, err
	}
	deadline := time.Now().Add(timeout)
	for {
		h.mu.Lock()
		if h.closed {
			h.mu.Unlock()
			return AdapterState{}, false, fmt.Errorf("test adapter %s handle %q is closed", a.id, handle)
		}
		state := h.state
		if stateMatches(state, want) {
			h.mu.Unlock()
			return state, true, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			h.mu.Unlock()
			return state, false, nil
		}
		ch := h.notify
		h.mu.Unlock()
		waitNotify(ch, remaining)
	}
}

// SetMode replaces the mode applied to deliveries that arrive from now on.
func (a *TestAdapter) SetMode(handle string, mode DeliveryMode) error {
	if !validOutcome(mode.Outcome) {
		return fmt.Errorf("unknown delivery outcome %q", mode.Outcome)
	}
	h, err := a.handle(handle)
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.mode = mode
	h.mu.Unlock()
	return nil
}

// Release ends the oldest hold and reports whether one was held.
func (a *TestAdapter) Release(handle string) (bool, error) {
	h, err := a.handle(handle)
	if err != nil {
		return false, err
	}
	return h.release(), nil
}

// Deliveries returns the handle's deliveries, waiting until waitN have been
// recorded or the timeout ends. A waitN of 0 returns at once.
func (a *TestAdapter) Deliveries(handle string, waitN int, timeout time.Duration) (AdapterDeliveries, error) {
	h, err := a.handle(handle)
	if err != nil {
		return AdapterDeliveries{}, err
	}
	deadline := time.Now().Add(timeout)
	for {
		h.mu.Lock()
		if h.closed {
			h.mu.Unlock()
			return AdapterDeliveries{}, fmt.Errorf("test adapter %s handle %q is closed", a.id, handle)
		}
		if waitN <= 0 || len(h.deliveries) >= waitN {
			out := h.snapshotDeliveriesLocked()
			h.mu.Unlock()
			return AdapterDeliveries{Deliveries: out, OK: len(out) >= waitN}, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			out := h.snapshotDeliveriesLocked()
			h.mu.Unlock()
			return AdapterDeliveries{Deliveries: out, OK: false}, nil
		}
		ch := h.notify
		h.mu.Unlock()
		waitNotify(ch, remaining)
	}
}

// ReportName reports a new name on the handle's stream.
func (a *TestAdapter) ReportName(handle, name string) error {
	h, err := a.handle(handle)
	if err != nil {
		return err
	}
	if h.reg == nil {
		return fmt.Errorf("the handle has no registration")
	}
	return h.reg.Rename(name)
}

// ReportStatus reports a new status on the handle's stream.
func (a *TestAdapter) ReportStatus(handle, status string) error {
	st, err := parseAgentStatus(status)
	if err != nil {
		return err
	}
	if st == nil {
		return fmt.Errorf("reporting no status is not a status report")
	}
	h, err := a.handle(handle)
	if err != nil {
		return err
	}
	if h.reg == nil {
		return fmt.Errorf("the handle has no registration")
	}
	return h.reg.SetStatus(peersStatusOf(*st))
}

// Join joins one topic through the handle's registration.
func (a *TestAdapter) Join(handle, topic string, public bool, description string) (AdapterCallResult, error) {
	h, err := a.handle(handle)
	if err != nil {
		return AdapterCallResult{}, err
	}
	if h.reg == nil || h.reg.State().Phase != peers.Registered {
		return notRegisteredResult(), nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	topics, err := h.reg.Join(ctx, peers.Topic{Name: topic, Public: public, Description: description})
	if err != nil {
		return callError(err)
	}
	return AdapterCallResult{Topics: topics}, nil
}

// Leave leaves one topic through the handle's registration.
func (a *TestAdapter) Leave(handle, topic string) (AdapterCallResult, error) {
	h, err := a.handle(handle)
	if err != nil {
		return AdapterCallResult{}, err
	}
	if h.reg == nil || h.reg.State().Phase != peers.Registered {
		return notRegisteredResult(), nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	topics, err := h.reg.Leave(ctx, topic)
	if err != nil {
		return callError(err)
	}
	return AdapterCallResult{Topics: topics}, nil
}

// ListTopics returns the topics the handle's agent has joined.
func (a *TestAdapter) ListTopics(handle string) (AdapterCallResult, error) {
	h, err := a.handle(handle)
	if err != nil {
		return AdapterCallResult{}, err
	}
	id, local := h.local()
	if local == nil {
		return notRegisteredResult(), nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	resp, err := local.ListTopics(ctx, &localpb.ListTopicsRequest{AgentId: id})
	if err != nil {
		return callError(err)
	}
	return AdapterCallResult{Topics: resp.GetJoinedTopics()}, nil
}

// Send sends one message as the handle's agent.
func (a *TestAdapter) Send(handle, to, text string) (AdapterCallResult, error) {
	h, err := a.handle(handle)
	if err != nil {
		return AdapterCallResult{}, err
	}
	id, local := h.local()
	if local == nil {
		return notRegisteredResult(), nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	_, err = local.Send(ctx, &localpb.SendRequest{AgentId: id, ToAddress: to, Message: text})
	if err != nil {
		return callError(err)
	}
	return AdapterCallResult{}, nil
}

// Close closes the handle's registration. It is idempotent.
func (a *TestAdapter) Close(handle string) error {
	a.mu.Lock()
	h, ok := a.handles[handle]
	a.mu.Unlock()
	if !ok {
		return fmt.Errorf("test adapter %s has no handle %q", a.id, handle)
	}
	h.close()
	return nil
}

func (a *TestAdapter) handle(id string) (*testAdapterHandle, error) {
	a.mu.Lock()
	closed := a.closed
	h, ok := a.handles[id]
	a.mu.Unlock()
	if closed {
		return nil, fmt.Errorf("test adapter %s is stopped", a.id)
	}
	if !ok {
		return nil, fmt.Errorf("test adapter %s has no handle %q", a.id, id)
	}
	if h.isClosed() {
		return nil, fmt.Errorf("test adapter %s handle %q is closed", a.id, id)
	}
	return h, nil
}

type testAdapterHandle struct {
	reg *peers.Agent
	// rawCancel ends a registration sent on a raw stream because Register
	// refused the statement locally; rawDone closes when that stream ends.
	rawCancel context.CancelFunc
	rawDone   chan struct{}

	mu         sync.Mutex
	closed     bool
	mode       DeliveryMode
	state      AdapterState
	changes    int
	notify     chan struct{}
	deliveries []*testAdapterDelivery
	// deliveriesSeen numbers the deliveries this handle received, from 1, in
	// arrival order; Message carries no per-stream delivery number.
	deliveriesSeen uint64
}

type testAdapterDelivery struct {
	AdapterDelivery
	release  chan struct{}
	released bool
	answered bool
}

// Deliver records the delivery and answers it by the mode in force when it
// arrived.
func (h *testAdapterHandle) Deliver(ctx context.Context, m peers.Message) peers.Outcome {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return peers.NotAccepted
	}
	mode := h.mode
	rec := &testAdapterDelivery{AdapterDelivery: AdapterDelivery{
		ID:        h.nextDeliveryLocked(),
		MessageID: m.ID,
		Sender:    m.From,
		Text:      m.Text,
	}}
	if mode.Hold {
		rec.release = make(chan struct{})
	}
	h.deliveries = append(h.deliveries, rec)
	h.notifyLocked()
	h.mu.Unlock()

	outcome, name := answerDelivery(ctx, mode, rec)

	h.mu.Lock()
	rec.Outcome = name
	rec.answered = true
	h.notifyLocked()
	h.mu.Unlock()
	return outcome
}

// nextDeliveryLocked returns the next delivery number; the caller holds h.mu.
func (h *testAdapterHandle) nextDeliveryLocked() uint64 {
	h.deliveriesSeen++
	return h.deliveriesSeen
}

// onState records the runtime's report of the handle, ignoring Closed.
func (h *testAdapterHandle) onState(s peers.State) {
	if s.Phase == peers.Closed {
		return
	}
	h.mu.Lock()
	h.changes++
	h.state = adapterStateFrom(s, h.changes)
	h.notifyLocked()
	h.mu.Unlock()
}

func (h *testAdapterHandle) release() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, rec := range h.deliveries {
		if rec.release != nil && !rec.released && !rec.answered {
			rec.released = true
			close(rec.release)
			return true
		}
	}
	return false
}

func (h *testAdapterHandle) isClosed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

func (h *testAdapterHandle) close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	cancel := h.rawCancel
	h.notifyLocked()
	h.mu.Unlock()
	if h.reg != nil {
		h.reg.Close()
	}
	if cancel != nil {
		cancel()
		<-h.rawDone
	}
}

func (h *testAdapterHandle) local() (string, localpb.LocalClient) {
	if h.reg == nil {
		return "", nil
	}
	st := h.reg.State()
	if st.Phase != peers.Registered {
		return "", nil
	}
	return st.AgentID, h.reg.Local()
}

// startRaw sends a statement Register refused locally over a raw RegisterAgent
// stream, so the Broker's own refusal is what the handle reports.
func (h *testAdapterHandle) startRaw(connector *localclient.Connector, spec AdapterAgentSpec, status *localpb.AgentStatus) {
	ctx, cancel := context.WithCancel(context.Background())
	h.mu.Lock()
	h.rawCancel = cancel
	h.mu.Unlock()

	go func() {
		defer close(h.rawDone)
		conn, err := connector.Connect(ctx)
		if err != nil {
			h.recordRawConnError(err)
			return
		}
		defer func() { _ = conn.CC.Close() }()
		stream, err := conn.Client.RegisterAgent(ctx)
		if err != nil {
			h.recordRawConnError(err)
			return
		}
		first := &localpb.AgentUp{Event: &localpb.AgentUp_Registration{Registration: &localpb.Registration{
			Name:     spec.Name,
			StableId: spec.StableID,
			Status:   status,
		}}}
		if err := stream.Send(first); err != nil {
			h.recordRawConnError(err)
			return
		}
		for {
			down, err := stream.Recv()
			if err != nil {
				h.recordRawStreamError(err)
				return
			}
			switch evt := down.Event.(type) {
			case *localpb.AgentDown_RegistrationComplete:
				h.recordRawComplete(evt.RegistrationComplete)
			case *localpb.AgentDown_NotRegistered:
				h.recordRawProblem(evt.NotRegistered)
			case *localpb.AgentDown_AgentChanged:
				h.recordRawChanged(evt.AgentChanged)
			case *localpb.AgentDown_Delivery:
				if dl := evt.Delivery; dl != nil {
					_ = stream.Send(&localpb.AgentUp{Event: &localpb.AgentUp_DeliveryReport{DeliveryReport: &localpb.DeliveryReport{
						DeliveryId: dl.GetDeliveryId(),
						Outcome:    localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED,
						Detail:     "closing",
					}}})
				}
			}
		}
	}()
}

func (h *testAdapterHandle) recordRawStreamError(err error) {
	if st, ok := status.FromError(err); ok && st != nil {
		for _, d := range st.Details() {
			if detail, ok := d.(*localpb.ErrorDetail); ok {
				h.recordRawRefusal(detail)
				return
			}
		}
	}
	h.recordRawConnError(err)
}

func (h *testAdapterHandle) recordRawRefusal(d *localpb.ErrorDetail) {
	h.mu.Lock()
	h.changes++
	h.state = AdapterState{
		Phase:          "refused",
		RefusalCode:    errorCodeName(d.GetCode()),
		RefusalMessage: d.GetMessage(),
		Changes:        h.changes,
	}
	h.notifyLocked()
	h.mu.Unlock()
}

func (h *testAdapterHandle) recordRawConnError(err error) {
	h.mu.Lock()
	h.changes++
	h.state = AdapterState{
		Phase:       "connecting",
		Unavailable: err.Error(),
		Changes:     h.changes,
	}
	h.notifyLocked()
	h.mu.Unlock()
}

func (h *testAdapterHandle) recordRawComplete(ev *localpb.RegistrationComplete) {
	h.mu.Lock()
	h.changes++
	h.state = AdapterState{
		Phase:    "registered",
		AgentID:  ev.GetAgentId(),
		Address:  ev.GetAgentAddress(),
		AutoJoin: ev.GetAutoJoin(),
		Changes:  h.changes,
	}
	h.notifyLocked()
	h.mu.Unlock()
}

func (h *testAdapterHandle) recordRawProblem(p *localpb.RegistrationProblem) {
	h.mu.Lock()
	h.changes++
	h.state = AdapterState{
		Phase:         "waiting",
		ProblemReason: p.GetReason().String(),
		ProblemDetail: p.GetDetail(),
		Changes:       h.changes,
	}
	h.notifyLocked()
	h.mu.Unlock()
}

func (h *testAdapterHandle) recordRawChanged(ev *localpb.AgentChangedEvent) {
	h.mu.Lock()
	if h.state.Phase == "registered" {
		h.changes++
		h.state.Address = ev.GetAgentAddress()
		h.state.Changes = h.changes
		h.notifyLocked()
	}
	h.mu.Unlock()
}

func (h *testAdapterHandle) notifyLocked() {
	close(h.notify)
	h.notify = make(chan struct{})
}

func (h *testAdapterHandle) snapshotDeliveriesLocked() []AdapterDelivery {
	out := make([]AdapterDelivery, len(h.deliveries))
	for i, rec := range h.deliveries {
		out[i] = rec.AdapterDelivery
	}
	return out
}

func answerDelivery(ctx context.Context, mode DeliveryMode, rec *testAdapterDelivery) (peers.Outcome, string) {
	if mode.DelayMS > 0 {
		timer := time.NewTimer(time.Duration(mode.DelayMS) * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return peers.Uncertain, "time_limit"
		}
		timer.Stop()
	}
	if mode.Hold {
		select {
		case <-rec.release:
		case <-ctx.Done():
			return peers.Uncertain, "time_limit"
		}
	}
	switch mode.Outcome {
	case "", "accepted":
		return peers.Accepted, "accepted"
	case "not_accepted":
		return peers.NotAccepted, "not_accepted"
	case "uncertain":
		return peers.Uncertain, "uncertain"
	}
	return peers.Uncertain, "uncertain"
}

func waitNotify(ch <-chan struct{}, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
	}
}

func stateMatches(state AdapterState, want AdapterStateMatch) bool {
	if want.Phase != "" && state.Phase != want.Phase {
		return false
	}
	if want.RefusalCode != "" && state.RefusalCode != want.RefusalCode {
		return false
	}
	return true
}

func adapterStateFrom(s peers.State, changes int) AdapterState {
	out := AdapterState{
		Phase:    phaseName(s.Phase),
		AgentID:  s.AgentID,
		Address:  s.Address,
		AutoJoin: s.AutoJoin,
		Changes:  changes,
	}
	var u *localclient.Unavailable
	if errors.As(s.Err, &u) {
		out.Unavailable = u.Error()
	}
	var pe *peers.Error
	if errors.As(s.Err, &pe) {
		if s.Phase == peers.Waiting {
			out.ProblemReason = notRegisteredReasonName(pe.Reason)
			out.ProblemDetail = pe.Message
		} else {
			out.RefusalCode = pe.Code.String()
			out.RefusalMessage = pe.Message
		}
	}
	return out
}

// notRegisteredReasonName returns the enum name of a reason name carried by
// State.Err.
func notRegisteredReasonName(name string) string {
	if name == "" {
		return localpb.NotRegisteredReason_NOT_REGISTERED_REASON_UNSPECIFIED.String()
	}
	if v, ok := localpb.NotRegisteredReason_value["NOT_REGISTERED_REASON_"+strings.ToUpper(name)]; ok {
		return localpb.NotRegisteredReason(v).String()
	}
	return localpb.NotRegisteredReason_NOT_REGISTERED_REASON_UNSPECIFIED.String()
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
	default:
		return ""
	}
}

// registrationStatusOf converts a stated status; nil states none.
func registrationStatusOf(s *localpb.AgentStatus) peers.Status {
	if s == nil {
		return peers.StatusUnset
	}
	return peersStatusOf(*s)
}

// peersStatusOf converts a wire status to the SDK's status.
func peersStatusOf(s localpb.AgentStatus) peers.Status {
	switch s {
	case localpb.AgentStatus_AGENT_STATUS_IDLE:
		return peers.StatusIdle
	case localpb.AgentStatus_AGENT_STATUS_BUSY:
		return peers.StatusBusy
	case localpb.AgentStatus_AGENT_STATUS_WAITING:
		return peers.StatusWaiting
	case localpb.AgentStatus_AGENT_STATUS_SHELL:
		return peers.StatusShell
	default:
		return peers.StatusUnknown
	}
}

func validOutcome(outcome string) bool {
	switch outcome {
	case "", "accepted", "not_accepted", "uncertain":
		return true
	default:
		return false
	}
}

func parseAgentStatus(status string) (*localpb.AgentStatus, error) {
	var value localpb.AgentStatus
	switch status {
	case "":
		return nil, nil
	case "idle":
		value = localpb.AgentStatus_AGENT_STATUS_IDLE
	case "busy":
		value = localpb.AgentStatus_AGENT_STATUS_BUSY
	case "waiting":
		value = localpb.AgentStatus_AGENT_STATUS_WAITING
	case "shell":
		value = localpb.AgentStatus_AGENT_STATUS_SHELL
	case "unspecified":
		value = localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED
	default:
		return nil, fmt.Errorf("unknown agent status %q", status)
	}
	return &value, nil
}

func errorCodeName(code localpb.ErrorCode) string {
	return strings.ToLower(strings.TrimPrefix(code.String(), "ERROR_CODE_"))
}

func notRegisteredResult() AdapterCallResult {
	return AdapterCallResult{Code: "not_registered", Message: "the agent is not registered with the Broker"}
}

func callError(err error) (AdapterCallResult, error) {
	if detail := errorDetail(err); detail != nil {
		return AdapterCallResult{Code: errorCodeName(detail.GetCode()), Message: detail.GetMessage()}, nil
	}
	return AdapterCallResult{}, err
}

func errorDetail(err error) *localpb.ErrorDetail {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok || st == nil {
		return nil
	}
	for _, d := range st.Details() {
		if detail, ok := d.(*localpb.ErrorDetail); ok {
			return detail
		}
	}
	return nil
}
