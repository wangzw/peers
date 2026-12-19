package peers

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/internal/transfer"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	registrationBackoffInitial = 250 * time.Millisecond
	registrationBackoffMax     = 5 * time.Second

	notRegisteredMessage = "the agent is not registered with the Broker"
)

// AgentOptions configures one registration.
type AgentOptions struct {
	// Name is the agent's name; envelope.CheckName must accept it.
	Name string
	// StableID is the stable identifier string; the Broker derives the agent
	// identity from it.
	StableID string
	// Status is the status stated at registration; StatusUnset states none.
	Status Status
	// Topics is the topic memory restored on every registration. It must be
	// empty when Session is set; Register refuses a session-bound agent with
	// non-empty Topics, since its topics come from the Broker.
	Topics []Topic
	// InboxSocketPath is the inbox socket the agent receives on, empty for the
	// plain form.
	InboxSocketPath string
	// FileNoticeTools is the program's own words for answering an offer, placed
	// in the FileOffered notice; "" uses "AcceptFile and DeclineFile".
	FileNoticeTools string
	// Store persists the agent's topics and message records; nil persists
	// nothing.
	Store Store
	// Session, when non-nil, makes the agent session-bound for the life of the
	// Agent: the SDK calls it right before every Registration frame, on the
	// goroutine that opens the agent's registrations and one call at a time,
	// and sends the report it returns with the memory added. It may block, and
	// while it runs no Registration frame of the agent is sent; Topics must be
	// empty when Session is set. The context passed to it ends when the Agent
	// closes, and Close returns only after a running Session call returns, so
	// Session must honour its context; a report or panic obtained after the
	// context ended is discarded, sending no frame and changing no state. A
	// report that fails the checks, including the process check once the agent
	// has a process, or a panic sends no frame and leaves the agent Connecting
	// with the error as State.Err; a panic gives an invalid_argument error
	// whose text is "the session report could not be made: <cause>".
	// WaitRegistered keeps waiting and the SDK retries after the registration
	// backoff, calling Session again. A Broker invalid_argument refusal leaves
	// the agent Refused with the Broker's error and it retries after the same
	// backoff without waiting for a rename. The PID and StartedAt of the report
	// the first Registration carries fix the agent's process for the life of
	// the Agent. ReportSession reports a change only while the agent is
	// registered; a change reported while it is not registered is not kept and
	// must be reported again with ReportSession after the next completion.
	// Session must not call Close on its own agent, because Close waits for a
	// running Session call to return.
	Session func(ctx context.Context) SessionReport
	// SessionMemory is the session value the program remembers for the agent's
	// session key and is set only with Session. The SDK deep-copies it, adds it
	// to every report, and replaces its copy with each value the Broker sends;
	// Agent.SessionMemory returns a deep copy of the value the agent holds.
	// Register returns an invalid_argument error, starting nothing, when
	// SessionMemory is set without Session or when its SessionID fails check 5
	// (1 to 256 bytes of UTF-8 without control or format characters).
	SessionMemory *SessionValue
	// OnState receives every state change except Closed.
	OnState func(State)
	// OnRegistered runs after each completion's restoring round has taken its
	// topics and been started. A session-bound agent runs no restoring round,
	// so the callback still runs after every completion.
	OnRegistered func(ctx context.Context, a *Agent, first bool, autoJoin bool)
	// OnMembership receives a copy of the topic memory after each change. For a
	// session-bound agent it is called only for each session value, with that
	// value's topics, after OnSessionValue; Join, JoinIf, Leave and LeaveJoined
	// save no topics and call no OnMembership. It runs under the topic-operation
	// lock, so it must not call Join, JoinIf, Leave or LeaveJoined on the same
	// agent.
	OnMembership func(topics []Topic)
	// OnDropped receives the name of a topic restoration removed on a definite
	// refusal, with the Broker's refusal as an *Error, before OnMembership
	// reports the removal. Like OnMembership it runs under the topic-operation
	// lock, so it must not call Join, JoinIf, Leave or LeaveJoined on the same
	// agent.
	OnDropped func(topic string, err error)
	// OnSessionValue receives each session value the Broker sends. It must not
	// block. It runs under the topic-operation lock, so it must not call Join,
	// JoinIf, Leave or LeaveJoined on the same agent; it is called before
	// OnMembership for the same value and is not called after Close returns.
	OnSessionValue func(SessionValue)
}

// Handler receives one registration's messages.
type Handler interface {
	// Deliver hands one message on; ctx ends at the delivery's time limit.
	Deliver(ctx context.Context, m Message) Outcome
}

// HandlerFunc is a Handler implemented by a function.
type HandlerFunc func(ctx context.Context, m Message) Outcome

// Deliver calls f.
func (f HandlerFunc) Deliver(ctx context.Context, m Message) Outcome { return f(ctx, m) }

// Agent is one agent's registration. It keeps the agent registered with the
// Broker over a stream, reopening the stream with backoff after a loss.
type Agent struct {
	client *Client
	opts   AgentOptions
	h      Handler
	log    *slog.Logger
	memory *topicMemory
	store  Store
	// storeMu serializes the Store calls of this agent.
	storeMu sync.Mutex

	// engine runs this agent's file transfers; nil never is.
	engine *transfer.Engine
	// fileHandler receives each file event; nil for a program that handles no
	// files, whose offers are declined not_supported.
	fileHandler FileHandler

	stop       context.Context
	stopCancel context.CancelFunc

	core     sync.WaitGroup
	work     sync.WaitGroup
	closing  atomic.Bool
	closedCh chan struct{}

	stateCh     chan State
	stateChange chan struct{}
	retryCh     chan struct{}

	// onCompleteDone is closed when the latest OnRegistered call returned; only
	// the run goroutine reads and writes it.
	onCompleteDone chan struct{}

	// beforeRefuseState, when set, runs between the renamed check and storing
	// the refused state; tests use it to interleave a Rename. It is nil in
	// production.
	beforeRefuseState func()

	mu          sync.Mutex
	closed      bool
	hasState    bool
	state       State
	name        string
	status      *localpb.AgentStatus
	stream      *streamState
	local       localpb.LocalClient
	refusedName string
	completions int
	// sessionMem is the latest session value the agent holds; nil means none.
	// sessionProc is the agent's process once its first Registration frame was
	// sent. sessionApplyDone is closed when the latest session value's callbacks
	// returned. All three are guarded by mu.
	sessionMem       *SessionValue
	sessionProc      *sessionProcess
	sessionApplyDone chan struct{}
	// sessionReportMu serializes ReportSession's carried-id update and its
	// session_report send, so frames leave in the order the ids were recorded
	// without holding mu across the enqueue.
	sessionReportMu sync.Mutex
	// dispatchers holds every stream's dispatcher, including those of streams
	// that were lost, so Close waits for the deliveries still running on them.
	// An ended stream's dispatcher is retired in a work goroutine that waits for
	// its deliveries to report, and Close waits for that goroutine.
	dispatchers []*dispatcher
}

// newAgent builds an agent; the caller starts it.
func newAgent(c *Client, o AgentOptions, h Handler) *Agent {
	stop, cancel := context.WithCancel(context.Background())
	a := &Agent{
		client:      c,
		opts:        o,
		h:           h,
		log:         c.log,
		store:       o.Store,
		stop:        stop,
		stopCancel:  cancel,
		stateCh:     make(chan State),
		stateChange: make(chan struct{}),
		retryCh:     make(chan struct{}, 1),
		closedCh:    make(chan struct{}),
		name:        o.Name,
		status:      registrationStatus(o.Status),
		// State reports Connecting from the moment Register returns, before the
		// run goroutine records its first state.
		state: State{Phase: Connecting},
	}
	a.memory = newTopicMemory(o.Topics, a.membershipChanged, o.OnDropped, c.log)
	if o.Session != nil && o.SessionMemory != nil {
		memory := cloneSessionValue(*o.SessionMemory)
		a.sessionMem = &memory
	}
	if fh, ok := h.(FileHandler); ok {
		a.fileHandler = fh
	}
	wd, _ := os.Getwd()
	a.engine = transfer.NewEngine(transfer.EngineConfig{
		Local: func() (localpb.LocalClient, string, bool) {
			agentID, local, ready := a.registered()
			return local, agentID, ready
		},
		WorkDir:      wd,
		NeverSend:    c.neverSend,
		AcceptOffers: a.fileHandler != nil,
		Log:          c.log,
		OnEvent:      a.handleFileEvent,
	})
	return a
}

func (a *Agent) start() {
	a.core.Add(2)
	go a.stateLoop()
	go a.run()
}

// State returns the agent's latest state.
func (a *Agent) State() State {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.state
}

// WaitRegistered waits until the agent is registered. It returns nil then; the
// reason in a Refused state; the version mismatch once the Broker is found to
// speak another local interface version; ErrNotRegistered after Close; and
// ctx.Err() when ctx ends first.
func (a *Agent) WaitRegistered(ctx context.Context) error {
	for {
		a.mu.Lock()
		phase, err := a.state.Phase, a.state.Err
		changed := a.stateChange
		a.mu.Unlock()

		switch phase {
		case Registered:
			return nil
		case Refused:
			if err != nil {
				return err
			}
			return ErrNotRegistered
		case Closed:
			return ErrNotRegistered
		}
		if err != nil && errors.Is(err, ErrVersionMismatch) {
			return err
		}

		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Local returns the local interface client of the connection the agent's
// current stream runs on, or nil while no stream is open.
func (a *Agent) Local() localpb.LocalClient {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.local
}

// Rename makes name the agent's name for every later registration. A name
// CheckName refuses is returned as *envelope.NameError and nothing is sent.
func (a *Agent) Rename(name string) error {
	if err := envelope.CheckName(name); err != nil {
		return err
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.name = name
	phase := a.state.Phase
	stream := a.stream
	refused := a.refusedName
	a.mu.Unlock()

	switch phase {
	case Registered:
		if stream != nil {
			stream.enqueue(nameReportUp(name))
		}
	case Refused:
		if name != refused {
			select {
			case a.retryCh <- struct{}{}:
			default:
			}
		}
	}
	return nil
}

// SetStatus makes s the agent's status for every later registration and
// reports it while registered. StatusUnset reports AGENT_STATUS_UNSPECIFIED. It
// never leaves Refused.
func (a *Agent) SetStatus(s Status) error {
	status := reportStatus(s)

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.status = cloneStatus(status)
	phase := a.state.Phase
	stream := a.stream
	a.mu.Unlock()

	if phase == Registered && stream != nil {
		stream.enqueue(statusReportUp(status))
	}
	return nil
}

// Join joins one topic at the Broker and remembers it once the Broker accepts
// the join. An empty name is refused locally; a Broker refusal carrying an
// ErrorDetail is returned as *Error. While the agent is not registered it
// returns an error matching ErrNotRegistered.
func (a *Agent) Join(ctx context.Context, t Topic) ([]string, error) {
	if t.Name == "" {
		return nil, noTopicNameError()
	}
	agentID, local, ok := a.registered()
	if !ok {
		return nil, notRegisteredSDKError()
	}
	topics, err := a.memory.join(ctx, local, agentID, t.Name, t.Public, t.Description)
	return topics, mapBrokerError(err)
}

// JoinIf joins one topic like Join, but first consults cond inside the
// topic-operation critical section that also orders Join, Leave and the
// restoring round. When cond returns false the join is skipped: no Broker call
// is made, the memory is unchanged, and it returns false with a nil error. cond
// must not call back into the SDK and must not block. An empty name is refused
// locally, a Broker refusal carrying an ErrorDetail is returned as *Error, and
// while the agent is not registered it returns an error matching
// ErrNotRegistered.
func (a *Agent) JoinIf(ctx context.Context, t Topic, cond func() bool) (bool, error) {
	if t.Name == "" {
		return false, noTopicNameError()
	}
	agentID, local, ok := a.registered()
	if !ok {
		return false, notRegisteredSDKError()
	}
	_, joined, err := a.memory.joinIf(ctx, local, agentID, t.Name, t.Public, t.Description, cond)
	return joined, mapBrokerError(err)
}

// Leave leaves one topic at the Broker and forgets it once the Broker accepts
// the leave. An empty name is refused locally; a Broker refusal carrying an
// ErrorDetail is returned as *Error. While the agent is not registered it
// returns an error matching ErrNotRegistered.
func (a *Agent) Leave(ctx context.Context, topic string) ([]string, error) {
	if topic == "" {
		return nil, noTopicNameError()
	}
	agentID, local, ok := a.registered()
	if !ok {
		return nil, notRegisteredSDKError()
	}
	topics, err := a.memory.leave(ctx, local, agentID, topic)
	return topics, mapBrokerError(err)
}

// LeaveJoined leaves each of names this agent is currently in, in one
// topic-operation critical section, so a join still settling is seen before a
// name is judged absent. It returns the Broker's topic list after the leaves;
// when there is nothing to leave it makes no Broker call and returns the
// agent's in-memory topic names, sorted. A name the memory does not hold is
// skipped. While the agent is not registered it returns an error matching
// ErrNotRegistered; a Broker refusal carrying an ErrorDetail is returned as
// *Error, with the leaves made before it kept.
func (a *Agent) LeaveJoined(ctx context.Context, names []string) ([]string, error) {
	agentID, local, ok := a.registered()
	if !ok {
		return nil, notRegisteredSDKError()
	}
	topics, err := a.memory.leaveJoined(ctx, local, agentID, names)
	return topics, mapBrokerError(err)
}

// Close ends the agent: it stops new handler calls, reports the deliveries
// already dispatched, ends the stream and returns once the agent's goroutines
// have ended. The agent is left in Closed. It is idempotent and safe for
// concurrent use.
func (a *Agent) Close() {
	if !a.closing.CompareAndSwap(false, true) {
		// Another call is closing the agent. Only the engine's report goroutine
		// returns at once, because the closer may be waiting for it; every other
		// caller waits until the closer has ended the agent's goroutines.
		if a.closedCh == nil {
			return
		}
		if a.engine != nil && a.engine.InReportGoroutine() {
			return
		}
		<-a.closedCh
		return
	}

	fromReport := a.engine != nil && a.engine.InReportGoroutine()

	a.mu.Lock()
	a.closed = true
	running := append([]*dispatcher(nil), a.dispatchers...)
	for _, d := range running {
		d.markClosing()
	}
	a.mu.Unlock()
	// The engine must know the close began before the deliveries drain, so a
	// publication in progress finishes inside the engine's bound and answers.
	if a.engine != nil {
		a.engine.MarkClosing()
	}
	for _, d := range running {
		d.close()
	}
	// The engine's closing messages need the registration the stream still holds;
	// the agent is recorded closed only after they are sent.
	if a.engine != nil {
		a.engine.Close()
	}
	a.markClosed()
	a.stopCancel()
	a.core.Wait()
	a.work.Wait()

	a.mu.Lock()
	dispatchers := a.dispatchers
	a.dispatchers = nil
	a.mu.Unlock()
	for _, d := range dispatchers {
		d.close()
	}
	if a.client != nil {
		a.client.forgetAgent(a)
	}
	if a.closedCh == nil {
		return
	}
	if fromReport {
		// This call runs on the engine's report goroutine; Close closedCh only
		// once that goroutine exits, so a concurrent Close does not return early.
		go func() {
			<-a.engine.ReportStopped()
			close(a.closedCh)
		}()
		return
	}
	close(a.closedCh)
}

func (a *Agent) currentName() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.name
}

func (a *Agent) registered() (string, localpb.LocalClient, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.Phase != Registered || a.local == nil {
		return "", nil, false
	}
	return a.state.AgentID, a.local, true
}

func (a *Agent) stateLoop() {
	defer a.core.Done()
	var last State
	have := false
	for {
		select {
		case s := <-a.stateCh:
			if have && stateEqual(last, s) {
				continue
			}
			last, have = s, true
			if a.opts.OnState != nil {
				a.opts.OnState(s)
			}
		case <-a.stop.Done():
			return
		}
	}
}

// storeStateLocked records s and wakes WaitRegistered when it differs from the
// stored state; the caller holds a.mu.
func (a *Agent) storeStateLocked(s State) bool {
	if a.hasState && stateEqual(a.state, s) {
		return false
	}
	a.state = s
	a.hasState = true
	if a.stateChange != nil {
		close(a.stateChange)
	}
	a.stateChange = make(chan struct{})
	return true
}

func (a *Agent) setState(s State) {
	a.mu.Lock()
	// The run goroutine may reach its first Connecting after Close already
	// recorded Closed; Closed is the final state.
	if a.closed && s.Phase != Closed {
		a.mu.Unlock()
		return
	}
	changed := a.storeStateLocked(s)
	a.mu.Unlock()
	if !changed {
		return
	}

	select {
	case a.stateCh <- s:
	case <-a.stop.Done():
	}
}

// markClosed records the Closed state without handing it to OnState: a callback
// that has not returned must not hold Close back.
func (a *Agent) markClosed() {
	a.mu.Lock()
	a.storeStateLocked(State{Phase: Closed})
	a.mu.Unlock()
}

func (a *Agent) run() {
	defer a.core.Done()
	a.setState(State{Phase: Connecting})

	backoff := time.Duration(0)
	skipWait := true
	for {
		if a.stop.Err() != nil {
			return
		}
		if !skipWait {
			d := nextRegistrationBackoff(backoff)
			if !a.client.waitFor(a.stop, d) {
				return
			}
			backoff = d
		}
		skipWait = false

		cc, err := a.client.acquire(a.stop)
		if err != nil {
			if a.stop.Err() != nil {
				return
			}
			a.reportConnectFailure(err)
			continue
		}

		res := a.serveStream(cc)
		if res.completed {
			backoff = 0
		}
		switch res.kind {
		case resClosed:
			return
		case resRefused:
			if a.opts.Session != nil && res.detail.GetCode() == localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				a.setRefusedState(res.stateErr)
				d := nextRegistrationBackoff(backoff)
				if !a.client.waitFor(a.stop, d) {
					return
				}
				backoff = d
				a.setState(State{Phase: Connecting})
				skipWait = true
				continue
			}
			if a.setRefusedOrRenamed(res.detail, res.stateErr) {
				// The name changed while the attempt was in flight; retry at
				// once with it instead of waiting in Refused.
				a.setState(State{Phase: Connecting})
				skipWait = true
				continue
			}
			if !a.waitForRename() {
				return
			}
			a.setState(State{Phase: Connecting})
			skipWait = true
		case resConnectingRefusal:
			a.setState(State{Phase: Connecting, Err: res.stateErr})
		case resConnectingUnavailable:
			a.setState(State{Phase: Connecting, Err: res.unavail})
		}
	}
}

func (a *Agent) reportConnectFailure(err error) {
	var u *localclient.Unavailable
	if !errors.As(err, &u) {
		u = &localclient.Unavailable{Phase: localclient.PhaseUnavailable, Detail: err.Error()}
	}
	var stateErr error = u
	if u.Phase == localclient.PhaseVersionMismatch {
		stateErr = &mismatchError{unavailable: u}
	}
	a.setState(State{Phase: Connecting, Err: stateErr})
	if u.Phase == localclient.PhaseVersionMismatch {
		a.client.waitMismatch(a.stop)
	}
}

// setRefusedOrRenamed records the refused state and reports whether the agent's
// name changed while the attempt was in flight. The comparison and the state
// change share one critical section, so a Rename cannot fall between them and
// go unnoticed. When beforeRefuseState is set, the seam opens that window on
// purpose and the comparison is repeated after it, so a name reported there is
// still seen.
func (a *Agent) setRefusedOrRenamed(detail *localpb.ErrorDetail, stateErr error) bool {
	a.mu.Lock()
	// A refusal that finishes after Close must not overwrite Closed.
	if a.closed {
		a.mu.Unlock()
		return false
	}
	if a.name != a.refusedName {
		a.mu.Unlock()
		return true
	}
	s := State{Phase: Refused, Err: stateErr}
	changed := a.storeStateLocked(s)
	if hook := a.beforeRefuseState; hook != nil {
		a.mu.Unlock()
		hook()
		a.mu.Lock()
		if a.closed || a.name != a.refusedName {
			a.mu.Unlock()
			return !a.closed
		}
		changed = a.storeStateLocked(s)
	}
	a.mu.Unlock()
	if !changed {
		return false
	}

	select {
	case a.stateCh <- s:
	case <-a.stop.Done():
	}
	return false
}

// setRefusedState records a refusal without waiting for a rename; a closed
// agent keeps Closed.
func (a *Agent) setRefusedState(stateErr error) {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	s := State{Phase: Refused, Err: stateErr}
	changed := a.storeStateLocked(s)
	a.mu.Unlock()
	if !changed {
		return
	}
	select {
	case a.stateCh <- s:
	case <-a.stop.Done():
	}
}

func (a *Agent) waitForRename() bool {
	for {
		select {
		case <-a.retryCh:
			a.mu.Lock()
			name, refused := a.name, a.refusedName
			a.mu.Unlock()
			if name != refused {
				return true
			}
		case <-a.stop.Done():
			return false
		}
	}
}

func nextRegistrationBackoff(d time.Duration) time.Duration {
	if d <= 0 {
		return registrationBackoffInitial
	}
	d *= 2
	if d > registrationBackoffMax {
		d = registrationBackoffMax
	}
	return d
}

type streamResultKind int

const (
	resClosed streamResultKind = iota
	resRefused
	resConnectingRefusal
	resConnectingUnavailable
)

type streamResult struct {
	kind      streamResultKind
	detail    *localpb.ErrorDetail
	stateErr  error
	unavail   *localclient.Unavailable
	completed bool
}

// buildSessionReport calls Session and checks its report against the memory
// and the agent's fixed process. A nil report with a nil error means the agent
// is closing and nothing must be sent or recorded.
func (a *Agent) buildSessionReport() (*localpb.SessionReport, *sessionProcess, error) {
	if a.stop.Err() != nil {
		return nil, nil, nil
	}
	report, panicked, recovered := a.callSession()
	if a.stop.Err() != nil {
		return nil, nil, nil
	}
	if panicked {
		return nil, nil, errSessionFailed(recovered)
	}
	a.mu.Lock()
	var memory *SessionValue
	if a.sessionMem != nil {
		v := cloneSessionValue(*a.sessionMem)
		memory = &v
	}
	var process *sessionProcess
	if a.sessionProc != nil {
		p := *a.sessionProc
		process = &p
	}
	a.mu.Unlock()
	if err := checkSessionReport(report, memory, process); err != nil {
		return nil, nil, err
	}
	proc := sessionProcessOf(report)
	return sessionReportProto(report, memory), &proc, nil
}

// callSession calls the program's Session callback, recovering a panic as a
// failed report.
func (a *Agent) callSession() (report SessionReport, panicked bool, recovered any) {
	defer func() {
		if r := recover(); r != nil {
			panicked, recovered = true, r
		}
	}()
	report = a.opts.Session(a.stop)
	return
}

// serveStream opens one stream and serves it until it ends or the agent
// closes; it releases the connection before returning.
func (a *Agent) serveStream(cc *clientConn) streamResult {
	var session *localpb.SessionReport
	var sessionProc *sessionProcess
	if a.opts.Session != nil {
		var err error
		session, sessionProc, err = a.buildSessionReport()
		if err != nil {
			a.client.release(cc, false)
			return streamResult{kind: resConnectingRefusal, stateErr: err}
		}
		if session == nil {
			a.client.release(cc, false)
			return streamResult{kind: resClosed}
		}
	}

	sctx, scancel := context.WithCancel(context.Background())

	stream, err := cc.conn.Client.RegisterAgent(sctx)
	if err != nil {
		scancel()
		return a.finishStream(err, cc, false, a.currentName())
	}

	a.mu.Lock()
	name := a.name
	status := cloneStatus(a.status)
	a.mu.Unlock()

	s := newStreamState(sctx, scancel, cc.conn.Client, name, status)
	if session != nil {
		s.sessionCarried = carriedSession{id: session.GetSessionId(), continuedFrom: session.GetContinuedFrom()}
	}
	reg := &localpb.Registration{
		Name:            name,
		StableId:        a.opts.StableID,
		InboxSocketPath: a.opts.InboxSocketPath,
		Status:          status,
		Session:         session,
	}
	first := &localpb.AgentUp{Event: &localpb.AgentUp_Registration{Registration: reg}}
	if err := stream.Send(first); err != nil {
		scancel()
		return a.finishStream(err, cc, false, name)
	}

	a.mu.Lock()
	if sessionProc != nil && a.sessionProc == nil {
		a.sessionProc = sessionProc
	}
	a.stream = s
	a.local = cc.conn.Client
	a.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		readStream(s, stream)
	}()
	go func() {
		defer wg.Done()
		writeStream(s, stream)
	}()

	d := newDispatcherWithAccepted(
		func(ctx context.Context, m Message) Outcome { return a.h.Deliver(ctx, m) },
		a.recordIncoming,
		a.dispatchFile,
		s.reportDelivery,
		a.log,
	)
	a.addDispatcher(d)

	completed := false
	var completion *completionState
	closed := false
	var endErr error

loop:
	for {
		select {
		case <-a.stop.Done():
			closed = true
			break loop
		case ev := <-s.events:
			if ev.err != nil {
				endErr = ev.err
				break loop
			}
			if ev.ev == nil {
				continue
			}
			switch evt := ev.ev.Event.(type) {
			case *localpb.AgentDown_RegistrationComplete:
				a.handleComplete(s, evt.RegistrationComplete, &completed, &completion)
			case *localpb.AgentDown_NotRegistered:
				if completion != nil {
					completion.cancel()
					completion = nil
				}
				a.setState(State{Phase: Waiting, Err: waitingError(evt.NotRegistered)})
			case *localpb.AgentDown_AgentChanged:
				a.handleChanged(evt.AgentChanged)
			case *localpb.AgentDown_SessionValue:
				a.handleSessionValue(evt.SessionValue)
			case *localpb.AgentDown_Delivery:
				if evt.Delivery != nil {
					if a.stop.Err() != nil {
						d.markClosing()
					}
					d.dispatch(evt.Delivery)
				}
			}
		case werr := <-s.writerErr:
			endErr = werr
			break loop
		}
	}

	if completion != nil {
		completion.cancel()
	}
	if closed {
		a.shutdownStream(s, d)
	}
	s.active.Store(false)
	a.clearStream(s)
	scancel()
	wg.Wait()
	a.work.Add(1)
	go func() {
		defer a.work.Done()
		a.retireDispatcher(d)
	}()

	if closed {
		a.client.release(cc, false)
		return streamResult{kind: resClosed}
	}
	return a.finishStream(endErr, cc, completed, name)
}

func (a *Agent) shutdownStream(s *streamState, d *dispatcher) {
	// Mark the dispatcher closing before draining, so no queued delivery reaches
	// the handler once Close has begun.
	d.markClosing()
	done := make(chan struct{})
	go func() {
		d.close()
		close(done)
	}()

	for {
		select {
		case ev := <-s.events:
			a.dispatchDelivery(d, ev)
		case err := <-s.writerErr:
			a.log.Debug("adapter: the stream writer failed while the registration was closing", "error", err)
		case <-done:
			for {
				select {
				case ev := <-s.events:
					a.dispatchDelivery(d, ev)
				default:
					s.flush()
					return
				}
			}
		}
	}
}

func (a *Agent) dispatchDelivery(d *dispatcher, ev streamEvent) {
	if ev.ev == nil {
		return
	}
	if dl := ev.ev.GetDelivery(); dl != nil {
		d.dispatch(dl)
	}
}

// addDispatcher records a stream's dispatcher on the agent. An agent that is
// already closed marks the dispatcher closing at once, so no delivery it has
// queued can reach the handler after Close began.
func (a *Agent) addDispatcher(d *dispatcher) {
	a.mu.Lock()
	a.dispatchers = append(a.dispatchers, d)
	if a.closed {
		d.markClosing()
	}
	a.mu.Unlock()
}

// retireDispatcher waits for d's in-flight deliveries to report and then drops
// it from the agent's list, so an agent serving many streams does not keep one
// dispatcher per stream it has ever served.
func (a *Agent) retireDispatcher(d *dispatcher) {
	d.close()
	a.mu.Lock()
	for i, other := range a.dispatchers {
		if other == d {
			a.dispatchers = append(a.dispatchers[:i], a.dispatchers[i+1:]...)
			break
		}
	}
	a.mu.Unlock()
}

func (a *Agent) handleComplete(s *streamState, ev *localpb.RegistrationComplete, completed *bool, completion **completionState) {
	if *completion != nil {
		(*completion).cancel()
	}
	ctx, cancel := context.WithCancel(s.ctx)
	*completion = &completionState{cancel: cancel}
	*completed = true

	a.mu.Lock()
	a.completions++
	first := a.completions == 1
	name := a.name
	status := cloneStatus(a.status)
	a.mu.Unlock()

	agentID := ev.GetAgentId()
	address := ev.GetAgentAddress()
	autoJoin := ev.GetAutoJoin()
	a.setState(State{
		Phase:               Registered,
		AgentID:             agentID,
		Address:             address,
		UniqueAddress:       ev.GetAgentUniqueAddress(),
		AutoJoin:            autoJoin,
		SenderField:         ev.GetAgentSenderField(),
		SessionScanInterval: scanIntervalFromProto(ev.GetSessionScanInterval()),
	})

	if a.opts.Session == nil {
		// Snapshot the topics before OnRegistered runs: a topic it joins belongs
		// to no restoring round, so the round cannot rejoin it.
		pending := topicNames(a.memory.list())
		a.work.Add(1)
		go func() {
			defer a.work.Done()
			a.memory.restore(ctx, s.client, agentID, pending)
		}()
	}
	a.startOnRegistered(ctx, first, autoJoin)

	if name != s.name {
		s.enqueue(nameReportUp(name))
	}
	if !statusEqual(status, s.status) {
		s.enqueue(statusReportUp(status))
	}
}

// startOnRegistered runs AgentOptions.OnRegistered for one completion once the
// previous call has returned, so two calls for an agent never overlap.
func (a *Agent) startOnRegistered(ctx context.Context, first, autoJoin bool) {
	prev := a.onCompleteDone
	done := make(chan struct{})
	a.onCompleteDone = done

	if a.opts.OnRegistered == nil {
		close(done)
		return
	}

	a.work.Add(1)
	go func() {
		defer a.work.Done()
		defer close(done)
		if prev != nil {
			select {
			case <-prev:
			case <-ctx.Done():
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		a.opts.OnRegistered(ctx, a, first, autoJoin)
	}()
}

func (a *Agent) handleChanged(ev *localpb.AgentChangedEvent) {
	if ev == nil {
		return
	}
	a.mu.Lock()
	s := a.state
	changed := s.Phase == Registered
	if changed {
		s.Address = ev.GetAgentAddress()
		if unique := ev.GetAgentUniqueAddress(); unique != "" {
			s.UniqueAddress = unique
		}
		if sender := ev.GetAgentSenderField(); sender != "" {
			s.SenderField = sender
		}
		changed = a.storeStateLocked(s)
	}
	a.mu.Unlock()
	if !changed {
		return
	}
	select {
	case a.stateCh <- s:
	case <-a.stop.Done():
	}
}

func (a *Agent) clearStream(s *streamState) {
	a.mu.Lock()
	if a.stream == s {
		a.stream = nil
		a.local = nil
	}
	a.mu.Unlock()
}

func (a *Agent) finishStream(err error, cc *clientConn, completed bool, streamName string) streamResult {
	if detail := streamErrorDetail(err); detail != nil {
		_, st := errorFromStream(err)
		stateErr := newErrorFromDetail(detail, st)
		switch detail.GetCode() {
		case localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED:
			a.client.release(cc, false)
			a.mu.Lock()
			a.refusedName = streamName
			a.mu.Unlock()
			return streamResult{kind: resRefused, detail: detail, stateErr: stateErr, completed: completed}
		default:
			a.client.release(cc, false)
			return streamResult{kind: resConnectingRefusal, detail: detail, stateErr: stateErr, completed: completed}
		}
	}

	if st, ok := status.FromError(err); ok && st != nil && st.Code() == codes.Unimplemented {
		a.client.release(cc, false)
		detail := versionMismatchDetail()
		return streamResult{kind: resConnectingRefusal, detail: detail, stateErr: newErrorFromDetail(detail, nil), completed: completed}
	}

	u := a.client.lost(a.stop)
	a.client.release(cc, true)
	return streamResult{kind: resConnectingUnavailable, unavail: u, completed: completed}
}

func streamErrorDetail(err error) *localpb.ErrorDetail {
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

func cloneStatus(s *localpb.AgentStatus) *localpb.AgentStatus {
	if s == nil {
		return nil
	}
	v := *s
	return &v
}

func statusEqual(a, b *localpb.AgentStatus) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func nameReportUp(name string) *localpb.AgentUp {
	return &localpb.AgentUp{Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: name}}}
}

func statusReportUp(status *localpb.AgentStatus) *localpb.AgentUp {
	if status == nil {
		return nil
	}
	return &localpb.AgentUp{Event: &localpb.AgentUp_StatusReport{StatusReport: &localpb.StatusReport{Status: *status}}}
}

type streamEvent struct {
	ev  *localpb.AgentDown
	err error
}

type completionState struct {
	cancel context.CancelFunc
}

// carriedSession is the normalized session ids a stream last carried.
type carriedSession struct {
	id, continuedFrom string
}

type streamState struct {
	ctx    context.Context
	cancel context.CancelFunc
	client localpb.LocalClient
	name   string
	status *localpb.AgentStatus
	// sessionCarried is the normalized session ids the stream last carried;
	// guarded by Agent.mu.
	sessionCarried carriedSession

	sendCh        chan *localpb.AgentUp
	events        chan streamEvent
	writerErr     chan error
	flushReq      chan struct{}
	flushed       chan struct{}
	writerStopped chan struct{}
	active        atomic.Bool
}

func newStreamState(ctx context.Context, cancel context.CancelFunc, client localpb.LocalClient, name string, status *localpb.AgentStatus) *streamState {
	s := &streamState{
		ctx:           ctx,
		cancel:        cancel,
		client:        client,
		name:          name,
		status:        status,
		sendCh:        make(chan *localpb.AgentUp, 16),
		events:        make(chan streamEvent, 16),
		writerErr:     make(chan error, 1),
		flushReq:      make(chan struct{}),
		flushed:       make(chan struct{}),
		writerStopped: make(chan struct{}),
	}
	s.active.Store(true)
	return s
}

func (s *streamState) enqueue(up *localpb.AgentUp) {
	if up == nil || !s.active.Load() {
		return
	}
	select {
	case s.sendCh <- up:
	case <-s.ctx.Done():
	}
}

func (s *streamState) reportDelivery(rep *localpb.DeliveryReport) {
	s.enqueue(&localpb.AgentUp{Event: &localpb.AgentUp_DeliveryReport{DeliveryReport: rep}})
}

func (s *streamState) flush() {
	close(s.flushReq)
	select {
	case <-s.flushed:
	case <-s.writerStopped:
	}
}

func readStream(s *streamState, stream localpb.Local_RegisterAgentClient) {
	for {
		down, err := stream.Recv()
		if err != nil {
			select {
			case s.events <- streamEvent{err: err}:
			case <-s.ctx.Done():
			}
			return
		}
		select {
		case s.events <- streamEvent{ev: down}:
		case <-s.ctx.Done():
			return
		}
	}
}

func writeStream(s *streamState, stream localpb.Local_RegisterAgentClient) {
	defer close(s.writerStopped)
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.flushReq:
			for {
				select {
				case up := <-s.sendCh:
					if err := stream.Send(up); err != nil {
						s.signalWriterError(err)
						return
					}
				default:
					_ = stream.CloseSend()
					close(s.flushed)
					return
				}
			}
		case up := <-s.sendCh:
			if err := stream.Send(up); err != nil {
				s.signalWriterError(err)
				return
			}
		}
	}
}

func (s *streamState) signalWriterError(err error) {
	select {
	case s.writerErr <- err:
	default:
	}
}
