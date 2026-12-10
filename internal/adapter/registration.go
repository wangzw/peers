package adapter

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/envelope"
	"github.com/wangzw/peers/internal/localclient"
)

const (
	registrationBackoffInitial = 250 * time.Millisecond
	registrationBackoffMax     = 5 * time.Second

	notRegisteredMessage = "the agent is not registered with the Broker"
)

// Statement is what an adapter states when it registers an agent.
type Statement struct {
	// Name is the agent's name; envelope.CheckName must accept it.
	Name string
	// StableID is the stable identifier string; the Broker derives the agent
	// identity from it.
	StableID string
	// InboxSocketPath is the inbox socket the agent receives on, empty for the
	// plain form.
	InboxSocketPath string
	// Status is the status to report at registration; nil reports none.
	Status *localpb.AgentStatus
}

// Handler receives one registration's deliveries and state changes.
type Handler interface {
	// Deliver hands one message on; ctx ends at the delivery's time limit.
	Deliver(ctx context.Context, d Delivery) Outcome
	// State is called whenever the registration's state changes.
	State(s State)
}

// Options configures one registration handle.
type Options struct {
	// Topics is the topic memory to restore on the first completion.
	Topics []Topic
	// OnComplete runs after each completion's restoring round has taken its
	// topics and been started.
	OnComplete func(ctx context.Context, r *Registration, first bool, autoJoin bool)
	// OnMembership receives a copy of the topic memory after each change.
	OnMembership func(topics []Topic)
	// OnDropped receives the name of a topic restoration removed on a definite
	// refusal, with the Broker's error, before OnMembership reports the removal.
	// Like OnMembership it runs under the topic-operation lock, so it must not
	// call Join, JoinIf, Leave or LeaveJoined on the same handle.
	OnDropped func(name string, err error)
}

// Registration is one agent's registration handle. It keeps the agent
// registered with the Broker over a stream, reopening the stream with backoff
// after a loss.
type Registration struct {
	client *Client
	st     Statement
	h      Handler
	opts   Options
	log    *slog.Logger
	memory *topicMemory

	stop       context.Context
	stopCancel context.CancelFunc

	core      sync.WaitGroup
	work      sync.WaitGroup
	closeOnce sync.Once

	stateCh chan State
	retryCh chan struct{}

	// onCompleteDone is closed when the latest OnComplete call returned; only
	// the run goroutine reads and writes it.
	onCompleteDone chan struct{}

	// beforeRefuseState, when set, runs between the renamed check and storing
	// the refused state; tests use it to interleave a ReportName. It is nil in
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
	// dispatchers holds every stream's dispatcher, including those of streams
	// that were lost, so Close waits for the deliveries still running on them.
	// An ended stream's dispatcher is retired in a work goroutine that waits for
	// its deliveries to report, and Close waits for that goroutine.
	dispatchers []*dispatcher
}

// Open starts a registration handle and returns it without waiting for the
// Broker. The handle's first State call is Connecting.
func (c *Client) Open(st Statement, h Handler, opts Options) *Registration {
	stop, cancel := context.WithCancel(context.Background())
	r := &Registration{
		client:     c,
		st:         st,
		h:          h,
		opts:       opts,
		log:        c.log,
		memory:     newTopicMemory(opts.Topics, opts.OnMembership, opts.OnDropped, c.log),
		stop:       stop,
		stopCancel: cancel,
		stateCh:    make(chan State),
		retryCh:    make(chan struct{}, 1),
		name:       st.Name,
		status:     cloneStatus(st.Status),
	}
	r.core.Add(2)
	go r.stateLoop()
	go r.run()
	return r
}

// AgentID returns the agent ID and true only while the handle is registered.
func (r *Registration) AgentID() (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state.Phase != Registered {
		return "", false
	}
	return r.state.AgentID, true
}

// Local returns the local interface client of the connection the handle's
// current stream runs on, or nil while no stream is open.
func (r *Registration) Local() localpb.LocalClient {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.local
}

// ReportName makes name the handle's name for every later registration.
// A name CheckName refuses is returned as *envelope.NameError and nothing is
// sent.
func (r *Registration) ReportName(name string) error {
	if err := envelope.CheckName(name); err != nil {
		return err
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.name = name
	phase := r.state.Phase
	stream := r.stream
	refused := r.refusedName
	r.mu.Unlock()

	switch phase {
	case Registered:
		if stream != nil {
			stream.enqueue(nameReportUp(name))
		}
	case Refused:
		if name != refused {
			select {
			case r.retryCh <- struct{}{}:
			default:
			}
		}
	}
	return nil
}

// ReportStatus makes s the handle's status for every later registration and
// reports it while registered. It never leaves Refused.
func (r *Registration) ReportStatus(s localpb.AgentStatus) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.status = cloneStatus(&s)
	phase := r.state.Phase
	stream := r.stream
	status := cloneStatus(&s)
	r.mu.Unlock()

	if phase == Registered && stream != nil {
		stream.enqueue(statusReportUp(status))
	}
	return nil
}

// Join joins one topic at the Broker and remembers it once the Broker accepts
// the join.
func (r *Registration) Join(ctx context.Context, name string, public bool, description string) ([]string, error) {
	agentID, local, ok := r.registered()
	if !ok {
		return nil, notRegisteredError()
	}
	return r.memory.join(ctx, local, agentID, name, public, description)
}

// JoinIf joins one topic like Join, but first consults cond inside the
// topic-operation critical section that also orders Join, Leave and the
// restoring round. When cond returns false the join is skipped: no Broker call
// is made, the memory is unchanged, and it returns false with a nil error. cond
// must not call back into the adapter and must not block.
func (r *Registration) JoinIf(ctx context.Context, name string, public bool, description string, cond func() bool) (bool, error) {
	agentID, local, ok := r.registered()
	if !ok {
		return false, notRegisteredError()
	}
	_, joined, err := r.memory.joinIf(ctx, local, agentID, name, public, description, cond)
	return joined, err
}

// Leave leaves one topic at the Broker and forgets it once the Broker accepts
// the leave.
func (r *Registration) Leave(ctx context.Context, name string) ([]string, error) {
	agentID, local, ok := r.registered()
	if !ok {
		return nil, notRegisteredError()
	}
	return r.memory.leave(ctx, local, agentID, name)
}

// LeaveJoined leaves each of names this registration is currently in, in one
// topic-operation critical section, so a join still settling is seen before a
// name is judged absent. It returns the Broker's topic list after the leaves;
// when there is nothing to leave it makes no Broker call and returns the
// registration's in-memory topic names, sorted. A name the memory does not hold
// is skipped. It returns not_registered when the registration has not completed;
// a Broker refusal is returned unchanged, with the leaves made before it kept.
func (r *Registration) LeaveJoined(ctx context.Context, names []string) ([]string, error) {
	agentID, local, ok := r.registered()
	if !ok {
		return nil, notRegisteredError()
	}
	return r.memory.leaveJoined(ctx, local, agentID, names)
}

// Close ends the registration: it stops new handler calls, reports the
// deliveries already dispatched, ends the stream and returns once the handle's
// goroutines have ended. It is idempotent and safe for concurrent use.
func (r *Registration) Close() {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		for _, d := range r.dispatchers {
			d.markClosing()
		}
		r.mu.Unlock()
		r.stopCancel()
	})
	r.core.Wait()
	r.work.Wait()

	r.mu.Lock()
	dispatchers := r.dispatchers
	r.dispatchers = nil
	r.mu.Unlock()
	for _, d := range dispatchers {
		d.close()
	}

	r.mu.Lock()
	r.state = State{}
	r.hasState = false
	r.mu.Unlock()
}

func (r *Registration) currentName() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.name
}

func (r *Registration) registered() (string, localpb.LocalClient, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state.Phase != Registered || r.local == nil {
		return "", nil, false
	}
	return r.state.AgentID, r.local, true
}

func (r *Registration) stateLoop() {
	defer r.core.Done()
	var last State
	have := false
	for {
		select {
		case s := <-r.stateCh:
			if have && stateEqual(last, s) {
				continue
			}
			last, have = s, true
			r.h.State(s)
		case <-r.stop.Done():
			return
		}
	}
}

func (r *Registration) setState(s State) {
	r.mu.Lock()
	if r.hasState && stateEqual(r.state, s) {
		r.mu.Unlock()
		return
	}
	r.state = s
	r.hasState = true
	r.mu.Unlock()

	select {
	case r.stateCh <- s:
	case <-r.stop.Done():
	}
}

func (r *Registration) run() {
	defer r.core.Done()
	r.setState(State{Phase: Connecting})

	backoff := time.Duration(0)
	skipWait := true
	for {
		if r.stop.Err() != nil {
			return
		}
		if !skipWait {
			d := nextRegistrationBackoff(backoff)
			if !r.client.waitFor(r.stop, d) {
				return
			}
			backoff = d
		}
		skipWait = false

		cc, err := r.client.acquire(r.stop)
		if err != nil {
			if r.stop.Err() != nil {
				return
			}
			r.reportConnectFailure(err)
			continue
		}

		res := r.serveStream(cc)
		if res.completed {
			backoff = 0
		}
		switch res.kind {
		case resClosed:
			return
		case resRefused:
			if r.setRefusedOrRenamed(res.detail) {
				// The name changed while the attempt was in flight; retry at
				// once with it instead of waiting in Refused.
				r.setState(State{Phase: Connecting})
				skipWait = true
				continue
			}
			if !r.waitForRename() {
				return
			}
			r.setState(State{Phase: Connecting})
			skipWait = true
		case resConnectingRefusal:
			r.setState(State{Phase: Connecting, Refusal: res.detail})
		case resConnectingUnavailable:
			r.setState(State{Phase: Connecting, Unavailable: res.unavail})
		}
	}
}

func (r *Registration) reportConnectFailure(err error) {
	var u *localclient.Unavailable
	if !errors.As(err, &u) {
		u = &localclient.Unavailable{Phase: localclient.PhaseUnavailable, Detail: err.Error()}
	}
	r.setState(State{Phase: Connecting, Unavailable: u})
	if u.Phase == localclient.PhaseVersionMismatch {
		r.client.waitMismatch(r.stop)
	}
}

// setRefusedOrRenamed records the refused state and reports whether the
// handle's name changed while the attempt was in flight. The comparison and the
// state change share one critical section, so a ReportName cannot fall between
// them and go unnoticed. When beforeRefuseState is set, the seam opens that
// window on purpose and the comparison is repeated after it, so a name reported
// there is still seen.
func (r *Registration) setRefusedOrRenamed(detail *localpb.ErrorDetail) bool {
	r.mu.Lock()
	if r.name != r.refusedName {
		r.mu.Unlock()
		return true
	}
	s := State{Phase: Refused, Refusal: detail}
	same := r.hasState && stateEqual(r.state, s)
	if hook := r.beforeRefuseState; hook != nil {
		r.mu.Unlock()
		hook()
		r.mu.Lock()
		if r.name != r.refusedName {
			r.mu.Unlock()
			return true
		}
		same = r.hasState && stateEqual(r.state, s)
	}
	if !same {
		r.state = s
		r.hasState = true
	}
	r.mu.Unlock()
	if same {
		return false
	}

	select {
	case r.stateCh <- s:
	case <-r.stop.Done():
	}
	return false
}

func (r *Registration) waitForRename() bool {
	for {
		select {
		case <-r.retryCh:
			r.mu.Lock()
			name, refused := r.name, r.refusedName
			r.mu.Unlock()
			if name != refused {
				return true
			}
		case <-r.stop.Done():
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
	unavail   *localclient.Unavailable
	completed bool
}

// serveStream opens one stream and serves it until it ends or the handle
// closes; it releases the connection before returning.
func (r *Registration) serveStream(cc *clientConn) streamResult {
	sctx, scancel := context.WithCancel(context.Background())

	stream, err := cc.conn.Client.RegisterAgent(sctx)
	if err != nil {
		scancel()
		return r.finishStream(err, cc, false, r.currentName())
	}

	r.mu.Lock()
	name := r.name
	status := cloneStatus(r.status)
	r.mu.Unlock()

	s := newStreamState(sctx, scancel, cc.conn.Client, name, status)
	first := &localpb.AgentUp{Event: &localpb.AgentUp_Registration{Registration: &localpb.Registration{
		Name:            name,
		StableId:        r.st.StableID,
		InboxSocketPath: r.st.InboxSocketPath,
		Status:          status,
	}}}
	if err := stream.Send(first); err != nil {
		scancel()
		return r.finishStream(err, cc, false, name)
	}

	r.mu.Lock()
	r.stream = s
	r.local = cc.conn.Client
	r.mu.Unlock()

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

	d := newDispatcher(
		func(ctx context.Context, dl Delivery) Outcome { return r.h.Deliver(ctx, dl) },
		s.reportDelivery,
		r.log,
	)
	r.addDispatcher(d)

	completed := false
	var completion *completionState
	closed := false
	var endErr error

loop:
	for {
		select {
		case <-r.stop.Done():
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
				r.handleComplete(s, evt.RegistrationComplete, &completed, &completion)
			case *localpb.AgentDown_NotRegistered:
				if completion != nil {
					completion.cancel()
					completion = nil
				}
				r.setState(State{Phase: Waiting, Problem: evt.NotRegistered})
			case *localpb.AgentDown_AgentChanged:
				r.handleChanged(evt.AgentChanged)
			case *localpb.AgentDown_Delivery:
				if evt.Delivery != nil {
					if r.stop.Err() != nil {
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
		r.shutdownStream(s, d)
	}
	s.active.Store(false)
	r.clearStream(s)
	scancel()
	wg.Wait()
	r.work.Add(1)
	go func() {
		defer r.work.Done()
		r.retireDispatcher(d)
	}()

	if closed {
		r.client.release(cc, false)
		return streamResult{kind: resClosed}
	}
	return r.finishStream(endErr, cc, completed, name)
}

func (r *Registration) shutdownStream(s *streamState, d *dispatcher) {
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
			r.dispatchDelivery(d, ev)
		case err := <-s.writerErr:
			r.log.Debug("adapter: the stream writer failed while the registration was closing", "error", err)
		case <-done:
			for {
				select {
				case ev := <-s.events:
					r.dispatchDelivery(d, ev)
				default:
					s.flush()
					return
				}
			}
		}
	}
}

func (r *Registration) dispatchDelivery(d *dispatcher, ev streamEvent) {
	if ev.ev == nil {
		return
	}
	if dl := ev.ev.GetDelivery(); dl != nil {
		d.dispatch(dl)
	}
}

// addDispatcher records a stream's dispatcher on the handle. A handle that is
// already closed marks the dispatcher closing at once, so no delivery it has
// queued can reach the handler after Close began.
func (r *Registration) addDispatcher(d *dispatcher) {
	r.mu.Lock()
	r.dispatchers = append(r.dispatchers, d)
	if r.closed {
		d.markClosing()
	}
	r.mu.Unlock()
}

// retireDispatcher waits for d's in-flight deliveries to report and then drops
// it from the handle's list, so a handle serving many streams does not keep one
// dispatcher per stream it has ever served.
func (r *Registration) retireDispatcher(d *dispatcher) {
	d.close()
	r.mu.Lock()
	for i, other := range r.dispatchers {
		if other == d {
			r.dispatchers = append(r.dispatchers[:i], r.dispatchers[i+1:]...)
			break
		}
	}
	r.mu.Unlock()
}

func (r *Registration) handleComplete(s *streamState, ev *localpb.RegistrationComplete, completed *bool, completion **completionState) {
	if *completion != nil {
		(*completion).cancel()
	}
	ctx, cancel := context.WithCancel(s.ctx)
	*completion = &completionState{cancel: cancel}
	*completed = true

	r.mu.Lock()
	r.completions++
	first := r.completions == 1
	name := r.name
	status := cloneStatus(r.status)
	r.mu.Unlock()

	agentID := ev.GetAgentId()
	address := ev.GetAgentAddress()
	autoJoin := ev.GetAutoJoin()
	r.setState(State{Phase: Registered, AgentID: agentID, Address: address, AutoJoin: autoJoin})

	// Snapshot the topics before OnComplete runs: a topic it joins belongs to
	// no restoring round, so the round cannot rejoin it.
	pending := topicNames(r.memory.list())
	r.work.Add(1)
	go func() {
		defer r.work.Done()
		r.memory.restore(ctx, s.client, agentID, pending)
	}()
	r.startOnComplete(ctx, first, autoJoin)

	if name != s.name {
		s.enqueue(nameReportUp(name))
	}
	if !statusEqual(status, s.status) {
		s.enqueue(statusReportUp(status))
	}
}

// startOnComplete runs Options.OnComplete for one completion once the previous
// call has returned, so two calls for a handle never overlap.
func (r *Registration) startOnComplete(ctx context.Context, first, autoJoin bool) {
	prev := r.onCompleteDone
	done := make(chan struct{})
	r.onCompleteDone = done

	if r.opts.OnComplete == nil {
		close(done)
		return
	}

	r.work.Add(1)
	go func() {
		defer r.work.Done()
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
		r.opts.OnComplete(ctx, r, first, autoJoin)
	}()
}

func (r *Registration) handleChanged(ev *localpb.AgentChangedEvent) {
	if ev == nil {
		return
	}
	r.mu.Lock()
	s := r.state
	r.mu.Unlock()
	if s.Phase != Registered {
		return
	}
	s.Address = ev.GetAgentAddress()
	r.setState(s)
}

func (r *Registration) clearStream(s *streamState) {
	r.mu.Lock()
	if r.stream == s {
		r.stream = nil
		r.local = nil
	}
	r.mu.Unlock()
}

func (r *Registration) finishStream(err error, cc *clientConn, completed bool, streamName string) streamResult {
	if detail := streamErrorDetail(err); detail != nil {
		switch detail.GetCode() {
		case localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED:
			r.client.release(cc, false)
			r.mu.Lock()
			r.refusedName = streamName
			r.mu.Unlock()
			return streamResult{kind: resRefused, detail: detail, completed: completed}
		default:
			r.client.release(cc, false)
			return streamResult{kind: resConnectingRefusal, detail: detail, completed: completed}
		}
	}

	if st, ok := status.FromError(err); ok && st != nil && st.Code() == codes.Unimplemented {
		r.client.release(cc, false)
		return streamResult{kind: resConnectingRefusal, detail: versionMismatchDetail(), completed: completed}
	}

	u := r.client.lost(r.stop)
	r.client.release(cc, true)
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

func notRegisteredError() error {
	st := status.New(codes.FailedPrecondition, notRegisteredMessage)
	detailed, err := st.WithDetails(&localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
		Message: notRegisteredMessage,
	})
	if err != nil {
		return st.Err()
	}
	return detailed.Err()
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

type streamState struct {
	ctx    context.Context
	cancel context.CancelFunc
	client localpb.LocalClient
	name   string
	status *localpb.AgentStatus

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
