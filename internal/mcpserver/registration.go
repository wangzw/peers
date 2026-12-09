package mcpserver

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/envelope"
	"github.com/wangzw/peers/internal/localclient"
)

const (
	// defaultTopicBackoffInitial is the first wait before retrying a default
	// topic the Broker refused for quota; the Broker's topic rate limiter
	// refills one token every 250ms.
	defaultTopicBackoffInitial = 250 * time.Millisecond
	// defaultTopicBackoffMax caps the wait between retries.
	defaultTopicBackoffMax = 30 * time.Second

	registrationNotRegisteredMessage = "the agent is not registered with the Broker"
)

// registrationController holds the session's one registration and keeps it in
// step with the session's own registry record. Every watch event's runtime call
// is made before the next event is handled, because the watch serializes
// onEvent.
type registrationController struct {
	log      *slog.Logger
	client   *adapter.Client
	st       *statusStore
	topics   *sessionTopicList
	onDemand *onDemandConn
	spec     agentTypeSpec
	env      typeEnv
	// wait pauses between retries of a default topic refused for quota; nil
	// sleeps on a real timer.
	wait func(ctx context.Context, d time.Duration) error

	mu              sync.Mutex
	source          identitySource
	reg             *adapter.Registration
	opening         bool
	regName         string
	regStatus       localpb.AgentStatus
	membership      []adapter.Topic
	pending         []string
	defaultsSettled bool
	// notice is I18's pending receiver notice: the middleware that appends the
	// update hint appends it once to this registration's next tool result.
	notice string
	// userSettled holds every topic the user joined or left through a tool. A
	// topic in this set is never recorded as a default again, so no default join
	// adds it back or replaces the declaration the user gave.
	userSettled map[string]bool
	ended       bool
	stopped     bool
	// stopCtx ends the Broker calls the controller owns, such as joining a
	// default topic recorded before its handle was attached.
	stopCtx    context.Context
	stopCancel context.CancelFunc
	// pendingWG tracks the goroutines joining defaults recorded before their
	// handle was attached, so a Broker call does not outlive stop.
	pendingWG sync.WaitGroup
	// beforePendingEnded, when set, runs in joinPending after a default topic's
	// join ended without success and before joinPending returns; tests use it to
	// interleave a completion with the attach goroutine. It is nil in production.
	beforePendingEnded func()
	// beforePendingJoin, when set, runs in joinDefault after the topic is found
	// still pending and before the adapter's conditional join; tests use it to
	// hold a join between that check and the adapter's topic-operation lock. It
	// is nil in production.
	beforePendingJoin func()
	// beforePendingForget, when set, runs in joinPending after a default topic's
	// join returned joined or dropped and before the topic leaves the pending
	// list; tests use it to hold a join between the adapter's lock and that
	// removal. It is nil in production.
	beforePendingForget func()
}

// begin prepares the controller to start an identity source: it creates the
// context that owns the Broker calls the source may start.
func (c *registrationController) begin() {
	c.mu.Lock()
	c.stopCtx, c.stopCancel = context.WithCancel(context.Background())
	c.mu.Unlock()
}

// setSource records the identity source the controller stops and rereads.
func (c *registrationController) setSource(source identitySource) {
	c.mu.Lock()
	c.source = source
	c.mu.Unlock()
}

// awaitRegistration waits until the registration attempt has an outcome, at
// most max, inside the call's own context; preflight then reports that state.
func (c *registrationController) awaitRegistration(ctx context.Context, max time.Duration) {
	c.st.wait(ctx, max, func(st Status) bool {
		return st.Phase != PhaseStarting
	})
}

// notify raises I18's receiver notice: the middleware that appends the update
// hint shows it once in this registration's next tool result. A later notify
// replaces a notice not yet shown, and another refusal after a shown notice
// raises it again.
func (c *registrationController) notify(text string) {
	c.mu.Lock()
	c.notice = text
	c.mu.Unlock()
}

// takeNotice returns the pending receiver notice and clears it, so the notice is
// appended to one tool result only.
func (c *registrationController) takeNotice() (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	text := c.notice
	c.notice = ""
	return text, text != ""
}

// noticeSetter is a delivery writer that can raise a receiver notice on its
// registration, as the synthetic writer does for a 401's remedy.
type noticeSetter interface {
	setNotice(func(string))
}

// connectNotice connects a writer that can raise a receiver notice to this
// controller, so a refusal reaches the registration's next tool result.
func (c *registrationController) connectNotice(writer deliveryWriter) {
	if setter, ok := writer.(noticeSetter); ok {
		setter.setNotice(c.notify)
	}
}

// noticeFromCall returns the pending receiver notice of the registration this
// tool call runs under, if any. The call-identity middleware puts that
// registration in the call's context before the update hint runs.
func noticeFromCall(ctx context.Context) (string, bool) {
	access, ok := accessFromCall(ctx)
	if !ok {
		return "", false
	}
	ctrl, ok := access.(*registrationController)
	if !ok {
		return "", false
	}
	return ctrl.takeNotice()
}

// stop ends the identity source, closes the registration and shuts the
// on-demand connection, so no Broker call outlives Run.
func (c *registrationController) stop() {
	c.mu.Lock()
	c.stopped = true
	cancel := c.stopCancel
	c.stopCancel = nil
	source := c.source
	c.source = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if source != nil {
		source.Stop()
	}

	c.mu.Lock()
	reg := c.reg
	c.reg = nil
	c.mu.Unlock()
	if reg != nil {
		reg.Close()
	}
	c.onDemand.close()
	c.pendingWG.Wait()
}

// onIdentityEvent brings the registration in line with the identity source's
// events.
func (c *registrationController) onIdentityEvent(ev identityEvent) {
	switch ev.kind {
	case identityEnded:
		c.endSession(ev.phase)
	case identityUnusable:
		c.mu.Lock()
		ended := c.ended || c.stopped
		c.mu.Unlock()
		if ended {
			return
		}
		c.setUnusable(ev.phase, ev.detail)
	default:
		c.handleIdentity(ev.id)
	}
}

// handleIdentity brings the registration in line with a usable identity: it
// opens the first registration, then reports a rename or a status change. A
// name the runtime refuses ends the registration and enters "name not usable".
func (c *registrationController) handleIdentity(id identity) {
	c.mu.Lock()
	ended := c.ended || c.stopped
	c.mu.Unlock()
	if ended {
		return
	}

	c.mu.Lock()
	reg := c.reg
	regName := c.regName
	regStatus := c.regStatus
	c.mu.Unlock()
	if reg == nil {
		c.openRegistration(id)
		return
	}

	if id.name != regName {
		if err := reg.ReportName(id.name); err != nil {
			var nameErr *envelope.NameError
			if errors.As(err, &nameErr) {
				c.setUnusable(PhaseNameUnusable, nameErr.Rule)
				return
			}
		}
		c.mu.Lock()
		c.regName = id.name
		c.mu.Unlock()
	}
	if status := identityStatus(id); status != regStatus {
		_ = reg.ReportStatus(status)
		c.mu.Lock()
		c.regStatus = status
		c.mu.Unlock()
	}
}

// openRegistration states the identity through the runtime and attaches the
// writer its agent type builds for it.
func (c *registrationController) openRegistration(id identity) {
	c.mu.Lock()
	if c.ended || c.stopped || c.reg != nil {
		c.mu.Unlock()
		return
	}
	c.opening = true
	c.regName = id.name
	c.regStatus = identityStatus(id)
	topics := append([]adapter.Topic(nil), c.membership...)
	c.mu.Unlock()

	c.st.Update(func(st *Status) { *st = Status{Phase: PhaseStarting} })

	var writer deliveryWriter
	if c.spec.newWriter != nil {
		writer = c.spec.newWriter(c.env, id, c.log)
		c.connectNotice(writer)
	}
	statement := adapter.Statement{
		Name:            id.name,
		StableID:        id.stableID,
		InboxSocketPath: id.inboxSocketPath,
		Status:          id.status,
	}
	h := &registrationHandler{writer: writer, ctrl: c}
	reg := c.client.Open(statement, h, adapter.Options{
		Topics:       topics,
		OnComplete:   c.onComplete,
		OnMembership: c.setMembership,
	})
	c.mu.Lock()
	cancelled := c.ended || c.stopped || !c.opening
	c.opening = false
	if cancelled {
		c.mu.Unlock()
		reg.Close()
		return
	}
	c.reg = reg
	// A completion may have arrived before this handle was attached; join the
	// defaults it recorded now. They stay pending until a join succeeds, so a
	// completion that arrives while this join runs still finds them.
	pending := append([]string(nil), c.pending...)
	stopCtx := c.stopCtx
	c.mu.Unlock()

	h.setRegistration(reg)
	if len(pending) > 0 && stopCtx != nil {
		c.pendingWG.Add(1)
		go func() {
			defer c.pendingWG.Done()
			c.joinPending(stopCtx, reg, pending)
		}()
	}
}

// setUnusable closes the registration and enters phase with detail.
func (c *registrationController) setUnusable(phase Phase, detail string) {
	c.closeRegistration()
	c.st.Update(func(st *Status) {
		*st = Status{Phase: phase, Detail: detail}
	})
}

// endSession closes the registration and enters the given end phase.
func (c *registrationController) endSession(phase Phase) {
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return
	}
	c.ended = true
	c.mu.Unlock()
	c.closeRegistration()
	c.st.Update(func(st *Status) {
		*st = Status{Phase: phase}
	})
}

// closeRegistration closes the open registration, if any, and forgets it so the
// next usable name opens a new one.
func (c *registrationController) closeRegistration() {
	c.mu.Lock()
	reg := c.reg
	c.reg = nil
	c.opening = false
	c.mu.Unlock()
	if reg != nil {
		reg.Close()
	}
	// A delivery the registration was running may raise a notice while Close
	// waits for it, so the notice is cleared only after Close returns; a later
	// registration starts without one.
	c.mu.Lock()
	c.notice = ""
	c.mu.Unlock()
}

// setMembership keeps the latest topic membership the runtime reports, so a
// later registration in this process restores it.
func (c *registrationController) setMembership(topics []adapter.Topic) {
	copied := append([]adapter.Topic(nil), topics...)
	c.mu.Lock()
	c.membership = copied
	c.mu.Unlock()
}

// setState publishes one runtime state, ignoring a callback from a registration
// this controller no longer holds.
func (c *registrationController) setState(reg *adapter.Registration, s adapter.State) {
	c.mu.Lock()
	current := c.reg
	c.mu.Unlock()
	if reg == nil {
		// A state before the handle was assigned: only the first Connecting can
		// be shown, and setRegistration replays the rest.
		if s.Phase != adapter.Connecting {
			return
		}
	} else if current != reg {
		return
	}
	c.publishState(reg, s)
}

func (c *registrationController) publishState(reg *adapter.Registration, s adapter.State) {
	if reg == nil {
		c.st.Update(func(st *Status) { *st = Status{Phase: PhaseStarting} })
		return
	}
	switch s.Phase {
	case adapter.Connecting:
		switch {
		case s.Unavailable != nil:
			c.publishUnavailable(s.Unavailable)
		case s.Refusal != nil:
			c.publishRefusal(s.Refusal)
		default:
			c.st.Update(func(st *Status) { *st = Status{Phase: PhaseStarting} })
		}
	case adapter.Waiting:
		c.publishWaiting(reg, s.Problem)
	case adapter.Registered:
		local := reg.Local()
		c.st.Update(func(st *Status) {
			*st = Status{
				Phase:   PhaseConnected,
				Client:  local,
				AgentID: s.AgentID,
				Address: s.Address,
			}
		})
		if local != nil {
			c.onDemand.release()
		}
	case adapter.Refused:
		c.publishRefusal(s.Refusal)
	}
}

func (c *registrationController) publishUnavailable(u *localclient.Unavailable) {
	phase := PhaseUnavailable
	switch u.Phase {
	case localclient.PhaseNoBroker:
		phase = PhaseNoBroker
	case localclient.PhaseVersionMismatch:
		phase = PhaseVersionMismatch
	case localclient.PhaseRejected:
		phase = PhaseBrokerRejected
	case localclient.PhaseEmbeddedFailed:
		phase = PhaseEmbeddedFailed
	}
	c.st.Update(func(st *Status) {
		*st = Status{Phase: phase, Detail: u.Detail, Remedy: u.Remedy}
		if phase == PhaseBrokerRejected {
			st.RejectCode = localpb.ErrorCode_ERROR_CODE_INTERNAL
		}
	})
}

func (c *registrationController) publishRefusal(d *localpb.ErrorDetail) {
	code := localpb.ErrorCode_ERROR_CODE_INTERNAL
	detail := ""
	if d != nil {
		code = d.GetCode()
		detail = d.GetMessage()
	}
	c.st.Update(func(st *Status) {
		*st = Status{Phase: PhaseBrokerRejected, Detail: detail, RejectCode: code}
	})
}

func (c *registrationController) publishWaiting(reg *adapter.Registration, problem *localpb.RegistrationProblem) {
	reason := localpb.NotRegisteredReason_NOT_REGISTERED_REASON_UNSPECIFIED
	detail := ""
	if problem != nil {
		reason = problem.GetReason()
		detail = problem.GetDetail()
	}
	local := reg.Local()
	c.st.Update(func(st *Status) {
		*st = Status{
			Phase:               PhaseConnected,
			Client:              local,
			NotRegistered:       reason,
			NotRegisteredDetail: detail,
		}
	})
	if local != nil {
		c.onDemand.release()
	}
}

// onComplete joins the process's default topics once the Broker's auto-join
// setting and the project file allow it, retrying a quota refusal while the
// completion lasts. A default topic left pending is joined at the next
// completion or when the next handle is attached.
func (c *registrationController) onComplete(ctx context.Context, reg *adapter.Registration, first bool, autoJoin bool) {
	c.mu.Lock()
	ended := c.ended || c.stopped
	current := c.reg
	opening := c.opening
	settled := c.defaultsSettled
	c.mu.Unlock()
	if ended || (current != nil && current != reg) || (current == nil && !opening) {
		return
	}

	if !settled {
		res := c.topics.lookup(ctx)
		if ctx.Err() != nil {
			return
		}
		c.mu.Lock()
		if c.ended || c.stopped || (c.reg != nil && c.reg != reg) {
			c.mu.Unlock()
			return
		}
		if res.Settled {
			c.defaultsSettled = true
		}
		// Record the automatic defaults in the controller, so a handle that is
		// not attached yet joins them at attach and this call's join removes
		// each one only once it succeeds. A topic the user joined or left
		// through a tool is not a default again: recording it would let a
		// default join undo the user's leave or replace the user's declaration.
		c.pending = appendUnique(c.pending, c.keepUnsettledLocked(res.Automatic(autoJoin))...)
		c.mu.Unlock()
	}

	c.mu.Lock()
	if c.ended || c.stopped {
		c.mu.Unlock()
		return
	}
	if c.reg != reg {
		// The handle is not attached yet. The defaults stay pending for
		// openRegistration to join as soon as it attaches the handle.
		c.mu.Unlock()
		return
	}
	pending := append([]string(nil), c.pending...)
	c.mu.Unlock()

	c.joinPending(ctx, reg, pending)
}

// joinPending joins pending default topics through reg, forgetting each one
// once it is joined or dropped. A topic whose join ends before it succeeds
// stays pending for the next completion or the next handle's attach.
func (c *registrationController) joinPending(ctx context.Context, reg *adapter.Registration, pending []string) {
	for _, name := range pending {
		if ctx.Err() != nil {
			return
		}
		switch c.joinDefault(ctx, reg, name) {
		case defaultJoined, defaultDropped:
			if c.beforePendingForget != nil {
				c.beforePendingForget()
			}
			c.forgetPending(name)
		case defaultEnded:
			if c.beforePendingEnded != nil {
				c.beforePendingEnded()
			}
			return
		}
	}
}

type defaultJoinOutcome int

const (
	defaultJoined defaultJoinOutcome = iota
	defaultDropped
	defaultEnded
)

func (c *registrationController) joinDefault(ctx context.Context, reg *adapter.Registration, name string) defaultJoinOutcome {
	backoff := defaultTopicBackoffInitial
	stillPending := func() bool { return c.pendingStillHolds(name) }
	for {
		// A concurrent path may have joined or dropped this topic while this
		// join waited; the adapter repeats the pending check under its
		// topic-operation lock, so a leave cannot slip in before the Broker call.
		if !stillPending() {
			return defaultJoined
		}
		if c.beforePendingJoin != nil {
			c.beforePendingJoin()
		}
		_, err := reg.JoinIf(ctx, name, false, "", stillPending)
		if err == nil {
			return defaultJoined
		}
		if ctx.Err() != nil {
			return defaultEnded
		}
		d := errorDetail(err)
		switch {
		case d == nil:
			return defaultEnded
		case d.GetCode() == localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED:
			if err := c.waitFor(ctx, defaultTopicJitter(backoff)); err != nil {
				return defaultEnded
			}
			backoff = nextDefaultTopicBackoff(backoff)
		case d.GetCode() == localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED:
			return defaultEnded
		default:
			if c.log != nil {
				c.log.Warn("mcpserver: dropping a default topic the Broker refused", "topic", name, "error", err)
			}
			return defaultDropped
		}
	}
}

// pendingStillHolds reports whether name is still a default topic the
// controller owns, so a join that waited may proceed. joinDefault passes it as
// the adapter's join condition, so it also runs under the adapter's
// topic-operation lock, which orders it with a leave and another path's join.
func (c *registrationController) pendingStillHolds(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.pending {
		if p == name {
			return true
		}
	}
	return false
}

// forgetPending removes one default topic from the pending list once it has
// been joined or dropped.
func (c *registrationController) forgetPending(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetPendingLocked(name)
}

// forgetPendingLocked is forgetPending for a caller that holds c.mu.
func (c *registrationController) forgetPendingLocked(name string) {
	for i, p := range c.pending {
		if p == name {
			c.pending = append(c.pending[:i], c.pending[i+1:]...)
			return
		}
	}
}

// settleUserTopicLocked records that the user joined or left name through a
// tool and drops it from the pending defaults. A later completion does not
// record it as a default again, so a default join neither adds it back nor
// replaces the declaration the user gave. The caller holds c.mu.
func (c *registrationController) settleUserTopicLocked(name string) {
	if c.userSettled == nil {
		c.userSettled = make(map[string]bool)
	}
	c.userSettled[name] = true
	c.forgetPendingLocked(name)
}

// keepUnsettledLocked drops from names every topic the user has settled. The
// caller holds c.mu.
func (c *registrationController) keepUnsettledLocked(names []string) []string {
	if len(c.userSettled) == 0 {
		return names
	}
	kept := make([]string, 0, len(names))
	for _, name := range names {
		if !c.userSettled[name] {
			kept = append(kept, name)
		}
	}
	return kept
}

func appendUnique(have []string, add ...string) []string {
	for _, name := range add {
		found := false
		for _, existing := range have {
			if existing == name {
				found = true
				break
			}
		}
		if !found {
			have = append(have, name)
		}
	}
	return have
}

func nextDefaultTopicBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > defaultTopicBackoffMax {
		d = defaultTopicBackoffMax
	}
	return d
}

// defaultTopicJitter scales d by a random factor in [0.5, 1.5) and clamps the
// result to the restore bounds, so sessions refused together do not retry in
// lockstep.
func defaultTopicJitter(d time.Duration) time.Duration {
	jittered := time.Duration(float64(d) * (0.5 + rand.Float64()))
	if jittered > defaultTopicBackoffMax {
		return defaultTopicBackoffMax
	}
	if jittered < defaultTopicBackoffInitial {
		return defaultTopicBackoffInitial
	}
	return jittered
}

func (c *registrationController) waitFor(ctx context.Context, d time.Duration) error {
	if c.wait != nil {
		return c.wait(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *registrationController) Status() Status {
	return c.st.Get()
}

func (c *registrationController) Refresh() {
	c.mu.Lock()
	source := c.source
	c.mu.Unlock()
	if source != nil {
		source.Refresh()
	}
}

func (c *registrationController) Client(ctx context.Context) (localpb.LocalClient, error) {
	c.mu.Lock()
	reg := c.reg
	c.mu.Unlock()
	if reg != nil {
		if local := reg.Local(); local != nil {
			return local, nil
		}
	}
	// While the adapter waits for a mismatched connection to end, report the
	// mismatch from the recorded state instead of opening a connection.
	if st := c.st.Get(); st.Phase == PhaseVersionMismatch {
		return nil, &localclient.Unavailable{
			Phase:  localclient.PhaseVersionMismatch,
			Detail: st.Detail,
			Remedy: st.Remedy,
		}
	}
	return c.onDemand.client(ctx)
}

func (c *registrationController) Join(ctx context.Context, name string, public bool, description string) ([]string, error) {
	c.mu.Lock()
	reg := c.reg
	// The user's join settles the topic before the adapter call, so a default
	// join already in flight or started later sends nothing for it and cannot
	// replace this declaration.
	c.settleUserTopicLocked(name)
	c.mu.Unlock()
	if reg == nil {
		return nil, registrationNotRegisteredError()
	}
	return reg.Join(ctx, name, public, description)
}

func (c *registrationController) Leave(ctx context.Context, name string) ([]string, error) {
	c.mu.Lock()
	reg := c.reg
	// The user's leave settles the topic before the leave reaches the adapter,
	// so a default join already in flight or started later does not add it back,
	// even when the Broker refuses the leave.
	c.settleUserTopicLocked(name)
	c.mu.Unlock()
	if reg == nil {
		return nil, registrationNotRegisteredError()
	}
	return reg.Leave(ctx, name)
}

// registrationHandler is one registration's handler: the writer answers
// deliveries and the controller records state.
type registrationHandler struct {
	writer deliveryWriter
	ctrl   *registrationController

	mu        sync.Mutex
	reg       *adapter.Registration
	state     adapter.State
	haveState bool
}

var _ adapter.Handler = (*registrationHandler)(nil)

func (h *registrationHandler) Deliver(ctx context.Context, d adapter.Delivery) adapter.Outcome {
	return h.writer.Write(ctx, d)
}

func (h *registrationHandler) State(s adapter.State) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.state = s
	h.haveState = true
	h.ctrl.setState(h.reg, s)
}

// setRegistration attaches the handle and replays the last state, so a state
// delivered before Open returned is not lost. The state is recorded and
// published under the same lock, so the replay cannot publish a state older
// than one State already delivered.
func (h *registrationHandler) setRegistration(reg *adapter.Registration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reg = reg
	if h.haveState {
		h.ctrl.setState(reg, h.state)
	}
}

// onDemandConn is the Broker connection a tool that needs no agent identity
// uses while no registration stream is open. It is kept until a registration
// stream opens or the process stops.
type onDemandConn struct {
	connector *localclient.Connector

	mu         sync.Mutex
	conn       *localclient.Conn
	connecting chan struct{} // closed when the dialing caller finishes
	inflight   int
	closing    bool
	shutdown   bool
}

// errOnDemandClosed reports a request that outlived the connection it was
// given: the connection was released after the borrow and before the call.
var errOnDemandClosed = status.Error(codes.Unavailable, "the on-demand Broker connection was closed")

// client returns the connection, dialing it outside the lock. A caller that
// finds another caller dialing waits on that dial or on its own context, so a
// Connect still waiting for Hello cannot hold a later caller past its deadline.
// A call takes its borrow in begin, so a connection borrowed and never called
// does not keep release from closing it.
func (o *onDemandConn) client(ctx context.Context) (localpb.LocalClient, error) {
	for {
		o.mu.Lock()
		if o.shutdown {
			o.mu.Unlock()
			return nil, errors.New("the MCP server is stopping")
		}
		if o.conn != nil {
			conn := o.conn
			o.closing = false
			o.mu.Unlock()
			return &onDemandClient{LocalClient: conn.Client, o: o, conn: conn}, nil
		}
		if dialing := o.connecting; dialing != nil {
			o.mu.Unlock()
			select {
			case <-dialing:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		done := make(chan struct{})
		o.connecting = done
		o.mu.Unlock()

		conn, err := o.connector.Connect(ctx)

		o.mu.Lock()
		o.connecting = nil
		close(done)
		if err != nil {
			o.mu.Unlock()
			return nil, err
		}
		if o.shutdown {
			o.mu.Unlock()
			_ = conn.CC.Close()
			return nil, errors.New("the MCP server is stopping")
		}
		o.conn = conn
		o.mu.Unlock()
		return &onDemandClient{LocalClient: conn.Client, o: o, conn: conn}, nil
	}
}

// release closes the on-demand connection but allows opening it again later.
// A request in flight keeps it open until that request finishes.
func (o *onDemandConn) release() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.closing = true
	o.closeIfIdleLocked()
}

func (o *onDemandConn) close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.shutdown = true
	if o.conn != nil {
		_ = o.conn.CC.Close()
		o.conn = nil
	}
}

func (o *onDemandConn) closeIfIdleLocked() {
	if o.conn == nil || o.inflight > 0 {
		return
	}
	if o.closing {
		_ = o.conn.CC.Close()
		o.conn = nil
		o.closing = false
	}
}

// onDemandClient is one request's view of the on-demand connection. A call
// holds a borrow from begin until end, so a release cannot close the
// connection under the call.
type onDemandClient struct {
	localpb.LocalClient
	o    *onDemandConn
	conn *localclient.Conn
}

func (c *onDemandClient) begin() bool {
	c.o.mu.Lock()
	defer c.o.mu.Unlock()
	if c.o.conn != c.conn {
		return false
	}
	c.o.inflight++
	return true
}

func (c *onDemandClient) end() {
	c.o.mu.Lock()
	defer c.o.mu.Unlock()
	c.o.inflight--
	c.o.closeIfIdleLocked()
}

func (c *onDemandClient) GetConfig(ctx context.Context, in *localpb.GetConfigRequest, opts ...grpc.CallOption) (*localpb.GetConfigResponse, error) {
	if !c.begin() {
		return nil, errOnDemandClosed
	}
	defer c.end()
	return c.LocalClient.GetConfig(ctx, in, opts...)
}

func (c *onDemandClient) SetConfig(ctx context.Context, in *localpb.SetConfigRequest, opts ...grpc.CallOption) (*localpb.SetConfigResponse, error) {
	if !c.begin() {
		return nil, errOnDemandClosed
	}
	defer c.end()
	return c.LocalClient.SetConfig(ctx, in, opts...)
}

func (c *onDemandClient) ListBrokers(ctx context.Context, in *localpb.ListBrokersRequest, opts ...grpc.CallOption) (*localpb.ListBrokersResponse, error) {
	if !c.begin() {
		return nil, errOnDemandClosed
	}
	defer c.end()
	return c.LocalClient.ListBrokers(ctx, in, opts...)
}

func (c *onDemandClient) Connect(ctx context.Context, in *localpb.ConnectRequest, opts ...grpc.CallOption) (*localpb.ConnectResponse, error) {
	if !c.begin() {
		return nil, errOnDemandClosed
	}
	defer c.end()
	return c.LocalClient.Connect(ctx, in, opts...)
}

func (c *onDemandClient) Disconnect(ctx context.Context, in *localpb.DisconnectRequest, opts ...grpc.CallOption) (*localpb.DisconnectResponse, error) {
	if !c.begin() {
		return nil, errOnDemandClosed
	}
	defer c.end()
	return c.LocalClient.Disconnect(ctx, in, opts...)
}

func (c *onDemandClient) CreatePairingKey(ctx context.Context, in *localpb.CreatePairingKeyRequest, opts ...grpc.CallOption) (*localpb.CreatePairingKeyResponse, error) {
	if !c.begin() {
		return nil, errOnDemandClosed
	}
	defer c.end()
	return c.LocalClient.CreatePairingKey(ctx, in, opts...)
}

func (c *onDemandClient) UpdateStatus(ctx context.Context, in *localpb.UpdateStatusRequest, opts ...grpc.CallOption) (*localpb.UpdateStatusResponse, error) {
	if !c.begin() {
		return nil, errOnDemandClosed
	}
	defer c.end()
	return c.LocalClient.UpdateStatus(ctx, in, opts...)
}

func registrationNotRegisteredError() error {
	st := status.New(codes.FailedPrecondition, registrationNotRegisteredMessage)
	detailed, err := st.WithDetails(&localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
		Message: registrationNotRegisteredMessage,
	})
	if err != nil {
		return st.Err()
	}
	return detailed.Err()
}
