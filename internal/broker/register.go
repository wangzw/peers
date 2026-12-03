package broker

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/wangzw/peers/internal/broker/helper"
	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/inbox"
)

// registrationWait is how long a waiting registration stays silent before it
// reports why it has not completed.
const registrationWait = 10 * time.Second

// attemptReadHook, when set by a test, runs inside attempt after it reads retry
// and before it releases attemptMu; production leaves it nil.
var attemptReadHook atomic.Pointer[func(c *regConn)]

// attemptBusyHook, when set by a test, runs when attempt finds attemptMu held
// after recording the retry request; production leaves it nil.
var attemptBusyHook atomic.Pointer[func(c *regConn)]

// Register serves one registration stream. The first frame identifies the
// caller's inbox socket and configuration directory; later upstream frames are
// ignored. The stream stays open while registration waits, and afterwards it
// carries address changes until the connection ends.
func (b *Broker) Register(stream localpb.Local_RegisterServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	ctx := stream.Context()
	caller, ok := CallerFrom(ctx)
	if !ok {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"no caller identified on this connection"))
	}
	// Look the account up once, outside Broker.mu, for the agent limit and the
	// name ownership table's per-account limit. A failed lookup is not an
	// unknown account, so refuse instead of counting it in a shared bucket.
	accountKey, err := accountKeyFor(caller.UID)
	if err != nil {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"cannot register: looking up account %d: %v", caller.UID, err))
	}
	backend, release, err := b.deps.Sessions.Acquire(ctx, caller.UID)
	if err != nil {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"no session backend for account %d: %v", caller.UID, err))
	}

	c := &regConn{
		caller:     caller,
		accountKey: accountKey,
		rawPath:    first.GetInboxSocketPath(),
		configDir:  first.GetClaudeConfigDir(),
		backend:    backend,
		release:    release,
		out:        newEventQueue(),
		refused:    make(chan struct{}),
	}

	// sendCtx stops the sender when this handler ends the stream on overflow; a
	// Send already in the transport returns when gRPC ends the RPC, so the
	// overflow path must not wait for the sender.
	sendCtx, cancelSend := context.WithCancel(ctx)
	defer cancelSend()

	senderDone := make(chan struct{})
	go func() {
		defer close(senderDone)
		for {
			resp, ok := c.out.pop()
			if !ok {
				return
			}
			if sendCtx.Err() != nil {
				return
			}
			if err := stream.Send(resp); err != nil {
				return
			}
		}
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, err := stream.Recv(); err != nil {
				return
			}
		}
	}()

	b.beginRegistration(c)

	select {
	case <-done:
	case <-ctx.Done():
	case <-c.out.stopped:
	case <-c.refused:
	}

	b.dropConn(c)
	c.out.close()
	b.mu.Lock()
	refusal := c.refusal
	b.mu.Unlock()
	if refusal != nil {
		// Return without waiting for a sender blocked in a Send the client is
		// not reading.
		cancelSend()
		if release != nil {
			release()
		}
		return toStatus(refusal)
	}
	if c.out.overflowInfo() {
		// The backlog reached its limit: end the stream so the client can
		// register again, and return without waiting for a sender blocked in a
		// Send the client is not reading.
		cancelSend()
		if release != nil {
			release()
		}
		// c.id names this connection even when the refused event names no agent,
		// so the warning says which registration overflowed.
		b.log.Warn(EvRegisterEventsOverflow, "uid", c.caller.UID, "agent", shortID(c.id))
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			"cannot send registration events: more than %d are waiting to be read", registrationEventLimit))
	}
	<-senderDone
	if release != nil {
		release()
	}
	return nil
}

func (b *Broker) beginRegistration(c *regConn) {
	if c.rawPath == "" {
		b.mu.Lock()
		b.waiting[c] = struct{}{}
		c.waitReason = localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SOCKET_PATH_MISSING
		c.attempted = true
		c.reported = true
		c.out.push(notRegisteredResponse(c.waitReason, ""))
		b.mu.Unlock()
		return
	}

	id, socketPath, err := AgentIDFor(c.rawPath)
	if err != nil {
		// A path that can never name a record waits like a missing record and
		// needs neither a watch nor a registry lookup.
		b.mu.Lock()
		b.waiting[c] = struct{}{}
		c.waitReason = localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SESSION_RECORD_NOT_FOUND
		c.attempted = true
		c.waitTimer = b.deps.Clock.AfterFunc(registrationWait, func() { b.reportWaiting(c) })
		b.mu.Unlock()
		return
	}

	c.id = id
	c.socketPath = socketPath

	b.mu.Lock()
	// Take the watch before the connection becomes visible to the event loop so
	// a registry change cannot slip in between.
	if key, ok := b.acquireWatchLocked(c.caller.UID, c.configDir, c.backend); ok {
		c.watchDir = key
		c.watching = true
	}
	b.waiting[c] = struct{}{}
	c.waitTimer = b.deps.Clock.AfterFunc(registrationWait, func() { b.reportWaiting(c) })
	b.mu.Unlock()

	b.attempt(c)
}

// attempt runs a full check of a waiting connection, serialized by
// c.attemptMu. A caller that finds an attempt running records a retry instead of
// waiting, so a registry event does not stall behind a record read. The request
// is recorded before the lock is tried and checked again after the unlock, so a
// request made at any point is seen by its run and never dropped.
func (b *Broker) attempt(c *regConn) {
	c.retry.Store(true)
	for {
		if !c.attemptMu.TryLock() {
			if hook := attemptBusyHook.Load(); hook != nil {
				(*hook)(c)
			}
			return
		}
		c.retry.Store(false)
		a, attached := b.tryComplete(c)
		retry := c.retry.Load()
		if hook := attemptReadHook.Load(); hook != nil {
			(*hook)(c)
		}
		if attached && retry && a != nil {
			// A registry event arrived between the record read and the
			// attachment; the agent is in the table now, so reread it and apply
			// the change.
			b.mu.Lock()
			refresh := b.refreshOne
			b.mu.Unlock()
			refresh(a)
		}
		c.attemptMu.Unlock()
		// Run again when a request arrived while the lock was held; the check
		// comes after the unlock so a request made in that window is not lost.
		if attached || !c.retry.Load() {
			return
		}
	}
}

// tryComplete runs one check and reports whether it attached the connection to an
// agent.
func (b *Broker) tryComplete(c *regConn) (a *agent, attached bool) {
	b.mu.Lock()
	_, waiting := b.waiting[c]
	b.mu.Unlock()
	if !waiting {
		return nil, false
	}

	problem, session, name, ok := b.inspect(c)

	b.mu.Lock()
	if ok {
		stops := b.completeLocked(c, session, name)
		a := c.agent
		b.mu.Unlock()
		for _, stop := range stops {
			stop()
		}
		if a == nil {
			return nil, false
		}
		return a, true
	}
	if _, stillWaiting := b.waiting[c]; stillWaiting {
		c.waitReason = problem.reason
		c.waitDetail = problem.detail
		c.attempted = true
		if c.reportDue {
			b.reportWaitingLocked(c)
		}
	}
	b.mu.Unlock()
	return nil, false
}

type registrationProblem struct {
	reason localpb.NotRegisteredReason
	detail string
}

// inspect performs the lookup, socket owner and usable name checks of a
// registration attempt; ok is true when all of them pass.
func (b *Broker) inspect(c *regConn) (registrationProblem, inbox.Session, string, bool) {
	callCtx, cancel := sessionCallContext(b.ctx)
	s, err := c.backend.Lookup(callCtx, c.configDir, c.socketPath)
	cancel()
	if err != nil {
		// A missing or partial record is the ordinary waiting state; every other
		// failure is warned because the wait retries silently.
		if !errors.Is(err, inbox.ErrNoRecord) && !errors.Is(err, inbox.ErrPartial) {
			b.log.Warn(EvRegistrationWaiting, "error", err, "uid", c.caller.UID)
		}
		if errors.Is(err, helper.ErrUnavailable) {
			// A broken or unstartable helper is reported apart from an unreadable
			// record, which would send the reader looking in the wrong place.
			return registrationProblem{reason: localpb.NotRegisteredReason_NOT_REGISTERED_REASON_ACCOUNT_HELPER_FAILED},
				inbox.Session{}, "", false
		}
		return registrationProblem{reason: localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SESSION_RECORD_NOT_FOUND},
			inbox.Session{}, "", false
	}
	if !socketOwnedBy(c.socketPath, c.caller.UID) {
		return registrationProblem{reason: localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SOCKET_NOT_OWNED},
			inbox.Session{}, "", false
	}
	name, detail, usable := NameUsableDetail(s.Name)
	if !usable {
		return registrationProblem{
			reason: localpb.NotRegisteredReason_NOT_REGISTERED_REASON_NAME_UNUSABLE,
			detail: detail,
		}, inbox.Session{}, "", false
	}
	return registrationProblem{}, s, name, true
}

// completeLocked attaches a connection to its agent, creating the agent when
// needed, and queues the registration_complete event; it returns the watch stops
// to run outside Broker.mu. Callers must hold Broker.mu. A new agent's watch is
// created before the agent enters the table, so every reader of its address sees
// a ref.
func (b *Broker) completeLocked(c *regConn, s inbox.Session, name string) []func() {
	if _, ok := b.waiting[c]; !ok {
		return nil
	}

	var stops []func()
	if _, exists := b.agents[c.id]; !exists {
		agentKey := watchKeyFor(c.caller.UID, s.ConfigDir)
		sameKey := c.watching && c.watchDir == agentKey
		var key watchKey
		var withWatch bool
		if sameKey {
			// Hand the connection's watch reference to the agent: take the
			// agent's reference before dropping the connection's, so the
			// subscription never falls to zero while the ownership check
			// releases Broker.mu.
			key, withWatch = b.acquireWatchLocked(agentKey.uid, agentKey.dir, c.backend)
			stops = append(stops, b.releaseWatchLocked(c.watchDir, c.watching)...)
		} else {
			// Drop this connection's own watch before taking the agent's;
			// clearing the flags first keeps a stream that ends during the
			// acquisition from releasing the reference twice.
			stops = append(stops, b.releaseWatchLocked(c.watchDir, c.watching)...)
			c.watching = false
			c.watchDir = watchKey{}
			key, withWatch = b.acquireWatchLocked(agentKey.uid, agentKey.dir, c.backend)
		}
		c.watching = false
		c.watchDir = watchKey{}
		if c.waitTimer != nil {
			c.waitTimer.Stop()
			c.waitTimer = nil
		}
		if _, still := b.waiting[c]; !still {
			if withWatch {
				stops = append(stops, b.releaseWatchLocked(key, true)...)
			}
			return stops
		}
		if !sameKey {
			// Creating the watch released Broker.mu while this connection was
			// already out of the watching set; a registry event in that window
			// was not applied, so the attempt rereads after the attachment.
			c.retry.Store(true)
		}
		if other, raced := b.agents[c.id]; raced {
			// Another connection registered this agent meanwhile; the extra
			// watch reference is not needed.
			if withWatch {
				stops = append(stops, b.releaseWatchLocked(key, true)...)
			}
			if other.caller.UID != c.caller.UID || other.kind != agentKindSession {
				// Another account holds the ID, or an adapter agent created
				// through RegisterAgent does; a Register connection attaches to
				// neither.
				b.refuseAttachLocked(c, localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SOCKET_NOT_OWNED)
				return stops
			}
			other.conns[c] = struct{}{}
			c.agent = other
		} else {
			if refusal := b.agentLimitLocked(c.caller, c.accountKey); refusal != nil {
				if withWatch {
					stops = append(stops, b.releaseWatchLocked(key, true)...)
				}
				b.refuseAgentLimitLocked(c, refusal)
				return stops
			}
			a := &agent{
				id:         c.id,
				socketPath: c.socketPath,
				caller:     c.caller,
				accountKey: c.accountKey,
				backend:    c.backend,
				session:    s,
				name:       name,
				status:     s.Status,
				public:     make(map[string]string),
				conns:      make(map[*regConn]struct{}),
			}
			b.agents[a.id] = a
			b.nextAgentSeq++
			a.seq = b.nextAgentSeq
			b.recordNameOwnerLocked(name, c.caller.UID, c.accountKey, b.deps.Clock.Now())
			a.conns[c] = struct{}{}
			c.agent = a
			if withWatch {
				a.watchDir = key
				a.watching = true
			}
			b.log.Info(EvAgentRegistered, "agent", shortID(a.id), "name", name, "uid", c.caller.UID)
		}
	} else {
		a := b.agents[c.id]
		if a.caller.UID != c.caller.UID || a.kind != agentKindSession {
			// Attaching would make another account's agent answer to a caller
			// that does not own its socket; an adapter agent created through
			// RegisterAgent holds no Register connection either.
			stops = append(stops, b.releaseWatchLocked(c.watchDir, c.watching)...)
			c.watching = false
			c.watchDir = watchKey{}
			b.refuseAttachLocked(c, localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SOCKET_NOT_OWNED)
			return stops
		}
		stops = append(stops, b.releaseWatchLocked(c.watchDir, c.watching)...)
		c.watching = false
		c.watchDir = watchKey{}
		a.conns[c] = struct{}{}
		c.agent = a
	}

	delete(b.waiting, c)
	if c.waitTimer != nil {
		c.waitTimer.Stop()
		c.waitTimer = nil
	}
	b.checkSessionProtocolLocked(c.agent)
	c.reported = false
	c.waitDetail = ""

	// Introduce the agent to the topic table before the MCP process sees
	// registration_complete and joins its default topics.
	b.recomputeRefsLocked()

	c.out.push(&localpb.RegisterResponse{
		Event: &localpb.RegisterResponse_RegistrationComplete{
			RegistrationComplete: &localpb.RegistrationComplete{
				AgentId:      string(c.agent.id),
				AgentAddress: b.addressOf(c.agent),
				AutoJoin:     b.autoJoinLocked(),
			},
		},
	})
	return stops
}

// autoJoinLocked reads topics.auto_join for registration_complete; a failed read
// keeps automatic joining on and is logged. Callers must hold Broker.mu.
func (b *Broker) autoJoinLocked() bool {
	autoJoin := true
	if v, err := b.deps.Config.Get("topics.auto_join"); err != nil {
		b.log.Warn(EvAgentRegistered, "error", err, "key", "topics.auto_join")
	} else {
		autoJoin = v.Bool
	}
	return autoJoin
}

func (b *Broker) reportWaiting(c *regConn) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.waiting[c]; !ok {
		return
	}
	if !c.attempted {
		// The first attempt has not stored a reason yet; reporting now would
		// leak the zero reason, so attempt reports once it has one.
		c.reportDue = true
		return
	}
	b.reportWaitingLocked(c)
}

// refuseAttachLocked records why a waiting connection cannot attach to an
// existing agent and lets the wait report it, now or on the running timer; the
// connection stays in the waiting set. Callers must hold Broker.mu.
func (b *Broker) refuseAttachLocked(c *regConn, reason localpb.NotRegisteredReason) {
	if _, still := b.waiting[c]; !still {
		return
	}
	c.waitReason = reason
	c.attempted = true
	if c.reportDue {
		b.reportWaitingLocked(c)
	}
}

// refuseAgentLimitLocked ends a waiting connection whose agent would exceed the
// account's limit: it stops waiting, records the status to return and wakes the
// Register handler. Callers must hold Broker.mu.
func (b *Broker) refuseAgentLimitLocked(c *regConn, refusal *Error) {
	if _, waiting := b.waiting[c]; !waiting {
		return
	}
	delete(b.waiting, c)
	if c.waitTimer != nil {
		c.waitTimer.Stop()
		c.waitTimer = nil
	}
	c.refusal = refusal
	close(c.refused)
}

// reportWaitingLocked sends the not_registered event for a waiting connection
// once and records that it was sent. Callers must hold Broker.mu.
func (b *Broker) reportWaitingLocked(c *regConn) {
	if c.reported {
		return
	}
	c.out.push(notRegisteredResponse(c.waitReason, c.waitDetail))
	c.reported = true
	b.log.Info(EvRegistrationWaiting, "reason", reasonName(c.waitReason), "uid", c.caller.UID)
}

func (b *Broker) dropConn(c *regConn) {
	var stops []func()
	b.mu.Lock()
	if _, waiting := b.waiting[c]; waiting {
		delete(b.waiting, c)
		if c.waitTimer != nil {
			c.waitTimer.Stop()
			c.waitTimer = nil
		}
		stops = append(stops, b.releaseWatchLocked(c.watchDir, c.watching)...)
		c.watching = false
		c.watchDir = watchKey{}
	} else if a := c.agent; a != nil {
		delete(a.conns, c)
		c.agent = nil
		if len(a.conns) == 0 {
			stops = append(stops, b.unregisterLocked(a)...)
		}
	}
	b.unlockAndNotify(stops)
}

func socketOwnedBy(path string, uid uint32) bool {
	fi, err := os.Lstat(path)
	if err != nil {
		return false
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return false
	}
	return st.Uid == uid
}

func notRegisteredResponse(reason localpb.NotRegisteredReason, detail string) *localpb.RegisterResponse {
	return &localpb.RegisterResponse{
		Event: &localpb.RegisterResponse_NotRegistered{
			NotRegistered: &localpb.RegistrationProblem{Reason: reason, Detail: detail},
		},
	}
}

// reasonName renders an enum value for the structured log, for example
// "socket_path_missing".
func reasonName(reason localpb.NotRegisteredReason) string {
	return strings.ToLower(strings.TrimPrefix(reason.String(), "NOT_REGISTERED_REASON_"))
}

// registrationEventLimit is how many downstream events one registration stream
// may have waiting for its sender, so a client that stops reading cannot make
// the Broker keep every event it produces.
const registrationEventLimit = 64

// queueCore is the bounded, per-connection downstream queue that feeds one
// sender goroutine. coalesce replaces a trailing, unsent event when it returns
// true; a push past the limit stops the queue so the handler ends the stream.
type queueCore[T any] struct {
	mu       sync.Mutex
	items    []T
	closed   bool
	overflow bool
	signal   chan struct{}
	stopped  chan struct{}
	coalesce func(items []T, item T) bool
}

func newQueueCore[T any](coalesce func([]T, T) bool) queueCore[T] {
	return queueCore[T]{
		signal:   make(chan struct{}, 1),
		stopped:  make(chan struct{}),
		coalesce: coalesce,
	}
}

// push queues item and reports whether it was accepted. An event that would pass
// registrationEventLimit is refused and the queue stops.
func (q *queueCore[T]) push(item T) bool {
	q.mu.Lock()
	if q.closed || q.overflow {
		q.mu.Unlock()
		return false
	}
	if q.coalesce != nil && q.coalesce(q.items, item) {
		q.mu.Unlock()
		return true
	}
	if len(q.items) >= registrationEventLimit {
		q.overflow = true
		close(q.stopped)
		q.mu.Unlock()
		return false
	}
	q.items = append(q.items, item)
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
	return true
}

func (q *queueCore[T]) overflowInfo() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.overflow
}

func (q *queueCore[T]) close() {
	q.mu.Lock()
	q.closed = true
	q.items = nil
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

// pop blocks until an event is queued or the queue is closed; it returns
// ok == false once the queue is closed and empty.
func (q *queueCore[T]) pop() (T, bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			item := q.items[0]
			q.items = q.items[1:]
			q.mu.Unlock()
			return item, true
		}
		if q.closed {
			q.mu.Unlock()
			var zero T
			return zero, false
		}
		q.mu.Unlock()
		<-q.signal
	}
}

// eventQueue is the Register stream's downstream queue. Consecutive agent_changed
// events for one agent are coalesced, so an unread stream keeps only the latest
// address; closing it discards pending events.
type eventQueue struct {
	queueCore[*localpb.RegisterResponse]
}

func newEventQueue() *eventQueue {
	return &eventQueue{queueCore: newQueueCore(coalesceRegisterResponse)}
}

func coalesceRegisterResponse(items []*localpb.RegisterResponse, item *localpb.RegisterResponse) bool {
	changed := item.GetAgentChanged()
	if changed == nil || len(items) == 0 {
		return false
	}
	last := items[len(items)-1].GetAgentChanged()
	if last == nil || last.GetAgentId() != changed.GetAgentId() {
		return false
	}
	items[len(items)-1] = item
	return true
}

// agentDownQueue is a RegisterAgent stream's downstream queue. Consecutive
// agent_changed events for one agent are coalesced the same way as on Register.
type agentDownQueue struct {
	queueCore[*localpb.AgentDown]
}

func newAgentDownQueue() *agentDownQueue {
	return &agentDownQueue{queueCore: newQueueCore(coalesceAgentDown)}
}

func coalesceAgentDown(items []*localpb.AgentDown, item *localpb.AgentDown) bool {
	changed := item.GetAgentChanged()
	if changed == nil || len(items) == 0 {
		return false
	}
	last := items[len(items)-1].GetAgentChanged()
	if last == nil || last.GetAgentId() != changed.GetAgentId() {
		return false
	}
	items[len(items)-1] = item
	return true
}
