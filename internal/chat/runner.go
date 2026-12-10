package chat

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
)

// The time limits of one run. Tests shorten them.
var (
	operationTimeout = 10 * time.Second
	sendTimeout      = 30 * time.Second
	reopenDelay      = 5 * time.Second
)

type opKind int

const (
	opSend opKind = iota + 1
	opJoin
	opLeave
	opListAgents
	opListTopics
)

func (k opKind) String() string {
	switch k {
	case opSend:
		return "send"
	case opJoin:
		return "join"
	case opLeave:
		return "leave"
	case opListAgents:
		return "list_agents"
	case opListTopics:
		return "list_topics"
	}
	return ""
}

func opKindOf(name string) opKind {
	for _, kind := range []opKind{opSend, opJoin, opLeave, opListAgents, opListTopics} {
		if kind.String() == name {
			return kind
		}
	}
	return 0
}

type operation struct {
	ID          string
	Kind        opKind
	To, Text    string
	Topic       string
	Public      bool
	Description string

	FilterTopic  string
	FilterBroker string
	FilterName   string
}

type agentInfo struct {
	Address       string
	UniqueAddress string
	SharedTopics  []string
	Status        string
	Account       string
	PreviousName  string
}

type publicTopic struct {
	Name        string
	Description string
}

type opResult struct {
	ID     string
	Kind   opKind
	OK     bool
	To     string
	Topics []string
	Self   string
	// SelfUnique is the caller's unique address, which always routes.
	SelfUnique string
	Agents     []agentInfo
	Joined     []string
	Public     []publicTopic
	Code       string
	Message    string
}

type runState struct {
	Registered bool
	Address    string
	Reason     string
	// Refused is true for the state the Broker refused the registration in,
	// rather than for a state that is only connecting or waiting.
	Refused bool
}

// frontend is the interface between the runner and one way of operating a
// session. The runner calls every method except serve and close under one
// output lock, so the calls never overlap.
type frontend interface {
	// started is called first, with the session's name and identifier and
	// whether this run created the session.
	started(name, id string, created bool) error
	// replay is called on resumption, after started and before the first state.
	replay(recs []Record, torn bool) error
	// state is called at start and at every change of registration state.
	state(s runState) error
	// message shows one arriving message. wrote reports whether any byte
	// reached standard output.
	message(from, text string, at time.Time) (wrote bool, err error)
	// result emits one operation's result.
	result(r opResult) error
	// warning emits a warning line that is not a result.
	warning(text string) error
	// noTopic states that the session is in no topic and how to join one,
	// with the stored default topics.
	noTopic(defaults []string) error
	// serve reads input and calls do until the run ends. The front end returns
	// nil at quit or end of input, and the run's error on an output failure.
	serve(ctx context.Context, s *session) error
	// close restores the terminal, if the front end changed it.
	close() error
}

// session runs one chat session as one agent for one process.
type session struct {
	running  *Running
	stored   Session
	client   *peers.Client
	frontend frontend
	first    bool
	defaults adapter.DefaultTopicsResult

	ctx    context.Context
	cancel context.CancelFunc

	outputMu sync.Mutex
	stateMu  sync.Mutex
	state    peers.State

	haveState bool
	lastState runState

	completeMu    sync.Mutex
	anyCompletion bool

	// afterLeaveJoined, when set, runs in leave after a leave without a name
	// returns from the adapter and before leave returns; tests use it to let
	// the automatic join take the topic-operation lock after the adapter call
	// but before the leave returns, so a settle placed after the adapter call
	// is caught. It is nil in production.
	afterLeaveJoined func()

	// defaultJoinMu guards pendingDefaults, the default topics the automatic
	// join of a first run still joins. An operation that joins or leaves one
	// of them removes it, so a leave that runs before the automatic join takes
	// the topic-operation lock keeps the topic out.
	defaultJoinMu   sync.Mutex
	pendingDefaults map[string]bool

	// mem is the topic memory as the membership hook last delivered it,
	// starting from the stored topics. noTopicShown reports that the no-topic
	// notice was written for the current empty memory; noticePending reports a
	// notice a join or leave deferred until its result is written.
	// membershipOps counts the join and leave operations whose result has not
	// been written yet, so no notice precedes it.
	memMu         sync.Mutex
	mem           []Topic
	noTopicShown  bool
	noticePending bool
	membershipOps int

	regMu   sync.Mutex
	reg     *peers.Agent
	stopped bool

	// registeredCh is closed when the run's first registered state has been
	// shown, so the no-topic notice follows that line.
	registeredCh   chan struct{}
	registeredOnce sync.Once

	refusedCh chan struct{}

	endOnce sync.Once
	doneCh  chan struct{}

	errMu  sync.Mutex
	runErr error
}

var _ peers.Handler = (*session)(nil)

// newSession returns a session that will run running through connector. first
// reports that this run created the session; defaults is the creation-time
// default-topic lookup, unused on resumption.
func newSession(r *Running, connector *localclient.Connector, f frontend, first bool, defaults adapter.DefaultTopicsResult) *session {
	stored := r.Session()
	var pending map[string]bool
	if first {
		pending = make(map[string]bool, len(defaults.Topics))
		for _, name := range defaults.Topics {
			pending[name] = true
		}
	}
	return &session{
		running:         r,
		stored:          stored,
		mem:             stored.Topics,
		client:          peers.NewClient(peers.ClientOptions{Connector: connector, Logger: slog.New(slog.DiscardHandler)}),
		frontend:        f,
		first:           first,
		defaults:        defaults,
		pendingDefaults: pending,
		registeredCh:    make(chan struct{}),
		refusedCh:       make(chan struct{}, 1),
		doneCh:          make(chan struct{}),
	}
}

// start shows the session and, on resumption, its record, then opens the
// registration.
func (s *session) start(ctx context.Context) error {
	s.ctx, s.cancel = context.WithCancel(ctx)
	if err := s.output(func() error {
		return s.frontend.started(s.stored.Name, s.stored.ID, s.first)
	}); err != nil {
		return err
	}
	if !s.first {
		records, torn, err := s.running.Records()
		if err != nil {
			return err
		}
		if err := s.output(func() error { return s.frontend.replay(records, torn) }); err != nil {
			return err
		}
	}
	go s.reopenLoop()
	s.openRegistration(s.stored.Topics)
	return nil
}

// serve reads input until the front end ends the run.
func (s *session) serve() error {
	return s.frontend.serve(s.ctx, s)
}

// stop ends the run: it cancels the operation in progress, closes the
// registration and releases the run lock. It is safe to call more than once.
func (s *session) stop() {
	s.endOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		close(s.doneCh)
	})
	s.regMu.Lock()
	s.stopped = true
	reg := s.reg
	s.reg = nil
	s.regMu.Unlock()
	if reg != nil {
		reg.Close()
	}
	_ = s.running.Close()
}

// done is closed when the run must end.
func (s *session) done() <-chan struct{} { return s.doneCh }

// err returns the error that ended the run, or nil.
func (s *session) err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.runErr
}

// do runs op, emits its result and appends a send's record under the output
// lock. A join or leave holds a membership operation open until its result is
// written, so a no-topic notice the change defers follows the result.
func (s *session) do(ctx context.Context, op operation) {
	select {
	case <-s.doneCh:
		return
	default:
	}
	membership := op.Kind == opJoin || op.Kind == opLeave
	if membership {
		s.beginMembershipOp()
	}
	result, record := s.runOperation(ctx, op)
	s.outputMu.Lock()
	err := s.frontend.result(result)
	var warnErr error
	if record != nil {
		if appendErr := s.running.Append(*record); appendErr != nil {
			warnErr = s.frontend.warning(appendErr.Error())
		}
	}
	if membership {
		s.endMembershipOp()
		if noticeErr := s.flushNoTopicLocked(); noticeErr != nil && err == nil {
			err = noticeErr
		}
	}
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
		return
	}
	if warnErr != nil {
		s.fail(warnErr)
	}
}

// reject emits a failed result for an input line that is not an operation.
func (s *session) reject(id, op, code, message string) {
	result := opResult{ID: id, Kind: opKindOf(op), Code: code, Message: message}
	s.outputMu.Lock()
	err := s.frontend.result(result)
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}
}

// output runs fn under the output lock, for lines a front end writes on its
// own.
func (s *session) output(fn func() error) error {
	s.outputMu.Lock()
	defer s.outputMu.Unlock()
	return fn()
}

func (s *session) fail(err error) {
	s.endOnce.Do(func() {
		s.errMu.Lock()
		s.runErr = err
		s.errMu.Unlock()
		if s.cancel != nil {
			s.cancel()
		}
		close(s.doneCh)
	})
}

// onState reports one registration state change. A Closed state is ignored, so
// the run's output gains no line when the session ends.
func (s *session) onState(st peers.State) {
	if st.Phase == peers.Closed {
		return
	}
	s.stateMu.Lock()
	s.state = st
	s.stateMu.Unlock()

	rs := runStateFor(st)
	s.outputMu.Lock()
	repeated := s.haveState && s.lastState == rs
	if !repeated {
		s.haveState = true
		s.lastState = rs
	}
	var err error
	if !repeated {
		err = s.frontend.state(rs)
	}
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}

	if st.Phase == peers.Registered {
		s.registeredOnce.Do(func() { close(s.registeredCh) })
	}

	if st.Phase == peers.Refused {
		select {
		case s.refusedCh <- struct{}{}:
		default:
		}
	}
}

// Deliver shows one arriving message, records it and reports its outcome.
func (s *session) Deliver(_ context.Context, m peers.Message) peers.Outcome {
	at := time.Now().UTC().Truncate(time.Millisecond)
	s.outputMu.Lock()
	wrote, err := s.frontend.message(m.From, m.Text, at)
	if err != nil {
		s.outputMu.Unlock()
		s.fail(err)
		if wrote {
			return peers.Uncertain
		}
		return peers.NotAccepted
	}
	if appendErr := s.running.Append(Record{At: at, Dir: DirIn, Peer: m.From, Text: m.Text}); appendErr != nil {
		if warnErr := s.frontend.warning(appendErr.Error()); warnErr != nil {
			s.outputMu.Unlock()
			s.fail(warnErr)
			return peers.Accepted
		}
	}
	s.outputMu.Unlock()
	return peers.Accepted
}

// openRegistration opens a registration handle and makes it the current one.
func (s *session) openRegistration(topics []Topic) *peers.Agent {
	reg, err := s.client.Register(peers.AgentOptions{
		Name:         s.stored.Name,
		StableID:     s.stored.ID,
		Topics:       adapterTopics(topics),
		OnState:      s.onState,
		OnRegistered: s.onComplete,
		OnMembership: s.onMembership,
		OnDropped:    s.onDropped,
	}, s)
	if err != nil {
		var nameErr *envelope.NameError
		var pe *peers.Error
		switch {
		case errors.As(err, &nameErr):
			s.onState(peers.State{Phase: peers.Refused, Err: &peers.Error{Code: peers.CodeInvalidArgument, Message: nameErr.Error()}})
		case errors.As(err, &pe) && pe.Code == peers.CodeInvalidArgument:
			s.onState(peers.State{Phase: peers.Refused, Err: pe})
		default:
			s.warn(err.Error())
		}
		return nil
	}
	s.regMu.Lock()
	if s.stopped {
		s.regMu.Unlock()
		reg.Close()
		return nil
	}
	s.reg = reg
	s.regMu.Unlock()
	return reg
}

// reopenLoop closes a refused registration and opens a new one after the
// reopen delay.
func (s *session) reopenLoop() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.refusedCh:
		}
		timer := time.NewTimer(reopenDelay)
		select {
		case <-timer.C:
		case <-s.ctx.Done():
			timer.Stop()
			return
		}
		s.reopen()
	}
}

func (s *session) reopen() {
	s.regMu.Lock()
	old := s.reg
	s.reg = nil
	s.regMu.Unlock()
	if old != nil {
		old.Close()
	}
	select {
	case <-s.doneCh:
		return
	default:
	}
	s.openRegistration(s.memoryTopics())
}

// onComplete joins the stored default topics the session has not settled on
// the first completion of a first run when both auto-join switches allow it,
// then checks for the no-topic notice. Each join is conditional on the topic
// still being pending inside the adapter's topic-operation lock, so a join or
// leave that ran earlier is not undone.
func (s *session) onComplete(ctx context.Context, r *peers.Agent, first bool, autoJoin bool) {
	s.completeMu.Lock()
	runFirst := first && !s.anyCompletion
	s.anyCompletion = true
	s.completeMu.Unlock()

	if s.first && runFirst {
		for _, name := range s.defaults.Automatic(autoJoin) {
			joined, err := r.JoinIf(ctx, peers.Topic{Name: name}, func() bool { return s.defaultJoinWanted(name) })
			if err != nil {
				s.warn(renderError(leadingPhrase(opJoin), errorExplanation(err), errorCodeNameOf(err)))
				continue
			}
			if joined {
				s.settleDefaultJoin(name)
			}
		}
	}
	s.checkFirstRegistrationNoTopic()
}

// onMembership stores every topic-memory change in the session file and
// follows the memory for the no-topic notice.
func (s *session) onMembership(topics []peers.Topic) {
	select {
	case <-s.doneCh:
		return
	default:
	}
	if err := s.running.SaveTopics(chatTopics(topics)); err != nil {
		s.warn(err.Error())
	}
	s.membershipChanged(chatTopics(topics))
}

// membershipChanged updates the memory mirror and writes the no-topic notice
// when the change left it empty after it held a topic. A change made during a
// join or leave is deferred: that operation writes the notice after its
// result, so it never precedes the result.
func (s *session) membershipChanged(topics []Topic) {
	s.memMu.Lock()
	wasEmpty := len(s.mem) == 0
	s.mem = topics
	if len(topics) > 0 {
		s.noTopicShown = false
		s.noticePending = false
		s.memMu.Unlock()
		return
	}
	if wasEmpty || s.noTopicShown || s.noticePending {
		s.memMu.Unlock()
		return
	}
	if s.membershipOps > 0 {
		s.noticePending = true
		s.memMu.Unlock()
		return
	}
	s.memMu.Unlock()
	s.writeNoTopic()
}

// checkFirstRegistrationNoTopic writes the no-topic notice when a completion
// finds the memory empty and no notice was written for the current empty state.
// It is not gated on the adapter's first argument, so a first completion whose
// callback never ran does not lose the notice, and a later completion finds the
// flag set.
func (s *session) checkFirstRegistrationNoTopic() {
	if !s.waitRegistered() {
		return
	}
	s.outputMu.Lock()
	if s.ended() {
		s.outputMu.Unlock()
		return
	}
	s.memMu.Lock()
	write := len(s.mem) == 0 && !s.noTopicShown
	if write && s.membershipOps > 0 {
		s.noticePending = true
		write = false
	}
	if write {
		s.noTopicShown = true
	}
	s.memMu.Unlock()
	var err error
	if write {
		err = s.frontend.noTopic(s.stored.DefaultTopics)
	}
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}
}

// flushNoTopicLocked writes a notice a membership change deferred to the
// operation whose result was just written. The caller holds the output lock and
// has ended the membership operation.
func (s *session) flushNoTopicLocked() error {
	s.memMu.Lock()
	write := s.noticePending && len(s.mem) == 0 && !s.noTopicShown
	s.noticePending = false
	if write {
		s.noTopicShown = true
	}
	s.memMu.Unlock()
	if !write {
		return nil
	}
	return s.frontend.noTopic(s.stored.DefaultTopics)
}

// writeNoTopic writes the no-topic notice for a membership change under the
// output lock, after the run's registered state has been shown.
func (s *session) writeNoTopic() {
	if !s.waitRegistered() {
		return
	}
	s.outputMu.Lock()
	if s.ended() {
		s.outputMu.Unlock()
		return
	}
	s.memMu.Lock()
	write := len(s.mem) == 0 && !s.noTopicShown
	if write {
		s.noTopicShown = true
	}
	s.memMu.Unlock()
	var err error
	if write {
		err = s.frontend.noTopic(s.stored.DefaultTopics)
	}
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}
}

// waitRegistered waits until the run's registered state has been shown or the
// run has ended, and reports whether the run is still active.
func (s *session) waitRegistered() bool {
	select {
	case <-s.registeredCh:
		return !s.ended()
	case <-s.doneCh:
		return false
	}
}

// ended reports whether the run has ended.
func (s *session) ended() bool {
	select {
	case <-s.doneCh:
		return true
	default:
		return false
	}
}

// memoryTopics returns the topic memory as the membership hook last delivered
// it.
func (s *session) memoryTopics() []Topic {
	s.memMu.Lock()
	defer s.memMu.Unlock()
	return append([]Topic(nil), s.mem...)
}

// defaultJoinWanted reports whether the automatic join should still join name:
// no operation has settled it and the session is not in it. It runs inside the
// adapter's topic-operation lock, after the lock is held, so a join or leave
// that settled the topic has already removed it, and the memory mirror holds
// every earlier membership change.
func (s *session) defaultJoinWanted(name string) bool {
	s.defaultJoinMu.Lock()
	pending := s.pendingDefaults[name]
	s.defaultJoinMu.Unlock()
	if !pending {
		return false
	}
	for _, t := range s.memoryTopics() {
		if t.Name == name {
			return false
		}
	}
	return true
}

// settleDefaultJoin drops names from the default topics the automatic join of
// a first run still joins. A join or leave calls it before it reaches the
// adapter, so the automatic join cannot add the topic back.
func (s *session) settleDefaultJoin(names ...string) {
	s.defaultJoinMu.Lock()
	for _, name := range names {
		delete(s.pendingDefaults, name)
	}
	s.defaultJoinMu.Unlock()
}

func (s *session) beginMembershipOp() {
	s.memMu.Lock()
	s.membershipOps++
	s.memMu.Unlock()
}

func (s *session) endMembershipOp() {
	s.memMu.Lock()
	s.membershipOps--
	s.memMu.Unlock()
}

// onDropped shows a topic the runtime removed after a definite refusal to
// rejoin it, with the Broker's text, unless the run has ended. The hook fires
// before the membership change, so the warning precedes the session file
// rewrite.
func (s *session) onDropped(name string, err error) {
	select {
	case <-s.doneCh:
		return
	default:
	}
	text := fmt.Sprintf("chat session %q left topic %q because the Broker refused to rejoin it: %s",
		s.stored.Name, name, errorExplanation(err))
	if code := errorCodeNameOf(err); code != "" {
		text += " (code: " + code + ")"
	}
	s.warn(text)
}

func (s *session) warn(text string) {
	s.outputMu.Lock()
	err := s.frontend.warning(text)
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}
}

func runStateFor(st peers.State) runState {
	switch st.Phase {
	case peers.Registered:
		return runState{Registered: true, Address: st.Address}
	case peers.Waiting:
		return runState{Reason: waitingReason(st)}
	case peers.Connecting:
		return runState{Reason: connectingReason(st)}
	case peers.Refused:
		return runState{Reason: refusalReason(st), Refused: true}
	}
	return runState{}
}

// connectingFallback is the reason shown while the program is connecting and
// has no more specific text.
const connectingFallback = "connecting to the Broker"

func connectingReason(st peers.State) string {
	var u *localclient.Unavailable
	if errors.As(st.Err, &u) {
		return u.Error()
	}
	if reason := refusalReason(st); reason != "" {
		return reason
	}
	return connectingFallback
}

func refusalReason(st peers.State) string {
	var e *peers.Error
	if errors.As(st.Err, &e) {
		return e.Message
	}
	return ""
}

func waitingReason(st peers.State) string {
	var e *peers.Error
	if errors.As(st.Err, &e) && e.Message != "" {
		return e.Message
	}
	return "the Broker runs with diagnostics only"
}

func adapterTopics(topics []Topic) []peers.Topic {
	if topics == nil {
		return nil
	}
	out := make([]peers.Topic, len(topics))
	for i, t := range topics {
		out[i] = peers.Topic(t)
	}
	return out
}

func chatTopics(topics []peers.Topic) []Topic {
	if topics == nil {
		return nil
	}
	out := make([]Topic, len(topics))
	for i, t := range topics {
		out[i] = Topic(t)
	}
	return out
}
