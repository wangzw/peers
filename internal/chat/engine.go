package chat

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

// The time limits of one run. Tests shorten them.
var (
	operationTimeout = 10 * time.Second
	sendTimeout      = 30 * time.Second
	reopenDelay      = 5 * time.Second
)

// OpKind is the kind of an operation an interface asks the engine to run.
type OpKind int

const (
	// OpSend sends text to one recipient.
	OpSend OpKind = iota + 1
	// OpJoin joins one topic or the stored default topics.
	OpJoin
	// OpLeave leaves one topic or the stored default topics.
	OpLeave
	// OpListAgents lists the visible agents.
	OpListAgents
	// OpListTopics lists the joined and public topics.
	OpListTopics
	// OpSendFile offers a file to one recipient.
	OpSendFile
	// OpAcceptFile accepts one incoming file offer.
	OpAcceptFile
	// OpDeclineFile declines one incoming file offer.
	OpDeclineFile
	// OpCancelTransfer cancels one transfer in either direction.
	OpCancelTransfer
	// OpListTransfers lists this session's transfers.
	OpListTransfers
)

// String returns the operation kind's wire name.
func (k OpKind) String() string {
	switch k {
	case OpSend:
		return "send"
	case OpJoin:
		return "join"
	case OpLeave:
		return "leave"
	case OpListAgents:
		return "list_agents"
	case OpListTopics:
		return "list_topics"
	case OpSendFile:
		return "send_file"
	case OpAcceptFile:
		return "accept_file"
	case OpDeclineFile:
		return "decline_file"
	case OpCancelTransfer:
		return "cancel_transfer"
	case OpListTransfers:
		return "list_transfers"
	}
	return ""
}

func opKindOf(name string) OpKind {
	for _, kind := range []OpKind{OpSend, OpJoin, OpLeave, OpListAgents, OpListTopics,
		OpSendFile, OpAcceptFile, OpDeclineFile, OpCancelTransfer, OpListTransfers} {
		if kind.String() == name {
			return kind
		}
	}
	return 0
}

// Op is one operation an interface asks the engine to run.
type Op struct {
	// ID is the interface's identifier for the operation, echoed in its result.
	ID string
	// Kind is the operation to run.
	Kind OpKind
	// To and Text are the recipient and body of a send.
	To, Text string
	// Topic, Public and Description describe a join or leave.
	Topic       string
	Public      bool
	Description string

	// FilterTopic, FilterBroker and FilterName narrow an agent listing.
	FilterTopic  string
	FilterBroker string
	FilterName   string

	// Path and Note are a file offer's path and free-text note; OfferID names
	// the transfer a file operation acts on.
	Path    string
	Note    string
	OfferID string
}

// AgentInfo is one agent a listing returned.
type AgentInfo struct {
	// Address is the agent's display address and UniqueAddress its unique one.
	Address       string
	UniqueAddress string
	// SharedTopics are the topics the agent shares with the caller.
	SharedTopics []string
	// Status is the agent's reported status, or empty when it declared none.
	Status string
	// Account is the account the agent belongs to.
	Account string
	// PreviousName is the agent's previous name, when it had one.
	PreviousName string
}

// PublicTopic is one public topic a listing returned.
type PublicTopic struct {
	// Name and Description are the topic's public name and description.
	Name        string
	Description string
}

// TransferInfo is one file transfer a listing returned. Peer, Name and Reason
// are the other side's strings; a front end quotes them before showing them.
type TransferInfo struct {
	// OfferID names the transfer and Peer is the other agent's address.
	OfferID string
	Peer    string
	// Name is the sender's claim of the file name; Size and Bytes are its size
	// and the bytes transferred so far.
	Name  string
	Size  int64
	Bytes int64
	// Delivery is "inline" or "channel"; SHA256 is the file's hexadecimal
	// SHA-256.
	Delivery string
	SHA256   string
	// State is where the transfer stands, as its lowercase word.
	State string
	// Reason is the failure, decline or cancel reason.
	Reason string
	// LocalPath is the written path of a completed incoming transfer.
	LocalPath string
}

// Result is one operation's result.
type Result struct {
	// ID and Kind identify the operation the result belongs to.
	ID   string
	Kind OpKind
	// OK reports success; Code and Message explain a failure.
	OK   bool
	Code string
	// To is a send's recipient.
	To string
	// Topics are the joined topics after a join or leave.
	Topics []string
	// Self is the caller's display address and SelfUnique its unique address,
	// which always routes.
	Self       string
	SelfUnique string
	// Agents, Joined and Public carry the listings' entries.
	Agents []AgentInfo
	Joined []string
	Public []PublicTopic
	// OfferID, Delivery, Size and State describe a file offer's result, and
	// Directory is an accepted offer's receiving directory.
	OfferID   string
	Delivery  string
	Size      int64
	State     string
	Directory string
	// Incoming and Outgoing carry a transfer listing's entries; Truncated is
	// true when entries were left out.
	Incoming  []TransferInfo
	Outgoing  []TransferInfo
	Truncated bool
	// Message is the text the interface shows for the result.
	Message string
}

// RunState is the registration state an interface shows.
type RunState struct {
	// Registered reports a completed registration, with Address as the agent's
	// display address.
	Registered bool
	Address    string
	// Reason explains a state that is not registered.
	Reason string
	// Refused is true for the state the Broker refused the registration in,
	// rather than for a state that is only connecting or waiting.
	Refused bool
}

// Events is the interface between the engine and one way of operating a
// session. The engine calls every method under one output lock, so the calls
// never overlap.
type Events interface {
	// Started is called first, with the session's name and identifier and
	// whether this run created the session.
	Started(name, id string, created bool) error
	// Replay is called on resumption, after Started and before the first State.
	Replay(recs []Record, torn bool) error
	// State is called at start and at every change of registration state.
	State(s RunState) error
	// Message shows one arriving message. wrote reports whether any byte
	// reached standard output.
	Message(from, text string, at time.Time) (wrote bool, err error)
	// Result emits one operation's result.
	Result(r Result) error
	// Warning emits a warning line that is not a result.
	Warning(text string) error
	// NoTopic states that the session is in no topic and how to join one, with
	// the stored default topics.
	NoTopic(defaults []string) error
}

// Engine runs one chat session as one agent for one process.
type Engine struct {
	running  *Running
	store    *sessionStore
	stored   Session
	client   *peers.Client
	events   Events
	first    bool
	defaults adapter.DefaultTopicsResult

	ctx    context.Context
	cancel context.CancelFunc

	outputMu sync.Mutex
	stateMu  sync.Mutex
	state    peers.State

	haveState bool
	lastState RunState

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

var _ peers.Handler = (*Engine)(nil)
var _ peers.FileHandler = (*Engine)(nil)

// NewEngine returns an engine that will run running with client. first reports
// that this run created the session; defaults is the creation-time default-topic
// lookup, unused on resumption.
func NewEngine(r *Running, client *peers.Client, events Events, first bool, defaults adapter.DefaultTopicsResult) *Engine {
	stored := r.Session()
	var pending map[string]bool
	if first {
		pending = make(map[string]bool, len(defaults.Topics))
		for _, name := range defaults.Topics {
			pending[name] = true
		}
	}
	s := &Engine{
		running:         r,
		stored:          stored,
		mem:             stored.Topics,
		client:          client,
		events:          events,
		first:           first,
		defaults:        defaults,
		pendingDefaults: pending,
		registeredCh:    make(chan struct{}),
		refusedCh:       make(chan struct{}, 1),
		doneCh:          make(chan struct{}),
	}
	s.store = newSessionStore(r, s)
	return s
}

// Start shows the session, and on resumption its record, then opens the
// registration.
func (s *Engine) Start(ctx context.Context) error {
	s.ctx, s.cancel = context.WithCancel(ctx)
	if err := s.Output(func() error {
		return s.events.Started(s.stored.Name, s.stored.ID, s.first)
	}); err != nil {
		return err
	}
	if !s.first {
		records, torn, err := s.running.Records()
		if err != nil {
			return err
		}
		if err := s.Output(func() error { return s.events.Replay(records, torn) }); err != nil {
			return err
		}
	}
	go s.reopenLoop()
	s.openRegistration()
	return nil
}

// Stop ends the run: it cancels the operation in progress, closes the
// registration and releases the run lock. It is safe to call more than once.
func (s *Engine) Stop() {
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

// Done is closed when the run must end.
func (s *Engine) Done() <-chan struct{} { return s.doneCh }

// Err returns the error that ended the run, or nil.
func (s *Engine) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.runErr
}

// Do runs op, emits its result and appends a send's record under the output
// lock. A join or leave holds a membership operation open until its result is
// written, so a no-topic notice the change defers follows the result.
func (s *Engine) Do(ctx context.Context, op Op) {
	select {
	case <-s.doneCh:
		return
	default:
	}
	membership := op.Kind == OpJoin || op.Kind == OpLeave
	if membership {
		s.beginMembershipOp()
	}
	result, record := s.runOperation(ctx, op)
	s.outputMu.Lock()
	err := s.events.Result(result)
	var warnErr error
	if record != nil {
		if appendErr := s.running.Append(*record); appendErr != nil {
			warnErr = s.events.Warning(appendErr.Error())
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

// Reject emits a failed result for an input line that is not an operation.
func (s *Engine) Reject(id, op, code, message string) {
	result := Result{ID: id, Kind: opKindOf(op), Code: code, Message: message}
	s.outputMu.Lock()
	err := s.events.Result(result)
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}
}

// Output runs fn under the output lock, for lines a front end writes on its
// own.
func (s *Engine) Output(fn func() error) error {
	s.outputMu.Lock()
	defer s.outputMu.Unlock()
	return fn()
}

func (s *Engine) fail(err error) {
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
func (s *Engine) onState(st peers.State) {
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
		err = s.events.State(rs)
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

// Deliver shows one arriving message, appends its incoming record under the
// output lock and reports its outcome.
func (s *Engine) Deliver(_ context.Context, m peers.Message) peers.Outcome {
	at := time.Now().UTC().Truncate(time.Millisecond)
	s.outputMu.Lock()
	wrote, err := s.events.Message(m.From, m.Text, at)
	if err != nil {
		s.outputMu.Unlock()
		s.fail(err)
		if wrote {
			return peers.Uncertain
		}
		return peers.NotAccepted
	}
	if appendErr := s.running.Append(Record{At: at, Dir: DirIn, Peer: m.From, Text: m.Text}); appendErr != nil {
		if warnErr := s.events.Warning(appendErr.Error()); warnErr != nil {
			s.outputMu.Unlock()
			s.fail(warnErr)
			return peers.Accepted
		}
	}
	s.outputMu.Unlock()
	return peers.Accepted
}

// HandleFile shows one file-transfer notice as an arriving message from the
// fixed notice sender and appends its incoming record under the output lock, as
// a delivered message is shown and recorded.
func (s *Engine) HandleFile(_ context.Context, e peers.FileEvent) {
	at := time.Now().UTC().Truncate(time.Millisecond)
	s.outputMu.Lock()
	if _, err := s.events.Message(envelope.FileNoticeSender, e.Notice, at); err != nil {
		s.outputMu.Unlock()
		s.fail(err)
		return
	}
	if appendErr := s.running.Append(Record{At: at, Dir: DirIn, Peer: envelope.FileNoticeSender, Text: e.Notice}); appendErr != nil {
		if warnErr := s.events.Warning(appendErr.Error()); warnErr != nil {
			s.outputMu.Unlock()
			s.fail(warnErr)
			return
		}
	}
	s.outputMu.Unlock()
}

// openRegistration opens a registration handle and makes it the current one.
func (s *Engine) openRegistration() *peers.Agent {
	reg, err := s.client.Register(peers.AgentOptions{
		Name:            s.stored.Name,
		StableID:        s.stored.ID,
		FileNoticeTools: "/accept and /decline",
		Store:           s.store,
		OnState:         s.onState,
		OnRegistered:    s.onComplete,
		OnMembership:    s.onMembership,
		OnDropped:       s.onDropped,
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
func (s *Engine) reopenLoop() {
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

func (s *Engine) reopen() {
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
	s.openRegistration()
}

// onComplete joins the stored default topics the session has not settled on
// the first completion of a first run when both auto-join switches allow it,
// then checks for the no-topic notice. Each join is conditional on the topic
// still being pending inside the adapter's topic-operation lock, so a join or
// leave that ran earlier is not undone.
func (s *Engine) onComplete(ctx context.Context, r *peers.Agent, first bool, autoJoin bool) {
	s.completeMu.Lock()
	runFirst := first && !s.anyCompletion
	s.anyCompletion = true
	s.completeMu.Unlock()

	if s.first && runFirst {
		for _, name := range s.defaults.Automatic(autoJoin) {
			joined, err := r.JoinIf(ctx, peers.Topic{Name: name}, func() bool { return s.defaultJoinWanted(name) })
			if err != nil {
				s.warn(renderError(leadingPhrase(OpJoin), errorExplanation(err), errorCodeNameOf(err)))
				continue
			}
			if joined {
				s.settleDefaultJoin(name)
			}
		}
	}
	s.checkFirstRegistrationNoTopic()
}

// onMembership follows the topic-memory change for the no-topic notice. The
// runtime has already saved the membership through the store.
func (s *Engine) onMembership(topics []peers.Topic) {
	select {
	case <-s.doneCh:
		return
	default:
	}
	s.membershipChanged(chatTopics(topics))
}

// membershipChanged updates the memory mirror and writes the no-topic notice
// when the change left it empty after it held a topic. A change made during a
// join or leave is deferred: that operation writes the notice after its
// result, so it never precedes the result.
func (s *Engine) membershipChanged(topics []Topic) {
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
func (s *Engine) checkFirstRegistrationNoTopic() {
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
		err = s.events.NoTopic(s.stored.DefaultTopics)
	}
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}
}

// flushNoTopicLocked writes a notice a membership change deferred to the
// operation whose result was just written. The caller holds the output lock and
// has ended the membership operation.
func (s *Engine) flushNoTopicLocked() error {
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
	return s.events.NoTopic(s.stored.DefaultTopics)
}

// writeNoTopic writes the no-topic notice for a membership change under the
// output lock, after the run's registered state has been shown.
func (s *Engine) writeNoTopic() {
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
		err = s.events.NoTopic(s.stored.DefaultTopics)
	}
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}
}

// waitRegistered waits until the run's registered state has been shown or the
// run has ended, and reports whether the run is still active.
func (s *Engine) waitRegistered() bool {
	select {
	case <-s.registeredCh:
		return !s.ended()
	case <-s.doneCh:
		return false
	}
}

// ended reports whether the run has ended.
func (s *Engine) ended() bool {
	select {
	case <-s.doneCh:
		return true
	default:
		return false
	}
}

// memoryTopics returns the topic memory as the membership hook last delivered
// it.
func (s *Engine) memoryTopics() []Topic {
	s.memMu.Lock()
	defer s.memMu.Unlock()
	return append([]Topic(nil), s.mem...)
}

// defaultJoinWanted reports whether the automatic join should still join name:
// no operation has settled it and the session is not in it. It runs inside the
// adapter's topic-operation lock, after the lock is held, so a join or leave
// that settled the topic has already removed it, and the memory mirror holds
// every earlier membership change.
func (s *Engine) defaultJoinWanted(name string) bool {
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
func (s *Engine) settleDefaultJoin(names ...string) {
	s.defaultJoinMu.Lock()
	for _, name := range names {
		delete(s.pendingDefaults, name)
	}
	s.defaultJoinMu.Unlock()
}

func (s *Engine) beginMembershipOp() {
	s.memMu.Lock()
	s.membershipOps++
	s.memMu.Unlock()
}

func (s *Engine) endMembershipOp() {
	s.memMu.Lock()
	s.membershipOps--
	s.memMu.Unlock()
}

// onDropped shows a topic the runtime removed after a definite refusal to
// rejoin it, with the Broker's text, unless the run has ended. The hook fires
// before the membership change, so the warning precedes the session file
// rewrite.
func (s *Engine) onDropped(name string, err error) {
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

func (s *Engine) warn(text string) {
	s.outputMu.Lock()
	err := s.events.Warning(text)
	s.outputMu.Unlock()
	if err != nil {
		s.fail(err)
	}
}

func runStateFor(st peers.State) RunState {
	switch st.Phase {
	case peers.Registered:
		return RunState{Registered: true, Address: st.Address}
	case peers.Waiting:
		return RunState{Reason: waitingReason(st)}
	case peers.Connecting:
		return RunState{Reason: connectingReason(st)}
	case peers.Refused:
		return RunState{Reason: refusalReason(st), Refused: true}
	}
	return RunState{}
}

// ConnectingFallback is the reason shown while the program is connecting and
// has no more specific text.
const ConnectingFallback = "connecting to the Broker"

func connectingReason(st peers.State) string {
	if reason := refusalReason(st); reason != "" {
		return reason
	}
	var pe *peers.Error
	if st.Err != nil && !errors.As(st.Err, &pe) {
		return st.Err.Error()
	}
	return ConnectingFallback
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
