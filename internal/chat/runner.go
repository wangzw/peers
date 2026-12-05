package chat

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/localclient"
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
	client   *adapter.Client
	frontend frontend
	first    bool
	defaults adapter.DefaultTopicsResult

	ctx    context.Context
	cancel context.CancelFunc

	outputMu sync.Mutex
	stateMu  sync.Mutex
	state    adapter.State

	haveState bool
	lastState runState

	completeMu    sync.Mutex
	anyCompletion bool

	regMu   sync.Mutex
	reg     *adapter.Registration
	stopped bool

	refusedCh chan struct{}

	endOnce sync.Once
	doneCh  chan struct{}

	errMu  sync.Mutex
	runErr error
}

var _ adapter.Handler = (*session)(nil)

// newSession returns a session that will run running through connector. first
// reports that this run created the session; defaults is the creation-time
// default-topic lookup, unused on resumption.
func newSession(r *Running, connector *localclient.Connector, f frontend, first bool, defaults adapter.DefaultTopicsResult) *session {
	return &session{
		running:   r,
		stored:    r.Session(),
		client:    adapter.NewClient(connector, slog.New(slog.DiscardHandler)),
		frontend:  f,
		first:     first,
		defaults:  defaults,
		refusedCh: make(chan struct{}, 1),
		doneCh:    make(chan struct{}),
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
// lock.
func (s *session) do(ctx context.Context, op operation) {
	select {
	case <-s.doneCh:
		return
	default:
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

// State reports one registration state change.
func (s *session) State(st adapter.State) {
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

	if st.Phase == adapter.Refused {
		select {
		case s.refusedCh <- struct{}{}:
		default:
		}
	}
}

// Deliver shows one arriving message, records it and reports its outcome.
func (s *session) Deliver(_ context.Context, d adapter.Delivery) adapter.Outcome {
	at := time.Now().UTC().Truncate(time.Millisecond)
	s.outputMu.Lock()
	wrote, err := s.frontend.message(d.Sender, d.Text, at)
	if err != nil {
		s.outputMu.Unlock()
		s.fail(err)
		if wrote {
			return adapter.Uncertain
		}
		return adapter.NotAccepted
	}
	if appendErr := s.running.Append(Record{At: at, Dir: DirIn, Peer: d.Sender, Text: d.Text}); appendErr != nil {
		if warnErr := s.frontend.warning(appendErr.Error()); warnErr != nil {
			s.outputMu.Unlock()
			s.fail(warnErr)
			return adapter.Accepted
		}
	}
	s.outputMu.Unlock()
	return adapter.Accepted
}

// openRegistration opens a registration handle and makes it the current one.
func (s *session) openRegistration(topics []Topic) *adapter.Registration {
	reg := s.client.Open(
		adapter.Statement{Name: s.stored.Name, StableID: s.stored.ID},
		s,
		adapter.Options{
			Topics:       adapterTopics(topics),
			OnComplete:   s.onComplete,
			OnMembership: s.onMembership,
			OnDropped:    s.onDropped,
		},
	)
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
	s.openRegistration(s.running.Session().Topics)
}

// onComplete joins the stored default topics on the first completion of a
// first run when both auto-join switches allow it.
func (s *session) onComplete(ctx context.Context, r *adapter.Registration, first bool, autoJoin bool) {
	s.completeMu.Lock()
	runFirst := first && !s.anyCompletion
	s.anyCompletion = true
	s.completeMu.Unlock()

	if !s.first || !runFirst {
		return
	}
	joined := make(map[string]bool)
	for _, t := range s.running.Session().Topics {
		joined[t.Name] = true
	}
	for _, name := range s.defaults.Automatic(autoJoin) {
		if joined[name] {
			continue
		}
		if _, err := r.Join(ctx, name, false, ""); err != nil {
			s.warn(renderError(leadingPhrase(opJoin), errorExplanation(err), errorCodeNameOf(err)))
		}
	}
}

// onMembership stores every topic-memory change in the session file.
func (s *session) onMembership(topics []adapter.Topic) {
	select {
	case <-s.doneCh:
		return
	default:
	}
	if err := s.running.SaveTopics(chatTopics(topics)); err != nil {
		s.warn(err.Error())
	}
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

func runStateFor(st adapter.State) runState {
	switch st.Phase {
	case adapter.Registered:
		return runState{Registered: true, Address: st.Address}
	case adapter.Waiting:
		return runState{Reason: waitingReason(st)}
	case adapter.Connecting:
		return runState{Reason: connectingReason(st)}
	case adapter.Refused:
		return runState{Reason: refusalReason(st), Refused: true}
	}
	return runState{}
}

// connectingFallback is the reason shown while the program is connecting and
// has no more specific text.
const connectingFallback = "connecting to the Broker"

func connectingReason(st adapter.State) string {
	if st.Unavailable != nil {
		return st.Unavailable.Error()
	}
	if reason := refusalReason(st); reason != "" {
		return reason
	}
	return connectingFallback
}

func refusalReason(st adapter.State) string {
	if st.Refusal != nil {
		return st.Refusal.GetMessage()
	}
	return ""
}

func waitingReason(st adapter.State) string {
	if st.Problem != nil {
		if detail := st.Problem.GetDetail(); detail != "" {
			return detail
		}
	}
	return "the Broker runs with diagnostics only"
}

func adapterTopics(topics []Topic) []adapter.Topic {
	if topics == nil {
		return nil
	}
	out := make([]adapter.Topic, len(topics))
	for i, t := range topics {
		out[i] = adapter.Topic(t)
	}
	return out
}

func chatTopics(topics []adapter.Topic) []Topic {
	if topics == nil {
		return nil
	}
	out := make([]Topic, len(topics))
	for i, t := range topics {
		out[i] = Topic(t)
	}
	return out
}
