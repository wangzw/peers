package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Phase is the adapter state a tool call sees. The first six are the states the
// adapter has before a registration exists; the rest mirror the registration
// runtime's phase and the Broker's answers on the stream.
type Phase int

const (
	// PhaseNoSocket means the environment named no inbox socket; the process
	// registers nothing for its life.
	PhaseNoSocket Phase = iota
	// PhaseNoRecord means the registry holds no complete record for the socket.
	PhaseNoRecord
	// PhaseNameUnusable means the record's normalized name fails the name rule;
	// Detail is the rule.
	PhaseNameUnusable
	// PhaseSessionParked means Claude Code marked the session parked in its
	// record; the registration stays closed until the mark is gone.
	PhaseSessionParked
	// PhaseSessionEnded means the record was deleted or now names another socket.
	PhaseSessionEnded
	// PhaseNoCallIdentity means a tool call carried no identity its agent type
	// reads while no registration exists; Detail is the agent type's
	// explanation.
	PhaseNoCallIdentity
	// PhaseStarting means a registration was opened and no attempt has an
	// outcome yet.
	PhaseStarting
	// PhaseUnavailable means the adapter could not reach the Broker; Detail is
	// the whole text shown to the model.
	PhaseUnavailable
	// PhaseNoBroker means no Broker is available for this account.
	PhaseNoBroker
	// PhaseVersionMismatch means Hello found an incompatible local protocol
	// version; Detail names both versions and Remedy says how to fix it.
	PhaseVersionMismatch
	// PhaseEmbeddedFailed means the embedded Broker's startup failed; Detail is
	// the whole text shown to the model.
	PhaseEmbeddedFailed
	// PhaseBrokerRejected means the Broker refused the connection or the
	// registration; Detail is its explanation and RejectCode its code.
	PhaseBrokerRejected
	// PhaseConnected means a registration stream is open. With an empty AgentID
	// the Broker runs degraded; with one the session is registered.
	PhaseConnected
)

// Status is a snapshot of the adapter state a tool call reads.
type Status struct {
	Phase  Phase  // the adapter's state
	Detail string // the phase's explanation text; see the Phase constants
	Remedy string // PhaseVersionMismatch only: the "To fix it, ..." clause
	// Client is the local interface client of the registration's open stream, or
	// the connection opened on demand; nil while neither is available.
	Client        localpb.LocalClient
	AgentID       string                      // non-empty only while registered
	Address       string                      // the agent address; empty until registered
	NotRegistered localpb.NotRegisteredReason // the Broker's not_registered reason, if any
	// NotRegisteredDetail is the Broker's explanation of NotRegistered; empty
	// when the Broker sent none.
	NotRegisteredDetail string
	// RejectCode is the code the Broker gave for a rejection, read only in
	// PhaseBrokerRejected.
	RejectCode localpb.ErrorCode
}

type statusStore struct {
	mu sync.Mutex
	st Status
	// changed is closed and replaced by Update, waking every waiter; nil when
	// nothing waits.
	changed chan struct{}
}

// Get returns a copy of the current Status.
func (s *statusStore) Get() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st
}

// Update calls f while holding the lock and wakes every waiter.
func (s *statusStore) Update(f func(*Status)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(&s.st)
	if s.changed != nil {
		close(s.changed)
		s.changed = nil
	}
}

// wait blocks until done reports true for the stored Status, or until max or
// ctx ends.
func (s *statusStore) wait(ctx context.Context, max time.Duration, done func(Status) bool) {
	ctx, cancel := context.WithTimeout(ctx, max)
	defer cancel()
	for {
		s.mu.Lock()
		if done(s.st) {
			s.mu.Unlock()
			return
		}
		if s.changed == nil {
			s.changed = make(chan struct{})
		}
		ch := s.changed
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

// registrationAccess is what a tool call needs from the registration: its
// state, the session record reread, the Broker connection, and the topic calls
// the runtime owns.
type registrationAccess interface {
	// Status returns the registration's current state.
	Status() Status
	// Refresh rereads the session record now, as a registry event would.
	Refresh()
	// Client returns the connection a tool call that does not need the agent
	// identity uses: the registration's open stream, or a connection opened on
	// demand.
	Client(ctx context.Context) (localpb.LocalClient, error)
	// Join joins a topic through the registration.
	Join(ctx context.Context, name string, public bool, description string) ([]string, error)
	// Leave leaves a topic through the registration.
	Leave(ctx context.Context, name string) ([]string, error)
}

// handlerRPCTimeout bounds one Broker RPC of a tool whose Broker side does no
// network I/O and runs no timer; it equals topicRPCTimeout and
// termcmd.UnaryTimeout.
const handlerRPCTimeout = 10 * time.Second

func withRPCTimeout(ctx context.Context, timeout, fallback time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = fallback
	}
	return context.WithTimeout(ctx, timeout)
}

type handlers struct {
	st     *statusStore
	access registrationAccess
	log    *slog.Logger
	// embedded reports that this process reaches its own embedded Broker, so a
	// pairing key refusal also names the --relay startup option.
	embedded          bool
	sessionTopics     func(context.Context) []string
	rpcTimeout        time.Duration
	listAgentsTimeout time.Duration
	connectTimeout    time.Duration
	sendTimeout       time.Duration
}

// accessFor returns the registration a tool call runs under: the one the
// call-identity middleware resolved for it, or the handlers' fallback, which
// only a test sets.
func (h *handlers) accessFor(ctx context.Context) registrationAccess {
	if access, ok := accessFromCall(ctx); ok {
		return access
	}
	return h.access
}

// statusFor returns the state of the call's registration.
func (h *handlers) statusFor(ctx context.Context) Status {
	if access, ok := accessFromCall(ctx); ok {
		return access.Status()
	}
	if h.st != nil {
		return h.st.Get()
	}
	return Status{Phase: PhaseStarting}
}

// preflight returns the Status a tool call may use, or the error whose text is
// shown to the model when the call must not reach the Broker. Whether the call
// needs the agent identity comes from toolNeedsAgent, the one source of the
// Tools table's Agent column. A call that needs the agent identity rereads the
// session record first and fails at once in any state without a registered
// agent; the other calls use the registration's connection, or one opened on
// demand, in every state.
func (h *handlers) preflight(ctx context.Context, tool string, kind callKind) (Status, error) {
	needAgent := toolNeedsAgent[tool]
	access := h.accessFor(ctx)
	if needAgent && access != nil {
		access.Refresh()
	}
	st := h.statusFor(ctx)
	phrase := openingPhrase(tool, kind)
	if !needAgent {
		if st.Client != nil {
			return st, nil
		}
		if access == nil {
			return st, toolError(phrase, textStarting, localpb.ErrorCode_ERROR_CODE_INTERNAL)
		}
		client, err := access.Client(ctx)
		if err != nil {
			return st, clientError(phrase, err)
		}
		st.Client = client
		return st, nil
	}

	switch st.Phase {
	case PhaseNoSocket:
		return st, toolError(phrase, textNoInboxSocket, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	case PhaseNoRecord:
		return st, toolError(phrase, textNoRecord, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	case PhaseNameUnusable:
		return st, toolError(phrase, fmt.Sprintf(textNameUnusable, st.Detail), localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	case PhaseSessionParked:
		return st, toolError(phrase, textSessionParked, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	case PhaseSessionEnded:
		return st, toolError(phrase, textSessionEnded, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	case PhaseNoCallIdentity:
		body := st.Detail
		if body == "" {
			body = textNoCallIdentity
		}
		return st, toolError(phrase, body, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	case PhaseStarting:
		return st, toolError(phrase, textStarting, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	case PhaseUnavailable:
		body := st.Detail
		if body == "" {
			body = textUnavailableNoReason
		}
		return st, toolError(phrase, body, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	case PhaseNoBroker:
		body := st.Detail
		if body == "" {
			body = localclient.ErrNoBroker.Error()
		}
		return st, toolError(phrase, body, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	case PhaseVersionMismatch:
		return st, toolError(phrase, fmt.Sprintf(textVersionMismatch, st.Detail, st.Remedy), localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH)
	case PhaseEmbeddedFailed:
		return st, toolError(phrase, st.Detail, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	case PhaseBrokerRejected:
		return st, toolError(phrase, st.Detail, st.RejectCode)
	case PhaseConnected:
		if st.AgentID == "" {
			if st.NotRegistered == localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED {
				return st, toolError(phrase, notRegisteredReason(st.NotRegistered, st.NotRegisteredDetail), localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED)
			}
			return st, toolError(phrase, fmt.Sprintf(textNotRegistered, notRegisteredReason(st.NotRegistered, st.NotRegisteredDetail)), localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
		}
		if st.Client == nil {
			return st, toolError(phrase, textStarting, localpb.ErrorCode_ERROR_CODE_INTERNAL)
		}
	}
	return st, nil
}

// clientError renders a failure to obtain a Broker connection for a tool that
// needs no agent identity.
func clientError(phrase string, err error) error {
	var u *localclient.Unavailable
	if errors.As(err, &u) {
		switch u.Phase {
		case localclient.PhaseVersionMismatch:
			return toolError(phrase, fmt.Sprintf(textVersionMismatch, u.Detail, u.Remedy), localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH)
		case localclient.PhaseNoBroker:
			return toolError(phrase, u.Detail, localpb.ErrorCode_ERROR_CODE_INTERNAL)
		default:
			body := u.Detail
			if body == "" {
				body = textUnavailableNoReason
			}
			return toolError(phrase, body, localpb.ErrorCode_ERROR_CODE_INTERNAL)
		}
	}
	return toolError(phrase, err.Error(), localpb.ErrorCode_ERROR_CODE_INTERNAL)
}
