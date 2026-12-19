package peers

import (
	"reflect"
	"strings"
	"time"

	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Phase is the phase of one agent.
type Phase int

const (
	// Connecting means no registration is in effect and none is refused.
	Connecting Phase = iota + 1
	// Waiting means the Broker runs with diagnostics only and holds the stream
	// open.
	Waiting
	// Registered means registration_complete arrived and the agent exists.
	Registered
	// Refused means the Broker refused the statement with invalid_argument or
	// permission_denied.
	Refused
	// Closed means the program closed the agent.
	Closed
)

// State is the agent's observable state. The fields not named for a phase are
// zero.
type State struct {
	// Phase is the agent's phase.
	Phase Phase
	// Err explains the phase: a *localclient.Unavailable while the Broker
	// cannot be reached, a *Error for a Broker refusal or a not_registered
	// answer, and nil otherwise. A local interface version mismatch takes one of
	// two shapes that both match ErrVersionMismatch with errors.Is: a reason
	// wrapping a *localclient.Unavailable when the Broker speaks another local
	// protocol version, or an *Error of code version_mismatch when the Broker
	// answers RegisterAgent as unimplemented.
	Err error
	// AgentID is the agent ID from registration_complete in Registered.
	AgentID string
	// Address is the agent address from registration_complete in Registered,
	// replaced by each agent_changed.
	Address string
	// UniqueAddress is the agent's unique address from registration_complete in
	// Registered, replaced by each agent_changed that carries one.
	UniqueAddress string
	// AutoJoin is the Broker's automatic-join setting from
	// registration_complete in Registered.
	AutoJoin bool
	// SenderField is the agent's sender field from registration_complete in
	// Registered, replaced by each agent_changed that carries one.
	SenderField string
	// SessionScanInterval is the Broker's session scan interval from
	// registration_complete in Registered. It is set in the state update that
	// enters Registered, before OnRegistered for that completion runs, and is
	// kept through an agent_changed in Registered. It is zero in every other
	// phase, before the first completion, and after a completion whose interval
	// is absent, invalid or not positive. The SDK does not act on it.
	SessionScanInterval time.Duration
}

// mismatchError reports an incompatible local interface version while keeping
// the Connector's *Unavailable reachable through errors.As.
type mismatchError struct {
	unavailable *localclient.Unavailable
}

func (e *mismatchError) Error() string { return e.unavailable.Error() }
func (e *mismatchError) Unwrap() error { return e.unavailable }
func (e *mismatchError) Is(target error) bool {
	return target == ErrVersionMismatch
}

func versionMismatchDetail() *localpb.ErrorDetail {
	return &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
		Message: "the running Broker is an older peers than this adapter; restart it with the installed peers",
	}
}

// waitingError builds the reason an agent carries while the Broker runs with
// diagnostics only.
func waitingError(problem *localpb.RegistrationProblem) *Error {
	code := CodeNotRegistered
	if problem.GetReason() == localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED {
		code = CodeBrokerDegraded
	}
	reason := ""
	if problem != nil && problem.GetReason() != localpb.NotRegisteredReason_NOT_REGISTERED_REASON_UNSPECIFIED {
		reason = reasonName(problem.GetReason())
	}
	return &Error{Code: code, Reason: reason, Message: problem.GetDetail()}
}

// reasonName renders a not_registered reason as the local interface spells it
// after NOT_REGISTERED_REASON_, lowercased.
func reasonName(r localpb.NotRegisteredReason) string {
	if r == localpb.NotRegisteredReason_NOT_REGISTERED_REASON_UNSPECIFIED {
		return ""
	}
	return strings.ToLower(strings.TrimPrefix(r.String(), "NOT_REGISTERED_REASON_"))
}

func stateEqual(a, b State) bool {
	if a.Phase != b.Phase || a.AgentID != b.AgentID || a.Address != b.Address ||
		a.UniqueAddress != b.UniqueAddress || a.AutoJoin != b.AutoJoin ||
		a.SenderField != b.SenderField || a.SessionScanInterval != b.SessionScanInterval {
		return false
	}
	return errorEqual(a.Err, b.Err)
}

// errorEqual reports whether two state reasons are the same error. It compares
// the fields the runtime varies, so a change the rendered text would hide, such
// as a different not_registered reason with the same detail, is still a change.
func errorEqual(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch x := a.(type) {
	case *localclient.Unavailable:
		y, ok := b.(*localclient.Unavailable)
		return ok && x.Phase == y.Phase && x.Detail == y.Detail && x.Remedy == y.Remedy
	case *mismatchError:
		y, ok := b.(*mismatchError)
		return ok && errorEqual(x.unavailable, y.unavailable)
	case *Error:
		y, ok := b.(*Error)
		return ok && x.Code == y.Code && x.Reason == y.Reason && x.Message == y.Message &&
			x.Broker == y.Broker && x.RelayReason == y.RelayReason
	}
	return reflect.TypeOf(a) == reflect.TypeOf(b) && a.Error() == b.Error()
}
