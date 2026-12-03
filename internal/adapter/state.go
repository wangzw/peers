package adapter

import (
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
)

// Phase is the phase of one registration handle.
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
)

// State is the runtime's report of one registration handle. The fields not
// named for a phase are zero.
type State struct {
	// Phase is the handle's phase.
	Phase Phase
	// Unavailable explains why the last attempt had no usable Broker
	// connection in Connecting; nil otherwise.
	Unavailable *localclient.Unavailable
	// Refusal is the Broker's refusal with a code other than invalid_argument
	// and permission_denied, or the runtime's version_mismatch for an earlier
	// Broker, in Connecting; the Broker's refusal in Refused; nil otherwise.
	Refusal *localpb.ErrorDetail
	// Problem is the Broker's not_registered event in Waiting; nil otherwise.
	Problem *localpb.RegistrationProblem
	// AgentID is the agent ID from registration_complete in Registered.
	AgentID string
	// Address is the agent address from registration_complete in Registered,
	// replaced by each agent_changed.
	Address string
	// AutoJoin is the Broker's automatic-join setting from
	// registration_complete in Registered.
	AutoJoin bool
}

func versionMismatchDetail() *localpb.ErrorDetail {
	return &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
		Message: "the running Broker is an older peers than this adapter; restart it with the installed peers",
	}
}

func stateEqual(a, b State) bool {
	if a.Phase != b.Phase || a.AgentID != b.AgentID || a.Address != b.Address || a.AutoJoin != b.AutoJoin {
		return false
	}
	if !unavailableEqual(a.Unavailable, b.Unavailable) {
		return false
	}
	if !errorDetailEqual(a.Refusal, b.Refusal) {
		return false
	}
	return registrationProblemEqual(a.Problem, b.Problem)
}

func unavailableEqual(a, b *localclient.Unavailable) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Phase == b.Phase && a.Detail == b.Detail && a.Remedy == b.Remedy
}

func errorDetailEqual(a, b *localpb.ErrorDetail) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return proto.Equal(a, b)
}

func registrationProblemEqual(a, b *localpb.RegistrationProblem) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return proto.Equal(a, b)
}
