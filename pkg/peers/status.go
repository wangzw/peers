package peers

import "github.com/wangzw/peers/pkg/peers/localpb"

// Status is an agent's reported status. The zero value, StatusUnset, declares
// no status at all; StatusUnknown declares the status the Broker calls
// AGENT_STATUS_UNSPECIFIED.
type Status int

const (
	StatusUnset Status = iota
	StatusUnknown
	StatusIdle
	StatusBusy
	StatusWaiting
	StatusShell
)

// statusFromProto converts a wire status; nil is StatusUnset and
// AGENT_STATUS_UNSPECIFIED is StatusUnknown.
func statusFromProto(s *localpb.AgentStatus) Status {
	if s == nil {
		return StatusUnset
	}
	switch *s {
	case localpb.AgentStatus_AGENT_STATUS_IDLE:
		return StatusIdle
	case localpb.AgentStatus_AGENT_STATUS_BUSY:
		return StatusBusy
	case localpb.AgentStatus_AGENT_STATUS_WAITING:
		return StatusWaiting
	case localpb.AgentStatus_AGENT_STATUS_SHELL:
		return StatusShell
	default:
		return StatusUnknown
	}
}

// registrationStatus converts a status stated at registration; StatusUnset
// states none and every other value is present.
func registrationStatus(s Status) *localpb.AgentStatus {
	if s == StatusUnset {
		return nil
	}
	return reportStatus(s)
}

// reportStatus converts a status a program reports through SetStatus;
// StatusUnset reports AGENT_STATUS_UNSPECIFIED.
func reportStatus(s Status) *localpb.AgentStatus {
	var v localpb.AgentStatus
	switch s {
	case StatusIdle:
		v = localpb.AgentStatus_AGENT_STATUS_IDLE
	case StatusBusy:
		v = localpb.AgentStatus_AGENT_STATUS_BUSY
	case StatusWaiting:
		v = localpb.AgentStatus_AGENT_STATUS_WAITING
	case StatusShell:
		v = localpb.AgentStatus_AGENT_STATUS_SHELL
	default:
		v = localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED
	}
	return &v
}
