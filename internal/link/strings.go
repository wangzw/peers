package link

// String returns the lowercase phase name used in logs and status details.
func (p Phase) String() string {
	switch p {
	case PhaseNone:
		return "none"
	case PhaseDialing:
		return "dialing"
	case PhaseWaiting:
		return "waiting"
	case PhaseHandshaking:
		return "handshaking"
	case PhaseEstablished:
		return "established"
	case PhaseBackoff:
		return "backoff"
	case PhaseRejected:
		return "rejected"
	case PhaseStopped:
		return "stopped"
	default:
		return "unknown"
	}
}

// String returns the lowercase reason of a refused KindDataOpen, used in logs
// and error text.
func (r DataRefusal) String() string {
	switch r {
	case DataRefused:
		return "refused"
	case DataBusy:
		return "busy"
	default:
		return "unknown"
	}
}

// String returns the lowercase failure-reason name used in logs and audit
// details.
func (r FailReason) String() string {
	switch r {
	case FailNone:
		return "none"
	case FailUnreachable:
		return "unreachable"
	case FailRoleMismatch:
		return "role_mismatch"
	case FailVersionIncompatible:
		return "version_incompatible"
	case FailNotAPeer:
		return "not_a_peer"
	case FailQueueFull:
		return "queue_full"
	case FailConnectionLost:
		return "connection_lost"
	case FailProtocol:
		return "protocol"
	case FailInboundLimit:
		return "inbound_limit"
	case FailBothAcceptors:
		return "both_acceptors"
	case failMovedToDirect:
		return "moved_to_direct"
	case failDuplicate:
		return "duplicate"
	case failOldDialerRoleMismatch:
		return "old_dialer_role_mismatch"
	default:
		return "unknown"
	}
}
