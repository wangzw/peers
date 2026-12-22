package localpb

// DegradedLevelName returns the name tool results carry for level:
// "local_only", "diagnostics_only", or "unspecified" for an unset or unknown
// value.
func DegradedLevelName(level DegradedLevel) string {
	switch level {
	case DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY:
		return "local_only"
	case DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY:
		return "diagnostics_only"
	default:
		return "unspecified"
	}
}

// DegradedLevelLabel returns the words terminal output uses for level.
func DegradedLevelLabel(level DegradedLevel) string {
	switch level {
	case DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY:
		return "local only"
	case DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY:
		return "diagnostics only"
	default:
		return "unspecified"
	}
}

// RelayStateName returns the name tool results and terminal output carry for
// state: "registered", "registering", "registration failed" or "registration
// off", and "unspecified" for an unset or unknown value.
func RelayStateName(state RelayState) string {
	switch state {
	case RelayState_RELAY_STATE_REGISTERED:
		return "registered"
	case RelayState_RELAY_STATE_REGISTERING:
		return "registering"
	case RelayState_RELAY_STATE_REGISTRATION_FAILED:
		return "registration failed"
	case RelayState_RELAY_STATE_REGISTRATION_OFF:
		return "registration off"
	default:
		return "unspecified"
	}
}

// BrokerStatusName returns the name tool results carry for status: "connected",
// "connectable", "not_directly_reachable", or the empty string for an unset or
// unknown value.
func BrokerStatusName(status BrokerStatus) string {
	switch status {
	case BrokerStatus_BROKER_STATUS_CONNECTED:
		return "connected"
	case BrokerStatus_BROKER_STATUS_CONNECTABLE:
		return "connectable"
	case BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE:
		return "not_directly_reachable"
	default:
		return ""
	}
}

// PeerRoleName returns the name tool results carry for role: "dialer",
// "acceptor", or the empty string for an unset or unknown value.
func PeerRoleName(role PeerRole) string {
	switch role {
	case PeerRole_PEER_ROLE_DIALER:
		return "dialer"
	case PeerRole_PEER_ROLE_ACCEPTOR:
		return "acceptor"
	default:
		return ""
	}
}

// LinkStateName returns the name tool results carry for state: "dialing",
// "waiting", "handshaking", "established", "backoff", "rejected", "stopped",
// or the empty string for an unset or unknown value.
func LinkStateName(state LinkState) string {
	switch state {
	case LinkState_LINK_STATE_DIALING:
		return "dialing"
	case LinkState_LINK_STATE_WAITING:
		return "waiting"
	case LinkState_LINK_STATE_HANDSHAKING:
		return "handshaking"
	case LinkState_LINK_STATE_ESTABLISHED:
		return "established"
	case LinkState_LINK_STATE_BACKOFF:
		return "backoff"
	case LinkState_LINK_STATE_REJECTED:
		return "rejected"
	case LinkState_LINK_STATE_STOPPED:
		return "stopped"
	default:
		return ""
	}
}

// LinkPathName returns the name tool results and terminal output carry for
// path: "direct", "relayed", or the empty string for an unset or unknown
// value.
func LinkPathName(path LinkPath) string {
	switch path {
	case LinkPath_LINK_PATH_DIRECT:
		return "direct"
	case LinkPath_LINK_PATH_RELAYED:
		return "relayed"
	default:
		return ""
	}
}

// ConnectLinkOutcomeName returns the name tool results and terminal output
// carry for outcome: "established", "failed", "not_established", or the empty
// string for an unset or unknown value.
func ConnectLinkOutcomeName(outcome ConnectLinkOutcome) string {
	switch outcome {
	case ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED:
		return "established"
	case ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED:
		return "failed"
	case ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED:
		return "not_established"
	default:
		return ""
	}
}

// PeerReachabilityName returns the name tool results and terminal output carry
// for state: "connected", "reconnecting", "unreachable", or the empty string
// for an unset or unknown value.
func PeerReachabilityName(state PeerReachability) string {
	switch state {
	case PeerReachability_PEER_REACHABILITY_CONNECTED:
		return "connected"
	case PeerReachability_PEER_REACHABILITY_RECONNECTING:
		return "reconnecting"
	case PeerReachability_PEER_REACHABILITY_UNREACHABLE:
		return "unreachable"
	default:
		return ""
	}
}
