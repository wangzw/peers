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
