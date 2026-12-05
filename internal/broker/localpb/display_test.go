package localpb

import "testing"

// TestDegradedLevelNames checks the tool-result and terminal names of each
// degraded level, including unset and unknown values.
func TestDegradedLevelNames(t *testing.T) {
	cases := []struct {
		level DegradedLevel
		name  string
		label string
	}{
		{DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY, "local_only", "local only"},
		{DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY, "diagnostics_only", "diagnostics only"},
		{DegradedLevel_DEGRADED_LEVEL_UNSPECIFIED, "unspecified", "unspecified"},
		{DegradedLevel(99), "unspecified", "unspecified"},
	}
	for _, tc := range cases {
		if got := DegradedLevelName(tc.level); got != tc.name {
			t.Errorf("DegradedLevelName(%v) = %q, want %q", tc.level, got, tc.name)
		}
		if got := DegradedLevelLabel(tc.level); got != tc.label {
			t.Errorf("DegradedLevelLabel(%v) = %q, want %q", tc.level, got, tc.label)
		}
	}
}

// TestRelayStateNames checks the name of each relay state, including unset and
// unknown values.
func TestRelayStateNames(t *testing.T) {
	cases := []struct {
		state RelayState
		name  string
	}{
		{RelayState_RELAY_STATE_REGISTERED, "registered"},
		{RelayState_RELAY_STATE_REGISTERING, "registering"},
		{RelayState_RELAY_STATE_REGISTRATION_FAILED, "registration failed"},
		{RelayState_RELAY_STATE_REGISTRATION_OFF, "registration off"},
		{RelayState_RELAY_STATE_UNSPECIFIED, "unspecified"},
		{RelayState(99), "unspecified"},
	}
	for _, tc := range cases {
		if got := RelayStateName(tc.state); got != tc.name {
			t.Errorf("RelayStateName(%v) = %q, want %q", tc.state, got, tc.name)
		}
	}
}

// TestLinkPathNames checks the name of each link path, including unset and
// unknown values.
func TestLinkPathNames(t *testing.T) {
	cases := []struct {
		path LinkPath
		name string
	}{
		{LinkPath_LINK_PATH_DIRECT, "direct"},
		{LinkPath_LINK_PATH_RELAYED, "relayed"},
		{LinkPath_LINK_PATH_UNSPECIFIED, ""},
		{LinkPath(99), ""},
	}
	for _, tc := range cases {
		if got := LinkPathName(tc.path); got != tc.name {
			t.Errorf("LinkPathName(%v) = %q, want %q", tc.path, got, tc.name)
		}
	}
}

// TestConnectLinkOutcomeNames checks the name of each connect link outcome,
// including unset and unknown values.
func TestConnectLinkOutcomeNames(t *testing.T) {
	cases := []struct {
		outcome ConnectLinkOutcome
		name    string
	}{
		{ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED, "established"},
		{ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED, "failed"},
		{ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED, "not_established"},
		{ConnectLinkOutcome_CONNECT_LINK_OUTCOME_UNSPECIFIED, ""},
		{ConnectLinkOutcome(99), ""},
	}
	for _, tc := range cases {
		if got := ConnectLinkOutcomeName(tc.outcome); got != tc.name {
			t.Errorf("ConnectLinkOutcomeName(%v) = %q, want %q", tc.outcome, got, tc.name)
		}
	}
}
