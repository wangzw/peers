package localpb

import (
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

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

// TestBrokerInfoReachabilityFields pins BrokerInfo's reachability fields and
// the PeerReachability enum they use. The design fixes these names, numbers
// and types, so any change must fail here.
func TestBrokerInfoReachabilityFields(t *testing.T) {
	fields := (&BrokerInfo{}).ProtoReflect().Descriptor().Fields()
	cases := []struct {
		number   protoreflect.FieldNumber
		name     protoreflect.Name
		kind     protoreflect.Kind
		typeName protoreflect.FullName
	}{
		{11, "reachability", protoreflect.EnumKind, "internal.broker.localpb.PeerReachability"},
		{12, "reachability_since", protoreflect.MessageKind, "google.protobuf.Timestamp"},
	}
	for _, tc := range cases {
		fd := fields.ByNumber(tc.number)
		if fd == nil {
			t.Errorf("BrokerInfo field %d not found", tc.number)
			continue
		}
		if got := fd.Name(); got != tc.name {
			t.Errorf("field %d name = %s, want %s", tc.number, got, tc.name)
		}
		if got := fd.Kind(); got != tc.kind {
			t.Errorf("%s kind = %s, want %s", tc.name, got, tc.kind)
		}
		switch tc.kind {
		case protoreflect.EnumKind:
			if got := fd.Enum().FullName(); got != tc.typeName {
				t.Errorf("%s enum type = %s, want %s", tc.name, got, tc.typeName)
			}
		case protoreflect.MessageKind:
			if got := fd.Message().FullName(); got != tc.typeName {
				t.Errorf("%s message type = %s, want %s", tc.name, got, tc.typeName)
			}
		}
	}

	et, err := protoregistry.GlobalTypes.FindEnumByName("internal.broker.localpb.PeerReachability")
	if err != nil {
		t.Fatalf("PeerReachability enum not registered: %v", err)
	}
	want := []struct {
		name   protoreflect.Name
		number protoreflect.EnumNumber
	}{
		{"PEER_REACHABILITY_UNSPECIFIED", 0},
		{"PEER_REACHABILITY_CONNECTED", 1},
		{"PEER_REACHABILITY_RECONNECTING", 2},
		{"PEER_REACHABILITY_UNREACHABLE", 3},
	}
	values := et.Descriptor().Values()
	if got := values.Len(); got != len(want) {
		t.Fatalf("enum value count = %d, want %d", got, len(want))
	}
	for _, w := range want {
		vd := values.ByName(w.name)
		if vd == nil {
			t.Errorf("enum value %s not found", w.name)
			continue
		}
		if got := vd.Number(); got != w.number {
			t.Errorf("%s number = %d, want %d", w.name, got, w.number)
		}
	}
}

// TestBrokerStatusNames checks the name of each Broker status, including unset
// and unknown values.
func TestBrokerStatusNames(t *testing.T) {
	cases := []struct {
		status BrokerStatus
		name   string
	}{
		{BrokerStatus_BROKER_STATUS_CONNECTED, "connected"},
		{BrokerStatus_BROKER_STATUS_CONNECTABLE, "connectable"},
		{BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE, "not_directly_reachable"},
		{BrokerStatus_BROKER_STATUS_UNSPECIFIED, ""},
		{BrokerStatus(99), ""},
	}
	for _, tc := range cases {
		if got := BrokerStatusName(tc.status); got != tc.name {
			t.Errorf("BrokerStatusName(%v) = %q, want %q", tc.status, got, tc.name)
		}
	}
}

// TestPeerRoleNames checks the name of each peer role, including unset and
// unknown values.
func TestPeerRoleNames(t *testing.T) {
	cases := []struct {
		role PeerRole
		name string
	}{
		{PeerRole_PEER_ROLE_DIALER, "dialer"},
		{PeerRole_PEER_ROLE_ACCEPTOR, "acceptor"},
		{PeerRole_PEER_ROLE_UNSPECIFIED, ""},
		{PeerRole(99), ""},
	}
	for _, tc := range cases {
		if got := PeerRoleName(tc.role); got != tc.name {
			t.Errorf("PeerRoleName(%v) = %q, want %q", tc.role, got, tc.name)
		}
	}
}

// TestLinkStateNames checks the name of each link state, including unset and
// unknown values.
func TestLinkStateNames(t *testing.T) {
	cases := []struct {
		state LinkState
		name  string
	}{
		{LinkState_LINK_STATE_DIALING, "dialing"},
		{LinkState_LINK_STATE_WAITING, "waiting"},
		{LinkState_LINK_STATE_HANDSHAKING, "handshaking"},
		{LinkState_LINK_STATE_ESTABLISHED, "established"},
		{LinkState_LINK_STATE_BACKOFF, "backoff"},
		{LinkState_LINK_STATE_REJECTED, "rejected"},
		{LinkState_LINK_STATE_STOPPED, "stopped"},
		{LinkState_LINK_STATE_UNSPECIFIED, ""},
		{LinkState(99), ""},
	}
	for _, tc := range cases {
		if got := LinkStateName(tc.state); got != tc.name {
			t.Errorf("LinkStateName(%v) = %q, want %q", tc.state, got, tc.name)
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

// TestPeerReachabilityNames checks the name of each peer reachability state,
// including unset and unknown values.
func TestPeerReachabilityNames(t *testing.T) {
	cases := []struct {
		state PeerReachability
		name  string
	}{
		{PeerReachability_PEER_REACHABILITY_CONNECTED, "connected"},
		{PeerReachability_PEER_REACHABILITY_RECONNECTING, "reconnecting"},
		{PeerReachability_PEER_REACHABILITY_UNREACHABLE, "unreachable"},
		{PeerReachability_PEER_REACHABILITY_UNSPECIFIED, ""},
		{PeerReachability(99), ""},
	}
	for _, tc := range cases {
		if got := PeerReachabilityName(tc.state); got != tc.name {
			t.Errorf("PeerReachabilityName(%v) = %q, want %q", tc.state, got, tc.name)
		}
	}
}
