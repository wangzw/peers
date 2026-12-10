package peers

import (
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestStatusConvertsBothWays checks every status through both conversions.
func TestStatusConvertsBothWays(t *testing.T) {
	cases := []struct {
		status   Status
		proto    localpb.AgentStatus
		absent   bool // registrationStatus states none
		reported localpb.AgentStatus
	}{
		{StatusUnset, localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED, true, localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
		{StatusUnknown, localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED, false, localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
		{StatusIdle, localpb.AgentStatus_AGENT_STATUS_IDLE, false, localpb.AgentStatus_AGENT_STATUS_IDLE},
		{StatusBusy, localpb.AgentStatus_AGENT_STATUS_BUSY, false, localpb.AgentStatus_AGENT_STATUS_BUSY},
		{StatusWaiting, localpb.AgentStatus_AGENT_STATUS_WAITING, false, localpb.AgentStatus_AGENT_STATUS_WAITING},
		{StatusShell, localpb.AgentStatus_AGENT_STATUS_SHELL, false, localpb.AgentStatus_AGENT_STATUS_SHELL},
	}
	for _, tc := range cases {
		if tc.status == StatusUnset {
			if got := statusFromProto(nil); got != StatusUnset {
				t.Errorf("statusFromProto(nil) = %v, want StatusUnset", got)
			}
		} else if got := statusFromProto(&tc.proto); got != tc.status {
			t.Errorf("statusFromProto(%v) = %v, want %v", tc.proto, got, tc.status)
		}
		reg := registrationStatus(tc.status)
		if tc.absent {
			if reg != nil {
				t.Errorf("registrationStatus(%v) = %v, want nil", tc.status, reg)
			}
		} else if reg == nil || *reg != tc.proto {
			t.Errorf("registrationStatus(%v) = %v, want %v", tc.status, reg, tc.proto)
		}
		rep := reportStatus(tc.status)
		if rep == nil || *rep != tc.reported {
			t.Errorf("reportStatus(%v) = %v, want %v", tc.status, rep, tc.reported)
		}
	}
}

// TestStatusFromProtoDistinguishesAbsent checks that a nil status is the zero
// value and AGENT_STATUS_UNSPECIFIED is the explicit one.
func TestStatusFromProtoDistinguishesAbsent(t *testing.T) {
	if got := statusFromProto(nil); got != StatusUnset {
		t.Fatalf("statusFromProto(nil) = %v, want StatusUnset", got)
	}
	unspecified := localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED
	if got := statusFromProto(&unspecified); got != StatusUnknown {
		t.Fatalf("statusFromProto(UNSPECIFIED) = %v, want StatusUnknown", got)
	}
}
