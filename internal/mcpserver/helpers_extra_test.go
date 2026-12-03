package mcpserver

import (
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// TestAgentStatusNameNames names each agent status in words.
func TestAgentStatusNameNames(t *testing.T) {
	tests := []struct {
		name string
		in   localpb.AgentStatus
		want string
	}{
		{"idle", localpb.AgentStatus_AGENT_STATUS_IDLE, "idle"},
		{"busy", localpb.AgentStatus_AGENT_STATUS_BUSY, "busy"},
		{"waiting", localpb.AgentStatus_AGENT_STATUS_WAITING, "waiting"},
		{"shell", localpb.AgentStatus_AGENT_STATUS_SHELL, "shell"},
		{"unspecified", localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := agentStatusName(tt.in); got != tt.want {
				t.Fatalf("agentStatusName(%v) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}
