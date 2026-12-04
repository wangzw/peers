package node

import (
	"slices"
	"testing"
)

func TestMCPArgsFollowTheRelease(t *testing.T) {
	cases := []struct {
		release string
		want    []string
	}{
		{"", []string{"mcp", "--agent-type", "claude-code"}},
		{"v0.6.3", []string{"mcp"}},
		{"0.6.3", []string{"mcp"}},
		{"v0.7.0", []string{"mcp", "--agent-type", "claude-code"}},
		{"v0.7.0-rc1", []string{"mcp", "--agent-type", "claude-code"}},
		{"v1.0.0", []string{"mcp", "--agent-type", "claude-code"}},
	}
	for _, c := range cases {
		if got := MCPArgs(c.release); !slices.Equal(got, c.want) {
			t.Errorf("MCPArgs(%q) = %q, want %q", c.release, got, c.want)
		}
	}
}
