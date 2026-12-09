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

func TestRunArgsFollowTheRelease(t *testing.T) {
	cases := []struct {
		release  string
		run      []string
		relayRun []string
	}{
		{"", []string{"run"}, []string{"run"}},
		{"v0.10.0", []string{"service", "run"}, []string{"service", "run", "--relay"}},
		{"0.10.0", []string{"service", "run"}, []string{"service", "run", "--relay"}},
		{"v0.11.0", []string{"run"}, []string{"run"}},
		{"v0.11.0-rc1", []string{"run"}, []string{"run"}},
		{"v1.0.0", []string{"run"}, []string{"run"}},
		{"v0.5.0", []string{"service", "run"}, []string{"service", "run", "--relay"}},
	}
	for _, c := range cases {
		if got := RunArgs(c.release); !slices.Equal(got, c.run) {
			t.Errorf("RunArgs(%q) = %q, want %q", c.release, got, c.run)
		}
		if got := RelayRunArgs(c.release); !slices.Equal(got, c.relayRun) {
			t.Errorf("RelayRunArgs(%q) = %q, want %q", c.release, got, c.relayRun)
		}
	}
}
