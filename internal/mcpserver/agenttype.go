package mcpserver

// AgentTypeClaudeCode is the --agent-type value for a Claude Code session.
const AgentTypeClaudeCode = "claude-code"

// SupportedAgentTypes returns the --agent-type values this server accepts, in
// the order the command's error texts list them. Each call returns a new slice.
func SupportedAgentTypes() []string {
	return []string{AgentTypeClaudeCode}
}
