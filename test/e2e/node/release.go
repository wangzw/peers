package node

import (
	"strconv"
	"strings"
)

// agentTypeRelease is the first peers release whose mcp subcommand accepts
// --agent-type. A session on an earlier release starts the subcommand without
// it, because that release refuses the unknown flag.
const (
	agentTypeReleaseMajor = 0
	agentTypeReleaseMinor = 7
)

// ReleaseEnv names the environment variable that tells a resident node agent
// which peers release its binary runs. The harness sets it on a release image;
// the working tree's image leaves it unset.
const ReleaseEnv = "PEERS_E2E_RELEASE"

// MCPArgs returns the arguments that start the mcp subcommand on release for a
// Claude Code session. An empty release means the working tree under test, which
// accepts --agent-type.
func MCPArgs(release string) []string {
	return MCPArgsFor(release, "claude-code")
}

// MCPArgsFor returns the arguments that start the mcp subcommand on release for
// an agent type. A release before --agent-type starts the subcommand without it.
func MCPArgsFor(release, agentType string) []string {
	if beforeAgentType(release) {
		return []string{"mcp"}
	}
	return []string{"mcp", "--agent-type", agentType}
}

// CodexMCPArgs returns the arguments that start the mcp subcommand for a Codex
// CLI session. Codex support postdates the --agent-type flag, so the working
// tree always accepts it.
func CodexMCPArgs() []string {
	return []string{"mcp", "--agent-type", "codex"}
}

// programNamesRelease is the first peers release that runs the Broker and relay
// service commands under the peers-broker and peers-relay program names. An
// earlier release takes the old service commands, and the working tree takes
// the program names.
const (
	programNamesReleaseMajor = 0
	programNamesReleaseMinor = 11
)

// RunArgs returns the words that start the Broker process on release, after
// the binary's path: "run" on the working tree and on releases that know the
// program names, and "service run" before them.
func RunArgs(release string) []string {
	if beforeProgramNames(release) {
		return []string{"service", "run"}
	}
	return []string{"run"}
}

// RelayRunArgs returns the words that start the relay process on release:
// "run" on the working tree and on releases that know the program names, and
// "service run --relay" before them.
func RelayRunArgs(release string) []string {
	if beforeProgramNames(release) {
		return []string{"service", "run", "--relay"}
	}
	return []string{"run"}
}

// beforeProgramNames reports whether release predates the program names. A
// release the parse does not recognize is assumed to know them, so only a known
// earlier release takes the old words.
func beforeProgramNames(release string) bool {
	release = strings.TrimPrefix(release, "v")
	if release == "" {
		return false
	}
	parts := strings.SplitN(release, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return false
	}
	if major != programNamesReleaseMajor {
		return major < programNamesReleaseMajor
	}
	return minor < programNamesReleaseMinor
}

// beforeAgentType reports whether release predates the --agent-type flag. A
// release the parse does not recognize is assumed to accept the flag, so only
// a known earlier release drops it.
func beforeAgentType(release string) bool {
	release = strings.TrimPrefix(release, "v")
	if release == "" {
		return false
	}
	parts := strings.SplitN(release, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return false
	}
	if major != agentTypeReleaseMajor {
		return major < agentTypeReleaseMajor
	}
	return minor < agentTypeReleaseMinor
}
