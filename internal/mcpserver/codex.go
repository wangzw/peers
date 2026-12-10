package mcpserver

import (
	"log/slog"
	"path/filepath"
	"strings"

	"github.com/wangzw/peers/pkg/peers/envelope"
)

// AgentTypeCodex is the --agent-type value for a Codex CLI session.
const AgentTypeCodex = "codex"

// codexSpec is the agent type that serves a Codex CLI session. It learns which
// session it serves from the thread id carried by the session's tool calls.
var codexSpec = agentTypeSpec{
	name:               AgentTypeCodex,
	timing:             registerOnFirstToolCall,
	sessionScope:       sessionPerIdentity,
	instructions:       instructionsForCodex,
	identityFromCall:   codexIdentityFromCall,
	newWriter:          codexWriter,
	noCallIdentityText: "Codex sent no thread id with this tool call, so this session cannot register",
}

// codexWriter returns the writer that queues deliveries into the registered
// Codex thread. A nil warnings shares the process's warning state, so an
// unusable control socket is reported once per MCP server process.
func codexWriter(env typeEnv, id identity, log *slog.Logger) deliveryWriter {
	return newCodexQueueWriter(env, id, log, nil)
}

// codexIdentityFromCall reads the Codex thread id from a tool call's _meta. A
// value that is not a canonical UUID is missing, because the value is later
// passed as a thread id and --thread also accepts a session name.
func codexIdentityFromCall(meta map[string]any, env typeEnv) (identity, bool) {
	threadID, ok := meta["threadId"].(string)
	if !ok || !isCanonicalUUID(threadID) {
		return identity{}, false
	}
	return identity{
		name:     codexName(env.workDir),
		stableID: AgentTypeCodex + ":" + strings.ToLower(threadID),
	}, true
}

// codexName returns the agent name for a working directory: the base name
// normalized and checked by the envelope rules, or codex when the directory is
// unknown or the result fails them. The root directory has no base name of its
// own, so it counts as unknown.
func codexName(workDir string) string {
	if workDir == "" {
		return AgentTypeCodex
	}
	base := filepath.Base(workDir)
	if base == string(filepath.Separator) {
		return AgentTypeCodex
	}
	name := envelope.NormalizeName(base)
	if envelope.CheckName(name) != nil {
		return AgentTypeCodex
	}
	return name
}

// isCanonicalUUID reports whether s is the 8-4-4-4-12 hex form of a UUID, in
// either case.
func isCanonicalUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		switch i {
		case 8, 13, 18, 23:
			if s[i] != '-' {
				return false
			}
		default:
			if !isHexDigit(s[i]) {
				return false
			}
		}
	}
	return true
}

// isHexDigit reports whether c is an ASCII hexadecimal digit.
func isHexDigit(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}
