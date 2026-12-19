package mcpserver

import (
	"log/slog"
	"os"
	"path/filepath"

	"github.com/wangzw/peers/internal/inbox"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// claudeCodeSpec is the agent type that serves a Claude Code session.
var claudeCodeSpec = agentTypeSpec{
	name:         AgentTypeClaudeCode,
	timing:       registerAtStart,
	instructions: instructionsForClaudeCode,
	start:        startClaudeCode,
	newWriter:    claudeCodeWriter,
}

// identityStatus returns the status id carries, or the unspecified value when
// it reports none.
func identityStatus(id identity) localpb.AgentStatus {
	if id.status == nil {
		return localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED
	}
	return *id.status
}

// startClaudeCode reads the Claude Code environment and watches the session's
// own registry record. It returns nil when the environment names no inbox
// socket, so the adapter registers nothing for its life.
func startClaudeCode(env typeEnv, log *slog.Logger, report func(identityEvent)) identitySource {
	socketPath := env.getenv("CLAUDE_CODE_MESSAGING_SOCKET")
	configDir := env.getenv("CLAUDE_CONFIG_DIR")
	// Read the child token before scrubbing it from the process environment.
	// env.getenv keeps the value, so the writer still receives it.
	_ = env.getenv("CLAUDE_CODE_MESSAGING_TOKEN")
	_ = os.Unsetenv("CLAUDE_CODE_MESSAGING_TOKEN")
	if socketPath == "" {
		return nil
	}
	cleaned := filepath.Clean(socketPath)
	scanned := false
	var scannedFor, continuedFrom string
	return newSessionWatch(configDir, socketPath, log, func(ev sessionEvent) {
		// The continued-in scan runs once per process, in the callback for the
		// first complete record, and only when that record carries jobId.
		if ev.Kind == sessionFound && !scanned {
			scanned = true
			if ev.Record.JobID != "" {
				scannedFor = ev.Record.SessionID
				continuedFrom = inbox.ContinuedFrom(configDir, ev.Record.SessionID)
			}
		}
		continued := ""
		if scannedFor != "" && ev.Record.SessionID == scannedFor {
			continued = continuedFrom
		}
		report(claudeCodeIdentityEvent(cleaned, ev, continued))
	}, env.sessionWatch)
}

// claudeCodeIdentityEvent translates one session record event into the identity
// event the controller handles. continuedFrom is the continued-in scan's result
// while the record's session id is the id the scan looked for.
func claudeCodeIdentityEvent(cleanedSocketPath string, ev sessionEvent, continuedFrom string) identityEvent {
	switch ev.Kind {
	case sessionEnded:
		return identityEvent{kind: identityEnded, phase: PhaseSessionEnded}
	case sessionFound, sessionChanged:
		if ev.Record.Parked {
			return identityEvent{kind: identityUnusable, phase: PhaseSessionParked}
		}
		if ev.Record.NameErr != nil {
			return identityEvent{
				kind:   identityUnusable,
				phase:  PhaseNameUnusable,
				detail: ev.Record.NameErr.Rule,
			}
		}
		status := ev.Record.Status
		kind := identityChanged
		if ev.Kind == sessionFound {
			kind = identityFound
		}
		return identityEvent{
			kind: kind,
			id: identity{
				name:            ev.Record.Name,
				stableID:        cleanedSocketPath,
				inboxSocketPath: cleanedSocketPath,
				status:          &status,
				pid:             ev.Record.PID,
				sessionID:       ev.Record.SessionID,
				startedAt:       ev.Record.StartedAt,
				continuedFrom:   continuedFrom,
			},
		}
	}
	return identityEvent{}
}

// claudeCodeWriter returns the writer that delivers into the session's inbox
// socket, carrying the child token. The socket path is the raw environment
// value, not the cleaned path the registration statement carries.
func claudeCodeWriter(env typeEnv, id identity, log *slog.Logger) deliveryWriter {
	return newSessionWriter(env.getenv("CLAUDE_CODE_MESSAGING_SOCKET"), env.getenv("CLAUDE_CODE_MESSAGING_TOKEN"), inbox.Deliver, log)
}
