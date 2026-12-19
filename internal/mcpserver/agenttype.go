package mcpserver

import (
	"context"
	"log/slog"
	"time"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// AgentTypeClaudeCode is the --agent-type value for a Claude Code session.
const AgentTypeClaudeCode = "claude-code"

// registrationTiming says when an agent type learns which agent it serves.
type registrationTiming int

const (
	// registerAtStart takes the identity from the environment before serving.
	registerAtStart registrationTiming = iota
	// registerOnFirstToolCall takes the identity from a tool call's _meta.
	registerOnFirstToolCall
)

// typeEnv is what an agent type reads from its environment; the environment is
// read once, so getenv may answer from a value captured at start.
type typeEnv struct {
	getenv       func(string) string
	workDir      string // "" when unknown
	sessionWatch sessionWatchOptions
}

// identity is what an agent type reports about one registered agent.
type identity struct {
	name            string // compliant
	stableID        string
	inboxSocketPath string               // claude-code only
	status          *localpb.AgentStatus // nil: no status reported

	// Claude Code session report fields, read from the session's record.
	pid           int
	sessionID     string
	startedAt     time.Time
	continuedFrom string
}

// sessionReportUsable reports whether the identity's session fields are usable
// for a session report: both the session id and the start time are present.
func (id identity) sessionReportUsable() bool {
	return id.sessionID != "" && !id.startedAt.IsZero()
}

// sessionReport builds the report for this identity.
func (id identity) sessionReport() peers.SessionReport {
	continuedFrom := id.continuedFrom
	if continuedFrom == id.sessionID {
		continuedFrom = ""
	}
	return peers.SessionReport{
		PID:           id.pid,
		StartedAt:     id.startedAt,
		SessionID:     id.sessionID,
		ContinuedFrom: continuedFrom,
	}
}

// deliveryWriter writes one delivery into the agent program.
type deliveryWriter interface {
	Write(ctx context.Context, d peers.Message) peers.Outcome
}

// identityEventKind names what happened to the agent identity.
type identityEventKind int

const (
	// identityFound is the first event, once a usable identity appears.
	identityFound identityEventKind = iota
	// identityChanged follows a new name or status for the same identity.
	identityChanged
	// identityUnusable reports an identity the adapter cannot register.
	identityUnusable
	// identityEnded is the last event; the identity is gone.
	identityEnded
)

// identityEvent reports a change to the agent identity. phase and detail are
// set for identityUnusable and identityEnded.
type identityEvent struct {
	kind   identityEventKind
	id     identity
	phase  Phase
	detail string
}

// identitySource is an agent type's live source of identity events. A type that
// learns the identity on a tool call has none.
type identitySource interface {
	Refresh() // reread before a call that needs the agent identity
	Stop()
	ResetScanInterval(time.Duration)
}

// sessionScope says how many sessions one MCP server process serves.
type sessionScope int

const (
	// oneSessionPerProcess keeps one registration for the process; a new
	// identity replaces it.
	oneSessionPerProcess sessionScope = iota
	// sessionPerIdentity holds one registration per identity, and each tool call
	// runs under the registration of the identity it names.
	sessionPerIdentity
)

// agentTypeSpec is everything the adapter needs to know about one agent
// program.
type agentTypeSpec struct {
	name         string
	timing       registrationTiming
	sessionScope sessionScope
	instructions func(embedded bool) string
	// start: registerAtStart only. Begins the identity source. The agent type
	// removes the child token from the process environment before anything
	// starts a child process.
	start func(env typeEnv, log *slog.Logger, report func(identityEvent)) identitySource
	// identityFromCall: registerOnFirstToolCall only. ok is false when meta
	// carries no usable identity.
	identityFromCall func(meta map[string]any, env typeEnv) (id identity, ok bool)
	// actingIdentity: registerOnFirstToolCall only. It returns the identity a
	// call carrying id acts as and opens the registration for, or an error that
	// refuses the call and opens nothing. The middleware runs it on every call
	// that carries an identity, so a later failure answers only that call and
	// leaves an open registration as it is. nil: the call acts as id, unchecked.
	actingIdentity func(env typeEnv, id identity) (identity, error)
	// newWriter returns the writer for one registered identity.
	newWriter func(env typeEnv, id identity, log *slog.Logger) deliveryWriter
	// noCallIdentityText explains a tool call that carries no usable identity,
	// for a type that registers on a call.
	noCallIdentityText string
}

// agentTypeSpecs is the single place that knows which agent types exist, in the
// order the command's error texts list them.
var agentTypeSpecs = []agentTypeSpec{claudeCodeSpec, codexSpec, opencodeSpec}

// agentTypeFor returns the spec for an --agent-type value, and whether one
// exists.
func agentTypeFor(name string) (agentTypeSpec, bool) {
	for _, spec := range agentTypeSpecs {
		if spec.name == name {
			return spec, true
		}
	}
	return agentTypeSpec{}, false
}

// SupportedAgentTypes returns the --agent-type values this server accepts, in
// the order the command's error texts list them. Each call returns a new slice.
func SupportedAgentTypes() []string {
	names := make([]string, len(agentTypeSpecs))
	for i, spec := range agentTypeSpecs {
		names[i] = spec.name
	}
	return names
}
