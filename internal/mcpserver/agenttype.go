package mcpserver

import (
	"context"
	"log/slog"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/broker/localpb"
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
	getenv  func(string) string
	workDir string // "" when unknown
}

// identity is what an agent type reports about one registered agent.
type identity struct {
	name            string // compliant
	stableID        string
	inboxSocketPath string               // claude-code only
	status          *localpb.AgentStatus // nil: no status reported
}

// deliveryWriter writes one delivery into the agent program.
type deliveryWriter interface {
	Write(ctx context.Context, d adapter.Delivery) adapter.Outcome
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
	// checkReachability: registerOnFirstToolCall only. It reports whether the
	// session id names can be reached by other agents. resolve runs it before
	// opening the identity's registration and opens none when it fails; a call
	// that needs the agent runs it again on every later call, and a later
	// failure answers only that call and leaves an open registration as it is.
	// nil means the agent type needs no check.
	checkReachability func(env typeEnv, id identity) error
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
