package mcpserver

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/localclient"
)

// Options configures Run. Zero values select the production behaviour; the
// unexported fields are test seams set only by tests in this package.
type Options struct {
	// Version is reported as the MCP implementation version; "" means "dev".
	Version string
	// Transport carries the MCP protocol; nil means a stdio transport.
	Transport mcp.Transport
	// Logger receives every log line; nil means a JSON handler on os.Stderr.
	Logger *slog.Logger
	// LocalProtocolVersion is sent in Hello; 0 means localpb.ProtocolVersion.
	LocalProtocolVersion uint32
	// EmbeddedDial, when non-nil, reaches this process's embedded Broker; it is
	// passed to localclient.ConnectorOptions.EmbeddedDial and no Broker is
	// selected, while nil selects one through Find.
	EmbeddedDial func(ctx context.Context) (net.Conn, error)
	// AgentType is the --agent-type value naming the agent program this server
	// adapts. It is required; an empty value is accepted only when
	// emptyAgentType is set, which tests use.
	AgentType string

	// emptyAgentType lets tests leave AgentType empty, meaning claude-code. The
	// command always passes a value, so production never sets it.
	emptyAgentType bool
	// spec, when non-nil, stands in for the spec agentTypeFor returns; tests
	// use it for an agent type that is not in the table.
	spec          *agentTypeSpec
	getenv        func(string) string
	getwd         func() (string, error)
	target        *localclient.Target
	defaultTopics func(ctx context.Context, dir string) adapter.DefaultTopicsResult
	topicWait     func(ctx context.Context, d time.Duration) error
	updateStatus  updateStatusSource
}

// Run serves the MCP server "peer" until ctx is done or the client closes the
// transport. The MCP handshake completes immediately; the registration is made
// in the background, and a Broker failure never makes Run return. When ctx is
// cancelled, Run stops the record watch, closes the registration stream and the
// on-demand connection, and waits for both before returning. Run installs no
// signal handler: cmd cancels ctx on SIGINT and SIGTERM. Run returns an error
// only for an agent type without a spec, before the MCP handshake; otherwise it
// always returns nil: a closed transport or a cancelled ctx is a normal
// shutdown, an error from the MCP server itself is only logged, and Broker
// failures show up in the adapter state.
func Run(ctx context.Context, opts Options) error {
	log := opts.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(os.Stderr, nil))
	}

	version := opts.Version
	if version == "" {
		version = "dev"
	}

	getenv := opts.getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	getwd := opts.getwd
	if getwd == nil {
		getwd = os.Getwd
	}

	agentType := opts.AgentType
	if agentType == "" && opts.emptyAgentType {
		agentType = AgentTypeClaudeCode
	}
	spec, ok := agentTypeFor(agentType)
	if !ok {
		return fmt.Errorf("mcpserver: unsupported agent type %q", agentType)
	}
	if opts.spec != nil {
		spec = *opts.spec
	}

	dir, err := getwd()
	haveDir := err == nil
	if err != nil {
		log.Error("cannot determine the working directory; no default topic will be joined", "error", err)
	}
	workDir := ""
	if haveDir {
		workDir = dir
	}
	env := typeEnv{getenv: envOnce(getenv), workDir: workDir}

	defaultTopics := opts.defaultTopics
	if defaultTopics == nil {
		defaultTopics = func(ctx context.Context, dir string) adapter.DefaultTopicsResult {
			return adapter.DefaultTopics(ctx, dir, log)
		}
	}
	sessionTopics := &sessionTopicList{compute: func(ctx context.Context) adapter.DefaultTopicsResult {
		if !haveDir {
			return adapter.DefaultTopicsResult{Settled: true}
		}
		return defaultTopics(ctx, dir)
	}}

	st := &statusStore{}
	// The target seam stays nil with an embedded dialer, which fixes the target
	// itself.
	var target *localclient.Target
	if opts.EmbeddedDial == nil {
		target = opts.target
	}
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target:          target,
		ProtocolVersion: opts.LocalProtocolVersion,
		EmbeddedDial:    opts.EmbeddedDial,
	})
	ctrl := &registrationController{
		log:      log,
		client:   adapter.NewClient(connector, log),
		st:       st,
		topics:   sessionTopics,
		onDemand: &onDemandConn{connector: connector},
		wait:     opts.topicWait,
		spec:     spec,
		env:      env,
	}

	h := &handlers{
		st:            st,
		access:        ctrl,
		log:           log,
		embedded:      opts.EmbeddedDial != nil,
		sessionTopics: sessionTopics.get,
	}
	server := newMCPServer(version, h, log, instructionsFor(spec, opts.EmbeddedDial != nil))

	// The update hint appends the available version to a tool result and never
	// changes the result otherwise; a failed query only costs the hint.
	updateStatus := opts.updateStatus
	if updateStatus == nil {
		updateStatus = brokerUpdateStatus(ctrl.Client, func() bool {
			t, ok := connector.Target()
			return ok && t.Kind == localclient.KindSystem
		})
	}
	server.AddReceivingMiddleware((&updateHint{
		source:          updateStatus,
		timeout:         updateStatusTimeout,
		log:             log,
		fallbackCurrent: version,
	}).middleware)

	if spec.timing == registerAtStart && spec.start != nil {
		ctrl.begin()
		st.Update(func(s *Status) { *s = Status{Phase: PhaseNoRecord} })
		if source := spec.start(env, log, ctrl.onIdentityEvent); source == nil {
			st.Update(func(s *Status) { *s = Status{Phase: PhaseNoSocket} })
		} else {
			ctrl.setSource(source)
		}
	} else if spec.timing == registerOnFirstToolCall {
		// The identity arrives with a tool call, so the process starts by
		// waiting for one; begin gives the controller the context its default
		// topic joins run under.
		ctrl.begin()
		st.Update(func(s *Status) { *s = Status{Phase: PhaseAwaitingCall} })
	}

	// The call-identity middleware is added after the update hint, so it runs
	// first; the hint query of the same call then finds the registration the
	// call opened.
	server.AddReceivingMiddleware((&callIdentity{spec: spec, ctrl: ctrl, env: env}).middleware)

	transport := opts.Transport
	if transport == nil {
		stdin, err := pollableFile(os.Stdin)
		if err != nil {
			log.Warn("cannot read standard input through the runtime poller; reading it directly", "error", err)
			stdin = os.Stdin
		}
		transport = &mcp.IOTransport{Reader: stdin, Writer: nopWriteCloser{os.Stdout}}
	}

	if err := server.Run(ctx, transport); err != nil {
		log.Debug("the MCP server stopped", "error", err)
	}

	// Stop the watch and close the registration stream before Run returns, so no
	// Broker call outlives the process.
	ctrl.stop()
	return nil
}

// envOnce wraps an environment reader so each name is read once and later reads
// return the first value. An agent type reads the environment before scrubbing a
// child token from the process, and its writer needs the captured value later.
func envOnce(getenv func(string) string) func(string) string {
	var (
		mu     sync.Mutex
		values = make(map[string]string)
	)
	return func(name string) string {
		mu.Lock()
		defer mu.Unlock()
		if v, ok := values[name]; ok {
			return v
		}
		v := getenv(name)
		values[name] = v
		return v
	}
}
