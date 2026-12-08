package mcpserver

import (
	"context"
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/inbox"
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
// signal handler: cmd cancels ctx on SIGINT and SIGTERM. Run always returns nil:
// a closed transport or a cancelled ctx is a normal shutdown; an error from the
// MCP server itself is only logged, and Broker failures show up in the adapter
// state.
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

	// The environment is read once, and the child token is removed before
	// anything starts a child process; its value lives only in the writer.
	socketPath := getenv("CLAUDE_CODE_MESSAGING_SOCKET")
	configDir := getenv("CLAUDE_CONFIG_DIR")
	token := getenv("CLAUDE_CODE_MESSAGING_TOKEN")
	_ = os.Unsetenv("CLAUDE_CODE_MESSAGING_TOKEN")

	dir, err := getwd()
	haveDir := err == nil
	if err != nil {
		log.Error("cannot determine the working directory; no default topic will be joined", "error", err)
	}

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
		log:        log,
		client:     adapter.NewClient(connector, log),
		st:         st,
		topics:     sessionTopics,
		onDemand:   &onDemandConn{connector: connector},
		socketPath: socketPath,
		wait:       opts.topicWait,
	}

	h := &handlers{
		st:            st,
		access:        ctrl,
		log:           log,
		embedded:      opts.EmbeddedDial != nil,
		sessionTopics: sessionTopics.get,
	}
	server := newMCPServer(version, h, log, instructionsFor(opts.EmbeddedDial != nil))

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

	if socketPath == "" {
		st.Update(func(s *Status) { *s = Status{Phase: PhaseNoSocket} })
	} else {
		ctrl.writer = newSessionWriter(socketPath, token, inbox.Deliver, log)
		st.Update(func(s *Status) { *s = Status{Phase: PhaseNoRecord} })
		ctrl.start(configDir, socketPath)
	}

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
