package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"reflect"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/internal/update"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Broker serves the local interface and holds the agent table.
type Broker struct {
	// UnimplementedLocalServer provides the forward-compatible LocalServer stubs.
	localpb.UnimplementedLocalServer
	deps   Deps
	log    *slog.Logger
	grpc   *grpc.Server
	ctx    context.Context
	cancel context.CancelFunc
	// mu guards agents, unregHooks, gone, lastAlias, nextAgentSeq, nameOwners
	// (except the fields nameOwnerState documents otherwise),
	// nameOwnerPushPending and sessions.
	mu sync.Mutex

	agents     map[AgentID]*agent
	unregHooks []func(AgentID)
	gone       []goneAgent
	lastAlias  string

	nextAgentSeq uint64
	nameOwners   *nameOwnerState
	sessions     *sessionTable

	nameOwnerPushPending bool

	// degradedMu guards degraded.
	degradedMu sync.Mutex
	degraded   *localpb.DegradedState

	topicRate topicRateLimiter

	// accountTopicMu serializes the per-account topic limit check with the Join
	// it guards.
	accountTopicMu sync.Mutex

	conns *accountLimit

	// updateChecker runs the periodic version check and keeps its result.
	updateChecker *update.Checker

	// offers is the file-transfer offer table, with its own mutex.
	offers *offerTable

	// acceptFrom is the resolved files.accept_from list with its own mutex.
	acceptFrom *acceptFromPolicy

	// handoff is the Broker's direct-handoff listener, nil when the Broker
	// splices local transfers instead.
	handoff *handoffServer
}

// New assembles the Broker. Deps.Topics and Deps.Config are required; the
// other nil fields take the defaults documented on Deps. The version
// interceptors are installed before Deps.ServerOptions so a rejected
// connection gets version_mismatch before the access interceptor runs.
func New(deps Deps) (*Broker, error) {
	if deps.Topics == nil {
		return nil, fmt.Errorf("cannot create the Broker: Deps.Topics is required")
	}
	if deps.Config == nil {
		return nil, fmt.Errorf("cannot create the Broker: Deps.Config is required")
	}
	if deps.Clock == nil {
		deps.Clock = SystemClock()
	}
	if deps.Logger == nil {
		// The zero LevelVar means info.
		deps.Logger = runlog.NewLogger(os.Stderr, &slog.LevelVar{})
	}
	if deps.Geteuid == nil {
		deps.Geteuid = os.Geteuid
	}
	if deps.ReadPeerCred == nil {
		deps.ReadPeerCred = ReadPeerCred
	}
	if deps.LocalProtocolVersion == 0 {
		deps.LocalProtocolVersion = localpb.ProtocolVersion
	}

	allowSameAccount := func(c Caller) bool {
		return c.UID == uint32(deps.Geteuid())
	}
	allow := allowSameAccount
	if deps.AllowCaller != nil {
		// The system Broker runs as root and serves every account; which
		// accounts may connect is decided by the local socket's permissions.
		allow = deps.AllowCaller
	}
	logReject := func(c Caller) {
		deps.Logger.Warn(EvConnectionRejected, "uid", c.UID, "pid", c.PID)
	}
	conns := newLocalAccountLimits(deps.Logger)
	peerCreds := newPeerCredCreds(deps.ReadPeerCred, allow, logReject, conns)

	// The peer credentials are the server's credentials. A caller-supplied
	// credentials option would replace them because the last option wins, so it
	// is rejected rather than silently disabling the account check.
	if err := checkServerOptions(peerCreds, deps.ServerOptions); err != nil {
		return nil, err
	}

	opts := []grpc.ServerOption{
		grpc.Creds(peerCreds),
		// Make the handshake deadline explicit: the account lookup that
		// decides the connection's bucket is bounded by the same value.
		grpc.ConnectionTimeout(localHandshakeTimeout),
		// Bound the streams one connection may run at once. A client that
		// ignores the advertised limit is refused by the HTTP/2 server.
		grpc.MaxConcurrentStreams(uint32(localStreamLimit)),
		// Stop must wait for method handlers: a RegisterAgent handler removes
		// its agent after the stream ends, and shutdown closes the configuration
		// and the account lock right after Stop.
		grpc.WaitForHandlers(true),
	}
	opts = append(opts, versionServerOptions()...)
	opts = append(opts, deps.ServerOptions...)

	ctx, cancel := context.WithCancel(context.Background())
	b := &Broker{
		deps:     deps,
		log:      deps.Logger,
		grpc:     grpc.NewServer(opts...),
		ctx:      ctx,
		cancel:   cancel,
		agents:   make(map[AgentID]*agent),
		sessions: newSessionTable(),
		conns:    conns,
	}
	b.updateChecker = update.NewChecker(update.CheckerOptions{
		Version:   deps.Version,
		Enabled:   b.updateCheckEnabled,
		Interval:  b.updateCheckInterval,
		Lookup:    b.lookupLatestRelease,
		AfterFunc: func(d time.Duration, f func()) update.Timer { return b.deps.Clock.AfterFunc(d, f) },
		LookupFailed: func(err error) {
			b.log.Debug(EvUpdateCheckFailed, "error", err.Error())
		},
	})
	if err := b.initNameOwners(); err != nil {
		cancel()
		return nil, err
	}
	offerCfg := offerSettings{cfg: deps.Config}
	b.offers = newOfferTable(func() time.Time { return b.deps.Clock.Now() }, offerCfg.resumeWindow, offerCfg.offerLifetime, deps.Logger, b.offerPath)
	b.offers.bandwidth = offerCfg.bandwidth
	b.onUnregister(func(id AgentID) { b.offers.endAgent(id, b.deps.Clock.Now()) })
	// The policy stays empty until the configuration component starts it after
	// Load, which resolves the list and subscribes to later changes. New itself
	// neither reads nor subscribes, so a Broker built before Load, as an update
	// probe is, is safe.
	b.acceptFrom = newAcceptFromPolicy(b.acceptFromLookup(), deps.Logger)
	localpb.RegisterLocalServer(b.grpc, b)
	if h, err := startHandoffServer(b); err == nil {
		b.handoff = h
	} else if !errors.Is(err, errHandoffUnavailable) {
		b.log.Debug(EvDirectHandoffUnavailable, "error", err.Error())
	}
	return b, nil
}

// offerPath names the path of a peer transfer for the run log line: direct or
// relayed, or local for an offer between two local agents.
func (b *Broker) offerPath(side offerSide) string {
	fp, ok := parseOfferSide(side)
	if !ok {
		return "local"
	}
	if b.deps.PeerLinks == nil {
		return "direct"
	}
	if b.deps.PeerLinks.Status(fp).Via != "" {
		return "relayed"
	}
	return "direct"
}

func checkServerOptions(base credentials.TransportCredentials, opts []grpc.ServerOption) error {
	if len(opts) == 0 {
		return nil
	}
	if serverOptionsReplaceCreds(base, opts) {
		return fmt.Errorf("cannot create the Broker: Deps.ServerOptions must not set transport credentials; New installs the peer credentials")
	}
	return nil
}

// grpc.ServerOption has no accessors, so this reads the probe's resolved
// credentials through reflection; a nil or unrecognised field fails closed.
func serverOptionsReplaceCreds(base credentials.TransportCredentials, opts []grpc.ServerOption) bool {
	all := make([]grpc.ServerOption, 0, len(opts)+1)
	all = append(all, grpc.Creds(base))
	all = append(all, opts...)
	probe := grpc.NewServer(all...)
	defer probe.Stop()

	creds := reflect.ValueOf(probe).Elem().FieldByName("opts").FieldByName("creds")
	if !creds.IsValid() || creds.IsNil() {
		return true
	}
	// The peer credentials are a pointer. A different dynamic type means some
	// option replaced them; the same type means the same kind of value, which
	// for a pointer is compared by identity.
	elem := creds.Elem()
	if elem.Type() != reflect.TypeOf(base) {
		return true
	}
	return elem.Pointer() != reflect.ValueOf(base).Pointer()
}

// Serve serves the Local service on ln. It may be called once per listener;
// each call blocks until Stop.
func (b *Broker) Serve(ln net.Listener) error {
	return b.grpc.Serve(ln)
}

// Stop cancels the Broker's lifetime context and stops the gRPC server. It is
// safe to call more than once.
func (b *Broker) Stop() {
	b.cancel()
	if b.handoff != nil {
		b.handoff.close()
	}
	b.grpc.Stop()
	b.stopNameOwners()
}

// Logger returns the Broker's structured logger.
func (b *Broker) Logger() *slog.Logger { return b.log }
