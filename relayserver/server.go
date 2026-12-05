package relayserver

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sort"
	"sync"
	"time"
)

// Deps are the engine's dependencies, supplied by the program.
type Deps struct {
	// Users supplies the relay users and keys.
	Users UserSource
	// Limits supplies the limits in force for a relay user.
	Limits LimitSource
	// Usage stores the usage counters; nil means no persistence.
	Usage UsageStore
	// Events receives the engine's events; nil drops them.
	Events EventSink
	// DialerTagKey keys the dialer tags a target sees.
	DialerTagKey [32]byte
	// Clock supplies the time; nil means SystemClock.
	Clock Clock
	// Rand supplies random bytes; nil means crypto/rand.Reader.
	Rand io.Reader
}

// validate checks the dependencies a server is created with.
func (d Deps) validate() error {
	if d.Users == nil {
		return fieldError("Deps.Users", "is required")
	}
	if d.Limits == nil {
		return fieldError("Deps.Limits", "is required")
	}
	if d.DialerTagKey == ([32]byte{}) {
		return fieldError("Deps.DialerTagKey", "must not be all zero")
	}
	return nil
}

// Server is the relay engine.
type Server struct {
	cfgMu sync.RWMutex
	cfg   Config

	deps   Deps
	clock  Clock
	rand   io.Reader
	macKey [32]byte

	usersMu sync.RWMutex
	users   UserSource

	ledger    *ledger
	admission *admission
	meter     *meter

	handlerOnce sync.Once
	handler     http.Handler

	tlsOnce   sync.Once
	tlsConfig *tls.Config

	lifeMu  sync.Mutex
	started bool
	stopped bool
	stopCh  chan struct{}

	serveMu     sync.Mutex
	serveCalled bool
	httpSrv     *http.Server

	// registry state, guarded by ledger.mu
	nonces           map[string]*nonceEntry
	refusalWindows   map[string]*refusalWindow
	regsByID         map[string]*registration
	regsByRendezvous map[string]*registration
	dials            map[string]*dial
}

// nonceEntry is one issued nonce.
type nonceEntry struct {
	user    string
	expires time.Time
	used    bool
}

// New returns a server that applies cfg and uses d.
func New(cfg Config, d Deps) (*Server, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := d.validate(); err != nil {
		return nil, err
	}
	clock := d.Clock
	if clock == nil {
		clock = SystemClock()
	}
	reader := d.Rand
	if reader == nil {
		reader = rand.Reader
	}
	macKey, err := newMACKey(reader)
	if err != nil {
		return nil, fieldError("Deps.Rand", "could not be read")
	}
	s := &Server{
		cfg:        cfg,
		deps:       d,
		clock:      clock,
		rand:       reader,
		macKey:     macKey,
		users:            d.Users,
		nonces:           map[string]*nonceEntry{},
		refusalWindows:   map[string]*refusalWindow{},
		regsByID:         map[string]*registration{},
		regsByRendezvous: map[string]*registration{},
		dials:            map[string]*dial{},
	}
	s.ledger = newLedger(clock)
	s.ledger.setLimits(d.Limits)
	s.ledger.setRelayLimits(cfg.MaxRelayedConnections, cfg.Bandwidth)
	s.admission = newAdmission(admissionConfigFrom(cfg), clock.Now)
	s.meter = newMeter(d.Usage, d.Events, clock.Now)
	return s, nil
}

// admissionConfigFrom derives admission's configuration from cfg.
func admissionConfigFrom(cfg Config) admissionConfig {
	return admissionConfig{
		maxConnections:              cfg.MaxConnections,
		maxUnauthenticated:          cfg.MaxUnauthenticated,
		maxUnauthenticatedPerSource: cfg.MaxUnauthenticatedPerSource,
		handshakeTimeout:            cfg.HandshakeTimeout,
		trustedGateways:             append([]netip.Prefix(nil), cfg.TrustedGateways...),
		clientAddressHeader:         cfg.ClientAddressHeader,
	}
}

// config returns the configuration in force.
func (s *Server) config() Config {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg
}

// userSource returns the source requests authenticate against.
func (s *Server) userSource() UserSource {
	s.usersMu.RLock()
	defer s.usersMu.RUnlock()
	return s.users
}

// ensureStarted starts the engine's loops once.
func (s *Server) ensureStarted() {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	if s.started || s.stopped {
		return
	}
	s.started = true
	s.stopCh = make(chan struct{})
	go s.sweepLoop()
}

// sweepLoop sweeps admission every sweep interval.
func (s *Server) sweepLoop() {
	for {
		timer := s.clock.NewTimer(sweepInterval)
		select {
		case <-s.stopCh:
			timer.Stop()
			return
		case <-timer.C():
		}
		s.admission.sweep(s.clock.Now())
	}
}

// Serve serves the relay on l until Shutdown.
func (s *Server) Serve(l net.Listener) error {
	s.lifeMu.Lock()
	if s.stopped || s.serveCalled {
		s.lifeMu.Unlock()
		return http.ErrServerClosed
	}
	s.serveCalled = true
	s.lifeMu.Unlock()
	handler := s.Handler()
	httpSrv := &http.Server{
		Handler:        handler,
		MaxHeaderBytes: 8 << 10,
		IdleTimeout:    60 * time.Second,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			if ac, ok := c.(*admissionConn); ok {
				return context.WithValue(ctx, trackedKey{}, ac.tracked)
			}
			return ctx
		},
		ConnState: s.serverConnState,
	}
	s.serveMu.Lock()
	s.httpSrv = httpSrv
	s.serveMu.Unlock()
	err := httpSrv.Serve(&admissionListener{Listener: l, server: s})
	if errors.Is(err, http.ErrServerClosed) {
		return http.ErrServerClosed
	}
	return err
}

// Handler returns the engine's HTTP handler. It returns the same handler every
// time.
func (s *Server) Handler() http.Handler {
	s.handlerOnce.Do(func() {
		s.handler = http.HandlerFunc(s.serveHTTP)
	})
	s.ensureStarted()
	return s.handler
}

// Reconfigure applies cfg to a running server.
func (s *Server) Reconfigure(cfg Config) error {
	if cfg.Address != s.cfg.Address {
		return fieldError("Config.Address", "cannot change while running")
	}
	if cfg.Mode != s.cfg.Mode {
		return fieldError("Config.Mode", "cannot change while running")
	}
	if err := cfg.validateChanges(); err != nil {
		return err
	}
	return nil
}

// SetUsers adopts users as the source requests authenticate against.
func (s *Server) SetUsers(users UserSource) (finish func()) {
	s.usersMu.Lock()
	s.users = users
	s.usersMu.Unlock()
	return func() {}
}

// Snapshot returns a consistent copy of the engine's live state.
func (s *Server) Snapshot() Snapshot {
	cfg := s.config()
	admissionState := s.admission.state()
	snap := Snapshot{
		Connections:               admissionState.connections,
		Unauthenticated:           admissionState.unauthenticated,
		Evictions:                 admissionState.evictions,
		MaxRelayedConnections:     cfg.MaxRelayedConnections,
		RelayThrottledConnections: 0,
	}
	s.ledger.mu.Lock()
	snap.Registrations = len(s.regsByID)
	counts := s.ledger.counts()
	snap.PendingDials = counts.pendingDials
	snap.RelayedConnections = counts.relayedConnections
	snap.RelayThrottledConnections = counts.relayBandwidthWaits
	quota := make(map[string]int64)
	for user := range counts.users {
		quota[user] = s.ledger.limitsFor(user).Quota
	}
	s.ledger.mu.Unlock()

	usage := s.meter.usage()
	snap.ThrottledConnections = s.meter.throttledNow()
	snap.BytesForwarded = usage.Relay.BytesForwarded
	snap.Warnings = s.warnings(admissionState)

	names := make(map[string]struct{})
	for name := range counts.users {
		names[name] = struct{}{}
	}
	for name := range usage.Users {
		names[name] = struct{}{}
	}
	for name := range names {
		held := counts.users[name]
		userUsage := usage.Users[name]
		record := UsageRecord{
			User:                     name,
			Registrations:            held.registrations,
			RelayedConnections:       held.relayedConnections,
			ControlConnections:       held.controlConnections,
			BytesSent:                userUsage.BytesSent,
			RelayedConnectionsOpened: userUsage.RelayedConnectionsOpened,
			Throttled:                userUsage.Throttled,
			Since:                    userUsage.Since,
		}
		if quota[name] > 0 {
			record.QuotaUsed = userUsage.QuotaUsed
		}
		snap.Usage = append(snap.Usage, record)
	}
	sort.Slice(snap.Usage, func(i, j int) bool { return snap.Usage[i].User < snap.Usage[j].User })
	return snap
}

// warnings returns the warnings the engine derives from its own state.
func (s *Server) warnings(admissionState admissionState) []Warning {
	cfg := s.config()
	var out []Warning
	if 2*cfg.MaxRelayedConnections+cfg.MaxUnauthenticated > cfg.MaxConnections {
		out = append(out, Warning{
			Code:    "connection_caps",
			Message: "relay.max_relayed_connections and relay.max_unauthenticated may together exceed relay.max_connections: relayed connections may be refused relay_full with limit max_connections before relay.max_relayed_connections is reached",
		})
	}
	if admissionState.untrustedForwarding > 0 {
		out = append(out, Warning{
			Code:    "untrusted_forwarding",
			Message: "requests carry a forwarding header but come from a peer outside relay.trusted_gateways; every client behind that gateway is counted as one source",
		})
	}
	if code, message := s.meter.loadWarning(); code != "" {
		out = append(out, Warning{Code: code, Message: message})
	}
	return out
}

// Shutdown stops the engine and waits for its connections to close.
func (s *Server) Shutdown(ctx context.Context) error {
	s.lifeMu.Lock()
	if s.stopped {
		s.lifeMu.Unlock()
		return nil
	}
	s.stopped = true
	if s.stopCh != nil {
		close(s.stopCh)
	}
	s.lifeMu.Unlock()

	s.ledger.mu.Lock()
	for _, d := range s.dials {
		if d.cancel != nil {
			d.cancel(causeRelayStopping)
		}
	}
	s.ledger.mu.Unlock()

	s.serveMu.Lock()
	httpSrv := s.httpSrv
	s.serveMu.Unlock()
	if httpSrv != nil {
		if err := httpSrv.Shutdown(ctx); err != nil {
			_ = httpSrv.Close()
			return err
		}
	}
	return nil
}
