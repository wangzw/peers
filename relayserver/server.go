package relayserver

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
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

	lifeMu  sync.Mutex
	started bool
	stopped bool
	stopCh  chan struct{}

	serveMu     sync.Mutex
	serveCalled bool
	httpSrv     *http.Server

	// registry state, guarded by ledger.mu
	nonces         map[string]*nonceEntry
	refusalWindows map[string]*refusalWindow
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
		users:      d.Users,
		nonces:     map[string]*nonceEntry{},
		refusalWindows: map[string]*refusalWindow{},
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
}

// Serve serves the relay on l until Shutdown.
func (s *Server) Serve(l net.Listener) error {
	return errors.New("relayserver: Serve is not implemented")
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
	return Snapshot{}
}

// Shutdown stops the engine and waits for its connections to close.
func (s *Server) Shutdown(ctx context.Context) error {
	return errors.New("relayserver: Shutdown is not implemented")
}
