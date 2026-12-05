package relayserver

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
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
	cfg  Config
	deps Deps
}

// New returns a server that applies cfg and uses d.
func New(cfg Config, d Deps) (*Server, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := d.validate(); err != nil {
		return nil, err
	}
	return &Server{cfg: cfg, deps: d}, nil
}

// Serve serves the relay on l until Shutdown.
func (s *Server) Serve(l net.Listener) error {
	return errors.New("relayserver: Serve is not implemented")
}

// Handler returns the engine's HTTP handler.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotImplemented)
	})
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
