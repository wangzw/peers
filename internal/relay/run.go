package relay

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/runlog"
)

// Options configures Run.
type Options struct {
	// Paths names the relay's configuration and users and keys files.
	Paths Paths
	// Version is the version of peers this binary is.
	Version string
	// Logger is the run log, as the Broker's. A nil Logger writes the run log
	// to standard error through runlog, gated by the configuration's log.level.
	Logger *slog.Logger

	// onListen and onServer, when set by a package test, receive the bound
	// address and the running server.
	onListen func(addr string)
	onServer func(s *server)
}

// Run runs the relay of the level opts.Paths describes until ctx ends. It
// returns an error, without listening, when the configuration or the users and
// keys file is invalid, the certificate or key cannot be used, or the listen
// address cannot be bound.
func Run(ctx context.Context, opts Options) error {
	level := new(slog.LevelVar)
	level.Set(slog.LevelInfo)
	log := runLogger(opts.Logger, level)

	cfg, err := LoadConfig(opts.Paths.ConfigFile)
	if err != nil {
		return failStart(log, err)
	}
	level.Set(logLevelValue(cfg.logLevel))
	cert, err := loadCertificatePair(cfg, opts.Paths.ConfigFile)
	if err != nil {
		return failStart(log, err)
	}
	lock, err := acquireRelayLock(opts.Paths.LockFile)
	if err != nil {
		return failStart(log, err)
	}
	defer lock.release()
	users, err := relayusers.Load(opts.Paths.UsersFile)
	if err != nil {
		return failStart(log, usersFileError(opts.Paths.UsersFile, err))
	}

	srv := newServer(cfg, &cert, newKeyState(users.KeySet()), log)
	srv.setUsers(users)
	if err := srv.bind(ctx); err != nil {
		return failStart(log, fmt.Errorf("relay.listen %s: %w", cfg.listen, err))
	}
	st, err := startStatus(ctx, srv, opts.Paths, opts.Version, log)
	if err != nil {
		srv.stopBound()
		return failStart(log, err)
	}
	defer st.stop()
	if opts.onServer != nil {
		opts.onServer(srv)
	}
	if opts.onListen != nil {
		opts.onListen(srv.addr())
	}
	waitVersionCheck := startVersionCheck(ctx, srv, st, opts.Version, log)
	uw := startUsersWatch(ctx, srv, opts.Paths, log)
	w := startConfigWatch(ctx, srv, opts.Paths, log, level)
	srv.launch()
	<-ctx.Done()
	srv.wait()
	w.stop()
	uw.stop()
	waitVersionCheck()
	return nil
}

// failStart writes the startup_failed record the installation and start
// commands read, carrying err's text, and returns err.
func failStart(log *slog.Logger, err error) error {
	log.Error("startup_failed", "error", err.Error())
	return err
}

// loadCertificatePair loads and checks the certificate pair the configuration
// names, naming the file at fault and the reason.
func loadCertificatePair(cfg Config, configPath string) (tls.Certificate, error) {
	if cfg.tlsCertFile == "" {
		return tls.Certificate{}, fmt.Errorf("%s: relay.tls_cert_file is not set", configPath)
	}
	if cfg.tlsKeyFile == "" {
		return tls.Certificate{}, fmt.Errorf("%s: relay.tls_key_file is not set", configPath)
	}
	certPEM, err := os.ReadFile(cfg.tlsCertFile)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("relay.tls_cert_file %s: %w", cfg.tlsCertFile, err)
	}
	keyPEM, err := os.ReadFile(cfg.tlsKeyFile)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("relay.tls_key_file %s: %w", cfg.tlsKeyFile, err)
	}
	if block, _ := pem.Decode(certPEM); block == nil {
		return tls.Certificate{}, fmt.Errorf("relay.tls_cert_file %s: no PEM certificate found", cfg.tlsCertFile)
	}
	if block, _ := pem.Decode(keyPEM); block == nil {
		return tls.Certificate{}, fmt.Errorf("relay.tls_key_file %s: no PEM private key found", cfg.tlsKeyFile)
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("relay.tls_key_file %s does not match the certificate in %s: %w",
			cfg.tlsKeyFile, cfg.tlsCertFile, err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("relay.tls_cert_file %s: %w", cfg.tlsCertFile, err)
	}
	pair.Leaf = leaf
	return pair, nil
}

// usersFileError prefixes err with the users file's path when the loader's
// text does not name it.
func usersFileError(path string, err error) error {
	if strings.HasPrefix(err.Error(), path) {
		return err
	}
	return fmt.Errorf("%s: %w", path, err)
}

// logLevelValue converts a validated configuration log level name to its slog
// level.
func logLevelValue(name string) slog.Level {
	switch name {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// runLogger returns the run log. A given logger's handler is wrapped in a gate
// that reads level on every record, so a configuration change applies at once.
// A nil logger writes the run log to standard error through runlog at the same
// level.
func runLogger(given *slog.Logger, level *slog.LevelVar) *slog.Logger {
	if given == nil {
		return runlog.NewLogger(os.Stderr, level)
	}
	return slog.New(levelGate{inner: given.Handler(), level: level})
}

// levelGate filters a handler's records by the level it reads at that moment.
type levelGate struct {
	inner slog.Handler
	level *slog.LevelVar
}

func (g levelGate) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= g.level.Level() && g.inner.Enabled(ctx, level)
}

func (g levelGate) Handle(ctx context.Context, r slog.Record) error {
	return g.inner.Handle(ctx, r)
}

func (g levelGate) WithAttrs(attrs []slog.Attr) slog.Handler {
	return levelGate{inner: g.inner.WithAttrs(attrs), level: g.level}
}

func (g levelGate) WithGroup(name string) slog.Handler {
	return levelGate{inner: g.inner.WithGroup(name), level: g.level}
}
