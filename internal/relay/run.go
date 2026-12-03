package relay

import (
	"context"
	"crypto/tls"
	"crypto/x509"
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
	// Logger is the run log. A nil Logger writes the run log to standard error,
	// gated by the configuration's log.level at start.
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
	cfg, err := LoadConfig(opts.Paths.ConfigFile)
	if err != nil {
		return err
	}
	if cfg.tlsCertFile == "" {
		return fmt.Errorf("%s: relay.tls_cert_file is not set", opts.Paths.ConfigFile)
	}
	if cfg.tlsKeyFile == "" {
		return fmt.Errorf("%s: relay.tls_key_file is not set", opts.Paths.ConfigFile)
	}
	cert, err := loadCertificatePair(cfg.tlsCertFile, cfg.tlsKeyFile)
	if err != nil {
		return err
	}
	users, err := relayusers.Load(opts.Paths.UsersFile)
	if err != nil {
		return usersFileError(opts.Paths.UsersFile, err)
	}

	log := opts.Logger
	if log == nil {
		level := new(slog.LevelVar)
		parsed, err := runlog.ParseLogLevel(cfg.logLevel)
		if err != nil {
			return fmt.Errorf("%s: log.level: %w", opts.Paths.ConfigFile, err)
		}
		level.Set(parsed)
		log = runlog.NewLogger(os.Stderr, level)
	}

	srv, err := startServer(ctx, cfg, cert, newKeyState(users.KeySet()), log)
	if err != nil {
		return fmt.Errorf("relay.listen %s: %w", cfg.listen, err)
	}
	if opts.onServer != nil {
		opts.onServer(srv)
	}
	if opts.onListen != nil {
		opts.onListen(srv.addr())
	}
	<-ctx.Done()
	srv.wait()
	return nil
}

// loadCertificatePair reads and parses the certificate chain and its key,
// naming the file at fault and the reason.
func loadCertificatePair(certPath, keyPath string) (*tls.Certificate, error) {
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return nil, fmt.Errorf("relay.tls_cert_file %s: %v", certPath, err)
	}
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, fmt.Errorf("relay.tls_key_file %s: %v", keyPath, err)
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		switch {
		case strings.Contains(err.Error(), "does not match"):
			return nil, fmt.Errorf("relay.tls_key_file %s does not match the certificate in %s", keyPath, certPath)
		case strings.Contains(err.Error(), "certificate"):
			return nil, fmt.Errorf("relay.tls_cert_file %s: %v", certPath, err)
		default:
			return nil, fmt.Errorf("relay.tls_key_file %s: %v", keyPath, err)
		}
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("relay.tls_cert_file %s: %v", certPath, err)
	}
	pair.Leaf = leaf
	return &pair, nil
}

// usersFileError prefixes err with the users file's path when the loader's
// text does not name it.
func usersFileError(path string, err error) error {
	if strings.HasPrefix(err.Error(), path) {
		return err
	}
	return fmt.Errorf("%s: %w", path, err)
}
