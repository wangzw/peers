package broker

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"

	"google.golang.org/grpc"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// ErrDirNotInitialised matches a persistence directory without identity files.
var ErrDirNotInitialised = errors.New("the persistence directory is not initialised")

// ErrDirInitialised matches InitDir on a directory that holds an identity.
var ErrDirInitialised = errors.New("the persistence directory is already initialised")

// errDirClosed reports a call on a Dir after Close.
var errDirClosed = errors.New("the persistence directory service is closed")

// dirServedMethods is the set of Local methods the persistence directory
// service serves. Every other call returns invalid_argument with the no-Broker
// text.
var dirServedMethods = map[string]bool{
	localpb.Local_Hello_FullMethodName:       true,
	localpb.Local_GetConfig_FullMethodName:   true,
	localpb.Local_SetConfig_FullMethodName:   true,
	localpb.Local_ListBrokers_FullMethodName: true,
	localpb.Local_Disconnect_FullMethodName:  true,
	localpb.Local_ExportCard_FullMethodName:  true,
	localpb.Local_AddPeer_FullMethodName:     true,
}

// dirPairingOpen opens pairing for the directory service; a test replaces it
// to observe the transport.
var dirPairingOpen = func(t pairing.Transport) (*pairing.Pairing, error) {
	return pairing.Open(t)
}

// dirNoDialTransport is the transport of a persistence directory service. A
// --dir command starts no link, so dialing fails without touching the network;
// Drop does nothing.
type dirNoDialTransport struct{}

func (dirNoDialTransport) PairDial(_ context.Context, address string, _ []pairing.Fingerprint, _ func(pairing.PairConn) error) error {
	return fmt.Errorf("%w: dialing %s is not available while a peers command runs on a persistence directory", pairing.ErrDialFailed, address)
}

func (dirNoDialTransport) Drop(pairing.Fingerprint) {}

func dirNotInitialised(dir string) error {
	return &persistDirError{
		sentinel: ErrDirNotInitialised,
		message:  fmt.Sprintf("%s is not initialised; run peers-broker init --dir %s --alias <alias>", dir, dir),
	}
}

func dirAlreadyInitialised(dir, fingerprint string) error {
	message := fmt.Sprintf("the persistence directory %s is already initialised", dir)
	if fingerprint != "" {
		message += "; it holds fingerprint " + fingerprint
	}
	return &persistDirError{sentinel: ErrDirInitialised, message: message}
}

// InitDir initialises persistence directory dir: creates it with mode 0700
// when it is missing (its parent must exist), takes the directory's lock,
// refuses one that already holds identity.key or identity.crt, generates the
// identity, writes broker.alias to config.yaml, and creates state/. It holds
// the lock throughout.
func InitDir(dir, alias string) (fingerprint string, err error) {
	if !ValidAlias(alias) {
		return "", fmt.Errorf("invalid alias %q: use 1 to %d characters from letters, digits, \".\", \"_\" and \"-\"", alias, config.AliasMaxLen)
	}
	systemDir, userDir, dirErr := config.BrokerDataDirs()
	if dirErr != nil && systemDir == "" {
		return "", fmt.Errorf("cannot determine the system Broker's data directory: %w", dirErr)
	}
	lock, err := lockPersistDirAs(dir, systemDir, userDir, persistHolderCommand, true)
	if err != nil {
		return "", err
	}
	defer lock.Release()

	keyPresent, certPresent, err := dirIdentityFiles(dir)
	if err != nil {
		return "", err
	}
	if keyPresent || certPresent {
		held := ""
		if keyPresent && certPresent {
			held = existingDirFingerprint(dir)
		}
		return "", dirAlreadyInitialised(dir, held)
	}

	logger := slog.Default()
	if err := completePersistDirAs(lock, persistHolderCommand, logger); err != nil {
		return "", err
	}
	if err := config.LoadEmbedded(config.EmbeddedOptions{
		PersistDir: dir,
		Offline:    true,
		Logger:     logger,
	}); err != nil {
		return "", err
	}
	defer config.Close()
	warnStateFilesIn(PackageConfig().Paths(), true, logger)

	p, err := dirPairingOpen(dirNoDialTransport{})
	if err != nil {
		return "", fmt.Errorf("generating the identity in %s: %w", dir, err)
	}
	fp := p.Fingerprint()
	cfg := PackageConfig()
	cfg.SetLocalFingerprint([32]byte(fp))
	uid := uint32(os.Geteuid())
	if _, err := cfg.Set(config.Actor{UIDKnown: true, UID: uid, Account: usernameFor(uid)},
		"broker.alias", config.Value{Kind: config.KindString, String: alias}); err != nil {
		return "", err
	}
	return fp.String(), nil
}

// dirIdentityFiles reports by lstat whether identity.key and identity.crt are
// present in dir.
func dirIdentityFiles(dir string) (key, cert bool, err error) {
	for _, item := range []struct {
		name string
		seen *bool
	}{
		{"identity.key", &key},
		{"identity.crt", &cert},
	} {
		_, statErr := os.Lstat(filepath.Join(dir, item.name))
		switch {
		case statErr == nil:
			*item.seen = true
		case errors.Is(statErr, os.ErrNotExist):
		default:
			return false, false, fmt.Errorf("cannot inspect %s: %w", filepath.Join(dir, item.name), statErr)
		}
	}
	return key, cert, nil
}

// existingDirFingerprint reads the fingerprint of the certificate held by an
// initialised directory for InitDir's refusal, best effort, without changing
// anything in the directory.
func existingDirFingerprint(dir string) string {
	f, err := config.OpenOwnedUnrepaired(filepath.Join(dir, "identity.crt"), false, os.O_RDONLY)
	if err != nil {
		return ""
	}
	data, readErr := io.ReadAll(f)
	_ = f.Close()
	if readErr != nil {
		return ""
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return ""
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return ""
	}
	fp := pairing.FingerprintOf(cert.RawSubjectPublicKeyInfo)
	if fp.IsZero() {
		return ""
	}
	return fp.String()
}

// Dir is the persistence directory service of the --dir commands.
type Dir struct {
	dir      string
	cfg      ConfigSource
	pairing  *pairing.Pairing
	lock     *persistDirLock
	logger   *slog.Logger
	b        *Broker
	srv      *grpc.Server
	listener *embeddedListener
	closed   chan struct{}
	close    sync.Once
}

// OpenDir opens an initialised persistence directory for the --dir commands.
// Before it creates or changes anything it checks dir and the presence of
// identity.key and identity.crt by lstat, returning ErrDirNotInitialised when
// either is missing; then it runs embedded startup step 1 as a command holder,
// loads config.LoadEmbedded, and opens pairing over a transport that dials
// nothing. It starts no link, relay client, directory reconciliation or update
// check.
func OpenDir(dir string, logOutput io.Writer) (*Dir, error) {
	if !filepath.IsAbs(dir) {
		return nil, persistDirUnusablef("the persistence directory %s must be an absolute path", dir)
	}
	info, err := os.Lstat(dir)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, dirNotInitialised(dir)
	}
	keyPresent, certPresent, err := dirIdentityFiles(dir)
	if err != nil {
		return nil, dirNotInitialised(dir)
	}
	if !keyPresent || !certPresent {
		return nil, dirNotInitialised(dir)
	}

	systemDir, userDir, dirErr := config.BrokerDataDirs()
	if dirErr != nil && systemDir == "" {
		return nil, fmt.Errorf("cannot determine the system Broker's data directory: %w", dirErr)
	}
	out := logOutput
	if out == nil {
		out = os.Stderr
	}
	level := new(slog.LevelVar)
	level.Set(slog.LevelWarn)
	logger := runlog.NewLogger(out, level)

	lock, err := openPersistDirAsLogged(dir, systemDir, userDir, persistHolderCommand, false, logger)
	if err != nil {
		return nil, err
	}

	if err := config.LoadEmbedded(config.EmbeddedOptions{
		PersistDir: dir,
		Offline:    true,
		Logger:     logger,
	}); err != nil {
		lock.Release()
		return nil, err
	}
	cfg := PackageConfig()
	p, err := dirPairingOpen(dirNoDialTransport{})
	if err != nil {
		cfg.Close()
		lock.Release()
		return nil, err
	}
	cfg.SetLocalFingerprint([32]byte(p.Fingerprint()))
	warnStateFilesIn(cfg.Paths(), true, logger)
	sweepStaleTempsIn(cfg.Paths(), logger, nil)

	identity, err := directory.NewIdentity(p)
	if err != nil {
		cfg.Close()
		lock.Release()
		return nil, err
	}
	b := newDirBroker(cfg, p, identity, logger)
	listener := newEmbeddedListener()
	service := &dirService{
		b:   b,
		dir: dir,
		src: cardSource{
			Addresses: dirCardAddresses,
			Usable:    dirCardUsable,
		},
	}
	srv := newDirGRPCServer(dir, logger, service)
	d := &Dir{
		dir:      dir,
		cfg:      cfg,
		pairing:  p,
		lock:     lock,
		logger:   logger,
		b:        b,
		srv:      srv,
		listener: listener,
		closed:   make(chan struct{}),
	}
	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) && !errors.Is(err, net.ErrClosed) {
			logger.Warn(evLocalServeFailed, "error", err)
		}
	}()
	return d, nil
}

// newDirBroker builds the minimal Broker the directory service serves its
// calls through. It starts no link, relay client, update check or name-owner
// scan.
func newDirBroker(cfg ConfigSource, p *pairing.Pairing, identity directory.Identity, logger *slog.Logger) *Broker {
	ctx, cancel := context.WithCancel(context.Background())
	b := &Broker{
		deps: Deps{
			Config:               cfg,
			Pairing:              p,
			DirectoryIdentity:    identity,
			Clock:                SystemClock(),
			Logger:               logger,
			Geteuid:              os.Geteuid,
			ReadPeerCred:         embeddedReadPeerCred,
			Embedded:             true,
			LocalProtocolVersion: localpb.ProtocolVersion,
		},
		log:    logger,
		ctx:    ctx,
		cancel: cancel,
		agents: make(map[AgentID]*agent),
	}
	b.acceptFrom = newAcceptFromPolicy(b.acceptFromLookup(), logger)
	return b
}

func newDirGRPCServer(dir string, logger *slog.Logger, service localpb.LocalServer) *grpc.Server {
	conns := newLocalAccountLimits(logger)
	allow := func(c Caller) bool { return c.UID == uint32(os.Geteuid()) }
	logReject := func(c Caller) {
		logger.Warn(EvConnectionRejected, "uid", c.UID, "pid", c.PID)
	}
	creds := newPeerCredCreds(embeddedReadPeerCred, allow, logReject, conns)
	opts := []grpc.ServerOption{
		grpc.Creds(creds),
		grpc.ConnectionTimeout(localHandshakeTimeout),
		grpc.MaxConcurrentStreams(uint32(localStreamLimit)),
		grpc.WaitForHandlers(true),
	}
	opts = append(opts, versionServerOptions()...)
	opts = append(opts,
		grpc.ChainUnaryInterceptor(dirUnservedUnary(dir)),
		grpc.ChainStreamInterceptor(dirUnservedStream(dir)),
	)
	srv := grpc.NewServer(opts...)
	localpb.RegisterLocalServer(srv, service)
	return srv
}

func dirNoBrokerError(dir string) error {
	return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		"no Broker runs on persistence directory %s; this command needs a running Broker", dir))
}

func dirUnservedUnary(dir string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !dirServedMethods[info.FullMethod] {
			return nil, dirNoBrokerError(dir)
		}
		return handler(ctx, req)
	}
}

func dirUnservedStream(dir string) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !dirServedMethods[info.FullMethod] {
			return dirNoBrokerError(dir)
		}
		return handler(srv, ss)
	}
}

// dirService serves the calls in dirServedMethods over a Broker without a link.
type dirService struct {
	localpb.UnimplementedLocalServer
	b   *Broker
	dir string
	src cardSource
}

func (s *dirService) Hello(ctx context.Context, req *localpb.HelloRequest) (*localpb.HelloResponse, error) {
	return s.b.Hello(ctx, req)
}

func (s *dirService) GetConfig(ctx context.Context, req *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
	return s.b.GetConfig(ctx, req)
}

func (s *dirService) SetConfig(ctx context.Context, req *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
	return s.b.SetConfig(ctx, req)
}

func (s *dirService) ListBrokers(_ context.Context, _ *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
	clock := s.b.deps.Clock
	if clock == nil {
		clock = SystemClock()
	}
	return &localpb.ListBrokersResponse{
		Brokers: directoryListBrokers(s.b.deps.Pairing, s.b.deps.Config, clock.Now()),
		Local: &localpb.LocalBrokerState{
			Degraded: s.b.degradedState(),
			Offline:  s.b.offline(),
		},
	}, nil
}

func (s *dirService) Disconnect(ctx context.Context, req *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
	return s.b.Disconnect(ctx, req)
}

func (s *dirService) ExportCard(ctx context.Context, req *localpb.ExportCardRequest) (*localpb.ExportCardResponse, error) {
	return s.b.exportCard(s.src)
}

func (s *dirService) AddPeer(ctx context.Context, req *localpb.AddPeerRequest) (*localpb.AddPeerResponse, error) {
	return s.b.addPeer(ctx, req, s.src)
}

// DialLocal returns an in-process connection to the directory's local service.
func (d *Dir) DialLocal(ctx context.Context) (net.Conn, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.closed:
		return nil, errDirClosed
	default:
	}
	server, client, err := newEmbeddedConnPair()
	if err != nil {
		return nil, err
	}
	if err := d.listener.enqueue(server); err != nil {
		_ = server.Close()
		_ = client.Close()
		select {
		case <-d.closed:
			return nil, errDirClosed
		default:
			return nil, err
		}
	}
	return client, nil
}

// Close stops the service, closes config and releases the lock.
func (d *Dir) Close() {
	d.close.Do(func() {
		close(d.closed)
		_ = d.listener.Close()
		if d.srv != nil {
			d.srv.Stop()
		}
		if d.b != nil {
			d.b.cancel()
		}
		if d.cfg != nil {
			d.cfg.Close()
		}
		if d.lock != nil {
			d.lock.Release()
		}
	})
}
