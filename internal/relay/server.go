package relay

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// registration is one rendezvous id's registration: the registration leg, the
// relay user and key it authenticated with, and the public key it proved.
type registration struct {
	rendezvousID string
	leg          *leg
	user         string
	keyID        string
	publicKey    []byte
}

// pendingJoin is one dial leg waiting for the target's accept leg.
type pendingJoin struct {
	joinID   []byte
	dialLeg  *leg
	target   *registration
	deadline time.Time
	done     chan struct{}
}

// relayedConn is one joined pair of legs.
type relayedConn struct {
	dialLeg        *leg
	acceptLeg      *leg
	dialerUser     string
	targetUser     string
	rendezvousID   string
	bytesUp        int64
	bytesDown      int64
	throttled      atomic.Int64
	lastActivity   atomic.Int64
	waiting        atomic.Int32
	closeConnsOnce sync.Once

	// sweepReason, when set, replaces the close reason the splice would report,
	// so that a connection closed for a revoked key logs key_invalid.
	sweepMu     sync.Mutex
	sweepReason string
}

// markSwept records the reason a sweep closes the connection with.
func (rc *relayedConn) markSwept(reason string) {
	rc.sweepMu.Lock()
	rc.sweepReason = reason
	rc.sweepMu.Unlock()
}

// swept returns the reason a sweep recorded, or the empty string.
func (rc *relayedConn) swept() string {
	rc.sweepMu.Lock()
	defer rc.sweepMu.Unlock()
	return rc.sweepReason
}

// closeConns closes both legs' TCP connections once.
func (rc *relayedConn) closeConns() {
	rc.closeConnsOnce.Do(func() {
		_ = rc.dialLeg.conn.Close()
		_ = rc.acceptLeg.conn.Close()
	})
}

// dropJoinByID drops a pending join named by an accept leg taken beyond the
// relay's total and refuses its dial leg at once.
func (s *server) dropJoinByID(joinID []byte) {
	s.keys.mu.Lock()
	join := s.joins[string(joinID)]
	if join == nil {
		s.keys.mu.Unlock()
		return
	}
	delete(s.joins, string(joinID))
	if join.dialLeg.join == join {
		join.dialLeg.join = nil
	}
	s.limits.user(join.dialLeg.key.owner.User).relayedConnections--
	if join.target.user != join.dialLeg.key.owner.User {
		s.limits.user(join.target.user).relayedConnections--
	}
	close(join.done)
	s.keys.mu.Unlock()
	join.dialLeg.refuse(relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
}

// server is one running relay. Its state tables, limit counters and key set are
// all guarded by keys.mu; the certificate pair and the configuration are
// swapped as single values so that a handshake or a check reads the value
// current at that moment.
type server struct {
	cfg    atomic.Pointer[Config]
	cert   atomic.Pointer[tls.Certificate]
	keys   *keyState
	limits *limitState
	conns  *connLog
	clock  func() time.Time

	// users is the adopted users and keys file, for the status record's counts
	// and for a reload to replace.
	users atomic.Pointer[relayusers.File]

	// guard the users watch state the status record reports.
	watchMu               sync.Mutex
	usersWatch            string
	usersWatchFailedSince time.Time
	usersCheckedAt        time.Time
	usersError            string

	// onConfigAdopted, when set before the configuration watcher starts, is
	// called after a valid configuration is adopted.
	onConfigAdopted func(Config)

	// sourceOf maps a remote host:port to its limit source. It is the
	// per-source prefix rule by default and a seam tests replace before the
	// server starts; production code never replaces it.
	sourceOf func(remote string) string
	// beforeRegistered and beforeJoinOffer are test seams: the first runs while
	// a registration's writer is held and before Registered is written, the
	// second just before a dial sends its join offer.
	beforeRegistered func(l *leg)
	beforeJoinOffer  func(dialLeg, target *leg)

	listener net.Listener
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	wg       sync.WaitGroup

	// Guarded by keys.mu.
	legs          map[*leg]struct{}
	registrations map[string]*registration
	joins         map[string]*pendingJoin
	relayed       map[*relayedConn]struct{}
}

// newServer returns a relay server that has not bound its address yet. The
// caller sets the test seams it needs and calls start.
func newServer(cfg Config, cert *tls.Certificate, keys *keyState, log *slog.Logger) *server {
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	clock := time.Now
	s := &server{
		keys:          keys,
		limits:        newLimitState(),
		conns:         newConnLog(log, clock),
		clock:         clock,
		sourceOf:      sourcePrefix,
		done:          make(chan struct{}),
		legs:          make(map[*leg]struct{}),
		registrations: make(map[string]*registration),
		joins:         make(map[string]*pendingJoin),
		relayed:       make(map[*relayedConn]struct{}),
	}
	s.cfg.Store(&cfg)
	s.cert.Store(cert)
	return s
}

// startServer binds the configured address, accepts connections until ctx ends
// and returns the server. Cancelling ctx closes every leg; wait reports when
// every goroutine the server started has ended.
func startServer(ctx context.Context, cfg Config, cert *tls.Certificate, keys *keyState, log *slog.Logger) (*server, error) {
	s := newServer(cfg, cert, keys, log)
	if err := s.start(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// start binds the configured address and begins accepting.
func (s *server) start(ctx context.Context) error {
	if err := s.bind(ctx); err != nil {
		return err
	}
	s.launch()
	return nil
}

// bind binds the configured address and prepares the server's context without
// accepting yet, so that Run can write the status record before the first
// connection is served.
func (s *server) bind(ctx context.Context) error {
	if s.cert.Load() == nil {
		return errors.New("relay: no certificate configured")
	}
	cfg := s.cfg.Load()
	listener, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return err
	}
	s.listener = listener
	s.ctx, s.cancel = context.WithCancel(ctx)
	return nil
}

// launch starts accepting connections and prepares to stop when the context
// ends.
func (s *server) launch() {
	s.wg.Add(3)
	go s.serve()
	go s.tick()
	go func() {
		defer s.wg.Done()
		<-s.ctx.Done()
		_ = s.listener.Close()
		s.stopLegs()
	}()
	go func() {
		s.wg.Wait()
		s.conns.flush()
		close(s.done)
	}()
}

// stopBound closes a listener bound by bind when no goroutine was launched for
// it yet.
func (s *server) stopBound() {
	if s.cancel != nil {
		s.cancel()
	}
	if s.listener != nil {
		_ = s.listener.Close()
	}
}

// addr returns the bound listen address.
func (s *server) addr() string {
	return s.listener.Addr().String()
}

// wait blocks until the server stopped and every goroutine it started ended.
func (s *server) wait() {
	<-s.done
}

// serve accepts connections and applies the relay-wide limits at accept, before
// any TLS work starts.
func (s *server) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		remote := conn.RemoteAddr().String()
		source, admitted, beyond := s.admit(remote)
		if !admitted {
			_ = conn.Close()
			continue
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.serveConn(conn, remote, source, beyond)
		}()
	}
}

// tick writes the unauthenticated connections log once a minute.
func (s *server) tick() {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.conns.flushIfDue()
		}
	}
}

// serveConn runs one admitted connection: the TLS handshake, the ClientHello,
// authentication and the request's handler. The connection is counted against
// its source until its key is valid.
func (s *server) serveConn(conn net.Conn, remote, source string, beyond bool) {
	l := &leg{
		srv:        s,
		conn:       conn,
		remote:     remote,
		source:     source,
		beyond:     beyond,
		acceptedAt: s.clock(),
	}
	s.trackLeg(l)
	if s.ctx.Err() != nil {
		l.closeWith(closeRelayStopping)
		return
	}
	l.serve()
}

// trackLeg records l so that a stop can close it.
func (s *server) trackLeg(l *leg) {
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	s.legs[l] = struct{}{}
}

// stopLegs closes every leg still open so that its goroutine can end.
func (s *server) stopLegs() {
	s.keys.mu.Lock()
	legs := make([]*leg, 0, len(s.legs))
	for l := range s.legs {
		legs = append(legs, l)
	}
	s.keys.mu.Unlock()
	for _, l := range legs {
		_ = l.conn.Close()
	}
}

// admit applies the relay-wide total and the per-source limit at TCP accept.
// It returns the connection's source, whether it was admitted, and whether it
// was taken beyond the total and must be answered UNAVAILABLE after its
// ClientHello.
func (s *server) admit(remote string) (source string, admitted, beyond bool) {
	cfg := s.cfg.Load()
	source = s.sourceOf(remote)
	limitRemote := remote
	if source != sourcePrefix(remote) {
		limitRemote = remoteForSource(source)
	}
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	return s.limits.accept(limitRemote, cfg.maxConnections, cfg.maxUnauthenticatedPerSource)
}

// remoteForSource returns a remote host:port whose source prefix is source, so
// that the limit accounting sees the source a test seam selected.
func remoteForSource(source string) string {
	prefix, err := netip.ParsePrefix(source)
	if err != nil {
		return source
	}
	return netip.AddrPortFrom(prefix.Addr(), 0).String()
}

// authenticate resolves a presented key and, when it is valid, records the leg
// with its relay user and key and releases its hold on its source, all in one
// critical section so a concurrent sweep cannot miss the leg or double release
// the source.
func (s *server) authenticate(l *leg, key string) (keyedKey, bool) {
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	kk, ok := s.keys.lookupLocked(key)
	if !ok {
		return keyedKey{}, false
	}
	l.authenticated = true
	l.key = kk
	s.keys.addLocked(l, kk)
	l.sourceReleased = true
	s.limits.releaseSource(l.source)
	return kk, true
}

// replaceKeySet swaps the key set and closes, outside the mutex, every leg and
// relayed connection whose key the new set lacks, with close_reason key_invalid.
func (s *server) replaceKeySet(next map[[32]byte]relayusers.KeyOwner) {
	for _, conn := range s.keys.swapKeySet(next) {
		s.closeKeyInvalid(conn)
	}
}

// closeKeyInvalid closes one connection a key set swap invalidated. A relayed
// connection logs one relayed line and its legs none; a leg logs its own line.
func (s *server) closeKeyInvalid(conn keyedConn) {
	switch c := conn.(type) {
	case *leg:
		c.closeWith(closeKeyInvalid)
	case *relayedConn:
		c.markSwept(closeKeyInvalid)
		c.closeConns()
	}
}

// errNoALPN is the handshake error of a client that offers no relay ALPN. It
// is a sentinel so the failure can be counted as tls_no_alpn.
var errNoALPN = errors.New("relay: the client offers no " + relaypb.ALPN)

// clientHelloSeen records whether a TLS handshake read a ClientHello and
// whether that ClientHello offered TLS 1.3. The GetConfigForClient callback
// fills it on the leg's goroutine before version negotiation.
type clientHelloSeen struct {
	seen  bool
	tls13 bool
}

// tlsConfig returns the configuration of one accepted connection: TLS 1.3
// only, the relay protocol's ALPN and the certificate pair current when the
// handshake starts. seen, when not nil, records the ClientHello the handshake
// reads.
func (s *server) tlsConfig(seen *clientHelloSeen) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		NextProtos: []string{relaypb.ALPN},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if seen != nil {
				seen.seen = true
				for _, version := range hello.SupportedVersions {
					if version == tls.VersionTLS13 {
						seen.tls13 = true
						break
					}
				}
			}
			for _, proto := range hello.SupportedProtos {
				if proto == relaypb.ALPN {
					return nil, nil
				}
			}
			return nil, errNoALPN
		},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert := s.cert.Load()
			if cert == nil {
				return nil, errors.New("relay: no certificate configured")
			}
			return cert, nil
		},
	}
}
