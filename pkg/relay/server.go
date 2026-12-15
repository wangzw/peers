package relay

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sort"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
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

// timeScaler divides a duration the engine measures in real time by the
// test-build factor New read. The zero value divides nothing, so a release
// build and a test build without the factor both scale every duration to
// itself.
type timeScaler func(time.Duration) time.Duration

// scale returns d divided by the test-build factor, or d unchanged when New
// installed none.
func (s timeScaler) scale(d time.Duration) time.Duration {
	if s == nil {
		return d
	}
	return s(d)
}

// Server is the relay engine.
type Server struct {
	cfgMu sync.RWMutex
	cfg   Config

	deps      Deps
	clock     Clock
	rand      io.Reader
	macKey    [32]byte
	timeScale timeScaler

	usersMu sync.RWMutex
	users   UserSource

	ledger    *ledger
	admission *admission
	meter     *meter

	handlerOnce sync.Once
	handler     http.Handler

	tlsOnce   sync.Once
	tlsConfig *tls.Config

	lifeMu      sync.Mutex
	started     bool
	stopped     bool
	stopCh      chan struct{}
	serveCalled bool
	httpSrv     *http.Server

	sessions *sessions

	// warningsMu orders the warning changes against their events. It is held
	// across the sink call so that a clear cannot be emitted before the raise
	// it answers.
	warningsMu sync.Mutex

	// registry state, guarded by ledger.mu
	nonces           map[string]*nonceEntry
	refusalWindows   map[string]*refusalWindow
	regsByID         map[string]*registration
	regsByRendezvous map[string]*registration
	dials            map[string]*dial
	warningState     map[string]string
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
		clock = defaultClock()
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
		cfg:              cfg,
		deps:             d,
		clock:            clock,
		rand:             reader,
		macKey:           macKey,
		timeScale:        newRelayTimeScale(),
		users:            d.Users,
		nonces:           map[string]*nonceEntry{},
		refusalWindows:   map[string]*refusalWindow{},
		regsByID:         map[string]*registration{},
		regsByRendezvous: map[string]*registration{},
		dials:            map[string]*dial{},
		warningState:     map[string]string{},
	}
	s.ledger = newLedger(clock)
	s.ledger.setLimits(d.Limits)
	s.ledger.setRelayLimits(cfg.MaxRelayedConnections, cfg.Bandwidth)
	s.admission = newAdmission(admissionConfigFrom(cfg), clock.Now)
	s.meter = newMeter(d.Usage, d.Events, clock.Now)
	s.meter.limits = s.effectiveQuotaLimit
	s.meter.onQuotaExhausted = s.handleQuotaExhausted
	s.ledger.setMeter(s.meter)
	s.sessions = newSessions()
	return s, nil
}

// effectiveQuotaLimit returns the quota limit in force for user. The meter
// calls it without the meter's mutex held.
func (s *Server) effectiveQuotaLimit(user string) quotaLimit {
	s.ledger.mu.Lock()
	defer s.ledger.mu.Unlock()
	return quotaLimitOf(s.ledger.limitsFor(user))
}

// handleQuotaExhausted reports user's used-up quota, when emit asks for it, and
// closes every established relayed connection of the user when closeConnections
// asks for it. A counted crossing message in flight defers the close to its
// finishCrossing callback. It is called outside every engine lock.
func (s *Server) handleQuotaExhausted(user string, quota int64, resetsAt time.Time, emit, closeConnections bool) {
	if emit {
		s.emit(QuotaUsedUp{User: user, Quota: quota, ResetsAt: resetsAt})
	}
	if closeConnections {
		s.closeUserConnections(user)
	}
}

// closeUserConnections cancels every paired dial of user with cause
// quotaExhausted. It holds the ledger mutex only to collect the cancellations.
func (s *Server) closeUserConnections(user string) {
	var cancels []context.CancelCauseFunc
	s.ledger.mu.Lock()
	for _, d := range s.dials {
		if !d.paired || d.ended || d.cancel == nil {
			continue
		}
		if d.dialerUser == user || d.targetUser == user {
			cancels = append(cancels, d.cancel)
		}
	}
	s.ledger.mu.Unlock()
	for _, cancel := range cancels {
		cancel(causeQuotaExhausted)
	}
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
	go s.minuteLoop()
	go s.usageLoop()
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

// minuteLoop runs the per-minute tasks.
func (s *Server) minuteLoop() {
	for {
		timer := s.clock.NewTimer(s.timeScale.scale(time.Minute))
		select {
		case <-s.stopCh:
			timer.Stop()
			return
		case <-timer.C():
		}
		s.runMinute()
	}
}

// runMinute flushes the per-minute counts and saves usage.
func (s *Server) runMinute() {
	s.flushRefusalWindows()
	s.emitSummaries()
	s.syncWarnings()
	s.meter.save()
}

// usageLoop reports the usage events at UsageLogInterval.
func (s *Server) usageLoop() {
	for {
		timer := s.clock.NewTimer(s.timeScale.scale(s.config().UsageLogInterval))
		select {
		case <-s.stopCh:
			timer.Stop()
			return
		case <-timer.C():
		}
		s.emitUsage()
	}
}

// emitUsage reports the current usage lines.
func (s *Server) emitUsage() {
	s.ledger.mu.Lock()
	counts := s.ledger.counts()
	held := make(map[string]heldNow, len(counts.users))
	for name, h := range counts.users {
		held[name] = heldNow{registrations: h.registrations, relayedConnections: h.relayedConnections}
	}
	relayed := counts.relayedConnections
	s.ledger.mu.Unlock()
	s.meter.emitUsage(held, relayed)
}

// Serve serves the relay on l until Shutdown.
func (s *Server) Serve(l net.Listener) error {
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
	// Assigning httpSrv under the lock Shutdown uses removes the window in which
	// Shutdown reads no server and returns while Serve goes on serving.
	s.lifeMu.Lock()
	if s.stopped || s.serveCalled {
		s.lifeMu.Unlock()
		return http.ErrServerClosed
	}
	s.serveCalled = true
	s.httpSrv = httpSrv
	s.lifeMu.Unlock()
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
	current := s.config()
	if cfg.Address != current.Address {
		return fieldError("Config.Address", "cannot change while running")
	}
	if cfg.Mode != current.Mode {
		return fieldError("Config.Mode", "cannot change while running")
	}
	if err := cfg.validateChanges(); err != nil {
		return err
	}
	cfg.TLS = current.TLS
	s.cfgMu.Lock()
	s.cfg = cfg
	s.cfgMu.Unlock()
	s.admission.reconfigure(admissionConfigFrom(cfg))
	s.ledger.mu.Lock()
	s.ledger.setRelayLimits(cfg.MaxRelayedConnections, cfg.Bandwidth)
	s.ledger.mu.Unlock()
	s.syncWarnings()
	return nil
}

// SetUsers adopts users as the source requests authenticate against.
func (s *Server) SetUsers(users UserSource) (finish func()) {
	s.usersMu.Lock()
	s.users = users
	s.usersMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() { s.finishUsers(users) })
	}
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
	s.ledger.mu.Unlock()

	usage, now := s.meter.usageAt()
	snap.Now = now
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
	quotaLimits := make(map[string]quotaLimit, len(names))
	s.ledger.mu.Lock()
	for name := range names {
		quotaLimits[name] = quotaLimitOf(s.ledger.limitsFor(name))
	}
	s.ledger.mu.Unlock()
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
		if lim := quotaLimits[name]; lim.quota > 0 {
			record.Quota = lim.quota
			record.QuotaUsed = userUsage.QuotaUsed
			_, record.QuotaResetsAt = periodBounds(lim.period, now)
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
	if message := connectionCapsWarning(cfg); message != "" {
		out = append(out, Warning{Code: "connection_caps", Message: message})
	}
	if admissionState.untrustedForwarding > 0 {
		out = append(out, Warning{Code: "untrusted_forwarding", Message: untrustedForwardingWarning(admissionState)})
	}
	if code, message := s.meter.loadWarning(); code != "" {
		out = append(out, Warning{Code: code, Message: message})
	}
	return out
}

// connectionCapsWarning returns the connection_caps message, or "" when the
// caps are consistent.
func connectionCapsWarning(cfg Config) string {
	if 2*cfg.MaxRelayedConnections+cfg.MaxUnauthenticated > cfg.MaxConnections {
		return "relay.max_relayed_connections and relay.max_unauthenticated may together exceed relay.max_connections: relayed connections may be refused relay_full with limit max_connections before relay.max_relayed_connections is reached"
	}
	return ""
}

// untrustedForwardingWarning describes the untrusted forwarding requests.
func untrustedForwardingWarning(state admissionState) string {
	return fmt.Sprintf("%d requests in the last 10 minutes carried a forwarding header from %s outside relay.trusted_gateways; every client behind that gateway is counted as one source", state.untrustedForwarding, state.lastUntrustedPeer)
}

// Shutdown stops the engine and waits for its connections to close. It stops
// accepting, tells the registration streams and the waiting dialers and data
// connections to end, closes the spliced connections with 1001, and returns once
// they have all closed. When ctx ends first it closes the rest and returns ctx's
// error.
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
	httpSrv := s.httpSrv
	s.lifeMu.Unlock()

	s.sessions.stop()

	s.ledger.mu.Lock()
	for _, d := range s.dials {
		if d.cancel != nil {
			d.cancel(causeRelayStopping)
		}
	}
	s.ledger.mu.Unlock()

	var httpErr error
	if httpSrv != nil {
		httpErr = httpSrv.Shutdown(ctx)
		if httpErr != nil {
			_ = httpSrv.Close()
		}
	}

	sessionErr := s.sessions.wait(ctx)

	s.flushRefusalWindows()
	s.emitSummaries()
	s.meter.save()
	s.emitUsage()

	if httpErr != nil {
		return httpErr
	}
	return sessionErr
}

// isStopped reports whether Shutdown has started.
func (s *Server) isStopped() bool {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	return s.stopped
}

// invalidKey reports the code of a recorded key the source no longer accepts.
func invalidKey(src UserSource, hash [32]byte) (relayproto.Code, bool) {
	if hash == ([32]byte{}) {
		return "", false
	}
	info, found := src.Lookup(hash)
	if !found {
		return relayproto.CodeKeyUnknown, true
	}
	switch info.State {
	case KeyValid:
		return "", false
	case KeyRevoked:
		return relayproto.CodeKeyRevoked, true
	case UserDisabled:
		return relayproto.CodeUserDisabled, true
	}
	return relayproto.CodeKeyUnknown, true
}

// finishUsers ends what depends on a key the adopted source no longer holds.
func (s *Server) finishUsers(src UserSource) {
	type regClose struct {
		reg  *registration
		code relayproto.Code
	}
	type dialWork struct {
		d           *dial
		waiting     bool
		res         dialResult
		acceptedEnd bool
		cancel      context.CancelCauseFunc
		failReason  string
	}
	var regs []regClose
	var dials []dialWork
	s.ledger.mu.Lock()
	for _, reg := range s.regsByID {
		if reg.stopped {
			continue
		}
		if code, bad := invalidKey(src, reg.keyHash); bad {
			regs = append(regs, regClose{reg: reg, code: code})
		}
	}
	for _, d := range s.dials {
		if d.ended {
			continue
		}
		dialerCode, dialerBad := invalidKey(src, d.dialerKeyHash)
		_, regBad := invalidKey(src, d.regKeyHash)
		acceptBad := false
		if d.accepted {
			_, acceptBad = invalidKey(src, d.acceptingKeyHash)
		}
		switch {
		case d.paired:
			if dialerBad || regBad || acceptBad {
				dials = append(dials, dialWork{d: d, cancel: d.cancel})
			}
		case d.accepted:
			if dialerBad || regBad || acceptBad {
				dials = append(dials, dialWork{d: d, acceptedEnd: true})
			}
		default:
			if dialerBad {
				dials = append(dials, dialWork{d: d, waiting: true, res: dialResult{outcome: dialKeyInvalidOutcome, keyCode: dialerCode}, failReason: "key_invalid"})
			} else if regBad {
				// P1 answers the dialer no_answer, but the relay's log
				// distinguishes an invalid key from a target that never
				// answered.
				dials = append(dials, dialWork{d: d, waiting: true, res: dialResult{outcome: dialNoAnswerOutcome}, failReason: "key_invalid"})
			}
		}
	}
	s.ledger.mu.Unlock()

	afterFinishSnapshotTestHook()

	for _, rc := range regs {
		s.closeRegistrationWithEvent(rc.reg, streamEvent{
			name:   relayproto.EventKeyInvalid,
			data:   relayproto.KeyInvalid{Code: rc.code},
			closes: true,
			reason: regKeyInvalid,
		}, regKeyInvalid)
	}
	for _, work := range dials {
		switch {
		case work.waiting:
			if s.finishDial(work.d, work.res, true) {
				s.emitDialFailed(work.d, work.failReason)
				continue
			}
			// Another path ended the dial while finish was after its snapshot.
			// A dial accepted in that window must still be ended, or a revoked
			// key would keep a token that can pair and forward.
			s.endAcceptedDial(work.d)
		case work.acceptedEnd:
			s.endAcceptedDial(work.d)
		case work.cancel != nil:
			work.cancel(causeKeyInvalid)
		}
	}
	s.meter.retain(src.HasUser)
}

// closeRegistrationWithEvent queues a closing event, stopping the registration
// outright when the queue is full.
func (s *Server) closeRegistrationWithEvent(reg *registration, ev streamEvent, reason string) {
	if !reg.send(ev) {
		s.stopRegistration(reg, reason)
	}
}

// endAcceptedDial ends an accepted dial whose data connections never paired.
func (s *Server) endAcceptedDial(d *dial) {
	s.ledger.mu.Lock()
	if d.ended {
		s.ledger.mu.Unlock()
		return
	}
	if !d.accepted {
		// Another path ended the dial (declined, timed out or abandoned)
		// without ending its reservation here.
		s.ledger.mu.Unlock()
		return
	}
	if d.paired {
		// The dial paired after finishUsers took its snapshot. Its data
		// connections are forwarding, so close them with 4002 instead of
		// releasing a reservation that is still in use.
		cancel := d.cancel
		s.ledger.mu.Unlock()
		if cancel != nil {
			cancel(causeKeyInvalid)
		}
		return
	}
	d.ended = true
	s.ledger.release(d.reservation)
	delete(s.dials, d.id)
	close(d.endCh)
	s.ledger.mu.Unlock()
	s.emitDialFailed(d, "key_invalid")
}

// syncWarnings raises and clears the warnings the engine derives from its own
// state. One call runs at a time, so a change and its event cannot be split by
// a concurrent call that derives the next change in between.
func (s *Server) syncWarnings() {
	s.warningsMu.Lock()
	defer s.warningsMu.Unlock()
	cfg := s.config()
	current := map[string]string{}
	if message := connectionCapsWarning(cfg); message != "" {
		current["connection_caps"] = message
	}
	state := s.admission.state()
	if state.untrustedForwarding > 0 {
		current["untrusted_forwarding"] = untrustedForwardingWarning(state)
	}
	s.ledger.mu.Lock()
	var raised []Warning
	var cleared []string
	for code, message := range current {
		if _, ok := s.warningState[code]; !ok {
			raised = append(raised, Warning{Code: code, Message: message})
		}
		s.warningState[code] = message
	}
	for code := range s.warningState {
		if _, ok := current[code]; !ok {
			cleared = append(cleared, code)
			delete(s.warningState, code)
		}
	}
	s.ledger.mu.Unlock()
	for _, warning := range raised {
		s.emit(WarningRaised(warning))
	}
	for _, code := range cleared {
		s.emit(WarningCleared{Code: code})
	}
}

// emitSummaries emits one UnauthenticatedSummary per source.
func (s *Server) emitSummaries() {
	for _, summary := range s.admission.summaries() {
		event := UnauthenticatedSummary{
			Sources:             summary.sources,
			Count:               summary.count,
			Evicted:             summary.reasons[reasonEvicted],
			RefusedAtAccept:     summary.reasons[reasonRefusedAtAccept],
			Deadline:            summary.reasons[reasonDeadline],
			PeerClosed:          summary.reasons[reasonPeerClosed],
			SourceLimit:         summary.reasons[reasonSourceLimit],
			RelayFull:           summary.reasons[reasonRelayFull],
			TLSAlert:            summary.reasons[reasonTLSAlert],
			TLSRelayV1:          summary.reasons[reasonTLSRelayV1],
			TLSFailed:           summary.reasons[reasonTLSFailed],
			NotHTTP:             summary.reasons[reasonNotHTTP],
			BadRequest:          summary.reasons[reasonBadRequest],
			KeyMissing:          summary.reasons[reasonKeyMissing],
			KeyUnknown:          summary.reasons[reasonKeyUnknown],
			TokenInvalid:        summary.reasons[reasonTokenInvalid],
			UntrustedForwarding: summary.untrustedForwarding,
		}
		if summary.source == sourceOther {
			event.Source = netip.Addr{}
		} else {
			event.Sources = 0
			if addr, err := netip.ParseAddr(summary.source); err == nil {
				event.Source = normalizeAddr(addr)
			} else if prefix, err := netip.ParsePrefix(summary.source); err == nil {
				event.Source = prefix.Addr()
			}
		}
		s.emit(event)
	}
}
