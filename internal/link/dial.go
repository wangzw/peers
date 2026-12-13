package link

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// Start makes the peers on which this side is the dialer begin dialing. It
// creates the link record of every peer in the table, returns without waiting
// for a dial, does nothing when called again or after Close, and leaves an
// already established record unchanged.
func (l *Link) Start() {
	l.mu.Lock()
	if l.started || l.closed {
		l.mu.Unlock()
		return
	}
	l.started = true
	l.mu.Unlock()

	// Starting the notifier here delivers up events posted before Start,
	// including one from a connection an inbound handshake established.
	l.notifier.start()

	for _, peer := range l.peers.Peers() {
		switch peer.Role {
		case pairing.RoleAcceptor:
			l.mu.Lock()
			l.ensureRecord(peer.Fingerprint, pairing.RoleAcceptor, PhaseWaiting)
			l.mu.Unlock()
		case pairing.RoleDialer:
			l.mu.Lock()
			rec := l.ensureRecord(peer.Fingerprint, pairing.RoleDialer, PhaseDialing)
			start := rec.cancelLoop == nil && rec.conn == nil && rec.phase != PhaseEstablished
			l.mu.Unlock()
			if start {
				l.startDialLoop(peer.Fingerprint, nil, nil, false)
			}
		}
	}
}

// A failing enumeration only loses the same-network preference, not a reason to
// stop dialing.
func (l *Link) localNetworks() []*net.IPNet {
	f := l.localNets
	if f == nil {
		f = defaultLocalNets
	}
	nets, err := f()
	if err != nil {
		l.logger.Debug("link: cannot enumerate local networks", "error", err)
		return nil
	}
	return nets
}

// startDialLoop starts the dial loop of one record. initial, when not nil, is a
// connection that was already paired and must run before the first backoff,
// even when Drop removed the record or canceled the loop context between
// install and this call. startWithBackoff makes the loop wait one reconnect
// interval before dialing. A loop already running for the same peer is
// canceled first.
func (l *Link) startDialLoop(fp Fingerprint, initial *conn, delivered <-chan struct{}, startWithBackoff bool) {
	l.mu.Lock()
	rec := l.records[fp]
	if rec == nil || l.closed {
		closed := l.closed
		if initial == nil {
			l.mu.Unlock()
			return
		}
		if closed {
			// Close did not collect this connection: its record was lost to Drop,
			// so close it before running it, or a buffered state frame would
			// reach its handler after Close returned. It must not join wg either:
			// Close may already be waiting on it.
			l.mu.Unlock()
			initial.closeAsync(FailConnectionLost)
			l.runConn(initial, delivered)
			return
		}
		// The connection must run even though Drop removed the record: Drop
		// waits for its state handler, so without it Drop blocks forever and
		// every later install of the peer waits on that Drop. No dial loop
		// follows, since the peer is gone.
		l.wg.Add(1)
		l.mu.Unlock()
		go func() {
			defer l.wg.Done()
			l.runConn(initial, delivered)
		}()
		return
	}
	if rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	ctx, cancel := context.WithCancel(l.rootCtx)
	rec.cancelLoop = cancel
	l.wg.Add(1)
	l.mu.Unlock()

	go func() {
		defer l.wg.Done()
		if l.beforeDialLoop != nil {
			l.beforeDialLoop()
		}
		// install accepted the connection, so it must run whatever happened to
		// the record or this loop's context since: Drop waits for its state
		// handler before posting onDown.
		if initial != nil {
			l.runConn(initial, delivered)
			startWithBackoff = true
		}
		l.dialLoop(ctx, rec, startWithBackoff)
	}()
}

type dialOutcome int

const (
	roundEstablished dialOutcome = iota
	roundFailed
	roundRejected
)

func (l *Link) dialLoop(ctx context.Context, rec *record, startWithBackoff bool) {
	for {
		if ctx.Err() != nil {
			return
		}

		if !startWithBackoff {
			if l.dialRound(ctx, rec) == roundRejected {
				return
			}
		}
		startWithBackoff = false

		if !l.waitBackoff(ctx, rec) {
			return
		}
	}
}

// staleLocked reports whether this dial loop no longer owns rec: the peer was
// dropped, another connection was installed, or the Link closed. The caller
// must hold l.mu.
func (l *Link) staleLocked(rec *record) bool {
	return l.records[rec.fp] != rec || l.closed || rec.conn != nil
}

// recordLiveLocked reports whether rec still covers the peer with no connection
// installed, so a dial result may update its state. The caller must hold l.mu.
func (l *Link) recordLiveLocked(rec *record) bool {
	return l.records[rec.fp] == rec && rec.conn == nil
}

// dialRound tries the candidates of fp once, in order, until one address
// reaches a TLS connection whose certificate fingerprint is fp and the Hello
// exchange succeeds. On success it runs the connection and returns only after
// the link ended.
func (l *Link) dialRound(ctx context.Context, rec *record) dialOutcome {
	fp := rec.fp
	now := l.clock.Now()

	l.mu.Lock()
	if l.staleLocked(rec) {
		l.mu.Unlock()
		return roundRejected
	}
	rec.phase = PhaseDialing
	inGrace := !rec.graceUntil.IsZero() && now.Before(rec.graceUntil)
	interruptedAt := rec.interruptedAt
	l.mu.Unlock()

	addrs, last := l.peers.Candidates(fp)
	local := l.localNetworks()
	var candidates []string
	if inGrace {
		candidates = orderCandidatesInGrace(addrs, last, local, l.relayUsable)
	} else {
		candidates = orderCandidates(addrs, last, local)
	}

	relayTried := false
	relayAllTargetNotRegistered := true
	relayAllRegisteredBefore := true

	for _, addr := range candidates {
		if ctx.Err() != nil {
			return roundFailed
		}

		gen := l.dropGeneration(fp)
		tc, id, target, attempt, ok := l.dialCandidate(ctx, rec, fp, addr, interruptedAt)
		if attempt.tried {
			relayTried = true
			// An attempt that got past TLS to the peer proves the target is
			// registered there, so it clears "every relay said not registered"
			// whatever fails afterwards.
			if ok || attempt.failure.Reason != RelayFailTargetNotRegistered {
				relayAllTargetNotRegistered = false
			}
			if !ok && !attempt.registeredBefore {
				relayAllRegisteredBefore = false
			}
		}
		if !ok {
			continue
		}

		l.mu.Lock()
		if l.staleLocked(rec) {
			l.mu.Unlock()
			_ = tc.Close()
			return roundRejected
		}
		rec.phase = PhaseHandshaking
		l.mu.Unlock()

		c, err := l.openClientStream(tc, id, target)
		if err != nil {
			// openClientStream closed the transport; try the next address.
			continue
		}
		c.role = pairing.RoleDialer

		salt, failure, peerVersion, handshakeErr := l.dialerHandshake(c)
		if handshakeErr != nil || failure != FailNone {
			c.closeAfterFailedHandshake(failedHandshakeReason(failure))

			if failure == FailNotAPeer {
				l.mu.Lock()
				if l.recordLiveLocked(rec) {
					rec.phase = PhaseRejected
					rec.lastFailure = FailNotAPeer
					if ctx.Err() == nil {
						l.postFailure(fp, failureReportLocked(rec))
					}
				}
				l.mu.Unlock()
				l.auditPeerRejected(fp)
				return roundRejected
			}

			l.mu.Lock()
			if l.recordLiveLocked(rec) {
				rec.lastFailure = failure
				rec.peerVersion = peerVersion
				if ctx.Err() == nil {
					l.postFailure(fp, failureReportLocked(rec))
				}
			}
			l.mu.Unlock()
			return roundFailed
		}

		l.peers.ObserveConnected(fp, addr)
		delivered, ok := l.install(fp, pairing.RoleDialer, c, salt, gen)
		if !ok {
			c.closeAsync(FailConnectionLost)
			return roundRejected
		}
		l.runConn(c, delivered)
		return roundEstablished
	}

	l.mu.Lock()
	if l.recordLiveLocked(rec) {
		rec.lastFailure = FailUnreachable
		rec.peerVersion = 0
		// A canceled loop abandons the round: it records the failure to show in
		// the state but posts no report.
		if ctx.Err() == nil {
			report := failureReportLocked(rec)
			report.NotRegisteredOnly = relayTried && relayAllTargetNotRegistered &&
				relayAllRegisteredBefore && !interruptedAt.IsZero()
			l.postFailure(fp, report)
		}
	}
	l.mu.Unlock()
	return roundFailed
}

// relayUsable is called outside Link.mu.
func (l *Link) relayUsable(relay string) bool {
	return l.relays != nil && l.relays.Usable(relay)
}

// relayAttempt records what one candidate attempt reported about a relay.
type relayAttempt struct {
	// tried reports that the round attempted a relay.
	tried bool
	// failure is the outcome recorded for that relay.
	failure RelayFailure
	// registeredBefore reports that the relay's registration began before the
	// record's interruption time.
	registeredBefore bool
}

// dialCandidate makes one attempt at addr and returns the TLS connection, the
// peer identity and the gRPC target: the relay's canonical host:port for a
// relayed attempt, addr for a direct one. A relay attempt records its outcome
// in LastRelayFailure and reports it in the returned relayAttempt; a direct
// attempt or a skipped relay changes nothing.
func (l *Link) dialCandidate(ctx context.Context, rec *record, fp Fingerprint, addr string, interruptedAt time.Time) (*tls.Conn, peerIdentity, string, relayAttempt, bool) {
	check := func(presented Fingerprint) bool { return presented == fp }

	if !isRelayAddress(addr) {
		tc, id, err := l.dialTLS(ctx, addr, check)
		if err != nil {
			return nil, peerIdentity{}, "", relayAttempt{}, false
		}
		return tc, id, addr, relayAttempt{}, true
	}

	relay, rendezvous, err := relayaddr.Parse(addr)
	if err != nil {
		return nil, peerIdentity{}, "", relayAttempt{}, false
	}
	if l.relays == nil || !l.relays.Usable(relay) {
		return nil, peerIdentity{}, "", relayAttempt{}, false
	}
	tc, id, err := l.dialRelayTLS(ctx, relay, rendezvous, relayclient.PurposeLink, check)
	if err != nil {
		failure := relayAttemptFailure(relay, err)
		l.setLastRelayFailure(rec, failure)
		// A refusal for this side's relay resources may be caused by an
		// established file-transfer connection holding a relay slot; close the
		// newest one through this relay before the next round so the link can
		// rejoin.
		if failure.Reason == RelayFailUserLimit || relayRefusalFreesFileConn(err) {
			l.closeNewestDataConnThrough(relay)
		}
		since := l.relays.RegisteredSince(relay)
		return nil, peerIdentity{}, "", relayAttempt{
			tried:            true,
			failure:          failure,
			registeredBefore: !since.IsZero() && since.Before(interruptedAt),
		}, false
	}
	l.setLastRelayFailure(rec, RelayFailure{})
	return tc, id, relay, relayAttempt{tried: true}, true
}

// relayAttemptFailure maps a failed relay attempt to the outcome recorded in
// LastRelayFailure.
func relayAttemptFailure(relay string, err error) RelayFailure {
	var mismatch *identityMismatchError
	if errors.As(err, &mismatch) {
		return RelayFailure{Reason: RelayFailWrongEndpoint, Relay: relay}
	}
	var relayErr *relayclient.Error
	if errors.As(err, &relayErr) {
		switch relayErr.Reason {
		case relayclient.TargetNotRegistered:
			return RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: relay}
		case relayclient.UserLimit:
			return RelayFailure{Reason: RelayFailUserLimit, Relay: relay, Limit: relayErr.LimitName(), LimitValue: relayErr.LimitValue, DialWaitUntil: relayErr.DialWaitUntil}
		case relayclient.CannotJoin:
			return RelayFailure{Reason: RelayFailCannotJoin, Relay: relay}
		case relayclient.RelayFull:
			return RelayFailure{Reason: RelayFailRelayFull, Relay: relay}
		case relayclient.QuotaExhausted:
			return RelayFailure{Reason: RelayFailQuotaExhausted, Relay: relay, Until: relayErr.ResetsAt, DialWaitUntil: relayErr.DialWaitUntil}
		}
	}
	return RelayFailure{}
}

// It reports false when the loop must exit.
func (l *Link) waitBackoff(ctx context.Context, rec *record) bool {
	// The interval bounds are read for every wait, so a configuration change
	// applies to the next one.
	min := l.settings.ReconnectMin()
	max := l.settings.ReconnectMax()
	// The offset is drawn before the lock: the random source may block.
	var raw uint64
	if l.offset == nil {
		raw = l.randomUint64()
	}

	l.mu.Lock()
	// A probe replacing the connection decided the outcome of this loop: on
	// success the new connection makes the loop stale, and on failure clearing
	// the mark lets the loop back off below.
	for rec.replacing {
		if l.staleLocked(rec) {
			l.mu.Unlock()
			return false
		}
		done := rec.replaceDone
		l.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return false
		}
		l.mu.Lock()
	}
	if l.staleLocked(rec) {
		// A new connection took over while this loop was finishing; it must not
		// overwrite the state of an established link with a backoff.
		l.mu.Unlock()
		return false
	}

	now := l.clock.Now()
	var interval time.Duration
	switch {
	case rec.interrupted:
		// The first wait after an interruption is only an offset.
		rec.interrupted = false
	case !rec.graceUntil.IsZero() && now.Before(rec.graceUntil):
		interval = min
	default:
		interval = backoffDelay(rec.backoffStep, min, max)
		rec.backoffStep++
	}
	bound := interval / 2
	if interval == 0 {
		bound = min / 2
	}
	var offset time.Duration
	if bound > 0 {
		if l.offset != nil {
			offset = l.offset(bound)
		} else {
			offset = time.Duration(raw % uint64(bound))
		}
	}
	delay := interval + offset

	// Arm the timer before publishing the backoff: an observer that sees
	// PhaseBackoff may advance the clock to NextDial at once, and a timer armed
	// after the unlock would wait for an advance that never comes.
	signal := make(chan struct{})
	var once sync.Once
	stop := l.clock.AfterFunc(delay, func() {
		once.Do(func() { close(signal) })
	})
	rec.phase = PhaseBackoff
	rec.nextDial = now.Add(delay)
	l.mu.Unlock()

	select {
	case <-signal:
	case <-rec.kick:
	case <-ctx.Done():
		if stop != nil {
			stop()
		}
		return false
	}
	if stop != nil {
		stop()
	}
	return ctx.Err() == nil
}
