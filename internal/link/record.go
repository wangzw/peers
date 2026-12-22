package link

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// record is the link state for one peer; every field is guarded by Link.mu.
type record struct {
	fp          Fingerprint
	role        pairing.Role
	phase       Phase
	lastFailure FailReason
	peerVersion uint32
	nextDial    time.Time
	// graceUntil is the end of the reconnect grace period stamped when an
	// interruption sent this dialer record into backoff; zero before the first
	// interruption and once a link is established.
	graceUntil time.Time
	// interrupted reports that the first wait after the interruption has not
	// been computed yet; that wait is only an offset.
	interrupted bool
	// interruptedAt is when the dialer link was interrupted; zero before the
	// first interruption since Start and once a link is established.
	interruptedAt time.Time
	// backoffStep counts the waits of the current doubling sequence outside a
	// grace period.
	backoffStep int
	// redialUntil is the end of the current redial window of a dialer record;
	// zero when no window is open.
	redialUntil time.Time
	// stoppedSince is when the record entered PhaseStopped; zero otherwise.
	stoppedSince time.Time
	// windowFor is the link.redial_for value read when the current redial window
	// began, carried so the run log names the window that ended.
	windowFor time.Duration
	// startupTest reports that the rounds of the current dialer window or of
	// the acceptor's startup dial apply the startup test.
	startupTest bool
	// roundInProgress reports that a round is running for rec; roundSeq
	// identifies that round so a cleared flag does not clear a later round.
	roundInProgress bool
	roundSeq        uint64
	// redialDuringStartupRound reports that Redial arrived during a round that
	// applied the startup test, so before that round ends it also tries the
	// candidates the test skipped.
	redialDuringStartupRound bool
	// acceptorActive reports that the acceptor's rounds are scheduled;
	// acceptorNext is the index of the next round to run and acceptorDue holds
	// their due times.
	acceptorActive bool
	acceptorNext   int
	acceptorDue    [3]time.Time

	conn *conn
	salt []byte
	// openedHere reports that this side opened the current connection.
	openedHere bool
	// relay is the canonical host:port of the relay the current connection was
	// established through; empty when direct or with no connection.
	relay string
	// address is the remote address of the current connection: the peer's
	// address for a direct connection, or the relay's address form for a
	// relayed one. OpenData dials it to open a file-transfer connection over the
	// same path.
	address          string
	lastRelayFailure RelayFailure
	// inboundAnswers counts inbound answers that marked this record
	// handshaking; pendingKickRelay records a KickRelay for a candidate relay
	// that arrived while one marked it.
	inboundAnswers   int
	pendingKickRelay bool

	// kick signals the dial loop to end a backoff early; its capacity one keeps
	// Kick from blocking.
	kick       chan struct{}
	cancelLoop context.CancelFunc
	// loopGen identifies the current dial loop, so an exiting loop clears only
	// its own cancelLoop.
	loopGen uint64
	// loopExiting reports that the current dial loop has ended and is clearing
	// its cancelLoop; a new window must start a fresh loop rather than kick it.
	loopExiting bool

	// direct probe state: whether a probe runs, the connection it is
	// authenticating, whether it may replace the connection, and the marks that
	// hold a dial loop back meanwhile.
	probing     bool
	probeConn   *conn
	probeCancel context.CancelFunc
	probeStop   func() bool
	replacing   bool
	// replacedFailure is why the relayed connection ended while a probe replaces
	// it; it reaches lastFailure only if the replacement fails. replacedEnded
	// reports that the connection ended and its down event waits for the
	// replacement's outcome.
	replacedFailure FailReason
	replacedEnded   bool
	replaceDone     chan struct{}
}

// Subscribe registers a pair of link up and down callbacks that run in
// subscription order on the notifier goroutine; neither may be nil.
func (l *Link) Subscribe(onUp func(peer Fingerprint, salt []byte), onDown func(peer Fingerprint)) {
	if onUp == nil || onDown == nil {
		panic("link: Subscribe requires non-nil callbacks")
	}
	l.subMu.Lock()
	l.subs = append(l.subs, subscription{onUp: onUp, onDown: onDown})
	l.subMu.Unlock()
}

// OnFailure registers f, called outside the record lock after every dial round
// that ends in backoff or rejected and after every incoming Hello refused for an
// incompatible link protocol version. f must not be nil and must not block.
func (l *Link) OnFailure(f func(peer Fingerprint, r FailureReport)) {
	if f == nil {
		panic("link: OnFailure requires a non-nil callback")
	}
	l.subMu.Lock()
	l.failureSubs = append(l.failureSubs, f)
	l.subMu.Unlock()
}

// State returns a copy of the link state of peer, or the zero state with
// PhaseNone when there is no record.
func (l *Link) State(peer Fingerprint) LinkState {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.records[peer]
	if rec == nil {
		return LinkState{Phase: PhaseNone}
	}
	state := LinkState{
		Phase:       rec.phase,
		Role:        rec.role,
		LastFailure: rec.lastFailure,
		PeerVersion: rec.peerVersion,
		NextDial:    rec.nextDial,
	}
	if rec.phase == PhaseEstablished {
		state.Via = rec.relay
		state.OpenedHere = rec.openedHere
	}
	state.LastRelayFailure = rec.lastRelayFailure
	if rec.role == pairing.RoleDialer {
		switch rec.phase {
		case PhaseDialing, PhaseHandshaking, PhaseBackoff:
			state.RedialUntil = rec.redialUntil
		}
	}
	if rec.phase == PhaseStopped {
		state.StoppedSince = rec.stoppedSince
	}
	return state
}

// failureReportLocked builds the report for rec; the caller must hold Link.mu.
func failureReportLocked(rec *record) FailureReport {
	return FailureReport{LastFailure: rec.lastFailure, LastRelayFailure: rec.lastRelayFailure}
}

// Drop forgets the peer and closes its connection without waiting; the down
// notification is posted once the connection's state handler exited. It always
// invalidates the drop generation an earlier install for that peer obtained, so
// an install holding an old generation fails afterwards, and a drop may be
// repeated.
func (l *Link) Drop(peer Fingerprint) {
	l.dropPeer(peer)
}

// dropPeer does what Drop does and reports whether the record it removed held an
// established link, including a relayed connection whose end a direct probe
// holds.
func (l *Link) dropPeer(peer Fingerprint) (established bool) {
	l.mu.Lock()
	rec := l.records[peer]
	established = rec != nil && rec.phase == PhaseEstablished && (rec.conn != nil || rec.replacedEnded)
	delete(l.records, peer)
	l.dropGen[peer]++
	l.forgetSlotsLocked(peer)
	l.abandonRoundWaitersPeerLocked(peer)
	// A dropped peer loses its file-transfer connections too, whichever side
	// dialed them, and any handshake in flight is abandoned.
	l.markDataDropped(peer)
	l.closeDataConns(peer)
	if rec == nil {
		l.mu.Unlock()
		return established
	}
	if rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	if rec.probeStop != nil {
		rec.probeStop()
		rec.probeStop = nil
	}
	if rec.probeCancel != nil {
		rec.probeCancel()
	}
	if pc := rec.probeConn; pc != nil {
		pc.closeAsync(FailConnectionLost)
	}
	c := rec.conn
	if c == nil {
		l.mu.Unlock()
		return established
	}
	ch := make(chan struct{})
	l.dropping[peer] = ch
	l.mu.Unlock()

	go func() {
		c.closeAsync(FailConnectionLost)
		<-c.stateDone
		l.mu.Lock()
		l.notifier.post(event{peer: peer, reason: c.reason()})
		if l.dropping[peer] == ch {
			delete(l.dropping, peer)
		}
		l.mu.Unlock()
		close(ch)
	}()
	return established
}

// Kick ends the backoff of a dialer peer early, and keeps the prompt for the
// wait after a round in progress; it does nothing for accept-side records, a
// stopped or rejected record, other phases, or while a kick is already queued,
// and it never extends the redial window.
func (l *Link) Kick(peer Fingerprint) {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.records[peer]
	if rec == nil || rec.role != pairing.RoleDialer {
		return
	}
	switch rec.phase {
	case PhaseBackoff, PhaseDialing, PhaseHandshaking:
	default:
		return
	}
	select {
	case rec.kick <- struct{}{}:
	default:
	}
}

// KickRelay acts on every dialer record whose candidates include a relay
// address at relay (canonical host:port): a record waiting between rounds of its
// redial window starts a round after an offset drawn uniformly from
// [0, link.reconnect_min/2), and a stopped record begins a new redial window,
// with no reconnect grace period, with such a round. It does not touch an
// acceptor's startup rounds.
func (l *Link) KickRelay(relay string) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	var peers []*record
	for _, rec := range l.records {
		if rec.role == pairing.RoleDialer && (rec.phase == PhaseBackoff || rec.phase == PhaseStopped ||
			(rec.phase == PhaseHandshaking && rec.inboundAnswers > 0)) {
			peers = append(peers, rec)
		}
	}
	l.mu.Unlock()

	min := l.settings.ReconnectMin()
	cfg := l.readWindowConfig()
	for _, rec := range peers {
		addrs, _, _ := l.peers.Candidates(rec.fp)
		if !candidatesRelayAt(addrs, relay) {
			continue
		}
		l.mu.Lock()
		if l.closed || l.records[rec.fp] != rec || rec.role != pairing.RoleDialer {
			l.mu.Unlock()
			continue
		}
		switch rec.phase {
		case PhaseStopped:
			l.beginWindowLocked(rec, l.clock.Now(), windowKickRelay, cfg)
			l.mu.Unlock()
		case PhaseBackoff:
			l.mu.Unlock()
			l.armRelayKick(rec, l.randomOffset(min/2))
		case PhaseHandshaking:
			if rec.inboundAnswers > 0 {
				rec.pendingKickRelay = true
			}
			l.mu.Unlock()
		default:
			l.mu.Unlock()
		}
	}
}

// armRelayKick ends the backoff of rec, the record KickRelay selected, after
// delay unless the Link closed meanwhile, rec is no longer the peer's record, or
// it left backoff; Kick alone would keep the prompt for a round in progress,
// which a relay kick must not do.
func (l *Link) armRelayKick(rec *record, delay time.Duration) {
	l.clock.AfterFunc(delay, func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.closed || l.records[rec.fp] != rec {
			return
		}
		if rec.role != pairing.RoleDialer || rec.phase != PhaseBackoff {
			return
		}
		select {
		case rec.kick <- struct{}{}:
		default:
		}
	})
}

// candidatesRelayAt reports whether addrs holds a relay address at relay.
func candidatesRelayAt(addrs []string, relay string) bool {
	for _, addr := range addrs {
		r, _, err := relayaddr.Parse(addr)
		if err == nil && r == relay {
			return true
		}
	}
	return false
}

// randomOffset returns a duration drawn uniformly from [0, d), from the test
// knob when one is set.
func (l *Link) randomOffset(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	if l.offset != nil {
		return l.offset(d)
	}
	return l.randomSourceOffset(d)
}

// randomSourceOffset draws from the Link's random source, ignoring the test
// knob.
func (l *Link) randomSourceOffset(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(l.randomUint64() % uint64(d))
}

// randomUint64 returns the next random 64 bits, or zero when the source fails.
func (l *Link) randomUint64() uint64 {
	var b [8]byte
	n, err := l.randRead(b[:])
	if err != nil || n != len(b) {
		return 0
	}
	return binary.LittleEndian.Uint64(b[:])
}

// dropGeneration returns the current drop generation of peer; a handshake takes
// it before installing and passes it to install, so a Drop in between rejects
// the stale connection.
func (l *Link) dropGeneration(peer Fingerprint) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dropGen[peer]
}

// install makes c the current connection of peer, waiting for a replaced
// connection and for an in-flight Drop of the same peer to finish; it returns
// false when the Link closed or peer was dropped since gen was taken. The
// returned channel is closed after every onUp callback returned, which holds
// back state frames until subscribers know the link is up.
func (l *Link) install(peer Fingerprint, role pairing.Role, c *conn, salt []byte, gen uint64) (<-chan struct{}, bool) {
	var old *conn
	for {
		l.mu.Lock()
		if l.closed || l.dropGen[peer] != gen {
			l.mu.Unlock()
			return nil, false
		}
		if ch := l.dropping[peer]; ch != nil {
			l.mu.Unlock()
			<-ch
			continue
		}

		rec := l.records[peer]
		if rec != nil && rec.conn != nil && rec.conn != c && rec.conn != old {
			if l.oneLinkKeepsInstalledLocked(rec, c.openedHere) {
				l.mu.Unlock()
				return nil, false
			}
			old = rec.conn
			l.mu.Unlock()
			old.closeAsync(FailConnectionLost)
			<-old.stateDone
			continue
		}

		// A probe that replaces the relayed connection reports its teardown as
		// moved_to_direct once the direct connection is installed, whichever side
		// closed it first. The relayed end is either held back by teardown, which
		// ran during the install's wait, or still the record's connection here,
		// when the install won the race against teardown. Judge it on the record
		// that holds it, before a role switch replaces that record: the new record
		// starts with no connection, so judging it afterwards would lose the down.
		var replacedDown FailReason
		replaced := false
		switch {
		case rec != nil && rec.replacedEnded:
			rec.replacedEnded = false
			if c.probe {
				replacedDown = failMovedToDirect
			} else {
				replacedDown = rec.replacedFailure
				if replacedDown == FailNone {
					replacedDown = FailConnectionLost
				}
			}
			replaced = true
		case old != nil && rec != nil && rec.conn == old:
			replacedDown = old.reason()
			if c.probe && rec.replacing {
				replacedDown = failMovedToDirect
			}
			replaced = true
		}

		if rec == nil || rec.role != role {
			if rec != nil {
				if rec.cancelLoop != nil {
					rec.cancelLoop()
				}
				clearReplacingLocked(rec)
			}
			rec = &record{fp: peer, role: role, kick: make(chan struct{}, 1)}
			l.records[peer] = rec
		}
		if replaced {
			l.notifier.post(event{peer: peer, reason: replacedDown})
		}
		l.abandonRoundWaitersPeerLocked(peer)

		rec.conn = c
		rec.salt = append([]byte(nil), salt...)
		rec.openedHere = c.openedHere
		rec.relay = connectionRelay(c.id.remote)
		rec.address = c.id.remote
		rec.phase = PhaseEstablished
		// Discard a Kick kept from the round that succeeded, so it cannot end a
		// later wait.
		select {
		case <-rec.kick:
		default:
		}
		rec.lastFailure = FailNone
		rec.replacedFailure = FailNone
		rec.lastRelayFailure = RelayFailure{}
		rec.peerVersion = 0
		rec.graceUntil = time.Time{}
		rec.interruptedAt = time.Time{}
		rec.interrupted = false
		rec.backoffStep = 0
		rec.redialUntil = time.Time{}
		rec.stoppedSince = time.Time{}
		rec.windowFor = 0
		rec.startupTest = false
		// A next dial left over from an earlier backoff would outlive the timer
		// that was armed for it. Only waitBackoff publishes a non-zero NextDial,
		// and it does so together with the timer.
		rec.nextDial = time.Time{}
		if rec.role == pairing.RoleAcceptor {
			// An installed connection ends the acceptor's remaining startup or
			// Redial rounds, whichever side opened it.
			l.clearAcceptorRoundsLocked(rec)
		}
		if rec.probeStop != nil {
			rec.probeStop()
			rec.probeStop = nil
		}
		clearReplacingLocked(rec)

		delivered := make(chan struct{})
		l.notifier.post(event{up: true, peer: peer, salt: append([]byte(nil), salt...), delivered: delivered})
		relayed := rec.openedHere && rec.relay != ""
		l.mu.Unlock()
		if relayed {
			l.armDirectProbe(rec, c)
		}
		return delivered, true
	}
}

// oneLinkKeepsInstalledLocked reports whether rec's installed connection is
// kept over a new connection whose opener is openedHere. Connections opened by
// the same side replace the installed one; connections opened by different
// sides keep the one opened by the side with the smaller fingerprint. The
// caller must hold Link.mu, and the comparison calls nothing.
func (l *Link) oneLinkKeepsInstalledLocked(rec *record, openedHere bool) bool {
	if rec.conn == nil || rec.openedHere == openedHere {
		return false
	}
	installedOpener := rec.fp
	if rec.openedHere {
		installedOpener = l.self
	}
	newOpener := rec.fp
	if openedHere {
		newOpener = l.self
	}
	return bytes.Compare(installedOpener[:], newOpener[:]) < 0
}

// startReconnectGraceLocked stamps the grace period that starts at an
// interruption of a dialer link; the caller must hold Link.mu.
func (r *record) startReconnectGraceLocked(now time.Time, grace time.Duration) {
	r.graceUntil = now.Add(grace)
	r.interruptedAt = now
	r.interrupted = true
	r.backoffStep = 0
}

// teardown records that c finished; the caller must have closed c.done() and
// c.stateDone, and a connection since replaced or dropped is ignored.
func (l *Link) teardown(c *conn) {
	now := l.clock.Now()
	cfg := l.readWindowConfig()
	l.mu.Lock()
	rec := l.records[c.id.fp]
	if rec == nil || rec.conn != c {
		l.mu.Unlock()
		return
	}
	if rec.probeStop != nil {
		rec.probeStop()
		rec.probeStop = nil
	}
	if rec.replacing {
		// A probe is replacing this connection: keep the record reporting the
		// relayed link, keep its end from entering backoff or starting a dial
		// round, and hold the down event until the install that succeeds or the
		// clear that fails knows whether to report moved_to_direct.
		rec.conn = nil
		rec.salt = nil
		rec.replacedFailure = c.reason()
		rec.replacedEnded = true
		if rec.role == pairing.RoleDialer {
			l.beginWindowLocked(rec, now, windowLinkLoss, cfg)
		}
		l.mu.Unlock()
		return
	}
	rec.conn = nil
	rec.salt = nil
	openedHere := rec.openedHere
	rec.openedHere = false
	relay := rec.relay
	rec.relay = ""
	rec.lastFailure = c.reason()
	if openedHere && relay != "" && c.id.relayClose != nil && c.id.relayClose.quotaExhausted() {
		rec.lastRelayFailure = RelayFailure{Reason: RelayFailQuotaExhausted, Relay: relay}
	}
	if rec.role == pairing.RoleDialer {
		rec.phase = PhaseBackoff
		l.beginWindowLocked(rec, now, windowLinkLoss, cfg)
	} else {
		l.clearAcceptorRoundsLocked(rec)
		rec.phase = PhaseWaiting
	}
	l.notifier.post(event{peer: c.id.fp, reason: c.reason()})
	l.mu.Unlock()
}

// ensureRecord returns the record of peer, creating it with role and phase when
// absent; the caller must hold l.mu.
func (l *Link) ensureRecord(peer Fingerprint, role pairing.Role, phase Phase) *record {
	if rec := l.records[peer]; rec != nil {
		return rec
	}
	rec := &record{fp: peer, role: role, phase: phase, kick: make(chan struct{}, 1)}
	l.records[peer] = rec
	return rec
}

// setPhase changes the phase and last failure of rec, and does nothing when rec
// was replaced; the caller must hold l.mu.
func (l *Link) setPhase(rec *record, phase Phase, failure FailReason) {
	if l.records[rec.fp] != rec {
		return
	}
	rec.phase = phase
	rec.lastFailure = failure
}

// setLastRelayFailure records the outcome of the latest attempt through a relay
// on rec; it does nothing unless rec still covers the peer with no connection
// installed.
func (l *Link) setLastRelayFailure(rec *record, failure RelayFailure) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.recordLiveLocked(rec) {
		return
	}
	rec.lastRelayFailure = failure
}

// connectionRelay returns the relay's canonical host:port for a relayed remote
// address, without the dialer tag an accepted connection carries, or the empty
// string for a direct one.
func connectionRelay(remote string) string {
	if !isRelayAddress(remote) {
		return ""
	}
	relay := remote[len(relayaddr.Scheme):]
	if i := strings.IndexByte(relay, '#'); i >= 0 {
		relay = relay[:i]
	}
	return relay
}
