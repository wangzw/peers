package link

import (
	"context"
	"net"

	"github.com/wangzw/peers/internal/pairing"
)

// failMovedToDirect is the teardown reason reported for a relayed connection
// that a direct probe's replacement closed; a link state never carries it.
const failMovedToDirect FailReason = 64

// armDirectProbe arms the one-shot direct probe of rec for conn, reading
// link.direct_probe_interval now so a configuration change applies at the next
// arming. It arms nothing when the interval is zero, a probe already runs, or
// conn is not the established relayed connection of the live record.
func (l *Link) armDirectProbe(rec *record, c *conn) {
	interval := l.settings.DirectProbeInterval()
	if interval <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.records[rec.fp] != rec || rec.conn != c || rec.phase != PhaseEstablished || rec.relay == "" || !rec.openedHere || rec.probing {
		return
	}
	if rec.probeStop != nil {
		rec.probeStop()
	}
	rec.probeStop = l.clock.AfterFunc(interval, func() { l.probeTimerFired(rec, c) })
}

// probeTimerFired starts the direct probe of rec's relayed connection c on its
// own goroutine; a timer whose connection is no longer current is ignored.
func (l *Link) probeTimerFired(rec *record, c *conn) {
	l.mu.Lock()
	if l.closed || l.records[rec.fp] != rec || rec.conn != c || rec.phase != PhaseEstablished || rec.relay == "" || !rec.openedHere || rec.probing {
		l.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(l.rootCtx)
	rec.probeStop = nil
	rec.probing = true
	rec.probeCancel = cancel
	l.wg.Add(1)
	l.mu.Unlock()

	go func() {
		defer l.wg.Done()
		l.directProbe(ctx, rec, c)
	}()
}

// directProbe tries the direct candidate addresses of rec's peer in dial order
// and moves the link to the first connection whose TLS handshake and Hello
// exchange succeed. The record is marked as replacing only after a TLS
// handshake passes. On success a new dial loop runs the direct connection;
// otherwise the probe is armed again while the relayed connection still runs.
func (l *Link) directProbe(ctx context.Context, rec *record, relayed *conn) {
	defer l.finishProbe(rec)

	fp := rec.fp
	addrs, _, last := l.peers.Candidates(fp)
	check := func(presented Fingerprint) bool { return presented == fp }
	gen := l.dropGeneration(fp)

	for _, addr := range directCandidates(addrs, last, l.localNetworks()) {
		if ctx.Err() != nil {
			return
		}
		tc, id, err := l.dialTLS(ctx, addr, check)
		if err != nil {
			continue
		}
		if !l.beginReplacing(rec, relayed) {
			_ = tc.Close()
			return
		}
		c, err := l.openClientStream(tc, id, addr)
		if err != nil {
			l.clearReplacing(rec)
			return
		}
		c.role = rec.role
		c.probe = true
		if l.beforeProbeConn != nil {
			l.beforeProbeConn()
		}
		if !l.setProbeConn(rec, c) {
			c.closeAsync(FailConnectionLost)
			l.clearReplacing(rec)
			return
		}
		salt, failure, _, handshakeErr := l.openerHandshake(c)
		if handshakeErr != nil || failure != FailNone {
			l.setProbeConn(rec, nil)
			c.closeAfterFailedHandshake(failedHandshakeReason(failure))
			l.clearReplacing(rec)
			return
		}

		if l.beforeProbeInstall != nil {
			l.beforeProbeInstall()
		}
		l.setProbeConn(rec, nil)
		l.peers.ObserveConnected(fp, addr)
		delivered, ok := l.install(fp, rec.role, c, salt, gen)
		if !ok {
			c.closeAsync(FailConnectionLost)
			l.clearReplacing(rec)
			return
		}
		if rec.role == pairing.RoleDialer {
			l.startDialLoop(fp, c, delivered, false)
		} else {
			// An acceptor's direct replacement runs without a dial loop, as an
			// accepted connection does.
			l.wg.Add(1)
			go func() {
				defer l.wg.Done()
				l.runConn(c, delivered)
			}()
		}
		return
	}
}

// finishProbe clears the running mark of rec and arms the next probe when the
// relayed connection still runs and no replacement cleared it.
func (l *Link) finishProbe(rec *record) {
	l.mu.Lock()
	rec.probing = false
	rec.probeCancel = nil
	live := l.records[rec.fp] == rec && !l.closed && !rec.replacing
	c := rec.conn
	relayed := live && c != nil && rec.phase == PhaseEstablished && rec.relay != "" && rec.openedHere
	l.mu.Unlock()
	if relayed {
		l.armDirectProbe(rec, c)
	}
}

// beginReplacing marks rec as replacing relayed by a probe connection; it
// reports false when the record no longer holds that connection.
func (l *Link) beginReplacing(rec *record, relayed *conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.records[rec.fp] != rec || rec.conn != relayed || rec.phase != PhaseEstablished || rec.replacing {
		return false
	}
	rec.replacing = true
	rec.replaceDone = make(chan struct{})
	rec.replacedEnded = false
	rec.replacedFailure = FailNone
	return true
}

// clearReplacing clears the replacement mark of rec, releases a dial loop
// waiting for it, and posts the relayed connection's down event when the
// replacement failed after that connection ended. Posting it in the same
// critical section as the state change keeps an install from queueing its up
// event first.
func (l *Link) clearReplacing(rec *record) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if down := clearReplacingLocked(rec); down != FailNone {
		l.notifier.post(event{peer: rec.fp, reason: down})
	}
}

// clearReplacingLocked is clearReplacing for a caller holding Link.mu; it
// returns the relayed connection's own reason when that connection ended during
// a replacement that did not install, and FailNone otherwise.
func clearReplacingLocked(rec *record) (down FailReason) {
	if !rec.replacing {
		return FailNone
	}
	if rec.replacedEnded {
		// The relayed connection ended while the replacement ran and the
		// replacement did not install: report its own end and follow the loss by
		// role in the same critical section, so no reader sees an established
		// link with a failure.
		down = rec.replacedFailure
		if down == FailNone {
			down = FailConnectionLost
		}
		rec.replacedEnded = false
		rec.relay = ""
		rec.openedHere = false
		rec.lastFailure = down
		if rec.role == pairing.RoleDialer {
			rec.phase = PhaseBackoff
		} else {
			rec.phase = PhaseWaiting
		}
	}
	rec.replacedFailure = FailNone
	rec.replacing = false
	if rec.replaceDone != nil {
		close(rec.replaceDone)
		rec.replaceDone = nil
	}
	return down
}

// setProbeConn records the connection a running probe is authenticating so
// Drop can close it; nil clears it. It reports false when the record is gone or
// the Link closed, in which case the caller must close c itself.
func (l *Link) setProbeConn(rec *record, c *conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.records[rec.fp] != rec {
		return false
	}
	rec.probeConn = c
	return true
}

// directCandidates filters a peer's dial candidates down to its direct
// addresses, keeping the last connected address only when it is direct, and
// orders them as a dial round does.
func directCandidates(addrs []string, last string, local []*net.IPNet) []string {
	direct := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		if !isRelayAddress(addr) {
			direct = append(direct, addr)
		}
	}
	if isRelayAddress(last) {
		last = ""
	}
	return orderCandidates(direct, last, local)
}
