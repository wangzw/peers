package link

import (
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

// stoppedLog carries what the run log names when a record stops redialing.
type stoppedLog struct {
	peer      Fingerprint
	redialFor time.Duration
}

// windowConfig carries the Settings values a window needs, read before the
// caller takes the link lock.
type windowConfig struct {
	redialFor time.Duration
	grace     time.Duration
}

// readWindowConfig reads the window Settings without holding the link lock.
func (l *Link) readWindowConfig() windowConfig {
	return windowConfig{
		redialFor: l.settings.RedialFor(),
		grace:     l.settings.ReconnectGrace(),
	}
}

// beginWindowLocked sets rec's window end to now plus cfg.redialFor, clears
// stopped and rejected, sets or clears the grace period by kind, and starts the
// dial loop when it is not running. The caller holds the record lock and read
// cfg before taking it.
func (l *Link) beginWindowLocked(rec *record, now time.Time, kind windowKind, cfg windowConfig) {
	rec.redialUntil = now.Add(cfg.redialFor)
	rec.windowFor = cfg.redialFor
	rec.stoppedSince = time.Time{}
	rec.startupTest = kind == windowStart
	rec.nextDial = time.Time{}
	inactive := rec.phase == PhaseStopped || rec.phase == PhaseRejected || rec.phase == PhaseWaiting
	if inactive {
		rec.phase = PhaseDialing
	}
	startWithBackoff := false
	switch kind {
	case windowLinkLoss:
		rec.startReconnectGraceLocked(now, cfg.grace)
		startWithBackoff = true
	case windowKickRelay:
		rec.graceUntil = time.Time{}
		rec.interrupted = true
		rec.backoffStep = 0
		startWithBackoff = true
	default:
		rec.graceUntil = time.Time{}
		rec.interrupted = false
		rec.backoffStep = 0
	}
	if l.records[rec.fp] == rec && !l.closed && rec.conn == nil {
		if rec.cancelLoop == nil || inactive || rec.loopExiting {
			l.startDialLoopLocked(rec, nil, nil, startWithBackoff)
		} else if kind != windowLinkLoss {
			select {
			case rec.kick <- struct{}{}:
			default:
			}
		}
	}
}

// windowEnded reports whether rec is a dialer record whose open redial window
// has passed at now.
func (rec *record) windowEnded(now time.Time) bool {
	return rec.role == pairing.RoleDialer && !rec.redialUntil.IsZero() && !now.Before(rec.redialUntil)
}

// stopLocked moves rec to PhaseStopped at since, clears its window state and
// ends its dial loop. The caller holds l.mu; the caller writes the returned run
// log after releasing l.mu.
func (l *Link) stopLocked(rec *record, since time.Time) (stoppedLog, bool) {
	if l.closed || l.records[rec.fp] != rec || rec.conn != nil || rec.phase == PhaseStopped || rec.phase == PhaseRejected {
		return stoppedLog{}, false
	}
	select {
	case <-rec.kick:
	default:
	}
	info := stoppedLog{peer: rec.fp, redialFor: rec.windowFor}
	rec.phase = PhaseStopped
	rec.stoppedSince = since
	rec.nextDial = time.Time{}
	rec.graceUntil = time.Time{}
	rec.interrupted = false
	rec.redialUntil = time.Time{}
	rec.windowFor = 0
	rec.startupTest = false
	if rec.cancelLoop != nil {
		rec.cancelLoop()
		rec.cancelLoop = nil
	}
	return info, true
}

// logStopped writes the run log naming the peer, alias and redial_for of a
// record that stopped redialing.
func (l *Link) logStopped(info stoppedLog) {
	alias, _ := l.peers.Alias(info.peer)
	l.logger.Info("link: stopped redialing", "peer", info.peer.String(), "alias", alias, "redial_for", info.redialFor)
}
